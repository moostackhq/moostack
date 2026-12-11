package k3s

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestNeedsClearRollingUpdate(t *testing.T) {
	t.Parallel()
	dep := func(apiVersion string, strategy map[string]any) *unstructured.Unstructured {
		spec := map[string]any{}
		if strategy != nil {
			spec["strategy"] = strategy
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": apiVersion,
			"kind":       "Deployment",
			"metadata":   map[string]any{"name": "shop-web", "namespace": "acme-prod"},
			"spec":       spec,
		}}
	}
	wantRecreate := dep("apps/v1", map[string]any{"type": "Recreate"})
	wantRolling := dep("apps/v1", map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxUnavailable": 0, "maxSurge": 1}})

	for name, tc := range map[string]struct {
		o, live *unstructured.Unstructured
		want    bool
	}{
		"recreate over rollingUpdate map":       {wantRecreate, dep("apps/v1", map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxUnavailable": 0, "maxSurge": 1}}), true},
		"recreate over empty rollingUpdate map": {wantRecreate, dep("apps/v1", map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{}}), true},
		"recreate over nil rollingUpdate":       {wantRecreate, dep("apps/v1", map[string]any{"type": "RollingUpdate", "rollingUpdate": nil}), false},
		"recreate over absent rollingUpdate":    {wantRecreate, dep("apps/v1", map[string]any{"type": "RollingUpdate"}), false},
		"recreate over recreate":                {wantRecreate, dep("apps/v1", map[string]any{"type": "Recreate"}), false},
		"recreate over missing strategy":        {wantRecreate, dep("apps/v1", nil), false},
		"rolling over rollingUpdate":            {wantRolling, dep("apps/v1", map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxUnavailable": 1, "maxSurge": 1}}), false},
		"missing want strategy type":            {dep("apps/v1", map[string]any{}), dep("apps/v1", map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 1}}), false},
		"wrong apiVersion":                      {dep("extensions/v1beta1", map[string]any{"type": "Recreate"}), dep("apps/v1", map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 1}}), false},
		"non-deployment kind": {
			&unstructured.Unstructured{Object: map[string]any{"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": map[string]any{"name": "s"}, "spec": map[string]any{"strategy": map[string]any{"type": "Recreate"}}}},
			dep("apps/v1", map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 1}}),
			false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got := needsClearRollingUpdate(tc.o, tc.live); got != tc.want {
				t.Errorf("needsClearRollingUpdate = %t, want %t", got, tc.want)
			}
		})
	}
}

type fakeDeploymentServer struct {
	mu      sync.Mutex
	obj     *unstructured.Unstructured
	rvSeq   int
	gets    int
	patches []recordedDeploymentPatch
	onGet   func(*fakeDeploymentServer)
	onPatch func(s *fakeDeploymentServer, contentType string, body []byte, fm string) (int, any, bool)
}

type recordedDeploymentPatch struct {
	contentType  string
	fieldManager string
	body         string
}

func newFakeDeploymentServer(t *testing.T, initial *unstructured.Unstructured) (*fakeDeploymentServer, *api) {
	t.Helper()
	s := &fakeDeploymentServer{obj: initial.DeepCopy(), rvSeq: 1}
	if s.obj != nil && s.obj.GetResourceVersion() == "" {
		s.obj.SetResourceVersion("1")
	}
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api":
			writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
			return
		case "/api/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "v1",
				APIResources: []metav1.APIResource{{Name: "namespaces", Namespaced: false, Kind: "Namespace"}},
			})
			return
		case "/apis":
			writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
				Name:             "apps",
				Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}},
				PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"},
			}}})
			return
		case "/apis/apps/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "apps/v1",
				APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment"}},
			})
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/apis/apps/v1/namespaces/ns/deployments/") {
			writeJSON(w, 404, apierrors.NewNotFound(appsv1.Resource("deployments"), r.URL.Path).Status())
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			s.gets++
			if s.onGet != nil {
				s.onGet(s)
			}
			if s.obj == nil {
				writeJSON(w, 404, apierrors.NewNotFound(appsv1.Resource("deployments"), "web").Status())
				return
			}
			writeJSON(w, 200, s.obj.Object)
		case http.MethodPatch:
			raw, _ := io.ReadAll(r.Body)
			ct := r.Header.Get("Content-Type")
			fm := r.URL.Query().Get("fieldManager")
			s.patches = append(s.patches, recordedDeploymentPatch{contentType: ct, fieldManager: fm, body: string(raw)})
			if s.onPatch != nil {
				if code, resp, handled := s.onPatch(s, ct, raw, fm); handled {
					writeJSON(w, code, resp)
					return
				}
			}
			if s.obj == nil {
				writeJSON(w, 404, apierrors.NewNotFound(appsv1.Resource("deployments"), "web").Status())
				return
			}
			if ct == string(types.JSONPatchType) {
				var ops []map[string]any
				if err := json.Unmarshal(raw, &ops); err != nil {
					writeJSON(w, 400, apierrors.NewBadRequest(err.Error()).Status())
					return
				}
				for _, op := range ops {
					switch op["op"] {
					case "test":
						path, _ := op["path"].(string)
						want, _ := op["value"].(string)
						var got string
						switch path {
						case "/metadata/uid":
							got = string(s.obj.GetUID())
						case "/metadata/resourceVersion":
							got = s.obj.GetResourceVersion()
						default:
							writeJSON(w, 422, metav1.Status{Kind: "Status", APIVersion: "v1", Status: "Failure", Code: 422, Message: "test failed: " + path})
							return
						}
						if got != want {
							writeJSON(w, 422, metav1.Status{Kind: "Status", APIVersion: "v1", Status: "Failure", Code: 422, Message: fmt.Sprintf("test failed at %s", path)})
							return
						}
					case "replace":
						if op["path"] == "/spec/strategy" {
							spec := s.obj.Object["spec"].(map[string]any)
							spec["strategy"] = op["value"]
							s.rvSeq++
							s.obj.SetResourceVersion(fmt.Sprint(s.rvSeq))
						}
					}
				}
				writeJSON(w, 200, s.obj.Object)
				return
			}
			if ct == string(types.ApplyPatchType) {
				var incoming unstructured.Unstructured
				_ = json.Unmarshal(raw, &incoming.Object)
				if incoming.GetUID() != s.obj.GetUID() || incoming.GetResourceVersion() != s.obj.GetResourceVersion() {
					writeJSON(w, 409, apierrors.NewConflict(appsv1.Resource("deployments"), "web", errors.New("modified")).Status())
					return
				}
				wantType, _, _ := unstructured.NestedString(incoming.Object, "spec", "strategy", "type")
				ruVal, liveHasRU, _ := unstructured.NestedFieldNoCopy(s.obj.Object, "spec", "strategy", "rollingUpdate")
				if wantType == "Recreate" && liveHasRU && ruVal != nil {
					writeJSON(w, 422, metav1.Status{Kind: "Status", APIVersion: "v1", Status: "Failure", Reason: metav1.StatusReasonInvalid, Code: 422, Message: "spec.strategy.rollingUpdate: Forbidden"})
					return
				}
				s.rvSeq++
				s.obj = incoming.DeepCopy()
				s.obj.SetResourceVersion(fmt.Sprint(s.rvSeq))
				writeJSON(w, 200, s.obj.Object)
				return
			}
			writeJSON(w, 400, apierrors.NewBadRequest("unexpected content type: "+ct).Status())
		default:
			writeJSON(w, 405, apierrors.NewBadRequest("method "+r.Method).Status())
		}
	}))
	t.Cleanup(srv.Close)

	a, err := newAPI(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	return s, a
}

func makeTestDeployment(uid types.UID, rv string, strategy map[string]any, owner string) *unstructured.Unstructured {
	labels := map[string]any{}
	if owner != "" {
		labels[appLabel] = owner
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":            "web",
			"namespace":       "ns",
			"uid":             string(uid),
			"resourceVersion": rv,
			"labels":          labels,
		},
		"spec": map[string]any{"strategy": strategy},
	}}
}

func TestPutKnownClearRollingUpdateRacesAndErrors(t *testing.T) {
	t.Parallel()
	rollingStrategy := map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxUnavailable": int64(0), "maxSurge": int64(1)}}
	recreateStrategy := map[string]any{"type": "Recreate"}

	t.Run("deleted before clearRollingUpdate fails immediately", func(t *testing.T) {
		s, a := newFakeDeploymentServer(t, makeTestDeployment("uid-1", "1", rollingStrategy, "shop"))
		s.onPatch = func(s *fakeDeploymentServer, ct string, body []byte, fm string) (int, any, bool) {
			s.obj = nil
			return 0, nil, false
		}
		err := a.putKnown(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), knownObject{}, func(*unstructured.Unstructured) error { return nil })
		if err == nil || !apierrors.IsNotFound(err) {
			t.Fatalf("err = %v, want NotFound", err)
		}
		if len(s.patches) != 1 {
			t.Errorf("patches = %d, want 1", len(s.patches))
		}
	})

	t.Run("replaced with new UID before clearRollingUpdate refuses without mutating new object", func(t *testing.T) {
		s, a := newFakeDeploymentServer(t, makeTestDeployment("uid-1", "1", rollingStrategy, "shop"))
		s.onPatch = func(s *fakeDeploymentServer, ct string, body []byte, fm string) (int, any, bool) {
			s.obj = makeTestDeployment("uid-2", "1", rollingStrategy, "other")
			return 0, nil, false
		}
		err := a.putKnown(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), knownObject{}, func(*unstructured.Unstructured) error { return nil })
		if err == nil || !apierrors.IsInvalid(err) {
			t.Fatalf("err = %v, want Invalid", err)
		}
		if len(s.patches) != 1 {
			t.Errorf("patches = %d, want 1", len(s.patches))
		}
		if s.obj.GetUID() != "uid-2" || s.obj.GetResourceVersion() != "1" {
			t.Errorf("new object modified: uid=%s rv=%s", s.obj.GetUID(), s.obj.GetResourceVersion())
		}
		if _, hasRU, _ := unstructured.NestedFieldNoCopy(s.obj.Object, "spec", "strategy", "rollingUpdate"); !hasRU {
			t.Errorf("new object lost rollingUpdate")
		}
	})

	t.Run("modified in place with same UID retries clearRollingUpdate and succeeds", func(t *testing.T) {
		s, a := newFakeDeploymentServer(t, makeTestDeployment("uid-1", "1", rollingStrategy, "shop"))
		bumped := false
		s.onPatch = func(s *fakeDeploymentServer, ct string, body []byte, fm string) (int, any, bool) {
			if !bumped && ct == string(types.JSONPatchType) {
				bumped = true
				s.rvSeq = 2
				s.obj.SetResourceVersion("2")
			}
			return 0, nil, false
		}
		if err := a.putKnown(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), knownObject{}, func(*unstructured.Unstructured) error { return nil }); err != nil {
			t.Fatalf("putKnown: %v", err)
		}
		if len(s.patches) != 3 {
			t.Errorf("patches = %d, want 3", len(s.patches))
		}
		if gotType, _, _ := unstructured.NestedString(s.obj.Object, "spec", "strategy", "type"); gotType != "Recreate" {
			t.Errorf("strategy.type = %q, want Recreate", gotType)
		}
	})

	t.Run("non-race 422 Invalid from clearRollingUpdate with unchanged RV fails immediately", func(t *testing.T) {
		s, a := newFakeDeploymentServer(t, makeTestDeployment("uid-1", "1", rollingStrategy, "shop"))
		s.onPatch = func(s *fakeDeploymentServer, ct string, body []byte, fm string) (int, any, bool) {
			if ct == string(types.JSONPatchType) {
				return 422, metav1.Status{Kind: "Status", APIVersion: "v1", Status: "Failure", Reason: metav1.StatusReasonInvalid, Code: 422, Message: "policy forbids Recreate"}, true
			}
			return 0, nil, false
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		err := a.putKnown(ctx, makeTestDeployment("", "", recreateStrategy, "shop"), knownObject{}, func(*unstructured.Unstructured) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "policy forbids Recreate") {
			t.Fatalf("err = %v, want policy error", err)
		}
		if len(s.patches) != 1 {
			t.Errorf("patches = %d, want 1 (must not spin on unchanged RV)", len(s.patches))
		}
	})

	t.Run("r.Apply 422 Invalid after clearRollingUpdate fails immediately without retrying", func(t *testing.T) {
		s, a := newFakeDeploymentServer(t, makeTestDeployment("uid-1", "1", rollingStrategy, "shop"))
		s.onPatch = func(s *fakeDeploymentServer, ct string, body []byte, fm string) (int, any, bool) {
			if ct == string(types.ApplyPatchType) {
				return 422, metav1.Status{Kind: "Status", APIVersion: "v1", Status: "Failure", Reason: metav1.StatusReasonInvalid, Code: 422, Message: "selector immutable"}, true
			}
			return 0, nil, false
		}
		err := a.putKnown(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), knownObject{}, func(*unstructured.Unstructured) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "selector immutable") {
			t.Fatalf("err = %v, want immutable error", err)
		}
		if len(s.patches) != 2 {
			t.Errorf("patches = %d, want 2", len(s.patches))
		}
	})

	t.Run("ownership transfer during retry refuses before second clearRollingUpdate", func(t *testing.T) {
		s, a := newFakeDeploymentServer(t, makeTestDeployment("uid-1", "1", rollingStrategy, "shop"))
		s.onPatch = func(s *fakeDeploymentServer, ct string, body []byte, fm string) (int, any, bool) {
			if len(s.patches) == 1 {
				s.rvSeq = 2
				s.obj.SetResourceVersion("2")
				s.obj.SetLabels(map[string]string{appLabel: "other"})
			}
			return 0, nil, false
		}
		err := a.putKnown(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), knownObject{}, func(live *unstructured.Unstructured) error {
			if live.GetLabels()[appLabel] != "shop" {
				return errors.New("owned by other")
			}
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "owned by other") {
			t.Fatalf("err = %v, want ownership error", err)
		}
		if len(s.patches) != 1 {
			t.Errorf("patches = %d, want 1", len(s.patches))
		}
	})

	t.Run("crash between clearRollingUpdate and r.Apply recovers on rerun with either strategy", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			strategy map[string]any
			wantType string
		}{
			{"rerun Recreate", recreateStrategy, "Recreate"},
			{"rerun RollingUpdate", rollingStrategy, "RollingUpdate"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s, a := newFakeDeploymentServer(t, makeTestDeployment("uid-1", "1", rollingStrategy, "shop"))
				dropApply := true
				s.onPatch = func(s *fakeDeploymentServer, ct string, body []byte, fm string) (int, any, bool) {
					if dropApply && ct == string(types.ApplyPatchType) {
						dropApply = false
						return 500, apierrors.NewInternalError(errors.New("crash before apply")).Status(), true
					}
					return 0, nil, false
				}
				if err := a.putKnown(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), knownObject{}, func(*unstructured.Unstructured) error { return nil }); err == nil {
					t.Fatal("expected error on simulated crash")
				}
				if err := a.putKnown(t.Context(), makeTestDeployment("", "", tc.strategy, "shop"), knownObject{}, func(*unstructured.Unstructured) error { return nil }); err != nil {
					t.Fatalf("rerun putKnown: %v", err)
				}
				if gotType, _, _ := unstructured.NestedString(s.obj.Object, "spec", "strategy", "type"); gotType != tc.wantType {
					t.Errorf("strategy.type = %q, want %q", gotType, tc.wantType)
				}
			})
		}
	})

	t.Run("skips clearRollingUpdate when rollingUpdate is nil or absent or target is RollingUpdate", func(t *testing.T) {
		for name, tc := range map[string]struct {
			liveStrategy map[string]any
			wantStrategy map[string]any
		}{
			"nil rollingUpdate":    {map[string]any{"type": "RollingUpdate", "rollingUpdate": nil}, recreateStrategy},
			"absent rollingUpdate": {map[string]any{"type": "RollingUpdate"}, recreateStrategy},
			"rolling to rolling":   {rollingStrategy, rollingStrategy},
		} {
			t.Run(name, func(t *testing.T) {
				s, a := newFakeDeploymentServer(t, makeTestDeployment("uid-1", "1", tc.liveStrategy, "shop"))
				if err := a.putKnown(t.Context(), makeTestDeployment("", "", tc.wantStrategy, "shop"), knownObject{}, func(*unstructured.Unstructured) error { return nil }); err != nil {
					t.Fatalf("putKnown: %v", err)
				}
				if len(s.patches) != 1 || s.patches[0].contentType != string(types.ApplyPatchType) {
					t.Errorf("patches = %+v, want single Apply patch", s.patches)
				}
			})
		}
	})
}

func newFakeClusterAPI(t *testing.T, namespaces []corev1.Namespace, services []corev1.Service, ingresses []networkingv1.Ingress, certs []unstructured.Unstructured, configMaps []corev1.ConfigMap) (*api, *Backend) {
	t.Helper()
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces":
			writeJSON(w, 200, corev1.NamespaceList{Items: namespaces})
		case "/api/v1/services":
			writeJSON(w, 200, corev1.ServiceList{Items: services})
		case "/api/v1/configmaps":
			writeJSON(w, 200, corev1.ConfigMapList{Items: configMaps})
		case "/apis/apps/v1/deployments":
			writeJSON(w, 200, appsv1.DeploymentList{})
		case "/apis/apps/v1/replicasets":
			writeJSON(w, 200, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/statefulsets":
			writeJSON(w, 200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/daemonsets":
			writeJSON(w, 200, appsv1.DaemonSetList{})
		case "/api/v1/pods":
			writeJSON(w, 200, corev1.PodList{})
		case "/apis/batch/v1/cronjobs":
			writeJSON(w, 200, map[string]any{"apiVersion": "batch/v1", "kind": "CronJobList", "items": []any{}})
		case "/apis/batch/v1/jobs":
			writeJSON(w, 200, map[string]any{"apiVersion": "batch/v1", "kind": "JobList", "items": []any{}})
		case "/api/v1/replicationcontrollers":
			writeJSON(w, 200, corev1.ReplicationControllerList{})
		case "/apis/networking.k8s.io/v1/ingresses":
			writeJSON(w, 200, networkingv1.IngressList{Items: ingresses})
		default:
			if strings.HasSuffix(r.URL.Path, "/ingresses") {
				ns := strings.Split(r.URL.Path, "/")[5]
				var items []networkingv1.Ingress
				for _, ing := range ingresses {
					if ing.Namespace == ns {
						items = append(items, ing)
					}
				}
				writeJSON(w, 200, networkingv1.IngressList{Items: items})
				return
			}
			if strings.HasSuffix(r.URL.Path, "/certificates") {
				ns := strings.Split(r.URL.Path, "/")[5]
				var items []map[string]any
				for _, c := range certs {
					if c.GetNamespace() == ns {
						items = append(items, c.Object)
					}
				}
				writeJSON(w, 200, map[string]any{"apiVersion": "cert-manager.io/v1", "kind": "CertificateList", "items": items})
				return
			}
			if strings.HasSuffix(r.URL.Path, "/challenges") {
				writeJSON(w, 200, map[string]any{"apiVersion": "acme.cert-manager.io/v1", "kind": "ChallengeList", "items": []any{}})
				return
			}
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	cfg := &rest.Config{Host: srv.URL}
	a, err := newAPI(cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

func TestCheckHostsRefusesCustomHostConflictsAcrossApps(t *testing.T) {
	t.Parallel()
	namespaces := []corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-staging", Labels: map[string]string{projectLabel: "acme", environmentLabel: "staging"}}},
	}
	services := []corev1.Service{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "asker-web", Namespace: "acme-prod",
				Labels: map[string]string{appLabel: "asker", containerLabel: "web", defaultHostLabel: "true"},
			},
			Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}},
		},
	}
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "blog-web", Namespace: "acme-prod", Labels: map[string]string{appLabel: "blog"}},
			Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{
				{Host: "blog.example.com"},
				{Host: "www.blog.example.com"},
				{Host: "shop-web.c1.example.com"},
			}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-own", Namespace: "acme-staging", Labels: map[string]string{solverLabel: "true"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "staging.example.com"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-other", Namespace: "acme-prod", Labels: map[string]string{solverLabel: "true"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "other-solver.example.com"}}},
		},
	}
	a, _ := newFakeClusterAPI(t, namespaces, services, ingresses, nil, nil)

	for name, tc := range map[string]struct {
		app     model.App
		wantErr string
	}{
		"second custom host served by another app without domain": {
			app:     model.App{Project: "acme", Environment: "staging", Name: "shop", Containers: []model.Container{{Name: "web", Port: 80, Hosts: []string{"shop.example.com", "www.blog.example.com"}}}},
			wantErr: "containers: web: hosts: www.blog.example.com is a host of acme/prod/blog already; give another host",
		},
		"custom host matching another app default host under domain": {
			app:     model.App{Project: "acme", Environment: "staging", Name: "shop", Domain: "c1.example.com", Containers: []model.Container{{Name: "web", Port: 80, Hosts: []string{"asker-web.c1.example.com"}}}},
			wantErr: "containers: web: hosts: asker-web.c1.example.com is the default host of acme/prod/asker's web already; give another host",
		},
		"default host matching custom host of another app": {
			app:     model.App{Project: "acme", Environment: "staging", Name: "shop", Domain: "c1.example.com", Containers: []model.Container{{Name: "web", Port: 80, DefaultHost: true}}},
			wantErr: "containers: web: default_host: shop-web.c1.example.com is a host of acme/prod/blog already; rename the app or the container",
		},
		"redeploying same app with its own hosts succeeds": {
			app:     model.App{Project: "acme", Environment: "prod", Name: "blog", Containers: []model.Container{{Name: "web", Port: 80, Hosts: []string{"blog.example.com", "www.blog.example.com", "extra.blog.example.com"}}}},
			wantErr: "",
		},
		"same-namespace solver ingress is ignored": {
			app:     model.App{Project: "acme", Environment: "staging", Name: "shop", Containers: []model.Container{{Name: "web", Port: 80, Hosts: []string{"staging.example.com"}}}},
			wantErr: "",
		},
		"other-namespace solver ingress is refused": {
			app:     model.App{Project: "acme", Environment: "staging", Name: "shop", Containers: []model.Container{{Name: "web", Port: 80, Hosts: []string{"other-solver.example.com"}}}},
			wantErr: "containers: web: hosts: other-solver.example.com is a host of acme-prod already; give another host",
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := a.checkHosts(t.Context(), tc.app)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkHosts = %v, want nil", err)
				}
				return
			}
			if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("checkHosts = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestCertificateItemsHandlesMultipleHostsOnOneIngress(t *testing.T) {
	t.Parallel()
	h1, h2, hDef := "shop.example.com", "www.shop.example.com", "shop-web.c1.example.com"
	s1, s2, sDef := tlsSecret("shop", "web", h1), tlsSecret("shop", "web", h2), defaultHostSecret("shop", "web")
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}},
			Spec: networkingv1.IngressSpec{
				TLS: []networkingv1.IngressTLS{
					{Hosts: []string{h1}, SecretName: s1},
					{Hosts: []string{h2}, SecretName: s2},
				},
				Rules: []networkingv1.IngressRule{{Host: h1}, {Host: h2}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "shop-web.default-host", Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}},
			Spec: networkingv1.IngressSpec{
				TLS:   []networkingv1.IngressTLS{{Hosts: []string{hDef}, SecretName: sDef}},
				Rules: []networkingv1.IngressRule{{Host: hDef}},
			},
		},
	}
	certs := []unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
			"metadata": map[string]any{"name": s1, "namespace": "acme-prod", "generation": int64(1)},
			"spec":     map[string]any{"dnsNames": []any{h1}},
			"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(1)}}},
		}},
		{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
			"metadata": map[string]any{"name": s2, "namespace": "acme-prod", "generation": int64(1)},
			"spec":     map[string]any{"dnsNames": []any{h2}},
			"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "False", "message": "pending dns"}}},
		}},
	}
	a, _ := newFakeClusterAPI(t, nil, nil, ingresses, certs, nil)
	w := certificateWait{
		why:       map[string]string{h1: "it isn't asked for yet", h2: "it isn't asked for yet", hDef: "it isn't asked for yet"},
		presented: map[string]bool{},
	}
	got, err := a.certificateItems(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}, []string{h1, h2, hDef}, &w)
	if err != nil {
		t.Fatalf("certificateItems: %v", err)
	}
	want := []item{
		{name: h1, state: "issued", done: true},
		{name: h2, state: "requested"},
		{name: hDef, state: "not requested yet"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("items = %+v, want %+v", got, want)
	}
	if _, stillWaiting := w.why[h1]; stillWaiting {
		t.Errorf("%s should be removed from waiting map", h1)
	}
	if w.why[h2] != "pending dns" || w.why[hDef] != "it isn't asked for yet" {
		t.Errorf("why = %v", w.why)
	}
}

func TestAppsCollectsAllHostsFromMultiHostAndDefaultHostIngresses(t *testing.T) {
	t.Parallel()
	namespaces := []corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod"}}},
	}
	configMaps := []corev1.ConfigMap{
		{ObjectMeta: metav1.ObjectMeta{Name: recordOf("shop"), Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}}},
	}
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop.example.com"}, {Host: "www.shop.example.com"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "shop-web.default-host", Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop-web.c1.example.com"}}},
		},
	}
	_, b := newFakeClusterAPI(t, namespaces, nil, ingresses, nil, configMaps)
	apps, err := b.Apps(t.Context())
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	wantHosts := []string{"shop.example.com", "www.shop.example.com", "shop-web.c1.example.com"}
	if len(apps) != 1 || !slices.Equal(apps[0].Hosts, wantHosts) {
		t.Fatalf("Apps = %+v, want single app with hosts %v", apps, wantHosts)
	}
}

func TestPlanAllowsDeployWhenDroppedHostsCertificateSecretIsTerminating(t *testing.T) {
	t.Parallel()
	ns := "acme-prod"
	h1, h2 := "a.example.com", "b.example.com"
	s1, s2 := tlsSecret("shop", "web", h1), tlsSecret("shop", "web", h2)
	now := metav1.Now()
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api":
			writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "v1",
				APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace"},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"},
					{Name: "secrets", Namespaced: true, Kind: "Secret"},
					{Name: "services", Namespaced: true, Kind: "Service"},
					{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim"},
				},
			})
		case "/apis":
			writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{
				{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
				{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
				{Name: "cert-manager.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "cert-manager.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "cert-manager.io/v1", Version: "v1"}},
			}})
		case "/apis/cert-manager.io/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "cert-manager.io/v1",
				APIResources: []metav1.APIResource{{Name: "certificates", Namespaced: true, Kind: "Certificate"}},
			})
		case "/apis/cert-manager.io/v1/namespaces/" + ns + "/certificates/" + s2:
			writeJSON(w, 200, map[string]any{
				"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
				"metadata": map[string]any{
					"name": s2, "namespace": ns, "uid": "uid-cert-s2",
					"ownerReferences": []any{map[string]any{
						"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "name": "shop-web", "uid": "uid-ing-web", "controller": true,
					}},
				},
			})
		case "/apis/networking.k8s.io/v1/namespaces/" + ns + "/ingresses/shop-web":
			writeJSON(w, 200, map[string]any{
				"apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
				"metadata":   map[string]any{"name": "shop-web", "namespace": ns, "uid": "uid-ing-web", "labels": map[string]any{appLabel: "shop"}},
			})
		case "/apis/apps/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "apps/v1",
				APIResources: []metav1.APIResource{
					{Name: "deployments", Namespaced: true, Kind: "Deployment"},
					{Name: "statefulsets", Namespaced: true, Kind: "StatefulSet"},
				},
			})
		case "/apis/networking.k8s.io/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "networking.k8s.io/v1",
				APIResources: []metav1.APIResource{
					{Name: "ingresses", Namespaced: true, Kind: "Ingress"},
				},
			})
		case "/api/v1/namespaces/" + ns:
			writeJSON(w, 200, corev1.Namespace{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
				ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod"}},
			})
		case "/api/v1/namespaces/" + ns + "/configmaps/" + recordOf("shop"):
			writeJSON(w, 200, corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: recordOf("shop"), Namespace: ns, Labels: map[string]string{appLabel: "shop"}},
				Data: map[string]string{
					"objects": strings.Join([]string{
						"Deployment.apps/shop-web",
						"Service/shop-web",
						"Ingress.networking.k8s.io/shop-web",
						"Secret/" + s1,
						"Secret/" + s2,
					}, "\n"),
				},
			})
		case "/api/v1/namespaces/" + ns + "/configmaps":
			writeJSON(w, 200, metav1.PartialObjectMetadataList{
				TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
				Items:    []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{Name: recordOf("shop"), Namespace: ns, Labels: map[string]string{appLabel: "shop"}}}},
			})
		case "/apis/networking.k8s.io/v1/namespaces/" + ns + "/ingresses":
			if strings.Contains(r.Header.Get("Accept"), "PartialObjectMetadataList") {
				writeJSON(w, 200, metav1.PartialObjectMetadataList{
					TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
					Items:    []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: ns, Labels: map[string]string{appLabel: "shop"}}}},
				})
				return
			}
			writeJSON(w, 200, networkingv1.IngressList{Items: []networkingv1.Ingress{{
				ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: ns, Labels: map[string]string{appLabel: "shop"}},
				Spec: networkingv1.IngressSpec{
					TLS:   []networkingv1.IngressTLS{{Hosts: []string{h1}, SecretName: s1}},
					Rules: []networkingv1.IngressRule{{Host: h1}},
				},
			}}})
		case "/api/v1/namespaces/" + ns + "/secrets":
			writeJSON(w, 200, metav1.PartialObjectMetadataList{
				TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
				Items: []metav1.PartialObjectMetadata{
					{ObjectMeta: metav1.ObjectMeta{Name: s1, Namespace: ns, Annotations: map[string]string{certificateAnnotation: s1}}},
					{ObjectMeta: metav1.ObjectMeta{
						Name: s2, Namespace: ns, DeletionTimestamp: &now,
						Annotations: map[string]string{certificateAnnotation: s2},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "cert-manager.io/v1", Kind: "Certificate", Name: s2, UID: "uid-cert-s2", Controller: new(true),
						}},
					}},
				},
			})
		case "/apis/apps/v1/namespaces/" + ns + "/deployments":
			writeJSON(w, 200, metav1.PartialObjectMetadataList{
				TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
				Items:    []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: ns, Labels: map[string]string{appLabel: "shop"}}}},
			})
		case "/api/v1/namespaces/" + ns + "/services":
			writeJSON(w, 200, metav1.PartialObjectMetadataList{
				TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
				Items:    []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: ns, Labels: map[string]string{appLabel: "shop"}}}},
			})
		case "/apis/apps/v1/namespaces/" + ns + "/statefulsets":
			writeJSON(w, 200, appsv1.StatefulSetList{})
		case "/api/v1/namespaces/" + ns + "/persistentvolumeclaims":
			writeJSON(w, 200, corev1.PersistentVolumeClaimList{})
		default:
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	a, err := newAPI(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "nginx:1", Port: 80, Hosts: []string{h1}, Replicas: 1}},
	}
	space, own, err := parsed(app)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.plan(t.Context(), app, space, own); err != nil {
		t.Fatalf("plan refused healthy app with terminating dropped-host certificate secret: %v", err)
	}
}

func TestPlanRefusesRemovePhase2AndOwnSecretWithCertificateAnnotation(t *testing.T) {
	t.Parallel()
	ns := "acme-prod"
	h1 := "a.example.com"
	s1 := tlsSecret("shop", "web", h1)
	now := metav1.Now()
	for name, tc := range map[string]struct {
		recordEntries []string
		hasLiveWork   bool
		otherDeploy   bool
		secretMeta    metav1.ObjectMeta
	}{
		"remove phase 2 with only terminating cert secret left": {
			recordEntries: []string{"Deployment.apps/shop-web", "Service/shop-web", "Ingress.networking.k8s.io/shop-web", "Secret/" + s1},
			hasLiveWork:   false,
			secretMeta:    metav1.ObjectMeta{Name: s1, Namespace: ns, DeletionTimestamp: &now, Annotations: map[string]string{certificateAnnotation: s1}},
		},
		"remove phase 2 with dropped deployment now owned by another app": {
			recordEntries: []string{"Deployment.apps/shop-old", "Secret/" + s1},
			hasLiveWork:   false,
			otherDeploy:   true,
			secretMeta:    metav1.ObjectMeta{Name: s1, Namespace: ns, DeletionTimestamp: &now, Annotations: map[string]string{certificateAnnotation: s1}},
		},
		"remove phase 2 with dropped CRD resource lost on list": {
			recordEntries: []string{"Widget.example.io/w1", "Secret/" + s1},
			hasLiveWork:   false,
			secretMeta:    metav1.ObjectMeta{Name: s1, Namespace: ns, DeletionTimestamp: &now, Annotations: map[string]string{certificateAnnotation: s1}},
		},
		"app-owned secret carrying certificate annotation": {
			recordEntries: []string{"Deployment.apps/shop-web", "Service/shop-web", "Ingress.networking.k8s.io/shop-web", "Secret/" + secretOf("shop")},
			hasLiveWork:   true,
			secretMeta:    metav1.ObjectMeta{Name: secretOf("shop"), Namespace: ns, DeletionTimestamp: &now, Labels: map[string]string{appLabel: "shop"}, Annotations: map[string]string{certificateAnnotation: "x"}},
		},
		"unlabelled secret without certificate annotation": {
			recordEntries: []string{"Deployment.apps/shop-web", "Service/shop-web", "Ingress.networking.k8s.io/shop-web", "Secret/" + s1},
			hasLiveWork:   true,
			secretMeta:    metav1.ObjectMeta{Name: s1, Namespace: ns, DeletionTimestamp: &now},
		},
	} {
		t.Run(name, func(t *testing.T) {
			writeJSON := func(w http.ResponseWriter, code int, v any) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(code)
				_ = json.NewEncoder(w).Encode(v)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api":
					writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
				case "/api/v1":
					writeJSON(w, 200, metav1.APIResourceList{
						GroupVersion: "v1",
						APIResources: []metav1.APIResource{
							{Name: "namespaces", Namespaced: false, Kind: "Namespace"},
							{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"},
							{Name: "secrets", Namespaced: true, Kind: "Secret"},
							{Name: "services", Namespaced: true, Kind: "Service"},
							{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim"},
						},
					})
				case "/apis":
					writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{
						{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
						{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
						{Name: "example.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "example.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "example.io/v1", Version: "v1"}},
					}})
				case "/apis/apps/v1":
					writeJSON(w, 200, metav1.APIResourceList{
						GroupVersion: "apps/v1",
						APIResources: []metav1.APIResource{
							{Name: "deployments", Namespaced: true, Kind: "Deployment"},
							{Name: "statefulsets", Namespaced: true, Kind: "StatefulSet"},
						},
					})
				case "/apis/networking.k8s.io/v1":
					writeJSON(w, 200, metav1.APIResourceList{
						GroupVersion: "networking.k8s.io/v1",
						APIResources: []metav1.APIResource{{Name: "ingresses", Namespaced: true, Kind: "Ingress"}},
					})
				case "/apis/example.io/v1":
					writeJSON(w, 200, metav1.APIResourceList{
						GroupVersion: "example.io/v1",
						APIResources: []metav1.APIResource{{Name: "widgets", Namespaced: true, Kind: "Widget"}},
					})
				case "/api/v1/namespaces/" + ns:
					writeJSON(w, 200, corev1.Namespace{
						TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
						ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod"}},
					})
				case "/api/v1/namespaces/" + ns + "/configmaps/" + recordOf("shop"):
					writeJSON(w, 200, corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{Name: recordOf("shop"), Namespace: ns, Labels: map[string]string{appLabel: "shop"}},
						Data:       map[string]string{"objects": strings.Join(tc.recordEntries, "\n")},
					})
				case "/api/v1/namespaces/" + ns + "/configmaps":
					writeJSON(w, 200, metav1.PartialObjectMetadataList{
						TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
						Items:    []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{Name: recordOf("shop"), Namespace: ns, Labels: map[string]string{appLabel: "shop"}}}},
					})
				case "/apis/networking.k8s.io/v1/namespaces/" + ns + "/ingresses":
					if strings.Contains(r.Header.Get("Accept"), "PartialObjectMetadataList") {
						var items []metav1.PartialObjectMetadata
						if tc.hasLiveWork {
							items = append(items, metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: ns, Labels: map[string]string{appLabel: "shop"}}})
						}
						writeJSON(w, 200, metav1.PartialObjectMetadataList{TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"}, Items: items})
						return
					}
					writeJSON(w, 200, networkingv1.IngressList{})
				case "/api/v1/namespaces/" + ns + "/secrets":
					writeJSON(w, 200, metav1.PartialObjectMetadataList{
						TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
						Items:    []metav1.PartialObjectMetadata{{ObjectMeta: tc.secretMeta}},
					})
				case "/apis/apps/v1/namespaces/" + ns + "/deployments":
					var items []metav1.PartialObjectMetadata
					if tc.hasLiveWork {
						items = append(items, metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: ns, Labels: map[string]string{appLabel: "shop"}}})
					}
					if tc.otherDeploy {
						items = append(items, metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "shop-old", Namespace: ns, Labels: map[string]string{appLabel: "other"}}})
					}
					writeJSON(w, 200, metav1.PartialObjectMetadataList{TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"}, Items: items})
				case "/api/v1/namespaces/" + ns + "/services":
					var items []metav1.PartialObjectMetadata
					if tc.hasLiveWork {
						items = append(items, metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: ns, Labels: map[string]string{appLabel: "shop"}}})
					}
					writeJSON(w, 200, metav1.PartialObjectMetadataList{TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"}, Items: items})
				case "/apis/apps/v1/namespaces/" + ns + "/statefulsets":
					writeJSON(w, 200, appsv1.StatefulSetList{})
				case "/api/v1/namespaces/" + ns + "/persistentvolumeclaims":
					writeJSON(w, 200, corev1.PersistentVolumeClaimList{})
				default:
					writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
				}
			}))
			t.Cleanup(srv.Close)
			a, err := newAPI(&rest.Config{Host: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			app := model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers: []model.Container{{Name: "web", Image: "nginx:1", Port: 80, Hosts: []string{h1}, Replicas: 1}},
			}
			space, own, err := parsed(app)
			if err != nil {
				t.Fatal(err)
			}
			want := "shop is being removed; remove it again, then deploy it"
			if _, err := a.plan(t.Context(), app, space, own); err == nil || err.Error() != want {
				t.Fatalf("plan = %v, want %q", err, want)
			}
		})
	}
}

func TestDeployRechecksHostsAfterWaitServices(t *testing.T) {
	t.Parallel()
	var (
		mu             sync.Mutex
		servicesCalls  int
		appliedIngress bool
	)
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/api/v1/namespaces":
			writeJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{
				{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod"}}},
			}})
		case "/apis/networking.k8s.io/v1/ingresses":
			var items []networkingv1.Ingress
			if servicesCalls >= 2 {
				items = append(items, networkingv1.Ingress{
					ObjectMeta: metav1.ObjectMeta{Name: "blog-web", Namespace: "acme-prod", Labels: map[string]string{appLabel: "blog"}},
					Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shared.example.com"}}},
				})
			}
			writeJSON(w, 200, networkingv1.IngressList{Items: items})
		case "/apis/cert-manager.io/v1/clusterissuers/" + issuer:
			writeJSON(w, 200, map[string]any{
				"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer",
				"metadata": map[string]any{"name": issuer},
				"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
			})
		case "/apis/apps/v1/namespaces/cert-manager/deployments/cert-manager-webhook":
			writeJSON(w, 200, appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "cert-manager-webhook", Namespace: "cert-manager"},
				Status:     appsv1.DeploymentStatus{AvailableReplicas: 1},
			})
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik":
			writeJSON(w, 200, appsv1.DaemonSet{
				ObjectMeta: metav1.ObjectMeta{Name: "traefik", Namespace: "kube-system"},
				Status:     appsv1.DaemonSetStatus{DesiredNumberScheduled: 1, NumberAvailable: 1},
			})
		case "/api/v1/namespaces/kube-system/pods":
			servicesCalls++
			var pods []corev1.Pod
			if servicesCalls >= 2 {
				pods = append(pods, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "svclb-traefik", Namespace: "kube-system"}})
			}
			writeJSON(w, 200, corev1.PodList{Items: pods})
		default:
			if strings.Contains(r.URL.Path, "/ingresses") && (r.Method == http.MethodPatch || r.Method == http.MethodPost) {
				appliedIngress = true
			}
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "nginx:1", Port: 80, Hosts: []string{"shared.example.com"}, Replicas: 1}},
	}
	var steps []orchestrator.Step
	err = b.Deploy(t.Context(), app, func(p orchestrator.Progress) { steps = append(steps, p.Step) })
	want := "containers: web: hosts: shared.example.com is a host of acme/prod/blog already; give another host"
	if err == nil || err.Error() != want {
		t.Fatalf("Deploy = %v, want %q", err, want)
	}
	if !slices.Contains(steps, orchestrator.Applying) || appliedIngress {
		t.Errorf("Deploy should enter Applying before re-checking hosts and apply nothing (steps=%v, applied=%t)", steps, appliedIngress)
	}
}

func TestCheckHostsEdgeCasesAndFailClosed(t *testing.T) {
	t.Parallel()
	t.Run("same-namespace conflicts, CRD-owned own ingress, fast paths, and errors", func(t *testing.T) {
		var (
			mu          sync.Mutex
			calls       []string
			failIngress bool
			failDynamic bool
		)
		writeJSON := func(w http.ResponseWriter, code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		ingresses := []networkingv1.Ingress{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "blog-web", Namespace: "acme-prod", Labels: map[string]string{appLabel: "blog"}},
				Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "samens.example.com"}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "foreign-web", Namespace: "acme-prod"},
				Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "unlabelled.example.com"}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name: "crd-owned", Namespace: "acme-prod",
					OwnerReferences: []metav1.OwnerReference{{APIVersion: "example.io/v1", Kind: "Widget", Name: "w1", Controller: new(true)}},
				},
				Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "crd-own.example.com"}}},
			},
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			calls = append(calls, r.URL.Path)
			fi, fd := failIngress, failDynamic
			mu.Unlock()
			switch r.URL.Path {
			case "/api/v1/namespaces":
				writeJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{
					{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod"}}},
				}})
			case "/apis/networking.k8s.io/v1/ingresses":
				if fi {
					writeJSON(w, 500, apierrors.NewInternalError(errors.New("boom")).Status())
					return
				}
				writeJSON(w, 200, networkingv1.IngressList{Items: ingresses})
			case "/apis":
				writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
					Name: "example.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "example.io/v1", Version: "v1"}},
					PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "example.io/v1", Version: "v1"},
				}}})
			case "/apis/example.io/v1":
				writeJSON(w, 200, metav1.APIResourceList{
					GroupVersion: "example.io/v1",
					APIResources: []metav1.APIResource{{Name: "widgets", Namespaced: true, Kind: "Widget"}},
				})
			case "/apis/example.io/v1/namespaces/acme-prod/widgets/w1":
				if fd {
					writeJSON(w, 500, apierrors.NewInternalError(errors.New("crd read failed")).Status())
					return
				}
				writeJSON(w, 200, map[string]any{
					"apiVersion": "example.io/v1", "kind": "Widget",
					"metadata": map[string]any{"name": "w1", "namespace": "acme-prod", "labels": map[string]any{appLabel: "shop"}},
				})
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		a, err := newAPI(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		_, b := a, func() *Backend {
			bk, err := New(&rest.Config{Host: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			return bk
		}()
		appWith := func(hosts ...string) model.App {
			return model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers: []model.Container{{Name: "web", Image: "nginx:1", Port: 80, Hosts: hosts, Replicas: 1}},
			}
		}

		if err := a.checkHosts(t.Context(), appWith()); err != nil {
			t.Fatalf("no hosts: %v", err)
		}
		mu.Lock()
		nNoHostCalls := len(calls)
		calls = nil
		mu.Unlock()
		if nNoHostCalls != 0 {
			t.Errorf("checkHosts with no hosts made %d API calls, want 0", nNoHostCalls)
		}

		if err, want := a.checkHosts(t.Context(), appWith("samens.example.com")), "containers: web: hosts: samens.example.com is a host of acme/prod/blog already; give another host"; err == nil || err.Error() != want {
			t.Errorf("same-ns another app = %v, want %q", err, want)
		}
		mu.Lock()
		for _, p := range calls {
			if p == "/api/v1/services" {
				t.Errorf("custom-host check without domain listed /api/v1/services")
			}
		}
		mu.Unlock()

		if err, want := a.checkHosts(t.Context(), appWith("unlabelled.example.com")), "containers: web: hosts: unlabelled.example.com is a host of acme-prod already; give another host"; err == nil || err.Error() != want {
			t.Errorf("same-ns unlabelled foreign = %v, want %q", err, want)
		}
		if err := a.checkHosts(t.Context(), appWith("crd-own.example.com")); err != nil {
			t.Errorf("same-ns CRD-owned own ingress refused: %v", err)
		}

		mu.Lock()
		failDynamic = true
		mu.Unlock()
		if err := a.checkHosts(t.Context(), appWith("crd-own.example.com")); err == nil {
			t.Errorf("lineage error did not fail closed")
		}
		mu.Lock()
		failDynamic = false
		failIngress = true
		mu.Unlock()
		if err := a.checkHosts(t.Context(), appWith("free.example.com")); err == nil || !strings.Contains(err.Error(), "listing the hosts that are served") {
			t.Errorf("ingresses list failure = %v, want wrapped error", err)
		}
		mu.Lock()
		failIngress = false
		mu.Unlock()

		cause := errors.New("operator stopped")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		if err := b.CheckOnCluster(ctx, appWith("free.example.com")); !errors.Is(err, cause) {
			t.Errorf("CheckOnCluster on cancelled ctx = %v, want cause %v", err, cause)
		}
	})
}

func TestCertificateMultipleCustomHostsChallengeStaleGenAndCancel(t *testing.T) {
	t.Parallel()
	h1, h2, hDef := "shop.example.com", "www.shop.example.com", "shop-web.c1.example.com"
	s1, s2, sDef := tlsSecret("shop", "web", h1), tlsSecret("shop", "web", h2), defaultHostSecret("shop", "web")
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("stopped waiting")
	var polls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/namespaces/acme-prod":
			writeJSON(w, 200, corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod"}}})
		case r.URL.Path == "/api/v1/namespaces/acme-prod/configmaps/"+recordOf("shop"):
			writeJSON(w, 200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: recordOf("shop"), Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}}})
		case strings.HasSuffix(r.URL.Path, "/ingresses"):
			writeJSON(w, 200, networkingv1.IngressList{Items: []networkingv1.Ingress{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}},
					Spec: networkingv1.IngressSpec{
						TLS:   []networkingv1.IngressTLS{{Hosts: []string{h1}, SecretName: s1}, {Hosts: []string{h2}, SecretName: s2}},
						Rules: []networkingv1.IngressRule{{Host: h1}, {Host: h2}},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "shop-web.default-host", Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}},
					Spec: networkingv1.IngressSpec{
						TLS:   []networkingv1.IngressTLS{{Hosts: []string{hDef}, SecretName: sDef}},
						Rules: []networkingv1.IngressRule{{Host: hDef}},
					},
				},
			}})
		case strings.HasSuffix(r.URL.Path, "/certificates"):
			polls++
			if polls >= 2 {
				cancel(cause)
			}
			writeJSON(w, 200, map[string]any{
				"apiVersion": "cert-manager.io/v1", "kind": "CertificateList",
				"items": []any{
					map[string]any{
						"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
						"metadata": map[string]any{"name": s1, "namespace": "acme-prod", "generation": int64(2)},
						"spec":     map[string]any{"dnsNames": []any{h1}},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(2)}}},
					},
					map[string]any{
						"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
						"metadata": map[string]any{"name": s2, "namespace": "acme-prod", "generation": int64(1)},
						"spec":     map[string]any{"dnsNames": []any{h2}},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "False", "message": "Issuing"}}},
					},
					map[string]any{
						"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
						"metadata": map[string]any{"name": sDef, "namespace": "acme-prod", "generation": int64(2)},
						"spec":     map[string]any{"dnsNames": []any{hDef}},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(1)}}},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/challenges"):
			writeJSON(w, 200, map[string]any{
				"apiVersion": "acme.cert-manager.io/v1", "kind": "ChallengeList",
				"items": []any{map[string]any{
					"apiVersion": "acme.cert-manager.io/v1", "kind": "Challenge",
					"metadata": map[string]any{"name": "ch-h2", "namespace": "acme-prod"},
					"spec":     map[string]any{"dnsName": h2},
					"status":   map[string]any{"presented": true, "state": "pending"},
				}},
			})
		default:
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	var events []orchestrator.Progress
	err = b.Certificate(ctx, model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}, []string{h1, h2, hDef}, func(p orchestrator.Progress) {
		events = append(events, p)
	})
	if !errors.Is(err, cause) {
		t.Fatalf("Certificate = %v, want cause %v", err, cause)
	}
	saw := map[string]string{}
	failed := map[string]bool{}
	for _, e := range events {
		if e.Item == "" {
			continue
		}
		if e.Outcome == orchestrator.Failed {
			failed[e.Item] = true
		} else {
			saw[e.Item] = e.State
		}
	}
	if saw[h1] != "issued" || saw[h2] != "waiting for the challenge" || saw[hDef] != "requested" {
		t.Errorf("states = %v, want h1=issued h2=waiting for the challenge hDef=requested", saw)
	}
	if failed[h1] || !failed[h2] || !failed[hDef] {
		t.Errorf("failed = %v, want only h2 and hDef failed", failed)
	}
}

func TestAppsDeduplicationSolverAndMultiContainer(t *testing.T) {
	t.Parallel()
	namespaces := []corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod"}}},
	}
	configMaps := []corev1.ConfigMap{
		{ObjectMeta: metav1.ObjectMeta{Name: recordOf("shop"), Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}}},
	}
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "shop-api", Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "api.example.com"}, {Host: ""}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Namespace: "acme-prod", Labels: map[string]string{appLabel: "shop"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop.example.com"}, {Host: "api.example.com"}, {Host: "www.shop.example.com"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver", Namespace: "acme-prod", Labels: map[string]string{solverLabel: "true"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "solver.example.com"}}},
		},
	}
	_, b := newFakeClusterAPI(t, namespaces, nil, ingresses, nil, configMaps)
	apps, err := b.Apps(t.Context())
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	want := []string{"api.example.com", "shop.example.com", "www.shop.example.com"}
	if len(apps) != 1 || !slices.Equal(apps[0].Hosts, want) {
		t.Fatalf("Apps = %+v, want hosts %v", apps, want)
	}
}
