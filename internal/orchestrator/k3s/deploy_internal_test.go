package k3s

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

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
		err := a.objects().put(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), putOptions{})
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
		err := a.objects().put(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), putOptions{})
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
		if err := a.objects().put(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), putOptions{}); err != nil {
			t.Fatalf("put: %v", err)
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
		err := a.objects().put(ctx, makeTestDeployment("", "", recreateStrategy, "shop"), putOptions{})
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
		err := a.objects().put(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), putOptions{})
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
		err := a.objects().put(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), putOptions{check: func(live *unstructured.Unstructured) error {
			if live.GetLabels()[appLabel] != "shop" {
				return errors.New("owned by other")
			}
			return nil
		}})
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
				if err := a.objects().put(t.Context(), makeTestDeployment("", "", recreateStrategy, "shop"), putOptions{}); err == nil {
					t.Fatal("expected error on simulated crash")
				}
				if err := a.objects().put(t.Context(), makeTestDeployment("", "", tc.strategy, "shop"), putOptions{}); err != nil {
					t.Fatalf("rerun put: %v", err)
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
				if err := a.objects().put(t.Context(), makeTestDeployment("", "", tc.wantStrategy, "shop"), putOptions{}); err != nil {
					t.Fatalf("put: %v", err)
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
			items := configMaps
			if sel := r.URL.Query().Get("labelSelector"); sel == defaultHostsLabel+"=true" {
				items = nil
				for _, cm := range configMaps {
					if cm.Labels[defaultHostsLabel] == "true" {
						items = append(items, cm)
					}
				}
			}
			writeJSON(w, 200, corev1.ConfigMapList{Items: items})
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
		case "/api/v1/persistentvolumeclaims":
			writeJSON(w, 200, corev1.PersistentVolumeClaimList{})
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
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-asker", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "asker"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-blog", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "blog"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-staging-shop", Labels: map[string]string{projectLabel: "acme", environmentLabel: "staging", appLabel: "shop"}}},
	}
	configMaps := []corev1.ConfigMap{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: appStateName, Namespace: "acme-prod-asker",
				Labels: map[string]string{appLabel: "asker", defaultHostsLabel: "true"},
			},
			Data: map[string]string{
				"objects":       "Service/web",
				"default-hosts": `[{"route":"web","paths":[{"path":"/","container":"web","port":80}]}]`,
			},
		},
	}
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-blog", Labels: map[string]string{appLabel: "blog"}},
			Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{
				{Host: "blog.example.com"},
				{Host: "www.blog.example.com"},
				{Host: "shop-web.c1.example.com"},
			}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-own", Namespace: "acme-staging-shop", Labels: map[string]string{solverLabel: "true"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "staging.example.com"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-other", Namespace: "acme-prod-blog", Labels: map[string]string{solverLabel: "true"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "other-solver.example.com"}}},
		},
	}
	a, _ := newFakeClusterAPI(t, namespaces, nil, ingresses, nil, configMaps)

	for name, tc := range map[string]struct {
		app     model.App
		wantErr string
	}{
		"second custom route host served by another app without domain": {
			app: model.App{
				Project: "acme", Environment: "staging", Name: "shop",
				Containers: []model.Container{{Name: "web", Port: 80}},
				Routes: []model.Route{
					{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
					{Name: "clash", Host: "www.blog.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				},
			},
			wantErr: "route clash: host: www.blog.example.com is a host of acme/prod/blog already; give another host",
		},
		"custom host matching another app default host under domain": {
			app: model.App{
				Project: "acme", Environment: "staging", Name: "shop", Domain: "c1.example.com",
				Containers: []model.Container{{Name: "web", Port: 80}},
				Routes:     []model.Route{{Name: "web", Host: "asker-web.c1.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			},
			wantErr: "route web: host: asker-web.c1.example.com is the default host of acme/prod/asker's web already; give another host",
		},
		"default host matching custom host of another app": {
			app: model.App{
				Project: "acme", Environment: "staging", Name: "shop", Domain: "c1.example.com",
				Containers: []model.Container{{Name: "web", Port: 80}},
				Routes:     []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			},
			wantErr: "route web: default host: shop-web.c1.example.com is a host of acme/prod/blog already; rename the app or the route",
		},
		"redeploying same app with its own hosts succeeds": {
			app: model.App{
				Project: "acme", Environment: "prod", Name: "blog",
				Containers: []model.Container{{Name: "web", Port: 80}},
				Routes: []model.Route{
					{Name: "site", Host: "blog.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
					{Name: "www", Host: "www.blog.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
					{Name: "extra", Host: "extra.blog.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				},
			},
			wantErr: "",
		},
		"same-namespace solver ingress is ignored": {
			app: model.App{
				Project: "acme", Environment: "staging", Name: "shop",
				Containers: []model.Container{{Name: "web", Port: 80}},
				Routes:     []model.Route{{Name: "web", Host: "staging.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			},
			wantErr: "",
		},
		"other-namespace solver ingress is refused": {
			app: model.App{
				Project: "acme", Environment: "staging", Name: "shop",
				Containers: []model.Container{{Name: "web", Port: 80}},
				Routes:     []model.Route{{Name: "web", Host: "other-solver.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			},
			wantErr: "route web: host: other-solver.example.com is a host of acme-prod-blog already; give another host",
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
	s1, s2, sDef := tlsSecret("web", h1), tlsSecret("web", h2), defaultHostSecret("web")
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
			Spec: networkingv1.IngressSpec{
				TLS: []networkingv1.IngressTLS{
					{Hosts: []string{h1}, SecretName: s1},
					{Hosts: []string{h2}, SecretName: s2},
				},
				Rules: []networkingv1.IngressRule{{Host: h1}, {Host: h2}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "preview", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop", defaultHostLabel: "true"}},
			Spec: networkingv1.IngressSpec{
				TLS:   []networkingv1.IngressTLS{{Hosts: []string{hDef}, SecretName: sDef}},
				Rules: []networkingv1.IngressRule{{Host: hDef}},
			},
		},
	}
	certs := []unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
			"metadata": map[string]any{"name": s1, "namespace": "acme-prod-shop", "generation": int64(1)},
			"spec":     map[string]any{"dnsNames": []any{h1}},
			"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(1)}}},
		}},
		{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
			"metadata": map[string]any{"name": s2, "namespace": "acme-prod-shop", "generation": int64(1)},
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
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"}}},
	}
	configMaps := []corev1.ConfigMap{
		{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}}},
	}
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop.example.com"}, {Host: "www.shop.example.com"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "preview", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop", defaultHostLabel: "true"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop-web.c1.example.com"}}},
		},
	}
	_, b := newFakeClusterAPI(t, namespaces, nil, ingresses, nil, configMaps)
	apps, err := b.Apps(t.Context())
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	wantHosts := []string{"shop-web.c1.example.com", "shop.example.com", "www.shop.example.com"}
	if len(apps) != 1 || !slices.Equal(apps[0].Hosts, wantHosts) {
		t.Fatalf("Apps = %+v, want single app with hosts %v", apps, wantHosts)
	}
}

func TestPlanAllowsDroppedTerminatingPVCAndRefusesTerminatingRecordOrPlannedObject(t *testing.T) {
	t.Parallel()
	ns := "acme-prod-shop"
	now := metav1.Now()
	for name, tc := range map[string]struct {
		recordEntries []string
		terminating   string
		wantErr       string
	}{
		"dropped terminating PVC is allowed": {
			recordEntries: []string{"Deployment.apps/web", "PersistentVolumeClaim/web-old"},
			terminating:   "pvc",
			wantErr:       "",
		},
		"terminating record refuses deploy": {
			recordEntries: []string{"Deployment.apps/web"},
			terminating:   "record",
			wantErr:       "configmap/app-state is being deleted; deploy shop once it is gone",
		},
		"terminating planned deployment refuses deploy": {
			recordEntries: nil,
			terminating:   "deployment",
			wantErr:       "deployment/web is being deleted; deploy shop once it is gone",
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
							{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim"},
						},
					})
				case "/apis":
					writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{
						{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
					}})
				case "/apis/apps/v1":
					writeJSON(w, 200, metav1.APIResourceList{
						GroupVersion: "apps/v1",
						APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment"}},
					})
				case "/api/v1/namespaces/" + ns:
					writeJSON(w, 200, corev1.Namespace{
						TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
						ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"}},
					})
				case "/api/v1/namespaces/" + ns + "/configmaps/" + appStateName:
					writeJSON(w, 200, corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, Labels: map[string]string{appLabel: "shop"}},
						Data:       map[string]string{"objects": strings.Join(tc.recordEntries, "\n")},
					})
				case "/api/v1/namespaces/" + ns + "/configmaps":
					item := metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, Labels: map[string]string{appLabel: "shop"}}}
					if tc.terminating == "record" {
						item.DeletionTimestamp = &now
					}
					writeJSON(w, 200, metav1.PartialObjectMetadataList{
						TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
						Items:    []metav1.PartialObjectMetadata{item},
					})
				case "/apis/apps/v1/namespaces/" + ns + "/deployments":
					item := metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns, Labels: map[string]string{appLabel: "shop"}}}
					if tc.terminating == "deployment" {
						item.DeletionTimestamp = &now
					}
					writeJSON(w, 200, metav1.PartialObjectMetadataList{
						TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
						Items:    []metav1.PartialObjectMetadata{item},
					})
				case "/api/v1/namespaces/" + ns + "/persistentvolumeclaims":
					var items []metav1.PartialObjectMetadata
					if tc.terminating == "pvc" {
						items = append(items, metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "web-old", Namespace: ns, DeletionTimestamp: &now}})
					}
					writeJSON(w, 200, metav1.PartialObjectMetadataList{
						TypeMeta: metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadataList"},
						Items:    items,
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
			app := model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
			}
			space, own, err := objectsOf(app)
			if err != nil {
				t.Fatal(err)
			}
			_, err = a.plan(t.Context(), app, space, own, nil)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("plan = %v, want nil", err)
				}
				return
			}
			if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("plan = %v, want %q", err, tc.wantErr)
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
				{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-blog", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "blog"}}},
			}})
		case "/apis/networking.k8s.io/v1/ingresses":
			var items []networkingv1.Ingress
			if servicesCalls >= 2 {
				items = append(items, networkingv1.Ingress{
					ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-blog", Labels: map[string]string{appLabel: "blog"}},
					Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shared.example.com"}}},
				})
			}
			writeJSON(w, 200, networkingv1.IngressList{Items: items})
		case "/apis/cert-manager.io/v1/clusterissuers/" + defaultIssuerName:
			writeJSON(w, 200, map[string]any{
				"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer",
				"metadata": map[string]any{"name": defaultIssuerName},
				"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
			})
		case "/apis/apps/v1/namespaces/cert-manager/deployments/cert-manager-webhook":
			writeJSON(w, 200, appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "cert-manager-webhook", Namespace: "cert-manager"},
				Status:     appsv1.DeploymentStatus{AvailableReplicas: 1},
			})
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/traefik":
			writeJSON(w, 200, appsv1.DaemonSet{
				ObjectMeta: metav1.ObjectMeta{Name: "traefik", Namespace: "kube-system", Generation: 1},
				Spec: appsv1.DaemonSetSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{
								Name: "traefik",
								Args: []string{"--providers.kubernetesingress.strictprefixmatching=true"},
							}},
						},
					},
				},
				Status: appsv1.DaemonSetStatus{
					ObservedGeneration:     1,
					DesiredNumberScheduled: 1,
					UpdatedNumberScheduled: 1,
					NumberAvailable:        1,
				},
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
		Containers: []model.Container{{Name: "web", Image: "nginx:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: "web", Host: "shared.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	var steps []orchestrator.Step
	err = b.Deploy(t.Context(), app, func(p orchestrator.Progress) { steps = append(steps, p.Step) })
	want := "route web: host: shared.example.com is a host of acme/prod/blog already; give another host"
	if err == nil || err.Error() != want {
		t.Fatalf("Deploy = %v, want %q", err, want)
	}
	if !slices.Contains(steps, orchestrator.Applying) || appliedIngress {
		t.Errorf("Deploy should enter Applying before re-checking hosts and apply nothing (steps=%v, applied=%t)", steps, appliedIngress)
	}
}

func TestCheckHostsEdgeCasesAndFailClosed(t *testing.T) {
	t.Parallel()
	t.Run("cross-namespace conflicts, fast paths, and errors", func(t *testing.T) {
		var (
			mu          sync.Mutex
			calls       []string
			failIngress bool
		)
		writeJSON := func(w http.ResponseWriter, code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		ingresses := []networkingv1.Ingress{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-blog", Labels: map[string]string{appLabel: "blog"}},
				Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "otherapp.example.com"}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "foreign-web", Namespace: "foreign-ns"},
				Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "unlabelled.example.com"}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
				Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "own.example.com"}}},
			},
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			calls = append(calls, r.URL.Path)
			fi := failIngress
			mu.Unlock()
			switch r.URL.Path {
			case "/api/v1/namespaces":
				writeJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{
					{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-blog", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "blog"}}},
					{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"}}},
				}})
			case "/apis/networking.k8s.io/v1/ingresses":
				if fi {
					writeJSON(w, 500, apierrors.NewInternalError(errors.New("boom")).Status())
					return
				}
				writeJSON(w, 200, networkingv1.IngressList{Items: ingresses})
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		a, err := newAPI(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		b, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		appWith := func(hosts ...string) model.App {
			var routes []model.Route
			for i, h := range hosts {
				routes = append(routes, model.Route{
					Name:  fmt.Sprintf("r%d", i),
					Host:  h,
					Paths: []model.RoutePath{{Path: "/", Container: "web"}},
				})
			}
			return model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers: []model.Container{{Name: "web", Image: "nginx:1", Port: 80, Replicas: 1}},
				Routes:     routes,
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

		if err, want := a.checkHosts(t.Context(), appWith("otherapp.example.com")), "route r0: host: otherapp.example.com is a host of acme/prod/blog already; give another host"; err == nil || err.Error() != want {
			t.Errorf("other-app conflict = %v, want %q", err, want)
		}
		mu.Lock()
		for _, p := range calls {
			if p == "/api/v1/configmaps" {
				t.Errorf("custom-host check without domain listed /api/v1/configmaps")
			}
		}
		mu.Unlock()

		if err, want := a.checkHosts(t.Context(), appWith("unlabelled.example.com")), "route r0: host: unlabelled.example.com is a host of foreign-ns already; give another host"; err == nil || err.Error() != want {
			t.Errorf("foreign namespace = %v, want %q", err, want)
		}
		if err := a.checkHosts(t.Context(), appWith("own.example.com")); err != nil {
			t.Errorf("own-namespace ingress refused: %v", err)
		}

		mu.Lock()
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
	s1, s2, sDef := tlsSecret("web", h1), tlsSecret("web", h2), defaultHostSecret("web")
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
		case r.URL.Path == "/api/v1/namespaces/acme-prod-shop":
			writeJSON(w, 200, corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"}}})
		case r.URL.Path == "/api/v1/namespaces/acme-prod-shop/configmaps/"+appStateName:
			writeJSON(w, 200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}}})
		case strings.HasSuffix(r.URL.Path, "/ingresses"):
			writeJSON(w, 200, networkingv1.IngressList{Items: []networkingv1.Ingress{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
					Spec: networkingv1.IngressSpec{
						TLS:   []networkingv1.IngressTLS{{Hosts: []string{h1}, SecretName: s1}, {Hosts: []string{h2}, SecretName: s2}},
						Rules: []networkingv1.IngressRule{{Host: h1}, {Host: h2}},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "preview", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop", defaultHostLabel: "true"}},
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
						"metadata": map[string]any{"name": s1, "namespace": "acme-prod-shop", "generation": int64(2)},
						"spec":     map[string]any{"dnsNames": []any{h1}},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(2)}}},
					},
					map[string]any{
						"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
						"metadata": map[string]any{"name": s2, "namespace": "acme-prod-shop", "generation": int64(1)},
						"spec":     map[string]any{"dnsNames": []any{h2}},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "False", "message": "Issuing"}}},
					},
					map[string]any{
						"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
						"metadata": map[string]any{"name": sDef, "namespace": "acme-prod-shop", "generation": int64(2)},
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
					"metadata": map[string]any{"name": "ch-h2", "namespace": "acme-prod-shop"},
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
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"}}},
	}
	configMaps := []corev1.ConfigMap{
		{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}}},
	}
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "api.example.com"}, {Host: ""}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop.example.com"}, {Host: "api.example.com"}, {Host: "www.shop.example.com"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver", Namespace: "acme-prod-shop", Labels: map[string]string{solverLabel: "true"}},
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

func TestRemainingSanitizesControlCharactersAndBoundsLength(t *testing.T) {
	t.Parallel()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", Finalizers: []string{"example.test/f\x1b[31m\n1"}},
		Status: corev1.NamespaceStatus{
			Conditions: []corev1.NamespaceCondition{
				{
					Type:    corev1.NamespaceContentRemaining,
					Status:  corev1.ConditionTrue,
					Message: "Some resources are remaining: pods.\x1b[2J\nhas 1\tresource " + strings.Repeat("x", maxConditionMessage+50),
				},
			},
		},
	}
	got := remaining(ns)
	if len(got) == 0 || len(got) > maxConditionMessage {
		t.Fatalf("len(remaining) = %d, want in (0, %d]: %q", len(got), maxConditionMessage, got)
	}
	if strings.ContainsAny(got, "\x1b\n\r\t") {
		t.Errorf("remaining contains control characters: %q", got)
	}
	if !strings.HasPrefix(got, "pods. [2J has 1 resource ") {
		t.Errorf("remaining = %q, want sanitized prefix", got)
	}
}

func TestAppNamespaceAndRemoveRejectEmptyAppRefComponents(t *testing.T) {
	t.Parallel()
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []model.AppRef{
		{Project: "", Environment: "prod", Name: "shop"},
		{Project: "acme", Environment: "", Name: "shop"},
		{Project: "acme", Environment: "prod", Name: ""},
	} {
		var told []orchestrator.Progress
		if err := b.Remove(t.Context(), ref, func(p orchestrator.Progress) { told = append(told, p) }); !errors.Is(err, orchestrator.ErrNoApp) || len(told) != 0 {
			t.Errorf("Remove(%+v) = %v, told %+v; want ErrNoApp and nothing told", ref, err, told)
		}
		if err := b.Logs(t.Context(), ref, orchestrator.LogOptions{}, io.Discard); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Logs(%+v) = %v, want ErrNoApp", ref, err)
		}
		if err := b.Certificate(t.Context(), ref, []string{"shop.example.test"}, func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Certificate(%+v) = %v, want ErrNoApp", ref, err)
		}
	}
	if calls != 0 {
		t.Errorf("incomplete AppRefs made %d API calls, want 0", calls)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "acme--shop", Labels: map[string]string{projectLabel: "acme", appLabel: "shop"}}}
	if matchesAppNamespace(ns, model.AppRef{Project: "acme", Environment: "", Name: "shop"}) {
		t.Error("matchesAppNamespace matched an empty environment component")
	}
}

func TestOrphanedAndTerminatingNamespacesAgreeAcrossAppsEnvironmentsRemoveAndLogs(t *testing.T) {
	t.Parallel()
	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	nsName := namespaceOf(ref)
	var mu sync.Mutex
	deleted := false
	terminating := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		isDeleted, isTerm := deleted, terminating
		mu.Unlock()
		writeJSON := func(code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		nsObj := corev1.Namespace{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
			ObjectMeta: metav1.ObjectMeta{
				Name: nsName, UID: "uid-1", ResourceVersion: "1",
				Labels: appLabels(ref),
			},
		}
		if isTerm {
			now := metav1.Now()
			nsObj.DeletionTimestamp = &now
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces":
			items := []corev1.Namespace{}
			if !isDeleted {
				items = append(items, nsObj)
			}
			writeJSON(200, corev1.NamespaceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "NamespaceList"}, Items: items})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+nsName:
			if isDeleted {
				writeJSON(404, apierrors.NewNotFound(corev1.Resource("namespaces"), nsName).Status())
				return
			}
			writeJSON(200, nsObj)
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/"+nsName:
			mu.Lock()
			deleted = true
			mu.Unlock()
			writeJSON(200, nsObj)
		case r.Method == http.MethodGet && (strings.HasSuffix(r.URL.Path, "/configmaps") ||
			strings.HasSuffix(r.URL.Path, "/deployments") ||
			strings.HasSuffix(r.URL.Path, "/replicasets") ||
			strings.HasSuffix(r.URL.Path, "/statefulsets") ||
			strings.HasSuffix(r.URL.Path, "/daemonsets") ||
			strings.HasSuffix(r.URL.Path, "/cronjobs") ||
			strings.HasSuffix(r.URL.Path, "/jobs") ||
			strings.HasSuffix(r.URL.Path, "/replicationcontrollers") ||
			strings.HasSuffix(r.URL.Path, "/ingresses") ||
			strings.HasSuffix(r.URL.Path, "/persistentvolumeclaims") ||
			strings.HasSuffix(r.URL.Path, "/pods")):
			writeJSON(200, map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{}})
		default:
			writeJSON(404, apierrors.NewNotFound(corev1.Resource("objects"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	apps, err := b.Apps(t.Context())
	if err != nil || len(apps) != 1 || apps[0].Ref() != ref {
		t.Fatalf("Apps on orphaned namespace = %+v, %v; want [%s]", apps, err, ref)
	}
	envs, err := b.Environments(t.Context())
	if err != nil || !slices.Equal(envs, []model.EnvironmentRef{{Project: "acme", Name: "prod"}}) {
		t.Fatalf("Environments on orphaned namespace = %+v, %v", envs, err)
	}
	mu.Lock()
	terminating = true
	mu.Unlock()
	if err := b.Logs(t.Context(), ref, orchestrator.LogOptions{}, io.Discard); !errors.Is(err, orchestrator.ErrNoReplicas) {
		t.Fatalf("Logs on terminating namespace without record = %v, want ErrNoReplicas (not ErrNoApp)", err)
	}
	mu.Lock()
	terminating = false
	mu.Unlock()
	if err := b.Remove(t.Context(), ref, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove on orphaned namespace = %v", err)
	}
	if !deleted {
		t.Fatal("Remove did not delete the orphaned namespace")
	}
}

func TestAnothersPartitions(t *testing.T) {
	t.Parallel()
	app := model.App{Project: "shop-eu", Environment: "prod", Name: "web"}
	nsObj := func(labels map[string]string, terminating bool) *unstructured.Unstructured {
		o := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "Namespace",
			"metadata": map[string]any{"name": namespace(app)},
		}}
		if labels != nil {
			o.SetLabels(labels)
		}
		if terminating {
			now := metav1.Now()
			o.SetDeletionTimestamp(&now)
		}
		return o
	}
	for name, tc := range map[string]struct {
		live *unstructured.Unstructured
		want string
	}{
		"own active":              {nsObj(appLabels(app.Ref()), false), ""},
		"own terminating":         {nsObj(appLabels(app.Ref()), true), "the namespace shop-eu-prod-web is being removed; deploy web once it is gone"},
		"project/env split clash": {nsObj(map[string]string{projectLabel: "shop", environmentLabel: "eu-prod", appLabel: "web"}, false), orchestrator.AppTaken(model.AppRef{Project: "shop", Environment: "eu-prod", Name: "web"}, app.Ref()).Error()},
		"env/app split clash":     {nsObj(map[string]string{projectLabel: "shop", environmentLabel: "eu", appLabel: "prod-web"}, false), orchestrator.AppTaken(model.AppRef{Project: "shop", Environment: "eu", Name: "prod-web"}, app.Ref()).Error()},
		"2-label namespace":       {nsObj(map[string]string{projectLabel: "shop-eu", environmentLabel: "prod"}, false), "the cluster has a namespace shop-eu-prod-web that isn't shop-eu/prod/web's; name the project, the environment or the app otherwise"},
		"mismatched labels":       {nsObj(map[string]string{projectLabel: "other", environmentLabel: "main", appLabel: "api"}, false), "the cluster has a namespace shop-eu-prod-web that isn't shop-eu/prod/web's; name the project, the environment or the app otherwise"},
		"unlabelled namespace":    {nsObj(nil, false), "the cluster has a namespace shop-eu-prod-web that isn't shop-eu/prod/web's; name the project, the environment or the app otherwise"},
	} {
		t.Run(name, func(t *testing.T) {
			err := anothers(app, tc.live)
			if tc.want == "" && err != nil {
				t.Fatalf("anothers = %v, want nil", err)
			}
			if tc.want != "" && (err == nil || err.Error() != tc.want) {
				t.Fatalf("anothers = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestAskingReadsRecordsSkipsTerminatingAndFailsLoudlyOnMalformedData(t *testing.T) {
	t.Parallel()
	now := metav1.Now()
	liveRef := model.AppRef{Project: "acme", Environment: "prod", Name: "live"}
	termRef := model.AppRef{Project: "acme", Environment: "prod", Name: "term"}
	namespaces := []corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: namespaceOf(liveRef), Labels: appLabels(liveRef)}},
		{ObjectMeta: metav1.ObjectMeta{Name: namespaceOf(termRef), Labels: appLabels(termRef), DeletionTimestamp: &now}},
	}
	configMaps := []corev1.ConfigMap{
		{
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: namespaceOf(liveRef), Labels: map[string]string{appLabel: "live", defaultHostsLabel: "true"}},
			Data:       map[string]string{"default-hosts": `[{"route":"site","paths":[{"path":"/api","container":"api","port":3000},{"path":"/","container":"web","port":8080}]}]`},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: namespaceOf(termRef), Labels: map[string]string{appLabel: "term", defaultHostsLabel: "true"}},
			Data:       map[string]string{"default-hosts": `{malformed`},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "other-cm", Namespace: namespaceOf(liveRef), Labels: map[string]string{appLabel: "live", defaultHostsLabel: "true"}},
			Data:       map[string]string{"default-hosts": `{malformed`},
		},
	}
	_, b := newFakeClusterAPI(t, namespaces, nil, nil, nil, configMaps)
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	apps, err := a.appNamespaces(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.asking(t.Context(), apps, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantPaths := []routeBackend{{Path: "/", Container: "web", Port: 8080}, {Path: "/api", Container: "api", Port: 3000}}
	if len(got) != 1 || got[0].app != liveRef || got[0].route != "site" || !slices.Equal(got[0].paths, wantPaths) {
		t.Fatalf("asking = %+v, want single live site with sorted paths %+v", got, wantPaths)
	}

	for name, badJSON := range map[string]string{
		"empty data":        "",
		"malformed json":    "{not json",
		"empty list":        "[]",
		"bad route name":    `[{"route":"Bad","paths":[{"path":"/","container":"web","port":80}]}]`,
		"route too long":    `[{"route":"` + strings.Repeat("a", 47) + `","paths":[{"path":"/","container":"web","port":80}]}]`,
		"duplicate route":   `[{"route":"site","paths":[{"path":"/","container":"web","port":80}]},{"route":"site","paths":[{"path":"/api","container":"web","port":80}]}]`,
		"no paths":          `[{"route":"site","paths":[]}]`,
		"unclean path":      `[{"route":"site","paths":[{"path":"/api/","container":"web","port":80}]}]`,
		"acme challenge":    `[{"route":"site","paths":[{"path":"/.well-known/acme-challenge","container":"web","port":80}]}]`,
		"duplicate path":    `[{"route":"site","paths":[{"path":"/api","container":"web","port":80},{"path":"/api","container":"api","port":80}]}]`,
		"bad container":     `[{"route":"site","paths":[{"path":"/","container":"Web","port":80}]}]`,
		"port zero":         `[{"route":"site","paths":[{"path":"/","container":"web","port":0}]}]`,
		"port out of range": `[{"route":"site","paths":[{"path":"/","container":"web","port":70000}]}]`,
	} {
		t.Run("bad/"+name, func(t *testing.T) {
			badCM := []corev1.ConfigMap{{
				ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: namespaceOf(liveRef), Labels: map[string]string{appLabel: "live", defaultHostsLabel: "true"}},
				Data:       map[string]string{"default-hosts": badJSON},
			}}
			aBad, _ := newFakeClusterAPI(t, namespaces[:1], nil, nil, nil, badCM)
			if _, err := aBad.asking(t.Context(), apps, nil); err == nil {
				t.Errorf("asking accepted %s (%q)", name, badJSON)
			}
			otherRef := model.AppRef{Project: "acme", Environment: "prod", Name: "other"}
			if _, err := aBad.asking(t.Context(), apps, &otherRef); err == nil {
				t.Errorf("asking skipping unrelated %s accepted %s (%q)", otherRef, name, badJSON)
			}
			if skipped, err := aBad.asking(t.Context(), apps, &liveRef); err != nil || len(skipped) != 0 {
				t.Errorf("asking skipping %s: got %+v, %v; want empty slice and nil error", liveRef, skipped, err)
			}
		})
	}
}

func TestDefaultHostsJSONCanonicalOrder(t *testing.T) {
	t.Parallel()
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{
			{Name: "web", Port: 8080, Replicas: 1},
			{Name: "api", Port: 3000, Replicas: 1},
		},
		Routes: []model.Route{
			{Name: "custom", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/api", Container: "api"}, {Path: "/", Container: "web"}}},
		},
	}
	want := `[{"route":"site","paths":[{"path":"/","container":"web","port":8080},{"path":"/api","container":"api","port":3000}]}]`
	if got := defaultHostsJSON(app); got != want {
		t.Fatalf("defaultHostsJSON =\n%s\nwant\n%s", got, want)
	}
	app.Routes = app.Routes[:1]
	if got := defaultHostsJSON(app); got != "" {
		t.Fatalf("defaultHostsJSON with no default_host routes = %q, want empty", got)
	}
}

func TestServeDefaultHostsUnderRefusesCollidingPlannedRoutes(t *testing.T) {
	t.Parallel()
	ref1 := model.AppRef{Project: "acme", Environment: "prod", Name: "shop-a"}
	ref2 := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	namespaces := []corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: namespaceOf(ref1), Labels: appLabels(ref1)}},
		{ObjectMeta: metav1.ObjectMeta{Name: namespaceOf(ref2), Labels: appLabels(ref2)}},
	}
	configMaps := []corev1.ConfigMap{
		{
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: namespaceOf(ref1), Labels: map[string]string{appLabel: "shop-a", defaultHostsLabel: "true"}},
			Data:       map[string]string{"default-hosts": `[{"route":"b","paths":[{"path":"/","container":"web","port":80}]}]`},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: namespaceOf(ref2), Labels: map[string]string{appLabel: "shop", defaultHostsLabel: "true"}},
			Data:       map[string]string{"default-hosts": `[{"route":"a-b","paths":[{"path":"/","container":"web","port":80}]}]`},
		},
	}
	a, _ := newFakeClusterAPI(t, namespaces, nil, nil, nil, configMaps)
	err := a.serveDefaultHostsUnder(t.Context(), "c1.example.com")
	if err == nil || !strings.Contains(err.Error(), "shop-a-b.c1.example.com") {
		t.Fatalf("serveDefaultHostsUnder with colliding planned routes = %v, want collision naming shop-a-b.c1.example.com", err)
	}
}

func TestServeDefaultHostsUnderRefusesConsoleHostAndIgnoresSolverIngress(t *testing.T) {
	t.Parallel()
	squatter := model.AppRef{Project: "acme", Environment: "prod", Name: "squatter"}
	namespaces := []corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: namespaceOf(squatter), Labels: appLabels(squatter)}},
	}

	t.Run("refuses app serving console host", func(t *testing.T) {
		ingresses := []networkingv1.Ingress{{
			ObjectMeta: metav1.ObjectMeta{Name: "site", Namespace: namespaceOf(squatter), Labels: map[string]string{appLabel: "squatter"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "console.c1.example.com"}}},
		}}
		a, _ := newFakeClusterAPI(t, namespaces, nil, ingresses, nil, nil)
		b := &Backend{api: a}
		err := b.ServeDefaultHostsUnder(t.Context(), "c1.example.com")
		if err == nil || !strings.Contains(err.Error(), "console.c1.example.com, the console's host, is a host of acme/prod/squatter already") {
			t.Fatalf("ServeDefaultHostsUnder = %v, want console host collision", err)
		}
	})

	t.Run("ignores solver ingress for console host", func(t *testing.T) {
		ingresses := []networkingv1.Ingress{{
			ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-1", Namespace: systemNamespace, Labels: map[string]string{solverLabel: "true"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "console.c1.example.com"}}},
		}}
		a, _ := newFakeClusterAPI(t, nil, nil, ingresses, nil, nil)
		if err := a.serveDefaultHostsUnder(t.Context(), "c1.example.com"); err != nil {
			t.Fatalf("serveDefaultHostsUnder with console solver ingress = %v, want nil", err)
		}
	})
}

func TestRemoveSuppressesConditionStateWhilePodsStopAndHandlesConcurrentDelete409(t *testing.T) {
	t.Parallel()
	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	nsName := namespaceOf(ref)
	var mu sync.Mutex
	pollNum := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON := func(code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/"+nsName:
			writeJSON(409, apierrors.NewConflict(corev1.Resource("namespaces"), nsName, errors.New("modified")).Status())
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+nsName:
			pollNum++
			switch pollNum {
			case 1:
				writeJSON(200, corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: "u1", ResourceVersion: "1", Labels: appLabels(ref)},
				})
			case 2, 3, 4:
				now := metav1.Now()
				msg := "Some resources are remaining: pods. has 1 resource instances"
				if pollNum == 4 {
					msg = "Some content in the namespace has finalizers remaining: example.test/finalizer"
				}
				condType := corev1.NamespaceContentRemaining
				if pollNum == 4 {
					condType = corev1.NamespaceFinalizersRemaining
				}
				writeJSON(200, corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: "u1", ResourceVersion: "2", Labels: appLabels(ref), DeletionTimestamp: &now},
					Status: corev1.NamespaceStatus{Conditions: []corev1.NamespaceCondition{{
						Type: condType, Status: corev1.ConditionTrue, Message: msg,
					}}},
				})
			default:
				writeJSON(404, apierrors.NewNotFound(corev1.Resource("namespaces"), nsName).Status())
			}
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+nsName+"/pods":
			items := []corev1.Pod{}
			if pollNum == 3 {
				now := metav1.Now()
				items = append(items, corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: "web-abc12-xyz", Namespace: nsName, DeletionTimestamp: &now,
						Labels:          map[string]string{appLabel: "shop", containerLabel: "web", appsv1.DefaultDeploymentUniqueLabelKey: "abc12"},
						OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "web-abc12", Controller: ptr.To(true)}},
					},
					Status: corev1.PodStatus{Phase: corev1.PodRunning},
				})
			}
			writeJSON(200, corev1.PodList{Items: items})
		default:
			writeJSON(404, apierrors.NewNotFound(corev1.Resource("objects"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	var events []orchestrator.Progress
	if err := b.Remove(t.Context(), ref, func(p orchestrator.Progress) { events = append(events, p) }); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	var stepStates []string
	for _, e := range events {
		if e.Item == "" && e.State != "" {
			stepStates = append(stepStates, e.State)
		}
	}
	if !slices.Equal(stepStates, []string{"example.test/finalizer"}) {
		t.Errorf("step states = %q, want only [example.test/finalizer] (suppressed while pods were stopping)", stepStates)
	}
}

func TestAppsPopulatesCronImagesVolumesAndCronOnlyZeroWant(t *testing.T) {
	t.Parallel()
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	namespaces := []corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-nightly", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "nightly"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"}}},
	}
	configMaps := []corev1.ConfigMap{
		{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: "acme-prod-nightly", Labels: map[string]string{appLabel: "nightly"}}, Data: map[string]string{"objects": "PersistentVolumeClaim/retained\nCronJob.batch/alpha\nCronJob.batch/zeta"}},
		{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}}},
	}
	deployments := []appsv1.Deployment{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", UID: "dep-1", Labels: map[string]string{appLabel: "shop", containerLabel: "web"}},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To(int32(2)),
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "web", Image: "example.test/web:1"}},
					Volumes:    []corev1.Volume{{Name: "uploads", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "uploads"}}}},
				}},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 2},
		},
	}
	cronJobs := []batchv1.CronJob{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "zeta", Namespace: "acme-prod-nightly", UID: "cj-1", Labels: map[string]string{appLabel: "nightly", cronLabel: "zeta"}},
			Spec: batchv1.CronJobSpec{JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "zeta", Image: "alpine:3"}},
				Volumes:    []corev1.Volume{{Name: "backups", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "backups"}}}},
			}}}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "alpha", Namespace: "acme-prod-nightly", UID: "cj-2", Labels: map[string]string{appLabel: "nightly"}},
			Spec: batchv1.CronJobSpec{JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "alpha", Image: "busybox:1"}},
			}}}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "cleanup", Namespace: "acme-prod-shop", UID: "cj-3", Labels: map[string]string{appLabel: "shop", cronLabel: "cleanup"}},
			Spec: batchv1.CronJobSpec{JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "cleanup", Image: "example.test/worker:1"}, {Name: "shared", Image: "example.test/web:1"}},
				Volumes: []corev1.Volume{
					{Name: "uploads", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "uploads"}}},
					{Name: "reports", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "reports"}}},
					{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				},
			}}}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: "acme-prod-shop", UID: "cj-4"},
			Spec: batchv1.CronJobSpec{JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "foreign", Image: "foreign:1"}},
			}}}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "wrong-app", Namespace: "acme-prod-shop", UID: "cj-5", Labels: map[string]string{appLabel: "other", cronLabel: "wrong-app"}},
			Spec: batchv1.CronJobSpec{JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "wrong-app", Image: "wrong:1"}},
			}}}}},
		},
	}
	var cronListCalls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces":
			writeJSON(w, 200, corev1.NamespaceList{Items: namespaces})
		case "/api/v1/configmaps":
			writeJSON(w, 200, corev1.ConfigMapList{Items: configMaps})
		case "/apis/apps/v1/deployments":
			writeJSON(w, 200, appsv1.DeploymentList{Items: deployments})
		case "/apis/apps/v1/replicasets":
			writeJSON(w, 200, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/statefulsets":
			writeJSON(w, 200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/daemonsets":
			writeJSON(w, 200, appsv1.DaemonSetList{})
		case "/apis/batch/v1/cronjobs":
			cronListCalls++
			writeJSON(w, 200, batchv1.CronJobList{Items: cronJobs})
		case "/apis/batch/v1/jobs":
			writeJSON(w, 200, batchv1.JobList{})
		case "/api/v1/replicationcontrollers":
			writeJSON(w, 200, corev1.ReplicationControllerList{})
		case "/api/v1/persistentvolumeclaims":
			writeJSON(w, 200, corev1.PersistentVolumeClaimList{})
		case "/apis/networking.k8s.io/v1/ingresses":
			writeJSON(w, 200, networkingv1.IngressList{})
		default:
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	apps, err := b.Apps(t.Context())
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	if cronListCalls != 1 {
		t.Errorf("cronjobs listed %d times, want 1 (zero extra API calls)", cronListCalls)
	}
	if len(apps) != 2 {
		t.Fatalf("Apps = %+v, want 2 apps", apps)
	}
	nightly, shop := apps[0], apps[1]
	if nightly.Name != "nightly" || nightly.Want != 0 || nightly.Ready != 0 || len(nightly.Containers) != 0 {
		t.Errorf("nightly = %+v, want 0/0 and no containers", nightly)
	}
	if !slices.Equal(nightly.Cron, []string{"alpha", "zeta"}) {
		t.Errorf("nightly.Cron = %q, want [alpha zeta]", nightly.Cron)
	}
	if !slices.Equal(nightly.Volumes, []string{"backups", "retained"}) {
		t.Errorf("nightly.Volumes = %q, want [backups retained]", nightly.Volumes)
	}
	if imgs := slices.Sorted(slices.Values(nightly.Images)); !slices.Equal(imgs, []string{"alpine:3", "busybox:1"}) {
		t.Errorf("nightly.Images = %q, want [alpine:3 busybox:1]", nightly.Images)
	}
	if shop.Name != "shop" || shop.Want != 2 || shop.Ready != 2 || !slices.Equal(shop.Containers, []string{"web"}) || !slices.Equal(shop.Cron, []string{"cleanup"}) {
		t.Errorf("shop = %+v", shop)
	}
	if !slices.Equal(shop.Volumes, []string{"reports", "uploads"}) {
		t.Errorf("shop.Volumes = %q, want [reports uploads]", shop.Volumes)
	}
	if imgs := slices.Sorted(slices.Values(shop.Images)); !slices.Equal(imgs, []string{"example.test/web:1", "example.test/worker:1"}) {
		t.Errorf("shop.Images = %q", shop.Images)
	}
}

func TestWaitRolloutCompletesImmediatelyForCronOnlyApp(t *testing.T) {
	t.Parallel()
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/apis/apps/v1/namespaces/acme-prod-nightly/deployments":
			writeJSON(w, 200, appsv1.DeploymentList{})
		case "/apis/apps/v1/namespaces/acme-prod-nightly/statefulsets":
			writeJSON(w, 200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-nightly/daemonsets":
			writeJSON(w, 200, appsv1.DaemonSetList{})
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
		Project: "acme", Environment: "prod", Name: "nightly",
		Cron: []model.Cron{{Name: "backup", Image: "alpine:3", Schedule: "0 2 * * *"}},
	}
	var events []orchestrator.Progress
	ready := items{tell: func(p orchestrator.Progress) { events = append(events, p) }, step: orchestrator.WaitingForReady}
	if err := a.waitRollout(t.Context(), app, &ready); err != nil {
		t.Fatalf("waitRollout(cronOnly): %v", err)
	}
	if len(events) != 0 {
		t.Errorf("waitRollout(cronOnly) emitted %+v, want no items", events)
	}
}

func TestDeletedCronJobLeavesRunningJobAndPodAttributedToApp(t *testing.T) {
	t.Parallel()
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	jobUID := types.UID("job-1")
	ns := corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-nightly", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "nightly"}}}
	job := batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: "backup-1", Namespace: ns.Name, UID: jobUID,
		Labels: map[string]string{appLabel: "nightly", cronLabel: "backup"},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: "CronJob", Name: "backup", UID: "deleted-cj", Controller: ptr.To(true),
		}},
	}}
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "backup-1-pod", Namespace: ns.Name, UID: "pod-1",
			Labels: map[string]string{appLabel: "nightly", cronLabel: "backup"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: jobUID, Controller: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "backup", Image: "alpine:3"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "backup", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces":
			writeJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{ns}})
		case "/apis/apps/v1/deployments", "/apis/apps/v1/namespaces/acme-prod-nightly/deployments":
			writeJSON(w, 200, appsv1.DeploymentList{})
		case "/apis/apps/v1/replicasets", "/apis/apps/v1/namespaces/acme-prod-nightly/replicasets":
			writeJSON(w, 200, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/statefulsets", "/apis/apps/v1/namespaces/acme-prod-nightly/statefulsets":
			writeJSON(w, 200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/daemonsets", "/apis/apps/v1/namespaces/acme-prod-nightly/daemonsets":
			writeJSON(w, 200, appsv1.DaemonSetList{})
		case "/apis/batch/v1/cronjobs", "/apis/batch/v1/namespaces/acme-prod-nightly/cronjobs":
			writeJSON(w, 200, batchv1.CronJobList{})
		case "/apis/batch/v1/jobs", "/apis/batch/v1/namespaces/acme-prod-nightly/jobs":
			writeJSON(w, 200, batchv1.JobList{Items: []batchv1.Job{job}})
		case "/api/v1/replicationcontrollers", "/api/v1/namespaces/acme-prod-nightly/replicationcontrollers":
			writeJSON(w, 200, corev1.ReplicationControllerList{})
		case "/api/v1/pods", "/api/v1/namespaces/acme-prod-nightly/pods":
			writeJSON(w, 200, corev1.PodList{Items: []corev1.Pod{pod}})
		default:
			writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	running, err := b.Running(t.Context())
	if err != nil {
		t.Fatalf("Running: %v", err)
	}
	if len(running) != 1 || running[0].Ref() != (model.AppRef{Project: "acme", Environment: "prod", Name: "nightly"}) {
		t.Errorf("Running = %+v, want pod attributed to acme/prod/nightly", running)
	}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pods, err := a.podsOf(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "nightly"})
	if err != nil || len(pods) != 1 || pods[0].Name != "backup-1-pod" {
		t.Errorf("podsOf = %+v, %v; want [backup-1-pod]", pods, err)
	}
}

func FuzzCleanConditionMessage(f *testing.F) {
	for _, seed := range []string{
		"",
		"plain message",
		"line1\n\t\x1b[31mred\x00end",
		string([]byte{0xff, 0xfe, 'a', '\n', 'b'}),
		strings.Repeat("é", 200),
		strings.Repeat("a", 500),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got := cleanConditionMessage(raw)
		if len(got) > maxConditionMessage {
			t.Fatalf("len(cleanConditionMessage) = %d > %d", len(got), maxConditionMessage)
		}
		if !utf8.ValidString(got) {
			t.Fatalf("cleanConditionMessage produced invalid UTF-8: %q", got)
		}
		if strings.ContainsFunc(got, unicode.IsControl) {
			t.Fatalf("cleanConditionMessage kept control character: %q", got)
		}
	})
}

func TestEachReturnsContextCauseWhenCancelled(t *testing.T) {
	t.Parallel()
	cause := errors.New("stopped by operator")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	for _, n := range []int{1, 4} {
		runs := 0
		err := each(ctx, n, 16, func(context.Context, int) error {
			runs++
			return nil
		})
		if !errors.Is(err, cause) || runs != 0 {
			t.Errorf("each(cancelled, n=%d) = %v (runs=%d), want %v (runs=0)", n, err, runs, cause)
		}
	}
}

func writeTestJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func TestNodeAddressesPartitionsAndError(t *testing.T) {
	t.Parallel()
	failList := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/nodes" {
			http.NotFound(w, r)
			return
		}
		if failList {
			writeTestJSON(w, 500, apierrors.NewInternalError(errors.New("apiserver down")).Status())
			return
		}
		writeTestJSON(w, 200, corev1.NodeList{Items: []corev1.Node{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "node1"},
				Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{
					{Type: corev1.NodeInternalIP, Address: "10.0.1.10"},
					{Type: corev1.NodeExternalIP, Address: "::ffff:192.0.2.10"},
					{Type: corev1.NodeInternalIP, Address: "2001:db8::1"},
					{Type: corev1.NodeExternalIP, Address: "fe80::1%eth0"},
					{Type: corev1.NodeInternalIP, Address: "not-an-ip"},
					{Type: corev1.NodeHostName, Address: "10.9.9.9"},
				}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "node2"},
				Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{
					{Type: corev1.NodeInternalIP, Address: "10.0.1.2"},
					{Type: corev1.NodeExternalIP, Address: "192.0.2.11"},
				}},
			},
		}})
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	got, err := a.nodeAddresses(t.Context(), model.Node{
		Name:           "node3",
		PrivateAddress: netip.MustParseAddr("10.0.1.3"),
		PublicAddress:  netip.MustParseAddr("192.0.2.12"),
	}, "node2")
	if err != nil {
		t.Fatalf("nodeAddresses: %v", err)
	}
	want := []netip.Addr{
		netip.MustParseAddr("10.0.1.3"),
		netip.MustParseAddr("10.0.1.10"),
		netip.MustParseAddr("192.0.2.10"),
		netip.MustParseAddr("192.0.2.12"),
	}
	if !slices.Equal(got, want) {
		t.Errorf("nodeAddresses(add node3, leave node2) = %v, want %v", got, want)
	}

	got, err = a.nodeAddresses(t.Context(), model.Node{
		Name:           "node2",
		PrivateAddress: netip.MustParseAddr("10.0.1.99"),
	}, "node2")
	if err != nil {
		t.Fatalf("nodeAddresses(added==leaving): %v", err)
	}
	want = []netip.Addr{
		netip.MustParseAddr("10.0.1.10"),
		netip.MustParseAddr("192.0.2.10"),
	}
	if !slices.Equal(got, want) {
		t.Errorf("nodeAddresses(added==leaving) = %v, want %v", got, want)
	}

	failList = true
	if _, err := a.nodeAddresses(t.Context(), model.Node{}, ""); err == nil {
		t.Errorf("nodeAddresses succeeded on apiserver 500, want error")
	}
}

func TestReconcileAppNetworkPoliciesSkipsTerminatingAndMidApplyConflict(t *testing.T) {
	t.Parallel()
	now := metav1.Now()
	var mu sync.Mutex
	patched := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api":
			writeTestJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis":
			writeTestJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
				Name:             "networking.k8s.io",
				Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
				PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
			writeTestJSON(w, 200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
				{Name: "namespaces", SingularName: "namespace", Namespaced: false, Kind: "Namespace"},
				{Name: "nodes", SingularName: "node", Namespaced: false, Kind: "Node"},
			}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1":
			writeTestJSON(w, 200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{
				{Name: "networkpolicies", SingularName: "networkpolicy", Namespaced: true, Kind: "NetworkPolicy"},
			}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			writeTestJSON(w, 200, corev1.NodeList{Items: []corev1.Node{{
				ObjectMeta: metav1.ObjectMeta{Name: "node1"},
				Status:     corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.1.2"}}},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces":
			writeTestJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{
				{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-deleting", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "deleting"}}},
				{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-conflict", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "conflict"}}},
				{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-vanished", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "vanished"}}},
				{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-gone", Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "gone"}, DeletionTimestamp: &now}},
			}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/acme-prod-deleting/networkpolicies/app-default":
			writeTestJSON(w, 200, networkingv1.NetworkPolicy{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"}, ObjectMeta: metav1.ObjectMeta{Name: "app-default", Namespace: "acme-prod-deleting", DeletionTimestamp: &now}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/acme-prod-conflict/networkpolicies/app-default":
			mu.Lock()
			wasPatched := patched
			mu.Unlock()
			if wasPatched {
				writeTestJSON(w, 404, apierrors.NewNotFound(networkingv1.Resource("networkpolicies"), "app-default").Status())
				return
			}
			writeTestJSON(w, 200, networkingv1.NetworkPolicy{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"}, ObjectMeta: metav1.ObjectMeta{Name: "app-default", Namespace: "acme-prod-conflict", UID: "np-uid-1"}})
		case r.Method == http.MethodPatch && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/acme-prod-conflict/networkpolicies/app-default":
			mu.Lock()
			patched = true
			mu.Unlock()
			writeTestJSON(w, 409, apierrors.NewConflict(networkingv1.Resource("networkpolicies"), "app-default", errors.New("the UID in the patch does not match")).Status())
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/acme-prod-conflict":
			writeTestJSON(w, 200, corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-conflict", DeletionTimestamp: &now}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/acme-prod-vanished/networkpolicies/app-default":
			writeTestJSON(w, 404, apierrors.NewNotFound(networkingv1.Resource("networkpolicies"), "app-default").Status())
		case r.Method == http.MethodPatch && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/acme-prod-vanished/networkpolicies/app-default":
			writeTestJSON(w, 404, apierrors.NewNotFound(networkingv1.Resource("networkpolicies"), "app-default").Status())
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/acme-prod-vanished":
			writeTestJSON(w, 404, apierrors.NewNotFound(corev1.Resource("namespaces"), "acme-prod-vanished").Status())
		default:
			writeTestJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.reconcileAppNetworkPolicies(t.Context(), model.Node{}, ""); err != nil {
		t.Fatalf("reconcileAppNetworkPolicies failed on terminating/conflicting apps: %v", err)
	}
}

func TestPutOwnImmutableSecret(t *testing.T) {
	t.Parallel()
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{
			Name: "web", Image: "example.test/web:1", Replicas: 1,
			Env: map[string]model.Value{
				"TOKEN": {Value: "super-secret-val", Secret: true},
				"EMPTY": {Value: "", Secret: true},
			},
		}},
	}
	_, own, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	data, hash := workloadSecretData(app.Containers[0].Env)
	secName := containerSecretName("web", hash)
	var wantObj *unstructured.Unstructured
	for _, o := range own {
		if o.GetKind() == "Secret" && o.GetName() == secName {
			wantObj = o
		}
	}
	if wantObj == nil {
		t.Fatalf("objectsOf(app) did not emit Secret/%s", secName)
	}
	ns := namespace(app)
	secPath := "/api/v1/namespaces/" + ns + "/secrets"
	secItemPath := secPath + "/" + secName

	newServer := func(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, methods *[]string)) (*api, *[]string) {
		t.Helper()
		var mu sync.Mutex
		var methods []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api":
				writeTestJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis":
				writeTestJSON(w, 200, metav1.APIGroupList{})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
				writeTestJSON(w, 200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
					{Name: "secrets", SingularName: "secret", Namespaced: true, Kind: "Secret"},
				}})
			default:
				mu.Lock()
				methods = append(methods, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
				mu.Unlock()
				handler(w, r, &methods)
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		a, err := b.connect(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return a, &methods
	}

	t.Run("creates directly with fieldManager mooctl and no patch", func(t *testing.T) {
		t.Parallel()
		var gotFM string
		var created map[string]any
		a, calls := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
			if r.Method == http.MethodPost && r.URL.Path == secPath {
				gotFM = r.URL.Query().Get("fieldManager")
				if err := json.NewDecoder(r.Body).Decode(&created); err != nil {
					t.Errorf("decode create body: %v", err)
				}
				writeTestJSON(w, 201, created)
				return
			}
			t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
			writeTestJSON(w, 500, apierrors.NewInternalError(errors.New("unexpected")).Status())
		})
		if err := a.objects().putApp(t.Context(), app.Ref(), wantObj.DeepCopy()); err != nil {
			t.Fatalf("putOwn: %v", err)
		}
		if gotFM != fieldManager {
			t.Errorf("fieldManager = %q, want %q", gotFM, fieldManager)
		}
		if imm, _ := created["immutable"].(bool); !imm {
			t.Errorf("created immutable = %#v, want true", created["immutable"])
		}
		if len(*calls) != 1 {
			t.Errorf("calls = %v, want 1 POST", *calls)
		}
	})

	t.Run("owned identical immutable secret is an idempotent no-op", func(t *testing.T) {
		t.Parallel()
		a, calls := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == secPath:
				writeTestJSON(w, 409, apierrors.NewAlreadyExists(corev1.Resource("secrets"), secName).Status())
			case r.Method == http.MethodGet && r.URL.Path == secItemPath:
				writeTestJSON(w, 200, wantObj.Object)
			default:
				t.Errorf("unexpected mutation/request %s %s", r.Method, r.URL.String())
				writeTestJSON(w, 500, apierrors.NewInternalError(errors.New("unexpected")).Status())
			}
		})
		if err := a.objects().putApp(t.Context(), app.Ref(), wantObj.DeepCopy()); err != nil {
			t.Fatalf("putOwn idempotent: %v", err)
		}
		if len(*calls) != 2 {
			t.Errorf("calls = %v, want POST then GET", *calls)
		}
	})

	tamperedCases := map[string]struct {
		live    map[string]any
		wantErr string
	}{
		"data value differs": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": "Opaque",
				"data": map[string]any{"TOKEN": base64.StdEncoding.EncodeToString([]byte("tampered-value")), "EMPTY": ""},
			},
			wantErr: "different data",
		},
		"extra key in live secret": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": "Opaque",
				"data": map[string]any{"TOKEN": data["TOKEN"], "EMPTY": "", "EXTRA": base64.StdEncoding.EncodeToString([]byte("x"))},
			},
			wantErr: "different data",
		},
		"missing key in live secret": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": "Opaque",
				"data": map[string]any{"TOKEN": data["TOKEN"]},
			},
			wantErr: "different data",
		},
		"unowned secret without app label": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns},
				"immutable": true, "type": "Opaque",
				"data": data,
			},
			wantErr: "isn't shop's",
		},
		"owned by another app": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "other"}},
				"immutable": true, "type": "Opaque",
				"data": data,
			},
			wantErr: "isn't shop's",
		},
		"mutable secret immutable false": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": false, "type": "Opaque",
				"data": data,
			},
			wantErr: "isn't immutable",
		},
		"mutable secret immutable omitted": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata": map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"type":     "Opaque",
				"data":     data,
			},
			wantErr: "isn't immutable",
		},
		"unexpected secret type": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": "kubernetes.io/tls",
				"data": data,
			},
			wantErr: "has type",
		},
		"terminating secret": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata": map[string]any{
					"name": secName, "namespace": ns,
					"labels":            map[string]any{appLabel: "shop"},
					"deletionTimestamp": "2026-12-14T12:00:00Z",
				},
				"immutable": true, "type": "Opaque",
				"data": data,
			},
			wantErr: "is being deleted; deploy shop once it is gone",
		},
		"invalid base64 in live data": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": "Opaque",
				"data": map[string]any{"TOKEN": "!!!not-base64!!!", "EMPTY": ""},
			},
			wantErr: "different data",
		},
		"stringData present on live secret": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":   map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable":  true, "type": "Opaque",
				"data":       data,
				"stringData": map[string]any{"EXTRA": "x"},
			},
			wantErr: "different data",
		},
		"non-bool immutable field": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": "true", "type": "Opaque",
				"data": data,
			},
			wantErr: "isn't immutable",
		},
		"non-string type field": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": 123,
				"data": data,
			},
			wantErr: "has type",
		},
		"omitted data map": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": "Opaque",
			},
			wantErr: "different data",
		},
		"non-map data field": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": "Opaque",
				"data": "not-a-map",
			},
			wantErr: "different data",
		},
		"non-string data entry": {
			live: map[string]any{
				"apiVersion": "v1", "kind": "Secret",
				"metadata":  map[string]any{"name": secName, "namespace": ns, "labels": map[string]any{appLabel: "shop"}},
				"immutable": true, "type": "Opaque",
				"data": map[string]any{"TOKEN": 42, "EMPTY": ""},
			},
			wantErr: "different data",
		},
	}
	for name, tc := range tamperedCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, _ := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == secPath:
					writeTestJSON(w, 409, apierrors.NewAlreadyExists(corev1.Resource("secrets"), secName).Status())
				case r.Method == http.MethodGet && r.URL.Path == secItemPath:
					writeTestJSON(w, 200, tc.live)
				default:
					t.Errorf("unexpected mutation %s %s", r.Method, r.URL.String())
					writeTestJSON(w, 500, apierrors.NewInternalError(errors.New("unexpected")).Status())
				}
			})
			err := a.objects().putApp(t.Context(), app.Ref(), wantObj.DeepCopy())
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("putOwn = %v, want error containing %q", err, tc.wantErr)
			}
			for _, leaked := range []string{"super-secret-val", "tampered-value", data["TOKEN"]} {
				if strings.Contains(err.Error(), leaked) {
					t.Errorf("putOwn error leaked secret material %q: %v", leaked, err)
				}
			}
		})
	}

	t.Run("retries create if secret disappears between AlreadyExists and Get", func(t *testing.T) {
		t.Parallel()
		var posts int
		a, _ := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == secPath:
				posts++
				if posts == 1 {
					writeTestJSON(w, 409, apierrors.NewAlreadyExists(corev1.Resource("secrets"), secName).Status())
					return
				}
				writeTestJSON(w, 201, wantObj.Object)
			case r.Method == http.MethodGet && r.URL.Path == secItemPath:
				writeTestJSON(w, 404, apierrors.NewNotFound(corev1.Resource("secrets"), secName).Status())
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
				writeTestJSON(w, 500, apierrors.NewInternalError(errors.New("unexpected")).Status())
			}
		})
		if err := a.objects().putApp(t.Context(), app.Ref(), wantObj.DeepCopy()); err != nil {
			t.Fatalf("putOwn retry: %v", err)
		}
		if posts != 2 {
			t.Errorf("posts = %d, want 2", posts)
		}
	})

	t.Run("accepts owned identical immutable secret with omitted type", func(t *testing.T) {
		t.Parallel()
		live := wantObj.DeepCopy()
		delete(live.Object, "type")
		a, calls := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == secPath:
				writeTestJSON(w, 409, apierrors.NewAlreadyExists(corev1.Resource("secrets"), secName).Status())
			case r.Method == http.MethodGet && r.URL.Path == secItemPath:
				writeTestJSON(w, 200, live.Object)
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
				writeTestJSON(w, 500, apierrors.NewInternalError(errors.New("unexpected")).Status())
			}
		})
		if err := a.objects().putApp(t.Context(), app.Ref(), wantObj.DeepCopy()); err != nil {
			t.Fatalf("putOwn with omitted type: %v", err)
		}
		if len(*calls) != 2 {
			t.Errorf("calls = %v, want POST then GET", *calls)
		}
	})

	t.Run("non-AlreadyExists create error fails immediately without Get or secret leak", func(t *testing.T) {
		t.Parallel()
		a, calls := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
			if r.Method == http.MethodPost && r.URL.Path == secPath {
				st := apierrors.NewForbidden(corev1.Resource("secrets"), secName, errors.New("denied")).Status()
				st.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}
				writeTestJSON(w, 403, st)
				return
			}
			t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
			writeTestJSON(w, 500, apierrors.NewInternalError(errors.New("unexpected")).Status())
		})
		err := a.objects().putApp(t.Context(), app.Ref(), wantObj.DeepCopy())
		if err == nil || !strings.Contains(err.Error(), "denied") || len(*calls) != 1 {
			t.Fatalf("putOwn forbidden = %v, calls = %v", err, *calls)
		}
		if strings.Contains(err.Error(), "super-secret-val") || strings.Contains(err.Error(), data["TOKEN"]) {
			t.Errorf("error leaked secret: %v", err)
		}
	})

	t.Run("live Get error after AlreadyExists fails immediately", func(t *testing.T) {
		t.Parallel()
		a, calls := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == secPath:
				writeTestJSON(w, 409, apierrors.NewAlreadyExists(corev1.Resource("secrets"), secName).Status())
			case r.Method == http.MethodGet && r.URL.Path == secItemPath:
				st := apierrors.NewInternalError(errors.New("storage down")).Status()
				st.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}
				writeTestJSON(w, 500, st)
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
			}
		})
		err := a.objects().putApp(t.Context(), app.Ref(), wantObj.DeepCopy())
		if err == nil || !strings.Contains(err.Error(), "storage down") || len(*calls) != 2 {
			t.Fatalf("putOwn get error = %v, calls = %v", err, *calls)
		}
	})

	t.Run("stops after repeated AlreadyExists and NotFound loop", func(t *testing.T) {
		t.Parallel()
		var posts int
		a, _ := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == secPath:
				posts++
				writeTestJSON(w, 409, apierrors.NewAlreadyExists(corev1.Resource("secrets"), secName).Status())
			case r.Method == http.MethodGet && r.URL.Path == secItemPath:
				writeTestJSON(w, 404, apierrors.NewNotFound(corev1.Resource("secrets"), secName).Status())
			}
		})
		err := a.objects().putApp(t.Context(), app.Ref(), wantObj.DeepCopy())
		if err == nil || !strings.Contains(err.Error(), "another keeps deleting it") || posts != 6 {
			t.Fatalf("putOwn repeated delete = %v (posts=%d), want exhaustion after 6 posts", err, posts)
		}
	})

	t.Run("returns context cause if cancelled during retry backoff", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancelCause(t.Context())
		wantCause := errors.New("operator interrupted")
		a, _ := newServer(t, func(w http.ResponseWriter, r *http.Request, _ *[]string) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == secPath:
				writeTestJSON(w, 409, apierrors.NewAlreadyExists(corev1.Resource("secrets"), secName).Status())
			case r.Method == http.MethodGet && r.URL.Path == secItemPath:
				cancel(wantCause)
				writeTestJSON(w, 404, apierrors.NewNotFound(corev1.Resource("secrets"), secName).Status())
			}
		})
		err := a.objects().putApp(ctx, app.Ref(), wantObj.DeepCopy())
		if !errors.Is(err, wantCause) {
			t.Fatalf("putOwn cancelled = %v, want %v", err, wantCause)
		}
	})

	t.Run("isImmutableSecret distinguishes immutable Secrets from mutable Secrets and ConfigMaps", func(t *testing.T) {
		t.Parallel()
		if !isImmutableSecret(wantObj) {
			t.Errorf("isImmutableSecret(immutable Secret) = false, want true")
		}
		mutableSec := wantObj.DeepCopy()
		mutableSec.Object["immutable"] = false
		if isImmutableSecret(mutableSec) {
			t.Errorf("isImmutableSecret(mutable Secret) = true, want false")
		}
		immutableCM := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata":  map[string]any{"name": "cfg"},
			"immutable": true,
		}}
		if isImmutableSecret(immutableCM) {
			t.Errorf("isImmutableSecret(immutable ConfigMap) = true, want false")
		}
	})
}

func TestServeDefaultHostsUnderOwnershipGuard(t *testing.T) {
	t.Parallel()
	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	ns := namespaceOf(ref)

	t.Run("domain set refuses bare Ingress missing default-host label even with matching app label", func(t *testing.T) {
		t.Parallel()
		namespaces := []corev1.Namespace{{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: appLabels(ref)}}}
		configMaps := []corev1.ConfigMap{{
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", defaultHostsLabel: "true"}},
			Data:       map[string]string{"default-hosts": `[{"route":"web","paths":[{"path":"/","container":"web","port":80}]}]`},
		}}
		ingresses := []networkingv1.Ingress{{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns, Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", routeLabel: "web"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "custom.example.com"}}},
		}}
		a, _ := newFakeClusterAPI(t, namespaces, nil, ingresses, nil, configMaps)
		err := a.serveDefaultHostsUnder(t.Context(), "c1.example.com")
		if err == nil || !strings.Contains(err.Error(), "ingress/web isn't shop's default-host ingress") {
			t.Fatalf("serveDefaultHostsUnder(custom-host collision) = %v, want refusal naming ingress/web", err)
		}
	})

	t.Run("domain clear deletes owned default-host Ingress and preserves custom-host or unowned Ingress", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		var deleted []string
		var updatedCM *corev1.ConfigMap
		writeJSON := func(w http.ResponseWriter, code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		cm := corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, UID: "uid-cm", ResourceVersion: "1", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", defaultHostsLabel: "true"}},
			Data: map[string]string{
				"objects":       "Ingress.networking.k8s.io/owned\nIngress.networking.k8s.io/custom\nIngress.networking.k8s.io/foreign",
				"default-hosts": `[{"route":"custom","paths":[{"path":"/","container":"web","port":80}]},{"route":"foreign","paths":[{"path":"/","container":"web","port":80}]},{"route":"owned","paths":[{"path":"/","container":"web","port":80}]}]`,
			},
		}
		ingList := []networkingv1.Ingress{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "owned", Namespace: ns, UID: "uid-owned", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", routeLabel: "owned", defaultHostLabel: "true"}},
				Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop-owned.c1.example.com"}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "custom", Namespace: ns, UID: "uid-custom", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", routeLabel: "custom"}},
				Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop.example.com"}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: ns, UID: "uid-foreign", Labels: map[string]string{appLabel: "other", defaultHostLabel: "true"}},
				Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "other.example.com"}}},
			},
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api":
				writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis":
				writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
					Name:             "networking.k8s.io",
					Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"},
				}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace"},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"},
				}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{
					{Name: "ingresses", Namespaced: true, Kind: "Ingress"},
				}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces":
				writeJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: appLabels(ref)}}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/configmaps":
				writeJSON(w, 200, corev1.ConfigMapList{Items: []corev1.ConfigMap{cm}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				writeJSON(w, 200, cm)
			case r.Method == http.MethodPut && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				var next corev1.ConfigMap
				_ = json.NewDecoder(r.Body).Decode(&next)
				mu.Lock()
				updatedCM = &next
				mu.Unlock()
				writeJSON(w, 200, next)
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/ingresses":
				writeJSON(w, 200, networkingv1.IngressList{Items: ingList})
			case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/"):
				name := strings.TrimPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/")
				mu.Lock()
				deleted = append(deleted, name)
				mu.Unlock()
				writeJSON(w, 200, metav1.Status{Status: metav1.StatusSuccess})
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		if err := b.ServeDefaultHostsUnder(t.Context(), ""); err != nil {
			t.Fatalf("ServeDefaultHostsUnder(\"\"): %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(deleted, []string{"owned"}) {
			t.Errorf("deleted ingresses = %v, want only [owned]", deleted)
		}
		if updatedCM == nil || strings.Contains(updatedCM.Data["objects"], "/owned") || !strings.Contains(updatedCM.Data["objects"], "/custom") || !strings.Contains(updatedCM.Data["objects"], "/foreign") {
			t.Errorf("updated app-state objects = %q, want owned removed and custom+foreign retained", updatedCM.Data["objects"])
		}
	})

	t.Run("domain clear preserves Ingress relabeled in place to custom-host with same UID and newer RV", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		var deleted []string
		var updatedCM *corev1.ConfigMap
		writeJSON := func(w http.ResponseWriter, code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		cm := corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, UID: "uid-cm", ResourceVersion: "1", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", defaultHostsLabel: "true"}},
			Data: map[string]string{
				"objects":       "Ingress.networking.k8s.io/web",
				"default-hosts": `[{"route":"web","paths":[{"path":"/","container":"web","port":80}]}]`,
			},
		}
		staleListed := networkingv1.Ingress{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "Ingress"},
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns, UID: "uid-web", ResourceVersion: "10", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", routeLabel: "web", defaultHostLabel: "true"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop-web.c1.example.com"}}},
		}
		relabeled := networkingv1.Ingress{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "Ingress"},
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns, UID: "uid-web", ResourceVersion: "11", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", routeLabel: "web"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop.example.com"}}},
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api":
				writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis":
				writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
					Name:             "networking.k8s.io",
					Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"},
				}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace"},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"},
				}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{
					{Name: "ingresses", Namespaced: true, Kind: "Ingress"},
				}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces":
				writeJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: appLabels(ref)}}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/configmaps":
				writeJSON(w, 200, corev1.ConfigMapList{Items: []corev1.ConfigMap{cm}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				writeJSON(w, 200, cm)
			case r.Method == http.MethodPut && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				var next corev1.ConfigMap
				_ = json.NewDecoder(r.Body).Decode(&next)
				mu.Lock()
				updatedCM = &next
				mu.Unlock()
				writeJSON(w, 200, next)
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/ingresses":
				writeJSON(w, 200, networkingv1.IngressList{Items: []networkingv1.Ingress{staleListed}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/web":
				writeJSON(w, 200, relabeled)
			case r.Method == http.MethodDelete && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/web":
				var opts metav1.DeleteOptions
				_ = json.NewDecoder(r.Body).Decode(&opts)
				if opts.Preconditions != nil && opts.Preconditions.ResourceVersion != nil && *opts.Preconditions.ResourceVersion != relabeled.ResourceVersion {
					writeJSON(w, 409, apierrors.NewConflict(networkingv1.Resource("ingresses"), "web", errors.New("resourceVersion mismatch")).Status())
					return
				}
				if opts.Preconditions != nil && opts.Preconditions.UID != nil && *opts.Preconditions.UID != relabeled.UID {
					writeJSON(w, 409, apierrors.NewConflict(networkingv1.Resource("ingresses"), "web", errors.New("uid mismatch")).Status())
					return
				}
				mu.Lock()
				deleted = append(deleted, "web")
				mu.Unlock()
				writeJSON(w, 200, metav1.Status{Status: metav1.StatusSuccess})
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		if err := b.ServeDefaultHostsUnder(t.Context(), ""); err != nil {
			t.Fatalf("ServeDefaultHostsUnder(\"\"): %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(deleted) != 0 {
			t.Errorf("in-place relabeled custom-host Ingress was deleted: %v", deleted)
		}
		if updatedCM != nil {
			t.Errorf("app-state was unexpectedly modified when relabeled custom-host Ingress was preserved: %v", updatedCM.Data)
		}
	})

	t.Run("domain set refused mid-putKnown rolls back newly appended app-state entry", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		currentCM := corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, UID: "uid-cm", ResourceVersion: "1", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", defaultHostsLabel: "true"}},
			Data: map[string]string{
				"objects":       "NetworkPolicy.networking.k8s.io/app-default",
				"default-hosts": `[{"route":"web","paths":[{"path":"/","container":"web","port":80}]}]`,
			},
		}
		custom := networkingv1.Ingress{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "Ingress"},
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns, UID: "uid-custom", ResourceVersion: "5", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", routeLabel: "web"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop.example.com"}}},
		}
		writeJSON := func(w http.ResponseWriter, code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api":
				writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis":
				writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
					Name:             "networking.k8s.io",
					Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"},
				}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace"},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"},
				}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{
					{Name: "ingresses", Namespaced: true, Kind: "Ingress"},
				}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces":
				writeJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: appLabels(ref)}}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/configmaps":
				mu.Lock()
				cmCopy := currentCM
				mu.Unlock()
				writeJSON(w, 200, corev1.ConfigMapList{Items: []corev1.ConfigMap{cmCopy}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				mu.Lock()
				cmCopy := currentCM
				mu.Unlock()
				writeJSON(w, 200, cmCopy)
			case r.Method == http.MethodPut && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				var next corev1.ConfigMap
				_ = json.NewDecoder(r.Body).Decode(&next)
				mu.Lock()
				next.ResourceVersion = next.ResourceVersion + "1"
				currentCM = next
				mu.Unlock()
				writeJSON(w, 200, next)
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/ingresses":
				writeJSON(w, 200, networkingv1.IngressList{})
			case r.Method == http.MethodPost && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses":
				writeJSON(w, 409, apierrors.NewAlreadyExists(networkingv1.Resource("ingresses"), "web").Status())
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/web":
				writeJSON(w, 200, custom)
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		err = b.ServeDefaultHostsUnder(t.Context(), "c1.example.com")
		if err == nil || !strings.Contains(err.Error(), "ingress/web isn't shop's default-host ingress") {
			t.Fatalf("ServeDefaultHostsUnder(mid-flight custom-host collision) = %v, want defaultHostTaken", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if strings.Contains(currentCM.Data["objects"], "Ingress.networking.k8s.io/web") {
			t.Errorf("app-state polluted with refused Ingress entry: %q", currentCM.Data["objects"])
		}
	})

	t.Run("direct serveDefaultHosts delete loop guards both known and live-fetch fallback", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		var deleted []string
		cm := corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, UID: "uid-cm", ResourceVersion: "1", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", defaultHostsLabel: "true"}},
			Data: map[string]string{
				"objects": "Ingress.networking.k8s.io/false-lbl\nIngress.networking.k8s.io/live-custom\nIngress.networking.k8s.io/owned",
			},
		}
		falseLbl := networkingv1.Ingress{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "Ingress"},
			ObjectMeta: metav1.ObjectMeta{Name: "false-lbl", Namespace: ns, UID: "u1", ResourceVersion: "1", Labels: map[string]string{appLabel: "shop", defaultHostLabel: "false"}},
		}
		liveCustom := networkingv1.Ingress{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "Ingress"},
			ObjectMeta: metav1.ObjectMeta{Name: "live-custom", Namespace: ns, UID: "u2", ResourceVersion: "1", Labels: map[string]string{appLabel: "shop", routeLabel: "live-custom"}},
		}
		owned := networkingv1.Ingress{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "Ingress"},
			ObjectMeta: metav1.ObjectMeta{Name: "owned", Namespace: ns, UID: "u3", ResourceVersion: "1", Labels: map[string]string{appLabel: "shop", defaultHostLabel: "true"}},
		}
		writeJSON := func(w http.ResponseWriter, code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api":
				writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis":
				writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
					Name:             "networking.k8s.io",
					Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"},
				}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"}}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "ingresses", Namespaced: true, Kind: "Ingress"}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				writeJSON(w, 200, cm)
			case r.Method == http.MethodPut && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				var next corev1.ConfigMap
				_ = json.NewDecoder(r.Body).Decode(&next)
				writeJSON(w, 200, next)
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/live-custom":
				writeJSON(w, 200, liveCustom)
			case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/"):
				name := strings.TrimPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/")
				mu.Lock()
				deleted = append(deleted, name)
				mu.Unlock()
				writeJSON(w, 200, metav1.Status{Status: metav1.StatusSuccess})
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		a, err := b.connect(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		asking := []asker{
			{app: ref, route: "false-lbl", paths: []routeBackend{{Path: "/", Container: "web", Port: 80}}},
			{app: ref, route: "live-custom", paths: []routeBackend{{Path: "/", Container: "web", Port: 80}}},
			{app: ref, route: "owned", paths: []routeBackend{{Path: "/", Container: "web", Port: 80}}},
		}
		if err := a.serveDefaultHosts(t.Context(), ref, asking, []string{"", "", ""}, []*networkingv1.Ingress{&falseLbl, nil, &owned}); err != nil {
			t.Fatalf("serveDefaultHosts: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(deleted, []string{"owned"}) {
			t.Errorf("direct serveDefaultHosts deleted = %v, want only [owned]", deleted)
		}
	})

	t.Run("repeated conflicts on still-owned default-host Ingress return error instead of silent nil", func(t *testing.T) {
		t.Parallel()
		cm := corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, UID: "uid-cm", ResourceVersion: "1", Labels: map[string]string{managedByLabel: managedByValue, appLabel: "shop", defaultHostsLabel: "true"}},
			Data:       map[string]string{"objects": "Ingress.networking.k8s.io/owned"},
		}
		owned := networkingv1.Ingress{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "Ingress"},
			ObjectMeta: metav1.ObjectMeta{Name: "owned", Namespace: ns, UID: "u3", ResourceVersion: "1", Labels: map[string]string{appLabel: "shop", defaultHostLabel: "true"}},
		}
		writeJSON := func(w http.ResponseWriter, code int, v any) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api":
				writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis":
				writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
					Name:             "networking.k8s.io",
					Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"},
				}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"}}})
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1":
				writeJSON(w, 200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "ingresses", Namespaced: true, Kind: "Ingress"}}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ns+"/configmaps/"+appStateName:
				writeJSON(w, 200, cm)
			case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/owned":
				writeJSON(w, 200, owned)
			case r.Method == http.MethodDelete && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/"+ns+"/ingresses/owned":
				writeJSON(w, 409, apierrors.NewConflict(networkingv1.Resource("ingresses"), "owned", errors.New("keeps changing")).Status())
			default:
				writeJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		a, err := b.connect(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		asking := []asker{{app: ref, route: "owned", paths: []routeBackend{{Path: "/", Container: "web", Port: 80}}}}
		if err := a.serveDefaultHosts(t.Context(), ref, asking, []string{""}, []*networkingv1.Ingress{&owned}); !apierrors.IsConflict(err) {
			t.Fatalf("serveDefaultHosts with 3 consecutive conflicts = %v, want conflict error", err)
		}
	})
}

func TestPendingWorkerPolicyExclusionPreservedAcrossAppDeployAndRestart(t *testing.T) {
	t.Parallel()
	cpIP := "10.0.0.10"
	pendingIP := "10.0.0.99"
	pendingPub := "198.51.100.99"

	var mu sync.Mutex
	var savedAppNetPols = map[string]*unstructured.Unstructured{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api":
			writeTestJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis":
			writeTestJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{{
				Name:             "networking.k8s.io",
				Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
				PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1":
			writeTestJSON(w, 200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
				{Name: "nodes", Kind: "Node"},
				{Name: "namespaces", Kind: "Namespace"},
			}})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/networking.k8s.io/v1":
			writeTestJSON(w, 200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{
				{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy"},
			}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			writeTestJSON(w, 200, corev1.NodeList{Items: []corev1.Node{{
				ObjectMeta: metav1.ObjectMeta{Name: "node1"},
				Status:     corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: cpIP}}},
			}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces":
			writeTestJSON(w, 200, corev1.NamespaceList{Items: []corev1.Namespace{{
				ObjectMeta: metav1.ObjectMeta{
					Name: namespaceOf(model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}),
					Labels: map[string]string{
						managedByLabel:   managedByValue,
						projectLabel:     "acme",
						environmentLabel: "prod",
						appLabel:         "shop",
					},
				},
			}}})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/networkpolicies/server"):
			writeTestJSON(w, 404, apierrors.NewNotFound(networkingv1.Resource("networkpolicies"), "server").Status())
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/networkpolicies/builder"):
			writeTestJSON(w, 404, apierrors.NewNotFound(networkingv1.Resource("networkpolicies"), "builder").Status())
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/networkpolicies/app-default"):
			mu.Lock()
			existing := savedAppNetPols[r.URL.Path]
			mu.Unlock()
			if existing == nil {
				writeTestJSON(w, 404, apierrors.NewNotFound(networkingv1.Resource("networkpolicies"), "app-default").Status())
				return
			}
			writeTestJSON(w, 200, existing.Object)
		case (r.Method == http.MethodPatch || r.Method == http.MethodPost || r.Method == http.MethodPut) && strings.Contains(r.URL.Path, "/networkpolicies"):
			body, _ := io.ReadAll(r.Body)
			var u unstructured.Unstructured
			_ = json.Unmarshal(body, &u)
			u.SetUID("uid-app-default")
			u.SetResourceVersion("1")
			key := r.URL.Path
			if !strings.HasSuffix(key, "/app-default") && u.GetName() != "" {
				key = strings.TrimSuffix(key, "/") + "/" + u.GetName()
			}
			mu.Lock()
			savedAppNetPols[key] = &u
			mu.Unlock()
			writeTestJSON(w, 200, u.Object)
		default:
			writeTestJSON(w, 404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	b, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	pendingWorker := model.Node{
		Name:           "worker2",
		PrivateAddress: netip.MustParseAddr(pendingIP),
		PublicAddress:  netip.MustParseAddr(pendingPub),
	}
	if err := b.ReconcileNodeIsolation(t.Context(), []model.Node{pendingWorker}, ""); err != nil {
		t.Fatalf("ReconcileNodeIsolation: %v", err)
	}
	mu.Lock()
	rawNetPol, _ := json.Marshal(savedAppNetPols)
	mu.Unlock()
	if !strings.Contains(string(rawNetPol), pendingIP+"/32") || !strings.Contains(string(rawNetPol), pendingPub+"/32") {
		t.Fatalf("app-default NetworkPolicy missing pending worker CIDRs: %s", string(rawNetPol))
	}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ips, err := a.nodeAddressesWithPending(t.Context(), b.effectivePendingNodes(t.Context(), model.Node{}, ""), "")
	if err != nil {
		t.Fatalf("nodeAddressesWithPending: %v", err)
	}
	wantAddrs := []netip.Addr{netip.MustParseAddr(cpIP), netip.MustParseAddr(pendingIP), netip.MustParseAddr(pendingPub)}
	for _, want := range wantAddrs {
		if !slices.Contains(ips, want) {
			t.Fatalf("nodeAddressesWithPending after ReconcileNodeIsolation = %v, missing %s", ips, want)
		}
	}

	bRestarted, err := New(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	aRestarted, err := bRestarted.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctxWithPending := orchestrator.WithPendingNodes(t.Context(), []model.Node{pendingWorker})
	ipsRestarted, err := aRestarted.nodeAddressesWithPending(ctxWithPending, bRestarted.effectivePendingNodes(ctxWithPending, model.Node{}, ""), "")
	if err != nil {
		t.Fatalf("nodeAddressesWithPending(restarted): %v", err)
	}
	for _, want := range wantAddrs {
		if !slices.Contains(ipsRestarted, want) {
			t.Fatalf("restarted backend missing pending worker IP %s: got %v", want, ipsRestarted)
		}
	}

	if err := b.ReconcileNodeIsolation(t.Context(), nil, "worker2"); err != nil {
		t.Fatalf("ReconcileNodeIsolation(clear): %v", err)
	}
	ipsCleared, err := a.nodeAddressesWithPending(t.Context(), b.effectivePendingNodes(t.Context(), model.Node{}, ""), "")
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(ipsCleared, netip.MustParseAddr(pendingIP)) {
		t.Fatalf("pending worker IP %s lingered after clear: %v", pendingIP, ipsCleared)
	}
}
