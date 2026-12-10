package k3s

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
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
