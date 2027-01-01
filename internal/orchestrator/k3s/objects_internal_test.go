package k3s

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/moostackhq/moostack/internal/model"
)

func TestObjectsFileHasNoDomainOrBackendCoupling(t *testing.T) {
	t.Parallel()
	src, err := os.ReadFile("objects.go")
	if err != nil {
		t.Fatalf("reading objects.go: %v", err)
	}
	lower := strings.ToLower(string(src))
	for _, forbidden := range []string{"clusterissuer", "cert-manager.io", "selfsigned", "cabundle", "acme", "metrics-server", "hcloud", "storageclass", "csidriver"} {
		if strings.Contains(lower, forbidden) {
			t.Errorf("objects.go must not contain domain-specific term %q", forbidden)
		}
	}
}

func TestObjectEntrySetOperationsAndParsing(t *testing.T) {
	t.Parallel()

	dep := objectEntry{gk: schema.GroupKind{Group: "apps", Kind: "Deployment"}, namespace: "p-e-a", name: "web"}
	depLower := objectEntry{gk: schema.GroupKind{Group: "apps", Kind: "deployment"}, namespace: "p-e-a", name: "web"}
	depOtherNS := objectEntry{gk: schema.GroupKind{Group: "apps", Kind: "Deployment"}, namespace: "p-e-b", name: "web"}
	cm := objectEntry{gk: schema.GroupKind{Kind: "ConfigMap"}, namespace: "p-e-a", name: "cfg"}
	clusterRole := objectEntry{gk: schema.GroupKind{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole"}, name: "system:test"}

	if dep.scopedKey() != "Deployment.apps/web" {
		t.Errorf("scopedKey = %q, want Deployment.apps/web", dep.scopedKey())
	}
	if cm.scopedKey() != "ConfigMap/cfg" {
		t.Errorf("cm.scopedKey = %q, want ConfigMap/cfg", cm.scopedKey())
	}
	if dep.String() != "Deployment.apps/p-e-a/web" {
		t.Errorf("String = %q, want Deployment.apps/p-e-a/web", dep.String())
	}
	if dep.kindAndName() != "deployment/web" {
		t.Errorf("kindAndName = %q, want deployment/web", dep.kindAndName())
	}
	if clusterRole.String() != "ClusterRole.rbac.authorization.k8s.io//system:test" {
		t.Errorf("clusterRole.String = %q", clusterRole.String())
	}
	if !dep.equal(depLower) || dep.normKey() != depLower.normKey() {
		t.Error("expected case-insensitive GroupKind equality and normKey parity")
	}
	if !depLower.isKind("apps", "Deployment") || !cm.isKind("", "configmap") {
		t.Error("expected case-insensitive isKind match")
	}
	if dep.equal(depOtherNS) {
		t.Error("entries in different namespaces must not be equal")
	}
	u := unionEntries([]objectEntry{dep}, []objectEntry{depLower, depOtherNS, clusterRole})
	if len(u) != 3 {
		t.Fatalf("unionEntries len = %d, want 3: %+v", len(u), u)
	}
	if !hasEntry(u, depLower) || !hasEntry(u, depOtherNS) || !hasEntry(u, clusterRole) {
		t.Errorf("unionEntries missing expected entries: %+v", u)
	}
	if len(entriesOf(nil)) != 0 || len(unionEntries(nil, nil)) != 0 {
		t.Error("expected empty results for nil inputs")
	}

	for _, bad := range []string{
		"",
		"./kube-system/foo",
		".apps/kube-system/foo",
		"ConfigMap./kube-system/foo",
		"ConfigMap/kube-system/a\nb",
		"ConfigMap/kube-system/a\rb",
		"ConfigMap/../foo",
		"ConfigMap/kube-system/..",
		"Config Map/kube-system/foo",
		"/kube-system/foo",
	} {
		if parsed, ok := parseClusterEntry(bad); ok {
			t.Errorf("parseClusterEntry(%q) = %+v, want false", bad, parsed)
		}
	}
}

func FuzzScopedRecordEntriesRoundTrip(f *testing.F) {
	f.Add("Deployment.apps/web\nService/web\nConfigMap/app-state")
	f.Add("deployment.apps/web\n/bad\n./bad\n.apps/bad\nConfigMap./bad\nConfigMap/..\nConfigMap/a/b\nNoSlash\nConfigMap/ok\r")
	f.Add("")
	f.Fuzz(func(t *testing.T, raw string) {
		_, b := newFakeClusterServer(t)
		rec := b.api.objects()
		ns := "acme-prod-shop"
		entries, err := rec.parseScopedEntries(t.Context(), ns, "test", raw)
		if err != nil {
			t.Fatalf("parseScopedEntries(%q): %v", raw, err)
		}
		for _, e := range entries {
			if e.gk.Kind == "" || e.name == "" || e.namespace != ns {
				t.Fatalf("invalid parsed entry %+v from %q", e, raw)
			}
			if strings.ContainsAny(e.name, "/\r\n") || e.name == "." || e.name == ".." {
				t.Fatalf("unsafe parsed name %+v from %q", e, raw)
			}
		}
		formatted := formatRecordLines(entries, true)
		again, err := rec.parseScopedEntries(t.Context(), ns, "test", formatted)
		if err != nil {
			t.Fatalf("round-trip parseScopedEntries(%q): %v", formatted, err)
		}
		if len(again) != len(entries) {
			t.Fatalf("round-trip len = %d, want %d (%q -> %q)", len(again), len(entries), raw, formatted)
		}
		for i := range entries {
			if !entries[i].equal(again[i]) {
				t.Fatalf("round-trip[%d] = %+v, want %+v", i, again[i], entries[i])
			}
		}
	})
}

func TestObjectReconcilerScopeMismatchRefused(t *testing.T) {
	t.Parallel()

	s, b := newFakeClusterServer(t)
	rec := b.api.objects()
	ns := "acme-prod-shop"
	app := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}

	clusterObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRole",
		"metadata": map[string]any{
			"name":   "shared-role",
			"labels": appLabelsAny(app),
		},
	}}
	s.put(clusterObj)

	nsObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "app-cm",
			"namespace": ns,
			"labels":    appLabelsAny(app),
		},
	}}
	s.put(nsObj)

	scopedClusterEntry := objectEntry{
		gk:        schema.GroupKind{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole"},
		namespace: ns,
		name:      "shared-role",
	}
	unscopedNSEntry := objectEntry{
		gk:        schema.GroupKind{Kind: "ConfigMap"},
		namespace: "",
		name:      "app-cm",
	}

	owned := func(o metav1.Object) bool { return ownedBy(app, o) }

	if uid, err := rec.ownedUID(t.Context(), scopedClusterEntry, owned); err != nil || uid != "" {
		t.Fatalf("ownedUID(cluster kind with namespace) = (%q, %v), want empty/nil", uid, err)
	}
	clusterUID := s.get(objectPathKey(clusterObj)).GetUID()
	if err := rec.deleteByUID(t.Context(), scopedClusterEntry, clusterUID, false); err != nil {
		t.Fatalf("deleteByUID(cluster kind with namespace): %v", err)
	}
	if err := rec.deleteOwned(t.Context(), scopedClusterEntry, owned); err != nil {
		t.Fatalf("deleteOwned(cluster kind with namespace): %v", err)
	}
	if s.get(objectPathKey(clusterObj)) == nil {
		t.Fatal("cluster-scoped ClusterRole was deleted through a namespaced objectEntry")
	}

	if uid, err := rec.ownedUID(t.Context(), unscopedNSEntry, owned); err != nil || uid != "" {
		t.Fatalf("ownedUID(namespaced kind without namespace) = (%q, %v), want empty/nil", uid, err)
	}
	if err := rec.deleteOwned(t.Context(), unscopedNSEntry, owned); err != nil {
		t.Fatalf("deleteOwned(namespaced kind without namespace): %v", err)
	}
	if s.get(objectPathKey(nsObj)) == nil {
		t.Fatal("namespaced ConfigMap was deleted through an unscoped objectEntry")
	}
}

func TestObjectReconcilerPreApplyHook(t *testing.T) {
	t.Parallel()

	makeObj := func(uid types.UID, rv, val string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":            "cfg",
				"namespace":       systemNamespace,
				"uid":             string(uid),
				"resourceVersion": rv,
				"labels":          featureLabels(partMetricsServer, metricsServerName),
			},
			"data": map[string]any{"k": val},
		}}
	}

	t.Run("runs preApply hook, retries on 422 when RV advances, and does not mutate caller object", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		s.put(makeObj("uid-1", "1", "old"))
		rec := b.api.objects()

		attempts := 0
		preApply := func(ctx context.Context, r dynamic.ResourceInterface, o, live *unstructured.Unstructured, uid types.UID, rv string) (*unstructured.Unstructured, bool, error) {
			attempts++
			if attempts == 1 {
				s.put(makeObj("uid-1", "2", "old"))
				return nil, true, apierrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, o.GetName(), nil)
			}
			body, err := json.Marshal([]map[string]any{
				{"op": "test", "path": "/metadata/uid", "value": string(uid)},
				{"op": "test", "path": "/metadata/resourceVersion", "value": rv},
				{"op": "replace", "path": "/data", "value": map[string]any{"k": "patched"}},
			})
			if err != nil {
				return nil, true, err
			}
			patched, err := r.Patch(ctx, o.GetName(), types.JSONPatchType, body, metav1.PatchOptions{FieldManager: fieldManager + "-create"})
			return patched, true, err
		}

		want := makeObj("", "", "new")
		if err := rec.put(t.Context(), want, putOptions{
			check:    refuseClusterTerminating,
			preApply: preApply,
		}); err != nil {
			t.Fatalf("put with preApply: %v", err)
		}
		if attempts != 2 {
			t.Errorf("preApply attempts = %d, want 2", attempts)
		}
		if want.GetUID() != "" || want.GetResourceVersion() != "" {
			t.Errorf("put mutated caller object: uid=%q rv=%q", want.GetUID(), want.GetResourceVersion())
		}
		got := s.get(fakeObjKey("", "configmaps", systemNamespace, "cfg"))
		val, _, _ := unstructured.NestedString(got.Object, "data", "k")
		if val != "new" {
			t.Errorf("data.k = %q, want new", val)
		}
	})

	t.Run("fails immediately on preApply 422 when RV is unchanged", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		s.put(makeObj("uid-1", "1", "old"))
		rec := b.api.objects()

		attempts := 0
		preApply := func(_ context.Context, _ dynamic.ResourceInterface, o, _ *unstructured.Unstructured, _ types.UID, _ string) (*unstructured.Unstructured, bool, error) {
			attempts++
			return nil, true, apierrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, o.GetName(), nil)
		}

		err := rec.put(t.Context(), makeObj("", "", "new"), putOptions{preApply: preApply})
		if err == nil || !apierrors.IsInvalid(err) {
			t.Fatalf("put err = %v, want Invalid", err)
		}
		if attempts != 1 {
			t.Errorf("preApply attempts = %d, want 1", attempts)
		}
	})

	t.Run("propagates error when preApply returns didPatch false with non-nil error", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		s.put(makeObj("uid-1", "1", "old"))
		rec := b.api.objects()

		wantErr := errors.New("pre-apply failed")
		err := rec.put(t.Context(), makeObj("", "", "new"), putOptions{
			preApply: func(_ context.Context, _ dynamic.ResourceInterface, _, _ *unstructured.Unstructured, _ types.UID, _ string) (*unstructured.Unstructured, bool, error) {
				return nil, false, wantErr
			},
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("put err = %v, want %v", err, wantErr)
		}
	})

	t.Run("handles didPatch true with nil patched without panicking", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		s.put(makeObj("uid-1", "1", "old"))
		rec := b.api.objects()

		if err := rec.put(t.Context(), makeObj("", "", "new"), putOptions{
			preApply: func(_ context.Context, _ dynamic.ResourceInterface, _, _ *unstructured.Unstructured, _ types.UID, _ string) (*unstructured.Unstructured, bool, error) {
				return nil, true, nil
			},
		}); err != nil {
			t.Fatalf("put with nil patched: %v", err)
		}
	})

	t.Run("refuses without mutating when UID changes during preApply retry", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		s.put(makeObj("uid-1", "1", "old"))
		rec := b.api.objects()

		err := rec.put(t.Context(), makeObj("", "", "new"), putOptions{
			preApply: func(_ context.Context, _ dynamic.ResourceInterface, o, _ *unstructured.Unstructured, _ types.UID, _ string) (*unstructured.Unstructured, bool, error) {
				s.put(makeObj("uid-2", "1", "replaced"))
				return nil, true, apierrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, o.GetName(), nil)
			},
		})
		if err == nil || !apierrors.IsInvalid(err) {
			t.Fatalf("put err = %v, want Invalid", err)
		}
		got := s.get(fakeObjKey("", "configmaps", systemNamespace, "cfg"))
		if got.GetUID() != "uid-2" {
			t.Fatalf("replaced uid = %q, want uid-2", got.GetUID())
		}
		val, _, _ := unstructured.NestedString(got.Object, "data", "k")
		if val != "replaced" {
			t.Errorf("replaced object mutated: data.k = %q, want replaced", val)
		}
	})
}

func TestObjectReconcilerDeleteAndPrune(t *testing.T) {
	t.Parallel()

	t.Run("empty UID fails closed on deleteByUID, deleteByVersion, and deleteOwned", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		cm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "no-uid",
				"namespace": systemNamespace,
				"labels":    featureLabels(partMetricsServer, metricsServerName),
			},
		}}
		s.mu.Lock()
		s.objs[objectPathKey(cm)] = cm.DeepCopy()
		s.mu.Unlock()
		rec := b.api.objects()
		entry := objectEntryOf(cm)

		if err := rec.deleteByUID(t.Context(), entry, "", true); err == nil || !strings.Contains(err.Error(), "missing object UID") {
			t.Fatalf("deleteByUID(empty uid) = %v, want missing object UID", err)
		}
		if _, err := rec.deleteByVersion(t.Context(), entry, "", "1"); err == nil || !strings.Contains(err.Error(), "missing object UID") {
			t.Fatalf("deleteByVersion(empty uid) = %v, want missing object UID", err)
		}
		if err := rec.deleteOwned(t.Context(), entry, func(o metav1.Object) bool { return ownedByFeature(o, metricsServerName) }); err == nil || !strings.Contains(err.Error(), "missing object UID") {
			t.Fatalf("deleteOwned(empty uid) = %v, want missing object UID", err)
		}
		if s.get(objectPathKey(cm)) == nil {
			t.Fatal("object deleted despite empty UID")
		}
	})

	t.Run("deleteByUID honors ignoreConflict flag", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		cm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "c1",
				"namespace": systemNamespace,
				"labels":    featureLabels(partMetricsServer, metricsServerName),
			},
		}}
		s.put(cm)
		rec := b.api.objects()
		entry := objectEntryOf(cm)

		if err := rec.deleteByUID(t.Context(), entry, "wrong-uid", false); !apierrors.IsConflict(err) {
			t.Fatalf("deleteByUID(ignoreConflict=false) = %v, want Conflict", err)
		}
		if err := rec.deleteByUID(t.Context(), entry, "wrong-uid", true); err != nil {
			t.Fatalf("deleteByUID(ignoreConflict=true) = %v, want nil", err)
		}
		if s.get(objectPathKey(cm)) == nil {
			t.Fatal("object deleted despite UID mismatch")
		}
	})

	t.Run("deleteByVersion enforces RV precondition and deleteOwned handles 409-then-404 vs 409-still-present", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		cm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":            "c2",
				"namespace":       systemNamespace,
				"uid":             "u-c2",
				"resourceVersion": "5",
				"labels":          featureLabels(partMetricsServer, metricsServerName),
			},
		}}
		s.put(cm)
		rec := b.api.objects()
		entry := objectEntryOf(cm)

		conflictErr, err := rec.deleteByVersion(t.Context(), entry, "u-c2", "4")
		if err != nil || !apierrors.IsConflict(conflictErr) {
			t.Fatalf("deleteByVersion(stale RV) = (%v, %v), want (Conflict, nil)", conflictErr, err)
		}
		conflictErr, err = rec.deleteByVersion(t.Context(), entry, "u-c2", "5")
		if err != nil || conflictErr != nil {
			t.Fatalf("deleteByVersion(matching RV) = (%v, %v), want (nil, nil)", conflictErr, err)
		}

		s.put(cm)
		s.onDelete = func(s *fakeClusterServer, key string, _ *unstructured.Unstructured) (int, any, bool) {
			if key == objectPathKey(cm) {
				delete(s.objs, key)
				return http.StatusConflict, apierrors.NewConflict(corev1.Resource("configmaps"), "c2", errors.New("gone")).Status(), true
			}
			return 0, nil, false
		}
		if err := rec.deleteOwned(t.Context(), entry, func(o metav1.Object) bool { return ownedByFeature(o, metricsServerName) }); err != nil {
			t.Fatalf("deleteOwned(409 then 404) = %v, want nil", err)
		}

		s.put(cm)
		s.onDelete = func(_ *fakeClusterServer, key string, _ *unstructured.Unstructured) (int, any, bool) {
			if key == objectPathKey(cm) {
				return http.StatusConflict, apierrors.NewConflict(corev1.Resource("configmaps"), "c2", errors.New("replaced")).Status(), true
			}
			return 0, nil, false
		}
		if err := rec.deleteOwned(t.Context(), entry, func(o metav1.Object) bool { return ownedByFeature(o, metricsServerName) }); !apierrors.IsConflict(err) {
			t.Fatalf("deleteOwned(409 still present) = %v, want Conflict", err)
		}
	})

	t.Run("pruneOwned deletes only unkept owned entries and propagates formatted errors", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		ownedDrop := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "drop-me",
				"namespace": systemNamespace,
				"labels":    featureLabels(partMetricsServer, metricsServerName),
			},
		}}
		ownedKeep := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "keep-me",
				"namespace": systemNamespace,
				"labels":    featureLabels(partMetricsServer, metricsServerName),
			},
		}}
		foreign := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "foreign",
				"namespace": systemNamespace,
			},
		}}
		s.put(ownedDrop)
		s.put(ownedKeep)
		s.put(foreign)

		rec := b.api.objects()
		owned := func(o metav1.Object) bool { return ownedByFeature(o, metricsServerName) }
		candidates := entriesOf([]*unstructured.Unstructured{ownedDrop, ownedKeep, foreign})
		keep := entriesOf([]*unstructured.Unstructured{ownedKeep})
		if err := rec.pruneOwned(t.Context(), candidates, keep, owned, nil); err != nil {
			t.Fatalf("pruneOwned: %v", err)
		}
		if s.get(objectPathKey(ownedDrop)) != nil {
			t.Error("ownedDrop still present")
		}
		if s.get(objectPathKey(ownedKeep)) == nil {
			t.Error("ownedKeep was wrongly deleted")
		}
		if s.get(objectPathKey(foreign)) == nil {
			t.Error("foreign was wrongly deleted")
		}

		ownedFail := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "fail-delete",
				"namespace": systemNamespace,
				"labels":    featureLabels(partMetricsServer, metricsServerName),
			},
		}}
		s.put(ownedFail)
		s.onDelete = func(_ *fakeClusterServer, key string, _ *unstructured.Unstructured) (int, any, bool) {
			if key == objectPathKey(ownedFail) {
				return http.StatusInternalServerError, apierrors.NewInternalError(errors.New("boom")).Status(), true
			}
			return 0, nil, false
		}
		err := rec.pruneOwned(t.Context(), []objectEntry{objectEntryOf(ownedFail)}, nil, owned, func(e objectEntry, err error) error {
			return errors.New("custom:" + e.name + ":" + err.Error())
		})
		if err == nil || !strings.Contains(err.Error(), "custom:fail-delete:") {
			t.Fatalf("pruneOwned error = %v, want custom formatted error", err)
		}
	})
}

func TestObjectReconcilerRecordReadWritePreflightAndConcurrency(t *testing.T) {
	t.Parallel()

	s, b := newFakeClusterServer(t)
	rec := b.api.objects()
	spec := metricsServerRecordSpec()

	foreign := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      metricsServerStateName,
			"namespace": systemNamespace,
		},
		"data": map[string]any{"objects": "ConfigMap/kube-system/x"},
	}}
	s.put(foreign)

	if err := rec.preflight(t.Context(), []*unstructured.Unstructured{foreign}, nil); err != nil {
		t.Fatalf("preflight(nil check) = %v, want nil", err)
	}
	if err := rec.preflight(t.Context(), []*unstructured.Unstructured{foreign}, spec.check); err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
		t.Fatalf("preflight(foreign) = %v, want foreign refusal", err)
	}

	entries, cm, ok, err := rec.readRecord(t.Context(), spec)
	if err != nil || ok || cm != nil || len(entries) != 0 {
		t.Fatalf("readRecord(foreign) = (%v, %v, %t, %v), want empty/false/nil", entries, cm, ok, err)
	}
	if err := rec.writeRecord(t.Context(), spec, nil); err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
		t.Fatalf("writeRecord(foreign) = %v, want foreign refusal", err)
	}

	specWithOverride := spec
	specWithOverride.extraData = map[string]string{"objects": "clobbered", "extra": "kept"}
	obj := recordObject(specWithOverride, []objectEntry{{gk: schema.GroupKind{Kind: "ConfigMap"}, namespace: kubeSystemNamespace, name: "a"}})
	gotObjects, _, _ := unstructured.NestedString(obj.Object, "data", "objects")
	if gotObjects != "ConfigMap/kube-system/a" {
		t.Fatalf("recordObject data.objects = %q, want ConfigMap/kube-system/a", gotObjects)
	}

	s.mu.Lock()
	delete(s.objs, objectPathKey(foreign))
	s.mu.Unlock()
	want := []objectEntry{
		{gk: schema.GroupKind{Group: "apps", Kind: "Deployment"}, namespace: kubeSystemNamespace, name: metricsServerName},
	}
	if err := rec.writeRecord(t.Context(), spec, want); err != nil {
		t.Fatalf("writeRecord: %v", err)
	}
	got, cm, ok, err := rec.readRecord(t.Context(), spec)
	if err != nil || !ok || cm == nil || len(got) != 1 || !got[0].equal(want[0]) {
		t.Fatalf("readRecord(owned) = (%+v, %v, %t, %v), want %+v", got, cm, ok, err, want)
	}

	app := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	appEntry := objectEntry{gk: schema.GroupKind{Group: "apps", Kind: "Deployment"}, namespace: namespaceOf(app), name: "web"}
	snap := recordSnapshot{defaultHosts: `[{"route":"web","paths":[{"path":"/","container":"web","port":80}]}]`, deployID: "op_12345678", hasLabel: true}
	if err := rec.writeAppRecord(t.Context(), app, []objectEntry{appEntry}, snap); err != nil {
		t.Fatalf("writeAppRecord: %v", err)
	}
	readEntries, readSnap, err := rec.readAppRecord(t.Context(), app)
	if err != nil || len(readEntries) != 1 || !readEntries[0].equal(appEntry) || readSnap != snap {
		t.Fatalf("readAppRecord = (%+v, %+v, %v)", readEntries, readSnap, err)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			cmObj := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"metadata": map[string]any{
					"name":      fmt.Sprintf("conc-%d", i),
					"namespace": systemNamespace,
					"labels":    featureLabels(partMetricsServer, metricsServerName),
				},
				"data": map[string]any{"i": fmt.Sprint(i)},
			}}
			if err := rec.put(t.Context(), cmObj, putOptions{check: spec.check}); err != nil {
				t.Errorf("concurrent put %d: %v", i, err)
			}
		})
	}
	wg.Wait()
}

func TestObjectReconcilerAsAppliedIncludesUIDTestAndExistingInNamespaceCaseInsensitive(t *testing.T) {
	t.Parallel()

	var patchBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api":
			writeTestJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
		case r.URL.Path == "/apis":
			writeTestJSON(w, 200, metav1.APIGroupList{})
		case r.URL.Path == "/api/v1":
			writeTestJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "v1",
				APIResources: []metav1.APIResource{
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: []string{"get", "list", "create", "update", "patch", "delete"}},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ns/configmaps":
			writeTestJSON(w, 403, apierrors.NewForbidden(corev1.Resource("configmaps"), "", errors.New("no list")).Status())
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ns/configmaps/cm1":
			now := metav1.Now()
			writeTestJSON(w, 200, metav1.PartialObjectMetadata{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
				ObjectMeta: metav1.ObjectMeta{Name: "cm1", Namespace: "ns", DeletionTimestamp: &now},
			})
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/namespaces/ns/configmaps/cm-apply":
			if r.Header.Get("Content-Type") == string(types.JSONPatchType) {
				var ops []map[string]any
				_ = json.NewDecoder(r.Body).Decode(&ops)
				patchBody, _ = json.Marshal(ops)
				writeTestJSON(w, 200, map[string]any{
					"apiVersion": "v1",
					"kind":       "ConfigMap",
					"metadata":   map[string]any{"name": "cm-apply", "namespace": "ns", "uid": "uid-apply"},
				})
				return
			}
			writeTestJSON(w, 200, map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"metadata": map[string]any{
					"name":      "cm-apply",
					"namespace": "ns",
					"uid":       "uid-apply",
					"managedFields": []map[string]any{
						{"manager": fieldManager + "-create", "operation": "Update"},
					},
				},
			})
		default:
			writeTestJSON(w, 404, apierrors.NewNotFound(corev1.Resource("configmaps"), "x").Status())
		}
	}))
	defer srv.Close()

	a, err := newAPI(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatalf("newAPI: %v", err)
	}
	rec := a.objects()

	mixedEntry := objectEntry{gk: schema.GroupKind{Kind: "CoNfIgMaP"}, namespace: "ns", name: "cm1"}
	canonEntry := objectEntry{gk: schema.GroupKind{Kind: "ConfigMap"}, namespace: "ns", name: "cm1"}
	otherNSEntry := objectEntry{gk: schema.GroupKind{Kind: "ConfigMap"}, namespace: "other-ns", name: "cm1"}
	there, err := rec.existingInNamespace(t.Context(), "ns", []objectEntry{mixedEntry, otherNSEntry})
	if err != nil {
		t.Fatalf("existingInNamespace: %v", err)
	}
	got, ok := there.get(canonEntry)
	if !ok || !got.leaving {
		t.Fatalf("existingInNamespace(mixed-case + 403 Get fallback) = (%+v, %t), want leaving=true", got, ok)
	}
	if _, ok := there.get(otherNSEntry); ok {
		t.Error("existingInNamespace returned entry from mismatched namespace")
	}
	parsedEntries, err := rec.parseScopedEntries(t.Context(), "ns", "test", "CoNfIgMaP/cm1\nConfigMap/cm2")
	if err != nil || len(parsedEntries) != 2 || parsedEntries[0].gk.Kind != "ConfigMap" || parsedEntries[1].gk.Kind != "ConfigMap" {
		t.Fatalf("parseScopedEntries(mixed-case) = (%+v, %v), want both canonicalized to ConfigMap", parsedEntries, err)
	}

	applied := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "cm-apply",
			"namespace": "ns",
			"uid":       "uid-apply",
			"managedFields": []any{
				map[string]any{"manager": fieldManager + "-create", "operation": "Update"},
			},
		},
	}}
	r, err := rec.resource(t.Context(), applied)
	if err != nil {
		t.Fatalf("resource: %v", err)
	}
	if err := rec.asApplied(t.Context(), r, applied); err != nil {
		t.Fatalf("asApplied: %v", err)
	}
	if !strings.Contains(string(patchBody), `"/metadata/uid"`) || !strings.Contains(string(patchBody), `"uid-apply"`) {
		t.Fatalf("asApplied patch = %s, want atomic /metadata/uid test op", string(patchBody))
	}
}

func BenchmarkObjectEntryNormKeyLookup(b *testing.B) {
	entries := make([]objectEntry, 500)
	for i := range entries {
		entries[i] = objectEntry{
			gk:        schema.GroupKind{Group: "networking.k8s.io", Kind: "Ingress"},
			namespace: "acme-prod-shop",
			name:      fmt.Sprintf("route-%03d", i),
		}
	}
	b.ResetTimer()
	for range b.N {
		set := make(map[objectEntry]struct{}, len(entries))
		for _, e := range entries {
			set[e.normKey()] = struct{}{}
		}
		for _, e := range entries {
			if _, ok := set[e.normKey()]; !ok {
				b.Fatal("missing entry")
			}
		}
	}
}
