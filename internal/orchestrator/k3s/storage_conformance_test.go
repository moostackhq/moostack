package k3s

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/moostackhq/moostack/internal/model"
)

type countingDialHost struct {
	dials atomic.Int32
}

func (*countingDialHost) Run(context.Context, string, io.Reader) (string, error)       { return "", nil }
func (*countingDialHost) RunStoppable(context.Context, string) (string, error)         { return "", nil }
func (*countingDialHost) Upload(context.Context, string, io.Reader, fs.FileMode) error { return nil }
func (h *countingDialHost) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	h.dials.Add(1)
	return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
}

func sampleOptionValue(sp model.StorageOptionSpec, alt bool, endpoint, caPEM string) string {
	switch sp.Kind {
	case model.StorageOptionEnum:
		if alt && len(sp.Allowed) > 1 {
			if sp.Allowed[0] == sp.Default {
				return sp.Allowed[1]
			}
			return sp.Allowed[0]
		}
		if sp.Default != "" {
			return sp.Default
		}
		if len(sp.Allowed) > 0 {
			return sp.Allowed[0]
		}
	case model.StorageOptionURL:
		if endpoint != "" {
			return endpoint
		}
		return "https://127.0.0.1:8443/v1"
	case model.StorageOptionPEM:
		return caPEM
	default:
		if sp.Default != "" && !alt {
			return sp.Default
		}
		if alt {
			return "alt-value"
		}
		return "value"
	}
	return ""
}

func sampleCreds(spec model.StorageProviderSpec, suffix string) map[string]string {
	if len(spec.Credentials) == 0 {
		return nil
	}
	out := make(map[string]string, len(spec.Credentials))
	for _, c := range spec.Credentials {
		out[c.Name] = "secret_" + c.Name + "_" + suffix
	}
	return out
}

func sampleProviderConfig(spec model.StorageProviderSpec, backendCount int, version, credSuffix, endpoint, caPEM string, altBackend bool) model.StorageProvider {
	pOpts := map[string]string{}
	for _, sp := range spec.ProviderOptions {
		if sp.Kind == model.StorageOptionURL && endpoint == "" && !sp.Required {
			continue
		}
		if sp.Kind == model.StorageOptionPEM && caPEM == "" && !sp.Required {
			continue
		}
		if v := sampleOptionValue(sp, false, endpoint, caPEM); v != "" {
			pOpts[sp.Name] = v
		}
	}
	backends := make([]model.StorageBackend, 0, backendCount)
	for i := range backendCount {
		name := spec.Name
		if i > 0 {
			name = spec.Name + "-alt"
		}
		bOpts := map[string]string{}
		for _, sp := range spec.BackendOptions {
			useAlt := altBackend || i > 0
			if v := sampleOptionValue(sp, useAlt, "", ""); v != "" {
				bOpts[sp.Name] = v
			}
		}
		backends = append(backends, model.StorageBackend{Name: name, Options: bOpts})
	}
	creds := sampleCreds(spec, credSuffix)
	return model.StorageProvider{
		Name:        spec.Name,
		Version:     version,
		Options:     pOpts,
		Credentials: creds,
		SecretHash:  model.StorageSecretHash(creds),
		Backends:    backends,
	}
}

func makeGenericCSIReadyHook(s *fakeClusterServer, plan csiPlan) {
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil {
			return 0, nil, false
		}
		ctrlResource := "deployments"
		if plan.ControllerKind == csiControllerStatefulSet {
			ctrlResource = "statefulsets"
		}
		switch key {
		case fakeObjKey("apps", ctrlResource, plan.Namespace, plan.ControllerName):
			cp := obj.DeepCopy()
			if plan.ControllerKind == csiControllerStatefulSet {
				cp.Object["status"] = map[string]any{
					"observedGeneration": cp.GetGeneration(),
					"replicas":           int64(1),
					"updatedReplicas":    int64(1),
					"readyReplicas":      int64(1),
					"currentRevision":    "rev-1",
					"updateRevision":     "rev-1",
				}
			} else {
				cp.Object["status"] = map[string]any{
					"observedGeneration": cp.GetGeneration(),
					"replicas":           int64(1),
					"updatedReplicas":    int64(1),
					"availableReplicas":  int64(1),
				}
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", plan.Namespace, plan.NodeDaemonSetName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration":     cp.GetGeneration(),
				"desiredNumberScheduled": int64(1),
				"updatedNumberScheduled": int64(1),
				"numberReady":            int64(1),
			}
			return 200, cp.Object, true
		}
		return 0, nil, false
	}
}

func TestStorageDriverConformance(t *testing.T) {
	t.Parallel()
	caPEM := testStorageCA(t)

	for _, drv := range registeredStorageDrivers {
		spec := drv.Spec()
		t.Run(spec.Name, func(t *testing.T) {
			t.Parallel()

			if spec.Name == "" {
				t.Fatal("Spec().Name is empty")
			}
			if _, err := model.ParseVolumeSize(spec.Volume.Bounds.DefaultSize); err != nil {
				t.Fatalf("Spec().Volume.Bounds.DefaultSize %q invalid: %v", spec.Volume.Bounds.DefaultSize, err)
			}
			if spec.BuiltIn {
				plan, err := drv.BuildCSIPlan(model.StorageProvider{Name: spec.Name, Backends: []model.StorageBackend{{Name: spec.Name}}})
				if err != nil {
					t.Fatalf("built-in BuildCSIPlan: %v", err)
				}
				if len(plan.Objects) != 0 {
					t.Errorf("built-in BuildCSIPlan returned %d objects, want 0", len(plan.Objects))
				}
				if err := drv.VerifyCredentials(t.Context(), &countingDialHost{}, model.StorageProvider{Name: spec.Name}); err != nil {
					t.Errorf("built-in VerifyCredentials: %v", err)
				}
				return
			}

			for _, count := range []int{1, 2} {
				t.Run(func() string {
					if count == 1 {
						return "rendered-1-backend"
					}
					return "rendered-2-backends"
				}(), func(t *testing.T) {
					t.Parallel()
					cfg := sampleProviderConfig(spec, count, "v2.25.0", "conformance1", "https://10.0.2.2:8443/v1", caPEM, false)
					if err := drv.ValidateProvider(cfg); err != nil {
						t.Fatalf("ValidateProvider: %v", err)
					}
					plan, err := drv.BuildCSIPlan(cfg)
					if err != nil {
						t.Fatalf("BuildCSIPlan: %v", err)
					}
					if len(plan.StorageClasses) != count {
						t.Fatalf("StorageClasses = %d, want %d", len(plan.StorageClasses), count)
					}

					snap := csiLiveSnapshot{ProviderObjects: map[string]*unstructured.Unstructured{}}
					var nodeObj *unstructured.Unstructured
					var ctrlObj *unstructured.Unstructured
					for _, o := range plan.Objects {
						checkObjectName(t, o)
						labels := o.GetLabels()
						checkLabels(t, o.GetKind()+"/"+o.GetName(), labels, false, model.AppRef{}, o.GetKind(), o.GetName())
						checkAnnotations(t, o.GetKind()+"/"+o.GetName(), o.GetAnnotations())
						checkSelectorAndTemplate(t, o, false, model.AppRef{})
						if labels[managedByLabel] != managedByValue {
							t.Errorf("%s/%s missing managed-by label", o.GetKind(), o.GetName())
						}
						if labels[storageLabel] != spec.Name {
							t.Errorf("%s/%s storage label = %q, want %q", o.GetKind(), o.GetName(), labels[storageLabel], spec.Name)
						}
						snap.ProviderObjects[o.GetKind()+"/"+o.GetName()] = o.DeepCopy()
						switch o.GetKind() {
						case "StorageClass":
							var sc storagev1.StorageClass
							if err := runtime.DefaultUnstructuredConverter.FromUnstructured(o.Object, &sc); err != nil {
								t.Fatalf("convert StorageClass: %v", err)
							}
							snap.StorageClasses = append(snap.StorageClasses, sc)
							if _, hasDefault := o.GetAnnotations()["storageclass.kubernetes.io/is-default-class"]; hasDefault {
								t.Errorf("StorageClass/%s must not set is-default-class", o.GetName())
							}
							if got, _, _ := unstructured.NestedString(o.Object, "reclaimPolicy"); got != "Delete" {
								t.Errorf("StorageClass/%s reclaimPolicy = %q, want Delete", o.GetName(), got)
							}
							if labels[storageBackendLabel] != o.GetName() {
								t.Errorf("StorageClass/%s storage-backend label = %q, want %q", o.GetName(), labels[storageBackendLabel], o.GetName())
							}
						case "DaemonSet":
							if o.GetName() == plan.NodeDaemonSetName {
								nodeObj = o
							}
						case "Deployment", "StatefulSet":
							if o.GetName() == plan.ControllerName {
								ctrlObj = o
							}
						}
					}

					if ctrlObj == nil {
						t.Fatal("CSI plan missing controller workload")
					}
					if got, _, _ := unstructured.NestedString(ctrlObj.Object, "spec", "template", "metadata", "annotations", secretHashAnnotation); got != cfg.SecretHash {
						t.Errorf("controller secret-hash = %q, want %q", got, cfg.SecretHash)
					}
					if plan.CAHash != "" {
						if got, _, _ := unstructured.NestedString(ctrlObj.Object, "spec", "template", "metadata", "annotations", caHashAnnotation); got != plan.CAHash {
							t.Errorf("controller ca-hash = %q, want %q", got, plan.CAHash)
						}
					}
					if nodeObj == nil {
						t.Fatal("CSI plan missing node DaemonSet")
					}
					nodeJSON, _ := json.Marshal(nodeObj.Object)
					if plan.SecretName != "" && strings.Contains(string(nodeJSON), plan.SecretName) {
						t.Errorf("node DaemonSet must not reference credential Secret %q", plan.SecretName)
					}
					for _, v := range cfg.Credentials {
						if strings.Contains(string(nodeJSON), v) {
							t.Errorf("node DaemonSet leaked raw credential")
						}
					}

					ver, opts, liveBackends, secOK, imgOK := drv.InspectLive(snap)
					if ver != cfg.Version {
						t.Errorf("InspectLive version = %q, want %q", ver, cfg.Version)
					}
					if !secOK {
						t.Error("InspectLive secretConsistent = false, want true")
					}
					if !imgOK {
						t.Error("InspectLive imagesMatch = false, want true")
					}
					if len(liveBackends) != count {
						t.Errorf("InspectLive backends = %d, want %d", len(liveBackends), count)
					}
					for k, want := range cfg.Options {
						if opts[k] != want {
							t.Errorf("InspectLive option %q = %q, want %q", k, opts[k], want)
						}
					}
				})
			}

			t.Run("verify-credentials", func(t *testing.T) {
				t.Parallel()
				hasURL := slices.ContainsFunc(spec.ProviderOptions, func(o model.StorageOptionSpec) bool {
					return o.Kind == model.StorageOptionURL
				})
				if !hasURL || len(spec.Credentials) == 0 {
					return
				}

				mode := "ok"
				srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch mode {
					case "redirect":
						http.Redirect(w, r, "https://redirect.example/leak", http.StatusFound)
					case "unauth":
						w.WriteHeader(http.StatusUnauthorized)
					default:
						w.WriteHeader(http.StatusOK)
						_, _ = io.WriteString(w, `{}`)
					}
				}))
				t.Cleanup(srv.Close)
				srvCA := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))

				host := &countingDialHost{}
				cfgOK := sampleProviderConfig(spec, 1, "v2.25.0", "probe1", srv.URL+"/v1", srvCA, false)
				if err := drv.VerifyCredentials(t.Context(), host, cfgOK); err != nil {
					t.Fatalf("VerifyCredentials(valid): %v", err)
				}
				if host.dials.Load() == 0 {
					t.Error("VerifyCredentials did not dial via Host.DialTCP")
				}

				mode = "redirect"
				if err := drv.VerifyCredentials(t.Context(), host, cfgOK); err == nil {
					t.Error("VerifyCredentials followed HTTP redirect")
				} else {
					for _, v := range cfgOK.Credentials {
						if strings.Contains(err.Error(), v) {
							t.Errorf("redirect error leaked credential")
						}
					}
				}

				mode = "unauth"
				if err := drv.VerifyCredentials(t.Context(), host, cfgOK); err == nil {
					t.Error("VerifyCredentials accepted 401")
				} else {
					for _, v := range cfgOK.Credentials {
						if strings.Contains(err.Error(), v) {
							t.Errorf("401 error leaked credential")
						}
					}
				}

				mode = "ok"
				cfgNoCA := sampleProviderConfig(spec, 1, "v2.25.0", "probe2", srv.URL+"/v1", "", false)
				if err := drv.VerifyCredentials(t.Context(), host, cfgNoCA); err == nil {
					t.Error("VerifyCredentials without CA trusted self-signed TLS server")
				} else {
					for _, v := range cfgNoCA.Credentials {
						if strings.Contains(err.Error(), v) {
							t.Errorf("TLS error leaked credential")
						}
					}
				}
			})

			t.Run("lifecycle-2-backends-prune-rotate-bump-guards-teardown", func(t *testing.T) {
				t.Parallel()
				s, b := newFakeClusterServer(t)
				b.drivers = []storageDriver{localStorageDriver{}, drv}

				cfgTwo := sampleProviderConfig(spec, 2, "v2.25.0", "life1", "", "", false)
				plan, err := drv.BuildCSIPlan(cfgTwo)
				if err != nil {
					t.Fatalf("BuildCSIPlan: %v", err)
				}
				makeGenericCSIReadyHook(s, plan)

				fullCfg := model.StorageConfig{
					Default: "local",
					Providers: []model.StorageProvider{
						{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
						cfgTwo,
					},
				}
				if err := b.ReconcileStorage(t.Context(), fullCfg, nil); err != nil {
					t.Fatalf("enable 2 backends: %v", err)
				}
				st, err := b.ClusterState(t.Context())
				if err != nil {
					t.Fatalf("ClusterState: %v", err)
				}
				pi := slices.IndexFunc(st.Storage, func(p model.StorageProviderState) bool { return p.Name == spec.Name })
				if pi < 0 || !st.Storage[pi].Ready || len(st.Storage[pi].Backends) != 2 {
					t.Fatalf("ClusterState after 2-backend enable = %+v", st.Storage)
				}

				// Immutable StorageClass option change on backend 0 only.
				sc0Before := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", cfgTwo.Backends[0].Name))
				sc1Before := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", cfgTwo.Backends[1].Name))
				if sc0Before == nil || sc1Before == nil {
					t.Fatal("expected both StorageClasses to exist")
				}
				if len(spec.BackendOptions) > 0 {
					cfgMut := cfgTwo.Clone()
					cfgMut.Backends[0].Options = map[string]string{}
					for _, sp := range spec.BackendOptions {
						cfgMut.Backends[0].Options[sp.Name] = sampleOptionValue(sp, true, "", "")
					}
					fullMut := fullCfg
					fullMut.Providers = []model.StorageProvider{
						{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
						cfgMut,
					}
					if err := b.ReconcileStorage(t.Context(), fullMut, nil); err != nil {
						t.Fatalf("immutable SC replace: %v", err)
					}
					sc0After := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", cfgTwo.Backends[0].Name))
					sc1After := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", cfgTwo.Backends[1].Name))
					if sc0After == nil || sc0After.GetUID() == sc0Before.GetUID() {
						t.Error("mutated StorageClass was not replaced with a new UID")
					}
					if sc1After == nil || sc1After.GetUID() != sc1Before.GetUID() {
						t.Error("unchanged second StorageClass was unexpectedly replaced")
					}
				}

				// Per-backend in-use refusal on backend 1, then prune backend 1.
				b1Name := cfgTwo.Backends[1].Name
				pvcKey := fakeObjKey("", "persistentvolumeclaims", "acme-prod-app", "vol1")
				s.put(&unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "v1",
					"kind":       "PersistentVolumeClaim",
					"metadata": map[string]any{
						"name":      "vol1",
						"namespace": "acme-prod-app",
						"labels":    map[string]any{projectLabel: "acme", environmentLabel: "prod", appLabel: "app"},
					},
					"spec": map[string]any{"storageClassName": b1Name},
				}})
				cfgOne := sampleProviderConfig(spec, 1, "v2.25.0", "life1", "", "", false)
				fullOne := model.StorageConfig{
					Default: "local",
					Providers: []model.StorageProvider{
						{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
						cfgOne,
					},
				}
				if err := b.ReconcileStorage(t.Context(), fullOne, nil); err == nil || !strings.Contains(err.Error(), "acme/prod/app/vol1") {
					t.Fatalf("prune in-use backend = %v, want acme/prod/app/vol1 error", err)
				}
				s.mu.Lock()
				delete(s.objs, pvcKey)
				s.mu.Unlock()
				if err := b.ReconcileStorage(t.Context(), fullOne, nil); err != nil {
					t.Fatalf("prune unused backend: %v", err)
				}
				if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", b1Name)) != nil {
					t.Errorf("StorageClass/%s was not pruned", b1Name)
				}

				// Secret rotation + version bump.
				cfgRot := sampleProviderConfig(spec, 1, "v2.26.0", "life2", "", "", false)
				if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
					Default: "local",
					Providers: []model.StorageProvider{
						{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
						cfgRot,
					},
				}, nil); err != nil {
					t.Fatalf("rotate + version bump: %v", err)
				}
				stRot, err := b.ClusterState(t.Context())
				if err != nil {
					t.Fatalf("ClusterState after rotate: %v", err)
				}
				pi = slices.IndexFunc(stRot.Storage, func(p model.StorageProviderState) bool { return p.Name == spec.Name })
				if pi < 0 || !stRot.Storage[pi].Ready || stRot.Storage[pi].Version != "v2.26.0" || stRot.Storage[pi].SecretHash != cfgRot.SecretHash {
					t.Fatalf("ClusterState after rotate+bump = %+v", stRot.Storage)
				}

				// Provider-wide in-use guards: PVC, unbound PV, VolumeAttachment.
				s.put(&unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "v1",
					"kind":       "PersistentVolumeClaim",
					"metadata":   map[string]any{"name": "vol0", "namespace": "acme-prod-app"},
					"spec":       map[string]any{"storageClassName": cfgRot.Backends[0].Name},
				}})
				if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err == nil {
					t.Fatal("teardown succeeded with live PVC")
				}
				s.mu.Lock()
				delete(s.objs, fakeObjKey("", "persistentvolumeclaims", "acme-prod-app", "vol0"))
				s.mu.Unlock()

				pvKey := fakeObjKey("", "persistentvolumes", "", "pv-orphan")
				s.put(&unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "v1",
					"kind":       "PersistentVolume",
					"metadata":   map[string]any{"name": "pv-orphan"},
					"spec":       map[string]any{"csi": map[string]any{"driver": plan.CSIDriverName, "volumeHandle": "h1"}},
				}})
				if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err == nil || !strings.Contains(err.Error(), "pv/pv-orphan") {
					t.Fatalf("teardown with orphan PV = %v, want pv/pv-orphan error", err)
				}
				s.mu.Lock()
				delete(s.objs, pvKey)
				s.mu.Unlock()

				vaKey := fakeObjKey("storage.k8s.io", "volumeattachments", "", "va-orphan")
				s.put(&unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "storage.k8s.io/v1",
					"kind":       "VolumeAttachment",
					"metadata":   map[string]any{"name": "va-orphan"},
					"spec":       map[string]any{"attacher": plan.CSIDriverName, "nodeName": "node-1"},
				}})
				if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err == nil || !strings.Contains(err.Error(), "volumeattachment/va-orphan") {
					t.Fatalf("teardown with orphan VolumeAttachment = %v, want volumeattachment/va-orphan error", err)
				}
				s.mu.Lock()
				delete(s.objs, vaKey)
				s.mu.Unlock()

				// Full teardown leaves zero objects.
				if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err != nil {
					t.Fatalf("teardown: %v", err)
				}
				if len(s.keys()) != 0 {
					t.Errorf("leftover objects after teardown: %v", s.keys())
				}
			})
		})
	}
}
