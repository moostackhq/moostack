package k3s

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestObjectsOfEmitsExplicitStorageClassNameAndSizes(t *testing.T) {
	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers: []model.Container{
			{
				Name:     "web",
				Image:    "nginx:1",
				Replicas: 1,
				Volumes: []model.Volume{
					{Name: "shorthand", Path: "/shorthand"},
					{Name: "local-big", Path: "/local-big"},
					{Name: "hetzner-def", Path: "/hetzner-def"},
					{Name: "uploads", Path: "/uploads"},
				},
			},
		},
		VolumeSpecs: []model.VolumeSpec{
			{Name: "local-big", Storage: "local", SizeRaw: "5Gi", SizeBytes: 5 << 30},
			{Name: "hetzner-def", Storage: "hetzner"},
			{Name: "uploads", Storage: "hetzner", SizeRaw: "20Gi", SizeBytes: 20 << 30},
		},
	}

	_, parsedObjs, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}

	got := map[string]struct{ class, size string }{}
	for _, o := range parsedObjs {
		if o.GetKind() != claimKind {
			continue
		}
		sc, _, _ := unstructured.NestedString(o.Object, "spec", "storageClassName")
		sz, _, _ := unstructured.NestedString(o.Object, "spec", "resources", "requests", "storage")
		got[o.GetName()] = struct{ class, size string }{sc, sz}
	}

	want := map[string]struct{ class, size string }{
		"shorthand":   {"local-path", "1Gi"},
		"local-big":   {"local-path", "5Gi"},
		"hetzner-def": {"hetzner", "1Gi"},
		"uploads":     {"hetzner", "20Gi"},
	}
	if len(got) != len(want) {
		t.Fatalf("got PVCs %+v, want %+v", got, want)
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("PVC %s = %+v, want %+v", name, got[name], w)
		}
	}
}

type volumeClusterStub struct {
	hetznerEnabled bool
	hetznerReady   bool
	nsExists       bool
	pvcs           []corev1.PersistentVolumeClaim
	pvcForbidden   bool
}

func (s *volumeClusterStub) backend(t *testing.T) *Backend {
	t.Helper()
	tok := "hc_test_token"
	hash := model.StorageSecretHash(map[string]string{"token": tok})
	hcPlan, err := (hetznerStorageDriver{}).BuildCSIPlan(model.StorageProvider{
		Name:        hetznerProviderName,
		Version:     testHCloudCSIVersion,
		SecretHash:  hash,
		Credentials: map[string]string{"token": tok},
		Backends:    []model.StorageBackend{{Name: "hetzner", Options: map[string]string{"fs": "ext4"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var hcDepObj, hcDSObj *unstructured.Unstructured
	for _, o := range hcPlan.Objects {
		if o.GetKind() == "Deployment" {
			hcDepObj = o.DeepCopy()
		} else if o.GetKind() == "DaemonSet" {
			hcDSObj = o.DeepCopy()
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		switch r.URL.Path {
		case "/api":
			write(200, metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "v1",
				APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: []string{"get", "list", "create", "patch"}},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: []string{"get", "list", "create", "patch"}},
					{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: []string{"get", "list", "create", "patch"}},
					{Name: "services", Namespaced: true, Kind: "Service", Verbs: []string{"get", "list", "create", "patch"}},
					{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: []string{"get", "list", "create", "patch"}},
				},
			})
		case "/apis":
			write(200, metav1.APIGroupList{
				Groups: []metav1.APIGroup{
					{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
					{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
				},
			})
		case "/apis/apps/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "apps/v1",
				APIResources: []metav1.APIResource{
					{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: []string{"get", "list", "create", "patch"}},
				},
			})
		case "/apis/networking.k8s.io/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "networking.k8s.io/v1",
				APIResources: []metav1.APIResource{
					{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: []string{"get", "list", "create", "patch"}},
				},
			})
		case "/apis/rbac.authorization.k8s.io/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "rbac.authorization.k8s.io/v1",
				APIResources: []metav1.APIResource{
					{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: []string{"get", "list", "create", "patch"}},
				},
			})
		case "/api/v1/namespaces":
			var items []corev1.Namespace
			if s.nsExists {
				items = append(items, corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "acme-prod-shop",
						Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"},
					},
				})
			}
			write(200, corev1.NamespaceList{Items: items})
		case "/api/v1/namespaces/acme-prod-shop":
			if !s.nsExists {
				write(404, apierrors.NewNotFound(corev1.Resource("namespaces"), "acme-prod-shop").Status())
				return
			}
			write(200, corev1.Namespace{
				TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
				ObjectMeta: metav1.ObjectMeta{
					Name:   "acme-prod-shop",
					Labels: map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"},
				},
			})
		case "/api/v1/namespaces/acme-prod-shop/configmaps/app-state":
			write(200, corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
				Data:       map[string]string{"objects": "PersistentVolumeClaim/data"},
			})
		case "/api/v1/namespaces/acme-prod-shop/configmaps":
			write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}})
		case "/api/v1/namespaces/acme-prod-shop/secrets":
			write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
		case "/api/v1/namespaces/acme-prod-shop/services":
			write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: s.pvcs})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
			write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}})
		case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
			write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
		case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
			write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
		case "/api/v1/persistentvolumeclaims":
			if s.pvcForbidden {
				write(403, apierrors.NewForbidden(corev1.Resource("persistentvolumeclaims"), "", nil).Status())
				return
			}
			write(200, corev1.PersistentVolumeClaimList{Items: s.pvcs})
		case "/api/v1/persistentvolumes":
			write(200, corev1.PersistentVolumeList{})
		case "/apis/storage.k8s.io/v1/volumeattachments":
			write(200, storagev1.VolumeAttachmentList{})
		case "/apis/storage.k8s.io/v1/storageclasses":
			var items []storagev1.StorageClass
			if s.hetznerEnabled {
				items = append(items, storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hetzner",
						Labels: map[string]string{
							managedByLabel:      managedByValue,
							storageLabel:        hetznerProviderName,
							storageBackendLabel: "hetzner",
						},
					},
					Provisioner:          hcloudCSIDriverName,
					AllowVolumeExpansion: ptr.To(true),
					VolumeBindingMode:    ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
					ReclaimPolicy:        ptr.To(corev1.PersistentVolumeReclaimDelete),
					Parameters:           map[string]string{"fsType": "ext4"},
				})
			}
			write(200, storagev1.StorageClassList{Items: items})
		case "/apis/storage.k8s.io/v1/storageclasses/hetzner":
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(storagev1.Resource("storageclasses"), "hetzner").Status())
				return
			}
			write(200, storagev1.StorageClass{
				ObjectMeta: metav1.ObjectMeta{
					Name: "hetzner",
					Labels: map[string]string{
						managedByLabel:      managedByValue,
						storageLabel:        hetznerProviderName,
						storageBackendLabel: "hetzner",
					},
				},
				Provisioner:          hcloudCSIDriverName,
				AllowVolumeExpansion: ptr.To(true),
				VolumeBindingMode:    ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
				ReclaimPolicy:        ptr.To(corev1.PersistentVolumeReclaimDelete),
				Parameters:           map[string]string{"fsType": "ext4"},
			})
		case "/apis/storage.k8s.io/v1/csidrivers/csi.hetzner.cloud":
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(storagev1.Resource("csidrivers"), hcloudCSIDriverName).Status())
				return
			}
			write(200, storagev1.CSIDriver{
				ObjectMeta: metav1.ObjectMeta{Name: hcloudCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hetznerProviderName}},
			})
		case "/api/v1/namespaces/kube-system/secrets/" + hcloudSecretName:
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(corev1.Resource("secrets"), hcloudSecretName).Status())
				return
			}
			write(200, corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:        hcloudSecretName,
					Namespace:   csiNamespace,
					Labels:      map[string]string{managedByLabel: managedByValue, storageLabel: hetznerProviderName},
					Annotations: map[string]string{secretHashAnnotation: hash},
				},
				Data: map[string][]byte{"token": []byte(tok)},
			})
		case "/api/v1/namespaces/kube-system/configmaps/" + hcloudCAConfigMapName:
			write(404, apierrors.NewNotFound(corev1.Resource("configmaps"), hcloudCAConfigMapName).Status())
		case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(hetznerProviderName):
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(corev1.Resource("configmaps"), storageStateName(hetznerProviderName)).Status())
				return
			}
			write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(hetznerProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hetznerProviderName}}})
		case "/apis/apps/v1/namespaces/kube-system/deployments/hcloud-csi-controller":
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(appsv1.Resource("deployments"), hcloudControllerName).Status())
				return
			}
			avail := int64(0)
			if s.hetznerReady {
				avail = 1
			}
			cp := hcDepObj.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{
				"observedGeneration": int64(1),
				"replicas":           avail,
				"updatedReplicas":    avail,
				"readyReplicas":      avail,
				"availableReplicas":  avail,
			}
			write(200, cp.Object)
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/hcloud-csi-node":
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(appsv1.Resource("daemonsets"), hcloudNodeName).Status())
				return
			}
			ready := int64(0)
			if s.hetznerReady {
				ready = 1
			}
			cp := hcDSObj.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{
				"observedGeneration":     int64(1),
				"desiredNumberScheduled": int64(1),
				"updatedNumberScheduled": ready,
				"numberReady":            ready,
			}
			write(200, cp.Object)
		case "/api/v1/namespaces/kube-system/pods":
			write(200, corev1.PodList{})
		case "/api/v1/configmaps":
			write(200, corev1.ConfigMapList{})
		case "/apis/apps/v1/deployments":
			write(200, appsv1.DeploymentList{})
		case "/apis/apps/v1/replicasets":
			write(200, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/statefulsets":
			write(200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/daemonsets":
			write(200, appsv1.DaemonSetList{})
		case "/apis/batch/v1/cronjobs":
			write(200, batchv1.CronJobList{})
		case "/apis/batch/v1/jobs":
			write(200, batchv1.JobList{})
		case "/api/v1/replicationcontrollers":
			write(200, corev1.ReplicationControllerList{})
		case "/apis/networking.k8s.io/v1/ingresses":
			write(200, networkingv1.IngressList{})
		default:
			write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{
		Host:          srv.URL,
		QPS:           100,
		Burst:         100,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func makeVolumeApp(storage, size string, strategy model.DeployStrategy) model.App {
	var sizeBytes int64
	if size != "" {
		sizeBytes, _ = model.ParseVolumeSize(size)
	}
	return model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers: []model.Container{
			{
				Name:     "web",
				Image:    "nginx:1",
				Replicas: 1,
				Strategy: strategy,
				Volumes:  []model.Volume{{Name: "data", Path: "/data"}},
			},
		},
		VolumeSpecs: []model.VolumeSpec{
			{Name: "data", Storage: storage, SizeRaw: size, SizeBytes: sizeBytes},
		},
	}
}

func TestCheckOnClusterVolumeGuards(t *testing.T) {
	t.Run("unknown backend refused", func(t *testing.T) {
		b := (&volumeClusterStub{}).backend(t)
		err := b.CheckOnCluster(t.Context(), makeVolumeApp("s3", "10Gi", model.StrategyDefault))
		if err == nil || !strings.Contains(err.Error(), "not enabled") {
			t.Fatalf("CheckOnCluster = %v, want not enabled error", err)
		}
	})

	t.Run("disabled hetzner backend refused", func(t *testing.T) {
		b := (&volumeClusterStub{hetznerEnabled: false}).backend(t)
		err := b.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", "10Gi", model.StrategyDefault))
		if err == nil || !strings.Contains(err.Error(), "not enabled") {
			t.Fatalf("CheckOnCluster = %v, want not enabled error", err)
		}
	})

	t.Run("unready hetzner backend refused", func(t *testing.T) {
		b := (&volumeClusterStub{hetznerEnabled: true, hetznerReady: false}).backend(t)
		err := b.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", "10Gi", model.StrategyDefault))
		if err == nil || !strings.Contains(err.Error(), "not ready") {
			t.Fatalf("CheckOnCluster = %v, want not ready error", err)
		}
	})

	t.Run("hetzner size bounds partitions", func(t *testing.T) {
		b := (&volumeClusterStub{hetznerEnabled: true, hetznerReady: true}).backend(t)
		for _, okSize := range []string{"10Gi", "10G", "20Gi", "10240Mi", "10000M", "1Ti", "9Ti", "10T", "10000Gi", "10000G"} {
			if err := b.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", okSize, model.StrategyDefault)); err != nil {
				t.Errorf("hetzner valid size %q rejected: %v", okSize, err)
			}
		}
		for _, badSize := range []string{"1Mi", "512Mi", "9Gi", "9G", "10500Mi", "10500M", "10Ti", "10001Gi", "10001G", "11T"} {
			if err := b.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", badSize, model.StrategyDefault)); err == nil {
				t.Errorf("hetzner invalid size %q accepted, want error", badSize)
			}
		}
	})

	t.Run("rolling true refused on hetzner and allowed on local", func(t *testing.T) {
		b := (&volumeClusterStub{hetznerEnabled: true, hetznerReady: true}).backend(t)
		err := b.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", "10Gi", model.StrategyRolling))
		if err == nil || !strings.Contains(err.Error(), "rolling") {
			t.Fatalf("CheckOnCluster(hetzner + rolling) = %v, want rolling refusal", err)
		}
		if err := b.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", "10Gi", model.StrategyRecreate)); err != nil {
			t.Errorf("CheckOnCluster(hetzner + recreate) unexpected error: %v", err)
		}
		if err := b.CheckOnCluster(t.Context(), makeVolumeApp("local", "1Gi", model.StrategyRolling)); err != nil {
			t.Errorf("CheckOnCluster(local + rolling) unexpected error: %v", err)
		}
	})

	t.Run("existing PVC storage-class mismatch refused with pin hint", func(t *testing.T) {
		for name, existingClass := range map[string]*string{
			"explicit local-path":    ptr.To("local-path"),
			"pre-existing defaulted": nil,
		} {
			t.Run(name, func(t *testing.T) {
				b := (&volumeClusterStub{
					hetznerEnabled: true,
					hetznerReady:   true,
					nsExists:       true,
					pvcs: []corev1.PersistentVolumeClaim{{
						ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
						Spec: corev1.PersistentVolumeClaimSpec{
							StorageClassName: existingClass,
							Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
						},
					}},
				}).backend(t)
				err := b.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", "10Gi", model.StrategyDefault))
				if err == nil {
					t.Fatal("expected storage-class mismatch error")
				}
				if !strings.Contains(err.Error(), "volumes.data.storage: local") || !strings.Contains(err.Error(), "migrate") {
					t.Errorf("mismatch error = %q, want pin hint and manual migration guidance", err.Error())
				}
				errSmallRolling := b.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", "5Gi", model.StrategyRolling))
				if errSmallRolling == nil || !strings.Contains(errSmallRolling.Error(), "volumes.data.storage: local") {
					t.Errorf("local -> hetzner (5Gi, rolling) = %v, want storage-class mismatch pin hint", errSmallRolling)
				}
			})
		}

		t.Run("static empty storageClassName refused without pin hint", func(t *testing.T) {
			b := (&volumeClusterStub{
				nsExists: true,
				pvcs: []corev1.PersistentVolumeClaim{{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "data",
						Namespace:   "acme-prod-shop",
						Labels:      map[string]string{appLabel: "shop"},
						Annotations: map[string]string{"volume.beta.kubernetes.io/storage-class": "hetzner"},
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: ptr.To(""),
						Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
					},
				}},
			}).backend(t)
			err := b.CheckOnCluster(t.Context(), makeVolumeApp("local", "1Gi", model.StrategyDefault))
			if err == nil || !strings.Contains(err.Error(), "static provisioning") || strings.Contains(err.Error(), "pin volumes.") {
				t.Errorf("static PVC -> local = %v, want static provisioning refusal without pin hint", err)
			}
		})

		t.Run("foreign storage class refused without bogus pin hint", func(t *testing.T) {
			b := (&volumeClusterStub{
				nsExists: true,
				pvcs: []corev1.PersistentVolumeClaim{{
					ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: ptr.To("longhorn"),
						Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
					},
				}},
			}).backend(t)
			err := b.CheckOnCluster(t.Context(), makeVolumeApp("local", "1Gi", model.StrategyDefault))
			if err == nil || !strings.Contains(err.Error(), `storage class "longhorn"`) || strings.Contains(err.Error(), "pin volumes.") {
				t.Errorf("foreign PVC -> local = %v, want foreign class refusal without pin hint", err)
			}
		})
	})

	t.Run("shrink refused on local and hetzner", func(t *testing.T) {
		bLocal := (&volumeClusterStub{
			nsExists: true,
			pvcs: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("local-path"),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")}},
				},
			}},
		}).backend(t)
		if err := bLocal.CheckOnCluster(t.Context(), makeVolumeApp("local", "1Gi", model.StrategyDefault)); err == nil || !strings.Contains(err.Error(), "shrink") {
			t.Errorf("local shrink = %v, want shrink refusal", err)
		}

		bHetzner := (&volumeClusterStub{
			hetznerEnabled: true,
			hetznerReady:   true,
			nsExists:       true,
			pvcs: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("hetzner"),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("20Gi")}},
				},
			}},
		}).backend(t)
		if err := bHetzner.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", "10Gi", model.StrategyDefault)); err == nil || !strings.Contains(err.Error(), "shrink") {
			t.Errorf("hetzner shrink = %v, want shrink refusal", err)
		}
	})

	t.Run("local grow refused, hetzner online grow allowed", func(t *testing.T) {
		bLocal := (&volumeClusterStub{
			nsExists: true,
			pvcs: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("local-path"),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
				},
			}},
		}).backend(t)
		if err := bLocal.CheckOnCluster(t.Context(), makeVolumeApp("local", "2Gi", model.StrategyDefault)); err == nil || !strings.Contains(err.Error(), "grow") {
			t.Errorf("local grow = %v, want grow refusal", err)
		}
		if err := bLocal.CheckOnCluster(t.Context(), makeVolumeApp("local", "1Gi", model.StrategyDefault)); err != nil {
			t.Errorf("local unchanged size rejected: %v", err)
		}

		bHetzner := (&volumeClusterStub{
			hetznerEnabled: true,
			hetznerReady:   true,
			nsExists:       true,
			pvcs: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("hetzner"),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
				},
			}},
		}).backend(t)
		if err := bHetzner.CheckOnCluster(t.Context(), makeVolumeApp("hetzner", "20Gi", model.StrategyDefault)); err != nil {
			t.Errorf("hetzner grow 10Gi -> 20Gi rejected: %v", err)
		}
	})
}

func TestAppsPopulatesVolumeSpecsAndGracefullySkipsWhenForbidden(t *testing.T) {
	b := (&volumeClusterStub{
		nsExists: true,
		pvcs: []corev1.PersistentVolumeClaim{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "uploads", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("hetzner"),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "cache", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: nil,
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "staticvol",
					Namespace:   "acme-prod-shop",
					Labels:      map[string]string{appLabel: "shop"},
					Annotations: map[string]string{"volume.beta.kubernetes.io/storage-class": "hetzner"},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To(""),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")}},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "leaving",
					Namespace:         "acme-prod-shop",
					Labels:            map[string]string{appLabel: "shop"},
					DeletionTimestamp: ptr.To(metav1.Now()),
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("local-path"),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: "acme-prod-shop"},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("local-path"),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
				},
			},
		},
	}).backend(t)

	apps, err := b.Apps(t.Context())
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	if len(apps) != 1 {
		t.Fatalf("Apps = %+v, want 1 app", apps)
	}
	want := []model.VolumeSpec{
		{Name: "cache", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
		{Name: "staticvol", Storage: "", SizeRaw: "2Gi", SizeBytes: 2 << 30},
		{Name: "uploads", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30},
	}
	if !slices.Equal(apps[0].VolumeSpecs, want) {
		t.Errorf("AppState.VolumeSpecs = %+v, want %+v", apps[0].VolumeSpecs, want)
	}

	bForbidden := (&volumeClusterStub{nsExists: true, pvcForbidden: true}).backend(t)
	apps2, err := bForbidden.Apps(t.Context())
	if err != nil {
		t.Fatalf("Apps with 403 on PVC list failed: %v", err)
	}
	if len(apps2) != 1 || len(apps2[0].VolumeSpecs) != 0 {
		t.Errorf("Apps(403) = %+v, want 1 app with empty VolumeSpecs", apps2)
	}
}

func TestDeployVolumeSSAOnlineResizeAndExplicitStorageClass(t *testing.T) {
	runDeploy := func(t *testing.T, existingPVC corev1.PersistentVolumeClaim, app model.App) (patchedPVC map[string]any, patchedDeploy map[string]any) {
		t.Helper()
		const tok = "hc_ssa_test_token"
		hash := model.StorageSecretHash(map[string]string{"token": tok})
		hcPlan, err := (hetznerStorageDriver{}).BuildCSIPlan(model.StorageProvider{
			Name:        hetznerProviderName,
			Version:     testHCloudCSIVersion,
			SecretHash:  hash,
			Credentials: map[string]string{"token": tok},
			Backends:    []model.StorageBackend{{Name: "hetzner", Options: map[string]string{"fs": "ext4"}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var hcDepObj, hcDSObj *unstructured.Unstructured
		for _, o := range hcPlan.Objects {
			if o.GetKind() == "Deployment" {
				hcDepObj = o.DeepCopy()
			} else if o.GetKind() == "DaemonSet" {
				hcDSObj = o.DeepCopy()
			}
		}
		pvcs := []corev1.PersistentVolumeClaim{existingPVC}
		var gotPVC, gotDeploy map[string]any
		var pvcPatchCT, pvcPatchFM, pvcPatchForce, pvcMethod string

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			write := func(code int, v any) {
				w.WriteHeader(code)
				_ = json.NewEncoder(w).Encode(v)
			}
			if r.Method == http.MethodPatch || r.Method == http.MethodPost {
				if r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
					write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
					return
				}
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if meta, ok := body["metadata"].(map[string]any); ok {
					if _, hasUID := meta["uid"]; !hasUID {
						meta["uid"] = "uid-created"
					}
					if _, hasRV := meta["resourceVersion"]; !hasRV {
						meta["resourceVersion"] = "2"
					}
				}
				switch r.URL.Path {
				case "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
					write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
					return
				case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
					gotPVC = body
					pvcMethod = r.Method
					pvcPatchCT = r.Header.Get("Content-Type")
					pvcPatchFM = r.URL.Query().Get("fieldManager")
					pvcPatchForce = r.URL.Query().Get("force")
				case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
					gotDeploy = body
				}
				write(200, body)
				return
			}
			switch r.URL.Path {
			case "/api":
				write(200, metav1.APIVersions{Versions: []string{"v1"}})
			case "/apis":
				write(200, metav1.APIGroupList{Groups: []metav1.APIGroup{
					{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
					{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
					{Name: "storage.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "storage.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "storage.k8s.io/v1", Version: "v1"}},
				}})
			case "/api/v1":
				write(200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: metav1.Verbs{"get", "list", "patch"}},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "patch"}},
					{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: metav1.Verbs{"get", "list", "patch"}},
					{Name: "services", Namespaced: true, Kind: "Service", Verbs: metav1.Verbs{"get", "list", "patch"}},
					{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: metav1.Verbs{"get", "list", "patch"}},
					{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list"}},
				}})
			case "/apis/apps/v1":
				write(200, metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{
					{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: metav1.Verbs{"get", "list", "patch"}},
				}})
			case "/apis/networking.k8s.io/v1":
				write(200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{
					{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: metav1.Verbs{"get", "list", "patch"}},
				}})
			case "/apis/rbac.authorization.k8s.io/v1":
				write(200, metav1.APIResourceList{GroupVersion: "rbac.authorization.k8s.io/v1", APIResources: []metav1.APIResource{
					{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: metav1.Verbs{"get", "list", "patch"}},
				}})
			case "/apis/storage.k8s.io/v1":
				write(200, metav1.APIResourceList{GroupVersion: "storage.k8s.io/v1", APIResources: []metav1.APIResource{
					{Name: "storageclasses", Namespaced: false, Kind: "StorageClass", Verbs: metav1.Verbs{"get", "list"}},
					{Name: "csidrivers", Namespaced: false, Kind: "CSIDriver", Verbs: metav1.Verbs{"get", "list"}},
				}})
			case "/api/v1/namespaces/acme-prod-shop":
				write(200, corev1.Namespace{
					TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
					ObjectMeta: metav1.ObjectMeta{
						Name:            "acme-prod-shop",
						UID:             "uid-ns",
						ResourceVersion: "1",
						Labels:          map[string]string{projectLabel: "acme", environmentLabel: "prod", appLabel: "shop"},
					},
				})
			case "/api/v1/namespaces/acme-prod-shop/configmaps/" + appStateName:
				write(200, corev1.ConfigMap{
					TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
					ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: "acme-prod-shop", UID: "uid-rec", ResourceVersion: "1", Labels: appLabels(app.Ref())},
					Data:       map[string]string{"objects": "PersistentVolumeClaim/data\nDeployment.apps/web\n"},
				})
			case "/api/v1/namespaces/acme-prod-shop/configmaps":
				write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, Items: []corev1.ConfigMap{
					{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())}},
				}})
			case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
				write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: pvcs})
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
				write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, Items: []appsv1.Deployment{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref()), Generation: 1},
						Spec: appsv1.DeploymentSpec{
							Replicas: ptr.To(int32(1)),
							Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")}},
						},
						Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
					},
				}})
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
				write(200, appsv1.Deployment{
					TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
					ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", UID: "uid-web", ResourceVersion: "1", Labels: appLabels(app.Ref()), Generation: 1},
					Spec: appsv1.DeploymentSpec{
						Replicas: ptr.To(int32(1)),
						Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")}},
					},
					Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
				})
			case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
				pvc := existingPVC
				pvc.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"}
				pvc.UID = "uid-pvc"
				pvc.ResourceVersion = "1"
				write(200, pvc)
			case "/apis/apps/v1/namespaces/acme-prod-shop/replicasets":
				write(200, appsv1.ReplicaSetList{})
			case "/apis/apps/v1/namespaces/acme-prod-shop/statefulsets":
				write(200, appsv1.StatefulSetList{})
			case "/apis/apps/v1/namespaces/acme-prod-shop/daemonsets":
				write(200, appsv1.DaemonSetList{})
			case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs":
				write(200, batchv1.CronJobList{})
			case "/apis/batch/v1/namespaces/acme-prod-shop/jobs":
				write(200, batchv1.JobList{})
			case "/api/v1/namespaces/acme-prod-shop/replicationcontrollers":
				write(200, corev1.ReplicationControllerList{})
			case "/api/v1/namespaces/acme-prod-shop/pods":
				write(200, corev1.PodList{Items: []corev1.Pod{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "web-0", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop", containerLabel: "web"}},
						Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "web", Ready: true}}},
					},
				}})
			case "/api/v1/namespaces/acme-prod-shop/secrets":
				write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
			case "/api/v1/namespaces/acme-prod-shop/services":
				write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
			case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
				write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
			case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
				write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
			case "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
				write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			case "/apis/storage.k8s.io/v1/storageclasses":
				write(200, storagev1.StorageClassList{Items: []storagev1.StorageClass{{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hetzner",
						Labels: map[string]string{
							managedByLabel:      managedByValue,
							storageLabel:        hetznerProviderName,
							storageBackendLabel: "hetzner",
						},
					},
					Provisioner:          hcloudCSIDriverName,
					AllowVolumeExpansion: ptr.To(true),
					VolumeBindingMode:    ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
					ReclaimPolicy:        ptr.To(corev1.PersistentVolumeReclaimDelete),
					Parameters:           map[string]string{"fsType": "ext4"},
				}}})
			case "/apis/storage.k8s.io/v1/storageclasses/hetzner":
				write(200, storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: "hetzner",
						Labels: map[string]string{
							managedByLabel:      managedByValue,
							storageLabel:        hetznerProviderName,
							storageBackendLabel: "hetzner",
						},
					},
					Provisioner:          hcloudCSIDriverName,
					AllowVolumeExpansion: ptr.To(true),
					VolumeBindingMode:    ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
					ReclaimPolicy:        ptr.To(corev1.PersistentVolumeReclaimDelete),
					Parameters:           map[string]string{"fsType": "ext4"},
				})
			case "/apis/storage.k8s.io/v1/csidrivers/csi.hetzner.cloud":
				write(200, storagev1.CSIDriver{
					ObjectMeta: metav1.ObjectMeta{Name: hcloudCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hetznerProviderName}},
				})
			case "/api/v1/namespaces/kube-system/secrets/" + hcloudSecretName:
				write(200, corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: hcloudSecretName, Namespace: csiNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hetznerProviderName}, Annotations: map[string]string{secretHashAnnotation: hash}},
					Data:       map[string][]byte{"token": []byte(tok)},
				})
			case "/api/v1/namespaces/kube-system/configmaps/" + hcloudCAConfigMapName:
				write(404, apierrors.NewNotFound(corev1.Resource("configmaps"), hcloudCAConfigMapName).Status())
			case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(hetznerProviderName):
				write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(hetznerProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hetznerProviderName}}})
			case "/apis/apps/v1/namespaces/kube-system/deployments/hcloud-csi-controller":
				cp := hcDepObj.DeepCopy()
				cp.SetGeneration(1)
				cp.Object["status"] = map[string]any{
					"observedGeneration": int64(1),
					"replicas":           int64(1),
					"updatedReplicas":    int64(1),
					"readyReplicas":      int64(1),
					"availableReplicas":  int64(1),
				}
				write(200, cp.Object)
			case "/apis/apps/v1/namespaces/kube-system/daemonsets/hcloud-csi-node":
				cp := hcDSObj.DeepCopy()
				cp.SetGeneration(1)
				cp.Object["status"] = map[string]any{
					"observedGeneration":     int64(1),
					"desiredNumberScheduled": int64(1),
					"updatedNumberScheduled": int64(1),
					"numberReady":            int64(1),
				}
				write(200, cp.Object)
			case "/api/v1/namespaces/kube-system/pods":
				write(200, corev1.PodList{})
			case "/api/v1/persistentvolumeclaims":
				write(200, corev1.PersistentVolumeClaimList{Items: pvcs})
			case "/api/v1/persistentvolumes":
				write(200, corev1.PersistentVolumeList{})
			case "/apis/storage.k8s.io/v1/volumeattachments":
				write(200, storagev1.VolumeAttachmentList{})
			default:
				write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{
			Host:          srv.URL,
			QPS:           100,
			Burst:         100,
			ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		})
		if err != nil {
			t.Fatal(err)
		}
		a, err := b.connect(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		space, own, err := objectsOf(app)
		if err != nil {
			t.Fatal(err)
		}
		p, err := a.plan(t.Context(), app, space, own, b.storageDrivers())
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		if err := a.deployPlanned(t.Context(), app, space, own, p, b.storageDrivers(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("deployPlanned: %v", err)
		}
		if pvcMethod != http.MethodPatch || pvcPatchCT != "application/apply-patch+yaml" || pvcPatchFM != fieldManager || pvcPatchForce != "true" {
			t.Errorf("PVC SSA request = method:%s ct:%s fm:%s force:%s", pvcMethod, pvcPatchCT, pvcPatchFM, pvcPatchForce)
		}
		return gotPVC, gotDeploy
	}

	t.Run("online resize hetzner PVC 10Gi to 20Gi via SSA", func(t *testing.T) {
		existing := corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: ptr.To("hetzner"),
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
			},
		}
		gotPVC, gotDeploy := runDeploy(t, existing, makeVolumeApp("hetzner", "20Gi", model.StrategyDefault))
		if gotPVC == nil || gotDeploy == nil {
			t.Fatalf("expected SSA PATCH for both PVC and Deployment; gotPVC=%v gotDeploy=%v", gotPVC != nil, gotDeploy != nil)
		}
		spec, _ := gotPVC["spec"].(map[string]any)
		if spec["storageClassName"] != "hetzner" {
			t.Errorf("SSA PVC storageClassName = %v, want %q", spec["storageClassName"], "hetzner")
		}
		reqs := spec["resources"].(map[string]any)["requests"].(map[string]any)
		if reqs["storage"] != "20Gi" {
			t.Errorf("SSA PVC storage = %v, want 20Gi", reqs["storage"])
		}
	})

	t.Run("explicit storageClassName SSA onto pre-existing defaulted local PVC", func(t *testing.T) {
		existing := corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: map[string]string{appLabel: "shop"}},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: nil,
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}
		gotPVC, _ := runDeploy(t, existing, makeVolumeApp("local", "1Gi", model.StrategyDefault))
		if gotPVC == nil {
			t.Fatal("expected SSA PATCH for PVC")
		}
		spec, _ := gotPVC["spec"].(map[string]any)
		if spec["storageClassName"] != localStorageClass {
			t.Errorf("SSA PVC storageClassName = %v, want %q", spec["storageClassName"], localStorageClass)
		}
		reqs := spec["resources"].(map[string]any)["requests"].(map[string]any)
		if reqs["storage"] != "1Gi" {
			t.Errorf("SSA PVC storage = %v, want 1Gi", reqs["storage"])
		}
	})
}

func TestDeployRejectsReservedLocalPathBackendBeforeConnecting(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(500)
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{
		Host:          srv.URL,
		QPS:           100,
		Burst:         100,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = b.Deploy(t.Context(), makeVolumeApp("local-path", "10Gi", model.StrategyDefault), func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("Deploy(local-path backend) = %v, want reserved backend error", err)
	}
	if hit {
		t.Error("Deploy dialed API server before rejecting reserved local-path storage backend")
	}
}

func TestCSIVolumesInUseNamespaceFallbackAndStaticPVCIgnored(t *testing.T) {
	b := (&volumeClusterStub{
		hetznerEnabled: true,
		hetznerReady:   true,
		nsExists:       true,
		pvcs: []corev1.PersistentVolumeClaim{
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "uploads",
					Namespace: "acme-prod-shop",
					Labels:    map[string]string{appLabel: "shop"},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("hetzner"),
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "static",
					Namespace:   "acme-prod-shop",
					Labels:      map[string]string{appLabel: "shop"},
					Annotations: map[string]string{"volume.beta.kubernetes.io/storage-class": "hetzner"},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To(""),
				},
			},
		},
	}).backend(t)

	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, inUse, err := a.csiVolumesInUse(t.Context(), map[string]bool{"hetzner": true}, hcloudCSIDriverName)
	if err != nil {
		t.Fatalf("csiVolumesInUse: %v", err)
	}
	want := []string{"acme/prod/shop/uploads"}
	if !slices.Equal(inUse, want) {
		t.Errorf("csiVolumesInUse = %v, want %v", inUse, want)
	}
}

func TestSizeBytesOnlyDecimal2048GBAcceptedOnHetzner(t *testing.T) {
	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers: []model.Container{{
			Name: "web", Image: "nginx:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}},
		VolumeSpecs: []model.VolumeSpec{{
			Name:      "data",
			Storage:   "hetzner",
			SizeBytes: 2048 * 1_000_000_000,
		}},
	}
	b := (&volumeClusterStub{hetznerEnabled: true, hetznerReady: true}).backend(t)
	if err := b.CheckOnCluster(t.Context(), app); err != nil {
		t.Fatalf("CheckOnCluster(2048G via SizeBytes) = %v, want nil", err)
	}
}

func TestDrainWaitsForVolumeAttachmentsToDetach(t *testing.T) {
	polls := 0
	var uncordoned bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		switch {
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/nodes/fsn1":
			var patch map[string]any
			_ = json.NewDecoder(r.Body).Decode(&patch)
			if spec, ok := patch["spec"].(map[string]any); ok && spec["unschedulable"] == false {
				uncordoned = true
			}
			write(200, corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "fsn1"}})
		case r.URL.Path == "/api/v1/pods":
			write(200, corev1.PodList{})
		case r.URL.Path == "/apis/storage.k8s.io/v1/volumeattachments":
			polls++
			items := []storagev1.VolumeAttachment{{
				ObjectMeta: metav1.ObjectMeta{Name: "csi-other-node"},
				Spec:       storagev1.VolumeAttachmentSpec{NodeName: "node1"},
			}}
			if polls == 1 {
				items = append(items, storagev1.VolumeAttachment{
					ObjectMeta: metav1.ObjectMeta{Name: "csi-fsn1-vol"},
					Spec:       storagev1.VolumeAttachmentSpec{NodeName: "fsn1"},
				})
			}
			write(200, storagev1.VolumeAttachmentList{Items: items})
		default:
			write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	b, err := New(&rest.Config{
		Host:          srv.URL,
		QPS:           100,
		Burst:         100,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	if err != nil {
		t.Fatal(err)
	}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.drain(t.Context(), "fsn1", func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if polls < 2 {
		t.Errorf("VolumeAttachments polls = %d, want >= 2 (wait until fsn1 attachment clears)", polls)
	}
	if uncordoned {
		t.Error("drain uncordoned fsn1 despite succeeding")
	}

	var uncordonOnErr bool
	srvErr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		switch {
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/nodes/fsn1":
			var patch map[string]any
			_ = json.NewDecoder(r.Body).Decode(&patch)
			if spec, ok := patch["spec"].(map[string]any); ok && spec["unschedulable"] == false {
				uncordonOnErr = true
			}
			write(200, corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "fsn1"}})
		case r.URL.Path == "/api/v1/pods":
			write(200, corev1.PodList{})
		case r.URL.Path == "/apis/storage.k8s.io/v1/volumeattachments":
			write(500, apierrors.NewInternalError(context.DeadlineExceeded).Status())
		default:
			write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srvErr.Close)
	bErr, err := New(&rest.Config{Host: srvErr.URL})
	if err != nil {
		t.Fatal(err)
	}
	aErr, err := bErr.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := aErr.drain(t.Context(), "fsn1", func(orchestrator.Progress) {}); err == nil {
		t.Error("drain succeeded when VolumeAttachments list returned 500")
	}
	if !uncordonOnErr {
		t.Error("drain did not uncordon fsn1 after VolumeAttachments error")
	}

	bStaticAnn := (&volumeClusterStub{
		nsExists: true,
		pvcs: []corev1.PersistentVolumeClaim{{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "data",
				Namespace:   "acme-prod-shop",
				Labels:      map[string]string{appLabel: "shop"},
				Annotations: map[string]string{"volume.beta.kubernetes.io/storage-class": ""},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: nil,
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}},
	}).backend(t)
	if err := bStaticAnn.CheckOnCluster(t.Context(), makeVolumeApp("local", "1Gi", model.StrategyDefault)); err == nil || !strings.Contains(err.Error(), "static provisioning") {
		t.Errorf("explicit empty beta annotation PVC -> local = %v, want static provisioning refusal", err)
	}
}

func TestDeployOfflineResizeScalesDownWaitsDetachAndExpands(t *testing.T) {
	t.Parallel()
	drv := syntheticSTSDriver{resizeMode: model.ResizeOffline}
	creds := map[string]string{"access_key": "ak-off", "secret_key": "sk-off"}
	hash := model.StorageSecretHash(creds)
	app := makeVolumeApp("synth-std", "20Gi", model.StrategyDefault)

	synthPlan, err := drv.BuildCSIPlan(model.StorageProvider{
		Name:        synthProviderName,
		Version:     "v1.0.0",
		SecretHash:  hash,
		Credentials: creds,
		Backends:    []model.StorageBackend{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var synthSTS, synthDS *unstructured.Unstructured
	for _, o := range synthPlan.Objects {
		if o.GetKind() == "StatefulSet" {
			synthSTS = o.DeepCopy()
		} else if o.GetKind() == "DaemonSet" {
			synthDS = o.DeepCopy()
		}
	}

	var events []string
	scaledDown := false
	podGone := false
	vaGone := false
	pvcPatched := false
	pvcExpanded := false
	podPolls := 0
	vaPolls := 0
	pvcGetPolls := 0

	existingPVC := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: ptr.To("synth-std"),
			VolumeName:       "pv-offline-1",
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		if r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
			write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			return
		}
		if r.Method == http.MethodPut && r.URL.Path == "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web" {
			var dep appsv1.Deployment
			_ = json.NewDecoder(r.Body).Decode(&dep)
			if dep.Spec.Replicas != nil && *dep.Spec.Replicas == 0 {
				scaledDown = true
				events = append(events, "scale-down-0")
			}
			write(200, dep)
			return
		}
		if r.Method == http.MethodPatch || r.Method == http.MethodPost {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if meta, ok := body["metadata"].(map[string]any); ok {
				if _, hasUID := meta["uid"]; !hasUID {
					meta["uid"] = "uid-created"
				}
				if _, hasRV := meta["resourceVersion"]; !hasRV {
					meta["resourceVersion"] = "2"
				}
			}
			switch r.URL.Path {
			case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
				if !scaledDown || !podGone || !vaGone {
					t.Errorf("PVC patched before full detach: scaledDown=%t podGone=%t vaGone=%t", scaledDown, podGone, vaGone)
				}
				pvcPatched = true
				events = append(events, "pvc-patch-20Gi")
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
				if !pvcPatched || !pvcExpanded {
					t.Errorf("Deployment resumed before PVC expansion completed: pvcPatched=%t pvcExpanded=%t", pvcPatched, pvcExpanded)
				}
				events = append(events, "deploy-patch-1")
			}
			write(200, body)
			return
		}
		switch r.URL.Path {
		case "/api":
			write(200, metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "v1",
				APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "services", Namespaced: true, Kind: "Service", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list"}},
				},
			})
		case "/apis":
			write(200, metav1.APIGroupList{
				Groups: []metav1.APIGroup{
					{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
					{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
					{Name: "storage.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "storage.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "storage.k8s.io/v1", Version: "v1"}},
				},
			})
		case "/apis/apps/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "apps/v1",
				APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}},
			})
		case "/apis/networking.k8s.io/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "networking.k8s.io/v1",
				APIResources: []metav1.APIResource{{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}},
			})
		case "/apis/rbac.authorization.k8s.io/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "rbac.authorization.k8s.io/v1",
				APIResources: []metav1.APIResource{{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}},
			})
		case "/apis/storage.k8s.io/v1":
			write(200, metav1.APIResourceList{
				GroupVersion: "storage.k8s.io/v1",
				APIResources: []metav1.APIResource{
					{Name: "storageclasses", Namespaced: false, Kind: "StorageClass", Verbs: metav1.Verbs{"get", "list"}},
					{Name: "csidrivers", Namespaced: false, Kind: "CSIDriver", Verbs: metav1.Verbs{"get", "list"}},
				},
			})
		case "/api/v1/namespaces/acme-prod-shop":
			write(200, corev1.Namespace{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
				ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", UID: "uid-ns", ResourceVersion: "1", Labels: appLabels(app.Ref())},
			})
		case "/api/v1/namespaces/acme-prod-shop/configmaps/app-state":
			write(200, corev1.ConfigMap{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
				ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", UID: "uid-rec", ResourceVersion: "1", Labels: appLabels(app.Ref())},
				Data:       map[string]string{"objects": "PersistentVolumeClaim/data\nDeployment.apps/web\n"},
			})
		case "/api/v1/namespaces/acme-prod-shop/configmaps":
			write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, Items: []corev1.ConfigMap{
				{ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())}},
			}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/replicasets":
			write(200, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-shop/statefulsets":
			write(200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-shop/daemonsets":
			write(200, appsv1.DaemonSetList{})
		case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs":
			write(200, batchv1.CronJobList{})
		case "/apis/batch/v1/namespaces/acme-prod-shop/jobs":
			write(200, batchv1.JobList{})
		case "/api/v1/namespaces/acme-prod-shop/replicationcontrollers":
			write(200, corev1.ReplicationControllerList{})
		case "/api/v1/namespaces/acme-prod-shop/secrets":
			write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
		case "/api/v1/namespaces/acme-prod-shop/services":
			write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
		case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
			write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
		case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
			write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: []corev1.PersistentVolumeClaim{existingPVC}})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
			pvc := existingPVC
			pvc.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"}
			pvc.UID = "uid-pvc"
			pvc.ResourceVersion = "1"
			if pvcPatched {
				pvcGetPolls++
				if pvcGetPolls >= 2 {
					if !pvcExpanded {
						pvcExpanded = true
						events = append(events, "pvc-expanded")
					}
					pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
						Type:   corev1.PersistentVolumeClaimFileSystemResizePending,
						Status: corev1.ConditionTrue,
					}}
				}
			}
			write(200, pvc)
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
			dep := appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "1", Generation: 1},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")},
						Spec: corev1.PodSpec{
							Volumes: []corev1.Volume{{
								Name:         "data",
								VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
							}},
						},
					},
				},
				Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
			}
			write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, Items: []appsv1.Deployment{dep}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
			write(200, appsv1.Deployment{
				TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "2", Generation: 1},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")}},
				},
				Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
			})
		case "/api/v1/namespaces/acme-prod-shop/pods":
			if !pvcPatched {
				if scaledDown {
					podPolls++
					if podPolls >= 2 {
						if !podGone {
							podGone = true
							events = append(events, "pod-cleared")
						}
						write(200, corev1.PodList{})
						return
					}
				}
				write(200, corev1.PodList{Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "web-old", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web")},
					Spec: corev1.PodSpec{
						Volumes: []corev1.Volume{{
							Name:         "data",
							VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
						}},
					},
					Status: corev1.PodStatus{Phase: corev1.PodRunning},
				}}})
				return
			}
			write(200, corev1.PodList{Items: []corev1.Pod{{
				ObjectMeta: metav1.ObjectMeta{Name: "web-new", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web")},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "web", Ready: true}}},
			}}})
		case "/apis/storage.k8s.io/v1/volumeattachments":
			if scaledDown && podGone {
				vaPolls++
				if vaPolls >= 2 {
					if !vaGone {
						vaGone = true
						events = append(events, "va-cleared")
					}
					write(200, storagev1.VolumeAttachmentList{})
					return
				}
				write(200, storagev1.VolumeAttachmentList{Items: []storagev1.VolumeAttachment{{
					ObjectMeta: metav1.ObjectMeta{Name: "va-1"},
					Spec:       storagev1.VolumeAttachmentSpec{Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: ptr.To("pv-offline-1")}},
				}}})
				return
			}
			write(200, storagev1.VolumeAttachmentList{})
		case "/apis/storage.k8s.io/v1/storageclasses":
			write(200, storagev1.StorageClassList{Items: []storagev1.StorageClass{{
				ObjectMeta: metav1.ObjectMeta{
					Name: "synth-std",
					Labels: map[string]string{
						managedByLabel:      managedByValue,
						storageLabel:        synthProviderName,
						storageBackendLabel: "synth-std",
					},
				},
				Parameters: map[string]string{"tier": "std"},
			}}})
		case "/apis/storage.k8s.io/v1/csidrivers/" + synthCSIDriverName:
			write(200, storagev1.CSIDriver{
				ObjectMeta: metav1.ObjectMeta{Name: synthCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}},
			})
		case "/api/v1/namespaces/kube-system/secrets/" + synthSecretName:
			write(200, corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: synthSecretName, Namespace: csiNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}, Annotations: map[string]string{secretHashAnnotation: hash}},
				Data:       map[string][]byte{"access_key": []byte("ak-off"), "secret_key": []byte("sk-off")},
			})
		case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(synthProviderName):
			write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(synthProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/apis/apps/v1/namespaces/kube-system/statefulsets/" + synthControllerName:
			cp := synthSTS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{
				"observedGeneration": int64(1),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"readyReplicas":      int64(1),
				"currentRevision":    "rev-1",
				"updateRevision":     "rev-1",
			}
			write(200, cp.Object)
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/" + synthNodeName:
			cp := synthDS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{
				"observedGeneration":     int64(1),
				"desiredNumberScheduled": int64(1),
				"updatedNumberScheduled": int64(1),
				"numberReady":            int64(1),
			}
			write(200, cp.Object)
		case "/api/v1/namespaces/kube-system/pods":
			write(200, corev1.PodList{})
		case "/api/v1/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{existingPVC}})
		case "/api/v1/persistentvolumes":
			write(200, corev1.PersistentVolumeList{})
		default:
			write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	b, err := New(&rest.Config{
		Host:          srv.URL,
		QPS:           100,
		Burst:         100,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	if err != nil {
		t.Fatal(err)
	}
	b.drivers = []storageDriver{localStorageDriver{}, drv}

	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a.pollInterval = 5 * time.Millisecond
	a.rollbackBudget = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	space, own, err := objectsOf(app)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.plan(ctx, app, space, own, b.storageDrivers())
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(p.offlineResizeVols) != 1 || p.offlineResizeVols[0].name != "data" {
		t.Fatalf("plan offlineResizeVols = %+v, want [data]", p.offlineResizeVols)
	}
	var progress []orchestrator.Progress
	if err := a.deployPlanned(ctx, app, space, own, p, b.storageDrivers(), func(ev orchestrator.Progress) {
		progress = append(progress, ev)
	}); err != nil {
		t.Fatalf("deployPlanned (events=%v): %v", events, err)
	}
	wantEvents := []string{"scale-down-0", "pod-cleared", "va-cleared", "pvc-patch-20Gi", "pvc-expanded", "deploy-patch-1"}
	if !slices.Equal(events, wantEvents) {
		t.Errorf("offline resize event order = %v, want %v", events, wantEvents)
	}
	var sawDetaching, sawResizing, sawResizedDone bool
	for _, ev := range progress {
		if ev.Step == orchestrator.Applying && ev.Item == "data" {
			switch {
			case ev.State == "detaching" && ev.Outcome == orchestrator.Waiting:
				sawDetaching = true
			case ev.State == "resizing" && ev.Outcome == orchestrator.Waiting:
				sawResizing = true
			case ev.State == "resized" && ev.Outcome == orchestrator.Done:
				sawResizedDone = true
			}
		}
	}
	if !sawDetaching || !sawResizing || !sawResizedDone {
		t.Errorf("offline resize progress = %+v, want detaching, resizing, and resized(Done) on Applying", progress)
	}
}

func TestDeployOfflineResizeSuspendsAndRestoresCronJobs(t *testing.T) {
	t.Parallel()

	runScenario := func(t *testing.T, mode string) {
		t.Helper()
		drv := syntheticSTSDriver{resizeMode: model.ResizeOffline}
		creds := map[string]string{"access_key": "ak-cj", "secret_key": "sk-cj"}
		hash := model.StorageSecretHash(creds)
		app := model.App{
			Project:     "acme",
			Environment: "prod",
			Name:        "shop",
			Containers: []model.Container{
				{
					Name:     "web",
					Image:    "nginx:1",
					Replicas: 1,
					Volumes:  []model.Volume{{Name: "data", Path: "/data"}},
				},
			},
			Cron: []model.Cron{
				{
					Name:     "backup",
					Image:    "backup:1",
					Schedule: "0 * * * *",
					Volumes:  []model.Volume{{Name: "data", Path: "/data"}},
				},
				{
					Name:     "unrelated",
					Image:    "tidy:1",
					Schedule: "0 2 * * *",
				},
			},
			VolumeSpecs: []model.VolumeSpec{
				{Name: "data", Storage: "synth-std", SizeRaw: "20Gi", SizeBytes: 20 << 30},
			},
		}

		synthPlan, err := drv.BuildCSIPlan(model.StorageProvider{
			Name:        synthProviderName,
			Version:     "v1.0.0",
			SecretHash:  hash,
			Credentials: creds,
			Backends:    []model.StorageBackend{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var synthSTS, synthDS *unstructured.Unstructured
		for _, o := range synthPlan.Objects {
			if o.GetKind() == "StatefulSet" {
				synthSTS = o.DeepCopy()
			} else if o.GetKind() == "DaemonSet" {
				synthDS = o.DeepCopy()
			}
		}

		liveBackup := batchv1.CronJob{
			TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
			ObjectMeta: metav1.ObjectMeta{
				Name:            "backup",
				Namespace:       "acme-prod-shop",
				UID:             "uid-cj-backup",
				ResourceVersion: "1",
				Labels:          cronLabels(app.Ref(), "backup"),
			},
			Spec: batchv1.CronJobSpec{
				Schedule: "0 * * * *",
				Suspend:  ptr.To(false),
				JobTemplate: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Volumes: []corev1.Volume{{
									Name:         "data",
									VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
								}},
							},
						},
					},
				},
			},
		}
		liveAlreadyPaused := batchv1.CronJob{
			TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
			ObjectMeta: metav1.ObjectMeta{
				Name:            "already-paused",
				Namespace:       "acme-prod-shop",
				UID:             "uid-cj-paused",
				ResourceVersion: "1",
				Labels:          cronLabels(app.Ref(), "already-paused"),
			},
			Spec: batchv1.CronJobSpec{
				Schedule: "0 3 * * *",
				Suspend:  ptr.To(true),
				JobTemplate: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Volumes: []corev1.Volume{{
									Name:         "data",
									VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
								}},
							},
						},
					},
				},
			},
		}
		liveUnrelated := batchv1.CronJob{
			TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
			ObjectMeta: metav1.ObjectMeta{
				Name:            "unrelated",
				Namespace:       "acme-prod-shop",
				UID:             "uid-cj-unrelated",
				ResourceVersion: "1",
				Labels:          cronLabels(app.Ref(), "unrelated"),
			},
			Spec: batchv1.CronJobSpec{
				Schedule: "0 2 * * *",
				Suspend:  ptr.To(false),
			},
		}

		existingPVC := corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: ptr.To("synth-std"),
				VolumeName:       "pv-offline-cj",
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		}

		var events []string
		backupSuspended := false
		var otherCronUpdated []string
		var pvcPatched bool

		lost := make(chan struct{})
		baseCtx, cancelBase := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelBase()
		ctx, cancelCause := context.WithCancelCause(orchestrator.WithLock(baseCtx, lost))
		defer cancelCause(nil)
		podPolls := 0

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			write := func(code int, v any) {
				w.WriteHeader(code)
				_ = json.NewEncoder(w).Encode(v)
			}
			if r.Method == http.MethodPut {
				switch r.URL.Path {
				case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
					var dep appsv1.Deployment
					_ = json.NewDecoder(r.Body).Decode(&dep)
					if dep.Spec.Replicas != nil && *dep.Spec.Replicas == 0 {
						events = append(events, "dep-scale-0")
					}
					write(200, dep)
					return
				case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/backup":
					var cj batchv1.CronJob
					_ = json.NewDecoder(r.Body).Decode(&cj)
					liveBackup.Spec.Suspend = cj.Spec.Suspend
					if cj.Spec.Suspend != nil && *cj.Spec.Suspend {
						backupSuspended = true
						events = append(events, "cj-suspend-true")
					} else {
						backupSuspended = false
						events = append(events, "cj-suspend-false")
					}
					write(200, liveBackup)
					return
				case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/already-paused",
					"/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/unrelated":
					otherCronUpdated = append(otherCronUpdated, r.URL.Path)
					write(200, batchv1.CronJob{})
					return
				}
			}
			if r.Method == http.MethodPatch || r.Method == http.MethodPost {
				if r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
					write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
					return
				}
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if meta, ok := body["metadata"].(map[string]any); ok {
					if _, hasUID := meta["uid"]; !hasUID {
						meta["uid"] = "uid-created"
					}
					if _, hasRV := meta["resourceVersion"]; !hasRV {
						meta["resourceVersion"] = "2"
					}
				}
				switch r.URL.Path {
				case "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
					write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
					return
				case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
					if !backupSuspended {
						t.Errorf("PVC patched while CronJob backup was not suspended")
					}
					if mode == "fail" {
						events = append(events, "pvc-patch-fail")
						write(500, apierrors.NewInternalError(context.DeadlineExceeded).Status())
						return
					}
					pvcPatched = true
					events = append(events, "pvc-patch")
				case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/backup":
					events = append(events, "cj-apply")
				}
				write(200, body)
				return
			}
			switch r.URL.Path {
			case "/api":
				write(200, metav1.APIVersions{Versions: []string{"v1"}})
			case "/api/v1":
				write(200, metav1.APIResourceList{
					GroupVersion: "v1",
					APIResources: []metav1.APIResource{
						{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
						{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
						{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
						{Name: "services", Namespaced: true, Kind: "Service", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
						{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
						{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list"}},
					},
				})
			case "/apis":
				write(200, metav1.APIGroupList{
					Groups: []metav1.APIGroup{
						{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
						{Name: "batch", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "batch/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "batch/v1", Version: "v1"}},
						{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
						{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
						{Name: "storage.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "storage.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "storage.k8s.io/v1", Version: "v1"}},
					},
				})
			case "/apis/apps/v1":
				write(200, metav1.APIResourceList{
					GroupVersion: "apps/v1",
					APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}},
				})
			case "/apis/batch/v1":
				write(200, metav1.APIResourceList{
					GroupVersion: "batch/v1",
					APIResources: []metav1.APIResource{{Name: "cronjobs", Namespaced: true, Kind: "CronJob", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update", "delete"}}},
				})
			case "/apis/networking.k8s.io/v1":
				write(200, metav1.APIResourceList{
					GroupVersion: "networking.k8s.io/v1",
					APIResources: []metav1.APIResource{{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}},
				})
			case "/apis/rbac.authorization.k8s.io/v1":
				write(200, metav1.APIResourceList{
					GroupVersion: "rbac.authorization.k8s.io/v1",
					APIResources: []metav1.APIResource{{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}},
				})
			case "/apis/storage.k8s.io/v1":
				write(200, metav1.APIResourceList{
					GroupVersion: "storage.k8s.io/v1",
					APIResources: []metav1.APIResource{
						{Name: "storageclasses", Namespaced: false, Kind: "StorageClass", Verbs: metav1.Verbs{"get", "list"}},
						{Name: "csidrivers", Namespaced: false, Kind: "CSIDriver", Verbs: metav1.Verbs{"get", "list"}},
					},
				})
			case "/api/v1/namespaces/acme-prod-shop":
				write(200, corev1.Namespace{
					TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
					ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", UID: "uid-ns", ResourceVersion: "1", Labels: appLabels(app.Ref())},
				})
			case "/api/v1/namespaces/acme-prod-shop/configmaps/app-state":
				write(200, corev1.ConfigMap{
					TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
					ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", UID: "uid-rec", ResourceVersion: "1", Labels: appLabels(app.Ref())},
					Data:       map[string]string{"objects": "PersistentVolumeClaim/data\nDeployment.apps/web\nCronJob.batch/backup\nCronJob.batch/unrelated\n"},
				})
			case "/api/v1/namespaces/acme-prod-shop/configmaps":
				write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, Items: []corev1.ConfigMap{
					{ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())}},
				}})
			case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs":
				write(200, batchv1.CronJobList{
					TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJobList"},
					Items:    []batchv1.CronJob{liveBackup, liveAlreadyPaused, liveUnrelated},
				})
			case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/backup":
				write(200, liveBackup)
			case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/unrelated":
				write(200, liveUnrelated)
			case "/apis/apps/v1/namespaces/acme-prod-shop/replicasets":
				write(200, appsv1.ReplicaSetList{})
			case "/apis/apps/v1/namespaces/acme-prod-shop/statefulsets":
				write(200, appsv1.StatefulSetList{})
			case "/apis/apps/v1/namespaces/acme-prod-shop/daemonsets":
				write(200, appsv1.DaemonSetList{})
			case "/apis/batch/v1/namespaces/acme-prod-shop/jobs":
				write(200, batchv1.JobList{})
			case "/api/v1/namespaces/acme-prod-shop/replicationcontrollers":
				write(200, corev1.ReplicationControllerList{})
			case "/api/v1/namespaces/acme-prod-shop/secrets":
				write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
			case "/api/v1/namespaces/acme-prod-shop/services":
				write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
			case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
				write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
			case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
				write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
			case "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
				write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
				write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: []corev1.PersistentVolumeClaim{existingPVC}})
			case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
				pvc := existingPVC
				pvc.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"}
				pvc.UID = "uid-pvc"
				pvc.ResourceVersion = "1"
				if pvcPatched {
					pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("20Gi")}
				}
				write(200, pvc)
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
				dep := appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "1", Generation: 1},
					Spec: appsv1.DeploymentSpec{
						Replicas: ptr.To(int32(1)),
						Template: corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")},
							Spec: corev1.PodSpec{
								Volumes: []corev1.Volume{{
									Name:         "data",
									VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
								}},
							},
						},
					},
					Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
				}
				write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, Items: []appsv1.Deployment{dep}})
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
				write(200, appsv1.Deployment{
					TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
					ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "2", Generation: 1},
					Spec: appsv1.DeploymentSpec{
						Replicas: ptr.To(int32(1)),
						Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")}},
					},
					Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
				})
			case "/api/v1/namespaces/acme-prod-shop/pods":
				if mode == "lock-lost" {
					podPolls++
					if podPolls == 1 {
						close(lost)
						cancelCause(orchestrator.ErrLockLost)
					}
					write(200, corev1.PodList{Items: []corev1.Pod{{
						ObjectMeta: metav1.ObjectMeta{Name: "backup-123", Namespace: "acme-prod-shop"},
						Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
							Name:         "data",
							VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
						}}},
						Status: corev1.PodStatus{Phase: corev1.PodRunning},
					}}})
					return
				}
				if !pvcPatched {
					write(200, corev1.PodList{})
					return
				}
				write(200, corev1.PodList{Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "web-new", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web")},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "web", Ready: true}}},
				}}})
			case "/apis/storage.k8s.io/v1/volumeattachments":
				write(200, storagev1.VolumeAttachmentList{})
			case "/apis/storage.k8s.io/v1/storageclasses":
				write(200, storagev1.StorageClassList{Items: []storagev1.StorageClass{{
					ObjectMeta: metav1.ObjectMeta{
						Name: "synth-std",
						Labels: map[string]string{
							managedByLabel:      managedByValue,
							storageLabel:        synthProviderName,
							storageBackendLabel: "synth-std",
						},
					},
					Parameters: map[string]string{"tier": "std"},
				}}})
			case "/apis/storage.k8s.io/v1/csidrivers/" + synthCSIDriverName:
				write(200, storagev1.CSIDriver{
					ObjectMeta: metav1.ObjectMeta{Name: synthCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}},
				})
			case "/api/v1/namespaces/kube-system/secrets/" + synthSecretName:
				write(200, corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: synthSecretName, Namespace: csiNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}, Annotations: map[string]string{secretHashAnnotation: hash}},
					Data:       map[string][]byte{"access_key": []byte("ak-cj"), "secret_key": []byte("sk-cj")},
				})
			case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(synthProviderName):
				write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(synthProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
			case "/apis/apps/v1/namespaces/kube-system/statefulsets/" + synthControllerName:
				cp := synthSTS.DeepCopy()
				cp.SetGeneration(1)
				cp.Object["status"] = map[string]any{
					"observedGeneration": int64(1),
					"replicas":           int64(1),
					"updatedReplicas":    int64(1),
					"readyReplicas":      int64(1),
					"currentRevision":    "rev-1",
					"updateRevision":     "rev-1",
				}
				write(200, cp.Object)
			case "/apis/apps/v1/namespaces/kube-system/daemonsets/" + synthNodeName:
				cp := synthDS.DeepCopy()
				cp.SetGeneration(1)
				cp.Object["status"] = map[string]any{
					"observedGeneration":     int64(1),
					"desiredNumberScheduled": int64(1),
					"updatedNumberScheduled": int64(1),
					"numberReady":            int64(1),
				}
				write(200, cp.Object)
			case "/api/v1/namespaces/kube-system/pods":
				write(200, corev1.PodList{})
			case "/api/v1/persistentvolumeclaims":
				write(200, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{existingPVC}})
			case "/api/v1/persistentvolumes":
				write(200, corev1.PersistentVolumeList{})
			default:
				write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)

		b, err := New(&rest.Config{
			Host:          srv.URL,
			QPS:           100,
			Burst:         100,
			ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		})
		if err != nil {
			t.Fatal(err)
		}
		b.drivers = []storageDriver{localStorageDriver{}, drv}

		a, err := b.connect(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		a.pollInterval = 5 * time.Millisecond
		a.rollbackBudget = 200 * time.Millisecond
		space, own, err := objectsOf(app)
		if err != nil {
			t.Fatal(err)
		}
		p, err := a.plan(ctx, app, space, own, b.storageDrivers())
		if err != nil {
			t.Fatalf("plan: %v", err)
		}

		var progress []orchestrator.Progress
		deployErr := a.deployPlanned(ctx, app, space, own, p, b.storageDrivers(), func(ev orchestrator.Progress) {
			progress = append(progress, ev)
		})

		if len(otherCronUpdated) != 0 {
			t.Errorf("unexpectedly updated already-paused or unrelated CronJobs: %v", otherCronUpdated)
		}

		switch mode {
		case "success":
			if deployErr != nil {
				t.Fatalf("deployPlanned: %v", deployErr)
			}
			want := []string{"dep-scale-0", "cj-suspend-true", "pvc-patch", "cj-apply", "cj-suspend-false"}
			if !slices.Equal(events, want) {
				t.Errorf("events = %v, want %v", events, want)
			}
			if liveBackup.Spec.Suspend == nil || *liveBackup.Spec.Suspend {
				t.Errorf("backup CronJob suspend after success = %v, want false", liveBackup.Spec.Suspend)
			}
		case "fail":
			if deployErr == nil {
				t.Fatal("deployPlanned succeeded despite PVC patch failure")
			}
			want := []string{"dep-scale-0", "cj-suspend-true", "pvc-patch-fail", "cj-suspend-false"}
			if !slices.Equal(events, want) {
				t.Errorf("events = %v, want %v", events, want)
			}
			if liveBackup.Spec.Suspend == nil || *liveBackup.Spec.Suspend {
				t.Errorf("backup CronJob suspend after rollback = %v, want false", liveBackup.Spec.Suspend)
			}
			if !slices.ContainsFunc(progress, func(ev orchestrator.Progress) bool {
				return ev.Step == orchestrator.Applying && ev.Item == "data" && ev.Outcome == orchestrator.Failed
			}) {
				t.Errorf("missing Failed progress for volume item on error: %+v", progress)
			}
		case "lock-lost":
			if deployErr == nil {
				t.Fatal("deployPlanned succeeded despite lock loss")
			}
			want := []string{"dep-scale-0", "cj-suspend-true"}
			if !slices.Equal(events, want) {
				t.Errorf("events on lock loss = %v, want %v (must skip rollback restore)", events, want)
			}
			if liveBackup.Spec.Suspend == nil || !*liveBackup.Spec.Suspend {
				t.Errorf("backup CronJob was mutated during rollback despite lock loss")
			}
			if !slices.ContainsFunc(progress, func(ev orchestrator.Progress) bool {
				return ev.Step == orchestrator.Applying && ev.Item == "data" && ev.Outcome == orchestrator.Failed
			}) {
				t.Errorf("missing Failed progress for volume item on lock loss: %+v", progress)
			}
		}
	}

	t.Run("success suspends before resize and restores on commit", func(t *testing.T) {
		t.Parallel()
		runScenario(t, "success")
	})
	t.Run("failure restores suspend during rollback", func(t *testing.T) {
		t.Parallel()
		runScenario(t, "fail")
	})
	t.Run("lock loss skips rollback restore", func(t *testing.T) {
		t.Parallel()
		runScenario(t, "lock-lost")
	})
}

func TestDeployOfflineResizeRecoveryUnsuspendsCronJob(t *testing.T) {
	t.Parallel()
	drv := syntheticSTSDriver{resizeMode: model.ResizeOffline}
	creds := map[string]string{"access_key": "ak", "secret_key": "sk"}
	hash := model.StorageSecretHash(creds)
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{
			Name: "web", Image: "nginx:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}},
		Cron: []model.Cron{{
			Name: "backup", Image: "backup:1", Schedule: "0 * * * *",
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}},
		VolumeSpecs: []model.VolumeSpec{{
			Name: "data", Storage: "synth-std", SizeRaw: "20Gi", SizeBytes: 20 << 30,
		}},
	}
	synthPlan, err := drv.BuildCSIPlan(model.StorageProvider{
		Name: synthProviderName, Version: "v1.0.0", SecretHash: hash, Credentials: creds,
		Backends: []model.StorageBackend{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var synthSTS, synthDS *unstructured.Unstructured
	for _, o := range synthPlan.Objects {
		if o.GetKind() == "StatefulSet" {
			synthSTS = o.DeepCopy()
		} else if o.GetKind() == "DaemonSet" {
			synthDS = o.DeepCopy()
		}
	}

	var mu sync.Mutex
	liveBackup := batchv1.CronJob{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "backup", Namespace: "acme-prod-shop", UID: "uid-cj-backup", ResourceVersion: "1",
			Labels: cronLabels(app.Ref(), "backup"),
		},
		Spec: batchv1.CronJobSpec{
			Schedule: "0 * * * *",
			Suspend:  ptr.To(false),
			JobTemplate: batchv1.JobTemplateSpec{
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Volumes: []corev1.Volume{{
								Name:         "data",
								VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
							}},
						},
					},
				},
			},
		},
	}
	livePVC := corev1.PersistentVolumeClaim{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", UID: "uid-pvc", ResourceVersion: "1", Labels: appLabels(app.Ref())},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: ptr.To("synth-std"),
			VolumeName:       "pv-1",
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
		},
	}

	lost := make(chan struct{})
	baseCtx, cancelBase := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelBase()
	ctx1, cancel1 := context.WithCancelCause(orchestrator.WithLock(baseCtx, lost))
	defer cancel1(nil)
	runNum := 1
	pvcPatched := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		if r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
			write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			return
		}
		if r.Method == http.MethodPut {
			switch r.URL.Path {
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
				var dep appsv1.Deployment
				_ = json.NewDecoder(r.Body).Decode(&dep)
				write(200, dep)
				return
			case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/backup":
				var cj batchv1.CronJob
				_ = json.NewDecoder(r.Body).Decode(&cj)
				liveBackup.Spec.Suspend = cj.Spec.Suspend
				write(200, liveBackup)
				return
			}
		}
		if r.Method == http.MethodPatch || r.Method == http.MethodPost {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if m, ok := body["metadata"].(map[string]any); ok {
				if _, hasUID := m["uid"]; !hasUID {
					m["uid"] = "uid-created"
				}
				if _, hasRV := m["resourceVersion"]; !hasRV {
					m["resourceVersion"] = "2"
				}
			}
			switch r.URL.Path {
			case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
				pvcPatched = true
				livePVC.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("20Gi")
				livePVC.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("20Gi")
			case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/backup":
				if spec, ok := body["spec"].(map[string]any); ok {
					if v, has := spec["suspend"]; has {
						if b, ok := v.(bool); ok {
							liveBackup.Spec.Suspend = ptr.To(b)
						}
					}
				}
			}
			write(200, body)
			return
		}
		switch r.URL.Path {
		case "/api":
			write(200, metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			write(200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
				{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "services", Namespaced: true, Kind: "Service", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list"}},
			}})
		case "/apis":
			write(200, metav1.APIGroupList{Groups: []metav1.APIGroup{
				{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
				{Name: "batch", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "batch/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "batch/v1", Version: "v1"}},
				{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
				{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
				{Name: "storage.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "storage.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "storage.k8s.io/v1", Version: "v1"}},
			}})
		case "/apis/apps/v1":
			write(200, metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}}})
		case "/apis/batch/v1":
			write(200, metav1.APIResourceList{GroupVersion: "batch/v1", APIResources: []metav1.APIResource{{Name: "cronjobs", Namespaced: true, Kind: "CronJob", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update", "delete"}}}})
		case "/apis/networking.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
		case "/apis/rbac.authorization.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "rbac.authorization.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
		case "/apis/storage.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "storage.k8s.io/v1", APIResources: []metav1.APIResource{
				{Name: "storageclasses", Namespaced: false, Kind: "StorageClass", Verbs: metav1.Verbs{"get", "list"}},
				{Name: "csidrivers", Namespaced: false, Kind: "CSIDriver", Verbs: metav1.Verbs{"get", "list"}},
			}})
		case "/api/v1/namespaces/acme-prod-shop":
			write(200, corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}, ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", UID: "uid-ns", ResourceVersion: "1", Labels: appLabels(app.Ref())}})
		case "/api/v1/namespaces/acme-prod-shop/configmaps/app-state":
			write(200, corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", UID: "uid-rec", ResourceVersion: "1", Labels: appLabels(app.Ref())}, Data: map[string]string{"objects": "PersistentVolumeClaim/data\nDeployment.apps/web\nCronJob.batch/backup\n"}})
		case "/api/v1/namespaces/acme-prod-shop/configmaps":
			write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, Items: []corev1.ConfigMap{{ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())}}}})
		case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs":
			write(200, batchv1.CronJobList{TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJobList"}, Items: []batchv1.CronJob{liveBackup}})
		case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/backup":
			write(200, liveBackup)
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
			dep := appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "1", Generation: 1},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")},
						Spec:       corev1.PodSpec{Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
					},
				},
				Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
			}
			write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, Items: []appsv1.Deployment{dep}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
			write(200, appsv1.Deployment{
				TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "2", Generation: 1},
				Spec:       appsv1.DeploymentSpec{Replicas: ptr.To(int32(1)), Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")}}},
				Status:     appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
			})
		case "/api/v1/namespaces/acme-prod-shop/pods":
			if runNum == 1 {
				select {
				case <-lost:
				default:
					close(lost)
					cancel1(orchestrator.ErrLockLost)
				}
				write(200, corev1.PodList{Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "web-old", Namespace: "acme-prod-shop"},
					Spec:       corev1.PodSpec{Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning},
				}}})
				return
			}
			if !pvcPatched {
				write(200, corev1.PodList{})
				return
			}
			write(200, corev1.PodList{Items: []corev1.Pod{{
				ObjectMeta: metav1.ObjectMeta{Name: "web-new", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web")},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "web", Ready: true}}},
			}}})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: []corev1.PersistentVolumeClaim{livePVC}})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
			write(200, livePVC)
		case "/apis/apps/v1/namespaces/acme-prod-shop/replicasets":
			write(200, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-shop/statefulsets":
			write(200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-shop/daemonsets":
			write(200, appsv1.DaemonSetList{})
		case "/apis/batch/v1/namespaces/acme-prod-shop/jobs":
			write(200, batchv1.JobList{})
		case "/api/v1/namespaces/acme-prod-shop/replicationcontrollers":
			write(200, corev1.ReplicationControllerList{})
		case "/api/v1/namespaces/acme-prod-shop/secrets":
			write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
		case "/api/v1/namespaces/acme-prod-shop/services":
			write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
		case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
			write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
		case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
			write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
		case "/apis/storage.k8s.io/v1/volumeattachments":
			write(200, storagev1.VolumeAttachmentList{})
		case "/apis/storage.k8s.io/v1/storageclasses":
			write(200, storagev1.StorageClassList{Items: []storagev1.StorageClass{{
				ObjectMeta: metav1.ObjectMeta{Name: "synth-std", Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName, storageBackendLabel: "synth-std"}},
				Parameters: map[string]string{"tier": "std"},
			}}})
		case "/apis/storage.k8s.io/v1/csidrivers/" + synthCSIDriverName:
			write(200, storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: synthCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/api/v1/namespaces/kube-system/secrets/" + synthSecretName:
			write(200, corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: synthSecretName, Namespace: csiNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}, Annotations: map[string]string{secretHashAnnotation: hash}}, Data: map[string][]byte{"access_key": []byte("ak"), "secret_key": []byte("sk")}})
		case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(synthProviderName):
			write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(synthProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/apis/apps/v1/namespaces/kube-system/statefulsets/" + synthControllerName:
			cp := synthSTS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "readyReplicas": int64(1), "currentRevision": "rev-1", "updateRevision": "rev-1"}
			write(200, cp.Object)
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/" + synthNodeName:
			cp := synthDS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)}
			write(200, cp.Object)
		case "/api/v1/namespaces/kube-system/pods":
			write(200, corev1.PodList{})
		case "/api/v1/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{livePVC}})
		case "/api/v1/persistentvolumes":
			write(200, corev1.PersistentVolumeList{})
		default:
			write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	b, err := New(&rest.Config{Host: srv.URL, QPS: 100, Burst: 100, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	b.drivers = []storageDriver{localStorageDriver{}, drv}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a.pollInterval = 5 * time.Millisecond
	a.rollbackBudget = 200 * time.Millisecond

	space, own, err := objectsOf(app)
	if err != nil {
		t.Fatal(err)
	}
	p1, err := a.plan(ctx1, app, space, own, b.storageDrivers())
	if err != nil {
		t.Fatalf("plan 1: %v", err)
	}
	if err := a.deployPlanned(ctx1, app, space, own, p1, b.storageDrivers(), nil); err == nil {
		t.Fatal("run 1 unexpectedly succeeded despite lock loss")
	}

	mu.Lock()
	runNum = 2
	mu.Unlock()
	space2, own2, err := objectsOf(app)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := a.plan(baseCtx, app, space2, own2, b.storageDrivers())
	if err != nil {
		t.Fatalf("plan 2: %v", err)
	}
	if err := a.deployPlanned(baseCtx, app, space2, own2, p2, b.storageDrivers(), nil); err != nil {
		t.Fatalf("recovery deploy failed: %v", err)
	}

	mu.Lock()
	stillSuspended := liveBackup.Spec.Suspend != nil && *liveBackup.Spec.Suspend
	mu.Unlock()
	if stillSuspended {
		t.Error("CronJob/backup remained suspended after recovery Deploy succeeded")
	}
}

func TestDeployOfflineResizeRollbackRestoresRemovedDeployment(t *testing.T) {
	t.Parallel()
	drv := syntheticSTSDriver{resizeMode: model.ResizeOffline}
	creds := map[string]string{"access_key": "ak", "secret_key": "sk"}
	hash := model.StorageSecretHash(creds)
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{
			Name: "web", Image: "nginx:2", Replicas: 1,
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}},
		VolumeSpecs: []model.VolumeSpec{{
			Name: "data", Storage: "synth-std", SizeRaw: "20Gi", SizeBytes: 20 << 30,
		}},
	}
	synthPlan, err := drv.BuildCSIPlan(model.StorageProvider{
		Name: synthProviderName, Version: "v1.0.0", SecretHash: hash, Credentials: creds,
		Backends: []model.StorageBackend{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var synthSTS, synthDS *unstructured.Unstructured
	for _, o := range synthPlan.Objects {
		if o.GetKind() == "StatefulSet" {
			synthSTS = o.DeepCopy()
		} else if o.GetKind() == "DaemonSet" {
			synthDS = o.DeepCopy()
		}
	}

	var mu sync.Mutex
	workerReplicas := int32(2)
	webReplicas := int32(1)
	existingPVC := corev1.PersistentVolumeClaim{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", UID: "uid-pvc", ResourceVersion: "1", Labels: appLabels(app.Ref())},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: ptr.To("synth-std"),
			VolumeName:       "pv-1",
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
		},
		Status: corev1.PersistentVolumeClaimStatus{Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
	}

	makeDep := func(name string, reps int32) appsv1.Deployment {
		return appsv1.Deployment{
			TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), name), UID: types.UID("uid-" + name), ResourceVersion: "1", Generation: 1},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To(reps),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), name)},
					Spec:       corev1.PodSpec{Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
				},
			},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: reps, UpdatedReplicas: reps, ReadyReplicas: reps, AvailableReplicas: reps},
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		if r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
			write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			return
		}
		if r.Method == http.MethodPut {
			var dep appsv1.Deployment
			_ = json.NewDecoder(r.Body).Decode(&dep)
			if r.URL.Path == "/apis/apps/v1/namespaces/acme-prod-shop/deployments/worker" && dep.Spec.Replicas != nil {
				workerReplicas = *dep.Spec.Replicas
			}
			if r.URL.Path == "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web" && dep.Spec.Replicas != nil {
				webReplicas = *dep.Spec.Replicas
			}
			write(200, dep)
			return
		}
		if r.Method == http.MethodPatch || r.Method == http.MethodPost {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if m, ok := body["metadata"].(map[string]any); ok {
				if _, hasUID := m["uid"]; !hasUID {
					m["uid"] = "uid-created"
				}
				if _, hasRV := m["resourceVersion"]; !hasRV {
					m["resourceVersion"] = "2"
				}
			}
			if r.URL.Path == "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data" {
				write(500, apierrors.NewInternalError(context.DeadlineExceeded).Status())
				return
			}
			if r.URL.Path == "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web" {
				if spec, ok := body["spec"].(map[string]any); ok {
					if v, ok := spec["replicas"].(float64); ok {
						webReplicas = int32(v)
					}
				}
			}
			if r.URL.Path == "/apis/apps/v1/namespaces/acme-prod-shop/deployments/worker" {
				if spec, ok := body["spec"].(map[string]any); ok {
					if v, ok := spec["replicas"].(float64); ok {
						workerReplicas = int32(v)
					}
				}
			}
			write(200, body)
			return
		}
		switch r.URL.Path {
		case "/api":
			write(200, metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			write(200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
				{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "services", Namespaced: true, Kind: "Service", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list"}},
			}})
		case "/apis":
			write(200, metav1.APIGroupList{Groups: []metav1.APIGroup{
				{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
				{Name: "batch", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "batch/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "batch/v1", Version: "v1"}},
				{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
				{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
				{Name: "storage.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "storage.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "storage.k8s.io/v1", Version: "v1"}},
			}})
		case "/apis/apps/v1":
			write(200, metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}}})
		case "/apis/batch/v1":
			write(200, metav1.APIResourceList{GroupVersion: "batch/v1", APIResources: []metav1.APIResource{{Name: "cronjobs", Namespaced: true, Kind: "CronJob", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}}})
		case "/apis/networking.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
		case "/apis/rbac.authorization.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "rbac.authorization.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
		case "/apis/storage.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "storage.k8s.io/v1", APIResources: []metav1.APIResource{
				{Name: "storageclasses", Namespaced: false, Kind: "StorageClass", Verbs: metav1.Verbs{"get", "list"}},
				{Name: "csidrivers", Namespaced: false, Kind: "CSIDriver", Verbs: metav1.Verbs{"get", "list"}},
			}})
		case "/api/v1/namespaces/acme-prod-shop":
			write(200, corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}, ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", UID: "uid-ns", ResourceVersion: "1", Labels: appLabels(app.Ref())}})
		case "/api/v1/namespaces/acme-prod-shop/configmaps/app-state":
			write(200, corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", UID: "uid-rec", ResourceVersion: "1", Labels: appLabels(app.Ref())}, Data: map[string]string{"objects": "PersistentVolumeClaim/data\nDeployment.apps/web\nDeployment.apps/worker\n"}})
		case "/api/v1/namespaces/acme-prod-shop/configmaps":
			write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, Items: []corev1.ConfigMap{{ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())}}}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
			write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, Items: []appsv1.Deployment{makeDep("web", webReplicas), makeDep("worker", workerReplicas)}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
			write(200, makeDep("web", webReplicas))
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/worker":
			write(200, makeDep("worker", workerReplicas))
		case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs":
			write(200, batchv1.CronJobList{})
		case "/api/v1/namespaces/acme-prod-shop/pods":
			write(200, corev1.PodList{})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: []corev1.PersistentVolumeClaim{existingPVC}})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
			write(200, existingPVC)
		case "/api/v1/namespaces/acme-prod-shop/secrets":
			write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
		case "/api/v1/namespaces/acme-prod-shop/services":
			write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
		case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
			write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
		case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
			write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
		case "/apis/storage.k8s.io/v1/volumeattachments":
			write(200, storagev1.VolumeAttachmentList{})
		case "/apis/storage.k8s.io/v1/storageclasses":
			write(200, storagev1.StorageClassList{Items: []storagev1.StorageClass{{
				ObjectMeta: metav1.ObjectMeta{Name: "synth-std", Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName, storageBackendLabel: "synth-std"}},
				Parameters: map[string]string{"tier": "std"},
			}}})
		case "/apis/storage.k8s.io/v1/csidrivers/" + synthCSIDriverName:
			write(200, storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: synthCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/api/v1/namespaces/kube-system/secrets/" + synthSecretName:
			write(200, corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: synthSecretName, Namespace: csiNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}, Annotations: map[string]string{secretHashAnnotation: hash}}, Data: map[string][]byte{"access_key": []byte("ak"), "secret_key": []byte("sk")}})
		case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(synthProviderName):
			write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(synthProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/apis/apps/v1/namespaces/kube-system/statefulsets/" + synthControllerName:
			cp := synthSTS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "readyReplicas": int64(1), "currentRevision": "rev-1", "updateRevision": "rev-1"}
			write(200, cp.Object)
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/" + synthNodeName:
			cp := synthDS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)}
			write(200, cp.Object)
		case "/api/v1/namespaces/kube-system/pods":
			write(200, corev1.PodList{})
		case "/api/v1/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{existingPVC}})
		case "/api/v1/persistentvolumes":
			write(200, corev1.PersistentVolumeList{})
		default:
			write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	b, err := New(&rest.Config{Host: srv.URL, QPS: 100, Burst: 100, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	b.drivers = []storageDriver{localStorageDriver{}, drv}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a.pollInterval = 5 * time.Millisecond
	a.rollbackBudget = 200 * time.Millisecond

	space, own, err := objectsOf(app)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.plan(t.Context(), app, space, own, b.storageDrivers())
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if err := a.deployPlanned(t.Context(), app, space, own, p, b.storageDrivers(), nil); err == nil {
		t.Fatal("deployPlanned unexpectedly succeeded despite PVC patch 500")
	}

	mu.Lock()
	gotWorker := workerReplicas
	gotWeb := webReplicas
	mu.Unlock()
	if gotWeb != 1 {
		t.Errorf("Deployment/web replicas after rollback = %d, want 1", gotWeb)
	}
	if gotWorker != 2 {
		t.Errorf("Deployment/worker (removed in failed app.yaml) replicas after rollback = %d, want 2", gotWorker)
	}
}

func TestDeployOfflineResizeRefreshesNewlyBoundPVBeforeDetachAndExpansionWait(t *testing.T) {
	t.Parallel()
	drv := syntheticSTSDriver{resizeMode: model.ResizeOffline}
	creds := map[string]string{"access_key": "ak", "secret_key": "sk"}
	hash := model.StorageSecretHash(creds)
	app := makeVolumeApp("synth-std", "20Gi", model.StrategyDefault)

	synthPlan, err := drv.BuildCSIPlan(model.StorageProvider{
		Name: synthProviderName, Version: "v1.0.0", SecretHash: hash, Credentials: creds,
		Backends: []model.StorageBackend{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var synthSTS, synthDS *unstructured.Unstructured
	for _, o := range synthPlan.Objects {
		if o.GetKind() == "StatefulSet" {
			synthSTS = o.DeepCopy()
		} else if o.GetKind() == "DaemonSet" {
			synthDS = o.DeepCopy()
		}
	}

	var mu sync.Mutex
	bound := false
	vaPolls := 0
	vaPresent := true
	pvcPatched := false
	pvcExpandPolls := 0
	pvcExpanded := false
	pvcPatchedWhileAttached := false
	depResumedBeforeExpansion := false

	getPVC := func() corev1.PersistentVolumeClaim {
		volName := ""
		if bound {
			volName = "pv-late-1"
		}
		capQty := resource.MustParse("10Gi")
		if pvcExpanded {
			capQty = resource.MustParse("20Gi")
		}
		return corev1.PersistentVolumeClaim{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
			ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", UID: "uid-pvc", ResourceVersion: "1", Labels: appLabels(app.Ref())},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: ptr.To("synth-std"),
				VolumeName:       volName,
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Capacity: corev1.ResourceList{corev1.ResourceStorage: capQty},
			},
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		if r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
			write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			return
		}
		if r.Method == http.MethodPut {
			var dep appsv1.Deployment
			_ = json.NewDecoder(r.Body).Decode(&dep)
			write(200, dep)
			return
		}
		if r.Method == http.MethodPatch || r.Method == http.MethodPost {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if m, ok := body["metadata"].(map[string]any); ok {
				if _, hasUID := m["uid"]; !hasUID {
					m["uid"] = "uid-created"
				}
				if _, hasRV := m["resourceVersion"]; !hasRV {
					m["resourceVersion"] = "2"
				}
			}
			if r.URL.Path == "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data" {
				if vaPresent {
					pvcPatchedWhileAttached = true
				}
				pvcPatched = true
			}
			if r.URL.Path == "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web" && !pvcExpanded {
				depResumedBeforeExpansion = true
			}
			write(200, body)
			return
		}
		switch r.URL.Path {
		case "/api":
			write(200, metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			write(200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
				{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "services", Namespaced: true, Kind: "Service", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list"}},
			}})
		case "/apis":
			write(200, metav1.APIGroupList{Groups: []metav1.APIGroup{
				{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
				{Name: "batch", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "batch/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "batch/v1", Version: "v1"}},
				{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
				{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
				{Name: "storage.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "storage.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "storage.k8s.io/v1", Version: "v1"}},
			}})
		case "/apis/apps/v1":
			write(200, metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}}})
		case "/apis/batch/v1":
			write(200, metav1.APIResourceList{GroupVersion: "batch/v1", APIResources: []metav1.APIResource{{Name: "cronjobs", Namespaced: true, Kind: "CronJob", Verbs: metav1.Verbs{"get", "list"}}}})
		case "/apis/networking.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
		case "/apis/rbac.authorization.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "rbac.authorization.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
		case "/apis/storage.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "storage.k8s.io/v1", APIResources: []metav1.APIResource{
				{Name: "storageclasses", Namespaced: false, Kind: "StorageClass", Verbs: metav1.Verbs{"get", "list"}},
				{Name: "csidrivers", Namespaced: false, Kind: "CSIDriver", Verbs: metav1.Verbs{"get", "list"}},
			}})
		case "/api/v1/namespaces/acme-prod-shop":
			write(200, corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}, ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", UID: "uid-ns", ResourceVersion: "1", Labels: appLabels(app.Ref())}})
		case "/api/v1/namespaces/acme-prod-shop/configmaps/app-state":
			write(200, corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", UID: "uid-rec", ResourceVersion: "1", Labels: appLabels(app.Ref())}, Data: map[string]string{"objects": "PersistentVolumeClaim/data\nDeployment.apps/web\n"}})
		case "/api/v1/namespaces/acme-prod-shop/configmaps":
			write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, Items: []corev1.ConfigMap{{ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())}}}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
			dep := appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "1", Generation: 1},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")},
						Spec:       corev1.PodSpec{Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
					},
				},
				Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
			}
			write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, Items: []appsv1.Deployment{dep}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
			write(200, appsv1.Deployment{
				TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "2", Generation: 1},
				Spec:       appsv1.DeploymentSpec{Replicas: ptr.To(int32(1)), Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")}}},
				Status:     appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
			})
		case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs":
			write(200, batchv1.CronJobList{})
		case "/api/v1/namespaces/acme-prod-shop/pods":
			if pvcPatched {
				write(200, corev1.PodList{Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "web-new", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web")},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "web", Ready: true}}},
				}}})
				return
			}
			write(200, corev1.PodList{})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: []corev1.PersistentVolumeClaim{getPVC()}})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
			if pvcPatched {
				pvcExpandPolls++
				if pvcExpandPolls >= 2 {
					pvcExpanded = true
				}
			}
			write(200, getPVC())
		case "/apis/apps/v1/namespaces/acme-prod-shop/replicasets":
			write(200, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-shop/statefulsets":
			write(200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-shop/daemonsets":
			write(200, appsv1.DaemonSetList{})
		case "/apis/batch/v1/namespaces/acme-prod-shop/jobs":
			write(200, batchv1.JobList{})
		case "/api/v1/namespaces/acme-prod-shop/replicationcontrollers":
			write(200, corev1.ReplicationControllerList{})
		case "/api/v1/namespaces/acme-prod-shop/secrets":
			write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
		case "/api/v1/namespaces/acme-prod-shop/services":
			write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
		case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
			write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
		case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
			write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
		case "/apis/storage.k8s.io/v1/volumeattachments":
			if bound && vaPresent {
				vaPolls++
				if vaPolls >= 2 {
					vaPresent = false
				}
			}
			var items []storagev1.VolumeAttachment
			if vaPresent {
				items = append(items, storagev1.VolumeAttachment{
					ObjectMeta: metav1.ObjectMeta{Name: "va-late"},
					Spec:       storagev1.VolumeAttachmentSpec{Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: ptr.To("pv-late-1")}},
				})
			}
			write(200, storagev1.VolumeAttachmentList{Items: items})
		case "/apis/storage.k8s.io/v1/storageclasses":
			write(200, storagev1.StorageClassList{Items: []storagev1.StorageClass{{
				ObjectMeta: metav1.ObjectMeta{Name: "synth-std", Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName, storageBackendLabel: "synth-std"}},
				Parameters: map[string]string{"tier": "std"},
			}}})
		case "/apis/storage.k8s.io/v1/csidrivers/" + synthCSIDriverName:
			write(200, storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: synthCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/api/v1/namespaces/kube-system/secrets/" + synthSecretName:
			write(200, corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: synthSecretName, Namespace: csiNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}, Annotations: map[string]string{secretHashAnnotation: hash}}, Data: map[string][]byte{"access_key": []byte("ak"), "secret_key": []byte("sk")}})
		case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(synthProviderName):
			write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(synthProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/apis/apps/v1/namespaces/kube-system/statefulsets/" + synthControllerName:
			cp := synthSTS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "readyReplicas": int64(1), "currentRevision": "rev-1", "updateRevision": "rev-1"}
			write(200, cp.Object)
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/" + synthNodeName:
			cp := synthDS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)}
			write(200, cp.Object)
		case "/api/v1/namespaces/kube-system/pods":
			write(200, corev1.PodList{})
		case "/api/v1/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{getPVC()}})
		case "/api/v1/persistentvolumes":
			write(200, corev1.PersistentVolumeList{})
		default:
			write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	b, err := New(&rest.Config{Host: srv.URL, QPS: 100, Burst: 100, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	b.drivers = []storageDriver{localStorageDriver{}, drv}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a.pollInterval = 5 * time.Millisecond
	a.rollbackBudget = 100 * time.Millisecond

	space, own, err := objectsOf(app)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.plan(t.Context(), app, space, own, b.storageDrivers())
	if err != nil {
		t.Fatalf("plan: %v", err)
	}

	mu.Lock()
	bound = true
	mu.Unlock()

	if err := a.deployPlanned(t.Context(), app, space, own, p, b.storageDrivers(), nil); err != nil {
		t.Fatalf("deployPlanned: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if pvcPatchedWhileAttached {
		t.Error("PVC was patched while VolumeAttachment for newly bound pv-late-1 was still attached")
	}
	if depResumedBeforeExpansion {
		t.Error("Deployment resumed without waiting for newly bound pv-late-1 offline expansion")
	}
	if vaPolls < 2 {
		t.Errorf("vaPolls = %d, want >= 2", vaPolls)
	}
	if pvcExpandPolls < 2 {
		t.Errorf("pvcExpandPolls = %d, want >= 2", pvcExpandPolls)
	}
}

func TestDeployOfflineResizeIgnoresStaleFileSystemResizePending(t *testing.T) {
	t.Parallel()
	runCase := func(t *testing.T, withAllocatedResources bool) {
		t.Helper()
		drv := syntheticSTSDriver{resizeMode: model.ResizeOffline}
		creds := map[string]string{"access_key": "ak", "secret_key": "sk"}
		hash := model.StorageSecretHash(creds)
		app := makeVolumeApp("synth-std", "30Gi", model.StrategyDefault)

		synthPlan, err := drv.BuildCSIPlan(model.StorageProvider{
			Name: synthProviderName, Version: "v1.0.0", SecretHash: hash, Credentials: creds,
			Backends: []model.StorageBackend{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var synthSTS, synthDS *unstructured.Unstructured
		for _, o := range synthPlan.Objects {
			if o.GetKind() == "StatefulSet" {
				synthSTS = o.DeepCopy()
			} else if o.GetKind() == "DaemonSet" {
				synthDS = o.DeepCopy()
			}
		}

		makeExistingPVC := func(expanded bool) corev1.PersistentVolumeClaim {
			pvc := corev1.PersistentVolumeClaim{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
				ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", UID: "uid-pvc", ResourceVersion: "1", Labels: appLabels(app.Ref())},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To("synth-std"),
					VolumeName:       "pv-1",
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("20Gi")}},
				},
				Status: corev1.PersistentVolumeClaimStatus{
					Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
					Conditions: []corev1.PersistentVolumeClaimCondition{{
						Type:   corev1.PersistentVolumeClaimFileSystemResizePending,
						Status: corev1.ConditionTrue,
					}},
				},
			}
			if withAllocatedResources {
				alloc := "20Gi"
				if expanded {
					alloc = "30Gi"
				}
				pvc.Status.AllocatedResources = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(alloc)}
			} else if expanded {
				pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("30Gi")}
			}
			return pvc
		}

		var mu sync.Mutex
		pvcPatched := false
		expandPolls := 0
		expanded := false
		resumedBeforeExpanded := false

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			write := func(code int, v any) {
				w.WriteHeader(code)
				_ = json.NewEncoder(w).Encode(v)
			}
			if r.Method == http.MethodPut {
				var dep appsv1.Deployment
				_ = json.NewDecoder(r.Body).Decode(&dep)
				write(200, dep)
				return
			}
			if r.Method == http.MethodPatch || r.Method == http.MethodPost {
				if r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
					write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
					return
				}
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if m, ok := body["metadata"].(map[string]any); ok {
					if _, hasUID := m["uid"]; !hasUID {
						m["uid"] = "uid-created"
					}
					if _, hasRV := m["resourceVersion"]; !hasRV {
						m["resourceVersion"] = "2"
					}
				}
				if r.URL.Path == "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data" {
					pvcPatched = true
				}
				if r.URL.Path == "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web" && !expanded {
					resumedBeforeExpanded = true
				}
				write(200, body)
				return
			}
			switch r.URL.Path {
			case "/api":
				write(200, metav1.APIVersions{Versions: []string{"v1"}})
			case "/api/v1":
				write(200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "services", Namespaced: true, Kind: "Service", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
					{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list"}},
				}})
			case "/apis":
				write(200, metav1.APIGroupList{Groups: []metav1.APIGroup{
					{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
					{Name: "batch", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "batch/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "batch/v1", Version: "v1"}},
					{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
					{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
					{Name: "storage.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "storage.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "storage.k8s.io/v1", Version: "v1"}},
				}})
			case "/apis/apps/v1":
				write(200, metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}}})
			case "/apis/batch/v1":
				write(200, metav1.APIResourceList{GroupVersion: "batch/v1", APIResources: []metav1.APIResource{{Name: "cronjobs", Namespaced: true, Kind: "CronJob", Verbs: metav1.Verbs{"get", "list"}}}})
			case "/apis/networking.k8s.io/v1":
				write(200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
			case "/apis/rbac.authorization.k8s.io/v1":
				write(200, metav1.APIResourceList{GroupVersion: "rbac.authorization.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
			case "/apis/storage.k8s.io/v1":
				write(200, metav1.APIResourceList{GroupVersion: "storage.k8s.io/v1", APIResources: []metav1.APIResource{
					{Name: "storageclasses", Namespaced: false, Kind: "StorageClass", Verbs: metav1.Verbs{"get", "list"}},
					{Name: "csidrivers", Namespaced: false, Kind: "CSIDriver", Verbs: metav1.Verbs{"get", "list"}},
				}})
			case "/api/v1/namespaces/acme-prod-shop":
				write(200, corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}, ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", UID: "uid-ns", ResourceVersion: "1", Labels: appLabels(app.Ref())}})
			case "/api/v1/namespaces/acme-prod-shop/configmaps/app-state":
				write(200, corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", UID: "uid-rec", ResourceVersion: "1", Labels: appLabels(app.Ref())}, Data: map[string]string{"objects": "PersistentVolumeClaim/data\nDeployment.apps/web\n"}})
			case "/api/v1/namespaces/acme-prod-shop/configmaps":
				write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, Items: []corev1.ConfigMap{{ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())}}}})
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
				dep := appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "1", Generation: 1},
					Spec: appsv1.DeploymentSpec{
						Replicas: ptr.To(int32(1)),
						Template: corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")},
							Spec:       corev1.PodSpec{Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
						},
					},
					Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
				}
				write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, Items: []appsv1.Deployment{dep}})
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
				write(200, appsv1.Deployment{
					TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
					ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "2", Generation: 1},
					Spec:       appsv1.DeploymentSpec{Replicas: ptr.To(int32(1)), Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")}}},
					Status:     appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
				})
			case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs":
				write(200, batchv1.CronJobList{})
			case "/api/v1/namespaces/acme-prod-shop/pods":
				if pvcPatched {
					write(200, corev1.PodList{Items: []corev1.Pod{{
						ObjectMeta: metav1.ObjectMeta{Name: "web-new", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web")},
						Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "web", Ready: true}}},
					}}})
					return
				}
				write(200, corev1.PodList{})
			case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
				write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: []corev1.PersistentVolumeClaim{makeExistingPVC(expanded)}})
			case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
				if pvcPatched {
					expandPolls++
					if expandPolls >= 3 {
						expanded = true
					}
				}
				write(200, makeExistingPVC(expanded))
			case "/apis/apps/v1/namespaces/acme-prod-shop/replicasets":
				write(200, appsv1.ReplicaSetList{})
			case "/apis/apps/v1/namespaces/acme-prod-shop/statefulsets":
				write(200, appsv1.StatefulSetList{})
			case "/apis/apps/v1/namespaces/acme-prod-shop/daemonsets":
				write(200, appsv1.DaemonSetList{})
			case "/apis/batch/v1/namespaces/acme-prod-shop/jobs":
				write(200, batchv1.JobList{})
			case "/api/v1/namespaces/acme-prod-shop/replicationcontrollers":
				write(200, corev1.ReplicationControllerList{})
			case "/api/v1/namespaces/acme-prod-shop/secrets":
				write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
			case "/api/v1/namespaces/acme-prod-shop/services":
				write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
			case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
				write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
			case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
				write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
			case "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
				write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			case "/apis/storage.k8s.io/v1/volumeattachments":
				write(200, storagev1.VolumeAttachmentList{})
			case "/apis/storage.k8s.io/v1/storageclasses":
				write(200, storagev1.StorageClassList{Items: []storagev1.StorageClass{{
					ObjectMeta: metav1.ObjectMeta{Name: "synth-std", Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName, storageBackendLabel: "synth-std"}},
					Parameters: map[string]string{"tier": "std"},
				}}})
			case "/apis/storage.k8s.io/v1/csidrivers/" + synthCSIDriverName:
				write(200, storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: synthCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
			case "/api/v1/namespaces/kube-system/secrets/" + synthSecretName:
				write(200, corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: synthSecretName, Namespace: csiNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}, Annotations: map[string]string{secretHashAnnotation: hash}}, Data: map[string][]byte{"access_key": []byte("ak"), "secret_key": []byte("sk")}})
			case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(synthProviderName):
				write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(synthProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
			case "/apis/apps/v1/namespaces/kube-system/statefulsets/" + synthControllerName:
				cp := synthSTS.DeepCopy()
				cp.SetGeneration(1)
				cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "readyReplicas": int64(1), "currentRevision": "rev-1", "updateRevision": "rev-1"}
				write(200, cp.Object)
			case "/apis/apps/v1/namespaces/kube-system/daemonsets/" + synthNodeName:
				cp := synthDS.DeepCopy()
				cp.SetGeneration(1)
				cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)}
				write(200, cp.Object)
			case "/api/v1/namespaces/kube-system/pods":
				write(200, corev1.PodList{})
			case "/api/v1/persistentvolumeclaims":
				write(200, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{makeExistingPVC(expanded)}})
			case "/api/v1/persistentvolumes":
				write(200, corev1.PersistentVolumeList{})
			default:
				write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
			}
		}))
		t.Cleanup(srv.Close)

		b, err := New(&rest.Config{Host: srv.URL, QPS: 100, Burst: 100, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		b.drivers = []storageDriver{localStorageDriver{}, drv}
		a, err := b.connect(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		a.pollInterval = 5 * time.Millisecond
		a.rollbackBudget = 100 * time.Millisecond

		space, own, err := objectsOf(app)
		if err != nil {
			t.Fatal(err)
		}
		p, err := a.plan(t.Context(), app, space, own, b.storageDrivers())
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		if err := a.deployPlanned(t.Context(), app, space, own, p, b.storageDrivers(), nil); err != nil {
			t.Fatalf("deployPlanned: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if resumedBeforeExpanded {
			t.Error("Deployment resumed on stale FileSystemResizePending before target expansion size was reached")
		}
		if expandPolls < 3 {
			t.Errorf("expandPolls = %d, want >= 3", expandPolls)
		}
	}

	t.Run("with AllocatedResources below target", func(t *testing.T) {
		t.Parallel()
		runCase(t, true)
	})
	t.Run("without AllocatedResources when condition predated patch", func(t *testing.T) {
		t.Parallel()
		runCase(t, false)
	})
}

func TestDeployOfflineResizeRetriesConflictOnScaleDownAndCronSuspend(t *testing.T) {
	t.Parallel()
	drv := syntheticSTSDriver{resizeMode: model.ResizeOffline}
	creds := map[string]string{"access_key": "ak", "secret_key": "sk"}
	hash := model.StorageSecretHash(creds)
	app := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{
			Name: "web", Image: "nginx:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}},
		Cron: []model.Cron{{
			Name: "backup", Image: "backup:1", Schedule: "0 * * * *",
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}},
		VolumeSpecs: []model.VolumeSpec{{
			Name: "data", Storage: "synth-std", SizeRaw: "20Gi", SizeBytes: 20 << 30,
		}},
	}

	synthPlan, err := drv.BuildCSIPlan(model.StorageProvider{
		Name: synthProviderName, Version: "v1.0.0", SecretHash: hash, Credentials: creds,
		Backends: []model.StorageBackend{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var synthSTS, synthDS *unstructured.Unstructured
	for _, o := range synthPlan.Objects {
		if o.GetKind() == "StatefulSet" {
			synthSTS = o.DeepCopy()
		} else if o.GetKind() == "DaemonSet" {
			synthDS = o.DeepCopy()
		}
	}

	var mu sync.Mutex
	depPutAttempts := 0
	cjPutAttempts := 0
	pvcPatched := false
	liveBackup := batchv1.CronJob{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "backup", Namespace: "acme-prod-shop", UID: "uid-cj-backup", ResourceVersion: "1",
			Labels: cronLabels(app.Ref(), "backup"),
		},
		Spec: batchv1.CronJobSpec{
			Schedule: "0 * * * *",
			Suspend:  ptr.To(false),
			JobTemplate: batchv1.JobTemplateSpec{
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Volumes: []corev1.Volume{{
								Name:         "data",
								VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
							}},
						},
					},
				},
			},
		},
	}
	existingPVC := corev1.PersistentVolumeClaim{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "acme-prod-shop", UID: "uid-pvc", ResourceVersion: "1", Labels: appLabels(app.Ref())},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: ptr.To("synth-std"),
			VolumeName:       "pv-1",
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
		},
		Status: corev1.PersistentVolumeClaimStatus{Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		write := func(code int, v any) {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(v)
		}
		if r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
			write(201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			return
		}
		if r.Method == http.MethodPut {
			switch r.URL.Path {
			case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
				depPutAttempts++
				if depPutAttempts == 1 {
					write(409, apierrors.NewConflict(schema.GroupResource{Group: "apps", Resource: "deployments"}, "web", nil).Status())
					return
				}
				var dep appsv1.Deployment
				_ = json.NewDecoder(r.Body).Decode(&dep)
				write(200, dep)
				return
			case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/backup":
				var cj batchv1.CronJob
				_ = json.NewDecoder(r.Body).Decode(&cj)
				if cj.Spec.Suspend != nil && *cj.Spec.Suspend {
					cjPutAttempts++
					if cjPutAttempts == 1 {
						write(409, apierrors.NewConflict(schema.GroupResource{Group: "batch", Resource: "cronjobs"}, "backup", nil).Status())
						return
					}
				}
				liveBackup.Spec.Suspend = cj.Spec.Suspend
				write(200, liveBackup)
				return
			}
		}
		if r.Method == http.MethodPatch || r.Method == http.MethodPost {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if m, ok := body["metadata"].(map[string]any); ok {
				if _, hasUID := m["uid"]; !hasUID {
					m["uid"] = "uid-created"
				}
				if _, hasRV := m["resourceVersion"]; !hasRV {
					m["resourceVersion"] = "2"
				}
			}
			if r.URL.Path == "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data" {
				pvcPatched = true
			}
			write(200, body)
			return
		}
		switch r.URL.Path {
		case "/api":
			write(200, metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			write(200, metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
				{Name: "namespaces", Namespaced: false, Kind: "Namespace", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "configmaps", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "secrets", Namespaced: true, Kind: "Secret", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "services", Namespaced: true, Kind: "Service", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim", Verbs: metav1.Verbs{"get", "list", "create", "patch"}},
				{Name: "pods", Namespaced: true, Kind: "Pod", Verbs: metav1.Verbs{"get", "list"}},
			}})
		case "/apis":
			write(200, metav1.APIGroupList{Groups: []metav1.APIGroup{
				{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
				{Name: "batch", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "batch/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "batch/v1", Version: "v1"}},
				{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
				{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
				{Name: "storage.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "storage.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "storage.k8s.io/v1", Version: "v1"}},
			}})
		case "/apis/apps/v1":
			write(200, metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}}})
		case "/apis/batch/v1":
			write(200, metav1.APIResourceList{GroupVersion: "batch/v1", APIResources: []metav1.APIResource{{Name: "cronjobs", Namespaced: true, Kind: "CronJob", Verbs: metav1.Verbs{"get", "list", "create", "patch", "update"}}}})
		case "/apis/networking.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
		case "/apis/rbac.authorization.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "rbac.authorization.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding", Verbs: metav1.Verbs{"get", "list", "create", "patch"}}}})
		case "/apis/storage.k8s.io/v1":
			write(200, metav1.APIResourceList{GroupVersion: "storage.k8s.io/v1", APIResources: []metav1.APIResource{
				{Name: "storageclasses", Namespaced: false, Kind: "StorageClass", Verbs: metav1.Verbs{"get", "list"}},
				{Name: "csidrivers", Namespaced: false, Kind: "CSIDriver", Verbs: metav1.Verbs{"get", "list"}},
			}})
		case "/api/v1/namespaces/acme-prod-shop":
			write(200, corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}, ObjectMeta: metav1.ObjectMeta{Name: "acme-prod-shop", UID: "uid-ns", ResourceVersion: "1", Labels: appLabels(app.Ref())}})
		case "/api/v1/namespaces/acme-prod-shop/configmaps/app-state":
			write(200, corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", UID: "uid-rec", ResourceVersion: "1", Labels: appLabels(app.Ref())}, Data: map[string]string{"objects": "PersistentVolumeClaim/data\nDeployment.apps/web\nCronJob.batch/backup\n"}})
		case "/api/v1/namespaces/acme-prod-shop/configmaps":
			write(200, corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, Items: []corev1.ConfigMap{{ObjectMeta: metav1.ObjectMeta{Name: "app-state", Namespace: "acme-prod-shop", Labels: appLabels(app.Ref())}}}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments":
			dep := appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "1", Generation: 1},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")},
						Spec:       corev1.PodSpec{Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
					},
				},
				Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
			}
			write(200, appsv1.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, Items: []appsv1.Deployment{dep}})
		case "/apis/apps/v1/namespaces/acme-prod-shop/deployments/web":
			write(200, appsv1.Deployment{
				TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web"), UID: "uid-web", ResourceVersion: "2", Generation: 1},
				Spec:       appsv1.DeploymentSpec{Replicas: ptr.To(int32(1)), Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: containerLabels(app.Ref(), "web")}}},
				Status:     appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
			})
		case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs":
			write(200, batchv1.CronJobList{TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJobList"}, Items: []batchv1.CronJob{liveBackup}})
		case "/apis/batch/v1/namespaces/acme-prod-shop/cronjobs/backup":
			cj := liveBackup
			cj.ResourceVersion = "2"
			write(200, cj)
		case "/api/v1/namespaces/acme-prod-shop/pods":
			if pvcPatched {
				write(200, corev1.PodList{Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "web-new", Namespace: "acme-prod-shop", Labels: containerLabels(app.Ref(), "web")},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "web", Ready: true}}},
				}}})
				return
			}
			write(200, corev1.PodList{})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaimList"}, Items: []corev1.PersistentVolumeClaim{existingPVC}})
		case "/api/v1/namespaces/acme-prod-shop/persistentvolumeclaims/data":
			pvc := existingPVC
			if pvcPatched {
				pvc.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("20Gi")
			}
			write(200, pvc)
		case "/apis/apps/v1/namespaces/acme-prod-shop/replicasets":
			write(200, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-shop/statefulsets":
			write(200, appsv1.StatefulSetList{})
		case "/apis/apps/v1/namespaces/acme-prod-shop/daemonsets":
			write(200, appsv1.DaemonSetList{})
		case "/apis/batch/v1/namespaces/acme-prod-shop/jobs":
			write(200, batchv1.JobList{})
		case "/api/v1/namespaces/acme-prod-shop/replicationcontrollers":
			write(200, corev1.ReplicationControllerList{})
		case "/api/v1/namespaces/acme-prod-shop/secrets":
			write(200, corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}})
		case "/api/v1/namespaces/acme-prod-shop/services":
			write(200, corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}})
		case "/apis/networking.k8s.io/v1/namespaces/acme-prod-shop/networkpolicies":
			write(200, networkingv1.NetworkPolicyList{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicyList"}})
		case "/apis/rbac.authorization.k8s.io/v1/namespaces/acme-prod-shop/rolebindings":
			write(200, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBindingList", "items": []any{}})
		case "/apis/storage.k8s.io/v1/volumeattachments":
			write(200, storagev1.VolumeAttachmentList{})
		case "/apis/storage.k8s.io/v1/storageclasses":
			write(200, storagev1.StorageClassList{Items: []storagev1.StorageClass{{
				ObjectMeta: metav1.ObjectMeta{Name: "synth-std", Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName, storageBackendLabel: "synth-std"}},
				Parameters: map[string]string{"tier": "std"},
			}}})
		case "/apis/storage.k8s.io/v1/csidrivers/" + synthCSIDriverName:
			write(200, storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: synthCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/api/v1/namespaces/kube-system/secrets/" + synthSecretName:
			write(200, corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: synthSecretName, Namespace: csiNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}, Annotations: map[string]string{secretHashAnnotation: hash}}, Data: map[string][]byte{"access_key": []byte("ak"), "secret_key": []byte("sk")}})
		case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + storageStateName(synthProviderName):
			write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storageStateName(synthProviderName), Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: synthProviderName}}})
		case "/apis/apps/v1/namespaces/kube-system/statefulsets/" + synthControllerName:
			cp := synthSTS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "readyReplicas": int64(1), "currentRevision": "rev-1", "updateRevision": "rev-1"}
			write(200, cp.Object)
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/" + synthNodeName:
			cp := synthDS.DeepCopy()
			cp.SetGeneration(1)
			cp.Object["status"] = map[string]any{"observedGeneration": int64(1), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)}
			write(200, cp.Object)
		case "/api/v1/namespaces/kube-system/pods":
			write(200, corev1.PodList{})
		case "/api/v1/persistentvolumeclaims":
			write(200, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{existingPVC}})
		case "/api/v1/persistentvolumes":
			write(200, corev1.PersistentVolumeList{})
		default:
			write(404, apierrors.NewNotFound(corev1.Resource("other"), r.URL.Path).Status())
		}
	}))
	t.Cleanup(srv.Close)

	b, err := New(&rest.Config{Host: srv.URL, QPS: 100, Burst: 100, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	b.drivers = []storageDriver{localStorageDriver{}, drv}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a.pollInterval = 5 * time.Millisecond
	a.rollbackBudget = 100 * time.Millisecond

	space, own, err := objectsOf(app)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.plan(t.Context(), app, space, own, b.storageDrivers())
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if err := a.deployPlanned(t.Context(), app, space, own, p, b.storageDrivers(), nil); err != nil {
		t.Fatalf("deployPlanned failed on transient 409 Conflict during scale-down/suspend: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if depPutAttempts != 2 {
		t.Errorf("deployment scale-down PUT attempts = %d, want 2", depPutAttempts)
	}
	if cjPutAttempts != 2 {
		t.Errorf("cronjob suspend PUT attempts = %d, want 2", cjPutAttempts)
	}
}

type optionOverrideSTSDriver struct{ syntheticSTSDriver }

func (d optionOverrideSTSDriver) Spec() model.StorageProviderSpec {
	sp := d.syntheticSTSDriver.Spec()
	sp.Volume.OptionOverrides = []model.VolumeOptionOverride{{
		Option: "tier",
		Value:  "fast",
		Bounds: model.VolumeSizeBounds{DefaultSize: "40Gi", MinUnits: 40, MaxUnits: 4000, UnitRule: model.SizeUnitGiB},
	}}
	return sp
}

func TestDeployVolumesOptionOverridesDefaultSizeAndBounds(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	drv := optionOverrideSTSDriver{}
	b.drivers = []storageDriver{localStorageDriver{}, drv}

	cfg := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{{
			Name:        synthProviderName,
			Version:     "v1.0.0",
			Credentials: map[string]string{"access_key": "ak", "secret_key": "sk"},
			Backends:    []model.StorageBackend{{Name: "synth-fast", Options: map[string]string{"tier": "fast"}}},
		}},
	}
	plan, err := drv.BuildCSIPlan(cfg.Providers[0])
	if err != nil {
		t.Fatal(err)
	}
	makeGenericCSIReadyHook(s, plan)
	if err := b.ReconcileStorage(t.Context(), cfg, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	appDefault := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{
			Name: "web", Image: "nginx:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}},
		VolumeSpecs: []model.VolumeSpec{{
			Name: "data", Storage: "synth-fast",
		}},
	}
	a, err := b.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	resolved, _, err := a.checkClusterVolumes(t.Context(), appDefault, false, b.storageDrivers())
	if err != nil {
		t.Fatalf("checkClusterVolumes(omitted size on 40Gi override backend) failed: %v", err)
	}
	if resolved["data"] != "40Gi" {
		t.Fatalf("resolvedSizes[data] = %q, want 40Gi", resolved["data"])
	}
	_, own, err := objectsOf(appDefault)
	if err != nil {
		t.Fatal(err)
	}
	applyResolvedVolumeSizes(own, resolved)
	var pvcSize string
	for _, o := range own {
		if o.GetKind() == claimKind && o.GetName() == "data" {
			pvcSize, _, _ = unstructured.NestedString(o.Object, "spec", "resources", "requests", "storage")
		}
	}
	if pvcSize != "40Gi" {
		t.Errorf("PVC size after applyResolvedVolumeSizes = %q, want 40Gi", pvcSize)
	}

	appTooSmall := appDefault
	appTooSmall.VolumeSpecs = []model.VolumeSpec{{
		Name: "data", Storage: "synth-fast", SizeRaw: "20Gi", SizeBytes: 20 << 30,
	}}
	if _, _, err := a.checkClusterVolumes(t.Context(), appTooSmall, false, b.storageDrivers()); err == nil {
		t.Error("checkClusterVolumes accepted 20Gi below override MinUnits=40")
	}

	appExactMin := appDefault
	appExactMin.VolumeSpecs = []model.VolumeSpec{{
		Name: "data", Storage: "synth-fast", SizeRaw: "40Gi", SizeBytes: 40 << 30,
	}}
	if _, _, err := a.checkClusterVolumes(t.Context(), appExactMin, false, b.storageDrivers()); err != nil {
		t.Errorf("checkClusterVolumes rejected 40Gi at override MinUnits=40: %v", err)
	}
}
