package k3s

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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

	objs, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	parsedObjs, err := parse(objs.own)
	if err != nil {
		t.Fatalf("parse: %v", err)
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
		"hetzner-def": {"hcloud-volumes", "10Gi"},
		"uploads":     {"hcloud-volumes", "20Gi"},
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
	hash := model.StorageSecretHash(tok)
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
		case "/apis/storage.k8s.io/v1/storageclasses/hcloud-volumes":
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(storagev1.Resource("storageclasses"), hcloudStorageClass).Status())
				return
			}
			write(200, storagev1.StorageClass{
				ObjectMeta: metav1.ObjectMeta{Name: hcloudStorageClass, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}},
				Parameters: map[string]string{"fsType": "ext4"},
			})
		case "/apis/storage.k8s.io/v1/csidrivers/csi.hetzner.cloud":
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(storagev1.Resource("csidrivers"), hcloudCSIDriverName).Status())
				return
			}
			write(200, storagev1.CSIDriver{
				ObjectMeta: metav1.ObjectMeta{Name: hcloudCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}},
			})
		case "/api/v1/namespaces/kube-system/secrets/" + hcloudSecretName:
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(corev1.Resource("secrets"), hcloudSecretName).Status())
				return
			}
			write(200, corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:        hcloudSecretName,
					Namespace:   hcloudCSINamespace,
					Labels:      map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend},
					Annotations: map[string]string{secretHashAnnotation: hash},
				},
				Data: map[string][]byte{"token": []byte(tok)},
			})
		case "/api/v1/namespaces/kube-system/configmaps/" + hcloudCAConfigMapName:
			write(404, apierrors.NewNotFound(corev1.Resource("configmaps"), hcloudCAConfigMapName).Status())
		case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + hcloudStorageStateName:
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(corev1.Resource("configmaps"), hcloudStorageStateName).Status())
				return
			}
			write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: hcloudStorageStateName, Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}}})
		case "/apis/apps/v1/namespaces/kube-system/deployments/hcloud-csi-controller":
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(appsv1.Resource("deployments"), hcloudControllerName).Status())
				return
			}
			avail := int32(0)
			if s.hetznerReady {
				avail = 1
			}
			write(200, appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: hcloudControllerName, Namespace: hcloudCSINamespace, Generation: 1, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{secretHashAnnotation: hash}},
						Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "hcloud-csi-driver"}}},
					},
				},
				Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: avail, UpdatedReplicas: avail, ReadyReplicas: avail, AvailableReplicas: avail},
			})
		case "/apis/apps/v1/namespaces/kube-system/daemonsets/hcloud-csi-node":
			if !s.hetznerEnabled {
				write(404, apierrors.NewNotFound(appsv1.Resource("daemonsets"), hcloudNodeName).Status())
				return
			}
			ready := int32(0)
			if s.hetznerReady {
				ready = 1
			}
			write(200, appsv1.DaemonSet{
				ObjectMeta: metav1.ObjectMeta{Name: hcloudNodeName, Namespace: hcloudCSINamespace, Generation: 1, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}},
				Status:     appsv1.DaemonSetStatus{ObservedGeneration: 1, DesiredNumberScheduled: 1, UpdatedNumberScheduled: ready, NumberReady: ready},
			})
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
	b, err := New(&rest.Config{Host: srv.URL})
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
		if err == nil || !strings.Contains(err.Error(), "unknown storage backend") {
			t.Fatalf("CheckOnCluster = %v, want unknown storage backend error", err)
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
						Annotations: map[string]string{"volume.beta.kubernetes.io/storage-class": hcloudStorageClass},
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
					StorageClassName: ptr.To("hcloud-volumes"),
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
					StorageClassName: ptr.To("hcloud-volumes"),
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
					StorageClassName: ptr.To("hcloud-volumes"),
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
					Annotations: map[string]string{"volume.beta.kubernetes.io/storage-class": hcloudStorageClass},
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
		hash := model.StorageSecretHash(tok)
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
			case "/apis/storage.k8s.io/v1/storageclasses/hcloud-volumes":
				write(200, storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{Name: hcloudStorageClass, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}},
					Parameters: map[string]string{"fsType": "ext4"},
				})
			case "/apis/storage.k8s.io/v1/csidrivers/csi.hetzner.cloud":
				write(200, storagev1.CSIDriver{
					ObjectMeta: metav1.ObjectMeta{Name: hcloudCSIDriverName, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}},
				})
			case "/api/v1/namespaces/kube-system/secrets/" + hcloudSecretName:
				write(200, corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: hcloudSecretName, Namespace: hcloudCSINamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}, Annotations: map[string]string{secretHashAnnotation: hash}},
					Data:       map[string][]byte{"token": []byte(tok)},
				})
			case "/api/v1/namespaces/kube-system/configmaps/" + hcloudCAConfigMapName:
				write(404, apierrors.NewNotFound(corev1.Resource("configmaps"), hcloudCAConfigMapName).Status())
			case "/api/v1/namespaces/" + systemNamespace + "/configmaps/" + hcloudStorageStateName:
				write(200, corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: hcloudStorageStateName, Namespace: systemNamespace, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}}})
			case "/apis/apps/v1/namespaces/kube-system/deployments/hcloud-csi-controller":
				write(200, appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Name: hcloudControllerName, Namespace: hcloudCSINamespace, Generation: 1, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}},
					Spec: appsv1.DeploymentSpec{
						Replicas: ptr.To(int32(1)),
						Template: corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{secretHashAnnotation: hash}},
							Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "hcloud-csi-driver"}}},
						},
					},
					Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
				})
			case "/apis/apps/v1/namespaces/kube-system/daemonsets/hcloud-csi-node":
				write(200, appsv1.DaemonSet{
					ObjectMeta: metav1.ObjectMeta{Name: hcloudNodeName, Namespace: hcloudCSINamespace, Generation: 1, Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hcloudCSIStorageBackend}},
					Status:     appsv1.DaemonSetStatus{ObservedGeneration: 1, DesiredNumberScheduled: 1, UpdatedNumberScheduled: 1, NumberReady: 1},
				})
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
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		a, err := b.connect(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		space, own, err := parsed(app)
		if err != nil {
			t.Fatal(err)
		}
		p, err := a.plan(t.Context(), app, space, own)
		if err != nil {
			t.Fatalf("plan: %v", err)
		}
		if err := a.deployPlanned(t.Context(), app, space, own, p, func(orchestrator.Progress) {}); err != nil {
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
				StorageClassName: ptr.To(hcloudStorageClass),
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
			},
		}
		gotPVC, gotDeploy := runDeploy(t, existing, makeVolumeApp("hetzner", "20Gi", model.StrategyDefault))
		if gotPVC == nil || gotDeploy == nil {
			t.Fatalf("expected SSA PATCH for both PVC and Deployment; gotPVC=%v gotDeploy=%v", gotPVC != nil, gotDeploy != nil)
		}
		spec, _ := gotPVC["spec"].(map[string]any)
		if spec["storageClassName"] != hcloudStorageClass {
			t.Errorf("SSA PVC storageClassName = %v, want %q", spec["storageClassName"], hcloudStorageClass)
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

func TestDeployRejectsUnknownVolumeBackendBeforeConnecting(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(500)
	}))
	t.Cleanup(srv.Close)
	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	err = b.Deploy(t.Context(), makeVolumeApp("s3", "10Gi", model.StrategyDefault), func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), `unknown storage backend "s3"`) {
		t.Fatalf("Deploy(unknown backend) = %v, want unknown storage backend error", err)
	}
	if hit {
		t.Error("Deploy dialed API server before rejecting unknown storage backend")
	}
}

func TestHetznerVolumesInUseNamespaceFallbackAndStaticPVCIgnored(t *testing.T) {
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
					StorageClassName: ptr.To(hcloudStorageClass),
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "static",
					Namespace:   "acme-prod-shop",
					Labels:      map[string]string{appLabel: "shop"},
					Annotations: map[string]string{"volume.beta.kubernetes.io/storage-class": hcloudStorageClass},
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
	inUse, err := a.hetznerVolumesInUse(t.Context())
	if err != nil {
		t.Fatalf("hetznerVolumesInUse: %v", err)
	}
	want := []string{"acme/prod/shop/uploads"}
	if !slices.Equal(inUse, want) {
		t.Errorf("hetznerVolumesInUse = %v, want %v", inUse, want)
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

	b, err := New(&rest.Config{Host: srv.URL})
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
