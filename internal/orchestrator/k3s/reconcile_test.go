package k3s_test

import (
	"context"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

func TestReconcileFeaturesMetricsServerAgainstRealAPIServer(t *testing.T) {
	b, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = b.ReconcileFeatures(ctx, model.ClusterFeatures{MetricsServer: false}, nil)
	})

	apiSvcGVR := schema.GroupVersionResource{Group: "apiregistration.k8s.io", Version: "v1", Resource: "apiservices"}
	keep(t, func(ctx context.Context) error {
		dep, err := admin.AppsV1().Deployments("kube-system").Get(ctx, "metrics-server", metav1.GetOptions{})
		if err == nil && (dep.Status.ObservedGeneration < dep.Generation || dep.Status.AvailableReplicas < 1) {
			dep.Status.ObservedGeneration = dep.Generation
			dep.Status.Replicas = 1
			dep.Status.UpdatedReplicas = 1
			dep.Status.ReadyReplicas = 1
			dep.Status.AvailableReplicas = 1
			_, _ = admin.AppsV1().Deployments("kube-system").UpdateStatus(ctx, dep, metav1.UpdateOptions{})
		}
		return nil
	})

	runEnableUntilAPIServiceWait := func(label string) {
		t.Helper()
		enableCtx, cancelEnable := context.WithCancel(within(t, time.Minute))
		defer cancelEnable()
		depDone := false
		apiWaiting := false
		err := b.ReconcileFeatures(enableCtx, model.ClusterFeatures{
			MetricsServer:        true,
			MetricsServerVersion: testMetricsServerVersion,
			MetricsServerImage:   testMetricsServerImage,
		}, func(p orchestrator.Progress) {
			if p.Step == orchestrator.WaitingForReady && p.Item == "metrics-server" && p.Outcome == orchestrator.Done {
				depDone = true
			}
			if p.Step == orchestrator.WaitingForReady && p.Item == "v1beta1.metrics.k8s.io" && p.Outcome == orchestrator.Waiting {
				apiWaiting = true
			}
			if depDone && apiWaiting {
				cancelEnable()
			}
		})
		if err == nil || !depDone || !apiWaiting {
			t.Fatalf("%s: err=%v depDone=%t apiWaiting=%t", label, err, depDone, apiWaiting)
		}
	}

	runEnableUntilAPIServiceWait("enable")
	runEnableUntilAPIServiceWait("re-enable")

	dep, err := admin.AppsV1().Deployments("kube-system").Get(within(t, time.Minute), "metrics-server", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Deployment/metrics-server: %v", err)
	}
	if dep.Spec.Template.Spec.PriorityClassName != "system-node-critical" {
		t.Errorf("priorityClassName = %q, want system-node-critical", dep.Spec.Template.Spec.PriorityClassName)
	}
	if len(dep.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("containers = %+v, want 1", dep.Spec.Template.Spec.Containers)
	}
	c := dep.Spec.Template.Spec.Containers[0]
	if c.Image != testMetricsServerImage {
		t.Errorf("image = %q, want %s", c.Image, testMetricsServerImage)
	}
	if got := c.Resources.Requests.Memory().String(); got != "70Mi" {
		t.Errorf("memory request = %q, want 70Mi", got)
	}
	if len(c.Resources.Limits) != 0 {
		t.Errorf("limits = %v, want empty", c.Resources.Limits)
	}
	for _, a := range c.Args {
		if strings.Contains(a, "kubelet-insecure-tls") || strings.Contains(a, "kubelet-certificate-authority") {
			t.Errorf("forbidden arg %q", a)
		}
	}
	if _, err := objects.Resource(apiSvcGVR).Get(within(t, time.Minute), "v1beta1.metrics.k8s.io", metav1.GetOptions{}); err != nil {
		t.Fatalf("Get APIService/v1beta1.metrics.k8s.io: %v", err)
	}
	if _, err := admin.CoreV1().ConfigMaps("moostack-system").Get(within(t, time.Minute), "cluster-metrics-server-state", metav1.GetOptions{}); err != nil {
		t.Fatalf("Get ConfigMap/cluster-metrics-server-state: %v", err)
	}

	stWhileUnavailable, err := b.ClusterState(within(t, time.Minute))
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	if stWhileUnavailable.Features.MetricsServer {
		t.Error("ClusterState().Features.MetricsServer = true while APIService is unavailable, want false")
	}

	if err := b.ReconcileFeatures(within(t, time.Minute), model.ClusterFeatures{MetricsServer: false}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileFeatures(disable): %v", err)
	}
	ctx := within(t, time.Minute)
	if _, err := objects.Resource(apiSvcGVR).Get(ctx, "v1beta1.metrics.k8s.io", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("APIService still exists after disable: %v", err)
	}
	if _, err := admin.AppsV1().Deployments("kube-system").Get(ctx, "metrics-server", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("Deployment/metrics-server still exists after disable: %v", err)
	}
	if _, err := admin.CoreV1().Services("kube-system").Get(ctx, "metrics-server", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("Service/metrics-server still exists after disable: %v", err)
	}
	if _, err := admin.CoreV1().ServiceAccounts("kube-system").Get(ctx, "metrics-server", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("ServiceAccount/metrics-server still exists after disable: %v", err)
	}
	if _, err := admin.RbacV1().RoleBindings("kube-system").Get(ctx, "metrics-server-auth-reader", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("RoleBinding/metrics-server-auth-reader still exists after disable: %v", err)
	}
	for _, cr := range []string{"system:aggregated-metrics-reader", "system:metrics-server"} {
		if _, err := admin.RbacV1().ClusterRoles().Get(ctx, cr, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("ClusterRole/%s still exists after disable: %v", cr, err)
		}
	}
	for _, crb := range []string{"metrics-server:system:auth-delegator", "system:metrics-server"} {
		if _, err := admin.RbacV1().ClusterRoleBindings().Get(ctx, crb, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("ClusterRoleBinding/%s still exists after disable: %v", crb, err)
		}
	}
	if _, err := admin.CoreV1().ConfigMaps("moostack-system").Get(ctx, "cluster-metrics-server-state", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("record ConfigMap still exists after disable: %v", err)
	}
	if err := b.ReconcileFeatures(within(t, time.Minute), model.ClusterFeatures{MetricsServer: false}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileFeatures(re-disable): %v", err)
	}
}

func TestReconcileACMEAndClusterStateAgainstRealAPIServer(t *testing.T) {
	b, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	issuerGVR := schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "clusterissuers"}
	certGVR := schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}

	ctx := within(t, time.Minute)
	_ = objects.Resource(issuerGVR).Delete(ctx, "default", metav1.DeleteOptions{})
	_, err = objects.Resource(issuerGVR).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "ClusterIssuer",
		"metadata":   map[string]any{"name": "default"},
		"spec": map[string]any{
			"selfSigned": map[string]any{},
		},
	}}, metav1.CreateOptions{FieldManager: "k3s-deploy"})
	if err != nil {
		t.Fatalf("seed selfSigned ClusterIssuer: %v", err)
	}
	_, err = objects.Resource(certGVR).Namespace("moostack-system").Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "Certificate",
		"metadata":   map[string]any{"name": "console-host", "namespace": "moostack-system"},
		"spec":       map[string]any{"dnsNames": []any{"console.realapi.example.test"}},
	}}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("seed console Certificate: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = objects.Resource(issuerGVR).Delete(cctx, "node-addresses", metav1.DeleteOptions{})
		_ = objects.Resource(certGVR).Namespace("moostack-system").Delete(cctx, "console-host", metav1.DeleteOptions{})
		_ = objects.Resource(issuerGVR).Delete(cctx, "default", metav1.DeleteOptions{})
		_, _ = objects.Resource(issuerGVR).Create(cctx, theIssuer(), metav1.CreateOptions{})
	})

	keep(t, func(ctx context.Context) error {
		for _, name := range []string{"default", "node-addresses"} {
			iss, err := objects.Resource(issuerGVR).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				continue
			}
			conds, _, _ := unstructured.NestedSlice(iss.Object, "status", "conditions")
			already := slices.ContainsFunc(conds, func(c any) bool {
				m, ok := c.(map[string]any)
				if !ok || m["type"] != "Ready" || m["status"] != "True" {
					return false
				}
				seen, ok := m["observedGeneration"].(int64)
				return ok && seen >= iss.GetGeneration()
			})
			if already {
				continue
			}
			_ = unstructured.SetNestedSlice(iss.Object, []any{
				map[string]any{
					"type":               "Ready",
					"status":             "True",
					"observedGeneration": iss.GetGeneration() + 1,
				},
			}, "status", "conditions")
			_, _ = objects.Resource(issuerGVR).Update(ctx, iss, metav1.UpdateOptions{})
		}
		return nil
	})

	pubNodes := []model.Node{{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), PublicAddress: netip.MustParseAddr("192.0.2.10")}}
	want := model.ACMEConfig{
		Email:  "ops@example.test",
		Server: "https://pebble.example.test:14000/dir",
		CA:     "-----BEGIN CERTIFICATE-----\nREALAPI\n-----END CERTIFICATE-----\n",
	}
	if err := b.ReconcileACME(within(t, time.Minute), want, pubNodes, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileACME(selfSigned->custom): %v", err)
	}
	issLive, err := objects.Resource(issuerGVR).Get(within(t, time.Minute), "default", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get ClusterIssuer/default: %v", err)
	}
	if _, hasSelf, _ := unstructured.NestedFieldNoCopy(issLive.Object, "spec", "selfSigned"); hasSelf {
		t.Error("ClusterIssuer/default still has spec.selfSigned after transition")
	}
	st, err := b.ClusterState(within(t, time.Minute))
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	if st.ACME != want {
		t.Errorf("ClusterState().ACME = %+v, want %+v", st.ACME, want)
	}
	if st.Domain != "realapi.example.test" {
		t.Errorf("ClusterState().Domain = %q, want realapi.example.test", st.Domain)
	}
	if !reflect.DeepEqual(st.Storage, []model.StorageState{{Name: "local", Ready: true}}) {
		t.Errorf("ClusterState().Storage = %+v, want [local]", st.Storage)
	}

	if err := b.ReconcileACME(within(t, time.Minute), model.ACMEConfig{}, pubNodes, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileACME(clear): %v", err)
	}
	stCleared, err := b.ClusterState(within(t, time.Minute))
	if err != nil {
		t.Fatalf("ClusterState after clear: %v", err)
	}
	if stCleared.ACME != (model.ACMEConfig{}) {
		t.Errorf("ClusterState().ACME after clear = %+v, want zero ACMEConfig", stCleared.ACME)
	}
}

func TestReconcileStorageHetznerAgainstRealAPIServer(t *testing.T) {
	b, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	nodeName := unique("stnode")
	registers(t, nodeName, "10.0.0.9")
	t.Cleanup(func() {
		_ = admin.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})

	keep(t, func(ctx context.Context) error {
		if err := setPods(ctx, "kube-system", "moostack.dev/storage=hetzner", isReady); err != nil {
			return err
		}
		if pods, err := admin.CoreV1().Pods("kube-system").List(ctx, metav1.ListOptions{LabelSelector: "moostack.dev/storage=hetzner"}); err == nil {
			zero := int64(0)
			for _, p := range pods.Items {
				if p.DeletionTimestamp != nil {
					_ = admin.CoreV1().Pods("kube-system").Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
				}
			}
		}
		return nil
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = b.ReconcileStorage(ctx, model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}},
		}, nil)
	})

	cfg1 := model.StorageConfig{
		Default: "hetzner",
		Backends: []model.StorageBackend{
			{Name: "local"},
			{
				Name:        "hetzner",
				FS:          "ext4",
				Credentials: map[string]string{"token": "hc_real_api_token_1"},
				Version:     testHCloudCSIVersion,
				Images:      testHCloudImages(),
			},
		},
	}
	if err := b.ReconcileStorage(within(t, time.Minute), cfg1, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileStorage(enable): %v", err)
	}
	if err := b.ReconcileStorage(within(t, time.Minute), cfg1, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileStorage(idempotent): %v", err)
	}

	sc, err := admin.StorageV1().StorageClasses().Get(within(t, time.Minute), "hcloud-volumes", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get StorageClass/hcloud-volumes: %v", err)
	}
	if _, hasDefault := sc.Annotations["storageclass.kubernetes.io/is-default-class"]; hasDefault {
		t.Errorf("StorageClass/hcloud-volumes set is-default-class: %v", sc.Annotations)
	}
	if sc.Parameters["fsType"] != "ext4" {
		t.Errorf("fsType = %q, want ext4", sc.Parameters["fsType"])
	}

	cfg2 := model.StorageConfig{
		Default: "hetzner",
		Backends: []model.StorageBackend{
			{Name: "local"},
			{
				Name:        "hetzner",
				FS:          "xfs",
				Credentials: map[string]string{"token": "hc_real_api_token_2"},
				Version:     testHCloudCSIVersion,
				Images:      testHCloudImages(),
			},
		},
	}
	if err := b.ReconcileStorage(within(t, time.Minute), cfg2, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileStorage(xfs+rotate): %v", err)
	}
	sc2, err := admin.StorageV1().StorageClasses().Get(within(t, time.Minute), "hcloud-volumes", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get StorageClass/hcloud-volumes after xfs update: %v", err)
	}
	if sc2.UID == sc.UID || sc2.Parameters["fsType"] != "xfs" {
		t.Errorf("StorageClass not replaced cleanly: oldUID=%s newUID=%s fsType=%q", sc.UID, sc2.UID, sc2.Parameters["fsType"])
	}

	st, err := b.ClusterState(within(t, time.Minute))
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(x model.StorageState) bool { return x.Name == "hetzner" })
	if hi < 0 || !st.Storage[hi].Ready || st.Storage[hi].FS != "xfs" || st.Storage[hi].SecretHash != model.StorageSecretHash("hc_real_api_token_2") {
		t.Fatalf("ClusterState hetzner = %+v", st.Storage)
	}

	nsName := unique("stguard")
	if _, err := admin.CoreV1().Namespaces().Create(within(t, time.Minute), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = admin.CoreV1().Namespaces().Delete(context.Background(), nsName, metav1.DeleteOptions{})
	})
	scName := "hcloud-volumes"
	if _, err := admin.CoreV1().PersistentVolumeClaims(nsName).Create(within(t, time.Minute), &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "uploads",
			Labels: map[string]string{
				"moostack.dev/project":     "acme",
				"moostack.dev/environment": "prod",
				"moostack.dev/app":         "web",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	if err := b.ReconcileStorage(within(t, time.Minute), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), "acme/prod/web/uploads") {
		t.Fatalf("disable while PVC in use = %v, want acme/prod/web/uploads refusal", err)
	}

	if err := admin.CoreV1().PersistentVolumeClaims(nsName).Delete(within(t, time.Minute), "uploads", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		_, gerr := admin.CoreV1().PersistentVolumeClaims(nsName).Get(within(t, time.Minute), "uploads", metav1.GetOptions{})
		if apierrors.IsNotFound(gerr) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("PVC uploads still present after delete: %v", gerr)
		}
	}
	ctx := within(t, time.Minute)
	if _, err := admin.CoreV1().Secrets("kube-system").Get(ctx, "hcloud-csi-token", metav1.GetOptions{}); err != nil {
		t.Fatalf("Secret/hcloud-csi-token missing before disable: %v", err)
	}
	if _, err := admin.CoreV1().ConfigMaps("moostack-system").Get(ctx, "cluster-storage-hetzner-state", metav1.GetOptions{}); err != nil {
		t.Fatalf("ConfigMap/cluster-storage-hetzner-state missing before disable: %v", err)
	}
	if err := b.ReconcileStorage(within(t, time.Minute), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileStorage(disable): %v", err)
	}
	if _, err := admin.StorageV1().StorageClasses().Get(ctx, "hcloud-volumes", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("StorageClass/hcloud-volumes still exists: %v", err)
	}
	if _, err := admin.CoreV1().Secrets("kube-system").Get(ctx, "hcloud-csi-token", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("Secret/hcloud-csi-token still exists: %v", err)
	}
	if _, err := admin.CoreV1().ConfigMaps("moostack-system").Get(ctx, "cluster-storage-hetzner-state", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("storage record ConfigMap still exists: %v", err)
	}
}

func TestPVCExplicitStorageClassAndOnlineResizeAgainstRealAPIServer(t *testing.T) {
	b, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	ctx := within(t, 2*time.Minute)
	appName := unique("volssa")
	nsName := "acme-prod-" + appName

	if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: nsName,
			Labels: map[string]string{
				"moostack.dev/project":     "acme",
				"moostack.dev/environment": "prod",
				"moostack.dev/app":         appName,
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = admin.CoreV1().Namespaces().Delete(cctx, nsName, metav1.DeleteOptions{})
	})

	if _, err := admin.CoreV1().PersistentVolumeClaims(nsName).Create(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "data",
			Labels: map[string]string{"moostack.dev/app": appName},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	localApp := model.App{
		Project: "acme", Environment: "prod", Name: appName,
		Containers: []model.Container{{
			Name: "web", Image: "nginx:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		}},
		VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30}},
	}
	if err := b.CheckOnCluster(ctx, localApp); err != nil {
		t.Fatalf("CheckOnCluster(defaulted local PVC): %v", err)
	}

	nodeName := unique("vsnode")
	registers(t, nodeName, "10.0.0.19")
	t.Cleanup(func() {
		_ = admin.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
	})
	keep(t, func(ctx context.Context) error {
		return setPods(ctx, "kube-system", "moostack.dev/storage=hetzner", isReady)
	})
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = admin.CoreV1().PersistentVolumeClaims(nsName).Delete(cctx, "hcdata", metav1.DeleteOptions{})
		_ = b.ReconcileStorage(cctx, model.StorageConfig{Default: "local", Backends: []model.StorageBackend{{Name: "local"}}}, nil)
	})

	if err := b.ReconcileStorage(ctx, model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{
			{Name: "local"},
			{Name: "hetzner", FS: "ext4", Credentials: map[string]string{"token": "hc_real_resize_token"}, Version: testHCloudCSIVersion, Images: testHCloudImages()},
		},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("ReconcileStorage(enable hetzner): %v", err)
	}

	scName := "hcloud-volumes"
	if _, err := admin.CoreV1().PersistentVolumeClaims(nsName).Create(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "hcdata",
			Labels: map[string]string{"moostack.dev/app": appName},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	apps, err := b.Apps(ctx)
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	idx := slices.IndexFunc(apps, func(a model.AppState) bool { return a.Name == appName })
	if idx < 0 || len(apps[idx].VolumeSpecs) != 2 {
		t.Fatalf("Apps[%s].VolumeSpecs = %+v, want 2 volumes", appName, apps)
	}

	hcGrow := model.App{
		Project: "acme", Environment: "prod", Name: appName,
		Containers: []model.Container{{
			Name: "web", Image: "nginx:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "hcdata", Path: "/hcdata"}},
		}},
		VolumeSpecs: []model.VolumeSpec{{Name: "hcdata", Storage: "hetzner", SizeRaw: "20Gi", SizeBytes: 20 << 30}},
	}
	if err := b.CheckOnCluster(ctx, hcGrow); err != nil {
		t.Fatalf("CheckOnCluster(hetzner 10Gi -> 20Gi): %v", err)
	}
	hcShrink := hcGrow
	hcShrink.VolumeSpecs = []model.VolumeSpec{{Name: "hcdata", Storage: "hetzner", SizeRaw: "10G", SizeBytes: 10_000_000_000}}
	if err := b.CheckOnCluster(ctx, hcShrink); err == nil {
		t.Error("CheckOnCluster accepted hetzner shrink 10Gi -> 10G")
	}
}
