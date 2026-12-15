package k3s_test

import (
	"context"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
		err := b.ReconcileFeatures(enableCtx, model.ClusterFeatures{MetricsServer: true}, func(p orchestrator.Progress) {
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
	if c.Image != "registry.k8s.io/metrics-server/metrics-server:v0.9.0" {
		t.Errorf("image = %q, want registry.k8s.io/metrics-server/metrics-server:v0.9.0", c.Image)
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
	if _, err := admin.CoreV1().ConfigMaps("kube-system").Get(within(t, time.Minute), "moostack-metrics-server.objects", metav1.GetOptions{}); err != nil {
		t.Fatalf("Get ConfigMap/moostack-metrics-server.objects: %v", err)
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
	if _, err := admin.CoreV1().ConfigMaps("kube-system").Get(ctx, "moostack-metrics-server.objects", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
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
	_ = objects.Resource(issuerGVR).Delete(ctx, "moostack", metav1.DeleteOptions{})
	_, err = objects.Resource(issuerGVR).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "ClusterIssuer",
		"metadata":   map[string]any{"name": "moostack"},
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
		"metadata":   map[string]any{"name": "moostack-console-host", "namespace": "moostack-system"},
		"spec":       map[string]any{"dnsNames": []any{"console.realapi.example.test"}},
	}}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("seed console Certificate: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = objects.Resource(issuerGVR).Delete(cctx, "moostack-addresses", metav1.DeleteOptions{})
		_ = objects.Resource(certGVR).Namespace("moostack-system").Delete(cctx, "moostack-console-host", metav1.DeleteOptions{})
		_ = objects.Resource(issuerGVR).Delete(cctx, "moostack", metav1.DeleteOptions{})
		_, _ = objects.Resource(issuerGVR).Create(cctx, theIssuer(), metav1.CreateOptions{})
	})

	keep(t, func(ctx context.Context) error {
		for _, name := range []string{"moostack", "moostack-addresses"} {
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
	issLive, err := objects.Resource(issuerGVR).Get(within(t, time.Minute), "moostack", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get ClusterIssuer/moostack: %v", err)
	}
	if _, hasSelf, _ := unstructured.NestedFieldNoCopy(issLive.Object, "spec", "selfSigned"); hasSelf {
		t.Error("ClusterIssuer/moostack still has spec.selfSigned after transition")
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
