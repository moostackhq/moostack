package k3s

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
)

func TestServerObjectsPSAAndLeastPrivilegeRBAC(t *testing.T) {
	objs := consoleObjectList(model.ConsoleSpec{
		Version: "v0.1.0",
		Image:   "ghcr.io/moostackhq/server:v0.1.0",
	}, []netip.Addr{netip.MustParseAddr("10.0.0.10")})

	byKindName := map[string]*unstructured.Unstructured{}
	for _, o := range objs {
		byKindName[o.GetKind()+"/"+o.GetName()] = o
	}

	for _, want := range []string{
		"ServiceAccount/server",
		"PersistentVolumeClaim/server-data",
		"Deployment/server",
		"Service/server",
		"IngressRoute/server",
	} {
		if _, ok := byKindName[want]; !ok {
			t.Errorf("missing expected server object %s", want)
		}
	}

	permByKindName := map[string]*unstructured.Unstructured{}
	for _, o := range permissionObjectList(registeredStorageDrivers) {
		permByKindName[o.GetKind()+"/"+o.GetName()] = o
	}
	for _, want := range []string{
		"ClusterRole/server",
		"ClusterRoleBinding/server",
		"ClusterRole/" + appManagerClusterRoleName,
		"Role/" + serverKubeSystemRoleName,
		"RoleBinding/" + serverKubeSystemRoleName,
		"Role/" + serverSelfRoleName,
		"RoleBinding/" + serverSelfRoleName,
	} {
		if _, ok := permByKindName[want]; !ok {
			t.Errorf("missing expected permission object %s", want)
		}
	}

	cr := permByKindName["ClusterRole/server"]
	rules, _, _ := unstructured.NestedSlice(cr.Object, "rules")
	for _, rawRule := range rules {
		rule, _ := rawRule.(map[string]any)
		resources, _, _ := unstructured.NestedStringSlice(rule, "resources")
		verbs, _, _ := unstructured.NestedStringSlice(rule, "verbs")
		for _, res := range resources {
			if res == "secrets" || res == "pods/exec" || res == "pods/ephemeralcontainers" || res == "*" {
				t.Errorf("ClusterRole/server must not grant %q", res)
			}
		}
		for _, verb := range verbs {
			if verb == "escalate" || verb == "impersonate" || verb == "*" {
				t.Errorf("ClusterRole/server must not grant verb %q", verb)
			}
		}
	}

	pvc := byKindName["PersistentVolumeClaim/server-data"]
	sc, _, _ := unstructured.NestedString(pvc.Object, "spec", "storageClassName")
	if sc != localStorageClass {
		t.Errorf("server-data storageClassName = %q, want %q", sc, localStorageClass)
	}

	dep := byKindName["Deployment/server"]
	seccomp, _, _ := unstructured.NestedString(dep.Object, "spec", "template", "spec", "securityContext", "seccompProfile", "type")
	if seccomp != "RuntimeDefault" {
		t.Errorf("Deployment/server seccompProfile = %q, want RuntimeDefault", seccomp)
	}
	runAsNonRoot, _, _ := unstructured.NestedBool(dep.Object, "spec", "template", "spec", "securityContext", "runAsNonRoot")
	if !runAsNonRoot {
		t.Errorf("Deployment/server runAsNonRoot = false, want true")
	}
	containers, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("Deployment/server containers = %d, want 1", len(containers))
	}
	cMap := containers[0].(map[string]any)
	allowPE, foundPE, _ := unstructured.NestedBool(cMap, "securityContext", "allowPrivilegeEscalation")
	if !foundPE || allowPE {
		t.Errorf("Deployment/server allowPrivilegeEscalation = (%v, found=%v), want false", allowPE, foundPE)
	}
	drops, _, _ := unstructured.NestedStringSlice(cMap, "securityContext", "capabilities", "drop")
	if len(drops) != 1 || drops[0] != "ALL" {
		t.Errorf("Deployment/server capabilities.drop = %v, want [ALL]", drops)
	}
	strategy, _, _ := unstructured.NestedString(dep.Object, "spec", "strategy", "type")
	if strategy != "Recreate" {
		t.Errorf("Deployment/server strategy = %q, want Recreate", strategy)
	}

	ir := byKindName["IngressRoute/server"]
	routes, _, _ := unstructured.NestedSlice(ir.Object, "spec", "routes")
	if len(routes) == 0 {
		t.Fatal("IngressRoute/server has no routes")
	}
	match, _, _ := unstructured.NestedString(routes[0].(map[string]any), "match")
	if !strings.Contains(match, "PathPrefix(`/api/v1/`)") || !strings.Contains(match, "PathPrefix(`/console/`)") {
		t.Errorf("IngressRoute/server match = %q, want both /console/ and /api/v1/", match)
	}
}

func TestSystemObjectsPSARestrictedEgress443AndAppExecRole(t *testing.T) {
	manifest := systemObjects(netip.MustParseAddr("10.0.0.10"))
	for _, want := range []string{
		"pod-security.kubernetes.io/enforce: restricted",
		"name: server",
		"protocol: TCP",
		"port: 6443",
		"- 10.0.0.10/32",
	} {
		if !strings.Contains(manifest, want) {
			t.Errorf("systemObjects missing %q:\n%s", want, manifest)
		}
	}
	perms := permissionObjects(registeredStorageDrivers)
	for _, want := range []string{
		"name: " + appManagerClusterRoleName,
		"kind: ValidatingAdmissionPolicy",
		"kind: ValidatingAdmissionPolicyBinding",
	} {
		if !strings.Contains(perms, want) {
			t.Errorf("permissionObjects missing %q", want)
		}
	}
	np := serverNetworkPolicyObject([]netip.Addr{
		netip.MustParseAddr("203.0.113.10"),
		netip.MustParseAddr("10.0.0.10"),
	}, netip.MustParseAddr("10.0.0.10"))
	egress, _, _ := unstructured.NestedSlice(np.Object, "spec", "egress")
	var cidrs []string
	for _, raw := range egress {
		rule, _ := raw.(map[string]any)
		toList, _, _ := unstructured.NestedSlice(rule, "to")
		for _, rawTo := range toList {
			toMap, _ := rawTo.(map[string]any)
			if cidr, ok, _ := unstructured.NestedString(toMap, "ipBlock", "cidr"); ok {
				cidrs = append(cidrs, cidr)
			}
		}
	}
	joined := strings.Join(cidrs, ",")
	if !strings.Contains(joined, "203.0.113.10/32") || !strings.Contains(joined, "10.0.0.10/32") {
		t.Errorf("serverNetworkPolicyObject cidrs = %v, want both public and private /32", cidrs)
	}
}

func TestAppObjectsPSABaselineAndServerExecRoleBinding(t *testing.T) {
	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "web",
		Containers: []model.Container{{
			Name:     "web",
			Image:    "nginx:1.27",
			Replicas: 1,
		}},
	}
	space, own, err := objectsOf(app, netip.MustParseAddr("10.0.0.10"))
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}
	if got := space.GetLabels()[psaEnforceLabel]; got != "baseline" {
		t.Errorf("app namespace PSA enforce = %q, want baseline", got)
	}
	foundRB := false
	for _, o := range own {
		if o.GetKind() == "RoleBinding" && o.GetName() == serverAppRoleBindingName {
			foundRB = true
			roleName, _, _ := unstructured.NestedString(o.Object, "roleRef", "name")
			if roleName != appManagerClusterRoleName {
				t.Errorf("RoleBinding roleRef.name = %q, want %q", roleName, appManagerClusterRoleName)
			}
		}
	}
	if !foundRB {
		t.Errorf("app objects missing RoleBinding/%s", serverAppRoleBindingName)
	}
}

func TestStorageCredentialsAndServerExternalTCPEgress(t *testing.T) {
	t.Parallel()

	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	creds, err := b.StorageCredentials(ctx, "hetzner")
	if err != nil {
		t.Fatalf("StorageCredentials(absent): %v", err)
	}
	if len(creds) != 0 {
		t.Fatalf("StorageCredentials(absent) = %v, want empty", creds)
	}

	creds, err = b.StorageCredentials(ctx, "local")
	if err != nil || len(creds) != 0 {
		t.Fatalf("StorageCredentials(local) = %v, err=%v; want empty, nil", creds, err)
	}

	if _, err := b.StorageCredentials(ctx, "unknown"); err == nil {
		t.Fatal("StorageCredentials(unknown) succeeded, want error")
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      "hcloud-csi-token",
			"namespace": kubeSystemNamespace,
		},
		"data": map[string]any{
			"token": "Zm9yZWlnbg==",
		},
	}})
	foreignCreds, err := b.StorageCredentials(ctx, "hetzner")
	if err != nil || len(foreignCreds) != 0 {
		t.Fatalf("StorageCredentials(foreign unowned secret) = %v (err=%v), want empty nil", foreignCreds, err)
	}
	s.deleteKey(fakeObjKey("", "secrets", kubeSystemNamespace, hcloudSecretName))

	cfg := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			testHetznerProvider("ext4", "", "", "hcloud-secret-tok", testHCloudCSIVersion),
		},
	}
	if err := b.ReconcileStorage(ctx, cfg, nil); err != nil {
		t.Fatalf("ReconcileStorage: %v", err)
	}
	creds, err = b.StorageCredentials(ctx, "hetzner")
	if err != nil {
		t.Fatalf("StorageCredentials(hetzner): %v", err)
	}
	if creds["token"] != "hcloud-secret-tok" {
		t.Fatalf("StorageCredentials(hetzner) = %v, want token=hcloud-secret-tok", creds)
	}

	np := serverNetworkPolicyObject([]netip.Addr{
		netip.MustParseAddr("203.0.113.10"),
		netip.MustParseAddr("10.0.0.10"),
	}, netip.MustParseAddr("10.0.0.10"), netip.MustParseAddr("10.0.0.11"), netip.MustParseAddr("198.51.100.11"))
	egress, _, _ := unstructured.NestedSlice(np.Object, "spec", "egress")
	var foundExt bool
	for _, raw := range egress {
		rule, _ := raw.(map[string]any)
		toList, _, _ := unstructured.NestedSlice(rule, "to")
		for _, rawTo := range toList {
			toMap, _ := rawTo.(map[string]any)
			cidr, _, _ := unstructured.NestedString(toMap, "ipBlock", "cidr")
			if cidr != "0.0.0.0/0" {
				continue
			}
			foundExt = true
			except, _, _ := unstructured.NestedStringSlice(toMap, "ipBlock", "except")
			for _, wantEx := range []string{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16", "10.0.0.10/32", "203.0.113.10/32", "10.0.0.11/32", "198.51.100.11/32"} {
				if !slices.Contains(except, wantEx) {
					t.Errorf("external egress except %v missing %q", except, wantEx)
				}
			}
			ports, _, _ := unstructured.NestedSlice(rule, "ports")
			if len(ports) != 1 {
				t.Errorf("external egress ports = %v, want single TCP protocol rule", ports)
				continue
			}
			pm, _ := ports[0].(map[string]any)
			if pm["protocol"] != "TCP" {
				t.Errorf("external egress protocol = %v, want TCP", pm["protocol"])
			}
			if _, hasPort := pm["port"]; hasPort {
				t.Errorf("external egress unexpectedly pinned single port: %v", pm)
			}
		}
	}
	if !foundExt {
		t.Fatal("serverNetworkPolicyObject missing 0.0.0.0/0 external TCP egress rule")
	}

	day0 := systemObjects(netip.MustParseAddr("10.0.0.10"), netip.MustParseAddr("203.0.113.10"))
	if !strings.Contains(day0, "- 203.0.113.10/32") || !strings.Contains(day0, "- 10.0.0.10/32") {
		t.Errorf("Day-0 systemObjects missing CP private/public exclusions:\n%s", day0)
	}

	ns := nodeStateOf(corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{
				{Type: corev1.NodeInternalIP, Address: "10.0.0.10"},
				{Type: corev1.NodeExternalIP, Address: "100.64.0.5"},
				{Type: corev1.NodeExternalIP, Address: "10.0.0.99"},
				{Type: corev1.NodeExternalIP, Address: "198.51.100.42"},
			},
		},
	})
	if ns.PublicAddress != "198.51.100.42" {
		t.Errorf("nodeStateOf PublicAddress = %q, want 198.51.100.42", ns.PublicAddress)
	}

	s.put(serverNetworkPolicyObject(
		[]netip.Addr{netip.MustParseAddr("192.0.2.10")},
		netip.MustParseAddr("10.0.0.2"),
		netip.MustParseAddr("10.0.0.2"),
		netip.MustParseAddr("192.0.2.10"),
	))
	apiClient, err := b.connect(ctx)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := apiClient.reconcileServerNetworkPolicyNodes(ctx, []netip.Addr{
		netip.MustParseAddr("10.0.0.2"),
		netip.MustParseAddr("192.0.2.10"),
		netip.MustParseAddr("10.0.0.11"),
		netip.MustParseAddr("198.51.100.11"),
	}); err != nil {
		t.Fatalf("reconcileServerNetworkPolicyNodes: %v", err)
	}
	updatedNP := s.get(fakeObjKey("networking.k8s.io", "networkpolicies", systemNamespace, consoleName))
	if updatedNP == nil {
		t.Fatal("updated server NetworkPolicy missing")
	}
	updEgress, _, _ := unstructured.NestedSlice(updatedNP.Object, "spec", "egress")
	for _, raw := range updEgress {
		rule, _ := raw.(map[string]any)
		toList, _, _ := unstructured.NestedSlice(rule, "to")
		ports, _, _ := unstructured.NestedSlice(rule, "ports")
		has6443 := false
		for _, p := range ports {
			pm, _ := p.(map[string]any)
			if pn, ok := pm["port"].(int64); ok && pn == 6443 {
				has6443 = true
			} else if pf, ok := pm["port"].(float64); ok && int(pf) == 6443 {
				has6443 = true
			}
		}
		for _, rawTo := range toList {
			toMap, _ := rawTo.(map[string]any)
			cidr, _, _ := unstructured.NestedString(toMap, "ipBlock", "cidr")
			if cidr == "10.0.0.2/32" && has6443 {
				t.Fatalf("reconcileServerNetworkPolicyNodes widened registry-only 10.0.0.2/32 to port 6443: %v", updEgress)
			}
			if cidr == "0.0.0.0/0" {
				except, _, _ := unstructured.NestedStringSlice(toMap, "ipBlock", "except")
				for _, wantEx := range []string{"10.0.0.2/32", "192.0.2.10/32", "10.0.0.11/32", "198.51.100.11/32"} {
					if !slices.Contains(except, wantEx) {
						t.Errorf("reconciled external egress except %v missing %q", except, wantEx)
					}
				}
			}
		}
	}

	s.onGet = func(_ *fakeClusterServer, key string, _ *unstructured.Unstructured) (int, any, bool) {
		if key == fakeObjKey("networking.k8s.io", "networkpolicies", systemNamespace, consoleName) {
			return 500, map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "message": "api error", "code": 500}, true
		}
		return 0, nil, false
	}
	if err := apiClient.reconcileServerNetworkPolicyNodes(ctx, nil); err == nil {
		t.Fatal("reconcileServerNetworkPolicyNodes swallowed non-NotFound Get error")
	}
	s.onGet = nil
}
