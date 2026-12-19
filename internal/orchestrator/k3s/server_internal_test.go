package k3s

import (
	"net/netip"
	"strings"
	"testing"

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
		"port: 443",
		"port: 6443",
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
