package k3s

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type rbacGrant struct {
	apiGroup      string
	resource      string
	verb          string
	namespace     string
	resourceNames []string
	source        string
}

func (g rbacGrant) key() string {
	return fmt.Sprintf("(%q, %q, %q, ns=%q)", g.apiGroup, g.resource, g.verb, g.namespace)
}

type parsedVAP struct {
	name             string
	failurePolicy    string
	hasServerMatcher bool
	namespaceScope   string
	rules            []vapResourceRule
	expressions      []string
	variables        map[string]string
}

type vapResourceRule struct {
	apiGroups   []string
	apiVersions []string
	operations  []string
	resources   []string
}

var resourceToKind = map[string]string{
	"namespaces":          "Namespace",
	"deployments":         "Deployment",
	"daemonsets":          "DaemonSet",
	"statefulsets":        "StatefulSet",
	"replicasets":         "ReplicaSet",
	"jobs":                "Job",
	"cronjobs":            "CronJob",
	"pods":                "Pod",
	"clusterrolebindings": "ClusterRoleBinding",
	"rolebindings":        "RoleBinding",
	"apiservices":         "APIService",
	"csidrivers":          "CSIDriver",
	"secrets":             "Secret",
	"configmaps":          "ConfigMap",
	"serviceaccounts":     "ServiceAccount",
	"services":            "Service",
	"clusterissuers":      "ClusterIssuer",
	"storageclasses":      "StorageClass",
	"certificates":        "Certificate",
	"ingressroutes":       "IngressRoute",
	"middlewares":            "Middleware",
	"tlsstores":              "TLSStore",
	"networkpolicies":        "NetworkPolicy",
	"persistentvolumeclaims": "PersistentVolumeClaim",
}

func parseMultiDocYAML(t *testing.T, raw string) []*unstructured.Unstructured {
	t.Helper()
	dec := yaml.NewYAMLOrJSONDecoder(strings.NewReader(raw), 4096)
	var out []*unstructured.Unstructured
	for {
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			if err.Error() == "EOF" {
				break
			}
			t.Fatalf("decoding YAML manifest: %v", err)
		}
		if len(m) == 0 {
			continue
		}
		out = append(out, &unstructured.Unstructured{Object: m})
	}
	return out
}

func isMutatingVerb(verb string) bool {
	switch verb {
	case "get", "list", "watch":
		return false
	default:
		return true
	}
}

func verbToAdmissionOp(verb string) string {
	switch verb {
	case "create":
		return "CREATE"
	case "update", "patch":
		return "UPDATE"
	case "delete":
		return "DELETE"
	default:
		return ""
	}
}

func (v parsedVAP) covers(apiGroup, resource, op, nsScope string) bool {
	switch v.namespaceScope {
	case "":
	case "kube-system":
		if nsScope != "kube-system" {
			return false
		}
	case "moostack-system":
		if nsScope != "moostack-system" {
			return false
		}
	case "moostack-builds":
		if nsScope != "moostack-builds" {
			return false
		}
	case "non-system":
		if nsScope != "<app>" {
			return false
		}
	case "system":
		return false
	}

	for _, r := range v.rules {
		if !slices.Contains(r.apiGroups, apiGroup) && !slices.Contains(r.apiGroups, "*") {
			continue
		}
		if !slices.Contains(r.resources, resource) && !slices.Contains(r.resources, "*") {
			continue
		}
		if slices.Contains(r.operations, op) || slices.Contains(r.operations, "*") {
			return true
		}
	}
	return false
}

func (v parsedVAP) inspectsOldObjectForResource(resource string) bool {
	kind := resourceToKind[resource]
	for _, expr := range v.expressions {
		if strings.HasPrefix(expr, "request.operation != 'DELETE' &&") || expr == "false" {
			return true
		}
	}
	hasTargetObj := strings.Contains(v.variables["targetObj"], "oldObject")
	if hasTargetObj {
		for _, expr := range v.expressions {
			if strings.HasPrefix(expr, "request.operation == 'DELETE' ||") {
				continue
			}
			if kind != "" && strings.Contains(expr, fmt.Sprintf("variables.targetObj.kind != '%s' ||", kind)) {
				idx := strings.Index(expr, fmt.Sprintf("variables.targetObj.kind != '%s' ||", kind))
				tail := expr[idx+len(fmt.Sprintf("variables.targetObj.kind != '%s' ||", kind)):]
				if strings.Contains(tail, "variables.targetObj.") {
					return true
				}
			}
			for varName, varExpr := range v.variables {
				if kind != "" && strings.Contains(varExpr, fmt.Sprintf("variables.targetObj.kind == '%s'", kind)) &&
					strings.Contains(varExpr, "variables.targetObj.metadata.") &&
					strings.Contains(expr, "variables."+varName) {
					return true
				}
			}
		}
		return false
	}

	totalResources := 0
	for _, r := range v.rules {
		totalResources += len(r.resources)
	}
	for _, expr := range v.expressions {
		if strings.HasPrefix(expr, "request.operation == 'DELETE' ||") {
			continue
		}
		if totalResources == 1 && strings.Contains(expr, "oldObject.") {
			return true
		}
		if kind != "" {
			prefix := fmt.Sprintf("oldObject.kind != '%s' ||", kind)
			if idx := strings.Index(expr, prefix); idx >= 0 {
				tail := expr[idx+len(prefix):]
				if strings.Contains(tail, "oldObject.") {
					return true
				}
			}
		}
	}
	return false
}

func subjectMatchesServer(doc *unstructured.Unstructured) bool {
	subjects, _, _ := unstructured.NestedSlice(doc.Object, "subjects")
	for _, rawSub := range subjects {
		sub, _ := rawSub.(map[string]any)
		kind, _, _ := unstructured.NestedString(sub, "kind")
		name, _, _ := unstructured.NestedString(sub, "name")
		ns, _, _ := unstructured.NestedString(sub, "namespace")
		if kind == "ServiceAccount" && name == consoleName && ns == systemNamespace {
			return true
		}
	}
	return false
}

func TestRBACVAPCoverageParity(t *testing.T) {
	raw := permissionObjects(registeredStorageDrivers)
	docs := parseMultiDocYAML(t, raw)
	if len(docs) == 0 {
		t.Fatal("permissionObjects returned zero documents")
	}

	var (
		grants              []rbacGrant
		vaps                = map[string]parsedVAP{}
		vapbs               = map[string]string{}
		roleKinds           = map[string]bool{}
		clusterRolesByName  = map[string]*unstructured.Unstructured{}
		boundClusterRoles   = map[string]bool{}
		boundNamespacedRole = map[string]bool{}
		rolesByKey          = map[string]*unstructured.Unstructured{}
	)

	extractGrants := func(obj *unstructured.Unstructured, nsScope string) {
		rules, _, _ := unstructured.NestedSlice(obj.Object, "rules")
		src := obj.GetKind() + "/" + obj.GetName()
		if obj.GetNamespace() != "" {
			src = obj.GetNamespace() + "/" + src
		}
		for _, rawRule := range rules {
			rule, _ := rawRule.(map[string]any)
			groups, _, _ := unstructured.NestedStringSlice(rule, "apiGroups")
			resources, _, _ := unstructured.NestedStringSlice(rule, "resources")
			verbs, _, _ := unstructured.NestedStringSlice(rule, "verbs")
			resNames, _, _ := unstructured.NestedStringSlice(rule, "resourceNames")
			for _, g := range groups {
				for _, res := range resources {
					for _, verb := range verbs {
						grants = append(grants, rbacGrant{
							apiGroup:      g,
							resource:      res,
							verb:          verb,
							namespace:     nsScope,
							resourceNames: resNames,
							source:        src,
						})
					}
				}
			}
		}
	}

	for _, doc := range docs {
		switch doc.GetKind() {
		case "ClusterRole":
			roleKinds[doc.GetName()] = true
			clusterRolesByName[doc.GetName()] = doc
		case "ClusterRoleBinding":
			if subjectMatchesServer(doc) {
				refKind, _, _ := unstructured.NestedString(doc.Object, "roleRef", "kind")
				refName, _, _ := unstructured.NestedString(doc.Object, "roleRef", "name")
				if refKind == "ClusterRole" {
					boundClusterRoles[refName] = true
				}
			}
		case "Role":
			rolesByKey[doc.GetNamespace()+"/"+doc.GetName()] = doc
		case "RoleBinding":
			if subjectMatchesServer(doc) {
				refKind, _, _ := unstructured.NestedString(doc.Object, "roleRef", "kind")
				refName, _, _ := unstructured.NestedString(doc.Object, "roleRef", "name")
				if refKind == "Role" {
					boundNamespacedRole[doc.GetNamespace()+"/"+refName] = true
				}
			}
		case "ValidatingAdmissionPolicy":
			name := doc.GetName()
			fp, _, _ := unstructured.NestedString(doc.Object, "spec", "failurePolicy")
			mcs, _, _ := unstructured.NestedSlice(doc.Object, "spec", "matchConditions")
			pv := parsedVAP{
				name:          name,
				failurePolicy: fp,
				variables:     map[string]string{},
			}
			for _, rawMC := range mcs {
				mc, _ := rawMC.(map[string]any)
				expr, _, _ := unstructured.NestedString(mc, "expression")
				if strings.Contains(expr, serverServiceAccountUser) {
					pv.hasServerMatcher = true
				}
				switch {
				case strings.Contains(expr, "request.namespace == 'kube-system'"):
					pv.namespaceScope = "kube-system"
				case strings.Contains(expr, "request.namespace == 'moostack-system'"):
					pv.namespaceScope = "moostack-system"
				case strings.Contains(expr, "request.namespace == 'moostack-builds'"):
					pv.namespaceScope = "moostack-builds"
				case strings.Contains(expr, "request.namespace != 'kube-system'") && strings.Contains(expr, "request.namespace != 'moostack-system'"):
					pv.namespaceScope = "non-system"
				case strings.Contains(expr, "request.namespace in ["):
					pv.namespaceScope = "system"
				}
			}
			rrs, _, _ := unstructured.NestedSlice(doc.Object, "spec", "matchConstraints", "resourceRules")
			for _, rawRR := range rrs {
				rr, _ := rawRR.(map[string]any)
				groups, _, _ := unstructured.NestedStringSlice(rr, "apiGroups")
				versions, _, _ := unstructured.NestedStringSlice(rr, "apiVersions")
				ops, _, _ := unstructured.NestedStringSlice(rr, "operations")
				res, _, _ := unstructured.NestedStringSlice(rr, "resources")
				if !slices.Contains(versions, "*") {
					t.Errorf("ValidatingAdmissionPolicy/%s rule %v/%v apiVersions = %v, want [*]", name, groups, res, versions)
				}
				pv.rules = append(pv.rules, vapResourceRule{
					apiGroups:   groups,
					apiVersions: versions,
					operations:  ops,
					resources:   res,
				})
			}
			vars, _, _ := unstructured.NestedSlice(doc.Object, "spec", "variables")
			for _, rawVar := range vars {
				v, _ := rawVar.(map[string]any)
				vName, _, _ := unstructured.NestedString(v, "name")
				expr, _, _ := unstructured.NestedString(v, "expression")
				pv.variables[vName] = expr
			}
			vals, _, _ := unstructured.NestedSlice(doc.Object, "spec", "validations")
			for _, rawVal := range vals {
				v, _ := rawVal.(map[string]any)
				expr, _, _ := unstructured.NestedString(v, "expression")
				pv.expressions = append(pv.expressions, expr)
			}
			vaps[name] = pv
		case "ValidatingAdmissionPolicyBinding":
			pol, _, _ := unstructured.NestedString(doc.Object, "spec", "policyName")
			actions, _, _ := unstructured.NestedStringSlice(doc.Object, "spec", "validationActions")
			if !slices.Contains(actions, "Deny") {
				t.Errorf("ValidatingAdmissionPolicyBinding/%s missing Deny validationAction: %v", doc.GetName(), actions)
			}
			vapbs[doc.GetName()] = pol
		}
	}

	for crName := range boundClusterRoles {
		if doc, ok := clusterRolesByName[crName]; ok {
			extractGrants(doc, "")
		} else {
			t.Errorf("ClusterRoleBinding references missing ClusterRole/%s", crName)
		}
	}
	if appDoc, ok := clusterRolesByName[appManagerClusterRoleName]; ok {
		extractGrants(appDoc, "<app>")
	}
	for roleKey := range boundNamespacedRole {
		if doc, ok := rolesByKey[roleKey]; ok {
			extractGrants(doc, doc.GetNamespace())
		} else {
			t.Errorf("RoleBinding references missing Role %s", roleKey)
		}
	}

	for _, wantRole := range []string{
		appManagerClusterRoleName,
		metricsServerClusterRole,
		metricsServerAggregatedRole,
		"hcloud-csi-controller",
	} {
		if !roleKinds[wantRole] {
			t.Errorf("missing Day-0 static ClusterRole/%s", wantRole)
		}
	}

	wantVAPs := day0VAPNames()
	for _, wantName := range wantVAPs {
		pv, ok := vaps[wantName]
		if !ok {
			t.Errorf("expected Day-0 ValidatingAdmissionPolicy/%s missing from permissionObjects", wantName)
			continue
		}
		if pv.failurePolicy != "Fail" {
			t.Errorf("ValidatingAdmissionPolicy/%s failurePolicy = %q, want Fail", wantName, pv.failurePolicy)
		}
		if !pv.hasServerMatcher {
			t.Errorf("ValidatingAdmissionPolicy/%s missing matchCondition for %s", wantName, serverServiceAccountUser)
		}
		if vapbs[wantName] != wantName {
			t.Errorf("ValidatingAdmissionPolicyBinding/%s missing or points to %q, want %q", wantName, vapbs[wantName], wantName)
		}
	}
	for name := range vaps {
		if !slices.Contains(wantVAPs, name) {
			t.Errorf("ValidatingAdmissionPolicy/%s emitted by permissionObjects but not asserted in day0VAPNames()", name)
		}
	}

	exemptNodeLifecycleGrants := map[string]bool{
		`("", "nodes", "update", ns="")`:        true,
		`("", "nodes", "patch", ns="")`:         true,
		`("", "nodes", "delete", ns="")`:        true,
		`("", "pods/eviction", "create", ns="")`: true,
	}

	appNamespaceScopedResources := map[string]bool{
		"/configmaps":                       true,
		"/secrets":                          true,
		"/services":                         true,
		"/persistentvolumeclaims":           true,
		"/pods/exec":                        true,
		"networking.k8s.io/ingresses":       true,
		"networking.k8s.io/networkpolicies": true,
	}

	for _, g := range grants {
		if g.apiGroup == "*" || g.resource == "*" || g.verb == "*" {
			t.Errorf("wildcard RBAC grant forbidden: %s from %s", g.key(), g.source)
			continue
		}
		if g.verb == "escalate" || g.verb == "impersonate" {
			t.Errorf("privilege escalation verb forbidden: %s from %s", g.key(), g.source)
			continue
		}
		if g.namespace == "" && (g.resource == "secrets" || g.resource == "pods/exec" || g.resource == "pods/ephemeralcontainers") {
			t.Errorf("cluster-wide %s grant forbidden: %s from %s", g.resource, g.key(), g.source)
			continue
		}
		if g.namespace == kubeSystemNamespace && g.resource == "secrets" && (g.verb == "list" || g.verb == "watch" || (g.verb == "get" && len(g.resourceNames) == 0)) {
			t.Errorf("unscoped kube-system secrets read forbidden: %s from %s", g.key(), g.source)
			continue
		}
		if g.namespace == systemNamespace && (g.resource == "secrets" || g.resource == "pods/exec") {
			t.Errorf("moostack-system %s grant forbidden: %s from %s", g.resource, g.key(), g.source)
			continue
		}

		if !isMutatingVerb(g.verb) {
			continue
		}
		if g.apiGroup == "admissionregistration.k8s.io" {
			t.Errorf("server must never mutate admissionregistration.k8s.io: %s from %s", g.key(), g.source)
			continue
		}
		if g.apiGroup == "rbac.authorization.k8s.io" && g.resource == "clusterroles" && g.verb != "bind" {
			t.Errorf("server must never mutate ClusterRoles (only resourceNames-scoped bind): %s from %s", g.key(), g.source)
			continue
		}

		if exemptNodeLifecycleGrants[g.key()] {
			continue
		}

		if g.verb == "bind" {
			if len(g.resourceNames) == 0 {
				t.Errorf("bind grant must specify explicit resourceNames: %s from %s", g.key(), g.source)
				continue
			}
			rbVAP, ok := vaps[vapRBACAndAPIs]
			if !ok {
				t.Errorf("bind grant %s from %s missing %s VAP", g.key(), g.source, vapRBACAndAPIs)
				continue
			}
			joined := strings.Join(rbVAP.expressions, "\n")
			for _, rn := range g.resourceNames {
				if !strings.Contains(joined, "'"+rn+"'") {
					t.Errorf("bind resourceName %q in %s is not allowlisted in %s VAP", rn, g.source, vapRBACAndAPIs)
				}
			}
			continue
		}

		if g.namespace == "<app>" && appNamespaceScopedResources[g.apiGroup+"/"+g.resource] {
			rbVAP, ok := vaps[vapRBACAndAPIs]
			if !ok {
				t.Errorf("missing %s VAP guarding %s", vapRBACAndAPIs, g.key())
				continue
			}
			joined := strings.Join(rbVAP.expressions, "\n")
			if !strings.Contains(joined, "namespaceObject") || !strings.Contains(joined, appLabel) || !strings.Contains(joined, psaEnforceLabel) {
				t.Errorf("%s VAP does not enforce namespaceObject app + PSA labels for %s", vapRBACAndAPIs, g.key())
			}
			if g.resource == "pods/exec" {
				if _, hasExecDeny := vaps[vapNoSystemExec]; !hasExecDeny {
					t.Errorf("missing %s VAP", vapNoSystemExec)
				}
			}
			continue
		}

		if g.namespace == "<app>" && g.verb == "delete" {
			continue
		}

		op := verbToAdmissionOp(g.verb)
		if op == "" {
			t.Errorf("unhandled mutating verb in parity check: %s from %s", g.key(), g.source)
			continue
		}
		matched := false
		matchedOldObject := false
		for _, pv := range vaps {
			if pv.covers(g.apiGroup, g.resource, op, g.namespace) {
				matched = true
				if op != "DELETE" || pv.inspectsOldObjectForResource(g.resource) {
					matchedOldObject = true
					break
				}
			}
		}
		if !matched {
			t.Errorf("RBAC mutating grant %s from %s lacks a matching ValidatingAdmissionPolicy rule", g.key(), g.source)
		} else if op == "DELETE" && !matchedOldObject {
			t.Errorf("RBAC DELETE grant %s from %s has a matching VAP, but that VAP does not inspect oldObject for %s", g.key(), g.source, g.resource)
		}
	}
}

func TestStaticClusterRolesExcludedFromAddonObjectsAndTeardown(t *testing.T) {
	staticRoles := map[string]bool{
		metricsServerClusterRole:    true,
		metricsServerAggregatedRole: true,
		"hcloud-csi-controller":     true,
		appManagerClusterRoleName:   true,
	}

	for _, o := range metricsServerObjects("v0.8.0") {
		if o.GetKind() == "ClusterRole" && staticRoles[o.GetName()] {
			t.Errorf("metricsServerObjects must not manage static Day-0 ClusterRole/%s", o.GetName())
		}
	}

	plan, err := placeholderCSIPlan(hetznerStorageDriver{})
	if err != nil {
		t.Fatalf("placeholderCSIPlan(hetzner): %v", err)
	}
	for _, o := range plan.Objects {
		if o.GetKind() == "ClusterRole" && staticRoles[o.GetName()] {
			t.Errorf("hetzner BuildCSIPlan.Objects must not manage static Day-0 ClusterRole/%s", o.GetName())
		}
	}
	for _, stage := range plan.TeardownStages {
		for _, o := range stage.objs {
			if o.GetKind() == "ClusterRole" && staticRoles[o.GetName()] {
				t.Errorf("hetzner TeardownStages must not delete static Day-0 ClusterRole/%s", o.GetName())
			}
		}
	}
}

func TestBootstrapMissingAssertsEveryDay0VAPAndBinding(t *testing.T) {
	s, b := newFakeClusterServer(t)
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]any{"name": systemNamespace},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": certManagerWebhookName, "namespace": certManagerNamespace},
		"status":     map[string]any{"availableReplicas": int64(1)},
	}})

	missing, err := b.api.bootstrapMissing(t.Context())
	if err != nil {
		t.Fatalf("bootstrapMissing: %v", err)
	}
	for _, wantName := range day0VAPNames() {
		if !slices.Contains(missing, "ValidatingAdmissionPolicy/"+wantName) {
			t.Errorf("bootstrapMissing did not report missing ValidatingAdmissionPolicy/%s (got %v)", wantName, missing)
		}
		if !slices.Contains(missing, "ValidatingAdmissionPolicyBinding/"+wantName) {
			t.Errorf("bootstrapMissing did not report missing ValidatingAdmissionPolicyBinding/%s (got %v)", wantName, missing)
		}
	}

	for _, obj := range permissionObjectList(registeredStorageDrivers) {
		if obj.GetKind() == "ValidatingAdmissionPolicy" || obj.GetKind() == "ValidatingAdmissionPolicyBinding" {
			s.put(obj)
		}
	}
	missingAfter, err := b.api.bootstrapMissing(t.Context())
	if err != nil {
		t.Fatalf("bootstrapMissing after VAPs installed: %v", err)
	}
	for _, m := range missingAfter {
		if strings.HasPrefix(m, "ValidatingAdmissionPolicy") {
			t.Errorf("bootstrapMissing still reported %q after installing all Day-0 VAPs/VAPBs", m)
		}
	}
}

func TestCelStringListEscapesQuotesAndBackslashes(t *testing.T) {
	got := celStringList([]string{`plain`, `it's`, `a\b`, `x\'y`})
	want := `['plain', 'it\'s', 'a\\b', 'x\\\'y']`
	if got != want {
		t.Fatalf("celStringList = %q, want %q", got, want)
	}
}

func TestBootstrapProgressStateStages(t *testing.T) {
	cases := []struct {
		missing []string
		want    string
	}{
		{nil, ""},
		{[]string{systemNamespace + " namespace", "ValidatingAdmissionPolicy/a", "cert-manager webhook", "Traefik IngressRoute CRD"}, "0 of 4 ready: waiting for system namespace"},
		{[]string{"ValidatingAdmissionPolicy/a", "cert-manager webhook", "Traefik IngressRoute CRD"}, "1 of 4 ready: waiting for admission policies"},
		{[]string{"cert-manager webhook", "Traefik IngressRoute CRD"}, "2 of 4 ready: waiting for cert-manager"},
		{[]string{"Traefik IngressRoute CRD"}, "3 of 4 ready: waiting for Traefik"},
	}
	for _, tc := range cases {
		if got := bootstrapProgressState(tc.missing); got != tc.want {
			t.Errorf("bootstrapProgressState(%v) = %q, want %q", tc.missing, got, tc.want)
		}
	}
}

func TestExcludeStaticDay0ClusterRolesPreservesLegacyRecordedRoles(t *testing.T) {
	s, b := newFakeClusterServer(t)
	for _, obj := range permissionObjectList(registeredStorageDrivers) {
		if obj.GetKind() == "ClusterRole" {
			s.put(obj)
		}
	}
	s.put(recordObject(metricsServerRecordSpec(), []objectEntry{
		{gk: schema.GroupKind{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole"}, name: metricsServerClusterRole},
		{gk: schema.GroupKind{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole"}, name: metricsServerAggregatedRole},
	}))
	s.put(storageRecordObject(partHCloudCSI, hetznerProviderName, []objectEntry{
		{gk: schema.GroupKind{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole"}, name: "hcloud-csi-controller"},
	}))

	if err := b.api.disableMetricsServer(t.Context(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("disableMetricsServer: %v", err)
	}
	if err := b.api.disableCSIProvider(t.Context(), hetznerStorageDriver{}, b.storageDrivers(), func() *items { return &items{tell: func(orchestrator.Progress) {}} }); err != nil {
		t.Fatalf("disableCSIProvider: %v", err)
	}
	for _, roleName := range []string{metricsServerClusterRole, metricsServerAggregatedRole, "hcloud-csi-controller"} {
		if s.get(fakeObjKey("rbac.authorization.k8s.io", "clusterroles", "", roleName)) == nil {
			t.Errorf("static Day-0 ClusterRole/%s was deleted during legacy add-on teardown", roleName)
		}
	}
}

func TestWaitAppAccessReadyRetriesTransientErrorsAndPropagates(t *testing.T) {
	writeResp := func(w http.ResponseWriter, code int, body any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(body)
	}
	newAPI := func(t *testing.T, handler http.HandlerFunc) *api {
		t.Helper()
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		a, err := b.connect(t.Context())
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		return a
	}

	t.Run("self retries transient 503 and unpropagated false", func(t *testing.T) {
		var calls atomic.Int32
		a := newAPI(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
				n := calls.Add(1)
				if n == 1 {
					writeResp(w, http.StatusServiceUnavailable, apierrors.NewServiceUnavailable("apiserver warming").Status())
					return
				}
				var req authorizationv1.SelfSubjectAccessReview
				_ = json.NewDecoder(r.Body).Decode(&req)
				req.Status.Allowed = n >= 3
				writeResp(w, http.StatusCreated, req)
				return
			}
			http.NotFound(w, r)
		})
		if err := a.waitSelfAppAccessReady(t.Context(), "acme-prod-web"); err != nil {
			t.Fatalf("waitSelfAppAccessReady: %v", err)
		}
		if calls.Load() < 4 {
			t.Fatalf("expected retries before both checks passed, got %d calls", calls.Load())
		}
	})

	t.Run("server falls back to SelfSubjectAccessReview on Forbidden", func(t *testing.T) {
		var ssarCalls atomic.Int32
		a := newAPI(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/apis/authorization.k8s.io/v1/subjectaccessreviews" {
				writeResp(w, http.StatusForbidden, apierrors.NewForbidden(schema.GroupResource{Group: "authorization.k8s.io", Resource: "subjectaccessreviews"}, "", errors.New("denied")).Status())
				return
			}
			if r.Method == http.MethodPost && r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
				ssarCalls.Add(1)
				var req authorizationv1.SelfSubjectAccessReview
				_ = json.NewDecoder(r.Body).Decode(&req)
				req.Status.Allowed = true
				writeResp(w, http.StatusCreated, req)
				return
			}
			http.NotFound(w, r)
		})
		if err := a.waitServerAppAccessReady(t.Context(), "acme-prod-web"); err != nil {
			t.Fatalf("waitServerAppAccessReady fallback: %v", err)
		}
		if ssarCalls.Load() != 2 {
			t.Fatalf("expected 2 SelfSubjectAccessReview fallback calls, got %d", ssarCalls.Load())
		}
	})

	t.Run("server times out cleanly when RBAC never propagates", func(t *testing.T) {
		a := newAPI(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/apis/authorization.k8s.io/v1/subjectaccessreviews" {
				var req authorizationv1.SubjectAccessReview
				_ = json.NewDecoder(r.Body).Decode(&req)
				req.Status.Allowed = false
				writeResp(w, http.StatusCreated, req)
				return
			}
			http.NotFound(w, r)
		})
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		err := a.waitServerAppAccessReady(ctx, "acme-prod-web")
		if err == nil || (!errors.Is(err, context.DeadlineExceeded) && !strings.Contains(err.Error(), "did not propagate")) {
			t.Fatalf("waitServerAppAccessReady timeout err = %v, want deadline or propagation error", err)
		}
	})
}

func TestReadAppExecAccessIncompleteDetectsDriftedSubjects(t *testing.T) {
	s, b := newFakeClusterServer(t)
	s.put(staticAppManagerClusterRoleObject())
	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "web"}
	ns := namespaceOf(ref)
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata": map[string]any{
			"name": ns,
			"labels": map[string]any{
				managedByLabel:   managedByValue,
				projectLabel:     ref.Project,
				environmentLabel: ref.Environment,
				appLabel:         ref.Name,
			},
		},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "RoleBinding",
		"metadata":   map[string]any{"name": serverAppRoleBindingName, "namespace": ns},
		"roleRef": map[string]any{
			"apiGroup": "rbac.authorization.k8s.io",
			"kind":     "ClusterRole",
			"name":     appManagerClusterRoleName,
		},
		"subjects": []any{map[string]any{
			"kind":      "ServiceAccount",
			"name":      "wrong-account",
			"namespace": systemNamespace,
		}},
	}})

	incomplete, err := b.api.readAppExecAccessIncomplete(t.Context())
	if err != nil {
		t.Fatalf("readAppExecAccessIncomplete: %v", err)
	}
	if !incomplete {
		t.Fatal("readAppExecAccessIncomplete = false for drifted RoleBinding subjects, want true")
	}
}
