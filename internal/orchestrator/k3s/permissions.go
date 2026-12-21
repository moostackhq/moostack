package k3s

import (
	"fmt"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	vapNamespaces          = "moostack-server-namespaces"
	vapKubeSystemWorkloads = "moostack-server-kube-system-workloads"
	vapSelfUpgrade         = "moostack-server-self-upgrade"
	vapRBACAndAPIs         = "moostack-server-rbac-and-apis"
	vapKubeSystemObjects   = "moostack-server-kube-system-objects"
	vapClusterObjects      = "moostack-server-cluster-objects"
	vapSystemObjects       = "moostack-server-system-objects"
	vapNoSystemExec        = "moostack-server-no-system-exec"
	vapAppWorkloads        = "moostack-server-app-workloads"
	vapBuildWorkloads      = "moostack-server-build-workloads"
)

func day0VAPNames() []string {
	return []string{
		vapNamespaces,
		vapKubeSystemWorkloads,
		vapSelfUpgrade,
		vapRBACAndAPIs,
		vapKubeSystemObjects,
		vapClusterObjects,
		vapSystemObjects,
		vapNoSystemExec,
		vapAppWorkloads,
		vapBuildWorkloads,
	}
}

func collectStorageDay0Permissions(drivers []storageDriver) []storageDay0Permissions {
	if len(drivers) == 0 {
		drivers = registeredStorageDrivers
	}
	var out []storageDay0Permissions
	for _, d := range drivers {
		if p, ok := d.(storageDay0PermissionProvider); ok {
			out = append(out, p.Day0Permissions())
		}
	}
	return out
}

func isStaticDay0ClusterRole(entry objectEntry, drivers []storageDriver) bool {
	if entry.namespace != "" || !entry.isKind("rbac.authorization.k8s.io", "ClusterRole") {
		return false
	}
	switch entry.name {
	case appManagerClusterRoleName, appExecClusterRoleName, metricsServerClusterRole, metricsServerAggregatedRole:
		return true
	}
	for _, p := range collectStorageDay0Permissions(drivers) {
		for _, cr := range p.staticClusterRoles {
			if cr.GetName() == entry.name {
				return true
			}
		}
	}
	return false
}

func celStringList(items []string) string {
	quoted := make([]string, len(items))
	for i, s := range items {
		escaped := strings.ReplaceAll(s, `\`, `\\`)
		escaped = strings.ReplaceAll(escaped, `'`, `\'`)
		quoted[i] = "'" + escaped + "'"
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

func staticAppManagerClusterRoleObject() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRole",
		"metadata": map[string]any{
			"name":   appManagerClusterRoleName,
			"labels": systemLabels(partSystem),
		},
		"rules": []any{
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"configmaps", "secrets", "services", "persistentvolumeclaims", "pods"},
				"verbs":     []any{"get", "list", "watch", "create", "update", "patch", "delete"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"pods/log"},
				"verbs":     []any{"get"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"pods/exec"},
				"verbs":     []any{"create", "get"},
			},
			map[string]any{
				"apiGroups": []any{"apps"},
				"resources": []any{"deployments", "replicasets", "statefulsets"},
				"verbs":     []any{"get", "list", "watch", "create", "update", "patch", "delete"},
			},
			map[string]any{
				"apiGroups": []any{"batch"},
				"resources": []any{"cronjobs", "jobs"},
				"verbs":     []any{"get", "list", "watch", "create", "update", "patch", "delete"},
			},
			map[string]any{
				"apiGroups": []any{"networking.k8s.io"},
				"resources": []any{"ingresses", "networkpolicies"},
				"verbs":     []any{"get", "list", "watch", "create", "update", "patch", "delete"},
			},
		},
	}}
}

func staticMetricsClusterRoleObjects() []*unstructured.Unstructured {
	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRole",
			"metadata": map[string]any{
				"name":   metricsServerAggregatedRole,
				"labels": staticMetricsServerAggregatedRoleLabels(),
			},
			"rules": []any{
				map[string]any{
					"apiGroups": []any{"metrics.k8s.io"},
					"resources": []any{"pods", "nodes"},
					"verbs":     []any{"get", "list", "watch"},
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRole",
			"metadata": map[string]any{
				"name":   metricsServerClusterRole,
				"labels": systemLabels(partSystem),
			},
			"rules": []any{
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"nodes/metrics"},
					"verbs":     []any{"get"},
				},
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"pods", "nodes"},
					"verbs":     []any{"get", "list", "watch"},
				},
			},
		}},
	}
}

func serverClusterRoleObject(perms []storageDay0Permissions) *unstructured.Unstructured {
	bindNames := []string{
		appManagerClusterRoleName,
		metricsServerClusterRole,
		systemAuthDelegatorRole,
	}
	readRoleNames := []string{
		appManagerClusterRoleName,
		metricsServerClusterRole,
		metricsServerAggregatedRole,
	}
	for _, p := range perms {
		bindNames = append(bindNames, p.bindClusterRoleNames...)
		for _, cr := range p.staticClusterRoles {
			readRoleNames = append(readRoleNames, cr.GetName())
		}
	}
	slices.Sort(bindNames)
	bindNames = slices.Compact(bindNames)
	slices.Sort(readRoleNames)
	readRoleNames = slices.Compact(readRoleNames)

	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRole",
		"metadata": map[string]any{
			"name":   consoleName,
			"labels": systemLabels(partSystem),
		},
		"rules": []any{
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"namespaces", "nodes", "pods", "pods/log", "replicationcontrollers", "configmaps", "services", "persistentvolumes", "persistentvolumeclaims", "events"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"apps"},
				"resources": []any{"deployments", "replicasets", "statefulsets", "daemonsets"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"batch"},
				"resources": []any{"cronjobs", "jobs"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"networking.k8s.io"},
				"resources": []any{"ingresses", "networkpolicies"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"storage.k8s.io"},
				"resources": []any{"storageclasses", "csidrivers", "volumeattachments"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"cert-manager.io"},
				"resources": []any{"clusterissuers", "certificates"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"traefik.io"},
				"resources": []any{"ingressroutes", "middlewares", "tlsstores"},
				"verbs":     []any{"get", "list", "watch"},
			},
			map[string]any{
				"apiGroups": []any{"admissionregistration.k8s.io"},
				"resources": []any{"validatingadmissionpolicies", "validatingadmissionpolicybindings"},
				"verbs":     []any{"get", "list"},
			},
			map[string]any{
				"apiGroups":     []any{"rbac.authorization.k8s.io"},
				"resources":     []any{"clusterroles"},
				"resourceNames": stringSlice(readRoleNames),
				"verbs":         []any{"get"},
			},
			map[string]any{
				"apiGroups": []any{"cert-manager.io"},
				"resources": []any{"clusterissuers"},
				"verbs":     []any{"create", "update", "patch", "delete"},
			},
			map[string]any{
				"apiGroups": []any{"apiregistration.k8s.io"},
				"resources": []any{"apiservices"},
				"verbs":     []any{"get", "list", "watch", "create", "update", "patch", "delete"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"namespaces"},
				"verbs":     []any{"create", "update", "patch", "delete"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"nodes"},
				"verbs":     []any{"update", "patch", "delete"},
			},
			map[string]any{
				"apiGroups": []any{""},
				"resources": []any{"pods/eviction"},
				"verbs":     []any{"create"},
			},
			map[string]any{
				"apiGroups": []any{"storage.k8s.io"},
				"resources": []any{"storageclasses", "csidrivers"},
				"verbs":     []any{"create", "update", "patch", "delete"},
			},
			map[string]any{
				"apiGroups":     []any{"rbac.authorization.k8s.io"},
				"resources":     []any{"clusterroles"},
				"resourceNames": stringSlice(bindNames),
				"verbs":         []any{"bind"},
			},
			map[string]any{
				"apiGroups": []any{"rbac.authorization.k8s.io"},
				"resources": []any{"clusterrolebindings", "rolebindings"},
				"verbs":     []any{"get", "list", "create", "update", "patch", "delete"},
			},
		},
	}}
}

func serverClusterRoleBindingObject() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1",
		"kind":       "ClusterRoleBinding",
		"metadata": map[string]any{
			"name":   consoleName,
			"labels": systemLabels(partSystem),
		},
		"roleRef": map[string]any{
			"apiGroup": "rbac.authorization.k8s.io",
			"kind":     "ClusterRole",
			"name":     consoleName,
		},
		"subjects": []any{
			map[string]any{
				"kind":      "ServiceAccount",
				"name":      consoleName,
				"namespace": systemNamespace,
			},
		},
	}}
}

func serverKubeSystemRBACObjects(perms []storageDay0Permissions) []*unstructured.Unstructured {
	var secretNames []string
	for _, p := range perms {
		secretNames = append(secretNames, p.kubeSystemSecretNames...)
	}
	slices.Sort(secretNames)
	secretNames = slices.Compact(secretNames)

	rules := []any{
		map[string]any{
			"apiGroups": []any{"apps"},
			"resources": []any{"daemonsets", "deployments"},
			"verbs":     []any{"get", "create", "update", "patch", "delete"},
		},
		map[string]any{
			"apiGroups": []any{""},
			"resources": []any{"serviceaccounts", "services", "configmaps"},
			"verbs":     []any{"get", "create", "update", "patch", "delete"},
		},
	}
	if len(secretNames) > 0 {
		rules = append(rules, map[string]any{
			"apiGroups":     []any{""},
			"resources":     []any{"secrets"},
			"resourceNames": stringSlice(secretNames),
			"verbs":         []any{"get", "update", "patch", "delete"},
		})
	}
	rules = append(rules,
		map[string]any{
			"apiGroups": []any{""},
			"resources": []any{"secrets"},
			"verbs":     []any{"create", "delete"},
		},
		map[string]any{
			"apiGroups":     []any{"rbac.authorization.k8s.io"},
			"resources":     []any{"roles"},
			"resourceNames": []any{extensionAPIServerAuthReader},
			"verbs":         []any{"bind"},
		},
	)

	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "Role",
			"metadata": map[string]any{
				"name":      serverKubeSystemRoleName,
				"namespace": kubeSystemNamespace,
				"labels":    systemLabels(partSystem),
			},
			"rules": rules,
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "RoleBinding",
			"metadata": map[string]any{
				"name":      serverKubeSystemRoleName,
				"namespace": kubeSystemNamespace,
				"labels":    systemLabels(partSystem),
			},
			"roleRef": map[string]any{
				"apiGroup": "rbac.authorization.k8s.io",
				"kind":     "Role",
				"name":     serverKubeSystemRoleName,
			},
			"subjects": []any{
				map[string]any{
					"kind":      "ServiceAccount",
					"name":      consoleName,
					"namespace": systemNamespace,
				},
			},
		}},
	}
}

func serverSelfRBACObjects() []*unstructured.Unstructured {
	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "Role",
			"metadata": map[string]any{
				"name":      serverSelfRoleName,
				"namespace": systemNamespace,
				"labels":    systemLabels(partSystem),
			},
			"rules": []any{
				map[string]any{
					"apiGroups":     []any{"apps"},
					"resources":     []any{"deployments"},
					"resourceNames": []any{consoleName},
					"verbs":         []any{"get", "update", "patch"},
				},
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"configmaps"},
					"verbs":     []any{"get", "list", "create", "update", "patch", "delete"},
				},
				map[string]any{
					"apiGroups": []any{"cert-manager.io"},
					"resources": []any{"certificates"},
					"verbs":     []any{"get", "list", "create", "update", "patch", "delete"},
				},
				map[string]any{
					"apiGroups": []any{"traefik.io"},
					"resources": []any{"ingressroutes", "middlewares", "tlsstores"},
					"verbs":     []any{"get", "list", "create", "update", "patch", "delete"},
				},
				map[string]any{
					"apiGroups":     []any{"networking.k8s.io"},
					"resources":     []any{"networkpolicies"},
					"resourceNames": []any{consoleName},
					"verbs":         []any{"update", "patch"},
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "RoleBinding",
			"metadata": map[string]any{
				"name":      serverSelfRoleName,
				"namespace": systemNamespace,
				"labels":    systemLabels(partSystem),
			},
			"roleRef": map[string]any{
				"apiGroup": "rbac.authorization.k8s.io",
				"kind":     "Role",
				"name":     serverSelfRoleName,
			},
			"subjects": []any{
				map[string]any{
					"kind":      "ServiceAccount",
					"name":      consoleName,
					"namespace": systemNamespace,
				},
			},
		}},
	}
}

func serverBuildsRBACObjects() []*unstructured.Unstructured {
	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "Role",
			"metadata": map[string]any{
				"name":      serverBuildsRoleName,
				"namespace": buildsNamespace,
				"labels":    systemLabels(partBuilds),
			},
			"rules": []any{
				map[string]any{
					"apiGroups": []any{"batch"},
					"resources": []any{"jobs"},
					"verbs":     []any{"get", "list", "watch", "create", "delete"},
				},
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"pods"},
					"verbs":     []any{"get", "list", "watch"},
				},
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"pods/log"},
					"verbs":     []any{"get"},
				},
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"configmaps"},
					"verbs":     []any{"get", "create", "update", "patch", "delete"},
				},
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"secrets"},
					"verbs":     []any{"create", "delete"},
				},
				map[string]any{
					"apiGroups": []any{""},
					"resources": []any{"persistentvolumeclaims"},
					"verbs":     []any{"get", "create", "delete"},
				},
				map[string]any{
					"apiGroups":     []any{"networking.k8s.io"},
					"resources":     []any{"networkpolicies"},
					"resourceNames": []any{buildNetworkPolicyName},
					"verbs":         []any{"get", "update", "patch"},
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "RoleBinding",
			"metadata": map[string]any{
				"name":      serverBuildsRoleName,
				"namespace": buildsNamespace,
				"labels":    systemLabels(partBuilds),
			},
			"roleRef": map[string]any{
				"apiGroup": "rbac.authorization.k8s.io",
				"kind":     "Role",
				"name":     serverBuildsRoleName,
			},
			"subjects": []any{
				map[string]any{
					"kind":      "ServiceAccount",
					"name":      consoleName,
					"namespace": systemNamespace,
				},
			},
		}},
	}
}

func vapPair(name string, matchConditions, resourceRules, variables, validations []any) []*unstructured.Unstructured {
	spec := map[string]any{
		"failurePolicy":   "Fail",
		"matchConditions": matchConditions,
		"matchConstraints": map[string]any{
			"resourceRules": resourceRules,
		},
		"validations": validations,
	}
	if len(variables) > 0 {
		spec["variables"] = variables
	}
	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "admissionregistration.k8s.io/v1",
			"kind":       "ValidatingAdmissionPolicy",
			"metadata": map[string]any{
				"name":   name,
				"labels": systemLabels(partSystem),
			},
			"spec": spec,
		}},
		{Object: map[string]any{
			"apiVersion": "admissionregistration.k8s.io/v1",
			"kind":       "ValidatingAdmissionPolicyBinding",
			"metadata": map[string]any{
				"name":   name,
				"labels": systemLabels(partSystem),
			},
			"spec": map[string]any{
				"policyName":        name,
				"validationActions": []any{"Deny"},
			},
		}},
	}
}

func serverMatchCondition() map[string]any {
	return map[string]any{
		"name":       "only-moostack-server",
		"expression": fmt.Sprintf("request.userInfo.username == '%s'", serverServiceAccountUser),
	}
}

func vapObjects(perms []storageDay0Permissions) []*unstructured.Unstructured {
	var out []*unstructured.Unstructured
	reservedNS := celStringList([]string{defaultNamespace, kubeSystemNamespace, "kube-public", "kube-node-lease", certManagerNamespace, systemNamespace, buildsNamespace})

	out = append(out, vapPair(
		vapNamespaces,
		[]any{serverMatchCondition()},
		[]any{
			map[string]any{
				"apiGroups":   []any{""},
				"apiVersions": []any{"*"},
				"operations":  []any{"CREATE", "UPDATE", "DELETE"},
				"resources":   []any{"namespaces"},
			},
		},
		nil,
		[]any{
			map[string]any{
				"expression": fmt.Sprintf("request.operation == 'DELETE' || (!(object.metadata.name in %s) && !object.metadata.name.startsWith('kube-') && !object.metadata.name.startsWith('%s-') && !object.metadata.name.startsWith('%s-'))", reservedNS, systemNamespace, buildsNamespace),
				"message":    "moostack server cannot create or modify reserved system namespaces",
			},
			map[string]any{
				"expression": fmt.Sprintf("request.operation == 'DELETE' || (has(object.metadata.labels) && ('%s' in object.metadata.labels) && (object.metadata.labels['%s'] in ['baseline', 'restricted']))", psaEnforceLabel, psaEnforceLabel),
				"message":    "app namespaces created by moostack server must enforce Pod Security baseline or restricted",
			},
			map[string]any{
				"expression": fmt.Sprintf("request.operation == 'DELETE' || (has(object.metadata.labels) && ('%s' in object.metadata.labels) && object.metadata.labels['%s'] != '')", appLabel, appLabel),
				"message":    "app namespaces created by moostack server must carry app ownership label",
			},
			map[string]any{
				"expression": fmt.Sprintf("request.operation == 'CREATE' || (has(oldObject.metadata.labels) && ('%s' in oldObject.metadata.labels) && oldObject.metadata.labels['%s'] != '')", appLabel, appLabel),
				"message":    "moostack server cannot modify, adopt, or delete foreign namespaces",
			},
		},
	)...)

	ksVars := []any{
		map[string]any{"name": "targetObj", "expression": "request.operation == 'DELETE' ? oldObject : object"},
		map[string]any{"name": "isMetricsDep", "expression": fmt.Sprintf("variables.targetObj.kind == 'Deployment' && variables.targetObj.metadata.name == '%s'", metricsServerName)},
	}
	allowExprs := []string{"variables.isMetricsDep"}
	var extraWorkloads []any
	for _, p := range perms {
		for _, w := range p.kubeSystemWorkloads {
			ksVars = append(ksVars, map[string]any{"name": w.varName, "expression": w.matchExpr})
			allowExprs = append(allowExprs, "variables."+w.varName)
			extraWorkloads = append(extraWorkloads, map[string]any{
				"expression": w.validExpr,
				"message":    w.validError,
			})
		}
	}
	ksVars = append(ksVars, map[string]any{
		"name":       "podSpec",
		"expression": "variables.targetObj.kind == 'Pod' ? variables.targetObj.spec : variables.targetObj.spec.template.spec",
	})
	metricsValidExpr := `request.operation == 'DELETE' || !variables.isMetricsDep || (` +
		`variables.podSpec.?serviceAccountName.orValue('') == 'metrics-server' && ` +
		`variables.podSpec.?volumes.orValue([]).all(v, has(v.emptyDir) && !has(v.hostPath) && !has(v.secret) && !has(v.configMap) && !has(v.projected)) && ` +
		`size(variables.podSpec.containers) == 1 && ` +
		`variables.podSpec.containers.all(c, ` +
		`c.name == 'metrics-server' && ` +
		`c.image.matches('^registry\\.k8s\\.io/metrics-server/metrics-server:v[0-9]+\\.[0-9]+\\.[0-9]+$') && ` +
		`size(c.?command.orValue([])) == 0 && ` +
		`c.?args.orValue([]) == ['--cert-dir=/tmp', '--secure-port=4443', '--kubelet-preferred-address-types=InternalIP,ExternalIP,Hostname', '--kubelet-use-node-status-port', '--metric-resolution=15s'] && ` +
		`size(c.?env.orValue([])) == 0 && ` +
		`c.?volumeMounts.orValue([]).all(m, m.mountPath == '/tmp') && ` +
		`!c.?securityContext.?privileged.orValue(false) && ` +
		`c.?securityContext.?readOnlyRootFilesystem.orValue(false) && ` +
		`!c.?securityContext.?allowPrivilegeEscalation.orValue(true) && ` +
		`c.?securityContext.?runAsNonRoot.orValue(false) && ` +
		`c.?securityContext.?runAsUser.orValue(0) > 0 && ` +
		`size(c.?securityContext.?capabilities.?add.orValue([])) == 0 && ` +
		`c.?securityContext.?capabilities.?drop.orValue([]) == ['ALL']))`

	ksValidations := []any{
		map[string]any{
			"expression": strings.Join(allowExprs, " || "),
			"message":    "moostack server may only manage or delete allowlisted kube-system workloads",
		},
		map[string]any{
			"expression": "request.operation == 'DELETE' || (!variables.podSpec.?hostPID.orValue(false) && !variables.podSpec.?hostNetwork.orValue(false) && !variables.podSpec.?hostIPC.orValue(false))",
			"message":    "hostPID, hostNetwork, and hostIPC are forbidden",
		},
		map[string]any{
			"expression": "request.operation == 'DELETE' || (size(variables.podSpec.?initContainers.orValue([])) == 0 && size(variables.podSpec.?ephemeralContainers.orValue([])) == 0)",
			"message":    "initContainers and ephemeralContainers are forbidden on allowlisted kube-system workloads",
		},
		map[string]any{
			"expression": "request.operation == 'DELETE' || variables.podSpec.containers.all(c, size(c.?envFrom.orValue([])) == 0 && !has(c.lifecycle) && !(has(c.livenessProbe) && has(c.livenessProbe.exec)) && !(has(c.readinessProbe) && has(c.readinessProbe.exec)) && !(has(c.startupProbe) && has(c.startupProbe.exec)))",
			"message":    "envFrom, lifecycle hooks, and exec probes are forbidden on allowlisted kube-system workloads",
		},
		map[string]any{
			"expression": metricsValidExpr,
			"message":    "metrics-server Deployment violates strict structural allowlist",
		},
	}
	ksValidations = append(ksValidations, extraWorkloads...)

	out = append(out, vapPair(
		vapKubeSystemWorkloads,
		[]any{
			serverMatchCondition(),
			map[string]any{"name": "only-kube-system", "expression": "request.namespace == 'kube-system'"},
		},
		[]any{
			map[string]any{"apiGroups": []any{"apps"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"daemonsets", "deployments", "statefulsets", "replicasets"}},
			map[string]any{"apiGroups": []any{"batch"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"jobs", "cronjobs"}},
			map[string]any{"apiGroups": []any{""}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"pods"}},
		},
		ksVars,
		ksValidations,
	)...)

	out = append(out, vapPair(
		vapSelfUpgrade,
		[]any{
			serverMatchCondition(),
			map[string]any{"name": "only-moostack-system", "expression": fmt.Sprintf("request.namespace == '%s'", systemNamespace)},
		},
		[]any{
			map[string]any{"apiGroups": []any{"apps"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"deployments", "daemonsets", "statefulsets", "replicasets"}},
			map[string]any{"apiGroups": []any{"batch"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"jobs", "cronjobs"}},
			map[string]any{"apiGroups": []any{""}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"pods"}},
		},
		nil,
		[]any{
			map[string]any{
				"expression": "request.operation != 'DELETE' && object.kind == 'Deployment' && object.metadata.name == 'server'",
				"message":    "moostack server may only update Deployment/server in moostack-system",
			},
			map[string]any{
				"expression": fmt.Sprintf(`request.operation == 'DELETE' || (`+
					`object.spec.template.spec.?serviceAccountName.orValue('') == 'server' && `+
					`!object.spec.template.spec.?hostPID.orValue(false) && `+
					`!object.spec.template.spec.?hostNetwork.orValue(false) && `+
					`!object.spec.template.spec.?hostIPC.orValue(false) && `+
					`size(object.spec.template.spec.?initContainers.orValue([])) == 0 && `+
					`size(object.spec.template.spec.?ephemeralContainers.orValue([])) == 0 && `+
					`object.spec.template.spec.?volumes.orValue([]).all(v, !has(v.hostPath) && !has(v.configMap) && !has(v.projected) && (has(v.emptyDir) || (has(v.persistentVolumeClaim) && v.persistentVolumeClaim.claimName == '%s') || (has(v.secret) && v.secret.secretName == '%s'))) && `+
					`size(object.spec.template.spec.containers) == 1 && `+
					`object.spec.template.spec.containers[0].name == 'server' && `+
					`object.spec.template.spec.containers[0].image.matches('^ghcr\\.io/moostackhq/server:(v[0-9]+\\.[0-9]+\\.[0-9]+(-[a-zA-Z0-9.-]+)?|edge-[0-9a-f]+)(@sha256:[0-9a-f]{64})?$') && `+
					`size(object.spec.template.spec.containers[0].?command.orValue([])) == 0 && `+
					`size(object.spec.template.spec.containers[0].?args.orValue([])) == 0 && `+
					`size(object.spec.template.spec.containers[0].?env.orValue([])) == 0 && `+
					`size(object.spec.template.spec.containers[0].?envFrom.orValue([])) == 0 && `+
					`!has(object.spec.template.spec.containers[0].lifecycle) && `+
					`!(has(object.spec.template.spec.containers[0].livenessProbe) && has(object.spec.template.spec.containers[0].livenessProbe.exec)) && `+
					`!(has(object.spec.template.spec.containers[0].readinessProbe) && has(object.spec.template.spec.containers[0].readinessProbe.exec)) && `+
					`!(has(object.spec.template.spec.containers[0].startupProbe) && has(object.spec.template.spec.containers[0].startupProbe.exec)) && `+
					`object.spec.template.spec.containers[0].?volumeMounts.orValue([]).all(m, m.mountPath in ['/run/server', '/var/lib/moostack', '%s'] && (m.mountPath != '%s' || m.?readOnly.orValue(false))) && `+
					`!object.spec.template.spec.containers[0].?securityContext.?privileged.orValue(false) && `+
					`object.spec.template.spec.containers[0].?securityContext.?runAsNonRoot.orValue(false) && `+
					`object.spec.template.spec.containers[0].?securityContext.?runAsUser.orValue(0) > 0 && `+
					`!object.spec.template.spec.containers[0].?securityContext.?allowPrivilegeEscalation.orValue(true) && `+
					`object.spec.template.spec.containers[0].?securityContext.?readOnlyRootFilesystem.orValue(false) && `+
					`size(object.spec.template.spec.containers[0].?securityContext.?capabilities.?add.orValue([])) == 0 && `+
					`object.spec.template.spec.containers[0].?securityContext.?capabilities.?drop.orValue([]) == ['ALL'])`, serverDataPVCName, serverRegistrySecretName, serverRegistryMountPath, serverRegistryMountPath),
				"message": "Deployment/server update must keep pinned ghcr.io/moostackhq/server image and hardened securityContext",
			},
		},
	)...)

	crbClauses := []string{
		fmt.Sprintf("(variables.targetObj.metadata.name == '%s' && variables.targetObj.roleRef.name == '%s' && variables.targetObj.subjects[0].name == '%s')", metricsServerAuthDelegatorRole, systemAuthDelegatorRole, metricsServerName),
		fmt.Sprintf("(variables.targetObj.metadata.name == '%s' && variables.targetObj.roleRef.name == '%s' && variables.targetObj.subjects[0].name == '%s')", metricsServerClusterRole, metricsServerClusterRole, metricsServerName),
	}
	var csiDrivers []string
	for _, p := range perms {
		crbClauses = append(crbClauses, p.clusterRoleBindingClauses...)
		csiDrivers = append(csiDrivers, p.csiDriverNames...)
	}
	slices.Sort(csiDrivers)
	csiDrivers = slices.Compact(csiDrivers)

	csiDriverExpr := "variables.targetObj.kind != 'CSIDriver' || false"
	if len(csiDrivers) > 0 {
		csiDriverExpr = fmt.Sprintf("variables.targetObj.kind != 'CSIDriver' || (variables.targetObj.metadata.name in %s)", celStringList(csiDrivers))
	}

	out = append(out, vapPair(
		vapRBACAndAPIs,
		[]any{serverMatchCondition()},
		[]any{
			map[string]any{"apiGroups": []any{"rbac.authorization.k8s.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"clusterrolebindings", "rolebindings"}},
			map[string]any{"apiGroups": []any{"apiregistration.k8s.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"apiservices"}},
			map[string]any{"apiGroups": []any{"storage.k8s.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"csidrivers"}},
		},
		[]any{
			map[string]any{"name": "targetObj", "expression": "request.operation == 'DELETE' ? oldObject : object"},
		},
		[]any{
			map[string]any{
				"expression": fmt.Sprintf(
					"variables.targetObj.kind != 'ClusterRoleBinding' || ("+
						"size(variables.targetObj.subjects) == 1 && "+
						"variables.targetObj.subjects[0].kind == 'ServiceAccount' && "+
						"variables.targetObj.subjects[0].namespace == 'kube-system' && "+
						"variables.targetObj.roleRef.apiGroup == 'rbac.authorization.k8s.io' && "+
						"variables.targetObj.roleRef.kind == 'ClusterRole' && (%s))",
					strings.Join(crbClauses, " || "),
				),
				"message": "moostack server may only manage or delete allowlisted add-on ClusterRoleBindings",
			},
			map[string]any{
				"expression": fmt.Sprintf(
					"variables.targetObj.kind != 'RoleBinding' || ("+
						"size(variables.targetObj.subjects) == 1 && "+
						"variables.targetObj.subjects[0].kind == 'ServiceAccount' && "+
						"variables.targetObj.roleRef.apiGroup == 'rbac.authorization.k8s.io' && ("+
						"(variables.targetObj.metadata.namespace == 'kube-system' && "+
						"variables.targetObj.metadata.name == '%s' && "+
						"variables.targetObj.roleRef.kind == 'Role' && "+
						"variables.targetObj.roleRef.name == '%s' && "+
						"variables.targetObj.subjects[0].namespace == 'kube-system' && "+
						"variables.targetObj.subjects[0].name == '%s') || "+
						"(!(variables.targetObj.metadata.namespace in %s) && "+
						"!variables.targetObj.metadata.namespace.startsWith('kube-') && "+
						"!variables.targetObj.metadata.namespace.startsWith('%s-') && "+
						"!variables.targetObj.metadata.namespace.startsWith('%s-') && "+
						"has(namespaceObject.metadata.labels) && "+
						"('%s' in namespaceObject.metadata.labels) && "+
						"namespaceObject.metadata.labels['%s'] != '' && "+
						"('%s' in namespaceObject.metadata.labels) && "+
						"(namespaceObject.metadata.labels['%s'] in ['baseline', 'restricted']) && "+
						"variables.targetObj.roleRef.kind == 'ClusterRole' && "+
						"variables.targetObj.subjects[0].namespace == '%s' && "+
						"variables.targetObj.subjects[0].name == '%s' && ("+
						"(variables.targetObj.metadata.name == '%s' && variables.targetObj.roleRef.name == '%s') || "+
						"(request.operation == 'DELETE' && variables.targetObj.metadata.name == '%s' && variables.targetObj.roleRef.name == '%s')))))",
					metricsServerAuthReaderRole, extensionAPIServerAuthReader, metricsServerName,
					reservedNS, systemNamespace, buildsNamespace,
					appLabel, appLabel,
					psaEnforceLabel, psaEnforceLabel,
					systemNamespace, consoleName,
					serverAppRoleBindingName, appManagerClusterRoleName,
					serverExecRoleBindingName, appExecClusterRoleName,
				),
				"message": "moostack server may only manage allowlisted add-on or app-namespace RoleBindings",
			},
			map[string]any{
				"expression": fmt.Sprintf(
					"variables.targetObj.kind != 'APIService' || ("+
						"variables.targetObj.metadata.name == '%s' && "+
						"has(variables.targetObj.spec.service) && "+
						"variables.targetObj.spec.service.namespace == 'kube-system' && "+
						"variables.targetObj.spec.service.name == '%s')",
					metricsAPIServiceName, metricsServerName,
				),
				"message": "moostack server may only manage or delete APIService/v1beta1.metrics.k8s.io pointing to kube-system/metrics-server",
			},
			map[string]any{
				"expression": csiDriverExpr,
				"message":    "moostack server may only manage or delete allowlisted CSIDrivers",
			},
		},
	)...)

	ksSAs := []string{metricsServerName}
	ksServices := []string{metricsServerName}
	var ksConfigMaps, ksCMCreateClauses, ksSecretCreateClauses, ksSecretDeleteClauses []string
	for _, p := range perms {
		ksSAs = append(ksSAs, p.kubeSystemServiceAccounts...)
		ksConfigMaps = append(ksConfigMaps, p.kubeSystemConfigMaps...)
		if len(p.kubeSystemConfigMapCreateCEL) > 0 {
			ksCMCreateClauses = append(ksCMCreateClauses, p.kubeSystemConfigMapCreateCEL...)
		} else if len(p.kubeSystemConfigMaps) > 0 {
			ksCMCreateClauses = append(ksCMCreateClauses, fmt.Sprintf("(object.metadata.name in %s)", celStringList(p.kubeSystemConfigMaps)))
		}
		ksSecretCreateClauses = append(ksSecretCreateClauses, p.kubeSystemSecretCreateCEL...)
		ksSecretDeleteClauses = append(ksSecretDeleteClauses, p.kubeSystemSecretDeleteCEL...)
	}
	slices.Sort(ksSAs)
	ksSAs = slices.Compact(ksSAs)
	slices.Sort(ksConfigMaps)
	ksConfigMaps = slices.Compact(ksConfigMaps)

	ksCMCreateExpr := "request.operation == 'DELETE' || object.kind != 'ConfigMap' || false"
	ksCMDeleteExpr := "request.operation != 'DELETE' || oldObject.kind != 'ConfigMap' || false"
	if len(ksCMCreateClauses) > 0 {
		ksCMCreateExpr = "request.operation == 'DELETE' || object.kind != 'ConfigMap' || (" + strings.Join(ksCMCreateClauses, " || ") + ")"
	}
	if len(ksConfigMaps) > 0 {
		ksCMDeleteExpr = fmt.Sprintf("request.operation != 'DELETE' || oldObject.kind != 'ConfigMap' || (oldObject.metadata.name in %s)", celStringList(ksConfigMaps))
	}

	ksSecretCreateClauses = append(ksSecretCreateClauses, "(object.metadata.name.matches('^bootstrap-token-[a-z0-9]{6}$') && object.type == 'bootstrap.kubernetes.io/token')")
	ksSecretDeleteClauses = append(ksSecretDeleteClauses, "oldObject.metadata.name.matches('^bootstrap-token-[a-z0-9]{6}$')")

	out = append(out, vapPair(
		vapKubeSystemObjects,
		[]any{
			serverMatchCondition(),
			map[string]any{"name": "only-kube-system", "expression": "request.namespace == 'kube-system'"},
		},
		[]any{
			map[string]any{"apiGroups": []any{""}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"secrets", "configmaps", "serviceaccounts", "services"}},
		},
		nil,
		[]any{
			map[string]any{
				"expression": fmt.Sprintf("request.operation == 'DELETE' || object.kind != 'ServiceAccount' || (object.metadata.name in %s)", celStringList(ksSAs)),
				"message":    "moostack server may only manage allowlisted kube-system ServiceAccounts",
			},
			map[string]any{
				"expression": fmt.Sprintf("request.operation != 'DELETE' || oldObject.kind != 'ServiceAccount' || (oldObject.metadata.name in %s)", celStringList(ksSAs)),
				"message":    "moostack server may only delete allowlisted kube-system ServiceAccounts",
			},
			map[string]any{
				"expression": fmt.Sprintf("request.operation == 'DELETE' || object.kind != 'Service' || (object.metadata.name in %s)", celStringList(ksServices)),
				"message":    "moostack server may only manage allowlisted kube-system Services",
			},
			map[string]any{
				"expression": fmt.Sprintf("request.operation != 'DELETE' || oldObject.kind != 'Service' || (oldObject.metadata.name in %s)", celStringList(ksServices)),
				"message":    "moostack server may only delete allowlisted kube-system Services",
			},
			map[string]any{
				"expression": ksCMCreateExpr,
				"message":    "moostack server may only manage allowlisted kube-system ConfigMaps",
			},
			map[string]any{
				"expression": ksCMDeleteExpr,
				"message":    "moostack server may only delete allowlisted kube-system ConfigMaps",
			},
			map[string]any{
				"expression": "request.operation == 'DELETE' || object.kind != 'Secret' || " + strings.Join(ksSecretCreateClauses, " || "),
				"message":    "kube-system Secret must be an allowlisted provider Secret or bootstrap-token-<id>",
			},
			map[string]any{
				"expression": `request.operation == 'DELETE' || object.kind != 'Secret' || object.type != 'bootstrap.kubernetes.io/token' || (` +
					`has(object.data) && ('token-id' in object.data) && ('token-secret' in object.data) && ('expiration' in object.data) && ` +
					`('usage-bootstrap-authentication' in object.data) && ('usage-bootstrap-signing' in object.data) && ('auth-extra-groups' in object.data) && ` +
					`object.data.all(k, k in ['token-id', 'token-secret', 'expiration', 'usage-bootstrap-authentication', 'usage-bootstrap-signing', 'auth-extra-groups', 'description']))`,
				"message": "bootstrap-token Secret missing required keys or contains disallowed keys",
			},
			map[string]any{
				"expression": `request.operation == 'DELETE' || object.kind != 'Secret' || object.type != 'bootstrap.kubernetes.io/token' || (` +
					`size(object.data['token-id']) == 8 && size(object.data['token-secret']) == 24 && size(object.data['expiration']) >= 28 && ` +
					`object.data['usage-bootstrap-authentication'] == 'dHJ1ZQ==' && object.data['usage-bootstrap-signing'] == 'dHJ1ZQ==' && ` +
					`object.data['auth-extra-groups'] == 'c3lzdGVtOmJvb3RzdHJhcHBlcnM6azNzOmRlZmF1bHQtbm9kZS10b2tlbg==')`,
				"message": "bootstrap-token Secret fields violate strict allowlist",
			},
			map[string]any{
				"expression": "request.operation != 'DELETE' || oldObject.kind != 'Secret' || (" + strings.Join(ksSecretDeleteClauses, " || ") + ")",
				"message":    "moostack server may only delete allowlisted Secrets in kube-system",
			},
		},
	)...)

	var scProvisioners, scProviders []string
	for _, p := range perms {
		scProvisioners = append(scProvisioners, p.storageClassProvisioners...)
		if p.providerName != "" {
			scProviders = append(scProviders, p.providerName)
		}
	}
	slices.Sort(scProvisioners)
	scProvisioners = slices.Compact(scProvisioners)
	slices.Sort(scProviders)
	scProviders = slices.Compact(scProviders)

	scObjAllowed := func(ref string) string {
		if len(scProvisioners) == 0 || len(scProviders) == 0 {
			return "false"
		}
		return fmt.Sprintf(
			"(%s.metadata.name != '%s' && (%s.provisioner in %s) && "+
				"has(%s.metadata.labels) && "+
				"('%s' in %s.metadata.labels) && %s.metadata.labels['%s'] == '%s' && "+
				"('%s' in %s.metadata.labels) && (%s.metadata.labels['%s'] in %s) && "+
				"('%s' in %s.metadata.labels) && %s.metadata.labels['%s'] == %s.metadata.name)",
			ref, localStorageClass, ref, celStringList(scProvisioners),
			ref,
			managedByLabel, ref, ref, managedByLabel, managedByValue,
			storageLabel, ref, ref, storageLabel, celStringList(scProviders),
			storageBackendLabel, ref, ref, storageBackendLabel, ref,
		)
	}

	out = append(out, vapPair(
		vapClusterObjects,
		[]any{serverMatchCondition()},
		[]any{
			map[string]any{"apiGroups": []any{"cert-manager.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"clusterissuers"}},
			map[string]any{"apiGroups": []any{"storage.k8s.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"storageclasses"}},
		},
		[]any{
			map[string]any{"name": "targetObj", "expression": "request.operation == 'DELETE' ? oldObject : object"},
		},
		[]any{
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'ClusterIssuer' || (variables.targetObj.metadata.name in %s)", celStringList([]string{defaultIssuerName, nodeAddressesName})),
				"message":    "moostack server may only manage or delete ClusterIssuer default or node-addresses",
			},
			map[string]any{
				"expression": "variables.targetObj.kind != 'StorageClass' || " + scObjAllowed("variables.targetObj"),
				"message":    "moostack server may only manage or delete Moostack-owned StorageClasses with an allowlisted provisioner (never local-path)",
			},
			map[string]any{
				"expression": "request.operation != 'UPDATE' || object.kind != 'StorageClass' || " + scObjAllowed("oldObject"),
				"message":    "moostack server cannot adopt or overwrite a foreign StorageClass",
			},
		},
	)...)

	sysCMs := []string{metricsServerStateName}
	for _, p := range perms {
		sysCMs = append(sysCMs, p.systemConfigMaps...)
	}
	slices.Sort(sysCMs)
	sysCMs = slices.Compact(sysCMs)

	out = append(out, vapPair(
		vapSystemObjects,
		[]any{
			serverMatchCondition(),
			map[string]any{"name": "only-moostack-system", "expression": fmt.Sprintf("request.namespace == '%s'", systemNamespace)},
		},
		[]any{
			map[string]any{"apiGroups": []any{""}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"configmaps"}},
			map[string]any{"apiGroups": []any{"cert-manager.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"certificates"}},
			map[string]any{"apiGroups": []any{"traefik.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"ingressroutes", "middlewares", "tlsstores"}},
			map[string]any{"apiGroups": []any{"networking.k8s.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"networkpolicies"}},
		},
		[]any{
			map[string]any{"name": "targetObj", "expression": "request.operation == 'DELETE' ? oldObject : object"},
		},
		[]any{
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'ConfigMap' || (variables.targetObj.metadata.name in %s)", celStringList(sysCMs)),
				"message":    "moostack server may only manage or delete allowlisted state ConfigMaps in moostack-system",
			},
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'Certificate' || (variables.targetObj.metadata.name in %s)", celStringList([]string{consoleHostName, nodeAddressesName})),
				"message":    "moostack server may only manage or delete allowlisted Certificates in moostack-system",
			},
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'IngressRoute' || (variables.targetObj.metadata.name in %s)", celStringList([]string{consoleName, consoleHostName, nodeAddressesName})),
				"message":    "moostack server may only manage or delete allowlisted IngressRoutes in moostack-system",
			},
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'Middleware' || variables.targetObj.metadata.name == '%s'", consoleHostName),
				"message":    "moostack server may only manage or delete Middleware/console-host in moostack-system",
			},
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'TLSStore' || variables.targetObj.metadata.name == '%s'", tlsStoreDefaultName),
				"message":    "moostack server may only manage or delete TLSStore/default in moostack-system",
			},
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'NetworkPolicy' || (request.operation == 'UPDATE' && variables.targetObj.metadata.name == '%s' && "+
					"object.spec.podSelector == oldObject.spec.podSelector && "+
					"object.spec.?ingress.orValue([]) == oldObject.spec.?ingress.orValue([]) && "+
					"object.spec.?policyTypes.orValue([]) == ['Ingress', 'Egress'] && "+
					"size(object.spec.?egress.orValue([])) > 0 && "+
					"size(object.spec.?egress.orValue([]).filter(e, size(e.?to.orValue([])) == 1 && has(e.to[0].ipBlock) && e.to[0].ipBlock.cidr == '0.0.0.0/0')) <= 1 && "+
					"oldObject.spec.?egress.orValue([]).all(oe, (size(oe.?to.orValue([])) == 1 && has(oe.to[0].ipBlock) && oe.to[0].ipBlock.cidr == '0.0.0.0/0') || (oe in object.spec.?egress.orValue([]))) && "+
					"object.spec.?egress.orValue([]).all(e, "+
					"(e in oldObject.spec.?egress.orValue([])) || "+
					"(size(e.?to.orValue([])) == 1 && has(e.to[0].ipBlock) && !has(e.to[0].podSelector) && !has(e.to[0].namespaceSelector) && "+
					"e.to[0].ipBlock.cidr == '0.0.0.0/0' && "+
					"'%s' in e.to[0].ipBlock.?except.orValue([]) && '%s' in e.to[0].ipBlock.?except.orValue([]) && '169.254.0.0/16' in e.to[0].ipBlock.?except.orValue([]) && "+
					"oldObject.spec.?egress.orValue([]).all(oe, oe.?to.orValue([]).all(p, !has(p.ipBlock) || p.ipBlock.cidr == '0.0.0.0/0' || (p.ipBlock.cidr in e.to[0].ipBlock.?except.orValue([])))) && "+
					"size(e.?ports.orValue([])) == 1 && e.ports[0].?protocol.orValue('') == 'TCP' && !has(e.ports[0].port) && !has(e.ports[0].endPort))))",
					consoleName, podCIDR.String(), serviceCIDR.String()),
				"message": "moostack server may only update NetworkPolicy/server in moostack-system while preserving Ingress/Egress isolation",
			},
		},
	)...)

	out = append(out, vapPair(
		vapNoSystemExec,
		[]any{
			serverMatchCondition(),
			map[string]any{
				"name":       "system-namespaces",
				"expression": fmt.Sprintf("request.namespace in %s || request.namespace.startsWith('kube-') || request.namespace.startsWith('%s-') || request.namespace.startsWith('%s-')", reservedNS, systemNamespace, buildsNamespace),
			},
		},
		[]any{
			map[string]any{"apiGroups": []any{""}, "apiVersions": []any{"*"}, "operations": []any{"CONNECT", "CREATE", "UPDATE"}, "resources": []any{"pods/exec", "pods/attach", "pods/ephemeralcontainers", "pods/portforward"}},
		},
		nil,
		[]any{
			map[string]any{
				"expression": "false",
				"message":    "moostack server is forbidden from exec/attach/ephemeralcontainers/portforward in system namespaces",
			},
		},
	)...)

	out = append(out, vapPair(
		vapAppWorkloads,
		[]any{
			serverMatchCondition(),
			map[string]any{
				"name":       "non-system-namespaces",
				"expression": fmt.Sprintf("request.namespace != 'kube-system' && request.namespace != '%s' && request.namespace != '%s'", systemNamespace, buildsNamespace),
			},
		},
		[]any{
			map[string]any{"apiGroups": []any{"apps"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE"}, "resources": []any{"deployments", "daemonsets", "statefulsets", "replicasets"}},
			map[string]any{"apiGroups": []any{"batch"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE"}, "resources": []any{"jobs", "cronjobs"}},
			map[string]any{"apiGroups": []any{""}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE"}, "resources": []any{"pods"}},
		},
		[]any{
			map[string]any{
				"name":       "podSpec",
				"expression": "object.kind == 'Pod' ? object.spec : (object.kind == 'CronJob' ? object.spec.jobTemplate.spec.template.spec : object.spec.template.spec)",
			},
		},
		[]any{
			map[string]any{
				"expression": "!variables.podSpec.?hostPID.orValue(false) && !variables.podSpec.?hostNetwork.orValue(false) && !variables.podSpec.?hostIPC.orValue(false)",
				"message":    "app workloads cannot enable hostPID, hostNetwork, or hostIPC",
			},
			map[string]any{
				"expression": "variables.podSpec.?volumes.orValue([]).all(v, !has(v.hostPath))",
				"message":    "app workloads cannot mount hostPath volumes",
			},
			map[string]any{
				"expression": "variables.podSpec.containers.all(c, !c.?securityContext.?privileged.orValue(false)) && variables.podSpec.?initContainers.orValue([]).all(c, !c.?securityContext.?privileged.orValue(false))",
				"message":    "app workloads cannot run privileged containers",
			},
		},
	)...)

	serverImgRegex := `^(ghcr\\.io/moostackhq/server:(v[0-9]+\\.[0-9]+\\.[0-9]+(-[a-zA-Z0-9.-]+)?|edge-[0-9a-f]+)|moostack\\.local/moostack-system/server)(@sha256:[0-9a-f]{64})?$`
	out = append(out, vapPair(
		vapBuildWorkloads,
		[]any{
			serverMatchCondition(),
			map[string]any{"name": "only-moostack-builds", "expression": fmt.Sprintf("request.namespace == '%s'", buildsNamespace)},
		},
		[]any{
			map[string]any{"apiGroups": []any{"batch"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"jobs"}},
			map[string]any{"apiGroups": []any{""}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"secrets", "configmaps", "persistentvolumeclaims"}},
			map[string]any{"apiGroups": []any{"networking.k8s.io"}, "apiVersions": []any{"*"}, "operations": []any{"CREATE", "UPDATE", "DELETE"}, "resources": []any{"networkpolicies"}},
		},
		[]any{
			map[string]any{"name": "targetObj", "expression": "request.operation == 'DELETE' ? oldObject : object"},
		},
		[]any{
			map[string]any{
				"expression": "variables.targetObj.kind != 'Job' || variables.targetObj.metadata.name.matches('^build-[a-z0-9-]+$')",
				"message":    "moostack server may only manage or delete build-* Jobs in moostack-builds",
			},
			map[string]any{
				"expression": fmt.Sprintf(`request.operation == 'DELETE' || object.kind != 'Job' || (`+
					`object.spec.?backoffLimit.orValue(1) == 0 && `+
					`object.spec.template.spec.?automountServiceAccountToken.orValue(true) == false && `+
					`!object.spec.template.spec.?hostPID.orValue(false) && `+
					`!object.spec.template.spec.?hostNetwork.orValue(false) && `+
					`!object.spec.template.spec.?hostIPC.orValue(false) && `+
					`!object.spec.template.spec.?shareProcessNamespace.orValue(false) && `+
					`size(object.spec.template.spec.?ephemeralContainers.orValue([])) == 0 && `+
					`object.spec.template.spec.?volumes.orValue([]).all(v, !has(v.hostPath) && !has(v.projected) && (`+
					`has(v.emptyDir) || `+
					`(has(v.configMap) && v.configMap.name == '%s') || `+
					`(has(v.persistentVolumeClaim) && v.persistentVolumeClaim.claimName == '%s') || `+
					`(has(v.secret) && ((v.name == 'git-auth' && v.secret.secretName.matches('^git-auth-[a-z0-9-]+$')) || (v.name == 'push-token' && v.secret.secretName.matches('^push-token-[a-z0-9-]+$')))))) && `+
					`size(object.spec.template.spec.containers) == 1 && `+
					`object.spec.template.spec.containers[0].name == 'push' && `+
					`object.spec.template.spec.containers[0].image.matches('%s') && `+
					`!object.spec.template.spec.containers[0].?securityContext.?privileged.orValue(false) && `+
					`object.spec.template.spec.containers[0].?securityContext.?runAsUser.orValue(0) > 0 && `+
					`object.spec.template.spec.containers[0].?securityContext.?readOnlyRootFilesystem.orValue(false) && `+
					`!object.spec.template.spec.containers[0].?securityContext.?allowPrivilegeEscalation.orValue(true) && `+
					`size(object.spec.template.spec.containers[0].?securityContext.?capabilities.?add.orValue([])) == 0 && `+
					`object.spec.template.spec.containers[0].?securityContext.?procMount.orValue('Default') == 'Default' && `+
					`object.spec.template.spec.containers[0].?env.orValue([]).all(e, !has(e.valueFrom) || !has(e.valueFrom.secretKeyRef)) && `+
					`object.spec.template.spec.containers[0].?envFrom.orValue([]).all(ef, !has(ef.secretRef)) && `+
					`object.spec.template.spec.containers[0].?volumeMounts.orValue([]).all(m, m.name != 'git-auth') && `+
					`object.spec.template.spec.?initContainers.orValue([]).all(c, `+
					`!c.?securityContext.?privileged.orValue(false) && `+
					`c.?securityContext.?runAsUser.orValue(0) > 0 && `+
					`size(c.?securityContext.?capabilities.?add.orValue([])) == 0 && `+
					`c.?securityContext.?procMount.orValue('Default') == 'Default' && `+
					`c.?env.orValue([]).all(e, !has(e.valueFrom) || !has(e.valueFrom.secretKeyRef)) && `+
					`c.?envFrom.orValue([]).all(ef, !has(ef.secretRef)) && (`+
					`(c.name == 'git-clone' && c.image.matches('^alpine/git:v?[0-9]+\\.[0-9]+\\.[0-9]+$') && !c.?securityContext.?allowPrivilegeEscalation.orValue(true) && c.?volumeMounts.orValue([]).all(m, m.name != 'push-token')) || `+
					`(c.name == 'build-plan' && c.image.matches('%s') && !c.?securityContext.?allowPrivilegeEscalation.orValue(true) && c.?volumeMounts.orValue([]).all(m, m.name != 'git-auth' && m.name != 'push-token')) || `+
					`(c.name == 'railpack-prepare' && c.image.matches('^alpine:[0-9]+\\.[0-9]+(\\.[0-9]+)?$') && !c.?securityContext.?allowPrivilegeEscalation.orValue(true) && c.?volumeMounts.orValue([]).all(m, m.name != 'git-auth' && m.name != 'push-token')) || `+
					`(c.name == 'buildkit' && c.image.matches('^moby/buildkit:v[0-9]+\\.[0-9]+\\.[0-9]+-rootless$') && has(c.resources) && has(c.resources.limits) && ('memory' in c.resources.limits) && c.?volumeMounts.orValue([]).all(m, m.name != 'git-auth' && m.name != 'push-token')))))`,
					buildkitConfigName, buildkitCachePVCName, serverImgRegex, serverImgRegex),
				"message": "build Job in moostack-builds violates unprivileged rootless builder security policy",
			},
			map[string]any{
				"expression": "variables.targetObj.kind != 'Secret' || variables.targetObj.metadata.name.matches('^(git-auth|push-token)-[a-z0-9-]+$')",
				"message":    "moostack server may only manage or delete git-auth-* or push-token-* Secrets in moostack-builds",
			},
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'ConfigMap' || variables.targetObj.metadata.name == '%s'", buildkitConfigName),
				"message":    "moostack server may only manage or delete ConfigMap/buildkitd-config in moostack-builds",
			},
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'PersistentVolumeClaim' || (variables.targetObj.metadata.name == '%s' && (request.operation == 'DELETE' || object.spec.?storageClassName.orValue('') == '%s'))", buildkitCachePVCName, localStorageClass),
				"message":    "moostack server may only manage or delete local-path PVC/buildkit-cache in moostack-builds",
			},
			map[string]any{
				"expression": fmt.Sprintf("variables.targetObj.kind != 'NetworkPolicy' || (request.operation == 'UPDATE' && variables.targetObj.metadata.name == '%s' && "+
					"object.spec.podSelector == oldObject.spec.podSelector && "+
					"object.spec.?ingress.orValue([]) == oldObject.spec.?ingress.orValue([]) && "+
					"object.spec.?policyTypes.orValue([]) == ['Egress'] && "+
					"size(object.spec.?egress.orValue([])) == size(oldObject.spec.?egress.orValue([])) && "+
					"size(object.spec.?egress.orValue([]).filter(e, size(e.?to.orValue([])) == 1 && has(e.to[0].ipBlock) && e.to[0].ipBlock.cidr == '0.0.0.0/0')) == 1 && "+
					"oldObject.spec.?egress.orValue([]).all(oe, (size(oe.?to.orValue([])) == 1 && has(oe.to[0].ipBlock) && oe.to[0].ipBlock.cidr == '0.0.0.0/0') || (oe in object.spec.?egress.orValue([]))) && "+
					"object.spec.?egress.orValue([]).all(e, "+
					"(e in oldObject.spec.?egress.orValue([])) || "+
					"(size(e.?to.orValue([])) == 1 && has(e.to[0].ipBlock) && !has(e.to[0].podSelector) && !has(e.to[0].namespaceSelector) && "+
					"e.to[0].ipBlock.cidr == '0.0.0.0/0' && "+
					"'%s' in e.to[0].ipBlock.?except.orValue([]) && '%s' in e.to[0].ipBlock.?except.orValue([]) && '169.254.0.0/16' in e.to[0].ipBlock.?except.orValue([]) && "+
					"size(e.?ports.orValue([])) == 1 && e.ports[0].?protocol.orValue('') == 'TCP' && !has(e.ports[0].port) && !has(e.ports[0].endPort))))",
					buildNetworkPolicyName, podCIDR.String(), serviceCIDR.String()),
				"message": "moostack server may only update NetworkPolicy/builder-egress in moostack-builds while preserving isolation",
			},
		},
	)...)

	return out
}

func excludeStaticDay0ClusterRoles(before []objectEntry, drivers []storageDriver) []objectEntry {
	var out []objectEntry
	for _, entry := range before {
		if isStaticDay0ClusterRole(entry, drivers) {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func permissionObjectList(drivers []storageDriver) []*unstructured.Unstructured {
	perms := collectStorageDay0Permissions(drivers)
	var objs []*unstructured.Unstructured
	objs = append(objs, staticAppManagerClusterRoleObject())
	objs = append(objs, staticMetricsClusterRoleObjects()...)
	for _, p := range perms {
		objs = append(objs, p.staticClusterRoles...)
	}
	objs = append(objs,
		serverClusterRoleObject(perms),
		serverClusterRoleBindingObject(),
	)
	objs = append(objs, serverKubeSystemRBACObjects(perms)...)
	objs = append(objs, serverSelfRBACObjects()...)
	objs = append(objs, serverBuildsRBACObjects()...)
	objs = append(objs, vapObjects(perms)...)
	return objs
}

func permissionObjects(drivers []storageDriver) string {
	objs := permissionObjectList(drivers)
	var b strings.Builder
	for i, o := range objs {
		if i > 0 {
			b.WriteString("---\n")
		}
		raw, err := yaml.Marshal(o.Object)
		if err != nil {
			panic(err)
		}
		b.Write(raw)
	}
	return b.String()
}
