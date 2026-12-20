package k3s

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/moostackhq/moostack/internal/model"
)

const (
	systemNamespace      = "moostack-system"
	buildsNamespace      = "moostack-builds"
	kubeSystemNamespace  = "kube-system"
	certManagerNamespace = "cert-manager"
	defaultNamespace     = "default"
)

const (
	appStateName             = "app-state"
	appManagedSecretName     = "app-secrets"
	appDefaultPolicyName     = "app-default"
	appPortName              = "app"
	preStart                 = "pre-start"
	claimKind                = "PersistentVolumeClaim"
	envContainerSecretPrefix = "env-container-"
	envCronSecretPrefix      = "env-cron-"
	pullSecretPrefix         = "pull-"
	tlsSecretPrefix          = "tls-"
	tlsDefaultSuffix         = "-default"
	secretHashHexLen         = 12
)

const (
	consoleName               = "server"
	consoleContainer          = "server"
	serverDataPVCName         = "server-data"
	serverDataSize            = "1Gi"
	serverRegistrySecretName  = "registry-credentials"
	serverRegistryMountPath   = "/run/registry"
	defaultRegistryPort       = 5000
	appExecClusterRoleName    = "moostack-app-exec"
	serverExecRoleBindingName = "moostack-server-exec"
	appManagerClusterRoleName = "moostack-app-manager"
	serverAppRoleBindingName  = "moostack-server"
	serverKubeSystemRoleName  = "moostack-server-kube-system"
	serverSelfRoleName        = "moostack-server-self"
	serverBuildsRoleName      = "moostack-server-builds"
	builderPort               = 8081
	buildkitConfigName        = "buildkitd-config"
	buildkitCachePVCName      = "buildkit-cache"
	buildNetworkPolicyName    = "builder-egress"
	partBuilds                = "builds"
	serverServiceAccountUser  = "system:serviceaccount:" + systemNamespace + ":" + consoleName
	annotationRegistrySecretHash = "moostack.dev/registry-secret-hash"
	consoleHostName              = "console-host"
	consoleHostSecretName      = "tls-console-host"
	serverPrivateTLSSecretName = "tls-server-private"
	serverTLSCAName            = "server-tls-ca"
	defaultDenyPolicyName      = "default-deny"
	http01SolverPolicyName    = "http01-solver"
	nodeAddressesName         = "node-addresses"
	nodeAddressesSecretName   = "tls-node-addresses"
	tlsStoreDefaultName       = "default"
	defaultIssuerName         = "default"
	acmeAccountPrefix         = "acme-account-"
	traefikName               = "traefik"
	certManagerName           = "cert-manager"
	certManagerWebhookName    = "cert-manager-webhook"
)

const (
	metricsServerNamespace         = kubeSystemNamespace
	metricsServerName              = "metrics-server"
	metricsAPIServiceName          = "v1beta1.metrics.k8s.io"
	metricsServerStateName         = "cluster-metrics-server-state"
	metricsServerAggregatedRole    = "system:aggregated-metrics-reader"
	metricsServerClusterRole       = "system:metrics-server"
	metricsServerAuthReaderRole    = "metrics-server-auth-reader"
	metricsServerAuthDelegatorRole = "metrics-server:system:auth-delegator"
	extensionAPIServerAuthReader   = "extension-apiserver-authentication-reader"
	systemAuthDelegatorRole        = "system:auth-delegator"
)

const (
	localStorageBackend = "local"
	localStorageClass   = "local-path"
	csiNamespace        = kubeSystemNamespace
)

const (
	partSystem          = "system"
	partConsole         = "server"
	partNodeAddresses   = "node-addresses"
	partCertificates    = "certificates"
	partTraefik         = "traefik"
	partCertManager     = "cert-manager"
	partMetricsServer   = "metrics-server"
	componentHost       = "host"
	componentController = "controller"
	componentNode       = "node"
)

const (
	managedByLabel      = "app.kubernetes.io/managed-by"
	managedByValue      = "moostack"
	partOfLabel         = "app.kubernetes.io/part-of"
	partOfValue         = "moostack"
	nameLabel           = "app.kubernetes.io/name"
	componentLabel      = "app.kubernetes.io/component"
	versionLabel        = "app.kubernetes.io/version"
	projectLabel        = "moostack.dev/project"
	environmentLabel    = "moostack.dev/environment"
	appLabel            = "moostack.dev/app"
	containerLabel      = "moostack.dev/container"
	cronLabel           = "moostack.dev/cron"
	routeLabel          = "moostack.dev/route"
	defaultHostLabel    = "moostack.dev/default-host"
	defaultHostsLabel   = "moostack.dev/default-hosts"
	featureLabel        = "moostack.dev/feature"
	storageLabel        = "moostack.dev/storage"
	storageBackendLabel = "moostack.dev/storage-backend"
	buildIDLabel        = "moostack.dev/build-id"
)

const (
	secretHashAnnotation       = "moostack.dev/secret-hash"
	caHashAnnotation           = "moostack.dev/ca-hash"
	clusterIssuerAnnotation    = "cert-manager.io/cluster-issuer"
	betaStorageClassAnnotation = "volume.beta.kubernetes.io/storage-class"
)

const (
	solverLabel            = "acme.cert-manager.io/http01-solver"
	metadataNameLabel      = "kubernetes.io/metadata.name"
	controlPlaneRoleLabel  = "node-role.kubernetes.io/control-plane"
	osLabel                = "kubernetes.io/os"
	k8sAppLabel            = "k8s-app"
	kubeDNSName            = "kube-dns"
	svcControllerLabel     = "svccontroller.k3s.cattle.io/svcname"
	aggregateAdminLabel    = "rbac.authorization.k8s.io/aggregate-to-admin"
	aggregateEditLabel     = "rbac.authorization.k8s.io/aggregate-to-edit"
	aggregateViewLabel     = "rbac.authorization.k8s.io/aggregate-to-view"
	psaEnforceLabel        = "pod-security.kubernetes.io/enforce"
	psaEnforceVersionLabel = "pod-security.kubernetes.io/enforce-version"
	psaWarnLabel           = "pod-security.kubernetes.io/warn"
)

const (
	maxName      = 63
	podSuffix    = len("-") + 5
	hashSuffix   = len("-") + 10
	timeSuffix   = len("-") + 10
	maxObject    = maxName - hashSuffix - podSuffix
	maxCronJob   = maxName - timeSuffix - podSuffix
	maxRoute     = maxName - len(tlsSecretPrefix) - len("-") - secretHashHexLen
	maxSecretKey = 253
)

const (
	autoDeployDir         = "/var/lib/rancher/k3s/server/manifests"
	manifestSystem        = "system"
	manifestPermissions   = "permissions"
	manifestTraefikConfig = "traefik-config"
	manifestCertManager   = "cert-manager"
)

var autoDeployManifests = []string{
	manifestSystem,
	manifestPermissions,
	manifestTraefikConfig,
	manifestCertManager,
}

func autoDeployFile(name string) string {
	return autoDeployDir + "/moostack-" + name + ".yaml"
}

func autoDeployFiles() []string {
	out := make([]string, len(autoDeployManifests))
	for i, name := range autoDeployManifests {
		out[i] = autoDeployFile(name)
	}
	return out
}

var ownNamespaces = []string{defaultNamespace, certManagerNamespace, systemNamespace, buildsNamespace}

func ownNamespace(name string) bool {
	return strings.HasPrefix(name, "kube-") ||
		strings.HasPrefix(name, systemNamespace+"-") ||
		strings.HasPrefix(name, buildsNamespace+"-") ||
		slices.Contains(ownNamespaces, name)
}

func namespaceOf(app model.AppRef) string {
	return app.Project + "-" + app.Environment + "-" + app.Name
}

func servicePortName(port int) string {
	return fmt.Sprintf("p%d", port)
}

func containerSecretName(container, hash string) string {
	return envContainerSecretPrefix + container + "-" + hash
}

func cronSecretName(cron, hash string) string {
	return envCronSecretPrefix + cron + "-" + hash
}

func tlsSecret(route, host string) string {
	sum := sha256.Sum256([]byte(host))
	return tlsSecretPrefix + route + "-" + hex.EncodeToString(sum[:6])
}

func defaultHostSecret(route string) string {
	return tlsSecretPrefix + route + tlsDefaultSuffix
}

func acmeAccountSecret(issuerName string) string {
	return acmeAccountPrefix + issuerName
}

func appLabels(ref model.AppRef) map[string]string {
	return map[string]string{
		managedByLabel:   managedByValue,
		projectLabel:     ref.Project,
		environmentLabel: ref.Environment,
		appLabel:         ref.Name,
	}
}

func appLabelsAny(ref model.AppRef) map[string]any {
	src := appLabels(ref)
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func appNamespaceLabels(ref model.AppRef) map[string]any {
	m := appLabelsAny(ref)
	m[psaEnforceLabel] = "baseline"
	m[psaEnforceVersionLabel] = "latest"
	m[psaWarnLabel] = "baseline"
	return m
}

func systemNamespaceLabels() map[string]any {
	m := systemLabels(partSystem)
	m[psaEnforceLabel] = "restricted"
	m[psaEnforceVersionLabel] = "latest"
	m[psaWarnLabel] = "restricted"
	return m
}

func buildsNamespaceLabels() map[string]any {
	m := systemLabels(partBuilds)
	m[psaEnforceLabel] = "privileged"
	m[psaEnforceVersionLabel] = "latest"
	return m
}

func containerLabels(ref model.AppRef, container string) map[string]string {
	m := appLabels(ref)
	m[containerLabel] = container
	return m
}

func containerSelector(app, container string) map[string]string {
	return map[string]string{
		appLabel:       app,
		containerLabel: container,
	}
}

func cronLabels(ref model.AppRef, cron string) map[string]string {
	m := appLabels(ref)
	m[cronLabel] = cron
	return m
}

func routeLabels(ref model.AppRef, route string, defaultHost bool) map[string]any {
	m := appLabelsAny(ref)
	m[routeLabel] = route
	if defaultHost {
		m[defaultHostLabel] = "true"
	}
	return m
}

func appStateLabels(ref model.AppRef, hasDefaultHosts bool) map[string]any {
	m := appLabelsAny(ref)
	if hasDefaultHosts {
		m[defaultHostsLabel] = "true"
	}
	return m
}

func ingressAnnotations() map[string]any {
	return map[string]any{
		clusterIssuerAnnotation: defaultIssuerName,
	}
}

func labelSafeVersion(version string) string {
	if version == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(version))
	for i := 0; i < len(version); i++ {
		c := version[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	s := strings.Trim(b.String(), "._-")
	if len(s) > maxName {
		s = strings.TrimRight(s[:maxName], "._-")
	}
	return s
}

func withVersion(m map[string]any, version string) map[string]any {
	if v := labelSafeVersion(version); v != "" {
		m[versionLabel] = v
	}
	return m
}

func versionOf(o metav1.Object) string {
	return o.GetLabels()[versionLabel]
}

func isSafeConsoleImageRef(s string) bool {
	return model.IsSafeImageRef(s)
}

func ownedBySystem(o metav1.Object, name string) bool {
	l := o.GetLabels()
	return l[managedByLabel] == managedByValue && l[partOfLabel] == partOfValue && l[nameLabel] == name
}

func systemLabels(name string, component ...string) map[string]any {
	m := map[string]any{
		managedByLabel: managedByValue,
		partOfLabel:    partOfValue,
		nameLabel:      name,
	}
	if len(component) > 0 && component[0] != "" {
		m[componentLabel] = component[0]
	}
	return m
}

func versionedSystemLabels(name, version string, component ...string) map[string]any {
	return withVersion(systemLabels(name, component...), version)
}

func featureLabels(name, feature string) map[string]any {
	m := systemLabels(name)
	m[featureLabel] = feature
	return m
}

func versionedFeatureLabels(name, feature, version string) map[string]any {
	return withVersion(featureLabels(name, feature), version)
}

func staticMetricsServerAggregatedRoleLabels() map[string]any {
	m := systemLabels(partSystem)
	m[aggregateAdminLabel] = "true"
	m[aggregateEditLabel] = "true"
	m[aggregateViewLabel] = "true"
	return m
}

func storageStateName(provider string) string {
	return "cluster-storage-" + provider + "-state"
}

func storageClassName(backend string) string {
	if backend == "" || backend == localStorageBackend {
		return localStorageClass
	}
	return backend
}

func storageBackendOfClass(sc string) string {
	if sc == "" || sc == localStorageClass {
		return localStorageBackend
	}
	return sc
}

func storageLabels(partName, provider, component string) map[string]any {
	m := systemLabels(partName, component)
	m[storageLabel] = provider
	return m
}

func versionedStorageLabels(partName, provider, component, version string) map[string]any {
	return withVersion(storageLabels(partName, provider, component), version)
}

func storageClassLabels(partName, provider, backend, version string) map[string]any {
	m := versionedStorageLabels(partName, provider, "", version)
	m[storageBackendLabel] = backend
	return m
}

func issuerLabels(issuerName string) map[string]any {
	if issuerName == nodeAddressesName {
		return systemLabels(partNodeAddresses)
	}
	return systemLabels(partCertificates)
}

func selectorString(m map[string]any) string {
	parts := make([]string, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		parts = append(parts, k+"="+fmt.Sprint(m[k]))
	}
	return strings.Join(parts, ",")
}

func consoleSelector() map[string]any {
	return map[string]any{
		nameLabel: partConsole,
	}
}

func consoleSelectorString() string {
	return selectorString(consoleSelector())
}

func metricsServerSelector() map[string]any {
	return map[string]any{
		nameLabel: partMetricsServer,
	}
}

func csiWorkloadSelector(partName, component string) map[string]any {
	return map[string]any{
		nameLabel:      partName,
		componentLabel: component,
	}
}

func csiPodSelectorString(partName, provider, component string) string {
	return selectorString(storageLabels(partName, provider, component))
}

func storageProviderSelectorString(provider string) string {
	return selectorString(map[string]any{
		managedByLabel: managedByValue,
		storageLabel:   provider,
	})
}

func traefikPeerSelector() map[string]any {
	return map[string]any{
		nameLabel: traefikName,
	}
}

func kubeDNSPeerSelector() map[string]any {
	return map[string]any{
		k8sAppLabel: kubeDNSName,
	}
}

func namespaceSelectorLabels(ns string) map[string]any {
	return map[string]any{
		metadataNameLabel: ns,
	}
}

func solverSelector() map[string]any {
	return map[string]any{
		solverLabel: "true",
	}
}

func yamlMap(indent int, m map[string]any) string {
	if len(m) == 0 {
		return ""
	}
	raw, err := yaml.Marshal(m)
	if err != nil {
		panic(err)
	}
	prefix := strings.Repeat(" ", indent)
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	var b strings.Builder
	for _, line := range lines {
		if line != "" {
			b.WriteString(prefix)
			b.WriteString(line)
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func appOf(o metav1.Object) string {
	return o.GetLabels()[appLabel]
}

func ownedBy(app model.AppRef, o metav1.Object) bool {
	return app.Name != "" && appOf(o) == app.Name
}

func ownedDefaultHostIngress(app model.AppRef, o metav1.Object) bool {
	if app.Name == "" {
		return false
	}
	labels := o.GetLabels()
	return labels[appLabel] == app.Name && labels[defaultHostLabel] == "true"
}

func ownedByFeature(o metav1.Object, feature string) bool {
	if feature == "" {
		return false
	}
	labels := o.GetLabels()
	return labels[managedByLabel] == managedByValue && labels[featureLabel] == feature
}

func ownedByStorage(o metav1.Object, backend string) bool {
	if backend == "" {
		return false
	}
	labels := o.GetLabels()
	return labels[managedByLabel] == managedByValue && labels[storageLabel] == backend
}
