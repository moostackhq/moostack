package k3s

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const servicesTimeout = 5 * time.Minute

var clusterIssuers = schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "clusterissuers"}

func (a *api) services(ctx context.Context) (now []item, missing []string, err error) {
	defer func() {
		if err != nil {
			now, missing, err = nil, nil, fmt.Errorf("reading the cluster's own services: %w", err)
		}
	}()
	absent := func(err error) error {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}

	certificates := item{name: "certificate issuer", state: "waiting for cert-manager"}
	iss, err := a.dynamic.Resource(clusterIssuers).Get(ctx, defaultIssuerName, metav1.GetOptions{})
	if absent(err) != nil {
		return nil, nil, err
	}
	if err == nil && conditionIs(iss, "Ready", "True") {
		certificates.state, certificates.done = "ready", true
	} else {
		waiting := "the issuer " + defaultIssuerName
		if iss != nil {
			if reason := conditionMessage(iss, "Ready"); reason != "" {
				waiting += " (" + reason + ")"
			}
		}
		missing = append(missing, waiting)
	}

	certManager := item{name: "cert-manager", state: "installing"}
	webhook, err := a.client.AppsV1().Deployments(certManagerNamespace).Get(ctx, certManagerWebhookName, metav1.GetOptions{})
	if absent(err) != nil {
		return nil, nil, err
	}
	if err == nil {
		want := int32(1)
		if webhook.Spec.Replicas != nil {
			want = *webhook.Spec.Replicas
		}
		if want > 0 {
			certManager.state = running(webhook.Status.AvailableReplicas, want)
		}
		certManager.done = webhook.Status.AvailableReplicas >= 1
	}
	if !certManager.done {
		missing = append(missing, "cert-manager's webhook")
	}

	proxy := item{name: "Traefik", state: "installing"}
	traefik, err := a.client.AppsV1().DaemonSets(kubeSystemNamespace).Get(ctx, traefikName, metav1.GetOptions{})
	if absent(err) != nil {
		return nil, nil, err
	}
	available := err == nil && traefik.Status.NumberAvailable >= 1
	if err == nil && traefik.Status.DesiredNumberScheduled > 0 {
		proxy.state = running(traefik.Status.NumberAvailable, traefik.Status.DesiredNumberScheduled)
	}
	if !available {
		missing = append(missing, "Traefik")
	}

	ports, err := a.client.CoreV1().Pods(kubeSystemNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: svcControllerLabel + "=" + traefikName,
		FieldSelector: "status.phase=" + string(corev1.PodRunning),
		Limit:         1,
	})
	if err != nil {
		return nil, nil, err
	}
	switch {
	case len(ports.Items) == 0:
		missing = append(missing, "Traefik's ports")
		if available {
			proxy.state += ": waiting for its ports"
		}
	case available:
		proxy.done = true
	}
	return []item{certManager, proxy, certificates}, missing, nil
}

func conditionIs(o *unstructured.Unstructured, conditionType, status string) bool {
	conditions, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
	for _, c := range conditions {
		if m, ok := c.(map[string]any); ok && m["type"] == conditionType && m["status"] == status {
			return true
		}
	}
	return false
}

const maxConditionMessage = 300

func cleanConditionMessage(message string) string {
	message = strings.Join(strings.FieldsFunc(strings.ToValidUTF8(message, " "), func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }), " ")
	for len(message) > maxConditionMessage {
		_, size := utf8.DecodeLastRuneInString(message)
		message = message[:len(message)-size]
	}
	return message
}

func conditionMessage(o *unstructured.Unstructured, conditionType string) string {
	conditions, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
	for _, c := range conditions {
		if m, ok := c.(map[string]any); ok && m["type"] == conditionType {
			message, _ := m["message"].(string)
			return cleanConditionMessage(message)
		}
	}
	return ""
}

func plain(text string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return -1
		}
		return r
	}, text)
}

func (a *api) waitServices(ctx context.Context, t *items) error {
	var missing []string
	err := poll(ctx, servicesTimeout, 2*time.Second, func(ctx context.Context) (bool, error) {
		now, still, err := a.services(ctx)
		if err != nil {
			return false, err
		}
		t.are(now...)
		missing = still
		return len(missing) == 0, nil
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("the cluster isn't ready for apps: still waiting for %s", strings.Join(missing, ", "))
	}
	return err
}

func traefikConfig() string {
	return fmt.Sprintf(`apiVersion: helm.cattle.io/v1
kind: HelmChartConfig
metadata:
  name: %[1]s
  namespace: %[2]s
  labels:
%[3]sspec:
  valuesContent: |-
    ports:
      web:
        allowACMEByPass: true
        http:
          redirections:
            entryPoint:
              to: websecure
              scheme: https
              permanent: true
    providers:
      kubernetesIngress:
        allowExternalNameServices: true
        strictPrefixMatching: true
    deployment:
      kind: DaemonSet
    service:
      spec:
        externalTrafficPolicy: Local
`, traefikName, kubeSystemNamespace, yamlMap(4, systemLabels(partTraefik)))
}

func ensureTraefikConfig(ctx context.Context, cp orchestrator.Host) error {
	if cp == nil {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	path := autoDeployFile(manifestTraefikConfig)
	want := traefikConfig()
	got, err := cp.Run(ctx, "cat "+shellQuote(path), nil)
	if err == nil && got == want {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if err := write(ctx, cp, path, want); err != nil {
		return fmt.Errorf("writing Traefik's configuration: %w", err)
	}
	return nil
}

func ensurePermissionsManifest(ctx context.Context, cp orchestrator.Host, drivers []storageDriver) error {
	if cp == nil {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	path := autoDeployFile(manifestPermissions)
	want := permissionObjects(drivers)
	got, err := cp.Run(ctx, "cat "+shellQuote(path), nil)
	if err == nil && got == want {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if err := write(ctx, cp, path, want); err != nil {
		return fmt.Errorf("writing Day-0 permissions manifest: %w", err)
	}
	return nil
}

func hasStrictPrefixMatching(d appsv1.DaemonSet) bool {
	for _, c := range d.Spec.Template.Spec.Containers {
		for _, arg := range slices.Concat(c.Command, c.Args) {
			if strings.EqualFold(arg, "--providers.kubernetesingress.strictprefixmatching=true") || strings.EqualFold(arg, "--providers.kubernetesingress.strictprefixmatching") {
				return true
			}
		}
	}
	return false
}

func traefikStrictPrefixReady(d appsv1.DaemonSet) bool {
	if d.DeletionTimestamp != nil || !hasStrictPrefixMatching(d) {
		return false
	}
	st := d.Status
	return d.Generation <= st.ObservedGeneration &&
		st.DesiredNumberScheduled > 0 &&
		st.UpdatedNumberScheduled >= st.DesiredNumberScheduled &&
		st.NumberAvailable >= 1
}

type traefikStrictPrefixStatus int

const (
	traefikStrictPrefixOK traefikStrictPrefixStatus = iota
	traefikStrictPrefixRollingOut
	traefikStrictPrefixMissing
	traefikStrictPrefixAbsent
)

func (a *api) traefikStrictPrefixStatus(ctx context.Context) (traefikStrictPrefixStatus, error) {
	traefik, err := a.client.AppsV1().DaemonSets(kubeSystemNamespace).Get(ctx, traefikName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return traefikStrictPrefixAbsent, nil
	}
	if err != nil {
		return traefikStrictPrefixOK, fmt.Errorf("reading Traefik: %w", err)
	}
	if !hasStrictPrefixMatching(*traefik) {
		return traefikStrictPrefixMissing, nil
	}
	if !traefikStrictPrefixReady(*traefik) {
		return traefikStrictPrefixRollingOut, nil
	}
	return traefikStrictPrefixOK, nil
}

func (a *api) waitTraefikStrictPrefix(ctx context.Context, t *items, canRepair bool) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	err := poll(ctx, servicesTimeout, 2*time.Second, func(ctx context.Context) (bool, error) {
		traefik, err := a.client.AppsV1().DaemonSets(kubeSystemNamespace).Get(ctx, traefikName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			t.are(item{name: "Traefik", state: "installing"})
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("reading Traefik: %w", err)
		}
		if !canRepair && !hasStrictPrefixMatching(*traefik) {
			return false, errTraefikStrictPrefixMissing
		}
		if !traefikStrictPrefixReady(*traefik) {
			t.are(item{name: "Traefik", state: "updating"})
			return false, nil
		}
		t.are(item{name: "Traefik", state: running(traefik.Status.NumberAvailable, traefik.Status.DesiredNumberScheduled), done: true})
		return true, nil
	})
	if errors.Is(err, errNotInTime) {
		return errors.New("Traefik did not finish updating its configuration in time")
	}
	return err
}

const certManagerChartRef = "oci://quay.io/jetstack/charts/cert-manager"

func certManager(version string) string {
	return fmt.Sprintf(`apiVersion: helm.cattle.io/v1
kind: HelmChart
metadata:
  name: %[1]s
  namespace: %[2]s
  labels:
%[3]sspec:
  chart: %[4]s
  version: %[5]q
  targetNamespace: %[6]s
  createNamespace: true
  valuesContent: |-
    crds:
      enabled: true
    enableCertificateOwnerRef: true
`, certManagerName, kubeSystemNamespace, yamlMap(4, versionedSystemLabels(partCertManager, version)), certManagerChartRef, version, certManagerNamespace)
}

const letsEncrypt = "https://acme-v02.api.letsencrypt.org/directory"

func selfSignedIssuerObject() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "ClusterIssuer",
		"metadata": map[string]any{
			"name":   defaultIssuerName,
			"labels": issuerLabels(defaultIssuerName),
		},
		"spec": map[string]any{
			"selfSigned": map[string]any{},
		},
	}}
}

func issuerObject(acme model.ACMEConfig, isPublic bool) *unstructured.Unstructured {
	if !isPublic {
		return selfSignedIssuerObject()
	}
	return acmeIssuerObject(acme, defaultIssuerName, "")
}

const maxCertificateAddresses = 25

var nodeAddressManagedEntries = []objectEntry{
	{gk: schema.GroupKind{Group: "traefik.io", Kind: "IngressRoute"}, namespace: systemNamespace, name: nodeAddressesName},
	{gk: schema.GroupKind{Group: "traefik.io", Kind: "TLSStore"}, namespace: systemNamespace, name: tlsStoreDefaultName},
	{gk: schema.GroupKind{Group: "cert-manager.io", Kind: "Certificate"}, namespace: systemNamespace, name: nodeAddressesName},
	{gk: schema.GroupKind{Group: "cert-manager.io", Kind: "ClusterIssuer"}, name: nodeAddressesName},
}

func addressObjectList(acme model.ACMEConfig, controlPlane netip.Addr, others []netip.Addr) []*unstructured.Unstructured {
	others = slices.DeleteFunc(slices.Clone(others), func(a netip.Addr) bool { return !public(a) })
	named := others
	if public(controlPlane) {
		named = append([]netip.Addr{controlPlane}, others...)
	}
	if len(named) == 0 {
		return nil
	}
	named = named[:min(len(named), maxCertificateAddresses)]
	ips := make([]any, len(named))
	for i, a := range named {
		ips[i] = a.String()
	}
	objs := []*unstructured.Unstructured{
		acmeIssuerObject(acme, nodeAddressesName, "shortlived"),
		{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1",
			"kind":       "Certificate",
			"metadata": map[string]any{
				"name":      nodeAddressesName,
				"namespace": systemNamespace,
				"labels":    systemLabels(partNodeAddresses),
			},
			"spec": map[string]any{
				"secretName": nodeAddressesSecretName,
				"issuerRef": map[string]any{
					"kind": "ClusterIssuer",
					"name": nodeAddressesName,
				},
				"ipAddresses": ips,
			},
		}},
		{Object: map[string]any{
			"apiVersion": "traefik.io/v1alpha1",
			"kind":       "TLSStore",
			"metadata": map[string]any{
				"name":      tlsStoreDefaultName,
				"namespace": systemNamespace,
				"labels":    systemLabels(partNodeAddresses),
			},
			"spec": map[string]any{
				"defaultCertificate": map[string]any{
					"secretName": nodeAddressesSecretName,
				},
			},
		}},
	}
	if len(others) > 0 {
		hosts := make([]string, len(others))
		for i, a := range others {
			hosts[i] = "Host(`" + a.String() + "`)"
		}
		objs = append(objs, consoleIngressRoute(
			nodeAddressesName,
			systemLabels(partNodeAddresses),
			"("+strings.Join(hosts, " || ")+")",
			nil,
			map[string]any{},
		))
	}
	return objs
}

func consoleIngressRoute(name string, labels map[string]any, hostMatch string, extraRoutes []any, tls map[string]any) *unstructured.Unstructured {
	routes := make([]any, 0, 1+len(extraRoutes))
	routes = append(routes, map[string]any{
		"match":    hostMatch + " && (Path(`/console`) || PathPrefix(`/console/`) || PathPrefix(`/api/v1/`))",
		"kind":     "Rule",
		"priority": int64(10000),
		"services": []any{
			map[string]any{
				"name": consoleName,
				"port": "http",
			},
		},
	})
	routes = append(routes, extraRoutes...)
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "traefik.io/v1alpha1",
		"kind":       "IngressRoute",
		"metadata": map[string]any{
			"name":      name,
			"namespace": systemNamespace,
			"labels":    labels,
		},
		"spec": map[string]any{
			"entryPoints": []any{"websecure"},
			"routes":      routes,
			"tls":         tls,
		},
	}}
}

var bootstrapCRDs = []struct {
	gk      schema.GroupKind
	version string
	label   string
}{
	{gk: schema.GroupKind{Group: "cert-manager.io", Kind: "ClusterIssuer"}, version: "v1", label: "cert-manager ClusterIssuer CRD"},
	{gk: schema.GroupKind{Group: "cert-manager.io", Kind: "Certificate"}, version: "v1", label: "cert-manager Certificate CRD"},
	{gk: schema.GroupKind{Group: "traefik.io", Kind: "IngressRoute"}, version: "v1alpha1", label: "Traefik IngressRoute CRD"},
	{gk: schema.GroupKind{Group: "traefik.io", Kind: "TLSStore"}, version: "v1alpha1", label: "Traefik TLSStore CRD"},
	{gk: schema.GroupKind{Group: "traefik.io", Kind: "Middleware"}, version: "v1alpha1", label: "Traefik Middleware CRD"},
}

func (a *api) bootstrapMissing(ctx context.Context) ([]string, error) {
	var missing []string
	ns, err := a.client.CoreV1().Namespaces().Get(ctx, systemNamespace, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		missing = append(missing, systemNamespace+" namespace")
	} else if err != nil {
		return nil, fmt.Errorf("reading %s namespace: %w", systemNamespace, err)
	} else if ns.DeletionTimestamp != nil {
		missing = append(missing, systemNamespace+" namespace")
	}

	webhook, err := a.client.AppsV1().Deployments(certManagerNamespace).Get(ctx, certManagerWebhookName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		missing = append(missing, "cert-manager's webhook")
	} else if err != nil {
		return nil, fmt.Errorf("reading %s deployment: %w", certManagerWebhookName, err)
	} else if webhook.DeletionTimestamp != nil || webhook.Status.AvailableReplicas < 1 {
		missing = append(missing, "cert-manager's webhook")
	} else {
		caMissing := false
		vwc, err := a.client.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(ctx, certManagerWebhookName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
			return nil, fmt.Errorf("reading %s validating webhook: %w", certManagerWebhookName, err)
		}
		if err == nil {
			if len(vwc.Webhooks) == 0 {
				caMissing = true
			}
			for _, wh := range vwc.Webhooks {
				if len(wh.ClientConfig.CABundle) == 0 {
					caMissing = true
					break
				}
			}
		}
		if !caMissing {
			mwc, err := a.client.AdmissionregistrationV1().MutatingWebhookConfigurations().Get(ctx, certManagerWebhookName, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
				return nil, fmt.Errorf("reading %s mutating webhook: %w", certManagerWebhookName, err)
			}
			if err == nil {
				if len(mwc.Webhooks) == 0 {
					caMissing = true
				}
				for _, wh := range mwc.Webhooks {
					if len(wh.ClientConfig.CABundle) == 0 {
						caMissing = true
						break
					}
				}
			}
		}
		if caMissing {
			missing = append(missing, "cert-manager's webhook CA bundle")
		}
	}

	resetDone := false
	for _, crd := range bootstrapCRDs {
		_, err := a.mapper.RESTMappingWithContext(ctx, crd.gk, crd.version)
		if meta.IsNoMatchError(err) && !resetDone {
			a.mapper.ResetWithContext(ctx)
			resetDone = true
			_, err = a.mapper.RESTMappingWithContext(ctx, crd.gk, crd.version)
		}
		if err != nil {
			if meta.IsNoMatchError(err) {
				missing = append(missing, crd.label)
				continue
			}
			return nil, fmt.Errorf("discovering %s: %w", crd.label, err)
		}
	}

	liveVAPs := map[string]bool{}
	if vaps, err := a.client.AdmissionregistrationV1().ValidatingAdmissionPolicies().List(ctx, metav1.ListOptions{}); err == nil {
		for _, v := range vaps.Items {
			if v.DeletionTimestamp == nil {
				liveVAPs[v.Name] = true
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("listing ValidatingAdmissionPolicies: %w", err)
	}

	liveVAPBs := map[string]bool{}
	if vapbs, err := a.client.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().List(ctx, metav1.ListOptions{}); err == nil {
		for _, b := range vapbs.Items {
			if b.DeletionTimestamp == nil {
				liveVAPBs[b.Name] = true
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("listing ValidatingAdmissionPolicyBindings: %w", err)
	}

	for _, vapName := range day0VAPNames() {
		if !liveVAPs[vapName] {
			missing = append(missing, "ValidatingAdmissionPolicy/"+vapName)
		}
		if !liveVAPBs[vapName] {
			missing = append(missing, "ValidatingAdmissionPolicyBinding/"+vapName)
		}
	}
	return missing, nil
}

func bootstrapProgressState(missing []string) string {
	var waiting []string
	if slices.ContainsFunc(missing, func(s string) bool { return strings.HasPrefix(s, systemNamespace) }) {
		waiting = append(waiting, "system namespace")
	}
	if slices.ContainsFunc(missing, func(s string) bool { return strings.HasPrefix(s, "ValidatingAdmissionPolicy") }) {
		waiting = append(waiting, "admission policies")
	}
	if slices.ContainsFunc(missing, func(s string) bool { return strings.HasPrefix(s, "cert-manager") }) {
		waiting = append(waiting, "cert-manager")
	}
	if slices.ContainsFunc(missing, func(s string) bool { return strings.HasPrefix(s, "Traefik") }) {
		waiting = append(waiting, "Traefik")
	}
	if len(waiting) == 0 {
		return ""
	}
	return fmt.Sprintf("%d of 4 ready: waiting for %s", 4-len(waiting), waiting[0])
}

func (a *api) waitBootstrapReady(ctx context.Context, tell func(orchestrator.Progress)) error {
	var (
		missing []string
		lastErr error
		waited  bool
	)
	err := poll(ctx, servicesTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		still, err := a.bootstrapMissing(ctx)
		if err != nil {
			deadlineClobber := len(missing) > 0 && (errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "would exceed context deadline"))
			if !deadlineClobber && (ctx.Err() == nil || (len(missing) == 0 && lastErr == nil)) {
				lastErr = err
			}
			if tell != nil && !waited {
				waited = true
				tell(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: "waiting for cluster services"})
			}
			return false, nil
		}
		lastErr = nil
		missing = still
		if len(missing) > 0 {
			waited = true
			if tell != nil {
				tell(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: bootstrapProgressState(missing)})
			}
			return false, nil
		}
		if waited && tell != nil {
			tell(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: "Ready"})
		}
		return true, nil
	})
	if errors.Is(err, errNotInTime) {
		if lastErr != nil {
			return fmt.Errorf("the cluster isn't ready for certificates: %w", lastErr)
		}
		if len(missing) == 0 {
			return errors.New("the cluster isn't ready for certificates: timed out checking cluster readiness")
		}
		return fmt.Errorf("the cluster isn't ready for certificates: still waiting for %s", strings.Join(missing, ", "))
	}
	return err
}

func (a *api) publicAddresses(ctx context.Context, added model.Node, leaving string) (controlPlane netip.Addr, others []netip.Addr, err error) {
	nodes, err := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return netip.Addr{}, nil, fmt.Errorf("listing the cluster's nodes: %w", err)
	}
	slices.SortStableFunc(nodes.Items, func(x, y corev1.Node) int {
		return cmp.Or(x.CreationTimestamp.Compare(y.CreationTimestamp.Time), strings.Compare(x.Name, y.Name))
	})
	joined := false
	for _, n := range nodes.Items {
		if n.Name == leaving {
			continue
		}
		var address netip.Addr
		for _, said := range n.Status.Addresses {
			if said.Type == corev1.NodeExternalIP {
				if parsed, err := netip.ParseAddr(said.Address); err == nil && public(parsed) {
					address = parsed
					break
				}
			}
		}
		if added.Name != "" && n.Name == added.Name {
			address, joined = added.PublicAddress, true
		}
		switch isControlPlane := n.Labels[controlPlaneRoleLabel] == "true" || (added.Name != "" && n.Name == added.Name && added.ControlPlane); {
		case !public(address) || address == controlPlane || slices.Contains(others, address):
		case isControlPlane && !controlPlane.IsValid():
			controlPlane = address
		default:
			others = append(others, address)
		}
	}
	if added.Name != "" && !joined && added.Name != leaving && public(added.PublicAddress) && added.PublicAddress != controlPlane && !slices.Contains(others, added.PublicAddress) {
		if added.ControlPlane && !controlPlane.IsValid() {
			controlPlane = added.PublicAddress
		} else {
			others = append(others, added.PublicAddress)
		}
	}
	return controlPlane, others, nil
}

func (a *api) nodeAddresses(ctx context.Context, added model.Node, leaving string) ([]netip.Addr, error) {
	var pending []model.Node
	if added.Name != "" {
		pending = []model.Node{added}
	}
	return a.nodeAddressesWithPending(ctx, pending, leaving)
}

func (a *api) nodeAddressesWithPending(ctx context.Context, pending []model.Node, leaving string) ([]netip.Addr, error) {
	nodes, err := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing the cluster's nodes: %w", err)
	}
	pendingByName := make(map[string]model.Node, len(pending))
	for _, p := range pending {
		if p.Name != "" && p.Name != leaving {
			pendingByName[p.Name] = p
		}
	}
	var addrs []netip.Addr
	joined := make(map[string]bool, len(pendingByName))
	for _, n := range nodes.Items {
		if n.Name == leaving {
			continue
		}
		if p, ok := pendingByName[n.Name]; ok {
			joined[n.Name] = true
			addrs = append(addrs, p.PrivateAddress, p.PublicAddress)
		}
		for _, said := range n.Status.Addresses {
			if said.Type == corev1.NodeInternalIP || said.Type == corev1.NodeExternalIP {
				if parsed, err := netip.ParseAddr(said.Address); err == nil {
					addrs = append(addrs, parsed)
				}
			}
		}
	}
	for _, p := range pending {
		if p.Name != "" && p.Name != leaving && !joined[p.Name] {
			addrs = append(addrs, p.PrivateAddress, p.PublicAddress)
		}
	}
	return uniqueIPv4(addrs), nil
}

func (a *api) reconcileAppNetworkPolicies(ctx context.Context, added model.Node, leaving string) error {
	var pending []model.Node
	if added.Name != "" {
		pending = []model.Node{added}
	}
	return a.reconcileAppNetworkPoliciesWithPending(ctx, pending, leaving)
}

func (a *api) reconcileAppNetworkPoliciesWithPending(ctx context.Context, pending []model.Node, leaving string) error {
	nodeIPs, err := a.nodeAddressesWithPending(ctx, pending, leaving)
	if err != nil {
		return err
	}
	if err := a.reconcileServerNetworkPolicyNodes(ctx, nodeIPs); err != nil {
		return err
	}
	if err := a.reconcileBuilderNetworkPolicyNodes(ctx, nodeIPs); err != nil {
		return err
	}
	apps, err := a.appNamespaces(ctx)
	if err != nil {
		return err
	}
	var refs []model.AppRef
	for _, space := range apps {
		if !space.terminating {
			refs = append(refs, space.ref)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	slices.SortFunc(refs, model.AppRef.Compare)
	return each(ctx, len(refs), 16, func(ctx context.Context, i int) error {
		ref := refs[i]
		np := networkPolicy(ref, nodeIPs)
		err := a.objects().putApp(ctx, ref, np)
		if err == nil || apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) || isGone(err, "namespaces") || errors.Is(err, errObjectTerminating) {
			return nil
		}
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			ns, gerr := a.client.CoreV1().Namespaces().Get(ctx, namespaceOf(ref), metav1.GetOptions{})
			if apierrors.IsNotFound(gerr) || (gerr == nil && ns.DeletionTimestamp != nil) {
				return nil
			}
		}
		return fmt.Errorf("reconciling network policy for %s: %w", ref, err)
	})
}

func (b *Backend) reconcileCertificates(ctx context.Context, a *api, acme model.ACMEConfig, added model.Node, leaving string) (bool, error) {
	controlPlane, others, err := a.publicAddresses(ctx, added, leaving)
	if err != nil {
		return false, err
	}
	rec := a.objects()
	hasPublic := controlPlane.IsValid() || len(others) > 0
	issuer := issuerObject(acme, hasPublic)
	objs := addressObjectList(acme, controlPlane, others)
	if !hasPublic {
		if hasPrivateCA, cerr := a.hasPrivateServerTLSCA(ctx); cerr != nil {
			return false, fmt.Errorf("checking private server TLS CA: %w", cerr)
		} else if hasPrivateCA {
			objs = append(objs, privateDefaultTLSStoreObject())
		}
	}
	checkObjs := make([]*unstructured.Unstructured, 0, 1+len(objs))
	checkObjs = append(checkObjs, issuer)
	checkObjs = append(checkObjs, objs...)
	if err := rec.preflight(ctx, checkObjs, refuseClusterTerminating); err != nil {
		return false, fmt.Errorf("applying the issuer: %w", err)
	}
	if err := rec.put(ctx, issuer, putOptions{
		check:    refuseClusterTerminating,
		preApply: replaceClusterIssuerSpecIfNeeded,
	}); err != nil {
		return true, fmt.Errorf("applying the issuer: %w", err)
	}
	for _, obj := range objs {
		opts := putOptions{check: refuseClusterTerminating}
		if obj.GetKind() == "ClusterIssuer" {
			opts.preApply = replaceClusterIssuerSpecIfNeeded
		}
		if err := rec.put(ctx, obj, opts); err != nil {
			return true, fmt.Errorf("applying the certificate of the nodes' addresses: %w", err)
		}
	}
	if err := rec.pruneOwned(ctx, nodeAddressManagedEntries, entriesOf(objs), func(o metav1.Object) bool {
		return ownedBySystem(o, partNodeAddresses)
	}, func(e objectEntry, err error) error {
		return fmt.Errorf("removing %s: %w", e.kindAndName(), err)
	}); err != nil {
		return true, err
	}
	return true, nil
}

const (
	consoleReadyTimeout = 5 * time.Minute
	consoleStateRead    = 5 * time.Second
)

func (a *api) reconcileServerNetworkPolicyNodes(ctx context.Context, nodeIPs []netip.Addr) error {
	existing, err := a.client.NetworkingV1().NetworkPolicies(systemNamespace).Get(ctx, consoleName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading server network policy: %w", err)
	}
	if existing == nil || existing.DeletionTimestamp != nil {
		return nil
	}
	var cpAddrs []netip.Addr
	var registryCP netip.Addr
	for _, rule := range existing.Spec.Egress {
		hasAPI := false
		hasReg := false
		for _, port := range rule.Ports {
			if port.Port == nil {
				continue
			}
			switch port.Port.IntVal {
			case 6443:
				hasAPI = true
			case defaultRegistryPort:
				hasReg = true
			}
		}
		if !hasAPI && !hasReg {
			continue
		}
		for _, peer := range rule.To {
			if peer.IPBlock == nil || peer.IPBlock.CIDR == "0.0.0.0/0" {
				continue
			}
			pfx, perr := netip.ParsePrefix(peer.IPBlock.CIDR)
			if perr != nil || !pfx.Addr().Is4() || pfx.Bits() != 32 {
				continue
			}
			if hasAPI {
				cpAddrs = append(cpAddrs, pfx.Addr())
			}
			if hasReg {
				registryCP = pfx.Addr()
			}
		}
	}
	np := serverNetworkPolicyObject(cpAddrs, registryCP, nodeIPs...)
	return a.objects().put(ctx, np, putOptions{check: refuseClusterTerminating})
}

func systemObjects(controlPlane netip.Addr, extraExcluded ...netip.Addr) string {
	apiserverRule := ""
	excludedSet := map[string]struct{}{}
	if cp := controlPlane.Unmap(); cp.Is4() {
		apiserverRule = fmt.Sprintf(`    - to:
        - ipBlock:
            cidr: %s/32
      ports:
        - protocol: TCP
          port: 6443
        - protocol: TCP
          port: %d
`, cp.String(), defaultRegistryPort)
		excludedSet[cp.String()+"/32"] = struct{}{}
	}
	for _, raw := range extraExcluded {
		if u := raw.Unmap(); u.Is4() {
			excludedSet[u.String()+"/32"] = struct{}{}
		}
	}
	var cpExceptBuf strings.Builder
	for _, cidr := range slices.Sorted(maps.Keys(excludedSet)) {
		fmt.Fprintf(&cpExceptBuf, "              - %s\n", cidr)
	}
	cpExcept := cpExceptBuf.String()
	sysNSLabels := yamlMap(4, systemNamespaceLabels())
	buildsNSLabels := yamlMap(4, buildsNamespaceLabels())
	sysLabels := yamlMap(4, systemLabels(partSystem))
	buildsLabels := yamlMap(4, systemLabels(partBuilds))
	conLabels := yamlMap(4, systemLabels(partConsole))
	conSel := yamlMap(6, consoleSelector())
	conPeerSel := yamlMap(14, consoleSelector())
	kubeSysNS := yamlMap(14, namespaceSelectorLabels(kubeSystemNamespace))
	sysNSSelector := yamlMap(14, namespaceSelectorLabels(systemNamespace))
	buildsNSSelector := yamlMap(14, namespaceSelectorLabels(buildsNamespace))
	traefikPeer := yamlMap(14, traefikPeerSelector())
	dnsPeer := yamlMap(14, kubeDNSPeerSelector())
	solverSel := yamlMap(6, solverSelector())
	return fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: %[1]s
  labels:
%[13]s---
apiVersion: v1
kind: Namespace
metadata:
  name: %[15]s
  labels:
%[16]s---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: %[12]s
  namespace: %[15]s
  labels:
%[17]sspec:
  podSelector: {}
  policyTypes:
    - Ingress
    - Egress
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: %[18]s
  namespace: %[15]s
  labels:
%[17]sspec:
  podSelector: {}
  policyTypes:
    - Egress
  egress:
    - to:
        - namespaceSelector:
            matchLabels:
%[8]s          podSelector:
            matchLabels:
%[10]s      ports:
        - protocol: UDP
          port: 53
        - protocol: TCP
          port: 53
    - to:
        - namespaceSelector:
            matchLabels:
%[19]s          podSelector:
            matchLabels:
%[20]s      ports:
        - protocol: TCP
          port: %[21]d
    - to:
        - ipBlock:
            cidr: 0.0.0.0/0
            except:
              - 10.42.0.0/16
              - 10.43.0.0/16
              - 169.254.0.0/16
%[14]s      ports:
        - protocol: TCP
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: %[12]s
  namespace: %[1]s
  labels:
%[5]sspec:
  podSelector: {}
  policyTypes:
    - Ingress
    - Egress
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: %[2]s
  namespace: %[1]s
  labels:
%[6]sspec:
  podSelector:
    matchLabels:
%[7]s  policyTypes:
    - Ingress
    - Egress
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
%[8]s          podSelector:
            matchLabels:
%[9]s      ports:
        - protocol: TCP
          port: 8080
    - from:
        - namespaceSelector:
            matchLabels:
%[22]s      ports:
        - protocol: TCP
          port: %[21]d
  egress:
    - to:
        - namespaceSelector:
            matchLabels:
%[8]s          podSelector:
            matchLabels:
%[10]s      ports:
        - protocol: UDP
          port: 53
        - protocol: TCP
          port: 53
%[3]s    - to:
        - ipBlock:
            cidr: 0.0.0.0/0
            except:
              - 10.42.0.0/16
              - 10.43.0.0/16
              - 169.254.0.0/16
%[14]s      ports:
        - protocol: TCP
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: %[4]s
  namespace: %[1]s
  labels:
%[5]sspec:
  podSelector:
    matchLabels:
%[11]s  policyTypes:
    - Ingress
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
%[8]s          podSelector:
            matchLabels:
%[9]s      ports:
        - protocol: TCP
          port: 8089
`, systemNamespace, consoleName, apiserverRule, http01SolverPolicyName, sysLabels, conLabels, conSel, kubeSysNS, traefikPeer, dnsPeer, solverSel, defaultDenyPolicyName, sysNSLabels, cpExcept, buildsNamespace, buildsNSLabels, buildsLabels, buildNetworkPolicyName, sysNSSelector, conPeerSel, builderPort, buildsNSSelector)
}

func serverNetworkPolicyObject(addresses []netip.Addr, registryCP netip.Addr, extraExcluded ...netip.Addr) *unstructured.Unstructured {
	egress := []any{
		map[string]any{
			"to": []any{
				map[string]any{
					"namespaceSelector": map[string]any{"matchLabels": namespaceSelectorLabels(kubeSystemNamespace)},
					"podSelector":       map[string]any{"matchLabels": kubeDNSPeerSelector()},
				},
			},
			"ports": []any{
				map[string]any{"protocol": "UDP", "port": int64(53)},
				map[string]any{"protocol": "TCP", "port": int64(53)},
			},
		},
	}
	regAddr := registryCP.Unmap()
	seen := map[netip.Addr]bool{}
	for _, raw := range addresses {
		cp := raw.Unmap()
		if !cp.Is4() || seen[cp] {
			continue
		}
		seen[cp] = true
		ports := []any{
			map[string]any{"protocol": "TCP", "port": int64(6443)},
		}
		if regAddr.Is4() && cp == regAddr {
			ports = append(ports, map[string]any{"protocol": "TCP", "port": int64(defaultRegistryPort)})
		}
		egress = append(egress, map[string]any{
			"to": []any{
				map[string]any{"ipBlock": map[string]any{"cidr": cp.String() + "/32"}},
			},
			"ports": ports,
		})
	}
	if regAddr.Is4() && !seen[regAddr] {
		egress = append(egress, map[string]any{
			"to": []any{
				map[string]any{"ipBlock": map[string]any{"cidr": regAddr.String() + "/32"}},
			},
			"ports": []any{
				map[string]any{"protocol": "TCP", "port": int64(defaultRegistryPort)},
			},
		})
	}
	except := []any{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16"}
	excludedSet := map[string]struct{}{}
	for cp := range seen {
		excludedSet[cp.String()+"/32"] = struct{}{}
	}
	if regAddr.Is4() {
		excludedSet[regAddr.String()+"/32"] = struct{}{}
	}
	for _, raw := range extraExcluded {
		if u := raw.Unmap(); u.Is4() {
			excludedSet[u.String()+"/32"] = struct{}{}
		}
	}
	for _, cidr := range slices.Sorted(maps.Keys(excludedSet)) {
		except = append(except, cidr)
	}
	egress = append(egress, map[string]any{
		"to": []any{
			map[string]any{
				"ipBlock": map[string]any{
					"cidr":   "0.0.0.0/0",
					"except": except,
				},
			},
		},
		"ports": []any{
			map[string]any{"protocol": "TCP"},
		},
	})
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      consoleName,
			"namespace": systemNamespace,
			"labels":    systemLabels(partConsole),
		},
		"spec": map[string]any{
			"podSelector": map[string]any{"matchLabels": consoleSelector()},
			"policyTypes": []any{"Ingress", "Egress"},
			"ingress": []any{
				map[string]any{
					"from": []any{
						map[string]any{
							"namespaceSelector": map[string]any{"matchLabels": namespaceSelectorLabels(kubeSystemNamespace)},
							"podSelector":       map[string]any{"matchLabels": traefikPeerSelector()},
						},
					},
					"ports": []any{
						map[string]any{"protocol": "TCP", "port": int64(8080)},
					},
				},
				map[string]any{
					"from": []any{
						map[string]any{
							"namespaceSelector": map[string]any{"matchLabels": namespaceSelectorLabels(buildsNamespace)},
						},
					},
					"ports": []any{
						map[string]any{"protocol": "TCP", "port": int64(builderPort)},
					},
				},
			},
			"egress": egress,
		},
	}}
}

func ensureSystemNamespacePSALabels(ctx context.Context, a *api) error {
	ns, err := a.client.CoreV1().Namespaces().Get(ctx, systemNamespace, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if ns.DeletionTimestamp != nil {
		return errObjectTerminating
	}
	want := systemNamespaceLabels()
	needsUpdate := false
	for k, v := range want {
		s, _ := v.(string)
		if ns.Labels[k] != s {
			needsUpdate = true
			break
		}
	}
	if !needsUpdate {
		return nil
	}
	updated := ns.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	for k, v := range want {
		s, _ := v.(string)
		updated.Labels[k] = s
	}
	_, err = a.client.CoreV1().Namespaces().Update(ctx, updated, metav1.UpdateOptions{})
	return err
}

var consoleIngressEntry = objectEntry{
	gk:        schema.GroupKind{Group: "traefik.io", Kind: "IngressRoute"},
	namespace: systemNamespace,
	name:      consoleName,
}

func serverRegistrySecretObject(reg *model.ServerRegistryTLS) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      serverRegistrySecretName,
			"namespace": systemNamespace,
			"labels":    systemLabels(partConsole),
		},
		"type": "Opaque",
		"data": map[string]any{
			"address":   base64.StdEncoding.EncodeToString([]byte(reg.Address)),
			"ca.crt":    base64.StdEncoding.EncodeToString(reg.CACert),
			"admin.crt": base64.StdEncoding.EncodeToString(reg.AdminCert),
			"admin.key": base64.StdEncoding.EncodeToString(reg.AdminKey),
			"node.crt":  base64.StdEncoding.EncodeToString(reg.NodeCert),
			"node.key":  base64.StdEncoding.EncodeToString(reg.NodeKey),
		},
	}}
}

func consoleObjectList(console model.ConsoleSpec, addresses []netip.Addr) []*unstructured.Unstructured {
	var hosts []string
	for _, a := range addresses {
		if !a.IsValid() || a.Zone() != "" {
			continue
		}
		hosts = append(hosts, "Host(`"+a.String()+"`)")
	}
	labels := func() map[string]any {
		return versionedSystemLabels(partConsole, console.Version)
	}
	objs := []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ServiceAccount",
			"metadata": map[string]any{
				"name":      consoleName,
				"namespace": systemNamespace,
				"labels":    labels(),
			},
		}},
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "PersistentVolumeClaim",
			"metadata": map[string]any{
				"name":      serverDataPVCName,
				"namespace": systemNamespace,
				"labels":    systemLabels(partConsole),
			},
			"spec": map[string]any{
				"storageClassName": localStorageClass,
				"accessModes":      []any{"ReadWriteOnce"},
				"resources": map[string]any{
					"requests": map[string]any{
						"storage": serverDataSize,
					},
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      consoleName,
				"namespace": systemNamespace,
				"labels":    labels(),
			},
			"spec": map[string]any{
				"replicas": int64(1),
				"strategy": map[string]any{
					"type": "Recreate",
				},
				"selector": map[string]any{
					"matchLabels": consoleSelector(),
				},
				"template": map[string]any{
					"metadata": map[string]any{
						"labels": labels(),
					},
					"spec": map[string]any{
						"serviceAccountName": consoleName,
						"nodeSelector": map[string]any{
							controlPlaneRoleLabel: "true",
						},
						"securityContext": map[string]any{
							"runAsNonRoot": true,
							"runAsUser":    int64(65532),
							"runAsGroup":   int64(65532),
							"fsGroup":      int64(65532),
							"seccompProfile": map[string]any{
								"type": "RuntimeDefault",
							},
						},
						"containers": []any{
							map[string]any{
								"name":  consoleContainer,
								"image": console.Image,
								"securityContext": map[string]any{
									"runAsNonRoot":             true,
									"runAsUser":                int64(65532),
									"readOnlyRootFilesystem":   true,
									"allowPrivilegeEscalation": false,
									"capabilities": map[string]any{
										"drop": []any{"ALL"},
									},
								},
								"ports": []any{
									map[string]any{
										"name":          "http",
										"containerPort": int64(8080),
									},
									map[string]any{
										"name":          "builder",
										"containerPort": int64(builderPort),
									},
								},
								"readinessProbe": map[string]any{
									"httpGet": map[string]any{
										"path": "/api/v1/healthz",
										"port": "http",
									},
								},
								"volumeMounts": []any{
									map[string]any{
										"name":      "run",
										"mountPath": "/run/server",
									},
									map[string]any{
										"name":      "data",
										"mountPath": "/var/lib/moostack",
									},
									map[string]any{
										"name":      "registry",
										"mountPath": serverRegistryMountPath,
										"readOnly":  true,
									},
								},
							},
						},
						"volumes": []any{
							map[string]any{
								"name": "run",
								"emptyDir": map[string]any{
									"medium": "Memory",
								},
							},
							map[string]any{
								"name": "data",
								"persistentVolumeClaim": map[string]any{
									"claimName": serverDataPVCName,
								},
							},
							map[string]any{
								"name": "registry",
								"secret": map[string]any{
									"secretName":  serverRegistrySecretName,
									"optional":    true,
									"defaultMode": int64(0o400),
								},
							},
						},
					},
				},
			},
		}},
		{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Service",
			"metadata": map[string]any{
				"name":      consoleName,
				"namespace": systemNamespace,
				"labels":    labels(),
			},
			"spec": map[string]any{
				"selector": consoleSelector(),
				"ports": []any{
					map[string]any{
						"name":       "http",
						"port":       int64(80),
						"targetPort": "http",
					},
					map[string]any{
						"name":       "builder",
						"port":       int64(builderPort),
						"targetPort": "builder",
					},
				},
			},
		}},
	}
	if console.Registry != nil {
		regSec := serverRegistrySecretObject(console.Registry)
		h := sha256.New()
		h.Write([]byte(console.Registry.Address))
		h.Write([]byte{0})
		h.Write(console.Registry.CACert)
		h.Write([]byte{0})
		h.Write(console.Registry.AdminCert)
		h.Write([]byte{0})
		h.Write(console.Registry.AdminKey)
		h.Write([]byte{0})
		h.Write(console.Registry.NodeCert)
		h.Write([]byte{0})
		h.Write(console.Registry.NodeKey)
		regHash := hex.EncodeToString(h.Sum(nil))[:secretHashHexLen]
		for _, o := range objs {
			if o.GetKind() == "Deployment" && o.GetName() == consoleName {
				_ = unstructured.SetNestedField(o.Object, regHash, "spec", "template", "metadata", "annotations", annotationRegistrySecretHash)
				break
			}
		}
		objs = append([]*unstructured.Unstructured{regSec}, objs...)
	}
	if len(hosts) > 0 {
		objs = append(objs, consoleIngressRoute(
			consoleName,
			labels(),
			"("+strings.Join(hosts, " || ")+")",
			nil,
			map[string]any{},
		))
	}
	return objs
}

func (a *api) readConsoleState(ctx context.Context) (model.ComponentState, error) {
	d, err := a.client.AppsV1().Deployments(systemNamespace).Get(ctx, consoleName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return model.ComponentState{}, nil
	}
	if err != nil {
		return model.ComponentState{}, fmt.Errorf("reading %s deployment: %w", consoleName, err)
	}
	if d.DeletionTimestamp != nil || !ownedBySystem(d, consoleName) || d.Status.AvailableReplicas < 1 {
		return model.ComponentState{}, nil
	}
	if waiting, rollErr := deploymentRollingOut(*d); rollErr != nil || waiting != "" {
		return model.ComponentState{}, nil
	}
	var image string
	if len(d.Spec.Template.Spec.Containers) > 0 {
		image = d.Spec.Template.Spec.Containers[0].Image
	}
	return model.ComponentState{
		Version: versionOf(d),
		Image:   image,
	}, nil
}

func (b *Backend) RunConsole(ctx context.Context, console model.ConsoleSpec, addresses []netip.Addr, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.runConsole(ctx, console, addresses, tell))
}

func (b *Backend) runConsole(ctx context.Context, console model.ConsoleSpec, addresses []netip.Addr, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	if !isSafeConsoleImageRef(console.Image) {
		return fmt.Errorf("console image %q is invalid", console.Image)
	}
	if console.Registry != nil {
		if err := console.Registry.Validate(); err != nil {
			return fmt.Errorf("server registry credentials: %w", err)
		}
	}
	b.mu.Lock()
	hasConn := b.api != nil || b.host != nil
	b.mu.Unlock()
	if !hasConn {
		return errNoControlPlane
	}
	tell(orchestrator.Progress{Step: orchestrator.WaitingForConsole})
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	objs := consoleObjectList(console, addresses)
	permObjs := permissionObjectList(b.storageDrivers())
	policyAddrs := append([]netip.Addr(nil), addresses...)
	cpPriv := b.clusterSnapshot().ControlPlane
	if cpPriv.IsValid() {
		policyAddrs = append(policyAddrs, cpPriv)
	} else {
		for _, a := range addresses {
			if u := a.Unmap(); u.Is4() && !public(u) {
				cpPriv = u
				break
			}
		}
		if !cpPriv.IsValid() && console.Registry != nil {
			if host, _, err := net.SplitHostPort(console.Registry.Address); err == nil {
				if addr, err := netip.ParseAddr(host); err == nil && addr.Unmap().Is4() {
					cpPriv = addr.Unmap()
				}
			}
		}
	}
	nodeIPs, err := a.nodeAddressesWithPending(ctx, b.effectivePendingNodes(ctx, model.Node{}, ""), "")
	if err != nil {
		return fmt.Errorf("applying the console's objects: %w", err)
	}
	netpol := serverNetworkPolicyObject(policyAddrs, cpPriv, nodeIPs...)
	buildsObjs := buildsSystemObjects(nodeIPs)
	rec := a.objects()
	if err := ensureSystemNamespacePSALabels(ctx, a); err != nil {
		return fmt.Errorf("applying the console's objects: %w", err)
	}
	allObjs := make([]*unstructured.Unstructured, 0, 1+len(buildsObjs)+len(permObjs)+len(objs))
	allObjs = append(allObjs, netpol)
	allObjs = append(allObjs, buildsObjs...)
	allObjs = append(allObjs, permObjs...)
	allObjs = append(allObjs, objs...)
	if err := rec.preflight(ctx, allObjs, refuseClusterTerminating); err != nil {
		return fmt.Errorf("applying the console's objects: %w", err)
	}
	if err := rec.put(ctx, netpol, putOptions{check: refuseClusterTerminating}); err != nil {
		return fmt.Errorf("applying the console's objects: %w", err)
	}
	for _, obj := range buildsObjs {
		if err := rec.put(ctx, obj, putOptions{check: refuseClusterTerminating}); err != nil {
			return fmt.Errorf("applying the console's objects: %w", err)
		}
	}
	cpHost, _ := b.controlPlane()
	if err := ensurePermissionsManifest(ctx, cpHost, b.storageDrivers()); err != nil {
		return fmt.Errorf("applying the console's objects: %w", err)
	}
	for _, obj := range permObjs {
		if err := rec.put(ctx, obj, putOptions{check: refuseClusterTerminating}); err != nil {
			return fmt.Errorf("applying the console's objects: %w", err)
		}
	}
	for _, obj := range objs {
		if err := rec.put(ctx, obj, putOptions{check: refuseClusterTerminating}); err != nil {
			return fmt.Errorf("applying the console's objects: %w", err)
		}
	}
	if cpPriv.IsValid() {
		if err := b.ensurePrivateServerTLS(ctx, a, cpPriv); err != nil {
			return fmt.Errorf("applying private server TLS: %w", err)
		}
	}
	if !hasEntry(entriesOf(objs), consoleIngressEntry) {
		if err := rec.deleteOwned(ctx, consoleIngressEntry, func(o metav1.Object) bool {
			return ownedBySystem(o, partConsole)
		}); err != nil {
			return fmt.Errorf("applying the console's objects: %w", err)
		}
	}
	state := func(text string) {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: text})
	}
	wantVersion := labelSafeVersion(console.Version)
	deployments := a.client.AppsV1().Deployments(systemNamespace)
	waiting := "its deployment wasn't read in time"
	err = poll(ctx, consoleReadyTimeout, time.Second, func(ctx context.Context) (bool, error) {
		d, err := deployments.Get(ctx, consoleName, metav1.GetOptions{})
		if err != nil {
			if ctx.Err() == nil {
				waiting = "its deployment can't be read: " + err.Error()
			}
			return false, nil
		}
		if d.DeletionTimestamp != nil {
			waiting = "its deployment is being deleted"
			return false, nil
		}
		if len(d.Spec.Template.Spec.Containers) == 0 || d.Spec.Template.Spec.Containers[0].Image != console.Image {
			waiting = "its deployment image was changed concurrently"
			return false, nil
		}
		if wantVersion != "" && versionOf(d) != wantVersion {
			waiting = "its deployment version was changed concurrently"
			return false, nil
		}
		w, err := deploymentRollingOut(*d)
		if err != nil {
			return false, err
		}
		if w == "" && d.Status.AvailableReplicas < 1 {
			w = fmt.Sprintf("deployment %s: 0 replicas are available", consoleName)
		}
		waiting = w
		if w == "" {
			return true, nil
		}
		bounded, cancel := context.WithTimeout(ctx, consoleStateRead)
		defer cancel()
		if far, err := a.consoleState(bounded, *d); err == nil && far != "" {
			state(far)
		}
		return false, nil
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("the console isn't ready: %s\n%s", waiting, a.diagnostics(ctx, systemNamespace))
	}
	if err != nil {
		return fmt.Errorf("the console isn't ready: %w", err)
	}
	return nil
}

func (a *api) consoleState(ctx context.Context, d appsv1.Deployment) (string, error) {
	selector := metav1.ListOptions{LabelSelector: consoleSelectorString()}
	sets, err := a.client.AppsV1().ReplicaSets(systemNamespace).List(ctx, selector)
	if err != nil {
		return "", err
	}
	pods, err := a.client.CoreV1().Pods(systemNamespace).List(ctx, selector)
	if err != nil {
		return "", err
	}
	r := deploymentReplicas(d, sets.Items, pods.Items)
	var pulling map[types.UID]bool
	if slices.ContainsFunc(r.behind, isCreating) {
		if pulling, err = a.pulling(ctx, systemNamespace); err != nil {
			return "", err
		}
	}
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	return r.why(want, pulling), nil
}

var consoleHostManagedEntries = []objectEntry{
	{gk: schema.GroupKind{Group: "traefik.io", Kind: "IngressRoute"}, namespace: systemNamespace, name: consoleHostName},
	{gk: schema.GroupKind{Group: "traefik.io", Kind: "Middleware"}, namespace: systemNamespace, name: consoleHostName},
	{gk: schema.GroupKind{Group: "cert-manager.io", Kind: "Certificate"}, namespace: systemNamespace, name: consoleHostName},
}

func ownedByConsoleHost(o metav1.Object) bool {
	return ownedBySystem(o, partConsole) && o.GetLabels()[componentLabel] == componentHost
}

func consoleHostObjectList(host string) []*unstructured.Unstructured {
	if host == "" {
		return nil
	}
	labels := func() map[string]any {
		return systemLabels(partConsole, componentHost)
	}
	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": "cert-manager.io/v1",
			"kind":       "Certificate",
			"metadata": map[string]any{
				"name":      consoleHostName,
				"namespace": systemNamespace,
				"labels":    labels(),
			},
			"spec": map[string]any{
				"secretName": consoleHostSecretName,
				"issuerRef": map[string]any{
					"kind": "ClusterIssuer",
					"name": defaultIssuerName,
				},
				"dnsNames": []any{host},
			},
		}},
		consoleIngressRoute(
			consoleHostName,
			labels(),
			"Host(`"+host+"`)",
			[]any{
				map[string]any{
					"match":    "Host(`" + host + "`) && Path(`/`)",
					"kind":     "Rule",
					"priority": int64(10000),
					"middlewares": []any{
						map[string]any{
							"name": consoleHostName,
						},
					},
					"services": []any{
						map[string]any{
							"name": consoleName,
							"port": "http",
						},
					},
				},
			},
			map[string]any{
				"secretName": consoleHostSecretName,
			},
		),
		{Object: map[string]any{
			"apiVersion": "traefik.io/v1alpha1",
			"kind":       "Middleware",
			"metadata": map[string]any{
				"name":      consoleHostName,
				"namespace": systemNamespace,
				"labels":    labels(),
			},
			"spec": map[string]any{
				"redirectRegex": map[string]any{
					"regex":       `^https://([^/?#]+)/(\?.*)?$`,
					"replacement": "https://${1}/console/",
				},
			},
		}},
	}
}

func (b *Backend) ServeConsoleAt(ctx context.Context, host string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if host != "" {
		if err := model.CheckHost(host); err != nil {
			return err
		}
	}
	a, err := b.connect(ctx)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	rec := a.objects()
	if host == "" {
		for _, entry := range consoleHostManagedEntries {
			if err := rec.deleteOwned(ctx, entry, ownedByConsoleHost); err != nil {
				return causeIfEnded(ctx, fmt.Errorf("removing the console's objects at its host: %w", err))
			}
		}
		return nil
	}
	objs := consoleHostObjectList(host)
	if err := rec.preflight(ctx, objs, refuseClusterTerminating); err != nil {
		return causeIfEnded(ctx, fmt.Errorf("applying the console's objects at %s: %w", host, err))
	}
	for _, obj := range objs {
		if err := rec.put(ctx, obj, putOptions{check: refuseClusterTerminating}); err != nil {
			return causeIfEnded(ctx, fmt.Errorf("applying the console's objects at %s: %w", host, err))
		}
	}
	return nil
}

func (b *Backend) ConsoleToken(ctx context.Context) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	token, err := b.serverToken(ctx, "server", "token")
	return token, causeIfEnded(ctx, err)
}

func (b *Backend) ServerAPIToken(ctx context.Context) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	token, err := b.serverToken(ctx, "server", "token", "-api")
	return token, causeIfEnded(ctx, err)
}

func (b *Backend) serverToken(ctx context.Context, command ...string) (string, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return "", err
	}
	pods, err := a.client.CoreV1().Pods(systemNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: consoleSelectorString(),
		FieldSelector: "status.phase=" + string(corev1.PodRunning),
	})
	if err != nil {
		return "", fmt.Errorf("listing the server's pods: %w", err)
	}
	for _, p := range pods.Items {
		if p.DeletionTimestamp == nil {
			out, err := a.exec(ctx, systemNamespace, p.Name, consoleContainer, command...)
			return strings.TrimSpace(out), err
		}
	}
	return "", errors.New("the server isn't running")
}

func (b *Backend) BackfillAppExecAccess(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.backfillAppExecAccess(ctx))
}

func (b *Backend) backfillAppExecAccess(ctx context.Context) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if err := a.objects().put(ctx, staticAppManagerClusterRoleObject(), putOptions{check: refuseClusterTerminating}); err != nil {
		if !apierrors.IsForbidden(err) {
			return fmt.Errorf("ensuring app manager cluster role: %w", err)
		}
		if _, getErr := a.client.RbacV1().ClusterRoles().Get(ctx, appManagerClusterRoleName, metav1.GetOptions{}); getErr != nil {
			return fmt.Errorf("ensuring app manager cluster role: %w", err)
		}
	}
	apps, err := a.appNamespaces(ctx)
	if err != nil {
		return err
	}
	var refs []model.AppRef
	for _, space := range apps {
		if !space.terminating {
			refs = append(refs, space.ref)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	slices.SortFunc(refs, model.AppRef.Compare)
	return each(ctx, len(refs), 16, func(ctx context.Context, i int) error {
		ref := refs[i]
		ns := namespaceOf(ref)
		rb := serverAppRoleBinding(ref)
		err := a.objects().putApp(ctx, ref, rb)
		if err != nil {
			if apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) || isGone(err, "namespaces") {
				return nil
			}
			if errors.Is(err, errObjectTerminating) || apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				liveNS, gerr := a.client.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
				if apierrors.IsNotFound(gerr) || (gerr == nil && liveNS.DeletionTimestamp != nil) {
					return nil
				}
			}
			return fmt.Errorf("backfilling server app access for %s: %w", ref, err)
		}
		if err := a.waitServerAppAccessReady(ctx, ns); err != nil {
			return fmt.Errorf("verifying server app access for %s: %w", ref, err)
		}
		if delErr := a.client.RbacV1().RoleBindings(ns).Delete(ctx, serverExecRoleBindingName, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
			if apierrors.HasStatusCause(delErr, corev1.NamespaceTerminatingCause) || isGone(delErr, "namespaces") {
				return nil
			}
			return fmt.Errorf("removing legacy exec role binding for %s: %w", ref, delErr)
		}
		return nil
	})
}

func (a *api) waitServerAppAccessReady(ctx context.Context, ns string) error {
	checks := []authorizationv1.ResourceAttributes{
		{Namespace: ns, Verb: "create", Resource: "pods", Subresource: "exec"},
		{Namespace: ns, Verb: "create", Resource: "secrets"},
	}
	var lastErr error
	err := poll(ctx, rbacPropagationTimeout, 50*time.Millisecond, func(ctx context.Context) (bool, error) {
		for i := range checks {
			sar, err := a.client.AuthorizationV1().SubjectAccessReviews().Create(ctx, &authorizationv1.SubjectAccessReview{
				Spec: authorizationv1.SubjectAccessReviewSpec{
					User:               serverServiceAccountUser,
					ResourceAttributes: &checks[i],
				},
			}, metav1.CreateOptions{})
			if apierrors.IsForbidden(err) {
				return true, a.waitSelfAppAccessReady(ctx, ns)
			}
			if apierrors.IsNotFound(err) || apierrors.IsMethodNotSupported(err) {
				return true, nil
			}
			if err != nil {
				if isTransientRBACCheckError(err) {
					lastErr = err
					return false, nil
				}
				return false, err
			}
			lastErr = nil
			if !sar.Status.Allowed {
				return false, nil
			}
		}
		return true, nil
	})
	if errors.Is(err, errNotInTime) {
		if lastErr != nil {
			return fmt.Errorf("server RBAC permissions in %s did not propagate in time: %w", ns, lastErr)
		}
		return fmt.Errorf("server RBAC permissions in %s did not propagate in time", ns)
	}
	return err
}
