package k3s

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const issuer = "moostack"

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
	iss, err := a.dynamic.Resource(clusterIssuers).Get(ctx, issuer, metav1.GetOptions{})
	if absent(err) != nil {
		return nil, nil, err
	}
	if err == nil && conditionIs(iss, "Ready", "True") {
		certificates.state, certificates.done = "ready", true
	} else {
		waiting := "the issuer " + issuer
		if iss != nil {
			if reason := conditionMessage(iss, "Ready"); reason != "" {
				waiting += " (" + reason + ")"
			}
		}
		missing = append(missing, waiting)
	}

	certManager := item{name: "cert-manager", state: "installing"}
	webhook, err := a.client.AppsV1().Deployments("cert-manager").Get(ctx, "cert-manager-webhook", metav1.GetOptions{})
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
	traefik, err := a.client.AppsV1().DaemonSets("kube-system").Get(ctx, "traefik", metav1.GetOptions{})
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

	ports, err := a.client.CoreV1().Pods("kube-system").List(ctx, metav1.ListOptions{
		LabelSelector: "svccontroller.k3s.cattle.io/svcname=traefik",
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

const traefikConfig = `apiVersion: helm.cattle.io/v1
kind: HelmChartConfig
metadata:
  name: traefik
  namespace: kube-system
spec:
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
`

func ensureTraefikConfig(ctx context.Context, cp orchestrator.Host) error {
	if cp == nil {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	path := autoDeployFile("traefik-config")
	got, err := cp.Run(ctx, "cat "+shellQuote(path), nil)
	if err == nil && got == traefikConfig {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if err := write(ctx, cp, path, traefikConfig); err != nil {
		return fmt.Errorf("writing Traefik's configuration: %w", err)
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
	if !hasStrictPrefixMatching(d) {
		return false
	}
	st := d.Status
	return d.Generation <= st.ObservedGeneration &&
		st.DesiredNumberScheduled > 0 &&
		st.UpdatedNumberScheduled >= st.DesiredNumberScheduled &&
		st.NumberAvailable >= 1
}

func (a *api) traefikNeedsStrictPrefix(ctx context.Context) (bool, error) {
	traefik, err := a.client.AppsV1().DaemonSets("kube-system").Get(ctx, "traefik", metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading Traefik: %w", err)
	}
	return !traefikStrictPrefixReady(*traefik), nil
}

func (a *api) waitTraefikStrictPrefix(ctx context.Context, t *items) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	err := poll(ctx, servicesTimeout, 2*time.Second, func(ctx context.Context) (bool, error) {
		traefik, err := a.client.AppsV1().DaemonSets("kube-system").Get(ctx, "traefik", metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			t.are(item{name: "Traefik", state: "installing"})
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("reading Traefik: %w", err)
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

const certManagerVersion = "v1.21.3"

func certManager() string {
	return fmt.Sprintf(`apiVersion: helm.cattle.io/v1
kind: HelmChart
metadata:
  name: cert-manager
  namespace: kube-system
spec:
  repo: https://charts.jetstack.io
  chart: cert-manager
  version: %s
  targetNamespace: cert-manager
  createNamespace: true
  valuesContent: |-
    crds:
      enabled: true
    enableCertificateOwnerRef: true
`, certManagerVersion)
}

const letsEncrypt = "https://acme-v02.api.letsencrypt.org/directory"

func issuerManifest(c Cluster, public bool) string {
	if !public {
		return fmt.Sprintf(`apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata:
  name: %s
spec:
  selfSigned: {}
`, issuer)
	}
	return acmeIssuer(c, issuer, "")
}

func acmeIssuer(c Cluster, name, profile string) string {
	server, authority, email := letsEncrypt, "", ""
	if c.ACMEServer != "" {
		server = strconv.Quote(c.ACMEServer)
	}
	if c.ACMECA != "" {
		authority = fmt.Sprintf("    caBundle: %q\n", base64.StdEncoding.EncodeToString([]byte(c.ACMECA)))
	}
	if c.Email != "" {
		email = fmt.Sprintf("    email: %q\n", c.Email)
	}
	if profile != "" {
		profile = "    profile: " + profile + "\n"
	}
	return fmt.Sprintf(`apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata:
  name: %s
spec:
  acme:
    server: %s
%s%s%s    privateKeySecretRef:
      name: %s-acme-account
    solvers:
      - http01:
          ingress:
            ingressClassName: traefik
`, name, server, authority, email, profile, name)
}

const (
	addresses               = "moostack-addresses"
	addressesSecret         = "moostack-addresses-tls"
	maxCertificateAddresses = 25
)

func addressObjects(c Cluster, controlPlane netip.Addr, others []netip.Addr) string {
	others = slices.DeleteFunc(slices.Clone(others), func(a netip.Addr) bool { return !public(a) })
	named := others
	if public(controlPlane) {
		named = append([]netip.Addr{controlPlane}, others...)
	}
	if len(named) == 0 {
		return ""
	}
	named = named[:min(len(named), maxCertificateAddresses)]
	var b strings.Builder
	b.WriteString(acmeIssuer(c, addresses, "shortlived"))
	fmt.Fprintf(&b, `---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  secretName: %[3]s
  issuerRef:
    kind: ClusterIssuer
    name: %[1]s
  ipAddresses:
`, addresses, consoleNamespace, addressesSecret)
	for _, a := range named {
		fmt.Fprintf(&b, "    - %q\n", a.String())
	}
	fmt.Fprintf(&b, `---
apiVersion: traefik.io/v1alpha1
kind: TLSStore
metadata:
  name: default
  namespace: %s
spec:
  defaultCertificate:
    secretName: %s
`, consoleNamespace, addressesSecret)
	if len(others) > 0 {
		var hosts []string
		for _, a := range others {
			hosts = append(hosts, "Host(`"+a.String()+"`)")
		}
		fmt.Fprintf(&b, `---
apiVersion: traefik.io/v1alpha1
kind: IngressRoute
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  entryPoints: [websecure]
  routes:
    - match: (%[3]s) && (Path(`+"`/console`"+`) || PathPrefix(`+"`/console/`"+`))
      kind: Rule
      priority: 10000
      services:
        - name: %[4]s
          port: http
  tls: {}
`, addresses, consoleNamespace, strings.Join(hosts, " || "), consoleName)
	}
	return b.String()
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
		switch isControlPlane := n.Labels["node-role.kubernetes.io/control-plane"] == "true"; {
		case !public(address) || address == controlPlane || slices.Contains(others, address):
		case isControlPlane && !controlPlane.IsValid():
			controlPlane = address
		default:
			others = append(others, address)
		}
	}
	if added.Name != "" && !joined && added.Name != leaving && public(added.PublicAddress) && added.PublicAddress != controlPlane && !slices.Contains(others, added.PublicAddress) {
		others = append(others, added.PublicAddress)
	}
	return controlPlane, others, nil
}

func (a *api) nodeAddresses(ctx context.Context, added model.Node, leaving string) ([]netip.Addr, error) {
	nodes, err := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing the cluster's nodes: %w", err)
	}
	var addrs []netip.Addr
	joined := false
	for _, n := range nodes.Items {
		if n.Name == leaving {
			continue
		}
		if added.Name != "" && n.Name == added.Name {
			joined = true
			addrs = append(addrs, added.PrivateAddress, added.PublicAddress)
			continue
		}
		for _, said := range n.Status.Addresses {
			if said.Type == corev1.NodeInternalIP || said.Type == corev1.NodeExternalIP {
				if parsed, err := netip.ParseAddr(said.Address); err == nil {
					addrs = append(addrs, parsed)
				}
			}
		}
	}
	if added.Name != "" && !joined && added.Name != leaving {
		addrs = append(addrs, added.PrivateAddress, added.PublicAddress)
	}
	return uniqueIPv4(addrs), nil
}

func (a *api) reconcileAppNetworkPolicies(ctx context.Context, added model.Node, leaving string) error {
	nodeIPs, err := a.nodeAddresses(ctx, added, leaving)
	if err != nil {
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
		np := &unstructured.Unstructured{Object: networkPolicy(ref, nodeIPs)}
		err := a.putOwn(ctx, ref, np)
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

func (b *Backend) writeCertificates(ctx context.Context, a *api, cp orchestrator.Host, added model.Node, leaving string) error {
	controlPlane, others, err := a.publicAddresses(ctx, added, leaving)
	if err != nil {
		return err
	}
	c := b.clusterSnapshot()
	if err := write(ctx, cp, autoDeployFile("issuer"), issuerManifest(c, controlPlane.IsValid() || len(others) > 0)); err != nil {
		return fmt.Errorf("writing the issuer: %w", err)
	}
	if err := write(ctx, cp, autoDeployFile("addresses"), addressObjects(c, controlPlane, others)); err != nil {
		return fmt.Errorf("writing the certificate of the nodes' addresses: %w", err)
	}
	return nil
}

func autoDeployFile(name string) string {
	return "/var/lib/rancher/k3s/server/manifests/moostack-" + name + ".yaml"
}

const (
	consoleNamespace      = "moostack-system"
	consoleName           = "moostack-console"
	consoleContainer      = "console"
	consoleAppliedTimeout = 2 * time.Minute
	consoleReadyTimeout   = 5 * time.Minute
	consoleStateRead      = 5 * time.Second
)

func systemObjects(controlPlane netip.Addr) string {
	apiserverRule := ""
	if cp := controlPlane.Unmap(); cp.Is4() {
		apiserverRule = fmt.Sprintf(`    - to:
        - ipBlock:
            cidr: %s/32
      ports:
        - protocol: TCP
          port: 6443
`, cp.String())
	}
	return fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: %[1]s
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: %[1]s-default-deny
  namespace: %[1]s
spec:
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
spec:
  podSelector:
    matchLabels:
      app: %[2]s
  policyTypes:
    - Ingress
    - Egress
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kube-system
          podSelector:
            matchLabels:
              app.kubernetes.io/name: traefik
      ports:
        - protocol: TCP
          port: 8080
  egress:
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kube-system
          podSelector:
            matchLabels:
              k8s-app: kube-dns
      ports:
        - protocol: UDP
          port: 53
        - protocol: TCP
          port: 53
%[3]s---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: moostack-http01-solver
  namespace: %[1]s
spec:
  podSelector:
    matchLabels:
      %[4]s: "true"
  policyTypes:
    - Ingress
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kube-system
          podSelector:
            matchLabels:
              app.kubernetes.io/name: traefik
      ports:
        - protocol: TCP
          port: 8089
`, consoleNamespace, consoleName, apiserverRule, solverLabel)
}

func consoleObjects(image string, addresses []netip.Addr) string {
	var hosts []string
	for _, a := range addresses {
		hosts = append(hosts, "Host(`"+a.String()+"`)")
	}
	return fmt.Sprintf(`apiVersion: v1
kind: ServiceAccount
metadata:
  name: %[4]s
  namespace: %[1]s
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: %[4]s
rules:
  - apiGroups: [""]
    resources: [pods, namespaces, replicationcontrollers, nodes, configmaps]
    verbs: [list]
  - apiGroups: [apps]
    resources: [deployments, replicasets, statefulsets, daemonsets]
    verbs: [list]
  - apiGroups: [batch]
    resources: [cronjobs, jobs]
    verbs: [list]
  - apiGroups: [networking.k8s.io]
    resources: [ingresses]
    verbs: [list]
  - apiGroups: [""]
    resources: [pods/log]
    verbs: [get]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: %[4]s
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: %[4]s
subjects:
  - kind: ServiceAccount
    name: %[4]s
    namespace: %[1]s
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: %[4]s
  namespace: %[1]s
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: %[4]s
  template:
    metadata:
      labels:
        app: %[4]s
    spec:
      serviceAccountName: %[4]s
      nodeSelector:
        node-role.kubernetes.io/control-plane: "true"
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
      containers:
        - name: %[5]s
          image: %[2]s
          securityContext:
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
            capabilities:
              drop: [ALL]
          ports:
            - name: http
              containerPort: 8080
          readinessProbe:
            httpGet:
              path: /console/login
              port: http
          volumeMounts:
            - name: run
              mountPath: /run/console
      volumes:
        - name: run
          emptyDir:
            medium: Memory
---
apiVersion: v1
kind: Service
metadata:
  name: %[4]s
  namespace: %[1]s
spec:
  selector:
    app: %[4]s
  ports:
    - name: http
      port: 80
      targetPort: http
---
apiVersion: traefik.io/v1alpha1
kind: IngressRoute
metadata:
  name: %[4]s
  namespace: %[1]s
spec:
  entryPoints: [websecure]
  routes:
    - match: (%[3]s) && (Path(`+"`/console`"+`) || PathPrefix(`+"`/console/`"+`))
      kind: Rule
      priority: 10000
      services:
        - name: %[4]s
          port: http
  tls: {}
`, consoleNamespace, image, strings.Join(hosts, " || "), consoleName, consoleContainer)
}

func (b *Backend) RunConsole(ctx context.Context, image string, addresses []netip.Addr, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.runConsole(ctx, image, addresses, tell))
}

func (b *Backend) runConsole(ctx context.Context, image string, addresses []netip.Addr, tell func(orchestrator.Progress)) error {
	host, _ := b.controlPlane()
	if host == nil {
		return errNoControlPlane
	}
	if err := write(ctx, host, autoDeployFile("console"), consoleObjects(image, addresses)); err != nil {
		return fmt.Errorf("writing the console's objects: %w", err)
	}
	tell(orchestrator.Progress{Step: orchestrator.WaitingForConsole})
	state := func(text string) {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: text})
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	deployments := a.client.AppsV1().Deployments(consoleNamespace)
	var why error
	err = poll(ctx, consoleAppliedTimeout, 2*time.Second, func(ctx context.Context) (bool, error) {
		d, err := deployments.Get(ctx, consoleName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				state("waiting for the cluster to start it")
			}
			why = err
			return false, nil
		}
		runs := ""
		if containers := d.Spec.Template.Spec.Containers; len(containers) > 0 {
			runs = containers[0].Image
		}
		why = fmt.Errorf("the console runs %s", runs)
		if runs != image {
			state("waiting for the cluster to start it")
		}
		return runs == image, nil
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("the console's objects weren't applied: %w", why)
	}
	if err != nil {
		return err
	}
	waiting := "its deployment wasn't read in time"
	err = poll(ctx, consoleReadyTimeout, time.Second, func(ctx context.Context) (bool, error) {
		d, err := deployments.Get(ctx, consoleName, metav1.GetOptions{})
		if err != nil {
			if ctx.Err() == nil {
				waiting = "its deployment can't be read: " + err.Error()
			}
			return false, nil
		}
		w, err := deploymentRollingOut(*d)
		if err != nil {
			return false, err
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
		return fmt.Errorf("the console isn't ready: %s\n%s", waiting, a.diagnostics(ctx, consoleNamespace))
	}
	if err != nil {
		return fmt.Errorf("the console isn't ready: %w", err)
	}
	return nil
}

func (a *api) consoleState(ctx context.Context, d appsv1.Deployment) (string, error) {
	selector := metav1.ListOptions{LabelSelector: "app=" + consoleName}
	sets, err := a.client.AppsV1().ReplicaSets(consoleNamespace).List(ctx, selector)
	if err != nil {
		return "", err
	}
	pods, err := a.client.CoreV1().Pods(consoleNamespace).List(ctx, selector)
	if err != nil {
		return "", err
	}
	r := deploymentReplicas(d, sets.Items, pods.Items)
	var pulling map[types.UID]bool
	if slices.ContainsFunc(r.behind, isCreating) {
		if pulling, err = a.pulling(ctx, consoleNamespace); err != nil {
			return "", err
		}
	}
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	return r.why(want, pulling), nil
}

const (
	consoleHost       = "moostack-console-host"
	consoleHostSecret = "moostack-console-host-tls"
)

func consoleHostObjects(host string) string {
	if host == "" {
		return ""
	}
	return fmt.Sprintf(`apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  secretName: %[3]s
  issuerRef:
    kind: ClusterIssuer
    name: %[4]s
  dnsNames:
    - %[5]q
---
apiVersion: traefik.io/v1alpha1
kind: IngressRoute
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  entryPoints: [websecure]
  routes:
    - match: Host(`+"`%[5]s`"+`) && (Path(`+"`/console`"+`) || PathPrefix(`+"`/console/`"+`))
      kind: Rule
      priority: 10000
      services:
        - name: %[6]s
          port: http
    - match: Host(`+"`%[5]s`"+`) && Path(`+"`/`"+`)
      kind: Rule
      priority: 10000
      middlewares:
        - name: %[1]s
      services:
        - name: %[6]s
          port: http
  tls:
    secretName: %[3]s
---
apiVersion: traefik.io/v1alpha1
kind: Middleware
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  redirectRegex:
    regex: ^https://([^/?#]+)/(\?.*)?$
    replacement: https://${1}/console/
`, consoleHost, consoleNamespace, consoleHostSecret, issuer, host, consoleName)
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
	cp, _ := b.controlPlane()
	if cp == nil {
		return errNoControlPlane
	}
	if err := write(ctx, cp, autoDeployFile("console-host"), consoleHostObjects(host)); err != nil {
		if host == "" {
			return causeIfEnded(ctx, fmt.Errorf("removing the console's objects at its host: %w", err))
		}
		return causeIfEnded(ctx, fmt.Errorf("writing the console's objects at %s: %w", host, err))
	}
	return nil
}

func (b *Backend) ConsoleToken(ctx context.Context) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	token, err := b.consoleToken(ctx)
	return token, causeIfEnded(ctx, err)
}

func (b *Backend) consoleToken(ctx context.Context) (string, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return "", err
	}
	pods, err := a.client.CoreV1().Pods(consoleNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app=" + consoleName,
		FieldSelector: "status.phase=" + string(corev1.PodRunning),
	})
	if err != nil {
		return "", fmt.Errorf("listing the console's pods: %w", err)
	}
	for _, p := range pods.Items {
		if p.DeletionTimestamp == nil {
			out, err := a.exec(ctx, consoleNamespace, p.Name, consoleContainer, "console", "token")
			return strings.TrimSpace(out), err
		}
	}
	return "", errors.New("the console isn't running")
}
