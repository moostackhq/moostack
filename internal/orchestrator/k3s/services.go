package k3s

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

// issuer is the ClusterIssuer that apps' ingresses get their
// certificates from.
const issuer = "moostack"

// servicesTimeout bounds waiting for the cluster's own services.
const servicesTimeout = 5 * time.Minute

var clusterIssuers = schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "clusterissuers"}

// services reads the cluster's own services. now has each as an item:
// cert-manager by its webhook and Traefik by its DaemonSet, installing
// while that isn't there or wants no replica, then with how many of its
// replicas are available, Traefik waiting for its ports until a pod of
// them runs, and the issuer. missing names those that aren't ready for
// apps: the issuer, with the message of its Ready condition if it has
// one, cert-manager's webhook, Traefik and its ports.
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

// conditionIs reports whether o's condition of the type has the status.
func conditionIs(o *unstructured.Unstructured, conditionType, status string) bool {
	conditions, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
	for _, c := range conditions {
		if m, ok := c.(map[string]any); ok && m["type"] == conditionType && m["status"] == status {
			return true
		}
	}
	return false
}

// maxConditionMessage is the most bytes of a condition's message that
// conditionMessage gives.
const maxConditionMessage = 300

// conditionMessage is the message of o's condition of conditionType, as
// one line of at most maxConditionMessage bytes with each control
// character a space; empty if it has none.
func conditionMessage(o *unstructured.Unstructured, conditionType string) string {
	conditions, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
	for _, c := range conditions {
		if m, ok := c.(map[string]any); ok && m["type"] == conditionType {
			message, _ := m["message"].(string)
			message = strings.Join(strings.FieldsFunc(strings.ToValidUTF8(message, " "), func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }), " ")
			for len(message) > maxConditionMessage {
				_, size := utf8.DecodeLastRuneInString(message)
				message = message[:len(message)-size]
			}
			return message
		}
	}
	return ""
}

// plain is text without its control characters, but for line breaks
// and tabs.
func plain(text string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return -1
		}
		return r
	}, text)
}

// waitServices waits until the cluster's own services are ready for
// apps, telling each as an item of t, and fails naming those that
// aren't when the time is up.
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

// traefikConfig is the HelmChartConfig that has k3s's Traefik redirect
// HTTP to HTTPS, but for ACME's HTTP-01 challenges, route Ingresses to
// ExternalName Services, and run on every node behind a Service that
// sends a node's traffic to that node's Traefik, which keeps the
// visitor's address.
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
    deployment:
      kind: DaemonSet
    service:
      spec:
        externalTrafficPolicy: Local
`

// cert-manager, which issues the certificates of apps' ingresses.
const certManagerVersion = "v1.21.3"

// certManager is the HelmChart that installs cert-manager, which
// removes a certificate's Secret with its Certificate.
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

// letsEncrypt is the directory URL of Let's Encrypt's ACME server.
const letsEncrypt = "https://acme-v02.api.letsencrypt.org/directory"

// issuerManifest is the ClusterIssuer of the cluster c: its ACME
// server's, or Let's Encrypt's, over HTTP-01 through Traefik, if public,
// which says that a node of the cluster has a public address, and else a
// self-signed one. The ACME account has c's email, or none.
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

// acmeIssuer is the ClusterIssuer called name that asks the ACME server
// of the cluster c, or Let's Encrypt's, over HTTP-01 through Traefik,
// for certificates of profile, or of the server's own choice without
// one. Its ACME account, which has c's email or none, is kept in the
// Secret called name-acme-account.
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

// The certificate for the nodes' public addresses.
const (
	// addresses is the name of its issuer, of the Certificate and of the
	// console's route on the addresses, and addressesSecret of the
	// Secret it is kept in.
	addresses       = "moostack-addresses"
	addressesSecret = "moostack-addresses-tls"
	// maxCertificateAddresses is the most addresses it names.
	maxCertificateAddresses = 25
)

// addressObjects is what the cluster c has for its nodes' public
// addresses: controlPlane, the control plane's, invalid if it has none,
// and others, the other nodes', in the order they joined. It is an
// issuer of certificates of the ACME server's shortlived profile, with
// an ACME account of its own; one certificate that names the control
// plane's address and then the others', maxCertificateAddresses at
// most; Traefik's default certificate, which is that one; and the
// console's route on others. An address that public doesn't take is
// left out, and it is empty for a cluster without a public address.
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
      services:
        - name: %[4]s
          port: http
  tls: {}
`, addresses, consoleNamespace, strings.Join(hosts, " || "), consoleName)
	}
	return b.String()
}

// publicAddresses are the public IPv4 addresses of the cluster's nodes,
// as public has them, each once: the control plane's, invalid if it has none, and the other
// nodes' in the order they joined, those that joined in one second in
// the order of their names. The node called leaving is left out; added, if it
// has a name, is a node that joins, with its public address as given
// whatever the cluster says of it.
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

// writeCertificates writes, on cp, the cluster's control plane, the
// issuer of hosts' certificates, as issuerManifest has it for whether a
// node has a public address, and what the cluster has for its nodes'
// public addresses, as addressObjects has it. The nodes are those
// publicAddresses gives for added and leaving.
func (b *Backend) writeCertificates(ctx context.Context, a *api, cp orchestrator.Host, added model.Node, leaving string) error {
	controlPlane, others, err := a.publicAddresses(ctx, added, leaving)
	if err != nil {
		return err
	}
	if err := write(ctx, cp, autoDeployFile("issuer"), issuerManifest(b.cluster, controlPlane.IsValid() || len(others) > 0)); err != nil {
		return fmt.Errorf("writing the issuer: %w", err)
	}
	if err := write(ctx, cp, autoDeployFile("addresses"), addressObjects(b.cluster, controlPlane, others)); err != nil {
		return fmt.Errorf("writing the certificate of the nodes' addresses: %w", err)
	}
	return nil
}

// autoDeployFile is the path of the manifest called name in the control
// plane's directory of manifests that k3s applies itself, and applies
// again until it takes.
func autoDeployFile(name string) string {
	return "/var/lib/rancher/k3s/server/manifests/moostack-" + name + ".yaml"
}

// The console, which runs on the control plane's node.
const (
	// consoleNamespace is the namespace of the console's objects, each
	// named consoleName. No app can have its name.
	consoleNamespace = "kube-system"
	consoleName      = "moostack-console"
	consoleContainer = "console"
	// consoleAppliedTimeout is how long k3s gets to apply the console's
	// objects.
	consoleAppliedTimeout = 2 * time.Minute
	// consoleReadyTimeout is how long the console gets to be ready.
	consoleReadyTimeout = 5 * time.Minute
	// consoleStateRead bounds the reads of a poll that word how far
	// the console is.
	consoleStateRead = 5 * time.Second
)

// consoleObjects is the console's objects: its account, which may only
// list pods, one replica of image on the control plane's node, replaced
// and never rolled, and its route on addresses, the node's, for
// /console and what is under it.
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
    resources: [pods]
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
      services:
        - name: %[4]s
          port: http
  tls: {}
`, consoleNamespace, image, strings.Join(hosts, " || "), consoleName, consoleContainer)
}

// RunConsole writes the console's objects, with image, to the control
// plane's directory of manifests that k3s applies itself. It waits
// consoleAppliedTimeout for the console's Deployment to ask for image,
// and then consoleReadyTimeout for it to run as applied; when that time
// is up, its error lists the pods and last events of the console's
// namespace. As the state of WaitingForConsole it tells that the
// cluster hasn't started the console, and then what consoleState reads
// at each poll, within consoleStateRead; a read of it that fails or
// takes longer tells nothing.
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

// consoleState is why the console's Deployment d doesn't run yet as it
// was last applied, in the words of a rollout's reasons, read from its
// ReplicaSets, its pods and, while one is being created, the events of
// the namespace's pods.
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

// consoleHost is the name of the console's objects at a host, and
// consoleHostSecret of the Secret the host's certificate is kept in.
const (
	consoleHost       = "moostack-console-host"
	consoleHostSecret = "moostack-console-host-tls"
)

// consoleHostObjects is what the console has to answer at host: a
// certificate that names host, from the issuer of hosts' certificates,
// and its route at host, with that certificate, for /console and what
// is under it, and for the root, which redirects to /console/. It is
// empty without a host.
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
      services:
        - name: %[6]s
          port: http
    - match: Host(`+"`%[5]s`"+`) && Path(`+"`/`"+`)
      kind: Rule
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

// ServeConsoleAt writes the console's objects at host, or none without
// a host, to the control plane's directory of manifests that k3s
// applies itself, where k3s removes the objects a manifest no longer
// holds.
func (b *Backend) ServeConsoleAt(ctx context.Context, host string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if host != "" {
		if err := orchestrator.CheckHost(host); err != nil {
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

// ConsoleToken runs console token in the console's container, in one of
// its pods that runs, and returns what it prints. The command's own
// error output is in the error of one that fails.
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

// execProtocol is the protocol of a command run in a container over a
// WebSocket: each message starts with a byte that says which stream the
// rest is of.
const (
	execProtocol = "v4.channel.k8s.io"
	execStdout   = 1
	execStderr   = 2
	execStatus   = 3
)

// execOutput is what a command run in a container has sent so far: what
// it printed, and how it ended once it has.
type execOutput struct {
	stdout, stderr strings.Builder
	status         *metav1.Status
}

// take adds a message of the command's connection: the output, the
// error output or the status its first byte says it is of. A message of
// any other stream is left out.
func (o *execOutput) take(message []byte) error {
	if len(message) == 0 {
		return nil
	}
	switch message[0] {
	case execStdout:
		o.stdout.Write(message[1:])
	case execStderr:
		o.stderr.Write(message[1:])
	case execStatus:
		status := &metav1.Status{}
		if err := json.Unmarshal(message[1:], status); err != nil {
			return fmt.Errorf("its status can't be read: %w", err)
		}
		o.status = status
	}
	return nil
}

// exec runs command in the container of the pod and returns what it
// prints. A command that fails is an error with what it printed as its
// error output. It closes its connection when ctx ends, and then fails
// with ctx's cause.
func (a *api) exec(ctx context.Context, namespace, pod, container string, command ...string) (string, error) {
	u := a.client.CoreV1().RESTClient().Post().Resource("pods").Namespace(namespace).Name(pod).SubResource("exec").Timeout(0).
		VersionedParams(&corev1.PodExecOptions{Container: container, Command: command, Stdout: true, Stderr: true}, scheme.ParameterCodec).URL()
	u.Scheme = "wss"
	tlsConfig, err := rest.TLSConfigFor(a.config)
	if err != nil {
		return "", err
	}
	header := http.Header{}
	switch {
	case a.config.BearerToken != "":
		header.Set("Authorization", "Bearer "+a.config.BearerToken)
	case a.config.Username != "":
		r := &http.Request{Header: header}
		r.SetBasicAuth(a.config.Username, a.config.Password)
	}
	dial := a.config.Dial
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	stop := func() bool { return true }
	defer func() { stop() }()
	dialer := websocket.Dialer{
		TLSClientConfig: tlsConfig,
		Subprotocols:    []string{execProtocol},
		NetDialContext: func(_ context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			stop = context.AfterFunc(ctx, func() { conn.Close() })
			return noDeadlines{conn}, nil
		},
	}
	conn, res, err := dialer.DialContext(ctx, u.String(), header)
	if err != nil {
		if ctx.Err() != nil {
			return "", context.Cause(ctx)
		}
		if res != nil {
			said, _ := io.ReadAll(io.LimitReader(res.Body, 1024))
			return "", fmt.Errorf("running %s in %s: %s: %s", strings.Join(command, " "), pod, res.Status, strings.TrimSpace(string(said)))
		}
		return "", fmt.Errorf("running %s in %s: %w", strings.Join(command, " "), pod, err)
	}
	defer conn.Close()

	var out execOutput
	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			break
		}
		if err := out.take(message); err != nil {
			return "", fmt.Errorf("running %s in %s: %w", strings.Join(command, " "), pod, err)
		}
	}
	stdout, stderr, status := &out.stdout, &out.stderr, out.status
	if status == nil && ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	if status == nil {
		return "", fmt.Errorf("running %s in %s: the connection ended before the command did", strings.Join(command, " "), pod)
	}
	if status.Status != metav1.StatusSuccess {
		said := strings.TrimSpace(stderr.String())
		if said == "" {
			said = status.Message
		}
		return "", fmt.Errorf("running %s in %s: %s", strings.Join(command, " "), pod, said)
	}
	return stdout.String(), nil
}

// noDeadlines is a connection that ignores the deadlines it is given.
type noDeadlines struct{ net.Conn }

func (noDeadlines) SetDeadline(time.Time) error      { return nil }
func (noDeadlines) SetReadDeadline(time.Time) error  { return nil }
func (noDeadlines) SetWriteDeadline(time.Time) error { return nil }
