package k3s

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	stdpath "path"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"go.yaml.in/yaml/v3"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type role struct {
	controlPlane    bool
	name            string
	service         string
	exec            string
	uninstall       string
	reservedMiB     int
	memLimitPercent int
	memLimitMaxMiB  int
}

var (
	controlPlaneRole = role{controlPlane: true, name: "control plane", service: "k3s", exec: "server", uninstall: "k3s-uninstall.sh", reservedMiB: 650, memLimitPercent: 25, memLimitMaxMiB: 1024}
	agentRole        = role{name: "node", service: "k3s-agent", exec: "agent", uninstall: "k3s-agent-uninstall.sh", reservedMiB: 250, memLimitPercent: 10, memLimitMaxMiB: 512}
)

func roleOf(controlPlane bool) role {
	if controlPlane {
		return controlPlaneRole
	}
	return agentRole
}

func (r role) String() string { return r.name }

const factsScript = `echo "arch=$(uname -m)"
echo "mem_kib=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)"
[ -d /run/systemd/system ] && echo systemd=yes
[ -e /usr/local/bin/k3s ] || [ -e /etc/rancher/k3s ] && echo k3s=yes
for c in curl flock ip; do command -v $c >/dev/null && echo "has=$c"; done
ip -o -4 addr show 2>/dev/null | awk '{print "addr=" $2 " " $4}'
ip -4 route show default 2>/dev/null | awk '{for (i = 1; i < NF; i++) if ($i == "dev") print "route=" $(i+1)}'
`

type facts struct {
	architecture    string
	memoryMiB       int
	systemd         bool
	k3s             bool
	commands        []string
	addresses       []address
	routeInterfaces []string
}

type address struct {
	iface string
	addr  netip.Addr
}

func parseFacts(out string) (facts, error) {
	var f facts
	s := bufio.NewScanner(strings.NewReader(out))
	for s.Scan() {
		key, value, ok := strings.Cut(strings.TrimSpace(s.Text()), "=")
		if !ok {
			continue
		}
		switch key {
		case "arch":
			f.architecture = goArch(value)
		case "mem_kib":
			kib, err := strconv.Atoi(value)
			if err != nil {
				return facts{}, fmt.Errorf("the host's memory: %q", value)
			}
			f.memoryMiB = kib / 1024
		case "systemd":
			f.systemd = true
		case "k3s":
			f.k3s = true
		case "has":
			f.commands = append(f.commands, value)
		case "addr":
			iface, cidr, ok := strings.Cut(value, " ")
			if !ok {
				continue
			}
			p, err := netip.ParsePrefix(cidr)
			if err != nil {
				continue
			}
			iface, _, _ = strings.Cut(iface, ":")
			iface, _, _ = strings.Cut(iface, "@")
			f.addresses = append(f.addresses, address{iface: iface, addr: p.Addr()})
		case "route":
			f.routeInterfaces = append(f.routeInterfaces, value)
		}
	}
	return f, s.Err()
}

func goArch(uname string) string {
	switch uname {
	case "x86_64":
		return "amd64"
	case "aarch64", "arm64":
		return "arm64"
	}
	return uname
}

const podRoomMiB = 256

func (f facts) check(r role) error {
	var problems []string
	if f.architecture != "amd64" && f.architecture != "arm64" {
		problems = append(problems, fmt.Sprintf("its architecture is %s, not amd64 or arm64", f.architecture))
	}
	if !f.systemd {
		problems = append(problems, "it doesn't run systemd")
	}
	if f.k3s {
		problems = append(problems, "it has k3s, or k3s's files, already: run k3s-uninstall.sh or k3s-agent-uninstall.sh on it, and remove /etc/rancher/k3s")
	}
	for _, c := range []string{"curl", "flock", "ip"} {
		if !slices.Contains(f.commands, c) {
			problems = append(problems, "it has no "+c+" command")
		}
	}
	if least := minMemoryMiB(r); f.memoryMiB < least {
		problems = append(problems, fmt.Sprintf("it has %d MiB of memory, and a %s needs at least %d MiB", f.memoryMiB, r, least))
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

func minMemoryMiB(r role) int {
	return systemReservedMiB + r.reservedMiB + 100 + podRoomMiB
}

var (
	skipped     = []string{"lo", "cni", "flannel", "docker", "br-", "veth"}
	podCIDR     = netip.MustParsePrefix("10.42.0.0/16")
	serviceCIDR = netip.MustParsePrefix("10.43.0.0/16")
)

func checkClusterNetworkOverlap(a netip.Addr) error {
	switch {
	case podCIDR.Contains(a):
		return fmt.Errorf("%s overlaps the cluster's pod network (%s); use a private address outside %s and %s", a, podCIDR, podCIDR, serviceCIDR)
	case serviceCIDR.Contains(a):
		return fmt.Errorf("%s overlaps the cluster's service network (%s); use a private address outside %s and %s", a, serviceCIDR, podCIDR, serviceCIDR)
	default:
		return nil
	}
}

func (f facts) privateAddress(override netip.Addr) (address, error) {
	if override.IsValid() {
		if !override.Is4() || !override.IsPrivate() {
			return address{}, fmt.Errorf("%s isn't a private IPv4 address (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16)", override)
		}
		if err := checkClusterNetworkOverlap(override); err != nil {
			return address{}, err
		}
		for _, a := range f.addresses {
			if a.addr == override {
				return a, nil
			}
		}
		return address{}, fmt.Errorf("the host has no address %s", override)
	}
	var candidates []address
	for _, a := range f.addresses {
		if a.addr.Is4() && a.addr.IsPrivate() && !slices.ContainsFunc(skipped, func(p string) bool { return strings.HasPrefix(a.iface, p) }) {
			candidates = append(candidates, a)
		}
	}
	if len(candidates) > 0 {
		usable := slices.DeleteFunc(slices.Clone(candidates), func(a address) bool { return checkClusterNetworkOverlap(a.addr) != nil })
		if len(usable) == 0 {
			return address{}, checkClusterNetworkOverlap(candidates[0].addr)
		}
		candidates = usable
	}
	if len(candidates) > 1 {
		offRoute := slices.DeleteFunc(slices.Clone(candidates), func(a address) bool { return slices.Contains(f.routeInterfaces, a.iface) })
		if len(offRoute) > 0 {
			candidates = offRoute
		}
	}
	switch len(candidates) {
	case 1:
		return candidates[0], nil
	case 0:
		return address{}, errors.New("the host has no private IPv4 address (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16); attach it to a private network, or name its address with --private-address")
	}
	var list []string
	for _, a := range candidates {
		list = append(list, a.addr.String()+" on "+a.iface)
	}
	return address{}, fmt.Errorf("the host has several private addresses, %s; name the one its nodes share with --private-address", strings.Join(list, ", "))
}

var shared = netip.MustParsePrefix("100.64.0.0/10")

func public(a netip.Addr) bool {
	return a.Is4() && a.IsGlobalUnicast() && !a.IsPrivate() && !shared.Contains(a)
}

func (f facts) publicAddress() netip.Addr {
	var first netip.Addr
	for _, a := range f.addresses {
		if !public(a.addr) ||
			slices.ContainsFunc(skipped, func(p string) bool { return strings.HasPrefix(a.iface, p) }) {
			continue
		}
		if slices.Contains(f.routeInterfaces, a.iface) {
			return a.addr
		}
		if !first.IsValid() {
			first = a.addr
		}
	}
	return first
}

const k3sGOGC = "25"

func memorySettings(memMiB int, r role) (gogc, gomemlimit string) {
	return k3sGOGC, strconv.Itoa(min(memMiB*r.memLimitPercent/100, r.memLimitMaxMiB)) + "MiB"
}

const (
	configFile         = "/etc/rancher/k3s/config.yaml"
	registriesFile     = "/etc/rancher/k3s/registries.yaml"
	registryCACertFile = "/etc/rancher/k3s/registry-ca.crt"
	registryCertFile   = "/etc/rancher/k3s/registry-client.crt"
	registryKeyFile    = "/etc/rancher/k3s/registry-client.key"
	agentTokenFile     = "/var/lib/rancher/k3s/server/agent-token"
	kubeletDropIn      = "/var/lib/rancher/k3s/agent/etc/kubelet.conf.d/10-moostack.conf"
	k3sBinaryFile      = "/usr/local/bin/k3s"
	k3sDownloadFile    = "/usr/local/bin/k3s.download"
)

const downloadLimits = "--max-time 600 --speed-limit 10240 --speed-time 60"

func dropIn(r role) string {
	return "/etc/systemd/system/" + r.service + ".service.d/memory.conf"
}

func memoryDropIn(gogc, gomemlimit string) string {
	var b strings.Builder
	b.WriteString("[Service]\n")
	if gogc != "" {
		b.WriteString("Environment=GOGC=" + gogc + "\n")
	}
	b.WriteString("Environment=GOMEMLIMIT=" + gomemlimit + "\n")
	return b.String()
}

const systemReservedMiB = 200

func kubeletConfig(memMiB int, r role) string {
	return marshal(map[string]any{
		"apiVersion":     "kubelet.config.k8s.io/v1beta1",
		"kind":           "KubeletConfiguration",
		"systemReserved": map[string]string{"memory": fmt.Sprintf("%dMi", systemReservedMiB)},
		"kubeReserved":   map[string]string{"memory": fmt.Sprintf("%dMi", r.reservedMiB)},
		"evictionHard":   map[string]string{"memory.available": fmt.Sprintf("%dMi", max(100, memMiB*5/100))},
	})
}

func withExternalIP(config map[string]any, n model.Node) map[string]any {
	if n.PublicAddress.IsValid() {
		config["node-external-ip"] = n.PublicAddress.String()
	}
	return config
}

func serverConfig(n model.Node, agentToken string) string {
	return marshal(withExternalIP(map[string]any{
		"node-name":             n.Name,
		"node-ip":               n.PrivateAddress.String(),
		"advertise-address":     n.PrivateAddress.String(),
		"bind-address":          n.PrivateAddress.String(),
		"flannel-iface":         n.Interface,
		"agent-token":           agentToken,
		"write-kubeconfig-mode": "0600",
		"disable":               []string{"metrics-server"},
	}, n))
}

func agentConfig(n model.Node, server netip.Addr, token string) string {
	return marshal(withExternalIP(map[string]any{
		"server":        "https://" + netip.AddrPortFrom(server, apiPort).String(),
		"token":         token,
		"node-name":     n.Name,
		"node-ip":       n.PrivateAddress.String(),
		"flannel-iface": n.Interface,
	}, n))
}

const apiPort = 6443

func registries(name string, addr netip.AddrPort) string {
	return marshal(map[string]any{
		"mirrors": map[string]any{
			name: map[string]any{
				"endpoint": []string{"https://" + addr.String()},
			},
		},
		"configs": map[string]any{
			addr.String(): map[string]any{
				"tls": map[string]any{
					"ca_file":   registryCACertFile,
					"cert_file": registryCertFile,
					"key_file":  registryKeyFile,
				},
			},
		},
	})
}

func marshal(v any) string {
	data, err := yaml.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(data)
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func k3sBinaryAsset(arch string) (string, error) {
	switch arch {
	case "amd64":
		return "k3s", nil
	case "arm64":
		return "k3s-arm64", nil
	default:
		return "", fmt.Errorf("k3s architecture %q is unsupported (expected amd64 or arm64)", arch)
	}
}

func isValidK3sVersion(v string) bool {
	if len(v) == 0 || len(v) > 128 || strings.Contains(v, "..") {
		return false
	}
	c0 := v[0]
	if !((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || (c0 >= '0' && c0 <= '9')) {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' || c == '+') {
			return false
		}
	}
	return true
}

func installScript(c Cluster, arch string, r role) (string, error) {
	if !isValidK3sVersion(c.Version) {
		return "", fmt.Errorf("k3s version %q is invalid", c.Version)
	}
	if !isSHA256Hex(c.InstallScriptSHA256) {
		return "", fmt.Errorf("mooctl has no valid install script checksum for k3s %s", c.Version)
	}
	asset, err := k3sBinaryAsset(arch)
	if err != nil {
		return "", err
	}
	binSum := c.BinarySHA256[arch]
	if !isSHA256Hex(binSum) {
		return "", fmt.Errorf("mooctl has no valid %s binary checksum for k3s %s", arch, c.Version)
	}
	scriptURL := "https://raw.githubusercontent.com/k3s-io/k3s/" + c.Version + "/install.sh"
	binaryURL := "https://github.com/k3s-io/k3s/releases/download/" + strings.ReplaceAll(url.PathEscape(c.Version), "+", "%2B") + "/" + asset
	return fmt.Sprintf(`set -e
script=$(mktemp)
trap 'rm -f "$script" %[8]s' EXIT
trap 'exit 143' INT TERM
curl -sfL --retry 3 %[1]s -o "$script" %[2]s
echo "%[3]s  $script" | sha256sum -c --quiet
curl -sfL --retry 3 %[1]s -o %[8]s %[4]s
echo "%[5]s  %[8]s" | sha256sum -c --quiet
chmod 755 %[8]s
mv %[8]s /usr/local/bin/k3s
INSTALL_K3S_SKIP_DOWNLOAD=binary INSTALL_K3S_VERSION=%[6]s INSTALL_K3S_EXEC=%[7]s INSTALL_K3S_SKIP_START=%[9]t sh "$script"`,
		downloadLimits, shellQuote(scriptURL), c.InstallScriptSHA256, shellQuote(binaryURL), binSum, shellQuote(c.Version), r.exec, k3sDownloadFile, !r.controlPlane), nil
}

const downloadedScript = `i=0
until [ -e /usr/local/bin/k3s ] || [ "$i" -ge 300 ]; do
	[ "$i" -ge 10 ] && ! pgrep -f 'INSTALL_K3[S]_EXEC' >/dev/null && break
	i=$((i + 1))
	sleep 0.2
done
[ -e /usr/local/bin/k3s ]`

const startScript = `systemctl start k3s-agent || {
	journalctl -u k3s-agent -n 20 --no-pager -o cat >&2
	exit 1
}`

func reachScript(addr netip.Addr) string {
	api := netip.AddrPortFrom(addr, apiPort)
	return fmt.Sprintf(`curl -sk --max-time 10 -o /dev/null https://%[1]s/ping || {
	echo "it doesn't reach the control plane at %[1]s" >&2
	exit 1
}`, api)
}

func uninstallScript(r role) string {
	files := []string{k3sBinaryFile, k3sDownloadFile, configFile, registriesFile, registryCACertFile, registryCertFile, registryKeyFile, dropIn(r), kubeletDropIn}
	dirs := []string{"/etc/rancher/k3s", "/etc/rancher", "/etc/systemd/system/" + r.service + ".service.d"}
	if r.controlPlane {
		files = append(files, autoDeployFiles()...)
		dirs = append(dirs, autoDeployDir, "/var/lib/rancher/k3s/server")
	}
	for dir := stdpath.Dir(kubeletDropIn); dir != "/var/lib"; dir = stdpath.Dir(dir) {
		dirs = append(dirs, dir)
	}
	return fmt.Sprintf(`for i in $(seq 60); do
	pgrep -f 'INSTALL_K3[S]_EXEC' >/dev/null || break
	sleep 1
done
s=0
if [ -x /usr/local/bin/%[1]s ]; then /usr/local/bin/%[1]s || s=$?; fi
rm -f %[2]s
for d in %[3]s; do rmdir "$d" 2>/dev/null; done
systemctl daemon-reload
exit $s`, r.uninstall, strings.Join(files, " "), strings.Join(dirs, " "))
}

type file struct {
	path, content string
}

func nodeFiles(n model.Node, c Cluster, controlPlane netip.Addr, token string) []file {
	r := roleOf(n.ControlPlane)
	config := agentConfig(n, controlPlane, token)
	if n.ControlPlane {
		config = serverConfig(n, token)
	}
	files := []file{
		{configFile, config},
	}
	if c.Registry != "" {
		if n.RegistryTLS != nil && len(n.RegistryTLS.CACert) > 0 && len(n.RegistryTLS.ClientCert) > 0 && len(n.RegistryTLS.ClientKey) > 0 {
			files = append(files,
				file{registryCACertFile, string(n.RegistryTLS.CACert)},
				file{registryCertFile, string(n.RegistryTLS.ClientCert)},
				file{registryKeyFile, string(n.RegistryTLS.ClientKey)},
			)
		}
		files = append(files, file{registriesFile, registries(c.Registry, netip.AddrPortFrom(controlPlane, c.RegistryPort))})
	}
	files = append(files,
		file{dropIn(r), memoryDropIn(n.GOGC, n.GOMEMLIMIT)},
		file{kubeletDropIn, kubeletConfig(n.MemoryMiB, r)},
	)
	if n.ControlPlane {
		files = append(files,
			file{autoDeployFile(manifestSystem), systemObjects(n.PrivateAddress)},
			file{autoDeployFile(manifestTraefikConfig), traefikConfig()},
			file{autoDeployFile(manifestCertManager), certManager(c.CertManager)},
			file{autoDeployFile(manifestIssuer), issuerManifest(c, public(n.PublicAddress))},
			file{autoDeployFile(manifestAddresses), addressObjects(c, n.PublicAddress, nil)},
		)
	}
	return files
}

func write(ctx context.Context, host orchestrator.Host, path, content string) error {
	if _, err := host.Run(ctx, "mkdir -p "+shellQuote(stdpath.Dir(path)), nil); err != nil {
		return err
	}
	return host.Upload(ctx, path, strings.NewReader(content), 0o600)
}

type leftError struct{ error }

func (e leftError) Unwrap() error { return e.error }

func left(err error) []error {
	var out []error
	switch e := err.(type) {
	case nil:
	case leftError:
		out = append(out, e)
	case interface{ Unwrap() []error }:
		for _, inner := range e.Unwrap() {
			out = append(out, left(inner)...)
		}
	case interface{ Unwrap() error }:
		out = left(e.Unwrap())
	}
	return out
}

func causeAndLeft(ctx context.Context, err error) error {
	if err == nil || ctx.Err() == nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return err
	}
	return errors.Join(append([]error{context.Cause(ctx)}, left(err)...)...)
}

func checkNodeNames(name, iface string) error {
	if problems := validation.IsDNS1123Subdomain(name); len(problems) > 0 {
		return fmt.Errorf("a node can't be called %q: %s", name, strings.Join(problems, "; "))
	}
	if strings.ContainsFunc(iface, func(r rune) bool { return unicode.IsSpace(r) || !unicode.IsPrint(r) }) {
		return fmt.Errorf("%q is no name of a network interface", iface)
	}
	return nil
}

var errNoControlPlane = errors.New("the cluster has no control plane to reach it through")

func (b *Backend) controlPlane() (orchestrator.Host, netip.Addr) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.host, b.cluster.ControlPlane
}

func (b *Backend) Preflight(ctx context.Context, host orchestrator.Host, want orchestrator.NodeRequest) (model.Node, error) {
	if ctx.Err() != nil {
		return model.Node{}, context.Cause(ctx)
	}
	n, err := b.preflight(ctx, host, want)
	if err != nil {
		return model.Node{}, causeIfEnded(ctx, err)
	}
	return n, nil
}

func (b *Backend) preflight(ctx context.Context, host orchestrator.Host, want orchestrator.NodeRequest) (model.Node, error) {
	r := roleOf(want.ControlPlane)
	if err := checkNodeNames(want.Name, ""); err != nil {
		return model.Node{}, err
	}
	c := b.clusterSnapshot()
	if !isValidK3sVersion(c.Version) {
		return model.Node{}, fmt.Errorf("k3s version %q is invalid", c.Version)
	}
	if !isSHA256Hex(c.InstallScriptSHA256) {
		return model.Node{}, fmt.Errorf("mooctl has no valid install script checksum for k3s %s", c.Version)
	}
	if want.ControlPlane {
		if err := c.CertManager.Validate(); err != nil {
			return model.Node{}, err
		}
	}
	out, err := host.Run(ctx, factsScript, nil)
	if err != nil {
		return model.Node{}, err
	}
	f, err := parseFacts(out)
	if err != nil {
		return model.Node{}, err
	}
	if err := f.check(r); err != nil {
		return model.Node{}, fmt.Errorf("it can't be a %s: %w", r, err)
	}
	if _, err := installScript(c, f.architecture, r); err != nil {
		return model.Node{}, err
	}
	private, err := f.privateAddress(want.PrivateAddress)
	if err != nil {
		return model.Node{}, err
	}
	if err := checkNodeNames(want.Name, private.iface); err != nil {
		return model.Node{}, err
	}
	if !want.ControlPlane {
		cp, at := b.controlPlane()
		if cp == nil {
			return model.Node{}, errNoControlPlane
		}
		if !at.Is4() {
			return model.Node{}, fmt.Errorf("the control plane's private address %q isn't an IPv4 address", at.String())
		}
		if _, err := host.Run(ctx, reachScript(at), nil); err != nil {
			return model.Node{}, err
		}
		a, err := b.connect(ctx)
		if err != nil {
			return model.Node{}, err
		}
		v, err := a.client.Discovery().ServerVersionWithContext(ctx)
		if err != nil {
			return model.Node{}, fmt.Errorf("reading k3s's version on the control plane: %w", err)
		}
		if v.GitVersion != c.Version {
			return model.Node{}, fmt.Errorf("the control plane runs k3s %s, and the cluster is to run %s", v.GitVersion, c.Version)
		}
	}
	gogc, gomemlimit := memorySettings(f.memoryMiB, r)
	return model.Node{
		Name:           want.Name,
		ControlPlane:   want.ControlPlane,
		PrivateAddress: private.addr,
		Interface:      private.iface,
		PublicAddress:  f.publicAddress(),
		Architecture:   f.architecture,
		MemoryMiB:      f.memoryMiB,
		GOGC:           gogc,
		GOMEMLIMIT:     gomemlimit,
	}, nil
}

const (
	undoTimeout     = 5 * time.Minute
	readyTimeout    = 10 * time.Minute
	drainTimeout    = 3 * time.Minute
	uncordonTimeout = 30 * time.Second
	goneTimeout     = time.Minute
)

func (b *Backend) AddNode(ctx context.Context, host orchestrator.Host, n model.Node, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeAndLeft(ctx, b.addNode(ctx, host, n, tell))
}

func (b *Backend) addNode(ctx context.Context, host orchestrator.Host, n model.Node, tell func(orchestrator.Progress)) error {
	r := roleOf(n.ControlPlane)
	if err := checkNodeNames(n.Name, n.Interface); err != nil {
		return err
	}
	if !n.PrivateAddress.Is4() {
		return fmt.Errorf("%q isn't an IPv4 private address", n.PrivateAddress)
	}
	if err := checkClusterNetworkOverlap(n.PrivateAddress); err != nil {
		return err
	}
	n.RegistryTLS = n.RegistryTLS.Clone()
	c := b.clusterSnapshot()
	if n.RegistryTLS != nil {
		if err := n.RegistryTLS.Validate(); err != nil {
			return err
		}
	}
	if c.Registry != "" {
		if c.RegistryPort == 0 {
			return errors.New("registry port is required")
		}
		if n.RegistryTLS == nil {
			return errors.New("registry TLS credentials are required")
		}
	}
	cp, at := b.controlPlane()
	if n.ControlPlane && cp != nil {
		return errors.New("the cluster has a control plane already")
	}
	if !n.ControlPlane && cp == nil {
		return errNoControlPlane
	}
	if n.ControlPlane {
		if err := c.CertManager.Validate(); err != nil {
			return err
		}
	}
	script, err := installScript(c, n.Architecture, r)
	if err != nil {
		return err
	}
	var token string
	var a *api
	if n.ControlPlane {
		token, at = rand.Text(), n.PrivateAddress
	} else {
		if c.Registry != "" && !at.Is4() {
			return fmt.Errorf("%q isn't an IPv4 control-plane address", at)
		}
		out, err := cp.Run(ctx, "cat "+agentTokenFile, nil)
		if err != nil {
			return fmt.Errorf("reading the join token on the control plane: %w", err)
		}
		token = strings.TrimSpace(out)
		if a, err = b.connect(ctx); err != nil {
			return err
		}
		if _, err := a.client.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{}); err == nil {
			return fmt.Errorf("the cluster has a node %s already", n.Name)
		} else if !apierrors.IsNotFound(err) {
			return fmt.Errorf("reading node %s: %w", n.Name, err)
		}
	}

	reconciled := false
	if !n.ControlPlane {
		reconciled = true
		if err := a.reconcileAppNetworkPolicies(ctx, n, ""); err != nil {
			if ctx.Err() == nil {
				err = leftError{err}
			}
			undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
			defer cancel()
			if uerr := a.reconcileAppNetworkPolicies(undo, model.Node{}, n.Name); uerr != nil {
				err = errors.Join(err, leftError{uerr})
			}
			return err
		}
	}

	a, err = b.install(ctx, host, n, a, script, nodeFiles(n, c, at, token), tell)
	wrote := false
	if err == nil && !n.ControlPlane {
		wrote = true
		err = b.writeCertificates(ctx, a, cp, n, "")
	}
	if err != nil {
		if ctx.Err() == nil {
			err = leftError{err}
		}
		tell(orchestrator.Progress{Step: orchestrator.Uninstalling})
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
		defer cancel()
		if _, uerr := host.Run(undo, uninstallScript(r), nil); uerr != nil {
			err = errors.Join(err, leftError{fmt.Errorf("uninstalling from %s: %w", n.Name, uerr)})
		}
		if !n.ControlPlane {
			if uerr := a.deleteNode(undo, n.Name); uerr != nil {
				err = errors.Join(err, leftError{fmt.Errorf("deleting node %s: %w", n.Name, uerr)})
			}
		}
		if wrote {
			if uerr := b.writeCertificates(undo, a, cp, model.Node{}, n.Name); uerr != nil {
				err = errors.Join(err, leftError{uerr})
			}
		}
		if reconciled {
			if uerr := a.reconcileAppNetworkPolicies(undo, model.Node{}, n.Name); uerr != nil {
				err = errors.Join(err, leftError{uerr})
			}
		}
		return err
	}
	if n.ControlPlane {
		b.mu.Lock()
		b.host, b.api, b.cluster.ControlPlane = host, a, n.PrivateAddress
		b.mu.Unlock()
	}
	return nil
}

func (b *Backend) install(ctx context.Context, host orchestrator.Host, n model.Node, a *api, script string, files []file, tell func(orchestrator.Progress)) (*api, error) {
	tell(orchestrator.Progress{Step: orchestrator.Installing})
	for _, f := range files {
		if err := write(ctx, host, f.path, f.content); err != nil {
			return a, fmt.Errorf("writing %s: %w", f.path, err)
		}
	}
	tell(orchestrator.Progress{Step: orchestrator.Installing, State: "downloading k3s " + b.clusterSnapshot().Version})
	tellStarting := func() {
		tell(orchestrator.Progress{Step: orchestrator.Starting})
		tell(orchestrator.Progress{Step: orchestrator.Starting, State: "starting k3s"})
	}
	if n.ControlPlane {
		starting := false
		downloaded := make(chan struct{})
		go func() {
			defer close(downloaded)
			if _, err := host.Run(ctx, downloadedScript, nil); err == nil {
				starting = true
				tellStarting()
			}
		}()
		_, err := host.RunStoppable(ctx, script)
		<-downloaded
		if err != nil {
			return a, fmt.Errorf("installing k3s: %w", err)
		}
		if !starting {
			tellStarting()
		}
		if a, err = connectThrough(ctx, host); err != nil {
			return a, err
		}
		tell(orchestrator.Progress{Step: orchestrator.WaitingForNode})
		return a, a.waitReady(ctx, n, tell)
	}
	if _, err := host.RunStoppable(ctx, script); err != nil {
		return a, fmt.Errorf("installing k3s: %w", err)
	}
	tell(orchestrator.Progress{Step: orchestrator.Starting})
	tell(orchestrator.Progress{Step: orchestrator.WaitingForNode})
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	started, ready := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := host.RunStoppable(ctx, startScript)
		started <- err
	}()
	go func() { ready <- a.waitReady(ctx, n, tell) }()
	select {
	case err := <-ready:
		return a, err
	case err := <-started:
		if err != nil {
			cancel()
			<-ready
			return a, fmt.Errorf("starting k3s: %w", err)
		}
		return a, <-ready
	}
}

func (a *api) waitReady(ctx context.Context, n model.Node, tell func(orchestrator.Progress)) error {
	var last error
	state := func(text string) {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: text})
	}
	err := poll(ctx, readyTimeout, 2*time.Second, func(ctx context.Context) (bool, error) {
		node, err := a.client.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				state("not in the cluster yet")
			}
			last = err
			return false, nil
		}
		last = nil
		switch {
		case !nodeReady(node):
			state("in the cluster, not Ready")
		case internalIP(node) != n.PrivateAddress.String() || public(n.PublicAddress) && externalIP(node) != n.PublicAddress.String():
			state("Ready, not at its addresses yet")
		default:
			state("Ready")
			return true, nil
		}
		return false, nil
	})
	if !errors.Is(err, errNotInTime) {
		return err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s isn't Ready at %s after %s", n.Name, n.PrivateAddress, readyTimeout)
	if public(n.PublicAddress) {
		fmt.Fprintf(&b, ", with the public address %s", n.PublicAddress)
	}
	if last != nil {
		fmt.Fprintf(&b, ": %v", last)
	}
	detail, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if nodes, err := a.client.CoreV1().Nodes().List(detail, metav1.ListOptions{}); err == nil {
		for _, node := range nodes.Items {
			ready := "not ready"
			if nodeReady(&node) {
				ready = "ready"
			}
			at := internalIP(&node)
			if public := externalIP(&node); public != "" {
				at += " and " + public
			}
			fmt.Fprintf(&b, "\nnode %s at %s: %s", node.Name, at, ready)
		}
	}
	return fmt.Errorf("%s\n%s", b.String(), a.diagnostics(ctx, metav1.NamespaceAll))
}

func nodeReady(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func externalIP(n *corev1.Node) string {
	for _, a := range n.Status.Addresses {
		if a.Type == corev1.NodeExternalIP {
			return a.Address
		}
	}
	return ""
}

func internalIP(n *corev1.Node) string {
	for _, a := range n.Status.Addresses {
		if a.Type == corev1.NodeInternalIP {
			return a.Address
		}
	}
	return ""
}

func (b *Backend) RemoveNode(ctx context.Context, name string, host orchestrator.Host, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeAndLeft(ctx, b.removeNode(ctx, name, host, o, tell))
}

func (b *Backend) removeNode(ctx context.Context, name string, host orchestrator.Host, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	_, err = a.client.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("reading node %s: %w", name, err)
	}
	there := err == nil
	if there && !o.Unreachable {
		if !o.LoseVolumes {
			held, err := a.volumes(ctx, name)
			if err != nil {
				return err
			}
			if len(held) > 0 {
				return &orchestrator.VolumesError{Node: name, Volumes: held}
			}
		}
		tell(orchestrator.Progress{Step: orchestrator.Draining})
		if err := a.drain(ctx, name, tell); err != nil {
			return err
		}
	}
	if host != nil {
		tell(orchestrator.Progress{Step: orchestrator.Uninstalling})
		if _, err := host.Run(ctx, uninstallScript(agentRole), nil); err != nil {
			return fmt.Errorf("uninstalling from %s: %w", name, err)
		}
	}
	if cp, _ := b.controlPlane(); cp != nil {
		if err := b.writeCertificates(ctx, a, cp, model.Node{}, name); err != nil {
			return err
		}
	}
	if err := a.reconcileAppNetworkPolicies(ctx, model.Node{}, name); err != nil {
		return err
	}
	if there {
		tell(orchestrator.Progress{Step: orchestrator.Deleting})
		if err := a.deleteNode(ctx, name); err != nil {
			return fmt.Errorf("deleting node %s: %w", name, err)
		}
	}
	return nil
}

func (b *Backend) Uninstall(ctx context.Context, host orchestrator.Host, n model.Node) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	_, err := host.Run(ctx, uninstallScript(roleOf(n.ControlPlane)), nil)
	return causeIfEnded(ctx, err)
}

func (a *api) volumes(ctx context.Context, name string) ([]string, error) {
	list, err := a.client.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing volumes: %w", err)
	}
	var held []string
	for _, pv := range list.Items {
		if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
			continue
		}
		for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
			for _, e := range term.MatchExpressions {
				if e.Key == corev1.LabelHostname && e.Operator == corev1.NodeSelectorOpIn && slices.Contains(e.Values, name) && !slices.Contains(held, pv.Name) {
					held = append(held, pv.Name)
				}
			}
			for _, e := range term.MatchFields {
				if e.Key == "metadata.name" && e.Operator == corev1.NodeSelectorOpIn && slices.Contains(e.Values, name) && !slices.Contains(held, pv.Name) {
					held = append(held, pv.Name)
				}
			}
		}
	}
	return held, nil
}

func (a *api) deleteNode(ctx context.Context, name string) error {
	nodes := a.client.CoreV1().Nodes()
	node, err := nodes.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := nodes.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &node.UID}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	err = poll(ctx, goneTimeout, time.Second, func(ctx context.Context) (bool, error) {
		now, err := nodes.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return err == nil && now.UID != node.UID, err
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("it is still there after %s", goneTimeout)
	}
	return err
}

func (a *api) drain(ctx context.Context, name string, tell func(orchestrator.Progress)) error {
	if err := a.schedulable(ctx, name, false); err != nil {
		return fmt.Errorf("draining %s: %w", name, err)
	}
	err := a.evictAll(ctx, name, tell)
	if err == nil {
		err = a.waitVolumesDetached(ctx, name)
	}
	if err != nil {
		err = fmt.Errorf("draining %s: %w", name, err)
		back, cancel := context.WithTimeout(context.WithoutCancel(ctx), uncordonTimeout)
		defer cancel()
		if uerr := a.schedulable(back, name, true); uerr != nil {
			err = errors.Join(err, leftError{fmt.Errorf("uncordoning %s: %w", name, uerr)})
		}
	}
	return err
}

func (a *api) waitVolumesDetached(ctx context.Context, name string) error {
	var attached []string
	err := poll(ctx, drainTimeout, time.Second, func(ctx context.Context) (bool, error) {
		list, err := a.client.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("listing volume attachments: %w", err)
		}
		attached = nil
		for _, va := range list.Items {
			if va.Spec.NodeName == name {
				attached = append(attached, va.Name)
			}
		}
		return len(attached) == 0, nil
	})
	if errors.Is(err, errNotInTime) {
		slices.Sort(attached)
		return fmt.Errorf("volumes still attached after %s: %s", drainTimeout, strings.Join(attached, ", "))
	}
	return err
}

func (a *api) schedulable(ctx context.Context, name string, yes bool) error {
	patch := fmt.Sprintf(`{"spec":{"unschedulable":%t}}`, !yes)
	_, err := a.client.CoreV1().Nodes().Patch(ctx, name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

func (a *api) evictAll(ctx context.Context, name string, tell func(orchestrator.Progress)) error {
	told := items{tell: tell, step: orchestrator.Draining, gone: "moved"}
	var remaining, blocked []string
	var found map[types.UID]bool
	var apps map[types.UID]string
	err := poll(ctx, drainTimeout, time.Second, func(ctx context.Context) (bool, error) {
		pods, err := a.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=" + name})
		if err != nil {
			return false, fmt.Errorf("listing its pods: %w", err)
		}
		var evict []corev1.Pod
		var alone []string
		for _, p := range pods.Items {
			if _, static := p.Annotations[corev1.MirrorPodAnnotationKey]; static {
				continue
			}
			owner := metav1.GetControllerOf(&p)
			if owner != nil && owner.Kind == "DaemonSet" {
				continue
			}
			if found != nil && !found[p.UID] {
				continue
			}
			if owner == nil && p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
				alone = append(alone, p.Namespace+"/"+p.Name)
			}
			evict = append(evict, p)
		}
		if len(alone) > 0 {
			return false, fmt.Errorf("no controller would start these pods again: %s; delete them, or give them one", strings.Join(alone, ", "))
		}
		if found == nil {
			found = map[types.UID]bool{}
			for _, p := range evict {
				found[p.UID] = true
			}
		}
		if apps == nil && len(evict) > 0 {
			owners, err := a.owners(ctx)
			if err != nil {
				return false, err
			}
			apps = map[types.UID]string{}
			for _, p := range evict {
				apps[p.UID] = owners.of(&p).Name
			}
		}
		told.are(stoppingBy(evict, func(p corev1.Pod) string { return drainingItem(p, apps[p.UID]) })...)
		remaining, blocked = nil, nil
		for _, p := range evict {
			remaining = append(remaining, p.Namespace+"/"+p.Name)
			if p.DeletionTimestamp != nil {
				continue
			}
			err := a.client.PolicyV1().Evictions(p.Namespace).Evict(ctx, &policyv1.Eviction{ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace}})
			switch {
			case err == nil, apierrors.IsNotFound(err):
			case apierrors.IsTooManyRequests(err):
				blocked = append(blocked, p.Namespace+"/"+p.Name+": "+err.Error())
			case apierrors.IsForbidden(err) && apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause):
			default:
				return false, fmt.Errorf("evicting %s/%s: %w", p.Namespace, p.Name, err)
			}
		}
		return len(remaining) == 0, nil
	})
	if err != nil {
		told.fail()
	}
	if !errors.Is(err, errNotInTime) {
		return err
	}
	if len(blocked) > 0 {
		return fmt.Errorf("these pods can't be evicted in time:\n%s", strings.Join(blocked, "\n"))
	}
	return fmt.Errorf("these pods are still there: %s", strings.Join(remaining, ", "))
}

func drainingItem(p corev1.Pod, app string) string {
	name := stoppingItem(p)
	if app != "" {
		return app + "-" + name
	}
	if !ownNamespace(p.Namespace) {
		return name
	}
	if _, of, ok := strings.Cut(name, "/"); ok {
		return of
	}
	return name
}
