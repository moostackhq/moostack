package k3s

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"io/fs"
	"math/big"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing/synctest"
	"time"

	"fmt"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"net/netip"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func factsOf(t *testing.T, addrs []string, routes ...string) facts {
	t.Helper()
	out := "arch=x86_64\nmem_kib=2013456\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\n"
	for _, a := range addrs {
		out += "addr=" + a + "\n"
	}
	for _, r := range routes {
		out += "route=" + r + "\n"
	}
	f, err := parseFacts(out)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestParseFacts(t *testing.T) {
	t.Parallel()
	f := factsOf(t, []string{"lo 127.0.0.1/8", "eth0 192.0.2.10/32", "eth0:1 10.19.0.5/16", "ens10@if3 10.0.0.2/32"}, "eth0")
	if f.architecture != "amd64" || f.memoryMiB != 1966 || !f.systemd || f.k3s {
		t.Errorf("facts = %+v", f)
	}
	want := []address{
		{iface: "lo", addr: netip.MustParseAddr("127.0.0.1")},
		{iface: "eth0", addr: netip.MustParseAddr("192.0.2.10")},
		{iface: "eth0", addr: netip.MustParseAddr("10.19.0.5")},
		{iface: "ens10", addr: netip.MustParseAddr("10.0.0.2")},
	}
	if len(f.addresses) != len(want) {
		t.Fatalf("addresses = %v, want %v", f.addresses, want)
	}
	for i := range want {
		if f.addresses[i] != want[i] {
			t.Errorf("address %d = %v, want %v", i, f.addresses[i], want[i])
		}
	}
	if err := f.check(controlPlaneRole); err != nil {
		t.Errorf("Check: %v", err)
	}
}

func TestCheckRefusesHostsThatCantBeNodes(t *testing.T) {
	t.Parallel()
	for name, out := range map[string]string{
		"architecture": "arch=riscv64\nmem_kib=2000000\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\n",
		"no systemd":   "arch=x86_64\nmem_kib=2000000\nhas=curl\nhas=flock\nhas=ip\n",
		"k3s already":  "arch=aarch64\nmem_kib=2000000\nsystemd=yes\nk3s=yes\nhas=curl\nhas=flock\nhas=ip\n",
		"no curl":      "arch=x86_64\nmem_kib=2000000\nsystemd=yes\nhas=flock\nhas=ip\n",
		"no flock":     "arch=x86_64\nmem_kib=2000000\nsystemd=yes\nhas=curl\nhas=ip\n",
		"no ip":        "arch=x86_64\nmem_kib=2000000\nsystemd=yes\nhas=curl\nhas=flock\n",
		"too small":    "arch=x86_64\nmem_kib=500000\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\n",
		"no memory":    "arch=x86_64\nmem_kib=-5\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\n",
	} {
		t.Run(name, func(t *testing.T) {
			f, err := parseFacts(out)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.check(agentRole); err == nil {
				t.Error("Check passed")
			}
		})
	}
}

func TestPrivateAddress(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		addrs  []string
		routes []string
		want   string
	}{
		{"Hetzner", []string{"lo 127.0.0.1/8", "eth0 192.0.2.10/32", "enp7s0 10.0.0.2/32"}, []string{"eth0"}, "10.0.0.2 enp7s0"},
		{"Hetzner ens10", []string{"eth0 192.0.2.10/32", "ens10 10.1.0.3/32"}, []string{"eth0"}, "10.1.0.3 ens10"},
		{"DigitalOcean anchor and VPC", []string{"eth0 192.0.2.10/20", "eth0 10.19.0.5/16", "eth1 10.116.0.2/20"}, []string{"eth0"}, "10.116.0.2 eth1"},
		{"Docker", []string{"eth0 192.0.2.10/32", "ens10 10.0.0.2/32", "docker0 172.17.0.1/16", "br-1a2b 172.18.0.1/16"}, []string{"eth0"}, "10.0.0.2 ens10"},
		{"after k3s", []string{"eth0 192.0.2.10/32", "ens10 10.0.0.2/32", "flannel.1 10.42.0.0/32", "cni0 10.42.0.1/24"}, []string{"eth0"}, "10.0.0.2 ens10"},
		{"only a private network, with the default route", []string{"eth0 192.168.1.20/24"}, []string{"eth0"}, "192.168.1.20 eth0"},
		{"a management link and a private network", []string{"ens3 10.0.2.15/24", "ens4 10.0.1.2/24"}, []string{"ens3"}, "10.0.1.2 ens4"},
	} {
		t.Run(c.name, func(t *testing.T) {
			a, err := factsOf(t, c.addrs, c.routes...).privateAddress(netip.Addr{})
			if err != nil {
				t.Fatal(err)
			}
			if got := a.addr.String() + " " + a.iface; got != c.want {
				t.Errorf("got %s, want %s", got, c.want)
			}
		})
	}
}

func TestPrivateAddressRefusesWhenItCantTell(t *testing.T) {
	t.Parallel()
	none := factsOf(t, []string{"lo 127.0.0.1/8", "eth0 192.0.2.10/32", "docker0 172.17.0.1/16"}, "eth0")
	if _, err := none.privateAddress(netip.Addr{}); err == nil || !strings.Contains(err.Error(), "--private-address") {
		t.Errorf("no private address: err = %v", err)
	}
	two := factsOf(t, []string{"eth0 192.0.2.10/32", "ens10 10.0.0.2/32", "ens11 10.1.0.2/32"}, "eth0")
	_, err := two.privateAddress(netip.Addr{})
	if err == nil || !strings.Contains(err.Error(), "10.0.0.2 on ens10") || !strings.Contains(err.Error(), "10.1.0.2 on ens11") {
		t.Errorf("two private networks: err = %v", err)
	}
	a, err := two.privateAddress(netip.MustParseAddr("10.1.0.2"))
	if err != nil || a.iface != "ens11" {
		t.Errorf("override: %v, %v", a, err)
	}
	if _, err := two.privateAddress(netip.MustParseAddr("10.9.9.9")); err == nil {
		t.Error("an override the host doesn't have was taken")
	}
}

func TestMemory(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		mib                    int
		controlPlane           bool
		wantGOGC, wantMemLimit string
	}{
		{1966, true, "25", "491MiB"},
		{1966, false, "25", "196MiB"},
		{4096, true, "25", "1024MiB"},
		{4100, true, "25", "1024MiB"},
		{3900, false, "25", "390MiB"},
		{5120, false, "25", "512MiB"},
		{5130, false, "25", "512MiB"},
		{7900, true, "25", "1024MiB"},
		{16000, false, "25", "512MiB"},
	} {
		gogc, limit := memorySettings(c.mib, roleOf(c.controlPlane))
		if gogc != c.wantGOGC || limit != c.wantMemLimit {
			t.Errorf("Memory(%d, %v) = %q, %q, want %q, %q", c.mib, c.controlPlane, gogc, limit, c.wantGOGC, c.wantMemLimit)
		}
	}
}

func TestMemoryDropInLeavesGOGCToGoWithoutOne(t *testing.T) {
	t.Parallel()
	if got := memoryDropIn("", "1600MiB"); strings.Contains(got, "GOGC") || !strings.Contains(got, "Environment=GOMEMLIMIT=1600MiB") {
		t.Errorf("drop-in:\n%s", got)
	}
	if got := memoryDropIn("25", "491MiB"); !strings.Contains(got, "Environment=GOGC=25\n") {
		t.Errorf("drop-in:\n%s", got)
	}
}

func TestConfigs(t *testing.T) {
	t.Parallel()
	n := model.Node{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10"}
	agent := agentConfig(n, netip.MustParseAddr("10.0.0.2"), "K10::server:abc")
	for _, want := range []string{"server: https://10.0.0.2:6443", "token: K10::server:abc", "node-ip: 10.0.0.3", "flannel-iface: ens10", "node-name: node2"} {
		if !strings.Contains(agent, want) {
			t.Errorf("agent config lacks %q:\n%s", want, agent)
		}
	}
	reg := registries("moostack.local", netip.MustParseAddrPort("10.0.0.2:5000"))
	for _, want := range []string{
		"moostack.local:",
		"https://10.0.0.2:5000",
		"10.0.0.2:5000:",
		"ca_file: /etc/rancher/k3s/registry-ca.crt",
		"cert_file: /etc/rancher/k3s/registry-client.crt",
		"key_file: /etc/rancher/k3s/registry-client.key",
	} {
		if !strings.Contains(reg, want) {
			t.Errorf("registries lacks %q:\n%s", want, reg)
		}
	}
	if strings.Contains(reg, "http://") {
		t.Errorf("registries uses plain http:\n%s", reg)
	}
}

func TestKubeletConfigReservesMemoryForK3s(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		mib          int
		controlPlane bool
		want         []string
	}{
		{1974, true, []string{"memory: 200Mi", "memory: 650Mi", "memory.available: 100Mi", "kind: KubeletConfiguration"}},
		{1974, false, []string{"memory: 250Mi", "memory.available: 100Mi"}},
		{16000, false, []string{"memory.available: 800Mi"}},
	} {
		got := kubeletConfig(c.mib, roleOf(c.controlPlane))
		for _, w := range c.want {
			if !strings.Contains(got, w) {
				t.Errorf("KubeletConfig(%d, %v) lacks %q:\n%s", c.mib, c.controlPlane, w, got)
			}
		}
	}
}

func TestCheckWantsMemoryForTheRole(t *testing.T) {
	t.Parallel()
	facts := func(mib int) facts {
		f, err := parseFacts(fmt.Sprintf("arch=x86_64\nmem_kib=%d\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\n", mib*1024))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	for _, role := range []role{controlPlaneRole, agentRole} {
		least := minMemoryMiB(role)
		if err := facts(least).check(role); err != nil {
			t.Errorf("%s of %d MiB refused: %v", role, least, err)
		}
		if err := facts(least - 1).check(role); err == nil || !strings.Contains(err.Error(), "MiB of memory") {
			t.Errorf("%s of %d MiB: %v", role, least-1, err)
		}
	}
	if minMemoryMiB(controlPlaneRole) != 200+650+100+256 || minMemoryMiB(agentRole) != 200+250+100+256 {
		t.Errorf("MinMemoryMiB = %d, %d", minMemoryMiB(controlPlaneRole), minMemoryMiB(agentRole))
	}
}

func TestPrivateAddressOverrideMustBePrivateIPv4(t *testing.T) {
	t.Parallel()
	f := factsOf(t, []string{"eth0 203.0.113.10/32", "ens10 10.0.0.2/32"}, "eth0")
	if _, err := f.privateAddress(netip.MustParseAddr("203.0.113.10")); err == nil {
		t.Error("a public address was taken")
	}
	if _, err := f.privateAddress(netip.MustParseAddr("fd00::1")); err == nil {
		t.Error("an IPv6 address was taken")
	}
	if a, err := f.privateAddress(netip.MustParseAddr("10.0.0.2")); err != nil || a.iface != "ens10" {
		t.Errorf("a private override: %v, %v", a, err)
	}
}

func TestServerConfigBindsThePrivateAddressAndSetsAnAgentToken(t *testing.T) {
	t.Parallel()
	got := serverConfig(model.Node{Name: "node1", PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10"}, "agenttoken")
	for _, want := range []string{"bind-address: 10.0.0.2", "advertise-address: 10.0.0.2", "node-ip: 10.0.0.2", "agent-token: agenttoken"} {
		if !strings.Contains(got, want) {
			t.Errorf("lacks %q:\n%s", want, got)
		}
	}
}

func TestOnlyTheServerConfigTurnsOffMetricsServer(t *testing.T) {
	t.Parallel()
	n := model.Node{Name: "node1", PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10"}
	if got := serverConfig(n, "t"); !strings.Contains(got, "\ndisable:\n    - metrics-server\n") {
		t.Errorf("the server config doesn't disable metrics-server:\n%s", got)
	}
	if got := agentConfig(n, n.PrivateAddress, "t"); strings.Contains(got, "disable") {
		t.Errorf("the agent config disables something:\n%s", got)
	}
}

func TestInstallScriptValidatesVersionAndArchAndFormatsURL(t *testing.T) {
	t.Parallel()
	if _, err := installScript(Cluster{Version: ""}, "amd64", agentRole); err == nil {
		t.Error("an empty version was taken")
	}
	if _, err := installScript(Cluster{Version: "v1.37.2;id"}, "amd64", agentRole); err == nil {
		t.Error("an invalid version was taken")
	}
	c := testClusterPins()
	if _, err := installScript(c, "riscv64", agentRole); err == nil {
		t.Error("an unsupported arch was taken")
	}
	got, err := installScript(Cluster{Version: "v1.38.0+k3s1"}, "amd64", agentRole)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"INSTALL_K3S_VERSION='v1.38.0+k3s1'",
		"INSTALL_K3S_EXEC=agent",
		"--max-time",
		"mktemp",
		"https://raw.githubusercontent.com/k3s-io/k3s/v1.38.0%2Bk3s1/install.sh",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "sha256sum") {
		t.Errorf("installScript should not run sha256sum:\n%s", got)
	}
	arm, err := installScript(c, "arm64", controlPlaneRole)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(arm, "INSTALL_K3S_EXEC=server") {
		t.Errorf("arm64 script lacks server exec:\n%s", arm)
	}
}

func TestNodeScriptsParse(t *testing.T) {
	t.Parallel()
	install, _ := installScript(testClusterPins(), "amd64", controlPlaneRole)
	scripts := map[string]string{
		"facts":          factsScript,
		"install":        install,
		"uninstall cp":   uninstallScript(controlPlaneRole),
		"uninstall node": uninstallScript(agentRole),
		"downloaded":     downloadedScript,
		"reach":          reachScript(netip.MustParseAddr("10.0.0.2")),
	}
	for _, sh := range []string{"sh", "bash", "dash"} {
		if _, err := exec.LookPath(sh); err != nil {
			continue
		}
		for name, script := range scripts {
			if out, err := exec.Command(sh, "-n", "-c", script).CombinedOutput(); err != nil {
				t.Errorf("%s: %s doesn't parse: %v\n%s", sh, name, err, out)
			}
		}
	}
}

func TestUninstallRemovesOnlyWhatMooctlWrote(t *testing.T) {
	t.Parallel()
	agent := uninstallScript(agentRole)
	for _, never := range []string{"/var/lib/moostack", "/etc/moostack", "rm -rf"} {
		if strings.Contains(agent, never) {
			t.Errorf("a node's uninstall touches %s:\n%s", never, agent)
		}
	}
	cp := uninstallScript(controlPlaneRole)
	for _, want := range []string{configFile, kubeletDropIn, "rmdir"} {
		if !strings.Contains(cp, want) {
			t.Errorf("the control plane's uninstall lacks %s:\n%s", want, cp)
		}
	}
}

func TestTheFilesOfANodeNameTheRegistryAndUninstallRemovesEachOfThem(t *testing.T) {
	t.Parallel()
	tlsMat := &model.RegistryTLS{
		CACert:     []byte("CA-PEM\n"),
		ClientCert: []byte("CLIENT-CERT-PEM\n"),
		ClientKey:  []byte("CLIENT-KEY-PEM\n"),
	}
	wantReg := strings.Join([]string{
		"configs:",
		"    10.0.0.2:5001:",
		"        tls:",
		"            ca_file: /etc/rancher/k3s/registry-ca.crt",
		"            cert_file: /etc/rancher/k3s/registry-client.crt",
		"            key_file: /etc/rancher/k3s/registry-client.key",
		"mirrors:",
		"    registry.test:",
		"        endpoint:",
		"            - https://10.0.0.2:5001",
		"",
	}, "\n")
	for _, r := range []role{controlPlaneRole, agentRole} {
		n := model.Node{Name: "node2", ControlPlane: r.controlPlane, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", MemoryMiB: 4096, GOMEMLIMIT: "409MiB", RegistryTLS: tlsMat}
		files := map[string]string{}
		uninstall := uninstallScript(r)
		for _, f := range nodeFiles(n, Cluster{Registry: "registry.test", RegistryPort: 5001}, netip.MustParseAddr("10.0.0.2"), "t") {
			files[f.path] = f.content
			if !strings.Contains(uninstall, " "+f.path) {
				t.Errorf("%s: the uninstall leaves %s:\n%s", r, f.path, uninstall)
			}
		}
		if got := files[registriesFile]; got != wantReg {
			t.Errorf("%s: registries:\n%s\nwant:\n%s", r, got, wantReg)
		}
		if got := files[registryCACertFile]; got != "CA-PEM\n" {
			t.Errorf("%s: %s = %q", r, registryCACertFile, got)
		}
		if got := files[registryCertFile]; got != "CLIENT-CERT-PEM\n" {
			t.Errorf("%s: %s = %q", r, registryCertFile, got)
		}
		if got := files[registryKeyFile]; got != "CLIENT-KEY-PEM\n" {
			t.Errorf("%s: %s = %q", r, registryKeyFile, got)
		}
	}
}

type uploadOrderHost struct {
	mu           sync.Mutex
	runs         []string
	uploads      []string
	modes        map[string]fs.FileMode
	contents     map[string]string
	failStop     error
	uploadBefore bool
}

func (h *uploadOrderHost) Run(_ context.Context, cmd string, _ io.Reader) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs = append(h.runs, cmd)
	return "", nil
}

func (h *uploadOrderHost) RunStoppable(_ context.Context, cmd string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs = append(h.runs, cmd)
	allPresent := true
	for _, wantPath := range []string{registryCACertFile, registryCertFile, registryKeyFile, registriesFile} {
		if _, ok := h.modes[wantPath]; !ok {
			allPresent = false
			break
		}
	}
	if allPresent {
		h.uploadBefore = true
	}
	return "", h.failStop
}

func (h *uploadOrderHost) Upload(_ context.Context, path string, r io.Reader, mode fs.FileMode) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.modes == nil {
		h.modes = map[string]fs.FileMode{}
		h.contents = map[string]string{}
	}
	h.uploads = append(h.uploads, path)
	h.modes[path] = mode
	h.contents[path] = string(data)
	return nil
}

func (h *uploadOrderHost) DialTCP(context.Context, string) (net.Conn, error) {
	return nil, errors.New("unexpected dial")
}

func validTestRegistryTLS(t *testing.T) *model.RegistryTLS {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(cryptorand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "node"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	leafDER, err := x509.CreateCertificate(cryptorand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	return &model.RegistryTLS{
		CACert:     pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		ClientCert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		ClientKey:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}),
	}
}

func TestAddNodeRegistryTLSValidationAnd0600Uploads(t *testing.T) {
	t.Parallel()
	valid := validTestRegistryTLS(t)
	for name, tc := range map[string]struct {
		cluster Cluster
		tls     *model.RegistryTLS
		wantErr string
	}{
		"missing with registry":      {Cluster{Version: DefaultVersion, Registry: "moostack.local", RegistryPort: 5000}, nil, "required"},
		"zero port with registry":    {Cluster{Version: DefaultVersion, Registry: "moostack.local", RegistryPort: 0}, valid, "port"},
		"missing ca with registry":   {Cluster{Version: DefaultVersion, Registry: "moostack.local", RegistryPort: 5000}, &model.RegistryTLS{ClientCert: valid.ClientCert, ClientKey: valid.ClientKey}, "incomplete"},
		"missing cert with registry": {Cluster{Version: DefaultVersion, Registry: "moostack.local", RegistryPort: 5000}, &model.RegistryTLS{CACert: valid.CACert, ClientKey: valid.ClientKey}, "incomplete"},
		"missing key with registry":  {Cluster{Version: DefaultVersion, Registry: "moostack.local", RegistryPort: 5000}, &model.RegistryTLS{CACert: valid.CACert, ClientCert: valid.ClientCert}, "incomplete"},
		"corrupt pem with registry":  {Cluster{Version: DefaultVersion, Registry: "moostack.local", RegistryPort: 5000}, &model.RegistryTLS{CACert: []byte("bad"), ClientCert: []byte("bad"), ClientKey: []byte("bad")}, "PEM"},
		"partial without registry":   {Cluster{Version: DefaultVersion}, &model.RegistryTLS{CACert: valid.CACert}, "incomplete"},
	} {
		t.Run(name, func(t *testing.T) {
			h := &uploadOrderHost{}
			told := false
			b := Through(nil, tc.cluster)
			n := model.Node{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", MemoryMiB: 2048, RegistryTLS: tc.tls}
			err := b.AddNode(t.Context(), h, n, func(orchestrator.Progress) { told = true })
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("AddNode err = %v, want substring %q", err, tc.wantErr)
			}
			if told || len(h.runs) != 0 || len(h.uploads) != 0 {
				t.Errorf("AddNode mutated or told progress on refusal: told=%t runs=%v uploads=%v", told, h.runs, h.uploads)
			}
		})
	}

	t.Run("worker refusal before touching control plane or worker", func(t *testing.T) {
		cpHost := &uploadOrderHost{}
		workerHost := &uploadOrderHost{}
		b := Through(cpHost, Cluster{Version: DefaultVersion, Registry: "moostack.local", RegistryPort: 5000, ControlPlane: netip.MustParseAddr("10.0.0.2")})
		told := false
		n := model.Node{Name: "node2", ControlPlane: false, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", MemoryMiB: 2048}
		if err := b.AddNode(t.Context(), workerHost, n, func(orchestrator.Progress) { told = true }); err == nil {
			t.Fatal("worker AddNode without RegistryTLS succeeded")
		}
		if told || len(cpHost.runs) != 0 || len(workerHost.runs) != 0 || len(workerHost.uploads) != 0 {
			t.Errorf("worker refusal touched hosts: told=%t cp=%v workerRuns=%v workerUploads=%v", told, cpHost.runs, workerHost.runs, workerHost.uploads)
		}

		bBadCP := Through(cpHost, Cluster{Version: DefaultVersion, Registry: "moostack.local", RegistryPort: 5000})
		nWithTLS := model.Node{Name: "node2", ControlPlane: false, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", MemoryMiB: 2048, RegistryTLS: valid}
		if err := bBadCP.AddNode(t.Context(), workerHost, nWithTLS, func(orchestrator.Progress) { told = true }); err == nil {
			t.Fatal("worker AddNode with invalid CP IP succeeded")
		}
		if told || len(cpHost.runs) != 0 || len(workerHost.runs) != 0 || len(workerHost.uploads) != 0 {
			t.Errorf("worker bad-CP refusal touched hosts: told=%t cp=%v worker=%v", told, cpHost.runs, workerHost.runs)
		}
	})

	h := &uploadOrderHost{failStop: errors.New("stop after upload")}
	cluster := testClusterPins()
	cluster.Registry = "moostack.local"
	cluster.RegistryPort = 5000
	b := Through(nil, cluster)
	n := model.Node{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 2048, RegistryTLS: valid}
	if err := b.AddNode(t.Context(), h, n, func(orchestrator.Progress) {}); err == nil {
		t.Fatal("expected install stop error")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.uploadBefore {
		t.Error("not all 4 registry files were uploaded before k3s install started")
	}
	for _, wantPath := range []string{registryCACertFile, registryCertFile, registryKeyFile, registriesFile} {
		if h.modes[wantPath] != 0o600 {
			t.Errorf("%s uploaded with mode %o, want 0600", wantPath, h.modes[wantPath])
		}
	}
	if h.contents[registryKeyFile] != string(valid.ClientKey) {
		t.Errorf("%s content mismatch", registryKeyFile)
	}
	keyLines := strings.Split(strings.TrimSpace(string(valid.ClientKey)), "\n")
	for _, cmd := range h.runs {
		if strings.Contains(cmd, keyLines[1]) || strings.Contains(cmd, "PRIVATE KEY") {
			t.Errorf("private key interpolated into shell command: %s", cmd)
		}
	}
}

func TestTheWaitsForAnInstallFindARunningOne(t *testing.T) {
	t.Parallel()
	install, err := installScript(testClusterPins(), "amd64", agentRole)
	if err != nil {
		t.Fatal(err)
	}
	for name, script := range map[string]string{"uninstall": uninstallScript(agentRole), "downloaded": downloadedScript} {
		m := regexp.MustCompile(`pgrep -f '([^']+)'`).FindStringSubmatch(script)
		if m == nil {
			t.Fatalf("%s: no pgrep in\n%s", name, script)
		}
		if !regexp.MustCompile(m[1]).MatchString(install) {
			t.Errorf("%s: its pgrep pattern %q doesn't match the install's command line:\n%s", name, m[1], install)
		}
		if regexp.MustCompile(m[1]).MatchString(script) {
			t.Errorf("%s: its own command line matches its pgrep pattern %q", name, m[1])
		}
	}
}

func TestUninstallDoesntWaitForItself(t *testing.T) {
	t.Parallel()
	for _, role := range []role{controlPlaneRole, agentRole} {
		script := uninstallScript(role)
		m := regexp.MustCompile(`pgrep -f '([^']+)'`).FindStringSubmatch(script)
		if m == nil {
			t.Fatalf("%s: no pgrep in\n%s", role, script)
		}
		if regexp.MustCompile(m[1]).MatchString(script) {
			t.Errorf("%s: the script's own command line matches its pgrep pattern %q", role, m[1])
		}
		if !strings.Contains(script, "exit $s") {
			t.Errorf("%s: the script doesn't exit with the uninstall's status", role)
		}
	}
}

func TestPublicAddress(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		addrs  []string
		routes []string
		want   string
	}{
		{"Hetzner", []string{"lo 127.0.0.1/8", "eth0 192.0.2.10/32", "enp7s0 10.0.0.2/32"}, []string{"eth0"}, "192.0.2.10"},
		{"DigitalOcean anchor and VPC", []string{"eth0 192.0.2.10/20", "eth0 10.19.0.5/16", "eth1 10.116.0.2/20"}, []string{"eth0"}, "192.0.2.10"},
		{"a floating address after the first", []string{"eth0 192.0.2.10/32", "eth0 198.51.100.7/32", "ens10 10.0.0.2/32"}, []string{"eth0"}, "192.0.2.10"},
		{"the one on the default route", []string{"eth1 198.51.100.7/32", "eth0 192.0.2.10/32", "ens10 10.0.0.2/32"}, []string{"eth0"}, "192.0.2.10"},
		{"no default route", []string{"eth1 198.51.100.7/32", "ens10 10.0.0.2/32"}, nil, "198.51.100.7"},
		{"behind NAT", []string{"eth0 192.168.1.20/24"}, []string{"eth0"}, "invalid IP"},
		{"a management link", []string{"ens3 10.0.2.15/24", "ens4 10.0.1.2/24"}, []string{"ens3"}, "invalid IP"},
		{"Tailscale", []string{"eth0 10.0.0.2/24", "tailscale0 100.101.102.103/32"}, []string{"eth0"}, "invalid IP"},
		{"link-local", []string{"eth0 169.254.169.254/32", "ens10 10.0.0.2/32"}, []string{"eth0"}, "invalid IP"},
		{"a container bridge with a public range", []string{"docker0 198.51.100.1/24", "ens10 10.0.0.2/32"}, nil, "invalid IP"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := factsOf(t, c.addrs, c.routes...).publicAddress().String(); got != c.want {
				t.Errorf("PublicAddress = %s, want %s", got, c.want)
			}
		})
	}
}

func TestConfigsNameThePublicAddressAsExternal(t *testing.T) {
	t.Parallel()
	n := model.Node{Name: "node1", PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10"}
	for name, config := range map[string]string{"server": serverConfig(n, "t"), "agent": agentConfig(n, n.PrivateAddress, "t")} {
		if strings.Contains(config, "node-external-ip") {
			t.Errorf("%s config of a node without a public address:\n%s", name, config)
		}
	}
	n.PublicAddress = netip.MustParseAddr("192.0.2.10")
	for name, config := range map[string]string{"server": serverConfig(n, "t"), "agent": agentConfig(n, n.PrivateAddress, "t")} {
		if !strings.Contains(config, "node-external-ip: 192.0.2.10\n") || !strings.Contains(config, "node-ip: 10.0.0.2\n") {
			t.Errorf("%s config:\n%s", name, config)
		}
	}
}

func TestTraefikConfigKeepsTheVisitorsAddress(t *testing.T) {
	t.Parallel()
	var config struct {
		Spec struct {
			ValuesContent string `yaml:"valuesContent"`
		}
	}
	if err := yaml.Unmarshal([]byte(traefikConfig()), &config); err != nil {
		t.Fatal(err)
	}
	var values struct {
		Deployment struct{ Kind string }
		Service    struct {
			Spec struct {
				Type                  string
				ExternalTrafficPolicy string `yaml:"externalTrafficPolicy"`
			}
		}
		Ports map[string]struct {
			HostPort int `yaml:"hostPort"`
		}
	}
	if err := yaml.Unmarshal([]byte(config.Spec.ValuesContent), &values); err != nil {
		t.Fatal(err)
	}
	if values.Deployment.Kind != "DaemonSet" || values.Service.Spec.ExternalTrafficPolicy != "Local" {
		t.Errorf("Traefik's kind %q and traffic policy %q", values.Deployment.Kind, values.Service.Spec.ExternalTrafficPolicy)
	}
	if values.Service.Spec.Type != "" {
		t.Errorf("the Service's type is %q, not the chart's LoadBalancer", values.Service.Spec.Type)
	}
	for name, p := range values.Ports {
		if p.HostPort != 0 {
			t.Errorf("port %s has a host port, which stops a new Traefik from starting beside the old", name)
		}
	}
}

func TestTraefikConfigEnforcesStrictPrefixMatching(t *testing.T) {
	t.Parallel()
	var config struct {
		Spec struct {
			ValuesContent string `yaml:"valuesContent"`
		}
	}
	if err := yaml.Unmarshal([]byte(traefikConfig()), &config); err != nil {
		t.Fatal(err)
	}
	var values struct {
		Providers struct {
			KubernetesIngress struct {
				AllowExternalNameServices bool `yaml:"allowExternalNameServices"`
				StrictPrefixMatching      bool `yaml:"strictPrefixMatching"`
			} `yaml:"kubernetesIngress"`
		}
	}
	if err := yaml.Unmarshal([]byte(config.Spec.ValuesContent), &values); err != nil {
		t.Fatal(err)
	}
	if !values.Providers.KubernetesIngress.StrictPrefixMatching {
		t.Error("providers.kubernetesIngress.strictPrefixMatching = false, want true")
	}
	if !values.Providers.KubernetesIngress.AllowExternalNameServices {
		t.Error("providers.kubernetesIngress.allowExternalNameServices = false, want true")
	}
}

type traefikConfigHost struct {
	content      string
	catErr       error
	onCat        func()
	uploadErr    error
	uploaded     string
	uploadedPath string
	mode         fs.FileMode
	uploads      int
}

func (h *traefikConfigHost) Run(_ context.Context, cmd string, _ io.Reader) (string, error) {
	if strings.HasPrefix(cmd, "cat ") {
		if h.onCat != nil {
			h.onCat()
		}
		if h.catErr != nil {
			return "", h.catErr
		}
		return h.content, nil
	}
	return "", nil
}

func (h *traefikConfigHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return h.Run(ctx, cmd, nil)
}

func (h *traefikConfigHost) Upload(_ context.Context, path string, r io.Reader, mode fs.FileMode) error {
	if h.uploadErr != nil {
		return h.uploadErr
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	h.uploads++
	h.uploadedPath = path
	h.uploaded = string(b)
	h.mode = mode
	return nil
}

func (h *traefikConfigHost) DialTCP(_ context.Context, _ string) (net.Conn, error) {
	return nil, errors.New("unused")
}

func TestEnsureTraefikConfigReconcilesOutdatedAndMissingManifests(t *testing.T) {
	t.Parallel()
	if err := ensureTraefikConfig(t.Context(), nil); err != nil {
		t.Fatalf("ensureTraefikConfig(nil) = %v, want nil", err)
	}

	wantCfg := traefikConfig()
	current := &traefikConfigHost{content: wantCfg}
	if err := ensureTraefikConfig(t.Context(), current); err != nil || current.uploads != 0 {
		t.Fatalf("ensureTraefikConfig(current) = %v uploads=%d, want nil uploads=0", err, current.uploads)
	}

	wantPath := autoDeployFile(manifestTraefikConfig)
	outdated := &traefikConfigHost{content: strings.Replace(wantCfg, "        strictPrefixMatching: true\n", "", 1)}
	if err := ensureTraefikConfig(t.Context(), outdated); err != nil || outdated.uploads != 1 || outdated.uploadedPath != wantPath || outdated.uploaded != wantCfg || outdated.mode != 0o600 {
		t.Fatalf("ensureTraefikConfig(outdated) = %v uploads=%d path=%q mode=%o", err, outdated.uploads, outdated.uploadedPath, outdated.mode)
	}

	missing := &traefikConfigHost{catErr: errors.New("No such file or directory")}
	if err := ensureTraefikConfig(t.Context(), missing); err != nil || missing.uploads != 1 || missing.uploadedPath != wantPath || missing.uploaded != wantCfg {
		t.Fatalf("ensureTraefikConfig(missing) = %v uploads=%d path=%q", err, missing.uploads, missing.uploadedPath)
	}

	failing := &traefikConfigHost{content: "old", uploadErr: errors.New("disk full")}
	if err := ensureTraefikConfig(t.Context(), failing); err == nil || !strings.Contains(err.Error(), "writing Traefik's configuration: disk full") {
		t.Fatalf("ensureTraefikConfig(uploadErr) = %v, want wrapped upload error", err)
	}

	cause := errors.New("cancelled")
	ended, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	if err := ensureTraefikConfig(ended, &traefikConfigHost{content: "old"}); !errors.Is(err, cause) {
		t.Fatalf("ensureTraefikConfig(ended) = %v, want %v", err, cause)
	}

	midCtx, midCancel := context.WithCancelCause(t.Context())
	midHost := &traefikConfigHost{
		catErr: errors.New("ssh closed"),
		onCat:  func() { midCancel(cause) },
	}
	if err := ensureTraefikConfig(midCtx, midHost); !errors.Is(err, cause) || midHost.uploads != 0 {
		t.Fatalf("ensureTraefikConfig(cancelled during read) = %v uploads=%d, want %v uploads=0", err, midHost.uploads, cause)
	}
}

func TestWaitTraefikStrictPrefixTracksRolloutAndArgs(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		cmd, args []string
		want      bool
	}{
		"arg true":       {args: []string{"--providers.kubernetesingress.strictprefixmatching=true"}, want: true},
		"arg bare":       {args: []string{"--providers.kubernetesingress.strictprefixmatching"}, want: true},
		"arg mixed case": {args: []string{"--providers.kubernetesIngress.strictPrefixMatching=TRUE"}, want: true},
		"command true":   {cmd: []string{"traefik", "--providers.kubernetesingress.strictprefixmatching=true"}, want: true},
		"arg false":      {args: []string{"--providers.kubernetesingress.strictprefixmatching=false"}, want: false},
		"arg absent":     {args: []string{"--providers.kubernetesingress"}, want: false},
		"no containers":  {want: false},
	} {
		var containers []corev1.Container
		if tc.cmd != nil || tc.args != nil {
			containers = []corev1.Container{{Name: "traefik", Command: tc.cmd, Args: tc.args}}
		}
		d := appsv1.DaemonSet{Spec: appsv1.DaemonSetSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: containers}}}}
		if got := hasStrictPrefixMatching(d); got != tc.want {
			t.Errorf("hasStrictPrefixMatching(%s) = %t, want %t", name, got, tc.want)
		}
	}

	ds := func(gen, obsGen, desired, updated, avail int32, args ...string) *appsv1.DaemonSet {
		return &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: "traefik", Namespace: "kube-system", Generation: int64(gen)},
			Spec: appsv1.DaemonSetSpec{
				UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.RollingUpdateDaemonSetStrategyType},
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "traefik", Args: args}}},
				},
			},
			Status: appsv1.DaemonSetStatus{
				ObservedGeneration:     int64(obsGen),
				DesiredNumberScheduled: desired,
				UpdatedNumberScheduled: updated,
				NumberAvailable:        avail,
			},
		}
	}

	t.Run("traefikStrictPrefixStatus partitions", func(t *testing.T) {
		const flag = "--providers.kubernetesingress.strictprefixmatching=true"
		for name, tc := range map[string]struct {
			obj     *appsv1.DaemonSet
			getErr  error
			want    traefikStrictPrefixStatus
			wantErr string
		}{
			"not found":                     {want: traefikStrictPrefixAbsent},
			"api error":                     {getErr: errors.New("apiserver down"), wantErr: "reading Traefik: apiserver down"},
			"missing flag":                  {obj: ds(1, 1, 1, 1, 1, "--other"), want: traefikStrictPrefixMissing},
			"unobserved generation":         {obj: ds(2, 1, 1, 1, 1, flag), want: traefikStrictPrefixRollingOut},
			"rolling out":                   {obj: ds(2, 2, 2, 1, 2, flag), want: traefikStrictPrefixRollingOut},
			"desired zero":                  {obj: ds(2, 2, 0, 0, 0, flag), want: traefikStrictPrefixRollingOut},
			"zero available":                {obj: ds(2, 2, 1, 1, 0, flag), want: traefikStrictPrefixRollingOut},
			"degraded multi-node with flag": {obj: ds(2, 2, 3, 3, 2, flag), want: traefikStrictPrefixOK},
			"ready with flag":               {obj: ds(2, 2, 1, 1, 1, flag), want: traefikStrictPrefixOK},
		} {
			t.Run(name, func(t *testing.T) {
				var objs []runtime.Object
				if tc.obj != nil {
					objs = append(objs, tc.obj)
				}
				client := fake.NewClientset(objs...)
				if tc.getErr != nil {
					client.PrependReactor("get", "daemonsets", func(k8stesting.Action) (bool, runtime.Object, error) {
						return true, nil, tc.getErr
					})
				}
				got, err := (&api{client: client}).traefikStrictPrefixStatus(t.Context())
				if tc.wantErr != "" {
					if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
						t.Fatalf("traefikStrictPrefixStatus() = (%v, %v), want error %q", got, err, tc.wantErr)
					}
					return
				}
				if err != nil || got != tc.want {
					t.Fatalf("traefikStrictPrefixStatus() = (%v, %v), want (%v, nil)", got, err, tc.want)
				}
			})
		}
	})

	t.Run("rollout transitions report updating until rollout finishes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const flag = "--providers.kubernetesingress.strictprefixmatching=true"
			steps := []struct {
				obj *appsv1.DaemonSet
				err error
			}{
				{err: apierrors.NewNotFound(appsv1.Resource("daemonsets"), "traefik")},
				{obj: ds(1, 1, 1, 1, 1, "--other")},
				{obj: ds(2, 2, 1, 0, 1, flag)},
				{obj: ds(2, 2, 1, 1, 0, flag)},
				{obj: ds(2, 2, 1, 1, 1, flag)},
			}
			call := 0
			client := fake.NewClientset()
			client.PrependReactor("get", "daemonsets", func(k8stesting.Action) (bool, runtime.Object, error) {
				s := steps[min(call, len(steps)-1)]
				call++
				return true, s.obj, s.err
			})
			var seen []orchestrator.Progress
			it := &items{step: orchestrator.WaitingForCluster, tell: func(p orchestrator.Progress) { seen = append(seen, p) }}
			if err := (&api{client: client}).waitTraefikStrictPrefix(t.Context(), it, true); err != nil {
				t.Fatalf("waitTraefikStrictPrefix: %v", err)
			}
			want := []orchestrator.Progress{
				{Step: orchestrator.WaitingForCluster, Item: "Traefik", State: "installing", Outcome: orchestrator.Waiting},
				{Step: orchestrator.WaitingForCluster, Item: "Traefik", State: "updating", Outcome: orchestrator.Waiting},
				{Step: orchestrator.WaitingForCluster, Item: "Traefik", State: "updating", Outcome: orchestrator.Waiting},
				{Step: orchestrator.WaitingForCluster, Item: "Traefik", State: "updating", Outcome: orchestrator.Waiting},
				{Step: orchestrator.WaitingForCluster, Item: "Traefik", State: "1 of 1 running", Outcome: orchestrator.Done},
			}
			if !slices.Equal(seen, want) {
				t.Fatalf("progress =\n%+v\nwant\n%+v", seen, want)
			}
		})
	})

	t.Run("errors, timeout, and cancellation", func(t *testing.T) {
		apiFail := fake.NewClientset()
		apiFail.PrependReactor("get", "daemonsets", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("connection refused")
		})
		if err := (&api{client: apiFail}).waitTraefikStrictPrefix(t.Context(), &items{tell: func(orchestrator.Progress) {}}, true); err == nil || !strings.Contains(err.Error(), "reading Traefik: connection refused") {
			t.Fatalf("waitTraefikStrictPrefix(api error) = %v, want wrapped error", err)
		}

		synctest.Test(t, func(t *testing.T) {
			stuck := fake.NewClientset(ds(1, 1, 1, 1, 1, "--other"))
			err := (&api{client: stuck}).waitTraefikStrictPrefix(t.Context(), &items{tell: func(orchestrator.Progress) {}}, true)
			if err == nil || err.Error() != "Traefik did not finish updating its configuration in time" {
				t.Fatalf("waitTraefikStrictPrefix(timeout) = %v, want timeout error", err)
			}
		})

		cause := errors.New("operator stopped")
		ended, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		if err := (&api{client: fake.NewClientset()}).waitTraefikStrictPrefix(ended, &items{step: orchestrator.WaitingForCluster, tell: func(orchestrator.Progress) {}}, true); !errors.Is(err, cause) {
			t.Fatalf("waitTraefikStrictPrefix(ended) = %v, want %v", err, cause)
		}
	})

	t.Run("deploy reconciles outdated Traefik config, waits, and re-checks hosts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const flag = "--providers.kubernetesingress.strictprefixmatching=true"
			var traefikPolls, ingressLists int
			client := fake.NewClientset(
				&appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Name: "cert-manager-webhook", Namespace: "cert-manager"},
					Status:     appsv1.DeploymentStatus{AvailableReplicas: 1},
				},
				&corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "svclb-traefik", Namespace: "kube-system", Labels: map[string]string{"svccontroller.k3s.cattle.io/svcname": "traefik"}},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning},
				},
			)
			cp := &traefikConfigHost{content: strings.Replace(traefikConfig(), "        strictPrefixMatching: true\n", "", 1)}
			client.PrependReactor("get", "daemonsets", func(k8stesting.Action) (bool, runtime.Object, error) {
				if cp.uploads == 0 {
					return true, ds(1, 1, 1, 1, 1, "--other"), nil
				}
				traefikPolls++
				if traefikPolls < 3 {
					return true, ds(1, 1, 1, 1, 1, "--other"), nil
				}
				return true, ds(2, 2, 1, 1, 1, flag), nil
			})
			client.PrependReactor("list", "ingresses", func(k8stesting.Action) (bool, runtime.Object, error) {
				ingressLists++
				if ingressLists >= 2 {
					return true, nil, errors.New("recheck-after-wait")
				}
				return false, nil, nil
			})
			dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "cert-manager.io/v1",
				"kind":       "ClusterIssuer",
				"metadata":   map[string]any{"name": defaultIssuerName},
				"status":     map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
			}})
			b := &Backend{host: cp, api: &api{client: client, dynamic: dyn}}
			app := model.App{
				Project: "acme", Environment: "prod", Name: "shop",
				Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
				Routes:     []model.Route{{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			}
			var events []orchestrator.Progress
			err := b.Deploy(t.Context(), app, func(p orchestrator.Progress) { events = append(events, p) })
			if err == nil || !strings.Contains(err.Error(), "recheck-after-wait") {
				t.Fatalf("Deploy = %v, want recheck-after-wait error proving post-wait checkHosts ran", err)
			}
			if cp.uploads != 1 || cp.uploadedPath != autoDeployFile(manifestTraefikConfig) {
				t.Fatalf("cp.uploads=%d path=%q, want 1 upload to traefik-config", cp.uploads, cp.uploadedPath)
			}
			if !slices.Contains(events, orchestrator.Progress{Step: orchestrator.WaitingForCluster, Item: "Traefik", State: "updating", Outcome: orchestrator.Waiting}) ||
				!slices.Contains(events, orchestrator.Progress{Step: orchestrator.WaitingForCluster, Item: "Traefik", State: "1 of 1 running", Outcome: orchestrator.Done}) {
				t.Fatalf("events = %+v, want WaitingForCluster Traefik updating then 1 of 1 running Done", events)
			}
		})
	})
}

func TestTheCauseOfACutOffCallKeepsWhatItsUndoLeft(t *testing.T) {
	t.Parallel()
	cause := errors.New("the operation lock is lost")
	ended, cancel := context.WithCancelCause(context.Background())
	cancel(cause)
	failed := errors.Join(
		fmt.Errorf("draining node2: %w", context.Canceled),
		leftError{errors.New("uncordoning node2: connection reset")},
	)
	got := causeAndLeft(ended, fmt.Errorf("removing: %w", failed))
	if want := "the operation lock is lost\nuncordoning node2: connection reset"; got == nil || got.Error() != want || !errors.Is(got, cause) {
		t.Errorf("the error of a cut-off call whose undo failed is %q, want %q", got, want)
	}
	if got := causeAndLeft(ended, errors.New("draining node2: stopped")); got == nil || got.Error() != cause.Error() {
		t.Errorf("the error of a cut-off call is %q, want the cause alone", got)
	}
	if got := causeAndLeft(context.Background(), failed); got != failed {
		t.Errorf("the error of a call that wasn't cut off is %q, want it as it was", got)
	}
	late, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	if got := causeAndLeft(late, failed); got != failed {
		t.Errorf("the error of a call whose time was up is %q, want it as it was", got)
	}
	if got := causeAndLeft(ended, nil); got != nil {
		t.Errorf("no error became %q", got)
	}
}

func TestACommandIsAskedOnlyOfAnAPIWhoseCertificateTheClustersCASigned(t *testing.T) {
	requests := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		http.NotFound(w, r)
	}))
	defer server.Close()
	key, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(cryptorand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	other := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	a, err := newAPI(&rest.Config{Host: server.URL, BearerToken: "secret", TLSClientConfig: rest.TLSClientConfig{CAData: other}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	_, err = a.exec(ctx, "kube-system", "pod", "console", "console", "token")
	if err == nil || !strings.Contains(err.Error(), "x509") || requests != 0 {
		t.Errorf("exec at an API of another certificate: %v, after %d requests reached it; want its certificate refused and none", err, requests)
	}
}

func FuzzTheFactsOfAHost(f *testing.F) {
	f.Add("arch=x86_64\nmem_kib=2013456\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\naddr=eth0 192.0.2.10/32\naddr=ens10@if3 10.0.0.2/32\nroute=eth0\n")
	f.Add("arch=aarch64\nmem_kib=-5\nk3s=yes\naddr=eth0:1 10.19.0.5/16\n")
	f.Add("mem_kib=lots\n")
	f.Add("addr=\naddr=x\naddr=x y\naddr= 10.0.0.1/8\n=\n\x00=\x00\n")
	f.Fuzz(func(t *testing.T, out string) {
		facts, err := parseFacts(out)
		if err != nil {
			if !strings.HasPrefix(err.Error(), "the host's memory: ") && !strings.Contains(err.Error(), "token too long") {
				t.Errorf("the facts %q are refused with %v, which names nothing of them", out, err)
			}
			return
		}
		for _, a := range facts.addresses {
			if !a.addr.IsValid() || strings.ContainsAny(a.iface, ":@") {
				t.Errorf("the facts %q have the address %v on %q", out, a.addr, a.iface)
			}
		}
		facts.check(agentRole)
		if private, err := facts.privateAddress(netip.Addr{}); err == nil && (!private.addr.Is4() || !private.addr.IsPrivate() || checkClusterNetworkOverlap(private.addr) != nil) {
			t.Errorf("the private address of the facts %q is %v", out, private.addr)
		}
		if public := facts.publicAddress(); public.IsValid() && (public.IsPrivate() || !public.Is4()) {
			t.Errorf("the public address of the facts %q is %v", out, public)
		}
	})
}

func FuzzTheMessagesOfACommand(f *testing.F) {
	f.Add([]byte("\x01out"), []byte("\x02err"), []byte("\x03"+`{"status":"Success"}`))
	f.Add([]byte{}, []byte{3}, []byte("\x03{"))
	f.Add([]byte{9, 9}, []byte("\x03null"), []byte("\x03[]"))
	f.Fuzz(func(t *testing.T, first, second, third []byte) {
		var stdout, stderr strings.Builder
		d := execDemux{stdout: &stdout, stderr: &stderr}
		var printed, said int
		for _, message := range [][]byte{first, second, third} {
			if err := d.take(message); err != nil {
				t.Errorf("the message %q failed writing to buffers: %v", message, err)
				continue
			}
			if len(message) > 0 && message[0] == execStdout {
				printed += len(message) - 1
			}
			if len(message) > 0 && message[0] == execStderr {
				said += len(message) - 1
			}
		}
		if stdout.Len() != printed || stderr.Len() != said {
			t.Errorf("of %d and %d bytes sent as output and error output, %d and %d were taken", printed, said, stdout.Len(), stderr.Len())
		}
		if d.gotStatus {
			_ = decodeExecStatus(d.statusBuf.Bytes(), d.statusTruncated)
		}
	})
}

func TestAShellReadsBackWhatIsQuoted(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	alphabet := []rune("ab '\"\\$`;|&<>(){}[]*?~#!\n\t=%-é\u2028")
	rng := rand.New(rand.NewPCG(1, 2))
	words := []string{"", "'", "''", `'\''`, "$(touch pwned)", "`touch pwned`", "a\nb", "-n", "v1.37.2+k3s1"}
	for range 300 {
		word := make([]rune, rng.IntN(12))
		for i := range word {
			word[i] = alphabet[rng.IntN(len(alphabet))]
		}
		words = append(words, string(word))
	}
	dir := t.TempDir()
	for _, word := range words {
		cmd := exec.Command("sh", "-c", "printf %s "+shellQuote(word))
		cmd.Dir = dir
		out, err := cmd.Output()
		if err != nil || string(out) != word {
			t.Errorf("a shell reads %q, quoted as %s, back as %q (%v)", word, shellQuote(word), out, err)
		}
	}
	if left, _ := os.ReadDir(dir); len(left) != 0 {
		t.Errorf("reading the words back made %d files", len(left))
	}
}

func TestTheFilesOfANodeHoldTheEmailAndTheNamesAsGiven(t *testing.T) {
	t.Parallel()
	alphabet := []rune("ab01.-_@: '\"\\#{}[],&*!|>%\n\t\u0085\u2028\ufeffé")
	rng := rand.New(rand.NewPCG(3, 4))
	values := []string{"ops@example.com", "a\"\nspec:\n  selfSigned: {}", "x: y", "- a", "'", "\\", "#", "yes", "null", "~", "0755", "2024-01-02", "node1", "a.b-c", "\nnode1", "node1\t"}
	for range 2000 {
		v := make([]rune, 1+rng.IntN(8))
		for i := range v {
			v[i] = alphabet[rng.IntN(len(alphabet))]
		}
		values = append(values, string(v))
	}
	taken := 0
	for _, v := range values {
		var issuer struct {
			Kind string
			Spec struct {
				SelfSigned map[string]any `json:"selfSigned"`
				Acme       struct {
					Email    string
					Server   string
					CABundle string `json:"caBundle"`
				}
			}
		}
		rawEmail, err := issuerObject(model.ACMEConfig{Email: v}, true).MarshalJSON()
		if err != nil {
			t.Errorf("marshaling issuer for email %q: %v", v, err)
		} else if err := json.Unmarshal(rawEmail, &issuer); err != nil || issuer.Spec.Acme.Email != v || issuer.Spec.SelfSigned != nil || issuer.Kind != "ClusterIssuer" {
			t.Errorf("the issuer of the email %q reads back as %q, self-signed %v (%v)", v, issuer.Spec.Acme.Email, issuer.Spec.SelfSigned, err)
		}
		var fullIssuer struct {
			Kind string
			Spec struct {
				SelfSigned map[string]any `json:"selfSigned"`
				Acme       struct {
					Email    string
					Server   string
					CABundle string `json:"caBundle"`
				}
			}
		}
		rawFull, err := issuerObject(model.ACMEConfig{Email: "ops@example.com", Server: v, CA: v}, true).MarshalJSON()
		if err != nil {
			t.Errorf("marshaling issuer for server/ca %q: %v", v, err)
		} else if err := json.Unmarshal(rawFull, &fullIssuer); err != nil || fullIssuer.Spec.Acme.Server != v || fullIssuer.Spec.Acme.CABundle != base64.StdEncoding.EncodeToString([]byte(v)) || fullIssuer.Spec.Acme.Email != "ops@example.com" || fullIssuer.Spec.SelfSigned != nil {
			t.Errorf("the issuer of the server and authority %q reads back with the server %q and the authority %q (%v)", v, fullIssuer.Spec.Acme.Server, fullIssuer.Spec.Acme.CABundle, err)
		}
		name, iface := v, v
		if checkNodeNames(name, "") != nil {
			name = "node1"
		}
		if checkNodeNames("node1", iface) != nil {
			iface = "ens10"
		}
		if name == v || iface == v {
			taken++
		}
		n := model.Node{Name: name, Interface: iface, PrivateAddress: netip.MustParseAddr("10.0.0.3")}
		for role, text := range map[string]string{"server": serverConfig(n, "t"), "agent": agentConfig(n, netip.MustParseAddr("10.0.0.2"), "t")} {
			var config map[string]any
			if err := yaml.Unmarshal([]byte(text), &config); err != nil || config["node-name"] != name || config["flannel-iface"] != iface {
				t.Errorf("the %s config of the name %q on %q reads back as %q (%v)", role, name, iface, config, err)
			}
			if want := map[string]int{"server": 8, "agent": 5}[role]; len(config) != want {
				t.Errorf("the %s config of the name %q on %q has %d keys, want %d:\n%s", role, name, iface, len(config), want, text)
			}
		}
	}
	if taken < 100 {
		t.Errorf("only %d of %d values were taken as a name or an interface", taken, len(values))
	}
}

func TestTheBoundsOfANodesOperations(t *testing.T) {
	t.Parallel()
	for name, bound := range map[string][2]time.Duration{
		"a drain":                       {drainTimeout, 3 * time.Minute},
		"the wait for a node":           {readyTimeout, 10 * time.Minute},
		"an undo":                       {undoTimeout, 5 * time.Minute},
		"an uncordon":                   {uncordonTimeout, 30 * time.Second},
		"the wait for a deleted node": {goneTimeout, time.Minute},
		"the console getting ready":   {consoleReadyTimeout, 5 * time.Minute},
		"a request to the API":        {requestTimeout, time.Minute},
	} {
		if bound[0] != bound[1] {
			t.Errorf("%s has %s, want %s", name, bound[0], bound[1])
		}
	}
}

func FuzzTheIssuerOfACluster(f *testing.F) {
	for _, seed := range [][3]string{
		{"ops@example.com", "", ""}, {"", "https://acme.example.com/dir", ""}, {"ops@example.com", "https://192.0.2.2:14000/dir", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"},
		{"a\"\nspec:\n  selfSigned: {}", "https://acme.example.com/\"\n    email: x", "\n---\nkind: Secret"}, {"x", "\u0085\u2028\ufeff", "\x00\xff"}, {"'", "#", "%"},
	} {
		f.Add(seed[0], seed[1], seed[2], true)
		f.Add(seed[0], seed[1], seed[2], false)
	}
	f.Fuzz(func(t *testing.T, email, server, ca string, public bool) {
		if !utf8.ValidString(email) || !utf8.ValidString(server) {
			t.Skip()
		}
		obj := issuerObject(model.ACMEConfig{Email: email, Server: server, CA: ca}, public)
		raw, err := obj.MarshalJSON()
		if err != nil {
			t.Fatalf("marshaling issuer of %q, %q and %q: %v", email, server, ca, err)
		}
		var issuer struct {
			Kind string
			Spec struct {
				SelfSigned map[string]any `json:"selfSigned"`
				Acme       *struct {
					Email    *string
					Server   string
					CABundle string `json:"caBundle"`
				}
			}
		}
		if err := json.Unmarshal(raw, &issuer); err != nil {
			t.Fatalf("the issuer of %q, %q and %q doesn't read: %v", email, server, ca, err)
		}
		if issuer.Kind != "ClusterIssuer" {
			t.Fatalf("the issuer is a %q", issuer.Kind)
		}
		if !public {
			if issuer.Spec.Acme != nil || issuer.Spec.SelfSigned == nil {
				t.Fatalf("the issuer of a cluster without a public address isn't self-signed: %+v", issuer.Spec)
			}
			return
		}
		if issuer.Spec.Acme == nil || issuer.Spec.SelfSigned != nil {
			t.Fatalf("the issuer of a cluster with a public address isn't an ACME server's: %+v", issuer.Spec)
		}
		wantServer := server
		if server == "" {
			wantServer = "https://acme-v02.api.letsencrypt.org/directory"
		}
		said := issuer.Spec.Acme.Email
		if (email == "") != (said == nil) || said != nil && *said != email {
			t.Fatalf("the issuer of the email %q says the email %v", email, said)
		}
		authority, err := base64.StdEncoding.DecodeString(issuer.Spec.Acme.CABundle)
		if issuer.Spec.Acme.Server != wantServer || err != nil || string(authority) != ca {
			t.Fatalf("the issuer of %q, %q and %q reads back with %q and the authority %q (%v)", email, server, ca, issuer.Spec.Acme.Server, authority, err)
		}
	})
}

func TestAConditionsMessageIsOneBoundedLine(t *testing.T) {
	t.Parallel()
	issuer := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"conditions": []any{
		map[string]any{"type": "Other", "status": "False", "message": "another condition's"},
		map[string]any{"type": "Ready", "status": "Unknown", "message": "first line\n  second\x1b[31m line\ttabbed\r\n"},
	}}}}
	if got, want := conditionMessage(issuer, "Ready"), "first line second [31m line tabbed"; got != want {
		t.Errorf("the message is %q, want %q", got, want)
	}
	if got := conditionMessage(issuer, "Absent"); got != "" {
		t.Errorf("the message of a condition it doesn't have is %q", got)
	}
	long := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"conditions": []any{
		map[string]any{"type": "Ready", "message": strings.Repeat("é", 400)},
	}}}}
	if got := conditionMessage(long, "Ready"); got != strings.Repeat("é", 150) {
		t.Errorf("the long message is cut to %d bytes, want 300 of whole letters", len(got))
	}
}

func node(name string, joined int64, controlPlane bool, public string) *corev1.Node {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.Unix(joined, 0)}}
	if controlPlane {
		n.Labels = map[string]string{"node-role.kubernetes.io/control-plane": "true"}
	}
	n.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.9"}}
	if public != "" {
		n.Status.Addresses = append(n.Status.Addresses, corev1.NodeAddress{Type: corev1.NodeExternalIP, Address: public})
	}
	return n
}

func TestThePublicAddressesOfAClustersNodes(t *testing.T) {
	t.Parallel()
	added := func(name, public string) model.Node {
		n := model.Node{Name: name}
		if public != "" {
			n.PublicAddress = netip.MustParseAddr(public)
		}
		return n
	}
	labelled := node("a", 1, false, "192.0.2.11")
	labelled.Labels = map[string]string{"node-role.kubernetes.io/control-plane": "false"}
	two := node("b", 2, false, "10.0.0.8")
	two.Status.Addresses = append(two.Status.Addresses, corev1.NodeAddress{Type: corev1.NodeExternalIP, Address: "192.0.2.12"}, corev1.NodeAddress{Type: corev1.NodeExternalIP, Address: "192.0.2.13"})
	for name, tc := range map[string]struct {
		nodes        []*corev1.Node
		added        model.Node
		leaving      string
		controlPlane string
		others       []string
	}{
		"no node": {},
		"a node whose label says it is no control plane": {
			nodes:  []*corev1.Node{labelled},
			others: []string{"192.0.2.11"},
		},
		"a node that says several addresses: its first public one": {
			nodes:  []*corev1.Node{two},
			others: []string{"192.0.2.12"},
		},
		"the control plane alone": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10")},
			controlPlane: "192.0.2.10",
		},
		"the others in the order they joined, whatever their names": {
			nodes:        []*corev1.Node{node("b", 3, false, "192.0.2.12"), node("node1", 1, true, "192.0.2.10"), node("z", 2, false, "192.0.2.11")},
			controlPlane: "192.0.2.10", others: []string{"192.0.2.11", "192.0.2.12"},
		},
		"the control plane first though it joined last": {
			nodes:        []*corev1.Node{node("a", 1, false, "192.0.2.11"), node("node1", 2, true, "192.0.2.10")},
			controlPlane: "192.0.2.10", others: []string{"192.0.2.11"},
		},
		"nodes that joined in one second by their names": {
			nodes:  []*corev1.Node{node("c", 5, false, "192.0.2.13"), node("a", 5, false, "192.0.2.11"), node("b", 5, false, "192.0.2.12")},
			others: []string{"192.0.2.11", "192.0.2.12", "192.0.2.13"},
		},
		"a node without a public address, and a control plane without one": {
			nodes:  []*corev1.Node{node("node1", 1, true, ""), node("a", 2, false, ""), node("b", 3, false, "192.0.2.12")},
			others: []string{"192.0.2.12"},
		},
		"an address that is no address": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10"), node("a", 2, false, "example.com"), node("b", 3, false, "192.0.2.300")},
			controlPlane: "192.0.2.10",
		},
		"addresses that aren't public IPv4 ones": {
			nodes: []*corev1.Node{
				node("node1", 1, true, "10.0.0.7"), node("a", 2, false, "2001:db8::1"), node("b", 3, false, "127.0.0.1"), node("c", 4, false, "169.254.1.1"),
				node("d", 5, false, "100.64.0.1"), node("e", 6, false, "0.0.0.0"), node("f", 7, false, "224.0.0.1"), node("g", 8, false, "::ffff:192.0.2.9"),
				node("h", 9, false, "fe80::1%x`)\n---\nkind: ClusterRoleBinding"), node("i", 10, false, "192.0.2.12"),
			},
			others: []string{"192.0.2.12"},
		},
		"a node that joins with an address that isn't a public IPv4 one": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10")},
			added:        added("a", "fe80::1%eth0"),
			controlPlane: "192.0.2.10",
		},
		"a second node that says it is a control plane": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10"), node("a", 2, true, "192.0.2.11")},
			controlPlane: "192.0.2.10", others: []string{"192.0.2.11"},
		},
		"an address two nodes have, once": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10"), node("a", 2, false, "192.0.2.10"), node("b", 3, false, "192.0.2.11"), node("c", 4, false, "192.0.2.11")},
			controlPlane: "192.0.2.10", others: []string{"192.0.2.11"},
		},
		"the node that leaves": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10"), node("a", 2, false, "192.0.2.11"), node("b", 3, false, "192.0.2.12")},
			leaving:      "a",
			controlPlane: "192.0.2.10", others: []string{"192.0.2.12"},
		},
		"the control plane leaving": {
			nodes:   []*corev1.Node{node("node1", 1, true, "192.0.2.10"), node("a", 2, false, "192.0.2.11")},
			leaving: "node1",
			others:  []string{"192.0.2.11"},
		},
		"a node that joins and the cluster doesn't say its address yet": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10"), node("a", 2, false, ""), node("b", 3, false, "192.0.2.12")},
			added:        added("a", "192.0.2.11"),
			controlPlane: "192.0.2.10", others: []string{"192.0.2.11", "192.0.2.12"},
		},
		"a node that joins and the cluster doesn't list yet": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10"), node("b", 3, false, "192.0.2.12")},
			added:        added("a", "192.0.2.11"),
			controlPlane: "192.0.2.10", others: []string{"192.0.2.12", "192.0.2.11"},
		},
		"a node that joins without a public address, whatever the cluster says": {
			nodes:        []*corev1.Node{node("node1", 1, true, "192.0.2.10"), node("a", 2, false, "192.0.2.11")},
			added:        added("a", ""),
			controlPlane: "192.0.2.10",
		},
	} {
		var objects []runtime.Object
		for _, n := range tc.nodes {
			objects = append(objects, n)
		}
		a := &api{client: fake.NewClientset(objects...)}
		controlPlane, others, err := a.publicAddresses(context.Background(), tc.added, tc.leaving)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		got := []string{}
		for _, o := range others {
			got = append(got, o.String())
		}
		gotControlPlane := ""
		if controlPlane.IsValid() {
			gotControlPlane = controlPlane.String()
		}
		if gotControlPlane != tc.controlPlane || !slices.Equal(got, append([]string{}, tc.others...)) {
			t.Errorf("%s: the control plane's address is %q and the others' %q, want %q and %q", name, gotControlPlane, got, tc.controlPlane, tc.others)
		}
	}
}

func FuzzTheObjectsOfTheNodesAddresses(f *testing.F) {
	for _, seed := range [][3]string{
		{"ops@example.com", "", ""}, {"", "https://acme.example.com/dir", ""}, {"a\"\nspec:\n  selfSigned: {}", "https://acme.example.com/\"\n    profile: x", "\n---\nkind: Secret"}, {"x", "\u0085\u2028\ufeff", "\x00\xff"}, {"'", "#", "%"},
	} {
		f.Add(seed[0], seed[1], seed[2])
	}
	f.Fuzz(func(t *testing.T, email, server, ca string) {
		if !utf8.ValidString(email) || !utf8.ValidString(server) {
			t.Skip()
		}
		objs := addressObjectList(model.ACMEConfig{Email: email, Server: server, CA: ca}, netip.MustParseAddr("192.0.2.10"), []netip.Addr{netip.MustParseAddr("192.0.2.11")})
		var kinds []string
		for _, u := range objs {
			raw, err := u.MarshalJSON()
			if err != nil {
				t.Fatalf("marshaling %s: %v", u.GetKind(), err)
			}
			var object struct {
				Kind string
				Spec struct {
					Acme *struct {
						Email    *string
						Server   string
						Profile  string
						CABundle string `json:"caBundle"`
					}
				}
			}
			if err := json.Unmarshal(raw, &object); err != nil {
				t.Fatalf("the objects of %q, %q and %q don't read: %v", email, server, ca, err)
			}
			kinds = append(kinds, object.Kind)
			if object.Kind != "ClusterIssuer" {
				continue
			}
			acme := object.Spec.Acme
			wantServer := server
			if server == "" {
				wantServer = "https://acme-v02.api.letsencrypt.org/directory"
			}
			authority, err := base64.StdEncoding.DecodeString(acme.CABundle)
			if acme.Profile != "shortlived" || acme.Server != wantServer || err != nil || string(authority) != ca || (email == "") != (acme.Email == nil) || acme.Email != nil && *acme.Email != email {
				t.Fatalf("the issuer of %q, %q and %q reads back as %+v", email, server, ca, acme)
			}
		}
		if got := strings.Join(kinds, " "); got != "ClusterIssuer Certificate TLSStore IngressRoute" {
			t.Fatalf("the objects of %q, %q and %q are %s", email, server, ca, got)
		}
	})
}

func FuzzNodeConfigs(f *testing.F) {
	f.Add("node1", "eth0", "secret-token", uint16(5000), 2048)
	f.Add("cp-1", "enp1s0", "0123456789abcdef", uint16(5000), 4096)
	f.Fuzz(func(t *testing.T, name, iface, token string, port uint16, memMiB int) {
		if !utf8.ValidString(name) || !utf8.ValidString(iface) || !utf8.ValidString(token) || port == 0 {
			return
		}
		if strings.ContainsAny(name+iface+token, "\t\n\r") {
			return
		}
		n := model.Node{
			Name:           name,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"),
			PublicAddress:  netip.MustParseAddr("203.0.113.1"),
			Interface:      iface,
		}
		regAddr := netip.AddrPortFrom(n.PrivateAddress, port)
		regName := "moostack.local"
		if name != "" {
			regName = name
		}
		for label, doc := range map[string]string{
			"server":     serverConfig(n, token),
			"agent":      agentConfig(n, n.PrivateAddress, token),
			"kubelet":    kubeletConfig(memMiB, controlPlaneRole),
			"registries": registries(regName, regAddr),
		} {
			var parsed map[string]any
			if err := yaml.Unmarshal([]byte(doc), &parsed); err != nil {
				t.Fatalf("%s config invalid YAML: %v\n%s", label, err, doc)
			}
			if label == "registries" {
				mirrors, _ := parsed["mirrors"].(map[string]any)
				mirror, _ := mirrors[regName].(map[string]any)
				endpoints, _ := mirror["endpoint"].([]any)
				wantEndpoint := "https://" + regAddr.String()
				if len(endpoints) != 1 || endpoints[0] != wantEndpoint {
					t.Errorf("registries mirrors[%q].endpoint = %#v, want [%q]", regName, endpoints, wantEndpoint)
				}
				configs, _ := parsed["configs"].(map[string]any)
				cfg, _ := configs[regAddr.String()].(map[string]any)
				tlsCfg, _ := cfg["tls"].(map[string]any)
				if tlsCfg["ca_file"] != registryCACertFile || tlsCfg["cert_file"] != registryCertFile || tlsCfg["key_file"] != registryKeyFile {
					t.Errorf("registries configs[%q].tls = %#v", regAddr.String(), tlsCfg)
				}
			}
			if label == "server" || label == "agent" {
				if parsed["node-name"] != name {
					t.Errorf("%s node-name = %#v, want %q", label, parsed["node-name"], name)
				}
				if iface != "" && parsed["flannel-iface"] != iface {
					t.Errorf("%s flannel-iface = %#v, want %q", label, parsed["flannel-iface"], iface)
				}
				tokenKey := "token"
				if label == "server" {
					tokenKey = "agent-token"
				}
				if parsed[tokenKey] != token {
					t.Errorf("%s %s = %#v, want %q", label, tokenKey, parsed[tokenKey], token)
				}
			}
		}
	})
}

func TestInstallScriptRejectsPathTraversal(t *testing.T) {
	t.Parallel()
	for _, badVer := range []string{
		"",
		"v1.37.2+k3s1/extra",
		"../../attacker/repo/main",
		"v1.37.2+k3s1/../../evil/repo/main",
		"v1.37.2+k3s1?foo=bar#baz",
		"v1.37.2%2Fk3s1",
		"../v1.37.2+k3s1",
	} {
		c := Cluster{Version: badVer}
		if _, err := installScript(c, "amd64", controlPlaneRole); err == nil {
			t.Errorf("installScript accepted bad version %q", badVer)
		}
	}
}

func TestReadConsoleMetricsAndHetznerRolloutAndContainerAbsence(t *testing.T) {
	t.Parallel()
	unreadyConsole := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       consoleName,
			Namespace:  systemNamespace,
			Generation: 2,
			Labels: map[string]string{
				managedByLabel: managedByValue,
				partOfLabel:    partOfValue,
				nameLabel:      consoleName,
				versionLabel:   "v0.2.0",
			},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: consoleContainer, Image: "ghcr.io/moostackhq/console:v0.2.0@sha256:" + strings.Repeat("a", 64)}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 2,
			Replicas:           1,
			UpdatedReplicas:    1,
			AvailableReplicas:  0,
		},
	}
	client := fake.NewClientset(unreadyConsole)
	a := &api{client: client}
	st, err := a.readConsoleState(t.Context())
	if err != nil {
		t.Fatalf("readConsoleState: %v", err)
	}
	if st != (model.ComponentState{}) {
		t.Fatalf("readConsoleState reported unready deployment as %+v, want zero", st)
	}

	replicas := int32(1)
	stuckMS := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       metricsServerName,
			Namespace:  metricsServerNamespace,
			Generation: 2,
			Labels: map[string]string{
				managedByLabel: managedByValue,
				featureLabel:   metricsServerName,
				versionLabel:   "v0.9.1",
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: metricsServerName, Image: "registry.k8s.io/metrics-server/metrics-server:v0.9.1@sha256:" + strings.Repeat("b", 64)}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 2,
			Replicas:           2,
			UpdatedReplicas:    0,
			AvailableReplicas:  1,
		},
	}
	msClient := fake.NewClientset(stuckMS)
	apiSvcObj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "apiregistration.k8s.io/v1",
			"kind":       "APIService",
			"metadata": map[string]any{
				"name": metricsAPIServiceName,
				"labels": map[string]any{
					managedByLabel: managedByValue,
					featureLabel:   metricsServerName,
				},
			},
			"status": map[string]any{
				"conditions": []any{
					map[string]any{"type": "Available", "status": "True"},
				},
			},
		},
	}
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), apiSvcObj)
	a2 := &api{client: msClient, dynamic: dyn}
	ready, ver, err := a2.readMetricsServer(t.Context())
	if err != nil {
		t.Fatalf("readMetricsServer: %v", err)
	}
	if ready || ver != "" {
		t.Fatalf("readMetricsServer reported rolling-out deployment as ready=%t ver=%q", ready, ver)
	}
}

func FuzzInstallScript(f *testing.F) {
	f.Add("v1.37.2+k3s1", "amd64")
	f.Add("../../evil", "amd64")
	f.Add("v1.37.2+k3s1;id", "arm64")
	f.Fuzz(func(t *testing.T, ver, arch string) {
		c := Cluster{Version: ver}
		script, err := installScript(c, arch, controlPlaneRole)
		if err != nil {
			return
		}
		if out, err := exec.Command("sh", "-n", "-c", script).CombinedOutput(); err != nil {
			t.Fatalf("accepted installScript failed sh -n: %v\n%s", err, out)
		}
	})
}

func TestInstallScriptRealShellExecutionAndCleanup(t *testing.T) {
	t.Parallel()
	script, err := installScript(Cluster{Version: "v1.38.0+k3s1"}, "amd64", controlPlaneRole)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("curl failure removes temp script", func(t *testing.T) {
		tmp := t.TempDir()
		binDir := filepath.Join(tmp, "bin")
		workTmp := filepath.Join(tmp, "tmp")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(workTmp, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "curl"), []byte("#!/bin/sh\nexit 22\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "-c", script)
		cmd.Env = []string{"PATH=" + binDir + ":/usr/bin:/bin", "TMPDIR=" + workTmp}
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("installScript with failing curl succeeded:\n%s", out)
		}
		entries, err := os.ReadDir(workTmp)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Errorf("leftover temp files after curl failure: %v", entries)
		}
	})

	t.Run("curl success passes escaped URL and INSTALL_K3S env then cleans temp script", func(t *testing.T) {
		tmp := t.TempDir()
		binDir := filepath.Join(tmp, "bin")
		workTmp := filepath.Join(tmp, "tmp")
		curlLog := filepath.Join(tmp, "curl.log")
		runLog := filepath.Join(tmp, "run.log")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(workTmp, 0o755); err != nil {
			t.Fatal(err)
		}
		curlStub := "#!/bin/sh\necho \"$@\" > " + curlLog + "\nfor a in \"$@\"; do if [ \"$prev\" = -o ]; then cat > \"$a\" <<'INNER'\n#!/bin/sh\necho \"ver=$INSTALL_K3S_VERSION exec=$INSTALL_K3S_EXEC skip=$INSTALL_K3S_SKIP_START\" > " + runLog + "\nINNER\nfi; prev=\"$a\"; done\n"
		if err := os.WriteFile(filepath.Join(binDir, "curl"), []byte(curlStub), 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "-c", script)
		cmd.Env = []string{"PATH=" + binDir + ":/usr/bin:/bin", "TMPDIR=" + workTmp}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("installScript with stub curl failed: %v\n%s", err, out)
		}
		gotCurl, err := os.ReadFile(curlLog)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(gotCurl), "https://raw.githubusercontent.com/k3s-io/k3s/v1.38.0%2Bk3s1/install.sh") {
			t.Errorf("curl args = %q", string(gotCurl))
		}
		gotRun, err := os.ReadFile(runLog)
		if err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(string(gotRun)) != "ver=v1.38.0+k3s1 exec=server skip=false" {
			t.Errorf("install.sh env = %q", string(gotRun))
		}
		entries, err := os.ReadDir(workTmp)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Errorf("leftover temp files after success: %v", entries)
		}
	})
}

func TestCertManagerAndConsoleYAMLQuoting(t *testing.T) {
	t.Parallel()
	for _, ver := range []string{"v1.21.3", "1.0", "123", "true", "false", "null", "1e5", "2026-01-01"} {
		doc := certManager(ver)
		var parsed map[string]any
		if err := yaml.Unmarshal([]byte(doc), &parsed); err != nil {
			t.Fatalf("yaml.Unmarshal certManager(%q): %v\n%s", ver, err, doc)
		}
		spec, _ := parsed["spec"].(map[string]any)
		gotVer, ok := spec["version"].(string)
		if !ok || gotVer != ver {
			t.Errorf("certManager(%q) spec.version = %#v (%T), want string %q", ver, spec["version"], spec["version"], ver)
		}
	}
	for _, img := range []string{"ghcr.io/moostackhq/console:v0.1.0", "ghcr.io/moostackhq/console:1.0", "true", "null", "123"} {
		objs := consoleObjectList(model.ConsoleSpec{Image: img, Version: "v0.1.0"}, nil)
		found := false
		for _, u := range objs {
			raw, err := yaml.Marshal(u.Object)
			if err != nil {
				t.Fatalf("yaml.Marshal consoleObjectList(%q): %v", img, err)
			}
			var obj map[string]any
			if err := yaml.Unmarshal(raw, &obj); err != nil {
				t.Fatalf("yaml.Unmarshal consoleObjectList(%q): %v", img, err)
			}
			if obj["kind"] != "Deployment" {
				continue
			}
			found = true
			spec := obj["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			containers := spec["containers"].([]any)
			gotImg, ok := containers[0].(map[string]any)["image"].(string)
			if !ok || gotImg != img {
				t.Errorf("consoleObjectList(%q) image = %#v (%T), want string %q", img, containers[0].(map[string]any)["image"], containers[0].(map[string]any)["image"], img)
			}
		}
		if !found {
			t.Fatalf("consoleObjectList(%q) had no Deployment document", img)
		}
	}
}

func FuzzCertManagerManifest(f *testing.F) {
	for _, seed := range []string{"v1.21.3", "1.0", "true", "null", "123", "v1.21.3+meta"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, ver string) {
		if !model.IsValidVersion(ver) {
			return
		}
		doc := certManager(ver)
		var parsed map[string]any
		if err := yaml.Unmarshal([]byte(doc), &parsed); err != nil {
			t.Fatalf("certManager(%q) invalid YAML: %v\n%s", ver, err, doc)
		}
		spec, _ := parsed["spec"].(map[string]any)
		gotVer, ok := spec["version"].(string)
		if !ok || gotVer != ver {
			t.Fatalf("certManager(%q) spec.version = %#v (%T), want %q", ver, spec["version"], spec["version"], ver)
		}
	})
}

func TestPreflightAndAddNodeRefuseInvalidCertManagerVersion(t *testing.T) {
	t.Parallel()
	h := &uploadOrderHost{}
	b := Through(nil, Cluster{Version: DefaultVersion, CertManagerVersion: "v1.21.3/bad"})
	if _, err := b.Preflight(t.Context(), h, orchestrator.NodeRequest{Name: "node1", ControlPlane: true}); err == nil {
		t.Fatal("Preflight accepted invalid CertManagerVersion")
	}
	if len(h.runs) != 0 {
		t.Errorf("Preflight ran SSH despite invalid CertManagerVersion: %v", h.runs)
	}
	if err := b.AddNode(t.Context(), h, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "ens10",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		RegistryTLS:    validTestRegistryTLS(t),
	}, func(orchestrator.Progress) {}); err == nil {
		t.Fatal("AddNode accepted invalid CertManagerVersion")
	}
	if len(h.runs) != 0 || len(h.uploads) != 0 {
		t.Errorf("AddNode mutated host despite invalid CertManagerVersion: runs=%v uploads=%v", h.runs, h.uploads)
	}
}
