package k3s_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/big"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

const (
	version                  = "v1.37.2+k3s1"
	testCertManagerVersion   = "v1.21.3"
	testMetricsServerVersion = "v0.9.0"
	testMetricsServerImage   = "registry.k8s.io/metrics-server/metrics-server:v0.9.0"
	testHCloudCSIVersion     = "v2.25.0"
)

const joinToken = "K10agent::node:token"

func pinnedCluster(c k3s.Cluster) k3s.Cluster {
	if c.Version == "" {
		c.Version = version
	}
	if c.CertManagerVersion == "" {
		c.CertManagerVersion = testCertManagerVersion
	}
	return c
}

func theCluster() k3s.Cluster {
	return pinnedCluster(k3s.Cluster{Version: version, Registry: "moostack.local", RegistryPort: 5000, ControlPlane: netip.MustParseAddr("10.0.0.2")})
}

var (
	testRegTLSOnce sync.Once
	testRegTLSMat  *model.RegistryTLS
)

func testRegistryTLS() *model.RegistryTLS {
	testRegTLSOnce.Do(func() {
		caKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
		if err != nil {
			panic(err)
		}
		caTmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(1),
			Subject:               pkix.Name{CommonName: "test-ca"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
			BasicConstraintsValid: true,
			IsCA:                  true,
		}
		caDER, err := x509.CreateCertificate(cryptorand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
		if err != nil {
			panic(err)
		}
		caCert, err := x509.ParseCertificate(caDER)
		if err != nil {
			panic(err)
		}
		leafKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
		if err != nil {
			panic(err)
		}
		leafTmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(2),
			Subject:               pkix.Name{CommonName: "node"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageDigitalSignature,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			BasicConstraintsValid: true,
		}
		leafDER, err := x509.CreateCertificate(cryptorand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
		if err != nil {
			panic(err)
		}
		leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
		if err != nil {
			panic(err)
		}
		testRegTLSMat = &model.RegistryTLS{
			CACert:     pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
			ClientCert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
			ClientKey:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}),
		}
	})
	return testRegTLSMat.Clone()
}

func goldenRegistryTLS() *model.RegistryTLS {
	return &model.RegistryTLS{
		CACert:     []byte("-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n"),
		ClientCert: []byte("-----BEGIN CERTIFICATE-----\nNODE\n-----END CERTIFICATE-----\n"),
		ClientKey:  []byte("-----BEGIN EC PRIVATE KEY-----\nNODEKEY\n-----END EC PRIVATE KEY-----\n"),
	}
}

func golden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("%s; run with -update and review the change:\n got:\n%s\nwant:\n%s", path, got, want)
	}
}

func TestTheScriptsRunOnAHostAreTheGoldenOnes(t *testing.T) {
	t.Parallel()
	scripts, err := k3s.Scripts(theCluster(), "amd64", netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	for name, script := range scripts {
		golden(t, "host/"+name+".golden.sh", script)
		for _, sh := range []string{"sh", "bash", "dash"} {
			if _, err := exec.LookPath(sh); err != nil {
				continue
			}
			if out, err := exec.Command(sh, "-n", "-c", script).CombinedOutput(); err != nil {
				t.Errorf("%s: %s doesn't parse: %v\n%s", sh, name, err, out)
			}
		}
	}
	badVer := theCluster()
	badVer.Version = "v1.37.2;id"
	if _, err := k3s.Scripts(badVer, "amd64", netip.MustParseAddr("10.0.0.2")); err == nil || !strings.Contains(err.Error(), "is invalid") {
		t.Errorf("the scripts of a cluster with an invalid k3s version: %v", err)
	}
}

func listed(files map[string]string) string {
	var b strings.Builder
	for _, path := range slices.Sorted(maps.Keys(files)) {
		fmt.Fprintf(&b, "==> %s <==\n%s\n", path, files[path])
	}
	return b.String()
}

func TestTheFilesOfANodeAreTheGoldenOnes(t *testing.T) {
	t.Parallel()
	cp := netip.MustParseAddr("10.0.0.2")
	for name, tc := range map[string]struct {
		node    model.Node
		cluster k3s.Cluster
	}{
		"control-plane": {
			model.Node{Name: "node1", ControlPlane: true, PrivateAddress: cp, Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.10"), Architecture: "amd64", MemoryMiB: 1966, GOGC: "25", GOMEMLIMIT: "491MiB"},
			k3s.Cluster{Version: version, Email: "ops@example.com", Registry: "moostack.local", RegistryPort: 5000},
		},
		"control-plane-acme-server": {
			model.Node{Name: "node1", ControlPlane: true, PrivateAddress: cp, Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.10"), Architecture: "amd64", MemoryMiB: 1966, GOGC: "25", GOMEMLIMIT: "491MiB"},
			k3s.Cluster{Version: version, Email: "ops@example.com", ACMEServer: "https://192.0.2.2:14000/dir", ACMECA: "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n", Registry: "moostack.local", RegistryPort: 5000},
		},
		"control-plane-acme-server-without-an-authority": {
			model.Node{Name: "node1", ControlPlane: true, PrivateAddress: cp, Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.10"), Architecture: "amd64", MemoryMiB: 1966, GOGC: "25", GOMEMLIMIT: "491MiB"},
			k3s.Cluster{Version: version, Email: "ops@example.com", ACMEServer: "https://acme-staging-v02.api.letsencrypt.org/directory", Registry: "moostack.local", RegistryPort: 5000},
		},
		"control-plane-acme-server-without-an-email": {
			model.Node{Name: "node1", ControlPlane: true, PrivateAddress: cp, Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.10"), Architecture: "amd64", MemoryMiB: 1966, GOGC: "25", GOMEMLIMIT: "491MiB"},
			k3s.Cluster{Version: version, ACMEServer: "https://192.0.2.2:14000/dir", Registry: "moostack.local", RegistryPort: 5000},
		},
		"control-plane-without-an-email": {
			model.Node{Name: "node1", ControlPlane: true, PrivateAddress: cp, Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.10"), Architecture: "amd64", MemoryMiB: 1966, GOGC: "25", GOMEMLIMIT: "491MiB"},
			k3s.Cluster{Version: version, Registry: "moostack.local", RegistryPort: 5000},
		},
		"control-plane-private-with-an-email": {
			model.Node{Name: "node1", ControlPlane: true, PrivateAddress: cp, Interface: "ens10", Architecture: "arm64", MemoryMiB: 16000, GOGC: "25", GOMEMLIMIT: "1024MiB"},
			k3s.Cluster{Version: version, Email: "ops@example.com", ACMEServer: "https://192.0.2.2:14000/dir", Registry: "moostack.local", RegistryPort: 5000},
		},
		"control-plane-self-signed": {
			model.Node{Name: "node1", ControlPlane: true, PrivateAddress: cp, Interface: "ens10", Architecture: "arm64", MemoryMiB: 16000, GOGC: "25", GOMEMLIMIT: "1024MiB"},
			k3s.Cluster{Version: version, Registry: "moostack.local", RegistryPort: 5000},
		},
		"node": {
			model.Node{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.11"), Architecture: "amd64", MemoryMiB: 1966, GOGC: "25", GOMEMLIMIT: "196MiB"},
			k3s.Cluster{Version: version, Email: "ops@example.com", Registry: "moostack.local", RegistryPort: 5000, ControlPlane: cp},
		},
		"node-behind-nat": {
			model.Node{Name: "node3", PrivateAddress: netip.MustParseAddr("10.0.0.4"), Interface: "eth1", Architecture: "arm64", MemoryMiB: 16000, GOGC: "25", GOMEMLIMIT: "512MiB"},
			k3s.Cluster{Version: version, Registry: "registry.test", RegistryPort: 5001, ControlPlane: cp},
		},
	} {
		tc.node.RegistryTLS = goldenRegistryTLS()
		golden(t, "host/files."+name+".golden.txt", listed(k3s.NodeFiles(tc.node, pinnedCluster(tc.cluster), cp, "the-token")))
	}
}

func TestTheConsolesObjects(t *testing.T) {
	spec := model.ConsoleSpec{Version: "v0.1.0", Image: "moostack.local/moostack-system/console@sha256:0a1b2c"}
	objs := k3s.ConsoleObjects(spec, []netip.Addr{netip.MustParseAddr("203.0.113.7"), netip.MustParseAddr("10.0.0.2")})
	got := marshalGoldenYAML(t, objs...)
	golden(t, "console.golden.yaml", got)
	kinds := []string{}
	for _, obj := range objs {
		if obj.GetNamespace() != "moostack-system" && !strings.HasPrefix(obj.GetKind(), "ClusterRole") {
			t.Errorf("the %s is in the namespace %q", obj.GetKind(), obj.GetNamespace())
		}
		kinds = append(kinds, obj.GetKind())
	}
	if got := strings.Join(kinds, " "); got != "ServiceAccount PersistentVolumeClaim Deployment Service IngressRoute" {
		t.Errorf("the objects are %s", got)
	}
	one := marshalGoldenYAML(t, k3s.ConsoleObjects(spec, []netip.Addr{netip.MustParseAddr("10.0.0.2")})...)
	if !strings.Contains(one, "match: (Host(`10.0.0.2`)) && (Path(`/console`) || PathPrefix(`/console/`) || PathPrefix(`/api/v1/`))") {
		t.Errorf("the route of a node with one address:\n%s", one)
	}
}

func TestSystemObjectsDefineThreeDefaultDenyPoliciesAndTraefikKeepsNodePorts(t *testing.T) {
	t.Parallel()
	cp := netip.MustParseAddr("10.0.1.3")
	got := k3s.SystemObjects(cp)
	var docs []map[string]any
	dec := yaml.NewDecoder(strings.NewReader(got))
	for {
		var doc map[string]any
		if err := dec.Decode(&doc); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decoding SystemObjects: %v", err)
		}
		docs = append(docs, doc)
	}
	if len(docs) != 7 {
		t.Fatalf("len(SystemObjects) = %d, want 7 (2 Namespaces + 5 NetworkPolicies)", len(docs))
	}
	if docs[0]["kind"] != "Namespace" || docs[0]["metadata"].(map[string]any)["name"] != "moostack-system" {
		t.Fatalf("doc[0] = %v, want Namespace/moostack-system", docs[0])
	}
	if docs[1]["kind"] != "Namespace" || docs[1]["metadata"].(map[string]any)["name"] != "moostack-builds" {
		t.Fatalf("doc[1] = %v, want Namespace/moostack-builds", docs[1])
	}
	for i, wantName := range []string{"default-deny", "builder-egress"} {
		doc := docs[i+2]
		meta := doc["metadata"].(map[string]any)
		if doc["kind"] != "NetworkPolicy" || meta["name"] != wantName || meta["namespace"] != "moostack-builds" {
			t.Fatalf("doc[%d] = %s/%v in %v, want NetworkPolicy/%s in moostack-builds", i+2, doc["kind"], meta["name"], meta["namespace"], wantName)
		}
	}
	for i, wantName := range []string{"default-deny", "server", "http01-solver"} {
		doc := docs[i+4]
		meta := doc["metadata"].(map[string]any)
		if doc["kind"] != "NetworkPolicy" || meta["name"] != wantName || meta["namespace"] != "moostack-system" {
			t.Fatalf("doc[%d] = %s/%v in %v, want NetworkPolicy/%s in moostack-system", i+4, doc["kind"], meta["name"], meta["namespace"], wantName)
		}
	}

	denySpec := docs[4]["spec"].(map[string]any)
	if len(denySpec["podSelector"].(map[string]any)) != 0 {
		t.Errorf("default-deny podSelector = %v, want {}", denySpec["podSelector"])
	}
	if pt := denySpec["policyTypes"].([]any); len(pt) != 2 || pt[0] != "Ingress" || pt[1] != "Egress" {
		t.Errorf("default-deny policyTypes = %v, want [Ingress Egress]", pt)
	}
	if _, hasIn := denySpec["ingress"]; hasIn {
		t.Errorf("default-deny must have no ingress rules: %v", denySpec)
	}
	if _, hasOut := denySpec["egress"]; hasOut {
		t.Errorf("default-deny must have no egress rules: %v", denySpec)
	}

	consoleSpec := docs[5]["spec"].(map[string]any)
	if sel := consoleSpec["podSelector"].(map[string]any)["matchLabels"].(map[string]any); sel["app.kubernetes.io/name"] != "server" {
		t.Errorf("server podSelector = %v", sel)
	}
	if pt := consoleSpec["policyTypes"].([]any); len(pt) != 2 || pt[0] != "Ingress" || pt[1] != "Egress" {
		t.Errorf("console policyTypes = %v, want [Ingress Egress]", pt)
	}
	consoleIn := consoleSpec["ingress"].([]any)
	if len(consoleIn) != 2 || len(consoleIn[0].(map[string]any)["from"].([]any)) != 1 {
		t.Fatalf("console ingress = %v, want 2 rules (traefik:8080 and moostack-builds:8081)", consoleIn)
	}
	inPeer := consoleIn[0].(map[string]any)["from"].([]any)[0].(map[string]any)
	if inPeer["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)["kubernetes.io/metadata.name"] != "kube-system" ||
		inPeer["podSelector"].(map[string]any)["matchLabels"].(map[string]any)["app.kubernetes.io/name"] != "traefik" {
		t.Errorf("console ingress peer = %v", inPeer)
	}
	inPorts := consoleIn[0].(map[string]any)["ports"].([]any)
	if len(inPorts) != 1 || inPorts[0].(map[string]any)["port"] != 8080 || inPorts[0].(map[string]any)["protocol"] != "TCP" {
		t.Errorf("console ingress ports = %v, want TCP 8080", inPorts)
	}
	buildPeer := consoleIn[1].(map[string]any)["from"].([]any)[0].(map[string]any)
	if buildPeer["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)["kubernetes.io/metadata.name"] != "moostack-builds" {
		t.Errorf("console build ingress peer = %v, want moostack-builds", buildPeer)
	}
	buildPorts := consoleIn[1].(map[string]any)["ports"].([]any)
	if len(buildPorts) != 1 || buildPorts[0].(map[string]any)["port"] != 8081 || buildPorts[0].(map[string]any)["protocol"] != "TCP" {
		t.Errorf("console build ingress ports = %v, want TCP 8081", buildPorts)
	}
	consoleOut := consoleSpec["egress"].([]any)
	if len(consoleOut) != 3 {
		t.Fatalf("server egress = %v, want 3 rules (CoreDNS + API 6443 + outbound 443)", consoleOut)
	}
	dnsRule := consoleOut[0].(map[string]any)
	dnsTo := dnsRule["to"].([]any)
	if len(dnsTo) != 1 {
		t.Fatalf("console CoreDNS egress to = %v, want 1 AND peer", dnsTo)
	}
	dnsPeer := dnsTo[0].(map[string]any)
	if dnsPeer["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)["kubernetes.io/metadata.name"] != "kube-system" ||
		dnsPeer["podSelector"].(map[string]any)["matchLabels"].(map[string]any)["k8s-app"] != "kube-dns" {
		t.Errorf("console CoreDNS peer = %v", dnsPeer)
	}
	dnsPorts := dnsRule["ports"].([]any)
	if len(dnsPorts) != 2 || dnsPorts[0].(map[string]any)["protocol"] != "UDP" || dnsPorts[0].(map[string]any)["port"] != 53 ||
		dnsPorts[1].(map[string]any)["protocol"] != "TCP" || dnsPorts[1].(map[string]any)["port"] != 53 {
		t.Errorf("console CoreDNS ports = %v, want UDP/53 and TCP/53", dnsPorts)
	}
	apiRule := consoleOut[1].(map[string]any)
	if cidr := apiRule["to"].([]any)[0].(map[string]any)["ipBlock"].(map[string]any)["cidr"]; cidr != "10.0.1.3/32" {
		t.Errorf("console API egress cidr = %v, want 10.0.1.3/32", cidr)
	}
	apiPorts := apiRule["ports"].([]any)
	if len(apiPorts) != 2 ||
		apiPorts[0].(map[string]any)["port"] != 6443 || apiPorts[0].(map[string]any)["protocol"] != "TCP" ||
		apiPorts[1].(map[string]any)["port"] != 5000 || apiPorts[1].(map[string]any)["protocol"] != "TCP" {
		t.Errorf("console API egress ports = %v, want TCP 6443 and TCP 5000", apiPorts)
	}

	solverSpec := docs[6]["spec"].(map[string]any)
	if sel := solverSpec["podSelector"].(map[string]any)["matchLabels"].(map[string]any); sel["acme.cert-manager.io/http01-solver"] != "true" {
		t.Errorf("http01-solver podSelector = %v", sel)
	}
	if pt := solverSpec["policyTypes"].([]any); len(pt) != 1 || pt[0] != "Ingress" {
		t.Errorf("http01-solver policyTypes = %v, want [Ingress]", pt)
	}
	if _, hasOut := solverSpec["egress"]; hasOut {
		t.Errorf("http01-solver must have zero egress rules: %v", solverSpec)
	}
	solverIn := solverSpec["ingress"].([]any)
	if len(solverIn) != 1 || len(solverIn[0].(map[string]any)["from"].([]any)) != 1 {
		t.Fatalf("http01-solver ingress = %v, want 1 rule with 1 AND peer", solverIn)
	}
	solverPeer := solverIn[0].(map[string]any)["from"].([]any)[0].(map[string]any)
	if solverPeer["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)["kubernetes.io/metadata.name"] != "kube-system" ||
		solverPeer["podSelector"].(map[string]any)["matchLabels"].(map[string]any)["app.kubernetes.io/name"] != "traefik" {
		t.Errorf("http01-solver ingress peer = %v", solverPeer)
	}
	solverPorts := solverIn[0].(map[string]any)["ports"].([]any)
	if len(solverPorts) != 1 || solverPorts[0].(map[string]any)["port"] != 8089 || solverPorts[0].(map[string]any)["protocol"] != "TCP" {
		t.Errorf("http01-solver ingress ports = %v, want TCP 8089", solverPorts)
	}

	zoned := k3s.SystemObjects(netip.MustParseAddr("fe80::1%eth0\n---\nkind: ClusterRoleBinding"))
	if strings.Contains(zoned, "ClusterRoleBinding") || strings.Contains(zoned, "10.0.1.3") {
		t.Errorf("SystemObjects with non-IPv4 address emitted injected YAML or node API CIDR:\n%s", zoned)
	}

	nps := objects.Resource(schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "networkpolicies"}).Namespace("moostack-system")
	for _, doc := range docs[4:7] {
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		var u unstructured.Unstructured
		if err := json.Unmarshal(raw, &u.Object); err != nil {
			t.Fatal(err)
		}
		if _, err := nps.Apply(within(t, time.Minute), u.GetName(), &u, metav1.ApplyOptions{FieldManager: "mooctl-test", Force: true, DryRun: []string{metav1.DryRunAll}}); err != nil {
			t.Errorf("server-side dry-run apply of %s failed: %v", u.GetName(), err)
		}
	}

	files := k3s.NodeFiles(model.Node{Name: "node1", ControlPlane: true, PrivateAddress: cp, Interface: "eth0", MemoryMiB: 2048}, theCluster(), cp, "tok")
	if strings.Contains(files["/var/lib/rancher/k3s/server/manifests/moostack-traefik-config.yaml"], "allocateLoadBalancerNodePorts") {
		t.Errorf("traefik config must not set allocateLoadBalancerNodePorts:\n%s", files["/var/lib/rancher/k3s/server/manifests/moostack-traefik-config.yaml"])
	}
	if files["/var/lib/rancher/k3s/server/manifests/moostack-system.yaml"] != got {
		t.Errorf("control-plane NodeFiles missing expected moostack-system.yaml")
	}
	workerFiles := k3s.NodeFiles(model.Node{Name: "node2", ControlPlane: false, PrivateAddress: netip.MustParseAddr("10.0.1.4"), Interface: "eth0", MemoryMiB: 2048}, theCluster(), cp, "tok")
	if _, has := workerFiles["/var/lib/rancher/k3s/server/manifests/moostack-system.yaml"]; has {
		t.Errorf("worker NodeFiles must not include moostack-system.yaml")
	}
}

type roleRule struct {
	APIGroups     []string `yaml:"apiGroups"`
	Resources     []string `yaml:"resources"`
	Verbs         []string `yaml:"verbs"`
	ResourceNames []string `yaml:"resourceNames"`
	NonResource   []string `yaml:"nonResourceURLs"`
}

func consoleClusterRoleRules(t *testing.T, manifest string) []roleRule {
	t.Helper()
	var found []roleRule
	var roleName string
	clusterRoles, clusterRoleBindings := 0, 0
	documents := yaml.NewDecoder(strings.NewReader(manifest))
	for {
		var raw yaml.Node
		if err := documents.Decode(&raw); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("decoding console objects: %v", err)
		}
		var header struct {
			Kind string `yaml:"kind"`
		}
		if err := raw.Decode(&header); err != nil {
			t.Fatalf("decoding console object kind: %v", err)
		}
		switch header.Kind {
		case "ServiceAccount", "PersistentVolumeClaim", "Deployment", "Service", "IngressRoute", "Role", "RoleBinding", "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding":
		case "ClusterRole":
			var doc struct {
				APIVersion string `yaml:"apiVersion"`
				Kind       string `yaml:"kind"`
				Metadata   struct {
					Name   string            `yaml:"name"`
					Labels map[string]string `yaml:"labels"`
				} `yaml:"metadata"`
				Rules []roleRule `yaml:"rules"`
			}
			var buf strings.Builder
			if err := yaml.NewEncoder(&buf).Encode(&raw); err != nil {
				t.Fatalf("re-encoding ClusterRole: %v", err)
			}
			strict := yaml.NewDecoder(strings.NewReader(buf.String()))
			strict.KnownFields(true)
			if err := strict.Decode(&doc); err != nil {
				t.Fatalf("strict decoding ClusterRole: %v", err)
			}
			if doc.Metadata.Name != "server" {
				continue
			}
			clusterRoles++
			roleName = doc.Metadata.Name
			found = doc.Rules
		case "ClusterRoleBinding":
			clusterRoleBindings++
			var doc struct {
				APIVersion string `yaml:"apiVersion"`
				Kind       string `yaml:"kind"`
				Metadata   struct {
					Name   string            `yaml:"name"`
					Labels map[string]string `yaml:"labels"`
				} `yaml:"metadata"`
				RoleRef struct {
					APIGroup string `yaml:"apiGroup"`
					Kind     string `yaml:"kind"`
					Name     string `yaml:"name"`
				} `yaml:"roleRef"`
				Subjects []struct {
					Kind      string `yaml:"kind"`
					Name      string `yaml:"name"`
					Namespace string `yaml:"namespace"`
				} `yaml:"subjects"`
			}
			var buf strings.Builder
			if err := yaml.NewEncoder(&buf).Encode(&raw); err != nil {
				t.Fatalf("re-encoding ClusterRoleBinding: %v", err)
			}
			strict := yaml.NewDecoder(strings.NewReader(buf.String()))
			strict.KnownFields(true)
			if err := strict.Decode(&doc); err != nil {
				t.Fatalf("strict decoding ClusterRoleBinding: %v", err)
			}
			if doc.RoleRef.APIGroup != "rbac.authorization.k8s.io" || doc.RoleRef.Kind != "ClusterRole" || doc.RoleRef.Name != "server" {
				t.Fatalf("server ClusterRoleBinding roleRef = %+v, want ClusterRole/server", doc.RoleRef)
			}
			if len(doc.Subjects) != 1 || doc.Subjects[0].Kind != "ServiceAccount" || doc.Subjects[0].Name != "server" || doc.Subjects[0].Namespace != "moostack-system" {
				t.Fatalf("server ClusterRoleBinding subjects = %+v, want ServiceAccount moostack-system/server", doc.Subjects)
			}
		default:
			t.Fatalf("server objects contain unexpected kind %q", header.Kind)
		}
	}
	if clusterRoles != 1 || clusterRoleBindings != 1 || roleName != "server" {
		t.Fatalf("server objects have %d ClusterRole (%q) and %d ClusterRoleBinding, want 1 server each", clusterRoles, roleName, clusterRoleBindings)
	}
	return found
}

func TestTheConsolesClusterRoleGrantsOnlyLeastPrivilegeReadRules(t *testing.T) {
	t.Parallel()
	got := consoleClusterRoleRules(t, k3s.PermissionObjects())
	if len(got) == 0 {
		t.Fatal("ClusterRole/server has no rules")
	}
	for _, r := range got {
		for _, g := range r.APIGroups {
			if g == "*" {
				t.Errorf("ClusterRole/server must not grant wildcard apiGroup: %+v", r)
			}
		}
		for _, res := range r.Resources {
			if res == "*" || res == "secrets" || res == "pods/exec" || res == "pods/ephemeralcontainers" {
				t.Errorf("ClusterRole/server must not grant cluster-wide %q: %+v", res, r)
			}
		}
		for _, v := range r.Verbs {
			if v == "*" || v == "escalate" || v == "impersonate" {
				t.Errorf("ClusterRole/server must not grant verb %q: %+v", v, r)
			}
		}
	}
}

type host struct {
	t                  *testing.T
	facts              string
	failAt             string
	onInstall, onStart func()
	hangs, slow        bool
	downloaded         chan struct{}

	attempted chan struct{}
	once      sync.Once

	mu      sync.Mutex
	files   map[string]string
	k3s     bool
	ran     []string
	uploads int
}

func aHost(t *testing.T, private string) *host {
	return &host{t: t, files: map[string]string{}, attempted: make(chan struct{}), facts: hostFacts("x86_64", 1966, "eth0 192.0.2.10/32", "ens10 "+private+"/32") + "route=eth0\n"}
}

func hostFacts(arch string, memMiB int, addrs ...string) string {
	out := fmt.Sprintf("arch=%s\nmem_kib=%d\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\n", arch, memMiB*1024)
	for _, a := range addrs {
		out += "addr=" + a + "\n"
	}
	return out
}

func (h *host) fails(step string) error {
	if h.failAt == step {
		return fmt.Errorf("exit 1: %s failed", step)
	}
	return nil
}

func (h *host) Run(ctx context.Context, cmd string, _ io.Reader) (string, error) {
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if strings.HasPrefix(cmd, "i=0\nuntil [ -e /usr/local/bin/k3s ]") && !h.slow {
		for _, wait := range []chan struct{}{h.attempted, h.downloaded} {
			if wait == nil {
				continue
			}
			select {
			case <-wait:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
	}
	if strings.Contains(cmd, "INSTALL_K3S_EXEC=") {
		defer h.once.Do(func() { close(h.attempted) })
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ran = append(h.ran, cmd)
	switch {
	case cmd == "cat /etc/rancher/k3s/k3s.yaml":
		return string(kubeconfig), nil
	case cmd == "cat /var/lib/rancher/k3s/server/agent-token":
		return joinToken + "\n", nil
	case strings.HasPrefix(cmd, `echo "arch=`):
		return h.facts, h.fails("facts")
	case strings.HasPrefix(cmd, "mkdir -p "):
		return "", h.fails("mkdir")
	case strings.HasPrefix(cmd, "curl -sk --max-time 10"):
		return "", h.fails("reach")
	case strings.HasPrefix(cmd, "i=0\nuntil [ -e /usr/local/bin/k3s ]"):
		if !h.k3s || h.slow {
			return "", errors.New("exit 1")
		}
		return "", nil
	case strings.Contains(cmd, "INSTALL_K3S_EXEC="):
		if err := h.fails("install"); err != nil {
			return "", err
		}
		h.k3s = true
		if h.onInstall != nil {
			h.onInstall()
		}
		return "", nil
	case strings.HasPrefix(cmd, "systemctl start k3s-agent"):
		if h.hangs {
			h.mu.Unlock()
			<-ctx.Done()
			h.mu.Lock()
			return "", ctx.Err()
		}
		if err := h.fails("start"); err != nil {
			return "", err
		}
		if h.onStart != nil {
			h.onStart()
		}
		return "", nil
	case strings.Contains(cmd, "uninstall.sh"):
		if err := h.fails("uninstall"); err != nil {
			return "", err
		}
		h.k3s = false
		for path := range h.files {
			if strings.HasPrefix(path, "/var/lib/rancher/k3s/") || strings.Contains(cmd, " "+path) {
				delete(h.files, path)
			}
		}
		return "", nil
	}
	h.t.Errorf("the host has no answer to:\n%s", cmd)
	return "", errors.New("exit 127: unknown command")
}

func (h *host) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return h.Run(ctx, cmd, nil)
}

func (h *host) Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	content, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.uploads++
	if err := h.fails(fmt.Sprintf("write %d", h.uploads)); err != nil {
		return err
	}
	if mode != 0o600 {
		h.t.Errorf("%s is written with the mode %o, want 600", file, mode)
	}
	h.files[file] = string(content)
	return nil
}

func (h *host) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", strings.TrimPrefix(adminConfig.Host, "https://"))
}

func (h *host) left() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	has := slices.Sorted(maps.Keys(h.files))
	if h.k3s {
		has = append(has, "k3s")
	}
	return strings.Join(has, " ")
}

func (h *host) commands() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, cmd := range h.ran {
		first, _, _ := strings.Cut(cmd, "\n")
		out = append(out, first)
	}
	return out
}

func registers(t *testing.T, name, address string, public ...string) {
	t.Helper()
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"moostack.test/node": name}},
		Spec:       corev1.NodeSpec{Taints: []corev1.Taint{{Key: "moostack.test/node", Effect: corev1.TaintEffectNoSchedule}}},
	}
	if _, err := admin.CoreV1().Nodes().Create(context.Background(), n, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Errorf("registering %s: %v", name, err)
		return
	}
	t.Cleanup(func() { admin.CoreV1().Nodes().Delete(context.Background(), name, metav1.DeleteOptions{}) })
	updateStatus := func(ctx context.Context, ignoreNotFound bool) (bool, error) {
		node, err := admin.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			if ignoreNotFound {
				return true, nil
			}
			return false, err
		}
		if err != nil {
			return false, err
		}
		room := corev1.ResourceList{corev1.ResourcePods: resource.MustParse("110"), corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}
		node.Status.Capacity, node.Status.Allocatable = room, room
		node.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: address}}
		for _, p := range public {
			node.Status.Addresses = append(node.Status.Addresses, corev1.NodeAddress{Type: corev1.NodeExternalIP, Address: p})
		}
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady", LastHeartbeatTime: metav1.Now(), LastTransitionTime: node.CreationTimestamp}}
		if _, err := admin.CoreV1().Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{}); err != nil {
			if apierrors.IsConflict(err) {
				return false, nil
			}
			if apierrors.IsNotFound(err) {
				if ignoreNotFound {
					return true, nil
				}
				return false, err
			}
			return false, err
		}
		return true, nil
	}
	initCtx, cancelInit := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelInit()
	for {
		done, err := updateStatus(initCtx, false)
		if err != nil {
			t.Errorf("updating initial status for %s: %v", name, err)
			return
		}
		if done {
			break
		}
		if initCtx.Err() != nil {
			t.Errorf("timed out updating initial status for %s", name)
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	keep(t, func(ctx context.Context) error {
		_, err := updateStatus(ctx, true)
		return err
	})
}

func hasNode(t *testing.T, name string) bool {
	t.Helper()
	_, err := admin.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	return err == nil
}

type told struct {
	mu           sync.Mutex
	steps        []orchestrator.Step
	states       []orchestrator.Progress
	early, items []orchestrator.Progress
}

func (s *told) step(p orchestrator.Progress) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case p.Item != "":
		s.items = append(s.items, p)
	case p.State == "":
		s.steps = append(s.steps, p.Step)
	default:
		if len(s.steps) == 0 || s.steps[len(s.steps)-1] != p.Step || p.Outcome != orchestrator.Waiting {
			s.early = append(s.early, p)
		}
		if len(s.states) == 0 || s.states[len(s.states)-1] != p {
			s.states = append(s.states, p)
		}
	}
}

func (s *told) all() []orchestrator.Step {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.steps)
}

func (s *told) said(t *testing.T, want ...orchestrator.Progress) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Equal(s.states, want) {
		t.Errorf("the states told were\n%+v\nwant\n%+v", s.states, want)
	}
	if len(s.early) > 0 || len(s.items) > 0 {
		t.Errorf("told %+v of a step that wasn't the last started, or with an outcome, and %+v of items", s.early, s.items)
	}
}

var (
	downloading = orchestrator.Progress{Step: orchestrator.Installing, State: "downloading k3s " + version}
	starting    = orchestrator.Progress{Step: orchestrator.Starting, State: "starting k3s"}
)

func waitingFor(state string) orchestrator.Progress {
	return orchestrator.Progress{Step: orchestrator.WaitingForNode, State: state}
}

func TestAddNodeTellsHowFarK3sIsOnTheHostAndThenHowFarTheNodeIsInTheCluster(t *testing.T) {
	name := unique("far")
	h := aHost(t, "10.0.0.3")
	var stage atomic.Int32
	var steps told
	tell := func(p orchestrator.Progress) {
		steps.step(p)
		for at, state := range []string{"not in the cluster yet", "in the cluster, not Ready", "Ready, not at its addresses yet"} {
			if p.State == state {
				stage.CompareAndSwap(int32(at), int32(at)+1)
			}
		}
	}
	t.Cleanup(func() { admin.CoreV1().Nodes().Delete(context.Background(), name, metav1.DeleteOptions{}) })
	keep(t, func(ctx context.Context) error {
		now := stage.Load()
		if now == 0 {
			return nil
		}
		nodes := admin.CoreV1().Nodes()
		node, err := nodes.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			node = &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec:       corev1.NodeSpec{Taints: []corev1.Taint{{Key: "moostack.test/node", Effect: corev1.TaintEffectNoSchedule}}},
			}
			_, err = nodes.Create(ctx, node, metav1.CreateOptions{})
			return err
		}
		if err != nil || now == 1 {
			return err
		}
		node.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.3"}}
		if now == 3 {
			node.Status.Addresses = append(node.Status.Addresses, corev1.NodeAddress{Type: corev1.NodeExternalIP, Address: "192.0.2.10"})
		}
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady", LastHeartbeatTime: metav1.Now(), LastTransitionTime: node.CreationTimestamp}}
		if _, err := nodes.UpdateStatus(ctx, node, metav1.UpdateOptions{}); err != nil && !apierrors.IsConflict(err) {
			return err
		}
		return nil
	})
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), PublicAddress: netip.MustParseAddr("192.0.2.10"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	if err := b.AddNode(within(t, time.Minute), h, n, tell); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	steps.said(t, downloading,
		waitingFor("not in the cluster yet"),
		waitingFor("in the cluster, not Ready"),
		waitingFor("Ready, not at its addresses yet"),
		waitingFor("Ready"),
	)
}

type nodeReads struct {
	answers []string
	mu      sync.Mutex
	reads   int
}

func (a *nodeReads) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/api/v1/nodes/node1":
		a.mu.Lock()
		answer := a.answers[min(a.reads, len(a.answers)-1)]
		a.reads++
		a.mu.Unlock()
		if answer != "ready" {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","message":%q,"code":500}`, answer)
			return
		}
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":"node1"},
		"status":{"addresses":[{"type":"InternalIP","address":"10.0.0.2"}],"conditions":[{"type":"Ready","status":"True"}]}}`)
	case "/api/v1/nodes":
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"NodeList","items":[{"metadata":{"name":"node1","labels":{"node-role.kubernetes.io/control-plane":"true"}},"status":{"addresses":[{"type":"InternalIP","address":"10.0.0.2"}]}}]}`)
	case "/api/v1/namespaces/moostack-system":
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"moostack-system"}}`)
	case "/apis/apps/v1/namespaces/cert-manager/deployments/cert-manager-webhook":
		fmt.Fprint(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"cert-manager-webhook","namespace":"cert-manager"},"status":{"availableReplicas":1}}`)
	case "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/cert-manager-webhook":
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
	case "/api":
		fmt.Fprint(w, `{"kind":"APIVersions","versions":["v1"]}`)
	case "/apis":
		fmt.Fprint(w, `{"kind":"APIGroupList","apiVersion":"v1","groups":[
			{"name":"cert-manager.io","versions":[{"groupVersion":"cert-manager.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"cert-manager.io/v1","version":"v1"}},
			{"name":"traefik.io","versions":[{"groupVersion":"traefik.io/v1alpha1","version":"v1alpha1"}],"preferredVersion":{"groupVersion":"traefik.io/v1alpha1","version":"v1alpha1"}}
		]}`)
	case "/api/v1":
		fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[]}`)
	case "/apis/cert-manager.io/v1":
		fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"cert-manager.io/v1","resources":[
			{"name":"clusterissuers","namespaced":false,"kind":"ClusterIssuer"},
			{"name":"certificates","namespaced":true,"kind":"Certificate"}
		]}`)
	case "/apis/traefik.io/v1alpha1":
		fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"traefik.io/v1alpha1","resources":[
			{"name":"ingressroutes","namespaced":true,"kind":"IngressRoute"},
			{"name":"tlsstores","namespaced":true,"kind":"TLSStore"},
			{"name":"middlewares","namespaced":true,"kind":"Middleware"}
		]}`)
	case "/apis/cert-manager.io/v1/clusterissuers/default":
		if r.Method == http.MethodGet {
			fmt.Fprint(w, `{"apiVersion":"cert-manager.io/v1","kind":"ClusterIssuer","metadata":{"name":"default","uid":"u1","resourceVersion":"1"},"spec":{"selfSigned":{}}}`)
			return
		}
		fmt.Fprint(w, `{"apiVersion":"cert-manager.io/v1","kind":"ClusterIssuer","metadata":{"name":"default","uid":"u1","resourceVersion":"2"},"spec":{"selfSigned":{}}}`)
	case "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies":
		fmt.Fprint(w, `{"apiVersion":"admissionregistration.k8s.io/v1","kind":"ValidatingAdmissionPolicyList","items":[{"metadata":{"name":"moostack-server-namespaces"}},{"metadata":{"name":"moostack-server-kube-system-workloads"}},{"metadata":{"name":"moostack-server-self-upgrade"}},{"metadata":{"name":"moostack-server-rbac-and-apis"}},{"metadata":{"name":"moostack-server-kube-system-objects"}},{"metadata":{"name":"moostack-server-cluster-objects"}},{"metadata":{"name":"moostack-server-system-objects"}},{"metadata":{"name":"moostack-server-no-system-exec"}},{"metadata":{"name":"moostack-server-app-workloads"}},{"metadata":{"name":"moostack-server-build-workloads"}}]}`)
	case "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings":
		fmt.Fprint(w, `{"apiVersion":"admissionregistration.k8s.io/v1","kind":"ValidatingAdmissionPolicyBindingList","items":[{"metadata":{"name":"moostack-server-namespaces"}},{"metadata":{"name":"moostack-server-kube-system-workloads"}},{"metadata":{"name":"moostack-server-self-upgrade"}},{"metadata":{"name":"moostack-server-rbac-and-apis"}},{"metadata":{"name":"moostack-server-kube-system-objects"}},{"metadata":{"name":"moostack-server-cluster-objects"}},{"metadata":{"name":"moostack-server-system-objects"}},{"metadata":{"name":"moostack-server-no-system-exec"}},{"metadata":{"name":"moostack-server-app-workloads"}},{"metadata":{"name":"moostack-server-build-workloads"}}]}`)
	default:
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
	}
}

func TestAddNodeTellsNothingOfAReadOfTheNodeThatFailsAndGoesOnUntilItIsReady(t *testing.T) {
	t.Parallel()
	api := &nodeReads{answers: []string{"etcdserver: request timed out", "etcdserver: request timed out", "ready"}}
	server := httptest.NewTLSServer(api)
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	config := clientcmdapi.NewConfig()
	config.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	config.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	config.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	config.CurrentContext = "x"
	text, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	h := apiHost{aHost(t, "10.0.0.2"), string(text), server.Listener.Addr().String()}
	n := model.Node{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966}
	var steps told
	if err := k3s.Through(nil, pinnedCluster(k3s.Cluster{Version: version})).AddNode(within(t, time.Minute), h, n, steps.step); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	steps.said(t, downloading, starting, waitingFor("Ready"))
	if api.reads != 3 {
		t.Errorf("the node was read %d times, want 3: two that fail, and the one that finds it Ready", api.reads)
	}
}

func TestPreflightReadsTheNodeAHostCanBeAndChangesNothingOnIt(t *testing.T) {
	t.Parallel()
	h := aHost(t, "10.0.0.2")
	b := k3s.Through(nil, pinnedCluster(k3s.Cluster{Version: version}))
	got, err := b.Preflight(within(t, time.Minute), h, orchestrator.NodeRequest{Name: "node1", ControlPlane: true})
	if err != nil {
		t.Fatalf("Preflight: %v", err)
	}
	want := model.Node{
		Name: "node1", ControlPlane: true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.10"),
		Architecture: "amd64", MemoryMiB: 1966, GOGC: "25", GOMEMLIMIT: "491MiB",
	}
	if got != want {
		t.Errorf("Preflight:\n got %+v\nwant %+v", got, want)
	}
	if cmds := h.commands(); len(cmds) != 1 || h.left() != "" {
		t.Errorf("Preflight ran %q and left %q on the host, want the read of its facts alone", cmds, h.left())
	}

	largeCP := aHost(t, "10.0.0.2")
	largeCP.facts = hostFacts("x86_64", 8192, "eth0 192.0.2.10/32", "ens10 10.0.0.2/32") + "route=eth0\n"
	got, err = b.Preflight(within(t, time.Minute), largeCP, orchestrator.NodeRequest{Name: "node1", ControlPlane: true})
	if err != nil {
		t.Fatalf("Preflight of a large control plane: %v", err)
	}
	want = model.Node{
		Name: "node1", ControlPlane: true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.10"),
		Architecture: "amd64", MemoryMiB: 8192, GOGC: "25", GOMEMLIMIT: "1024MiB",
	}
	if got != want {
		t.Errorf("Preflight of a large control plane:\n got %+v\nwant %+v", got, want)
	}

	joining := aHost(t, "10.0.0.3")
	joining.facts = hostFacts("aarch64", 16000, "eth0 10.0.0.3/24") + "route=eth0\n"
	b = k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	got, err = b.Preflight(within(t, time.Minute), joining, orchestrator.NodeRequest{Name: "node2"})
	if err != nil {
		t.Fatalf("Preflight of a host that joins: %v", err)
	}
	want = model.Node{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "eth0", Architecture: "arm64", MemoryMiB: 16000, GOGC: "25", GOMEMLIMIT: "512MiB"}
	if got != want {
		t.Errorf("Preflight of a host that joins:\n got %+v\nwant %+v", got, want)
	}
	cmds := joining.commands()
	if len(cmds) != 2 || cmds[1] != "curl -sk --max-time 10 -o /dev/null https://10.0.0.2:6443/ping || {" || joining.left() != "" {
		t.Errorf("Preflight ran %q and left %q on the host that joins, want its facts read and the control plane reached at 10.0.0.2", cmds, joining.left())
	}
}

func TestPreflightSkipsClusterCIDROverlapAndAcceptsBoundaryAddresses(t *testing.T) {
	t.Parallel()
	b := k3s.Through(nil, theCluster())
	for _, tc := range []struct {
		name  string
		facts string
		want  netip.Addr
	}{
		{
			name:  "below pod CIDR boundary",
			facts: hostFacts("x86_64", 1966, "ens10 10.41.255.255/16"),
			want:  netip.MustParseAddr("10.41.255.255"),
		},
		{
			name:  "above service CIDR boundary",
			facts: hostFacts("x86_64", 1966, "ens10 10.44.0.0/16"),
			want:  netip.MustParseAddr("10.44.0.0"),
		},
		{
			name:  "skips off-route pod-CIDR address in favor of usable address",
			facts: hostFacts("x86_64", 1966, "eth0 10.0.0.3/24", "ens11 10.42.0.5/24") + "route=eth0\n",
			want:  netip.MustParseAddr("10.0.0.3"),
		},
		{
			name:  "skips off-route service-CIDR address in favor of usable address",
			facts: hostFacts("x86_64", 1966, "eth0 10.0.0.3/24", "ens11 10.43.0.5/24") + "route=eth0\n",
			want:  netip.MustParseAddr("10.0.0.3"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := aHost(t, tc.want.String())
			h.facts = tc.facts
			got, err := b.Preflight(within(t, time.Minute), h, orchestrator.NodeRequest{Name: "node1", ControlPlane: true})
			if err != nil {
				t.Fatalf("Preflight: %v", err)
			}
			if got.PrivateAddress != tc.want {
				t.Errorf("PrivateAddress = %s, want %s", got.PrivateAddress, tc.want)
			}
		})
	}
}

func apiOfVersion(t *testing.T, version string) orchestrator.Host {
	t.Helper()
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/version" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"gitVersion":%q}`, version)
	}))
	t.Cleanup(api.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw})
	config := clientcmdapi.NewConfig()
	config.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	config.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	config.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	config.CurrentContext = "x"
	text, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	return hostTo{&controlPlane{kubeconfig: string(text)}, api.Listener.Addr().String()}
}

func TestPreflightRefusesAHostThatCantBeTheNodeAskedFor(t *testing.T) {
	t.Parallel()
	facts := func(lines string) func(h *host) { return func(h *host) { h.facts = lines } }
	with := hostFacts("x86_64", 1966, "eth0 192.0.2.10/32", "ens10 10.0.0.3/32")
	for name, tc := range map[string]struct {
		host    func(h *host)
		want    orchestrator.NodeRequest
		cluster func(c *k3s.Cluster)
		cp      func(t *testing.T) orchestrator.Host
		err     string
		first   bool
	}{
		"a host with k3s":             {host: facts(with + "k3s=yes\n"), err: "it can't be a node: it has k3s, or k3s's files, already: run k3s-uninstall.sh or k3s-agent-uninstall.sh on it, and remove /etc/rancher/k3s"},
		"a host too small for a node": {host: facts(hostFacts("x86_64", 805, "ens10 10.0.0.3/32")), err: "it can't be a node: it has 805 MiB of memory, and a node needs at least 806 MiB"},
		"a host too small for a control plane": {
			host: facts(hostFacts("x86_64", 1205, "ens10 10.0.0.3/32")), want: orchestrator.NodeRequest{ControlPlane: true},
			err: "it can't be a control plane: it has 1205 MiB of memory, and a control plane needs at least 1206 MiB",
		},
		"another architecture, no systemd and no curl": {
			host: facts("arch=riscv64\nmem_kib=2013456\nhas=flock\nhas=ip\naddr=ens10 10.0.0.3/32\n"),
			err:  "it can't be a node: its architecture is riscv64, not amd64 or arm64; it doesn't run systemd; it has no curl command",
		},
		"facts that can't be read":            {host: func(h *host) { h.failAt = "facts" }, err: "exit 1: facts failed"},
		"a memory that is no number":          {host: facts("arch=x86_64\nmem_kib=lots\n"), err: `the host's memory: "lots"`},
		"a public private address":            {want: orchestrator.NodeRequest{PrivateAddress: netip.MustParseAddr("203.0.113.5")}, err: "203.0.113.5 isn't a private IPv4 address (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16)"},
		"a private address in the pod CIDR": {
			host: facts(hostFacts("x86_64", 1966, "ens10 10.42.0.1/24")),
			want: orchestrator.NodeRequest{PrivateAddress: netip.MustParseAddr("10.42.0.1")},
			err:  "10.42.0.1 overlaps the cluster's pod network (10.42.0.0/16); use a private address outside 10.42.0.0/16 and 10.43.0.0/16",
		},
		"a private address in the service CIDR": {
			host: facts(hostFacts("x86_64", 1966, "ens10 10.43.255.255/16")),
			want: orchestrator.NodeRequest{PrivateAddress: netip.MustParseAddr("10.43.255.255")},
			err:  "10.43.255.255 overlaps the cluster's service network (10.43.0.0/16); use a private address outside 10.42.0.0/16 and 10.43.0.0/16",
		},
		"only a pod-CIDR private address": {
			host: facts(hostFacts("x86_64", 1966, "ens10 10.42.0.0/16")),
			err:  "10.42.0.0 overlaps the cluster's pod network (10.42.0.0/16); use a private address outside 10.42.0.0/16 and 10.43.0.0/16",
		},
		"only a service-CIDR private address": {
			host: facts(hostFacts("x86_64", 1966, "ens10 10.43.0.0/16")),
			err:  "10.43.0.0 overlaps the cluster's service network (10.43.0.0/16); use a private address outside 10.42.0.0/16 and 10.43.0.0/16",
		},
		"only pod- and service-CIDR private addresses": {
			host: facts(hostFacts("x86_64", 1966, "ens10 10.42.1.5/24", "ens11 10.43.1.5/24")),
			err:  "10.42.1.5 overlaps the cluster's pod network (10.42.0.0/16); use a private address outside 10.42.0.0/16 and 10.43.0.0/16",
		},
		"two usable private addresses beside a pod-CIDR address": {
			host: facts(hostFacts("x86_64", 1966, "ens10 10.0.0.3/24", "ens11 10.1.0.3/24", "ens12 10.42.0.5/24")),
			err:  "the host has several private addresses, 10.0.0.3 on ens10, 10.1.0.3 on ens11; name the one its nodes share with --private-address",
		},
		"a private address the host lacks":    {want: orchestrator.NodeRequest{PrivateAddress: netip.MustParseAddr("10.9.9.9")}, err: "the host has no address 10.9.9.9"},
		"an interface with a tab in its name": {host: facts("arch=x86_64\nmem_kib=2013456\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\naddr=ens\t10 10.0.0.3/32\n"), err: `"ens\t10" is no name of a network interface`},
		"no private address":                  {host: facts(hostFacts("x86_64", 1966, "eth0 192.0.2.10/32")), err: "the host has no private IPv4 address (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16); attach it to a private network, or name its address with --private-address"},
		"several private addresses":           {host: facts(hostFacts("x86_64", 1966, "ens10 10.0.0.3/32", "ens11 10.1.0.3/32")), err: "the host has several private addresses, 10.0.0.3 on ens10, 10.1.0.3 on ens11; name the one its nodes share with --private-address"},
		"a host that doesn't reach the API":   {host: func(h *host) { h.failAt = "reach" }, err: "exit 1: reach failed"},
		"an invalid k3s version":              {cluster: func(c *k3s.Cluster) { c.Version = "v1.37.2;id" }, err: `k3s version "v1.37.2;id" is invalid`, first: true},
		"a cluster of another k3s version":    {cp: func(t *testing.T) orchestrator.Host { return apiOfVersion(t, "v1.36.0+k3s1") }, err: "the control plane runs k3s v1.36.0+k3s1, and the cluster is to run " + version},
		"a control plane that can't be read":  {cp: func(*testing.T) orchestrator.Host { return &controlPlane{} }, err: "reading the control plane's /etc/rancher/k3s/k3s.yaml: exit 1: cat: /etc/rancher/k3s/k3s.yaml: No such file or directory"},
		"a cluster without a control plane":   {cp: func(*testing.T) orchestrator.Host { return nil }, err: "the cluster has no control plane to reach it through"},
	} {
		t.Run(name, func(t *testing.T) {
			h := aHost(t, "10.0.0.3")
			if tc.host != nil {
				tc.host(h)
			}
			cluster := theCluster()
			if tc.cluster != nil {
				tc.cluster(&cluster)
			}
			var cp orchestrator.Host = aHost(t, "10.0.0.2")
			if tc.cp != nil {
				cp = tc.cp(t)
			}
			tc.want.Name = "node2"
			got, err := k3s.Through(cp, cluster).Preflight(within(t, time.Minute), h, tc.want)
			if err == nil || err.Error() != tc.err {
				t.Errorf("Preflight: %v\nwant %s", err, tc.err)
			}
			if got != (model.Node{}) {
				t.Errorf("Preflight refused and returned the node %+v", got)
			}
			if h.left() != "" || (tc.first && len(h.commands()) != 0) {
				t.Errorf("the refusal left %q on the host after the commands %q", h.left(), h.commands())
			}
			for _, cmd := range h.commands() {
				if !strings.HasPrefix(cmd, `echo "arch=`) && !strings.HasPrefix(cmd, "curl -sk --max-time 10") {
					t.Errorf("Preflight ran %q on the host", cmd)
				}
			}
		})
	}
}

func TestACallOfANodeOperationOnAnEndedContextFailsWithItsCauseAndRunsNothing(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	cancel(cause)
	h, cp := aHost(t, "10.0.0.3"), aHost(t, "10.0.0.2")
	b := k3s.Through(cp, theCluster())
	var steps told
	_, preflight := b.Preflight(ctx, h, orchestrator.NodeRequest{Name: "node2"})
	_, token := b.ConsoleToken(ctx)
	for method, err := range map[string]error{
		"Preflight":    preflight,
		"AddNode":      b.AddNode(ctx, h, model.Node{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, steps.step),
		"RemoveNode":   b.RemoveNode(ctx, "node2", h, orchestrator.RemoveOptions{}, steps.step),
		"Uninstall":    b.Uninstall(ctx, h, model.Node{Name: "node2"}),
		"RunConsole":   b.RunConsole(ctx, model.ConsoleSpec{Version: "v0.1.0", Image: "example.test/console:1"}, nil, func(orchestrator.Progress) {}),
		"ConsoleToken": token,
	} {
		if !errors.Is(err, cause) {
			t.Errorf("%s on an ended context: %v, want its cause", method, err)
		}
	}
	if len(h.commands())+len(cp.commands()) != 0 || len(steps.all()) != 0 {
		t.Errorf("the calls ran %q on the host and %q on the control plane, and told the steps %v", h.commands(), cp.commands(), steps.all())
	}
}

func TestAddNodeMakesAHostTheControlPlaneTheBackendThenReachesTheClusterThrough(t *testing.T) {
	name := unique("cp")
	h := aHost(t, "10.0.0.2")
	h.onInstall = func() { registers(t, name, "10.0.0.2", "192.0.2.10") }
	cluster := pinnedCluster(k3s.Cluster{Version: version, Email: "ops@example.com", Registry: "moostack.local", RegistryPort: 5000})
	b := k3s.Through(nil, cluster)
	if _, err := b.Nodes(within(t, time.Minute)); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Fatalf("Nodes before the cluster has a control plane: %v", err)
	}
	n, err := b.Preflight(within(t, time.Minute), h, orchestrator.NodeRequest{Name: name, ControlPlane: true})
	if err != nil {
		t.Fatal(err)
	}
	n.RegistryTLS = testRegistryTLS()
	var steps told
	if err := b.AddNode(within(t, time.Minute), h, n, steps.step); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	if want := []orchestrator.Step{orchestrator.Installing, orchestrator.Starting, orchestrator.WaitingForNode}; !slices.Equal(steps.all(), want) {
		t.Errorf("the steps were %v, want Installing, Starting, WaitingForNode", steps.all())
	}
	steps.mu.Lock()
	if len(steps.states) < 3 || !slices.Equal(steps.states[:2], []orchestrator.Progress{downloading, starting}) || steps.states[len(steps.states)-1] != waitingFor("Ready") || len(steps.early) > 0 {
		t.Errorf("the states told of a control plane were %+v, want the download and the start first and the node Ready last; told of a step not started: %+v", steps.states, steps.early)
	}
	steps.mu.Unlock()
	h.mu.Lock()
	config := h.files["/etc/rancher/k3s/config.yaml"]
	h.mu.Unlock()
	token := regexp.MustCompile(`(?m)^agent-token: (\S{20,})$`).FindStringSubmatch(config)
	if token == nil {
		t.Fatalf("the control plane's config has no token for nodes to join with:\n%s", config)
	}
	h.mu.Lock()
	if want := k3s.NodeFiles(n, cluster, n.PrivateAddress, token[1]); !maps.Equal(h.files, want) {
		t.Errorf("the host has the files\n%s\nwant\n%s", listed(h.files), listed(want))
	}
	h.mu.Unlock()
	var installs []string
	for _, cmd := range h.ran {
		if strings.Contains(cmd, "INSTALL_K3S_EXEC=") {
			installs = append(installs, cmd)
		}
	}
	scripts, _ := k3s.Scripts(cluster, n.Architecture, n.PrivateAddress)
	if len(installs) != 1 || installs[0] != scripts["install-control-plane"] || !h.k3s {
		t.Errorf("the installs run on the host were %q, want the control plane's once", installs)
	}
	if slices.ContainsFunc(h.commands(), func(cmd string) bool { return strings.HasPrefix(cmd, "systemctl start") }) {
		t.Error("k3s was started on the control plane beside its install")
	}

	nodes, err := b.Nodes(within(t, time.Minute))
	if err != nil || !slices.ContainsFunc(nodes, func(s model.NodeState) bool { return s.Name == name && s.Address == "10.0.0.2" }) {
		t.Errorf("Nodes through the new control plane: %v, %v, want %s among them", nodes, err, name)
	}
	joinName := unique("joins")
	joining := aHost(t, "10.0.0.3")
	joining.onStart = func() { registers(t, joinName, "10.0.0.3") }
	joined := model.Node{Name: joinName, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	if err := b.AddNode(within(t, time.Minute), joining, joined, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("AddNode of a node, by the backend that added the control plane: %v", err)
	}
	if want := k3s.NodeFiles(joined, cluster, n.PrivateAddress, joinToken); !maps.Equal(joining.files, want) {
		t.Errorf("the node that joins the new control plane has the files\n%s\nwant\n%s", listed(joining.files), listed(want))
	}
	other := aHost(t, "10.0.0.9")
	if err := b.AddNode(within(t, time.Minute), other, model.Node{Name: unique("cp"), ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.9"), RegistryTLS: testRegistryTLS()}, steps.step); err == nil || err.Error() != "the cluster has a control plane already" || other.left() != "" {
		t.Errorf("AddNode of a second control plane: %v, with %q on the host", err, other.left())
	}
}

func TestTwoControlPlanesGetTwoTokens(t *testing.T) {
	tokens := map[string]bool{}
	for range 2 {
		name := unique("cp")
		h := aHost(t, "10.0.0.2")
		h.onInstall = func() { registers(t, name, "10.0.0.2") }
		n := model.Node{Name: name, ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966}
		if err := k3s.Through(nil, pinnedCluster(k3s.Cluster{Version: version})).AddNode(within(t, time.Minute), h, n, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		tokens[h.files["/etc/rancher/k3s/config.yaml"]] = true
	}
	if len(tokens) != 2 {
		t.Error("two control planes have the same config, token included")
	}
}

func TestAddNodeJoinsAHostToTheControlPlane(t *testing.T) {
	name := unique("joins")
	cp, h := aHost(t, "10.0.0.2"), aHost(t, "10.0.0.3")
	h.onStart = func() { registers(t, name, "10.0.0.3", "192.0.2.10") }
	b := k3s.Through(cp, theCluster())
	n, err := b.Preflight(within(t, time.Minute), h, orchestrator.NodeRequest{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	n.RegistryTLS = testRegistryTLS()
	var steps told
	if err := b.AddNode(within(t, time.Minute), h, n, steps.step); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	if want := []orchestrator.Step{orchestrator.Installing, orchestrator.Starting, orchestrator.WaitingForNode}; !slices.Equal(steps.all(), want) {
		t.Errorf("the steps were %v, want Installing, Starting, WaitingForNode", steps.all())
	}
	if want := k3s.NodeFiles(n, theCluster(), netip.MustParseAddr("10.0.0.2"), joinToken); !maps.Equal(h.files, want) {
		t.Errorf("the host has the files\n%s\nwant\n%s", listed(h.files), listed(want))
	}
	scripts, _ := k3s.Scripts(theCluster(), "amd64", netip.MustParseAddr("10.0.0.2"))
	var ran []string
	for _, cmd := range h.ran {
		switch cmd {
		case scripts["install-node"]:
			ran = append(ran, "install")
		case scripts["start"]:
			ran = append(ran, "start")
		}
	}
	if !slices.Equal(ran, []string{"install", "start"}) || !h.k3s {
		t.Errorf("of the node's install and start the host ran %q, want the install, then the start", ran)
	}
	if !liveIssuerIsACME(t, "default") || !slices.Equal(liveAddressCertIPs(t), []string{"192.0.2.10"}) || len(cp.files) != 0 ||
		!slices.Equal(cp.commands(), []string{"cat /etc/rancher/k3s/k3s.yaml", "cat /var/lib/rancher/k3s/server/agent-token"}) {
		t.Errorf("the join of a node with a public address left on the control plane\n%s\nand ran %q there; cluster issuer ACME=%t, cert IPs=%q", listed(cp.files), cp.commands(), liveIssuerIsACME(t, "default"), liveAddressCertIPs(t))
	}
}

var (
	tlsStores     = schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "tlsstores"}
	ingressRoutes = schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "ingressroutes"}
)

func liveIssuer(t *testing.T, name string) *unstructured.Unstructured {
	t.Helper()
	o, err := objects.Resource(clusterIssuers).Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatalf("getting ClusterIssuer/%s: %v", name, err)
	}
	return o
}

func liveIssuerIsSelfSigned(t *testing.T) bool {
	t.Helper()
	iss := liveIssuer(t, "default")
	if iss == nil {
		return false
	}
	_, hasSelf, _ := unstructured.NestedFieldNoCopy(iss.Object, "spec", "selfSigned")
	_, hasACME, _ := unstructured.NestedFieldNoCopy(iss.Object, "spec", "acme")
	return hasSelf && !hasACME
}

func liveIssuerACME(t *testing.T, name string) map[string]any {
	t.Helper()
	iss := liveIssuer(t, name)
	if iss == nil {
		return nil
	}
	acme, found, _ := unstructured.NestedMap(iss.Object, "spec", "acme")
	if !found {
		return nil
	}
	return acme
}

func liveIssuerIsACME(t *testing.T, name string) bool {
	t.Helper()
	iss := liveIssuer(t, name)
	if iss == nil {
		return false
	}
	_, hasSelf, _ := unstructured.NestedFieldNoCopy(iss.Object, "spec", "selfSigned")
	acme, hasACME, _ := unstructured.NestedMap(iss.Object, "spec", "acme")
	return !hasSelf && hasACME && acme["server"] == "https://acme-v02.api.letsencrypt.org/directory"
}

func liveAddressObjects(t *testing.T) map[string]map[string]any {
	t.Helper()
	ctx := context.Background()
	out := map[string]map[string]any{}
	if o, err := objects.Resource(clusterIssuers).Get(ctx, "node-addresses", metav1.GetOptions{}); err == nil {
		spec, _, _ := unstructured.NestedMap(o.Object, "spec")
		out["ClusterIssuer"] = spec
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("getting ClusterIssuer/node-addresses: %v", err)
	}
	if o, err := objects.Resource(certificates).Namespace("moostack-system").Get(ctx, "node-addresses", metav1.GetOptions{}); err == nil {
		spec, _, _ := unstructured.NestedMap(o.Object, "spec")
		out["Certificate"] = spec
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("getting Certificate/node-addresses: %v", err)
	}
	if o, err := objects.Resource(tlsStores).Namespace("moostack-system").Get(ctx, "default", metav1.GetOptions{}); err == nil {
		spec, _, _ := unstructured.NestedMap(o.Object, "spec")
		out["TLSStore"] = spec
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("getting TLSStore/default: %v", err)
	}
	if o, err := objects.Resource(ingressRoutes).Namespace("moostack-system").Get(ctx, "node-addresses", metav1.GetOptions{}); err == nil {
		spec, _, _ := unstructured.NestedMap(o.Object, "spec")
		out["IngressRoute"] = spec
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("getting IngressRoute/node-addresses: %v", err)
	}
	return out
}

func liveAddressCertIPs(t *testing.T) []string {
	t.Helper()
	cert := liveAddressObjects(t)["Certificate"]
	if cert == nil {
		return nil
	}
	listed, _ := cert["ipAddresses"].([]any)
	var out []string
	for _, a := range listed {
		out = append(out, a.(string))
	}
	return out
}

func addressObjectsMap(t *testing.T, objs []*unstructured.Unstructured) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	for _, o := range objs {
		kind := o.GetKind()
		if _, twice := out[kind]; twice {
			t.Fatalf("the objects of the nodes' addresses hold two of the kind %s", kind)
		}
		spec, _, _ := unstructured.NestedMap(o.Object, "spec")
		out[kind] = spec
	}
	return out
}

func namedInObjects(t *testing.T, objs []*unstructured.Unstructured) []string {
	t.Helper()
	var out []string
	listed, _ := addressObjectsMap(t, objs)["Certificate"]["ipAddresses"].([]any)
	for _, a := range listed {
		out = append(out, a.(string))
	}
	return out
}

func joins(t *testing.T, b *k3s.Backend) string {
	t.Helper()
	name := unique("private")
	h := aHost(t, "10.0.0.3")
	h.onStart = func() { registers(t, name, "10.0.0.3") }
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	if err := b.AddNode(within(t, time.Minute), h, n, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	return name
}

func withPublicAddress(t *testing.T) string {
	t.Helper()
	name := unique("public")
	registers(t, name, "10.0.9.8", "192.0.2.20")
	err := retry(within(t, time.Minute), func() error {
		node, err := admin.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if len(node.Status.Addresses) != 2 {
			return fmt.Errorf("%s has the addresses %v", name, node.Status.Addresses)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return name
}

func TestANodeWithoutAPublicAddressJoinsAndTheIssuerIsAsTheClustersNodesHaveIt(t *testing.T) {
	cp := aHost(t, "10.0.0.2")
	b := k3s.Through(cp, theCluster())
	joins(t, b)
	if !liveIssuerIsSelfSigned(t) || len(liveAddressObjects(t)) != 0 {
		t.Errorf("with no public address in the cluster, issuer=%v addressObjects=%v, want self-signed issuer and no node-addresses objects", liveIssuer(t, "default"), liveAddressObjects(t))
	}
	withPublicAddress(t)
	joins(t, b)
	if !liveIssuerIsACME(t, "default") || !slices.Equal(liveAddressCertIPs(t), []string{"192.0.2.20"}) {
		t.Errorf("with a public address in the cluster, issuer=%v certIPs=%q, want Let's Encrypt issuer and certificate for 192.0.2.20", liveIssuer(t, "default"), liveAddressCertIPs(t))
	}
}

func TestTheIssuerOfAJoinSaysTheClustersEmailServerAndAuthority(t *testing.T) {
	cp := aHost(t, "10.0.0.2")
	cluster := theCluster()
	cluster.Email, cluster.ACMEServer, cluster.ACMECA = "ops@example.com", "https://192.0.2.2:14000/dir", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
	withPublicAddress(t)
	joins(t, k3s.Through(cp, cluster))
	const wantCA = "LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCkFBQUEKLS0tLS1FTkQgQ0VSVElGSUNBVEUtLS0tLQo="
	defaultACME := liveIssuerACME(t, "default")
	if defaultACME["server"] != "https://192.0.2.2:14000/dir" || defaultACME["caBundle"] != wantCA || defaultACME["email"] != "ops@example.com" {
		t.Errorf("default ClusterIssuer ACME = %v, want server/caBundle/email", defaultACME)
	}
	addrACME := liveIssuerACME(t, "node-addresses")
	if addrACME["server"] != "https://192.0.2.2:14000/dir" || addrACME["caBundle"] != wantCA || addrACME["email"] != "ops@example.com" || addrACME["profile"] != "shortlived" {
		t.Errorf("node-addresses ClusterIssuer ACME = %v, want server/caBundle/email/shortlived", addrACME)
	}
}

func TestAJoinUndoneAfterItsIssuerLandedLeavesTheIssuerOfTheNodesLeft(t *testing.T) {
	name := unique("landed")
	var failedOnce atomic.Bool
	tr, err := rest.TransportFor(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	adminURL, err := url.Parse(adminConfig.Host)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/certificates") && (r.Method == http.MethodPost || r.Method == http.MethodPatch) && failedOnce.CompareAndSwap(false, true) {
			hj, ok := w.(http.Hijacker)
			if ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					conn.Close()
					return
				}
			}
			http.Error(w, "connection lost", http.StatusInternalServerError)
			return
		}
		outReq := r.Clone(r.Context())
		outReq.RequestURI = ""
		outReq.Header.Del("Authorization")
		outReq.URL.Scheme = adminURL.Scheme
		outReq.URL.Host = adminURL.Host
		resp, err := tr.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}))
	defer proxy.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: proxy.Certificate().Raw})
	kc := clientcmdapi.NewConfig()
	kc.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	kc.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	kc.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	kc.CurrentContext = "x"
	kcText, err := clientcmd.Write(*kc)
	if err != nil {
		t.Fatal(err)
	}
	cp := apiHost{aHost(t, "10.0.0.2"), string(kcText), proxy.Listener.Addr().String()}
	h := aHost(t, "10.0.0.3")
	h.onStart = func() { registers(t, name, "10.0.0.3", "192.0.2.10") }
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), PublicAddress: netip.MustParseAddr("192.0.2.10"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	err = k3s.Through(cp, theCluster()).AddNode(within(t, time.Minute), h, n, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), "applying the certificate of the nodes' addresses: ") {
		t.Errorf("AddNode: %v, want certificate apply failure", err)
	}
	if h.left() != "" || hasNode(t, name) || !liveIssuerIsSelfSigned(t) || len(liveAddressObjects(t)) != 0 {
		t.Errorf("the undone join left %q on the host, node=%t, issuerSelfSigned=%t, addressObjs=%v; want clean rollback to self-signed issuer", h.left(), hasNode(t, name), liveIssuerIsSelfSigned(t), liveAddressObjects(t))
	}
}

func TestTheIssuerAndTheCertificateFollowTheNodesThroughJoinsAndRemovals(t *testing.T) {
	cp := aHost(t, "10.0.0.2")
	b := k3s.Through(cp, theCluster())
	rng := rand.New(rand.NewPCG(12, 7))
	public := map[string]string{}
	var names []string
	most, mostPublic := 0, 0
	var lastPublicSecond int64
	for step := range 24 {
		did := ""
		if len(names) == 0 || len(names) < 4 && rng.IntN(3) != 0 {
			name := unique("seq")
			h := aHost(t, "10.0.0.3")
			n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
			address := ""
			if rng.IntN(2) == 0 {
				if lastPublicSecond > 0 {
					if wait := time.Until(time.Unix(lastPublicSecond+1, 20*int64(time.Millisecond))); wait > 0 {
						time.Sleep(wait)
					}
				}
				address = fmt.Sprintf("192.0.2.%d", 30+step)
				n.PublicAddress = netip.MustParseAddr(address)
				h.onStart = func() { registers(t, name, "10.0.0.3", address) }
			} else {
				h.onStart = func() { registers(t, name, "10.0.0.3") }
			}
			if err := b.AddNode(within(t, time.Minute), h, n, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("step %d, AddNode: %v", step, err)
			}
			var created int64
			err := retry(within(t, time.Minute), func() error {
				node, err := admin.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
				if err == nil && (len(node.Status.Addresses) == 2) != n.PublicAddress.IsValid() {
					err = fmt.Errorf("%s has the addresses %v", name, node.Status.Addresses)
				}
				if err == nil {
					created = node.CreationTimestamp.Unix()
				}
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			if n.PublicAddress.IsValid() {
				lastPublicSecond = created
			}
			names, public[name] = append(names, name), address
			did = fmt.Sprintf("a node joined, with the public address %q", address)
		} else {
			i := rng.IntN(len(names))
			name := names[i]
			if err := b.RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("step %d, RemoveNode: %v", step, err)
			}
			did = fmt.Sprintf("a node was removed, which had the public address %q", public[name])
			names = slices.Delete(names, i, i+1)
			delete(public, name)
		}
		wantACME := false
		var addresses []string
		for _, name := range names {
			if public[name] != "" {
				wantACME = true
				addresses = append(addresses, public[name])
			}
		}
		most, mostPublic = max(most, len(names)), max(mostPublic, len(addresses))
		if wantACME {
			if !liveIssuerIsACME(t, "default") {
				t.Fatalf("step %d: %s; want ACME issuer, got %v", step, did, liveIssuer(t, "default"))
			}
		} else {
			if !liveIssuerIsSelfSigned(t) || len(liveAddressObjects(t)) != 0 {
				t.Fatalf("step %d: %s; want self-signed issuer and pruned address objects, got issuer=%v objs=%v", step, did, liveIssuer(t, "default"), liveAddressObjects(t))
			}
		}
		if got := liveAddressCertIPs(t); !slices.Equal(got, addresses) {
			t.Fatalf("step %d: %s; the certificate names %q, want the public addresses of the nodes left in the order they joined, %q", step, did, got, addresses)
		}
	}
	if most < 3 || mostPublic < 2 {
		t.Errorf("the steps drawn had at most %d nodes at once, %d of them with a public address; want 3 and 2", most, mostPublic)
	}
}

func TestTheCertificateNamesTheControlPlanesAddressFirst(t *testing.T) {
	other := withPublicAddress(t)
	if wait := time.Until(time.Unix(time.Now().Unix()+1, 20*int64(time.Millisecond))); wait > 0 {
		time.Sleep(wait)
	}
	first := unique("control-plane")
	registers(t, first, "10.0.9.6", "192.0.2.21")
	patch := `{"metadata":{"labels":{"node-role.kubernetes.io/control-plane":"true"}}}`
	if _, err := admin.CoreV1().Nodes().Patch(context.Background(), first, types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	err := retry(within(t, time.Minute), func() error {
		node, err := admin.CoreV1().Nodes().Get(context.Background(), first, metav1.GetOptions{})
		if err == nil && len(node.Status.Addresses) != 2 {
			err = fmt.Errorf("%s has the addresses %v", first, node.Status.Addresses)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	cp := aHost(t, "10.0.0.2")
	b := k3s.Through(cp, theCluster())
	joins(t, b)
	if got, want := liveAddressCertIPs(t), []string{"192.0.2.21", "192.0.2.20"}; !slices.Equal(got, want) {
		t.Errorf("the certificate names %q, want the control plane's address before that of a node that joined before it, %q", got, want)
	}
	route, _ := liveAddressObjects(t)["IngressRoute"]["routes"].([]any)
	if len(route) != 1 || route[0].(map[string]any)["match"] != "(Host(`192.0.2.20`)) && (Path(`/console`) || PathPrefix(`/console/`) || PathPrefix(`/api/v1/`))" {
		t.Errorf("the console's route on the other nodes' addresses is %v, want one on 192.0.2.20", route)
	}
	if err := b.RemoveNode(within(t, time.Minute), other, nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	objs := liveAddressObjects(t)
	if _, routed := objs["IngressRoute"]; routed || !slices.Equal(liveAddressCertIPs(t), []string{"192.0.2.21"}) {
		t.Errorf("with the other node removed the cluster has %v, want a certificate for 192.0.2.21 and no route", objs)
	}
}

func TestANodeThatSaysAnAddressThatIsNoPublicOneAddsNothingToWhatIsWritten(t *testing.T) {
	registers(t, unique("zone"), "10.0.9.5", "fe80::1%x`)\n---\napiVersion: v1\nkind: Secret\nmetadata: {name: added, namespace: kube-system}\n---\na: (`")
	registers(t, unique("inside"), "10.0.9.4", "10.0.9.4")
	withPublicAddress(t)
	cp := aHost(t, "10.0.0.2")
	joins(t, k3s.Through(cp, theCluster()))
	objs := liveAddressObjects(t)
	route, _ := objs["IngressRoute"]["routes"].([]any)
	if kinds := slices.Sorted(maps.Keys(objs)); !slices.Equal(kinds, []string{"Certificate", "ClusterIssuer", "IngressRoute", "TLSStore"}) || !slices.Equal(liveAddressCertIPs(t), []string{"192.0.2.20"}) ||
		len(route) != 1 || route[0].(map[string]any)["match"] != "(Host(`192.0.2.20`)) && (Path(`/console`) || PathPrefix(`/console/`) || PathPrefix(`/api/v1/`))" {
		t.Errorf("with non-public addresses, live address objects = %v, want only 192.0.2.20", objs)
	}
}

func TestTheObjectsOfTheNodesAddressesAreTheGoldenOnes(t *testing.T) {
	t.Parallel()
	address := func(i int) netip.Addr { return netip.AddrFrom4([4]byte{192, 0, 2, byte(10 + i)}) }
	several := func(n int) []netip.Addr {
		var out []netip.Addr
		for i := range n {
			out = append(out, address(1+i))
		}
		return out
	}
	own := k3s.Cluster{Email: "ops@example.com", ACMEServer: "https://192.0.2.2:14000/dir", ACMECA: "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"}
	for name, tc := range map[string]struct {
		cluster      k3s.Cluster
		controlPlane netip.Addr
		others       []netip.Addr
	}{
		"one-node":                 {k3s.Cluster{}, address(0), nil},
		"three-nodes":              {k3s.Cluster{}, address(0), several(2)},
		"26-nodes":                 {k3s.Cluster{}, address(0), several(25)},
		"a-private-control-plane":  {k3s.Cluster{}, netip.Addr{}, several(2)},
		"an-acme-server-and-email": {own, address(0), several(1)},
	} {
		golden(t, "addresses."+name+".golden.yaml", marshalGoldenYAML(t, k3s.AddressObjects(tc.cluster, tc.controlPlane, tc.others)...))
	}
	if got := k3s.AddressObjects(own, netip.Addr{}, nil); len(got) != 0 {
		t.Errorf("a cluster without a public address has %d node-addresses objects, want 0", len(got))
	}
	others := []netip.Addr{netip.MustParseAddr("10.0.0.3"), netip.MustParseAddr("fe80::1%x`)\n---\nkind: Secret"), netip.MustParseAddr("2001:db8::1"), address(1)}
	got := marshalGoldenYAML(t, k3s.AddressObjects(k3s.Cluster{}, netip.MustParseAddr("10.0.0.2"), others)...)
	want := marshalGoldenYAML(t, k3s.AddressObjects(k3s.Cluster{}, netip.Addr{}, []netip.Addr{address(1)})...)
	if got != want {
		t.Errorf("with addresses that aren't public IPv4 ones among its nodes', a cluster has\n%s\nwant what it has for the public one alone:\n%s", got, want)
	}
}

func TestTheCertificateNamesTheControlPlaneFirstAndAtMost25OfTheNodesAddresses(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(5, 6))
	for range 300 {
		var controlPlane netip.Addr
		if rng.IntN(4) != 0 {
			controlPlane = netip.AddrFrom4([4]byte{198, 51, 100, 1})
		}
		var others []netip.Addr
		var want []string
		if controlPlane.IsValid() {
			want = append(want, controlPlane.String())
		}
		for i := range rng.IntN(40) {
			a := netip.AddrFrom4([4]byte{203, 0, 113, byte(1 + i)})
			others = append(others, a)
			want = append(want, a.String())
		}
		rng.Shuffle(len(others), func(i, j int) { others[i], others[j] = others[j], others[i] })
		for i, a := range others {
			want[len(want)-len(others)+i] = a.String()
		}
		objs := k3s.AddressObjects(k3s.Cluster{}, controlPlane, others)
		if len(want) == 0 {
			if len(objs) != 0 {
				t.Fatalf("a cluster without a public address has %d objects", len(objs))
			}
			continue
		}
		if got := namedInObjects(t, objs); !slices.Equal(got, want[:min(len(want), 25)]) {
			t.Fatalf("the certificate of the control plane %v and the others %v names %q, want %q", controlPlane, others, got, want[:min(len(want), 25)])
		}
		byKind := addressObjectsMap(t, objs)
		if byKind["TLSStore"]["defaultCertificate"].(map[string]any)["secretName"] != byKind["Certificate"]["secretName"] || byKind["Certificate"]["renewBefore"] != nil {
			t.Fatalf("the default certificate isn't the certificate's secret, or the certificate sets when it is renewed")
		}
		if acme := byKind["ClusterIssuer"]["acme"].(map[string]any); acme["profile"] != "shortlived" || acme["privateKeySecretRef"].(map[string]any)["name"] != "acme-account-node-addresses" {
			t.Fatalf("the issuer of the addresses' certificate is %v, want the shortlived profile and an account of its own", acme)
		}
		routes, _ := byKind["IngressRoute"]["routes"].([]any)
		if (len(routes) == 1) != (len(others) > 0) {
			t.Fatalf("with the other nodes' addresses %v the console has the routes %v", others, routes)
		}
		for _, a := range others {
			if !strings.Contains(routes[0].(map[string]any)["match"].(string), "Host(`"+a.String()+"`)") {
				t.Fatalf("the console's route %v isn't on %v", routes[0], a)
			}
		}
	}
}

func denyIssuerApplies(t *testing.T) func() {
	t.Helper()
	ctx := context.Background()
	name := unique("deny-issuers")
	pol := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: ptr.To(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
					RuleWithOperations: admissionregistrationv1.RuleWithOperations{
						Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
						Rule: admissionregistrationv1.Rule{
							APIGroups:   []string{"cert-manager.io"},
							APIVersions: []string{"*"},
							Resources:   []string{"clusterissuers"},
						},
					},
				}},
			},
			Validations: []admissionregistrationv1.Validation{{
				Expression: "false",
				Message:    "issuer writes blocked by test",
			}},
		},
	}
	bind := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
	probe := func() *unstructured.Unstructured {
		o := theIssuer()
		o.SetName(name)
		return o
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			_ = admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Delete(context.Background(), name, metav1.DeleteOptions{})
			_ = admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Delete(context.Background(), name, metav1.DeleteOptions{})
			waitCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			_ = retry(waitCtx, func() error {
				_, err := objects.Resource(clusterIssuers).Create(waitCtx, probe(), metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
				return err
			})
		})
	}
	t.Cleanup(release)
	if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, pol, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating VAP: %v", err)
	}
	if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, bind, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating VAPB: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := retry(waitCtx, func() error {
		_, err := objects.Resource(clusterIssuers).Create(waitCtx, probe(), metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		if err != nil && strings.Contains(err.Error(), "issuer writes blocked by test") {
			return nil
		}
		return fmt.Errorf("VAP not enforced yet: %v", err)
	}); err != nil {
		t.Fatalf("waiting for VAP enforcement: %v", err)
	}
	return release
}

func TestAJoinWhoseIssuerCantBeWrittenLeavesNothingOnTheHostOrInTheCluster(t *testing.T) {
	release := denyIssuerApplies(t)
	defer release()
	name := unique("unwritten")
	cp, h := aHost(t, "10.0.0.2"), aHost(t, "10.0.0.3")
	h.onStart = func() { registers(t, name, "10.0.0.3") }
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	var steps told
	err := k3s.Through(cp, theCluster()).AddNode(within(t, time.Minute), h, n, steps.step)
	if err == nil || !strings.Contains(err.Error(), "issuer writes blocked by test") {
		t.Errorf("AddNode with issuer admission failure: %v, want issuer writes blocked by test", err)
	}
	if all := steps.all(); h.left() != "" || hasNode(t, name) || len(all) == 0 || all[len(all)-1] != orchestrator.Uninstalling {
		t.Errorf("after failure the host has %q, the node is in the cluster: %t, and the steps were %v", h.left(), hasNode(t, name), all)
	}
	if len(steps.states) == 0 || steps.states[len(steps.states)-1] != waitingFor("Ready") {
		t.Errorf("the states told of a join that failed once its node was Ready were %+v, want the node Ready last", steps.states)
	}
}

func TestRemoveNodeWritesTheIssuerAsTheNodesLeftHaveIt(t *testing.T) {
	cp := aHost(t, "10.0.0.2")
	b := k3s.Through(cp, theCluster())
	remove := func(name string) {
		t.Helper()
		if err := b.RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("RemoveNode: %v", err)
		}
	}
	registers(t, unique("private"), "10.0.9.7")
	first, second := withPublicAddress(t), withPublicAddress(t)
	remove(first)
	if !liveIssuerIsACME(t, "default") || !slices.Equal(liveAddressCertIPs(t), []string{"192.0.2.20"}) {
		t.Errorf("with a public address left in the cluster, issuer=%v certIPs=%q, want ACME issuer and 192.0.2.20", liveIssuer(t, "default"), liveAddressCertIPs(t))
	}
	remove(second)
	if !liveIssuerIsSelfSigned(t) || len(liveAddressObjects(t)) != 0 {
		t.Errorf("with no public address left in the cluster, issuer=%v addressObjs=%v, want self-signed issuer and no node-addresses objects", liveIssuer(t, "default"), liveAddressObjects(t))
	}
}

func TestARemovalWhoseIssuerCantBeWrittenKeepsTheNodeAndFinishesWhenRunAgain(t *testing.T) {
	cp := aHost(t, "10.0.0.2")
	b := k3s.Through(cp, theCluster())
	name := withPublicAddress(t)
	h := installed(t)
	release := denyIssuerApplies(t)
	var steps told
	err := b.RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, steps.step)
	if err == nil || !strings.Contains(err.Error(), "issuer writes blocked by test") {
		t.Errorf("RemoveNode: %v, want issuer writes blocked by test", err)
	}
	if !hasNode(t, name) || !slices.Equal(steps.all(), []orchestrator.Step{orchestrator.Draining, orchestrator.Uninstalling}) {
		t.Errorf("after failure the node is in the cluster: %t, after the steps %v, want it there after Draining and Uninstalling", hasNode(t, name), steps.all())
	}
	release()
	if err := b.RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, steps.step); err != nil || hasNode(t, name) || !liveIssuerIsSelfSigned(t) || len(liveAddressObjects(t)) != 0 {
		t.Errorf("RemoveNode again: %v, node=%t, issuerSelfSigned=%t, addressObjs=%v", err, hasNode(t, name), liveIssuerIsSelfSigned(t), liveAddressObjects(t))
	}
}

func TestTheIssuerIsWrittenBeforeTheNodeIsDeleted(t *testing.T) {
	cp := aHost(t, "10.0.0.2")
	name := withPublicAddress(t)
	var selfSignedAtDelete bool
	err := k3s.Through(cp, theCluster()).RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) {
		if p.Step == orchestrator.Deleting {
			selfSignedAtDelete = liveIssuerIsSelfSigned(t)
		}
	})
	if err != nil || !selfSignedAtDelete {
		t.Errorf("RemoveNode: %v; selfSigned at Deleting=%t, want true", err, selfSignedAtDelete)
	}
}

func TestAddNodeReturnsOnceTheNodeIsReadyAtItsPrivateAddress(t *testing.T) {
	name := unique("elsewhere")
	h := aHost(t, "10.0.0.3")
	h.onStart = func() { registers(t, name, "10.0.0.99") }
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	var steps told
	err := b.AddNode(within(t, 5*time.Second), h, n, steps.step)
	if err == nil || !strings.HasPrefix(err.Error(), name+" isn't Ready at 10.0.0.3 after 10m0s\n") || !strings.Contains(err.Error(), "\nnode "+name+" at 10.0.0.99: ready\n") {
		t.Errorf("AddNode of a node that is Ready at another address: %v\nwant that it isn't Ready at 10.0.0.3, and the cluster's nodes", err)
	}
	if last := steps.states[len(steps.states)-1]; last != waitingFor("Ready, not at its addresses yet") {
		t.Errorf("the last state told of a node that is Ready at another address was %+v, want that it isn't at its addresses", last)
	}
	if h.left() != "" || hasNode(t, name) {
		t.Errorf("the failed join left %q on the host, and the node in the cluster: %t", h.left(), hasNode(t, name))
	}
}

func TestAddNodeReturnsOnceTheClusterSaysTheNodesPublicAddress(t *testing.T) {
	name := unique("unsaid")
	h := aHost(t, "10.0.0.3")
	h.onStart = func() { registers(t, name, "10.0.0.3") }
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), PublicAddress: netip.MustParseAddr("192.0.2.10"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	err := b.AddNode(within(t, 5*time.Second), h, n, func(orchestrator.Progress) {})
	other := withPublicAddress(t)
	if err == nil || !strings.HasPrefix(err.Error(), name+" isn't Ready at 10.0.0.3 after 10m0s, with the public address 192.0.2.10\n") ||
		!strings.Contains(err.Error(), "\nnode "+name+" at 10.0.0.3: ready\n") {
		t.Errorf("AddNode of a node whose public address the cluster doesn't say: %v\nwant that it isn't Ready with it, and the node listed at its private address alone", err)
	}
	h2 := aHost(t, "10.0.0.3")
	err = b.AddNode(within(t, 5*time.Second), h2, model.Node{Name: unique("unsaid"), PrivateAddress: netip.MustParseAddr("10.0.0.3"), PublicAddress: netip.MustParseAddr("192.0.2.10"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "\nnode "+other+" at 10.0.9.8 and 192.0.2.20: ready\n") {
		t.Errorf("AddNode of a node that never registers, beside a node with a public address: %v\nwant that node listed with both its addresses", err)
	}
	if h.left() != "" || hasNode(t, name) {
		t.Errorf("the failed join left %q on the host, and the node in the cluster: %t", h.left(), hasNode(t, name))
	}
}

func TestAStartThatHangsEndsOnceTheNodeIsReady(t *testing.T) {
	name := unique("hangs")
	h := aHost(t, "10.0.0.3")
	h.hangs = true
	h.onInstall = func() { registers(t, name, "10.0.0.3") }
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	if err := b.AddNode(within(t, time.Minute), h, n, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("AddNode of a node that is Ready while its start still waits: %v", err)
	}
}

func TestAnAddNodeThatFailsAtAnyStepLeavesNothingOnTheHostOrInTheCluster(t *testing.T) {
	type failure struct {
		controlPlane bool
		at           string
		never        bool
		err          string
	}
	var cases []failure
	for i := range 7 {
		cases = append(cases, failure{at: fmt.Sprintf("write %d", i+1), err: "writing "})
	}
	for i := range 6 {
		cases = append(cases, failure{controlPlane: true, at: fmt.Sprintf("write %d", i+1), err: "writing "})
	}
	cases = append(cases,
		failure{at: "mkdir", err: "writing /etc/rancher/k3s/config.yaml: exit 1: mkdir failed"},
		failure{at: "install", err: "installing k3s: exit 1: install failed"},
		failure{controlPlane: true, at: "install", err: "installing k3s: exit 1: install failed"},
		failure{at: "start", err: "starting k3s: exit 1: start failed"},
		failure{never: true, err: " isn't Ready at 10.0.0.3 after 10m0s"},
		failure{controlPlane: true, never: true, err: " isn't Ready at 10.0.0.3 after 10m0s"},
	)
	for _, tc := range cases {
		t.Run(fmt.Sprintf("control plane %t, %s, never ready %t", tc.controlPlane, tc.at, tc.never), func(t *testing.T) {
			name := unique("fails")
			h := aHost(t, "10.0.0.3")
			h.failAt = tc.at
			if !tc.never {
				h.onStart = func() { registers(t, name, "10.0.0.3") }
			}
			var cp orchestrator.Host
			cluster := pinnedCluster(k3s.Cluster{Version: version})
			if !tc.controlPlane {
				cp, cluster = aHost(t, "10.0.0.2"), theCluster()
				if tc.at == "start" {
					h.onInstall = func() { registers(t, name, "10.0.0.99") }
				}
			}
			b := k3s.Through(cp, cluster)
			n := model.Node{Name: name, ControlPlane: tc.controlPlane, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, GOMEMLIMIT: "196MiB", RegistryTLS: testRegistryTLS()}
			var steps told
			d := time.Minute
			if tc.never {
				d = 4 * time.Second
			}
			err := b.AddNode(within(t, d), h, n, steps.step)
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Fatalf("AddNode: %v, want an error with %q", err, tc.err)
			}
			if h.left() != "" {
				t.Errorf("the host still has %s", h.left())
			}
			if hasNode(t, name) {
				t.Error("the cluster still has the node")
			}
			if all := steps.all(); len(all) == 0 || all[len(all)-1] != orchestrator.Uninstalling {
				t.Errorf("the steps were %v, want Uninstalling last", all)
			}
			if all := steps.all(); tc.at != "start" && !tc.never && !slices.Equal(all, []orchestrator.Step{orchestrator.Installing, orchestrator.Uninstalling}) {
				t.Errorf("the steps of a write or an install that failed were %v, want Installing, Uninstalling", all)
			}
			if strings.HasPrefix(tc.at, "write") || tc.at == "mkdir" {
				steps.said(t)
			}
			if tc.controlPlane {
				if _, err := b.Nodes(within(t, time.Minute)); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
					t.Errorf("Nodes after a control plane's failed install: %v, want no control plane to reach the cluster through", err)
				}
			}
		})
	}
}

func TestAnAddNodeWhoseContextEndsUninstallsAllTheSameAndFailsWithTheCause(t *testing.T) {
	name := unique("cut")
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	h := aHost(t, "10.0.0.3")
	h.onInstall = func() { cancel(cause) }
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	var steps told
	if err := b.AddNode(ctx, h, n, steps.step); err == nil || err.Error() != cause.Error() {
		t.Errorf("AddNode: %v, want the context's cause alone", err)
	}
	if h.left() != "" || !slices.Contains(steps.all(), orchestrator.Uninstalling) {
		t.Errorf("the host still has %q after the steps %v", h.left(), steps.all())
	}
}

func TestAnUndoThatFailsIsInTheErrorBesideWhatFailedFirst(t *testing.T) {
	h := aHost(t, "10.0.0.3")
	h.failAt = "install"
	bad := &failingHost{host: h, at: "uninstall.sh"}
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	name := unique("stuck")
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	err := b.AddNode(within(t, time.Minute), bad, n, func(orchestrator.Progress) {})
	want := "installing k3s: exit 1: install failed\nuninstalling from " + name + ": exit 3: k3s-agent-uninstall.sh failed"
	if err == nil || err.Error() != want {
		t.Errorf("AddNode: %v\nwant %s", err, want)
	}
}

type failingHost struct {
	*host
	at string
}

func (f *failingHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	if strings.Contains(cmd, f.at) {
		return "", errors.New("exit 3: k3s-agent-uninstall.sh failed")
	}
	return f.host.Run(ctx, cmd, stdin)
}

func TestANameANodeCantHaveIsRefusedBeforeAnythingRunsAndIsInNoCommand(t *testing.T) {
	for _, name := range []string{
		"x'; touch /tmp/pwned; '", `$(reboot)`, "`id`", "a b", "a\nrm -rf /", "\nnode1", "node1\t", `"; halt; "`, "node;halt", "-rf", "a|b", "a&b", "${HOME}", "~root", "*", "node1 # x", `a\b`, "Node1", "", strings.Repeat("a", 254),
	} {
		cp, h := aHost(t, "10.0.0.2"), aHost(t, "10.0.0.3")
		b := k3s.Through(cp, theCluster())
		_, err := b.Preflight(within(t, time.Minute), h, orchestrator.NodeRequest{Name: name})
		if err == nil || !strings.HasPrefix(err.Error(), fmt.Sprintf("a node can't be called %q: ", name)) {
			t.Errorf("%q: Preflight: %v, want a refusal of the name", name, err)
		}
		var steps told
		n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", MemoryMiB: 1966}
		if err := b.AddNode(within(t, time.Minute), h, n, steps.step); err == nil || !strings.HasPrefix(err.Error(), fmt.Sprintf("a node can't be called %q: ", name)) {
			t.Errorf("%q: AddNode: %v, want a refusal of the name", name, err)
		}
		if len(h.commands())+len(cp.commands()) != 0 || h.left() != "" || len(steps.all()) != 0 {
			t.Errorf("%q: the refusals ran %q on the host and %q on the control plane, after the steps %v", name, h.commands(), cp.commands(), steps.all())
		}
		b.Uninstall(within(t, time.Minute), h, n)
		b.RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {})
		for _, on := range []*host{cp, h} {
			for _, cmd := range on.ran {
				if name != "" && strings.Contains(cmd, name) {
					t.Errorf("%q is in a command run on a host:\n%s", name, cmd)
				}
			}
		}
	}
	h := aHost(t, "10.0.0.3")
	n := model.Node{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10\nserver: https://evil", MemoryMiB: 1966}
	if err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).AddNode(within(t, time.Minute), h, n, func(orchestrator.Progress) {}); err == nil || err.Error() != `"ens10\nserver: https://evil" is no name of a network interface` || len(h.commands()) != 0 {
		t.Errorf("AddNode on an interface with a line break in its name: %v, after %q on the host", err, h.commands())
	}
}

func TestUninstallRunsTheRolesUninstallAndFailsAsItDoes(t *testing.T) {
	t.Parallel()
	scripts, _ := k3s.Scripts(theCluster(), "amd64", netip.MustParseAddr("10.0.0.2"))
	b := k3s.Through(nil, pinnedCluster(k3s.Cluster{Version: version}))
	for name, controlPlane := range map[string]bool{"uninstall-control-plane": true, "uninstall-node": false} {
		h := aHost(t, "10.0.0.3")
		h.k3s = true
		maps.Copy(h.files, k3s.NodeFiles(model.Node{Name: "n", ControlPlane: controlPlane, PrivateAddress: netip.MustParseAddr("10.0.0.3")}, theCluster(), netip.MustParseAddr("10.0.0.2"), "t"))
		if err := b.Uninstall(within(t, time.Minute), h, model.Node{Name: "n", ControlPlane: controlPlane}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if len(h.ran) != 1 || h.ran[0] != scripts[name] || h.left() != "" {
			t.Errorf("%s: the host ran %q and still has %q", name, h.ran, h.left())
		}
		h.failAt = "uninstall"
		if err := b.Uninstall(within(t, time.Minute), h, model.Node{Name: "n", ControlPlane: controlPlane}); err == nil || err.Error() != "exit 1: uninstall failed" {
			t.Errorf("%s that fails: %v", name, err)
		}
	}
}

func writeUnder(t *testing.T, root, path, content string, mode os.FileMode) {
	t.Helper()
	path = filepath.Join(root, path)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func uninstallUnder(root, script string) (int, string) {
	script = regexp.MustCompile(`(^|\s)(/usr/local/bin/|/etc/|/var/lib/)`).ReplaceAllString(script, "${1}"+root+"${2}")
	for _, m := range regexp.MustCompile(`(?:^|[\s>])(/[^\s;)]*)`).FindAllStringSubmatch(script, -1) {
		if m[1] != "/dev/null" && !strings.HasPrefix(m[1], root+"/") {
			return -1, "the script names " + m[1] + ", outside " + root
		}
	}
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = []string{"PATH=" + filepath.Join(root, "fake") + ":/usr/bin:/bin"}
	out, _ := cmd.CombinedOutput()
	return cmd.ProcessState.ExitCode(), string(out)
}

func TestUninstallRemovesWhatIsThereAndFailsAsK3ssDoes(t *testing.T) {
	t.Parallel()
	scripts, _ := k3s.Scripts(theCluster(), "amd64", netip.MustParseAddr("10.0.0.2"))
	const (
		config, registries, systemFile  = "/etc/rancher/k3s/config.yaml", "/etc/rancher/k3s/registries.yaml", "/var/lib/rancher/k3s/server/manifests/moostack-system.yaml"
		regCA, regCert, regKey          = "/etc/rancher/k3s/registry-ca.crt", "/etc/rancher/k3s/registry-client.crt", "/etc/rancher/k3s/registry-client.key"
		traefikFile, certManagerFile    = "/var/lib/rancher/k3s/server/manifests/moostack-traefik-config.yaml", "/var/lib/rancher/k3s/server/manifests/moostack-cert-manager.yaml"
	)
	others := []string{"/etc/moostack/zot.json", "/etc/moostack/zot/ca.crt", "/etc/moostack/zot/admin.key", "/var/lib/moostack/applied-commit", "/usr/local/bin/zot", "/var/lib/zot/blob"}
	for name, c := range map[string]struct {
		controlPlane  bool
		status        int
		installing    int
		kept, removed []string
		calls         string
	}{
		"a control plane": {
			controlPlane: true,
			kept:         append([]string{"/etc/other"}, others...),
			removed:      []string{config, registries, regCA, regCert, regKey, systemFile, traefikFile, certManagerFile, "/etc/systemd/system/k3s.service.d/memory.conf", "/etc/rancher/k3s", "/etc/systemd/system/k3s.service.d"},
			calls:        "pgrep k3s-uninstall daemon-reload",
		},
		"a control plane whose k3s fails to uninstall": {
			controlPlane: true,
			status:       3,
			removed:      []string{config, systemFile},
			calls:        "pgrep k3s-uninstall daemon-reload",
		},
		"a control plane whose k3s is gone": {
			controlPlane: true,
			status:       -1,
			removed:      []string{"/usr/local/bin/k3s", "/usr/local/bin/k3s.download", config, systemFile},
			calls:        "pgrep daemon-reload",
		},
		"a control plane with files of others beside k3s's": {
			controlPlane: true,
			kept:         []string{"/etc/rancher/k3s/other", "/etc/systemd/system/k3s.service.d/other.conf"},
			removed:      []string{config, "/etc/systemd/system/k3s.service.d/memory.conf"},
			calls:        "pgrep k3s-uninstall daemon-reload",
		},
		"a control plane with an install still running": {
			controlPlane: true,
			installing:   1,
			removed:      []string{config},
			calls:        "pgrep pgrep k3s-uninstall daemon-reload",
		},
		"a control plane on which k3s was never installed": {
			controlPlane: true,
			status:       -1,
			kept:         []string{"/etc/other", "/var/lib/other/blob"},
			removed: []string{config, registries, regCA, regCert, regKey, systemFile, "/var/lib/rancher/k3s/agent/etc/kubelet.conf.d/10-moostack.conf", "/etc/systemd/system/k3s.service.d/memory.conf",
				"/etc/rancher", "/var/lib/rancher", "/etc/systemd/system/k3s.service.d"},
			calls: "pgrep daemon-reload",
		},
		"a node on which k3s was never installed": {
			status:  -1,
			kept:    []string{"/var/lib/rancher/k3s/other"},
			removed: []string{config, registries, regCA, regCert, regKey, "/var/lib/rancher/k3s/agent/etc/kubelet.conf.d/10-moostack.conf", "/etc/systemd/system/k3s-agent.service.d/memory.conf", "/etc/rancher", "/var/lib/rancher/k3s/agent", "/etc/systemd/system/k3s-agent.service.d"},
			calls:   "pgrep daemon-reload",
		},
		"a node": {
			kept:    append([]string{"/etc/systemd/system/k3s.service.d/memory.conf"}, others...),
			removed: []string{config, registries, regCA, regCert, regKey, "/etc/systemd/system/k3s-agent.service.d/memory.conf", "/var/lib/rancher/k3s/agent/etc/kubelet.conf.d/10-moostack.conf", "/etc/rancher/k3s"},
			calls:   "pgrep k3s-uninstall daemon-reload",
		},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			write := func(path, content string, mode os.FileMode) { writeUnder(t, root, path, content, mode) }
			all := append(slices.Clone(c.kept), c.removed...)
			for _, f := range all {
				if !slices.ContainsFunc(all, func(o string) bool { return strings.HasPrefix(o, f+"/") }) {
					write(f, "x", 0o644)
				}
			}
			log := filepath.Join(root, "calls")
			script, own := scripts["uninstall-node"], "k3s-agent-uninstall.sh"
			if c.controlPlane {
				script, own = scripts["uninstall-control-plane"], "k3s-uninstall.sh"
			}
			if c.status >= 0 {
				write("/usr/local/bin/"+own, fmt.Sprintf("#!/bin/sh\necho k3s-uninstall >> %s\nexit %d\n", log, c.status), 0o755)
			}
			write("/fake/systemctl", fmt.Sprintf("#!/bin/sh\necho \"$*\" | tr ' ' - >> %s\n", log), 0o755)
			write("/fake/pgrep", fmt.Sprintf("#!/bin/sh\necho pgrep >> %[1]s\n[ \"$(grep -c pgrep %[1]s)\" -le %[2]d ]\n", log, c.installing), 0o755)
			write("/fake/sleep", "#!/bin/sh\n", 0o755)

			if got, out := uninstallUnder(root, script); got != max(c.status, 0) {
				t.Errorf("the script exits %d, want %d:\n%s", got, max(c.status, 0), out)
			}
			for _, f := range c.removed {
				if _, err := os.Stat(filepath.Join(root, f)); err == nil {
					t.Errorf("%s is left", f)
				}
			}
			for _, f := range c.kept {
				if _, err := os.Stat(filepath.Join(root, f)); err != nil {
					t.Errorf("%s is gone", f)
				}
			}
			calls, _ := os.ReadFile(log)
			if got := strings.Join(strings.Fields(string(calls)), " "); got != c.calls {
				t.Errorf("the script ran\n%s\nwant\n%s", got, c.calls)
			}
		})
	}
}

func TestSequencesOfInstallsAndUninstallsLeaveOnlyWhatIsntANodes(t *testing.T) {
	t.Parallel()
	scripts, _ := k3s.Scripts(theCluster(), "amd64", netip.MustParseAddr("10.0.0.2"))
	others := []string{"/etc/other", "/etc/moostack/zot.json", "/etc/moostack/zot/ca.crt", "/etc/moostack/zot/admin.key", "/var/lib/moostack/applied-commit", "/etc/rancher/k3s/other", "/usr/local/bin/other", "/usr/local/bin/zot", "/var/lib/other/blob"}
	for seed := range uint64(40) {
		rng := rand.New(rand.NewPCG(seed, 1))
		controlPlane := rng.IntN(2) == 0
		root := t.TempDir()
		mine := slices.Collect(maps.Keys(k3s.NodeFiles(model.Node{ControlPlane: controlPlane, PrivateAddress: netip.MustParseAddr("10.0.0.3"), RegistryTLS: testRegistryTLS()}, theCluster(), netip.MustParseAddr("10.0.0.2"), "t")))
		mine = append(mine, "/usr/local/bin/k3s", "/usr/local/bin/k3s.download")
		script, own := scripts["uninstall-node"], "/usr/local/bin/k3s-agent-uninstall.sh"
		if controlPlane {
			script, own = scripts["uninstall-control-plane"], "/usr/local/bin/k3s-uninstall.sh"
		}
		writeUnder(t, root, "/fake/systemctl", "#!/bin/sh\n", 0o755)
		writeUnder(t, root, "/fake/pgrep", "#!/bin/sh\nexit 1\n", 0o755)
		kept := map[string]bool{}
		for step := range 6 {
			for _, f := range mine {
				if rng.IntN(2) == 0 {
					writeUnder(t, root, f, "x", 0o644)
				}
			}
			for _, f := range others {
				if rng.IntN(3) == 0 {
					writeUnder(t, root, f, "x", 0o644)
					kept[f] = true
				}
			}
			status := 0
			if rng.IntN(3) > 0 {
				status = rng.IntN(2) * 3
				writeUnder(t, root, own, fmt.Sprintf("#!/bin/sh\nrm -f \"$0\"\nexit %d\n", status), 0o755)
			}
			got, out := uninstallUnder(root, script)
			if got != status {
				t.Fatalf("seed %d, step %d, control plane %t: the script exits %d, want %d:\n%s", seed, step, controlPlane, got, status, out)
			}
			for _, f := range mine {
				if _, err := os.Stat(filepath.Join(root, f)); err == nil {
					t.Fatalf("seed %d, step %d, control plane %t: %s is left", seed, step, controlPlane, f)
				}
			}
			for f := range kept {
				if _, err := os.Stat(filepath.Join(root, f)); err != nil {
					t.Fatalf("seed %d, step %d, control plane %t: %s is gone", seed, step, controlPlane, f)
				}
			}
		}
	}
}

func podsOn(t *testing.T, name string) []string {
	t.Helper()
	pods, err := admin.CoreV1().Pods(metav1.NamespaceAll).List(context.Background(), metav1.ListOptions{FieldSelector: "spec.nodeName=" + name})
	if err != nil {
		t.Fatal(err)
	}
	var on []string
	for _, p := range pods.Items {
		on = append(on, p.Namespace+"/"+p.Name)
	}
	slices.Sort(on)
	return on
}

func worker(t *testing.T, count int, manifests string) string {
	t.Helper()
	name := unique("worker")
	ns := nsFor(name)
	registers(t, name, "10.0.9.9")
	createAppNamespace(t, refOf(name))
	t.Cleanup(func() { admin.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{}) })
	manifests = strings.ReplaceAll(manifests, "namespace: NODE}", "namespace: NS, labels: {moostack.dev/app: NODE}}")
	manifests = strings.ReplaceAll(manifests, "namespace: NODE,", "namespace: NS,")
	manifests = strings.ReplaceAll(manifests, "NS", ns)
	if err := create(context.Background(), strings.ReplaceAll(manifests, "NODE", name)); err != nil {
		t.Fatal(err)
	}
	ctx := within(t, time.Minute)
	err := retry(ctx, func() error {
		if on := podsOn(t, name); len(on) != count {
			return fmt.Errorf("the pods on %s are %q, want %d", name, on, count)
		}
		return nil
	})
	if err != nil {
		pods, _ := admin.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{})
		for _, p := range pods.Items {
			t.Logf("pod %s on %q: %s %+v", p.Name, p.Spec.NodeName, p.Status.Phase, p.Status.Conditions)
		}
		node, _ := admin.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
		t.Logf("node %s: taints %+v, conditions %+v, allocatable %v", name, node.Spec.Taints, node.Status.Conditions, node.Status.Allocatable)
		t.Fatal(err)
	}
	return name
}

const (
	twoReplicas = `
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: NODE}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      terminationGracePeriodSeconds: 0
      nodeSelector: {moostack.test/node: NODE}
      tolerations: [{key: moostack.test/node, operator: Exists}]
      containers: [{name: web, image: example.test/web}]
`
	oneReplica = `
apiVersion: apps/v1
kind: Deployment
metadata: {name: one, namespace: NODE}
spec:
  replicas: 1
  selector: {matchLabels: {app: one}}
  template:
    metadata: {labels: {app: one}}
    spec:
      terminationGracePeriodSeconds: 0
      nodeSelector: {moostack.test/node: NODE}
      tolerations: [{key: moostack.test/node, operator: Exists}]
      containers: [{name: one, image: example.test/one}]
`
	daemon = `
---
apiVersion: apps/v1
kind: DaemonSet
metadata: {name: agent, namespace: NODE}
spec:
  selector: {matchLabels: {app: agent}}
  template:
    metadata: {labels: {app: agent}}
    spec:
      terminationGracePeriodSeconds: 0
      nodeSelector: {moostack.test/node: NODE}
      tolerations: [{key: moostack.test/node, operator: Exists}]
      containers: [{name: agent, image: example.test/agent}]
`
	static = `
---
apiVersion: v1
kind: Pod
metadata: {name: static, namespace: NODE, annotations: {kubernetes.io/config.mirror: abc}}
spec:
  nodeName: NODE
  terminationGracePeriodSeconds: 0
  automountServiceAccountToken: false
  containers: [{name: static, image: example.test/static}]
`
	alone = `
---
apiVersion: v1
kind: Pod
metadata: {name: alone, namespace: NODE}
spec:
  nodeName: NODE
  terminationGracePeriodSeconds: 0
  containers: [{name: alone, image: example.test/alone}]
`
	slow = `
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: slow, namespace: NODE}
spec:
  replicas: 1
  selector: {matchLabels: {app: slow}}
  template:
    metadata: {labels: {app: slow}}
    spec:
      terminationGracePeriodSeconds: 30
      nodeSelector: {moostack.test/node: NODE}
      tolerations: [{key: moostack.test/node, operator: Exists}]
      containers: [{name: slow, image: example.test/slow}]
`
	budget = `
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: {name: one, namespace: NODE}
spec:
  minAvailable: 1
  selector: {matchLabels: {app: one}}
`
	volume = `
---
apiVersion: v1
kind: PersistentVolume
metadata: {name: NODE-data}
spec:
  capacity: {storage: 1Gi}
  accessModes: [ReadWriteOnce]
  storageClassName: local
  local: {path: /var/data}
  nodeAffinity:
    required:
      nodeSelectorTerms:
        - matchExpressions: [{key: kubernetes.io/hostname, operator: In, values: [NODE]}]
`
)

func init() {
	resources["PodDisruptionBudget"] = schema.GroupVersionResource{Group: "policy", Version: "v1", Resource: "poddisruptionbudgets"}
	resources["PersistentVolume"] = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"}
}

func budgetHolds(t *testing.T, namespace string) {
	t.Helper()
	err := retry(within(t, time.Minute), func() error {
		b, err := admin.PolicyV1().PodDisruptionBudgets(namespace).Get(context.Background(), "one", metav1.GetOptions{})
		if err != nil {
			return err
		}
		if b.Status.ObservedGeneration < b.Generation || b.Status.CurrentHealthy != 1 || b.Status.DisruptionsAllowed != 0 {
			return fmt.Errorf("the budget counts %d healthy pods and allows %d disruptions", b.Status.CurrentHealthy, b.Status.DisruptionsAllowed)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func takesPods(t *testing.T, name string) bool {
	t.Helper()
	n, err := admin.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return !n.Spec.Unschedulable
}

func installed(t *testing.T) *host {
	h := aHost(t, "10.0.9.9")
	h.k3s = true
	maps.Copy(h.files, k3s.NodeFiles(model.Node{Name: "n", PrivateAddress: netip.MustParseAddr("10.0.9.9")}, theCluster(), netip.MustParseAddr("10.0.0.2"), joinToken))
	return h
}

func TestRemoveNodeDrainsTheNodeUninstallsFromItsHostAndDeletesIt(t *testing.T) {
	name := worker(t, 4, twoReplicas+daemon+static)
	ns := nsFor(name)
	done := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "done", Namespace: ns},
		Spec:       corev1.PodSpec{NodeName: name, Containers: []corev1.Container{{Name: "job", Image: "example.test/job"}}},
	}
	createPod(t, done, corev1.PodStatus{Phase: corev1.PodSucceeded})
	h := installed(t)
	var steps told
	var drained []string
	var draining, uninstalledBeforeDelete bool
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) {
		s := p.Step
		steps.step(p)
		switch s {
		case orchestrator.Uninstalling:
			drained, draining = podsOn(t, name), !takesPods(t, name)
		case orchestrator.Deleting:
			uninstalledBeforeDelete = h.left() == "" && hasNode(t, name)
		}
	})
	if err != nil {
		t.Fatalf("RemoveNode: %v", err)
	}
	if want := []orchestrator.Step{orchestrator.Draining, orchestrator.Uninstalling, orchestrator.Deleting}; !slices.Equal(steps.all(), want) {
		t.Errorf("the steps were %v, want Draining, Uninstalling, Deleting", steps.all())
	}
	item := name + "-deployment/web"
	if want := []orchestrator.Progress{
		{Step: orchestrator.Draining, Item: item, State: "2 replicas stopping"},
		{Step: orchestrator.Draining, Item: item, State: "moved", Outcome: orchestrator.Done},
	}; !slices.Equal(steps.items, want) {
		t.Errorf("the items told were\n%+v, want the Deployment's two replicas alone, and then moved:\n%+v", steps.items, want)
	}
	if len(drained) != 2 || !strings.HasPrefix(drained[0], ns+"/agent-") || drained[1] != ns+"/static" || !draining {
		t.Errorf("after the drain the node had the pods %q and kept new ones off: %t, want the DaemonSet's and the static one", drained, draining)
	}
	if !uninstalledBeforeDelete {
		t.Error("the node was deleted before its host was uninstalled from")
	}
	scripts, _ := k3s.Scripts(theCluster(), "amd64", netip.MustParseAddr("10.0.0.2"))
	if len(h.ran) != 1 || h.ran[0] != scripts["uninstall-node"] || h.left() != "" {
		t.Errorf("the host ran %q and still has %q, want a node's uninstall alone", h.commands(), h.left())
	}
	if hasNode(t, name) {
		t.Error("the cluster still has the node once RemoveNode returned")
	}
}

func TestADrainRefusesAPodNoControllerWouldStartAgainAndEvictsNone(t *testing.T) {
	name := worker(t, 3, twoReplicas+alone)
	ns := nsFor(name)
	before := podsOn(t, name)
	h := installed(t)
	var steps told
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	err := b.RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, steps.step)
	want := "draining " + name + ": no controller would start these pods again: " + ns + "/alone; delete them, or give them one"
	if err == nil || err.Error() != want {
		t.Errorf("RemoveNode: %v\nwant %s", err, want)
	}
	if after := podsOn(t, name); !slices.Equal(after, before) {
		t.Errorf("the refused drain left the pods %q, of %q", after, before)
	}
	if !takesPods(t, name) || !hasNode(t, name) || !h.k3s || !slices.Equal(steps.all(), []orchestrator.Step{orchestrator.Draining}) || len(steps.items) != 0 {
		t.Errorf("after the refused drain the node takes pods: %t, is in the cluster: %t, has k3s: %t, after the steps %v and the items %+v", takesPods(t, name), hasNode(t, name), h.k3s, steps.all(), steps.items)
	}

	if err := admin.CoreV1().Pods(ns).Delete(context.Background(), "alone", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, steps.step); err != nil || hasNode(t, name) || h.left() != "" {
		t.Errorf("RemoveNode again: %v, the node in the cluster: %t, %q on the host", err, hasNode(t, name), h.left())
	}
}

func TestAnEvictionABudgetHoldsBackIsTriedAgainUntilItPasses(t *testing.T) {
	name := worker(t, 1, oneReplica+budget)
	ns := nsFor(name)
	kubelet(t, ns)
	budgetHolds(t, ns)
	done := make(chan error, 1)
	go func() {
		done <- k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {})
	}()
	select {
	case err := <-done:
		t.Fatalf("RemoveNode returned with the budget in place: %v", err)
	case <-time.After(4 * time.Second):
	}
	if on := podsOn(t, name); len(on) != 1 || takesPods(t, name) {
		t.Errorf("held back by the budget, the node has the pods %q and takes new ones: %t", on, takesPods(t, name))
	}
	if err := objects.Resource(resources["PodDisruptionBudget"]).Namespace(ns).Delete(context.Background(), "one", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || hasNode(t, name) {
		t.Errorf("RemoveNode once the budget is gone: %v, the node in the cluster: %t", err, hasNode(t, name))
	}
}

func TestADrainWhoseTimeIsUpNamesWhatHeldItAndLetsTheNodeTakePodsAgain(t *testing.T) {
	for what, tc := range map[string]struct {
		manifests string
		ready     bool
		want      string
		item      string
	}{
		"a budget":                  {oneReplica + budget, true, "these pods can't be evicted in time:\nNODE/one-", "deployment/one"},
		"a pod that takes its time": {slow, false, "these pods are still there: NODE/slow-", "deployment/slow"},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			name := worker(t, 1, tc.manifests)
			ns := nsFor(name)
			if tc.ready {
				kubelet(t, ns)
				budgetHolds(t, ns)
			}
			h := installed(t)
			r := &items{step: orchestrator.Draining}
			err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, 6*time.Second), name, h, orchestrator.RemoveOptions{}, r.tell)
			want := "draining " + name + ": " + strings.ReplaceAll(tc.want, "NODE", ns)
			if err == nil || !strings.HasPrefix(err.Error(), want) {
				t.Errorf("RemoveNode: %v\nwant it to start with %s", err, want)
			}
			if all, item := r.all(), name+"-"+tc.item; !slices.Equal(all, []string{item + ": 1 replica stopping", item + ": 1 replica stopping (failed)"}) || len(r.early) > 0 {
				t.Errorf("the drain told %q, and %q before its step, want %s as stopping and then as failed", all, r.early, item)
			}
			if tc.ready && !strings.Contains(err.Error(), "disruption budget") {
				t.Errorf("the error doesn't say what holds the eviction back: %v", err)
			}
			if !takesPods(t, name) || !hasNode(t, name) || !h.k3s {
				t.Errorf("after the failed drain the node takes pods: %t, is in the cluster: %t, has k3s: %t", takesPods(t, name), hasNode(t, name), h.k3s)
			}
		})
	}
}

func TestADrainCutOffLetsTheNodeTakePodsAgainAndFailsWithTheCause(t *testing.T) {
	name := worker(t, 1, slow)
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	time.AfterFunc(3*time.Second, func() { cancel(cause) })
	r := &items{step: orchestrator.Draining}
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(ctx, name, nil, orchestrator.RemoveOptions{}, r.tell)
	if err == nil || err.Error() != cause.Error() {
		t.Errorf("RemoveNode: %v, want the context's cause alone", err)
	}
	if all, item := r.all(), name+"-deployment/slow"; !slices.Equal(all, []string{item + ": 1 replica stopping", item + ": 1 replica stopping (failed)"}) {
		t.Errorf("the drain that was cut off told %q, want %s as stopping and then as failed", all, item)
	}
	if !takesPods(t, name) || !hasNode(t, name) {
		t.Errorf("after the drain was cut off the node takes pods: %t, is in the cluster: %t", takesPods(t, name), hasNode(t, name))
	}
}

func TestRemoveNodeRefusesANodeThatHoldsVolumesUnlessToldToLoseThem(t *testing.T) {
	name := worker(t, 2, twoReplicas+volume)
	t.Cleanup(func() {
		objects.Resource(resources["PersistentVolume"]).Delete(context.Background(), name+"-data", metav1.DeleteOptions{})
	})
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	var steps told
	err := b.RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{}, steps.step)
	var held *orchestrator.VolumesError
	if !errors.As(err, &held) || held.Node != name || !slices.Equal(held.Volumes, []string{name + "-data"}) {
		t.Fatalf("RemoveNode of a node that holds a volume: %v, want a VolumesError of %s-data", err, name)
	}
	if on := podsOn(t, name); len(on) != 2 || !takesPods(t, name) || len(steps.all()) != 0 {
		t.Errorf("the refusal left the pods %q, the node taking pods: %t, after the steps %v", on, takesPods(t, name), steps.all())
	}
	if err := b.RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{LoseVolumes: true}, steps.step); err != nil || hasNode(t, name) {
		t.Errorf("RemoveNode, losing volumes: %v, the node in the cluster: %t", err, hasNode(t, name))
	}
	if want := []orchestrator.Step{orchestrator.Draining, orchestrator.Deleting}; !slices.Equal(steps.all(), want) {
		t.Errorf("the steps without a host were %v, want Draining, Deleting", steps.all())
	}
}

func TestRemoveNodeOfANodeWhoseHostCantBeReachedDeletesItAndMovesNothing(t *testing.T) {
	name := worker(t, 3, twoReplicas+alone+volume)
	t.Cleanup(func() {
		objects.Resource(resources["PersistentVolume"]).Delete(context.Background(), name+"-data", metav1.DeleteOptions{})
	})
	var steps told
	var before []string
	var cordoned bool
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{Unreachable: true}, func(p orchestrator.Progress) {
		steps.step(p)
		before, cordoned = podsOn(t, name), !takesPods(t, name)
	})
	if err != nil || hasNode(t, name) {
		t.Fatalf("RemoveNode: %v, the node in the cluster: %t", err, hasNode(t, name))
	}
	if !slices.Equal(steps.all(), []orchestrator.Step{orchestrator.Deleting}) || len(before) != 3 || cordoned {
		t.Errorf("the steps were %v, and as the node was deleted it had the pods %q and kept new ones off: %t; want Deleting alone, with its 3 pods", steps.all(), before, cordoned)
	}
}

func TestRemoveNodeOfANodeTheClusterDoesntHaveUninstallsFromItsHostAlone(t *testing.T) {
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	h := installed(t)
	var steps told
	if err := b.RemoveNode(within(t, time.Minute), unique("absent"), h, orchestrator.RemoveOptions{}, steps.step); err != nil {
		t.Fatalf("RemoveNode: %v", err)
	}
	if h.left() != "" || !slices.Equal(steps.all(), []orchestrator.Step{orchestrator.Uninstalling}) {
		t.Errorf("the host still has %q after the steps %v, want Uninstalling alone", h.left(), steps.all())
	}
	steps = told{}
	if err := b.RemoveNode(within(t, time.Minute), unique("absent"), nil, orchestrator.RemoveOptions{}, steps.step); err != nil || len(steps.all()) != 0 {
		t.Errorf("RemoveNode without a node or a host: %v, after the steps %v", err, steps.all())
	}
}

func TestARemovalWhoseUninstallFailsKeepsTheNodeAndFinishesWhenRunAgain(t *testing.T) {
	name := worker(t, 2, twoReplicas)
	h := installed(t)
	h.failAt = "uninstall"
	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	var steps told
	err := b.RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, steps.step)
	if want := "uninstalling from " + name + ": exit 1: uninstall failed"; err == nil || err.Error() != want {
		t.Errorf("RemoveNode: %v\nwant %s", err, want)
	}
	if !hasNode(t, name) || !h.k3s || !slices.Equal(steps.all(), []orchestrator.Step{orchestrator.Draining, orchestrator.Uninstalling}) {
		t.Errorf("after the failed uninstall the node is in the cluster: %t, k3s on its host: %t, after the steps %v", hasNode(t, name), h.k3s, steps.all())
	}
	h.failAt = ""
	if err := b.RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, steps.step); err != nil || hasNode(t, name) || h.left() != "" {
		t.Errorf("RemoveNode again: %v, the node in the cluster: %t, %q on the host", err, hasNode(t, name), h.left())
	}
}

func TestDeletingANodeReturnsOnceItIsGone(t *testing.T) {
	name := unique("held")
	registers(t, name, "10.0.9.9")
	nodes := admin.CoreV1().Nodes()
	hold := []byte(`{"metadata":{"finalizers":["moostack.test/hold"]}}`)
	if _, err := nodes.Patch(context.Background(), name, types.MergePatchType, hold, metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		nodes.Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	done := make(chan error, 1)
	go func() {
		done <- k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{Unreachable: true}, func(orchestrator.Progress) {})
	}()
	select {
	case err := <-done:
		t.Fatalf("RemoveNode returned while the node was still there: %v", err)
	case <-time.After(4 * time.Second):
	}
	if _, err := nodes.Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || hasNode(t, name) {
		t.Errorf("RemoveNode once the node could go: %v, the node in the cluster: %t", err, hasNode(t, name))
	}
}

func TestANodeThatStaysAfterItsDeletionIsAnErrorInTime(t *testing.T) {
	name := unique("stays")
	registers(t, name, "10.0.9.9")
	nodes := admin.CoreV1().Nodes()
	if _, err := nodes.Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":["moostack.test/hold"]}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		nodes.Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, 4*time.Second), name, nil, orchestrator.RemoveOptions{Unreachable: true}, func(orchestrator.Progress) {})
	if want := "deleting node " + name + ": it is still there after 1m0s"; err == nil || err.Error() != want {
		t.Errorf("RemoveNode: %v\nwant %s", err, want)
	}

	if _, err := nodes.Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	registers(t, name, "10.0.9.9")
	h := installed(t)
	if err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, time.Minute), name, h, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil || hasNode(t, name) || h.left() != "" {
		t.Errorf("RemoveNode again: %v, the node in the cluster: %t, %q on the host", err, hasNode(t, name), h.left())
	}
}

func TestANodeOfTheSameNameThatRegistersAgainIsNotWaitedFor(t *testing.T) {
	name := unique("back")
	registers(t, name, "10.0.9.9")
	keep(t, func(ctx context.Context) error {
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if _, err := admin.CoreV1().Nodes().Create(ctx, n, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
		return nil
	})
	if err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, 20*time.Second), name, nil, orchestrator.RemoveOptions{Unreachable: true}, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("RemoveNode of a node that registers again: %v", err)
	}
}

func TestAnAddNodeCutOffWhoseUndoFailsSaysWhatIsLeftBesideTheCause(t *testing.T) {
	name := unique("cut")
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	h := aHost(t, "10.0.0.3")
	h.onInstall = func() { cancel(cause) }
	bad := &failingHost{host: h, at: "uninstall.sh"}
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).AddNode(ctx, bad, n, func(orchestrator.Progress) {})
	want := "the operation lock is lost\nuninstalling from " + name + ": exit 3: k3s-agent-uninstall.sh failed"
	if err == nil || err.Error() != want || !errors.Is(err, cause) {
		t.Errorf("AddNode: %v\nwant %s", err, want)
	}
	if h.left() == "" {
		t.Error("the host has nothing left, so the test's uninstall didn't fail")
	}
}

func TestAJoinCutOffAfterItsNodeRegisteredUninstallsAndDeletesTheNode(t *testing.T) {
	name := unique("cut")
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	h := aHost(t, "10.0.0.3")
	h.onStart = func() {
		registers(t, name, "10.0.0.99")
		cancel(cause)
	}
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	if err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).AddNode(ctx, h, n, func(orchestrator.Progress) {}); err == nil || err.Error() != "interrupted" {
		t.Errorf("AddNode: %v, want the cause alone", err)
	}
	if h.left() != "" || hasNode(t, name) {
		t.Errorf("after the cut the host has %q and the cluster the node: %t", h.left(), hasNode(t, name))
	}
}

func TestAddNodeRefusesTheNameOfANodeTheClusterHasAndLeavesThatNode(t *testing.T) {
	name := unique("there")
	registers(t, name, "10.0.0.7")
	h := aHost(t, "10.0.0.3")
	var steps told
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).AddNode(within(t, time.Minute), h, n, steps.step)
	if want := "the cluster has a node " + name + " already"; err == nil || err.Error() != want {
		t.Errorf("AddNode: %v\nwant %s", err, want)
	}
	if !hasNode(t, name) || len(h.commands()) != 0 || len(steps.all()) != 0 {
		t.Errorf("the cluster has the node: %t; the host ran %q; the steps were %v", hasNode(t, name), h.commands(), steps.all())
	}
}

func TestAControlPlanesStartingIsToldOnlyOnceTheWaitForItsDownloadEnded(t *testing.T) {
	name := unique("cp")
	h := aHost(t, "10.0.0.2")
	h.downloaded = make(chan struct{})
	h.onInstall = func() { registers(t, name, "10.0.0.2") }
	n := model.Node{Name: name, ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966}
	var steps told
	done := make(chan error, 1)
	go func() {
		done <- k3s.Through(nil, pinnedCluster(k3s.Cluster{Version: version})).AddNode(within(t, time.Minute), h, n, steps.step)
	}()
	select {
	case err := <-done:
		t.Fatalf("AddNode returned while the wait for the download ran: %v", err)
	case <-time.After(2 * time.Second):
	}
	if got := steps.all(); !slices.Equal(got, []orchestrator.Step{orchestrator.Installing}) {
		t.Errorf("while the wait for the download ran the steps were %v, want Installing alone", got)
	}
	close(h.downloaded)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if want := []orchestrator.Step{orchestrator.Installing, orchestrator.Starting, orchestrator.WaitingForNode}; !slices.Equal(steps.all(), want) {
		t.Errorf("the steps were %v, want Installing, Starting, WaitingForNode", steps.all())
	}
}

func TestPreflightEndsWithItsContextWhileTheControlPlanesVersionIsRead(t *testing.T) {
	release := make(chan struct{})
	api := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer api.Close()
	defer close(release)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw})
	config := clientcmdapi.NewConfig()
	config.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	config.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	config.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	config.CurrentContext = "x"
	text, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	time.AfterFunc(time.Second, func() { cancel(cause) })
	start := time.Now()
	b := k3s.Through(hostTo{&controlPlane{kubeconfig: string(text)}, api.Listener.Addr().String()}, theCluster())
	_, err = b.Preflight(ctx, aHost(t, "10.0.0.3"), orchestrator.NodeRequest{Name: "node2"})
	if took := time.Since(start); !errors.Is(err, cause) || took > 10*time.Second {
		t.Errorf("Preflight: %v after %s, want its cause within seconds of the cut", err, took)
	}
}

func TestPreflightRefusesAControlPlaneWhoseAddressIsntIPv4AndRunsNothingWithIt(t *testing.T) {
	t.Parallel()
	cluster := theCluster()
	cluster.ControlPlane = netip.MustParseAddr("fe80::1%$(touch pwned)")
	h := aHost(t, "10.0.0.3")
	_, err := k3s.Through(aHost(t, "10.0.0.2"), cluster).Preflight(within(t, time.Minute), h, orchestrator.NodeRequest{Name: "node2"})
	if want := `the control plane's private address "fe80::1%$(touch pwned)" isn't an IPv4 address`; err == nil || err.Error() != want {
		t.Errorf("Preflight: %v\nwant %s", err, want)
	}
	for _, cmd := range h.ran {
		if strings.Contains(cmd, "pwned") {
			t.Errorf("the address is in a command run on the host:\n%s", cmd)
		}
	}
}

const everywhere = `
apiVersion: apps/v1
kind: Deployment
metadata: {name: everywhere, namespace: NODE}
spec:
  replicas: 1
  selector: {matchLabels: {app: everywhere}}
  template:
    metadata: {labels: {app: everywhere}}
    spec:
      terminationGracePeriodSeconds: 0
      nodeSelector: {moostack.test/node: NODE}
      tolerations: [{operator: Exists}]
      containers: [{name: everywhere, image: example.test/everywhere}]
`

func TestADrainEndsOnceThePodsItFoundAreGoneThoughOthersCome(t *testing.T) {
	name := worker(t, 1, everywhere)
	before := podsOn(t, name)
	var after []string
	r := &items{step: orchestrator.Draining}
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, 30*time.Second), name, nil, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) {
		r.tell(p)
		if p.Step == orchestrator.Deleting {
			after = podsOn(t, name)
		}
	})
	if err != nil {
		t.Fatalf("RemoveNode of a node whose pod comes back: %v", err)
	}
	if slices.Contains(after, before[0]) || len(after) != 1 {
		t.Errorf("after the drain the node had the pods %q, want the one that came for %s", after, before[0])
	}
	if all, item := r.all(), name+"-deployment/everywhere"; !slices.Equal(all, []string{item + ": 1 replica stopping", item + ": moved (done)"}) {
		t.Errorf("the drain told %q, want %s as stopping and then as moved, and nothing of the pod that came", all, item)
	}
}

const byField = `
---
apiVersion: v1
kind: PersistentVolume
metadata: {name: NODE-field}
spec:
  capacity: {storage: 1Gi}
  accessModes: [ReadWriteOnce]
  storageClassName: local
  local: {path: /var/data}
  nodeAffinity:
    required:
      nodeSelectorTerms:
        - matchFields: [{key: metadata.name, operator: In, values: [NODE]}]
`

func TestAVolumeBoundToANodeByAFieldIsOneItHolds(t *testing.T) {
	name := worker(t, 1, oneReplica+byField)
	t.Cleanup(func() {
		objects.Resource(resources["PersistentVolume"]).Delete(context.Background(), name+"-field", metav1.DeleteOptions{})
	})
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {})
	var held *orchestrator.VolumesError
	if !errors.As(err, &held) || !slices.Equal(held.Volumes, []string{name + "-field"}) {
		t.Errorf("RemoveNode: %v, want a VolumesError of %s-field", err, name)
	}
}

func TestAControlPlaneWhoseDownloadOutlastsTheWaitForItIsStillToldToStart(t *testing.T) {
	name := unique("cp")
	h := aHost(t, "10.0.0.2")
	h.slow = true
	h.onInstall = func() {
		time.Sleep(500 * time.Millisecond)
		registers(t, name, "10.0.0.2")
	}
	n := model.Node{Name: name, ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966}
	var steps told
	if err := k3s.Through(nil, pinnedCluster(k3s.Cluster{Version: version})).AddNode(within(t, time.Minute), h, n, steps.step); err != nil {
		t.Fatal(err)
	}
	if want := []orchestrator.Step{orchestrator.Installing, orchestrator.Starting, orchestrator.WaitingForNode}; !slices.Equal(steps.all(), want) {
		t.Errorf("the steps were %v, want Installing, Starting, WaitingForNode", steps.all())
	}
}

func TestAnAddNodeThatFailsAndIsThenCutOffDuringItsUndoStillSaysWhatFailed(t *testing.T) {
	name := unique("cut")
	ctx, cancel := context.WithCancelCause(context.Background())
	h := aHost(t, "10.0.0.3")
	h.failAt = "install"
	cutting := &cutAt{host: h, at: "uninstall.sh", cut: func() { cancel(errors.New("interrupted")) }}
	n := model.Node{Name: name, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, RegistryTLS: testRegistryTLS()}
	err := k3s.Through(aHost(t, "10.0.0.2"), theCluster()).AddNode(ctx, cutting, n, func(orchestrator.Progress) {})
	if want := "interrupted\ninstalling k3s: exit 1: install failed"; err == nil || err.Error() != want {
		t.Errorf("AddNode: %v\nwant %s", err, want)
	}
	if h.left() != "" {
		t.Errorf("the host still has %s", h.left())
	}
}

type cutAt struct {
	*host
	at  string
	cut func()
}

func (c *cutAt) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	if strings.Contains(cmd, c.at) {
		c.cut()
	}
	return c.host.Run(ctx, cmd, stdin)
}

func TestTheWaitForK3ssDownloadEndsOnceItIsThereOrNoInstallRuns(t *testing.T) {
	scripts, _ := k3s.Scripts(theCluster(), "amd64", netip.MustParseAddr("10.0.0.2"))
	for name, c := range map[string]struct {
		installing, appears int
		exit                int
		sleeps              int
	}{
		"k3s is there already":                       {installing: 1000, appears: 0, exit: 0, sleeps: 0},
		"k3s comes while the install runs":           {installing: 1000, appears: 25, exit: 0, sleeps: 25},
		"no install runs and k3s isn't there":        {installing: 0, appears: -1, exit: 1, sleeps: 10},
		"the install ends without k3s":               {installing: 40, appears: -1, exit: 1, sleeps: 40},
		"the install outlasts the wait, without k3s": {installing: 1000, appears: -1, exit: 1, sleeps: 300},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			log := filepath.Join(root, "sleeps")
			bin := filepath.Join(root, "usr/local/bin/k3s")
			writeUnder(t, root, "/usr/local/bin/other", "x", 0o644)
			if c.appears == 0 {
				writeUnder(t, root, "/usr/local/bin/k3s", "x", 0o755)
			}
			appear := ""
			if c.appears > 0 {
				appear = fmt.Sprintf("[ \"$(grep -c . %s)\" -ge %d ] && : > %s\n", log, c.appears, bin)
			}
			writeUnder(t, root, "/fake/sleep", fmt.Sprintf("#!/bin/sh\necho s >> %s\n%s", log, appear), 0o755)
			writeUnder(t, root, "/fake/pgrep", fmt.Sprintf("#!/bin/sh\n[ \"$(grep -c . %s 2>/dev/null || echo 0)\" -lt %d ]\n", log, c.installing), 0o755)
			script := strings.ReplaceAll(scripts["downloaded"], "/usr/local/bin/", root+"/usr/local/bin/")
			cmd := exec.Command("sh", "-c", script)
			cmd.Env = []string{"PATH=" + filepath.Join(root, "fake") + ":/usr/bin:/bin"}
			out, _ := cmd.CombinedOutput()
			slept, _ := os.ReadFile(log)
			if got := cmd.ProcessState.ExitCode(); got != c.exit || strings.Count(string(slept), "s") < c.sleeps || strings.Count(string(slept), "s") > c.sleeps+1 {
				t.Errorf("the wait exits %d after %d sleeps, want %d after %d:\n%s", got, strings.Count(string(slept), "s"), c.exit, c.sleeps, out)
			}
		})
	}
}

const containers = `
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: NODE}
spec:
  replicas: 2
  selector: {matchLabels: {moostack.dev/container: web}}
  template:
    metadata: {labels: {moostack.dev/app: NODE, moostack.dev/container: web}}
    spec:
      terminationGracePeriodSeconds: 0
      nodeSelector: {moostack.test/node: NODE}
      tolerations: [{key: moostack.test/node, operator: Exists}]
      containers: [{name: web, image: example.test/web}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: api, namespace: NODE}
spec:
  replicas: 1
  selector: {matchLabels: {app: api}}
  template:
    metadata: {labels: {app: api}}
    spec:
      terminationGracePeriodSeconds: 0
      nodeSelector: {moostack.test/node: NODE}
      tolerations: [{key: moostack.test/node, operator: Exists}]
      containers: [{name: api, image: example.test/api}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: dns-NODE, namespace: kube-system}
spec:
  replicas: 1
  selector: {matchLabels: {app: dns-NODE}}
  template:
    metadata: {labels: {app: dns-NODE}}
    spec:
      terminationGracePeriodSeconds: 0
      nodeSelector: {moostack.test/node: NODE}
      tolerations: [{key: moostack.test/node, operator: Exists}]
      containers: [{name: dns, image: example.test/dns}]
`

func TestADrainTellsEachContainerOnTheNodeWithItsReplicasThatStopAndAsMovedOnceNoneIsLeft(t *testing.T) {
	name := worker(t, 6, containers+daemon+static)
	ns := nsFor(name)
	t.Cleanup(func() {
		admin.AppsV1().Deployments("kube-system").Delete(context.Background(), "dns-"+name, metav1.DeleteOptions{})
	})
	release := lingering(t, ns)
	r := &items{step: orchestrator.Draining}
	var late []orchestrator.Progress
	last := orchestrator.Step(-1)
	done := make(chan error, 1)
	go func() {
		done <- k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, time.Minute), name, nil, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) {
			switch {
			case p.Item == "" && p.State == "":
				last = p.Step
			case p.Item != "" && (p.Step != orchestrator.Draining || last != orchestrator.Draining):
				late = append(late, p)
			}
			r.tell(p)
		})
	}()
	web, api, dns := name+"-web", name+"-deployment/api", "dns-"+name
	r.next(t, web+": 2 replicas stopping", api+": 1 replica stopping", dns+": 1 replica stopping")
	r.next(t, dns+": moved (done)")
	release("app=api")
	r.next(t, api+": moved (done)")
	blocked(t, done, 2*time.Second, "with the replicas of web still on the node")
	pods, err := admin.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{LabelSelector: "moostack.dev/container=web", FieldSelector: "spec.nodeName=" + name})
	if err != nil || len(pods.Items) != 2 {
		t.Fatalf("web has %d pods on the node, %v, want its two", len(pods.Items), err)
	}
	if _, err := admin.CoreV1().Pods(ns).Patch(context.Background(), pods.Items[0].Name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	r.next(t, web+": 1 replica stopping")
	release("")
	r.next(t, web+": moved (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("RemoveNode: %v", err)
	}
	all := r.all()
	if len(all) != 7 || len(r.early) > 0 || len(late) > 0 || last != orchestrator.Deleting || slices.ContainsFunc(all, func(line string) bool { return strings.HasSuffix(line, "(failed)") }) {
		t.Errorf("the drain told %q, %q before its step and %+v while another step was the last started, of which the last was %v; want the three items alone, none failed, all while Draining was the step started last, and Deleting started last", all, r.early, late, last)
	}
}

func TestADrainTellsAPodThatHasEndedOnlyOnceItIsEvictedAndStays(t *testing.T) {
	name := worker(t, 2, twoReplicas)
	ns := nsFor(name)
	done := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "done", Namespace: ns, Labels: map[string]string{appLabel: name}, Finalizers: []string{"example.test/stopping"}},
		Spec:       corev1.PodSpec{NodeName: name, Containers: []corev1.Container{{Name: "job", Image: "example.test/job"}}},
	}
	createPod(t, done, corev1.PodStatus{Phase: corev1.PodSucceeded})
	free := func() {
		admin.CoreV1().Pods(ns).Patch(context.Background(), "done", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	}
	t.Cleanup(free)
	r := &items{step: orchestrator.Draining}
	result := make(chan error, 1)
	go func() {
		result <- k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RemoveNode(within(t, 30*time.Second), name, nil, orchestrator.RemoveOptions{}, r.tell)
	}()
	web, pod := name+"-deployment/web", name+"-pod/done"
	r.next(t, pod+": 1 replica stopping")
	blocked(t, result, 3*time.Second, "with the pod that has ended still on the node")
	free()
	if err := returned(t, result); err != nil {
		t.Fatalf("RemoveNode: %v", err)
	}
	want := []string{web + ": 2 replicas stopping", web + ": moved (done)", pod + ": 1 replica stopping", pod + ": moved (done)"}
	if all := r.all(); !slices.Equal(all, want) {
		t.Errorf("the drain told\n%q, want the pod that has ended only once the Deployment's replicas moved:\n%q", all, want)
	}
}

func TestADrainThatFailsAtAnEvictionTellsEachItemStillStoppingAsFailed(t *testing.T) {
	name := worker(t, 1, oneReplica)
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/eviction") {
				return nil, errors.New("the connection is lost")
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	r := &items{step: orchestrator.Draining}
	err = b.RemoveNode(within(t, 30*time.Second), name, nil, orchestrator.RemoveOptions{}, r.tell)
	if err == nil || !strings.HasPrefix(err.Error(), "draining "+name+": evicting "+nsFor(name)+"/one-") || !strings.Contains(err.Error(), "the connection is lost") {
		t.Errorf("RemoveNode: %v, want the eviction's error", err)
	}
	if all, item := r.all(), name+"-deployment/one"; !slices.Equal(all, []string{item + ": 1 replica stopping", item + ": 1 replica stopping (failed)"}) || len(r.early) > 0 {
		t.Errorf("the drain told %q, want %s as stopping and then as failed", all, item)
	}
	if !takesPods(t, name) {
		t.Error("the node takes no pods after the failed drain")
	}
}

func TestAddRemoveAndFailedAddUndoReconcileAppNetworkPolicies(t *testing.T) {
	cp := aHost(t, "10.0.0.2")
	b := k3s.Through(cp, theCluster())

	app1 := model.App{
		Project: "acme", Environment: "main", Name: unique("np1"),
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
	}
	app2 := model.App{
		Project: "acme", Environment: unique("env"), Name: unique("np2"),
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
	}
	for _, app := range []model.App{app1, app2} {
		ns := nsOf(app.Ref())
		cleared(t, ns)
		kubelet(t, ns)
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy(%s): %v", app.Ref(), err)
		}
	}

	exceptOf := func(app model.App) []string {
		t.Helper()
		np, err := admin.NetworkingV1().NetworkPolicies(nsOf(app.Ref())).Get(context.Background(), "app-default", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("reading NetworkPolicy for %s: %v", app.Ref(), err)
		}
		for _, e := range np.Spec.Egress {
			for _, to := range e.To {
				if to.IPBlock != nil {
					return to.IPBlock.Except
				}
			}
		}
		t.Fatalf("NetworkPolicy for %s has no ipBlock egress rule", app.Ref())
		return nil
	}

	for _, badIP := range []netip.Addr{
		netip.MustParseAddr("fe80::1%eth0\nkind: ClusterRoleBinding"),
		netip.MustParseAddr("::ffff:10.0.1.3"),
		netip.MustParseAddr("::ffff:10.0.1.3%eth0\nkind: Evil"),
		netip.MustParseAddr("10.42.0.1"),
		netip.MustParseAddr("10.42.255.255"),
		netip.MustParseAddr("10.43.0.0"),
		netip.MustParseAddr("10.43.255.255"),
		{},
	} {
		badAddrHost := aHost(t, "10.0.8.9")
		if err := k3s.Through(nil, theCluster()).AddNode(within(t, time.Minute), badAddrHost, model.Node{
			Name:           unique("badip"),
			ControlPlane:   true,
			PrivateAddress: badIP,
			Interface:      "ens10",
			MemoryMiB:      2048,
		}, func(orchestrator.Progress) {}); err == nil || len(badAddrHost.commands()) != 0 {
			t.Errorf("AddNode with invalid or overlapping PrivateAddress %q = %v (cmds=%v), want refusal with zero host commands", badIP, err, badAddrHost.commands())
		}
	}

	workerName := unique("npw")
	workerHost := aHost(t, "10.0.8.10")
	reconciledBeforeInstall := true
	workerHost.onStart = func() {
		for _, app := range []model.App{app1, app2} {
			got := exceptOf(app)
			if !slices.Contains(got, "10.0.8.10/32") || !slices.Contains(got, "198.51.100.10/32") {
				reconciledBeforeInstall = false
			}
		}
		registers(t, workerName, "10.0.8.10", "198.51.100.10")
	}
	t.Cleanup(func() { admin.CoreV1().Nodes().Delete(context.Background(), workerName, metav1.DeleteOptions{}) })
	workerNode := model.Node{
		Name:           workerName,
		PrivateAddress: netip.MustParseAddr("10.0.8.10"),
		PublicAddress:  netip.MustParseAddr("198.51.100.10"),
		Interface:      "ens10",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		RegistryTLS:    testRegistryTLS(),
	}
	if err := b.AddNode(within(t, time.Minute), workerHost, workerNode, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("AddNode(%s): %v", workerName, err)
	}
	if !reconciledBeforeInstall {
		t.Errorf("AddNode did not reconcile app NetworkPolicies before starting k3s-agent on %s", workerName)
	}
	for _, app := range []model.App{app1, app2} {
		got := exceptOf(app)
		if !slices.Contains(got, "10.0.8.10/32") || !slices.Contains(got, "198.51.100.10/32") {
			t.Errorf("after AddNode, %s except = %v, want 10.0.8.10/32 and 198.51.100.10/32", app.Ref(), got)
		}
	}

	failedName := unique("npfail")
	failedCP := aHost(t, "10.0.0.2")
	releaseDeny := denyIssuerApplies(t)
	failedHost := aHost(t, "10.0.8.11")
	failedHost.onStart = func() { registers(t, failedName, "10.0.8.11", "198.51.100.11") }
	t.Cleanup(func() { admin.CoreV1().Nodes().Delete(context.Background(), failedName, metav1.DeleteOptions{}) })
	failedNode := model.Node{
		Name:           failedName,
		PrivateAddress: netip.MustParseAddr("10.0.8.11"),
		PublicAddress:  netip.MustParseAddr("198.51.100.11"),
		Interface:      "ens10",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		RegistryTLS:    testRegistryTLS(),
	}
	err := k3s.Through(failedCP, theCluster()).AddNode(within(t, time.Minute), failedHost, failedNode, func(orchestrator.Progress) {})
	releaseDeny()
	if err == nil {
		t.Fatalf("AddNode(%s) with denied issuer write succeeded, want error", failedName)
	}
	for _, app := range []model.App{app1, app2} {
		got := exceptOf(app)
		if slices.Contains(got, "10.0.8.11/32") || slices.Contains(got, "198.51.100.11/32") {
			t.Errorf("after failed AddNode undo, %s except = %v still has failed node IPs", app.Ref(), got)
		}
		if !slices.Contains(got, "10.0.8.10/32") || !slices.Contains(got, "198.51.100.10/32") {
			t.Errorf("after failed AddNode undo, %s except = %v lost live worker IPs", app.Ref(), got)
		}
	}

	if err := b.RemoveNode(within(t, time.Minute), workerName, nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("RemoveNode(%s): %v", workerName, err)
	}
	for _, app := range []model.App{app1, app2} {
		got := exceptOf(app)
		if slices.Contains(got, "10.0.8.10/32") || slices.Contains(got, "198.51.100.10/32") {
			t.Errorf("after RemoveNode, %s except = %v still has removed node IPs", app.Ref(), got)
		}
	}
}
