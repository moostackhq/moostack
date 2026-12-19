package k3s

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
)

func TestCreateAndDeleteJoinTokenSatisfiesVAPWithoutGetOrList(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	b.api.config.CAData = []byte("-----BEGIN CERTIFICATE-----\nFAKE-CLUSTER-CA\n-----END CERTIFICATE-----\n")

	// Guard: CreateJoinToken must NEVER GET or LIST kube-system secrets.
	var mu sync.Mutex
	var forbiddenCalls []string
	s.onGet = func(_ *fakeClusterServer, key string, _ *unstructured.Unstructured) (int, any, bool) {
		if strings.HasPrefix(key, "/secrets/kube-system/") {
			mu.Lock()
			forbiddenCalls = append(forbiddenCalls, key)
			mu.Unlock()
			return http.StatusForbidden, map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "Forbidden", "code": 403}, true
		}
		return 0, nil, false
	}

	// Reject out-of-range TTLs.
	if _, err := b.CreateJoinToken(t.Context(), -time.Minute); err == nil {
		t.Fatal("CreateJoinToken(-1m) succeeded, want error")
	}
	if _, err := b.CreateJoinToken(t.Context(), 500*time.Millisecond); err == nil {
		t.Fatal("CreateJoinToken(500ms) succeeded, want error")
	}
	if _, err := b.CreateJoinToken(t.Context(), 2*time.Hour); err == nil {
		t.Fatal("CreateJoinToken(2h) succeeded, want error")
	}

	jt, err := b.CreateJoinToken(t.Context(), 15*time.Minute)
	if err != nil {
		t.Fatalf("CreateJoinToken(15m): %v", err)
	}
	if len(jt.ID) != 6 {
		t.Fatalf("join token ID = %q, want 6 chars", jt.ID)
	}
	if jt.ExpiresAt.Before(time.Now().Add(14*time.Minute)) || jt.ExpiresAt.After(time.Now().Add(16*time.Minute)) {
		t.Fatalf("ExpiresAt = %v, want ~15m from now", jt.ExpiresAt)
	}

	// Verify K10<sha256(CAData)>::<id>.<secret> format.
	wantHash := sha256.Sum256(b.api.config.CAData)
	prefix, rest, ok := strings.Cut(jt.Token, "::")
	if !ok || prefix != "K10"+hex.EncodeToString(wantHash[:]) {
		t.Fatalf("token prefix = %q (ok=%v), want K10%s", prefix, ok, hex.EncodeToString(wantHash[:]))
	}
	idPart, secretPart, ok := strings.Cut(rest, ".")
	if !ok || idPart != jt.ID || len(secretPart) != 16 {
		t.Fatalf("token payload = %q, want %s.<16-char>", rest, jt.ID)
	}

	// Verify the bootstrap token Secret matches the validating admission policy constraints.
	secObj := s.get(fakeObjKey("", "secrets", kubeSystemNamespace, "bootstrap-token-"+jt.ID))
	if secObj == nil {
		t.Fatalf("Secret/kube-system/bootstrap-token-%s not created", jt.ID)
	}
	secType, _, _ := unstructured.NestedString(secObj.Object, "type")
	if secType != string(corev1.SecretTypeBootstrapToken) {
		t.Fatalf("Secret type = %q, want %q", secType, corev1.SecretTypeBootstrapToken)
	}
	dataMap, _, _ := unstructured.NestedStringMap(secObj.Object, "data")
	wantFixed := map[string]string{
		"token-id":                       base64.StdEncoding.EncodeToString([]byte(jt.ID)),
		"token-secret":                   base64.StdEncoding.EncodeToString([]byte(secretPart)),
		"usage-bootstrap-authentication": "dHJ1ZQ==",
		"usage-bootstrap-signing":        "dHJ1ZQ==",
		"auth-extra-groups":              "c3lzdGVtOmJvb3RzdHJhcHBlcnM6azNzOmRlZmF1bHQtbm9kZS10b2tlbg==",
	}
	for k, want := range wantFixed {
		if got := dataMap[k]; got != want {
			t.Errorf("Secret data[%q] = %q, want %q", k, got, want)
		}
	}
	if len(dataMap["expiration"]) < 28 {
		t.Errorf("Secret data[expiration] = %q (len=%d), want >=28 base64 chars", dataMap["expiration"], len(dataMap["expiration"]))
	}

	// DeleteJoinToken rejects arbitrary secret names.
	for _, bad := range []string{"", "hcloud-csi-token", "abc12", "ABC123", "../etc", "abc1234"} {
		if err := b.DeleteJoinToken(t.Context(), bad); err == nil {
			t.Errorf("DeleteJoinToken(%q) succeeded, want validation error", bad)
		}
	}

	// DeleteJoinToken deletes bootstrap-token-<id> and is idempotent.
	if err := b.DeleteJoinToken(t.Context(), jt.ID); err != nil {
		t.Fatalf("DeleteJoinToken(%q): %v", jt.ID, err)
	}
	if secObj := s.get(fakeObjKey("", "secrets", kubeSystemNamespace, "bootstrap-token-"+jt.ID)); secObj != nil {
		t.Fatalf("Secret/bootstrap-token-%s still exists after DeleteJoinToken", jt.ID)
	}
	if err := b.DeleteJoinToken(t.Context(), jt.ID); err != nil {
		t.Fatalf("second DeleteJoinToken(%q) failed: %v", jt.ID, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(forbiddenCalls) > 0 {
		t.Fatalf("CreateJoinToken/DeleteJoinToken issued forbidden GET/LIST on kube-system secrets: %v", forbiddenCalls)
	}
}

func TestDrainUncordonDeleteAndNodeVolumes(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	// Seed control plane node + worker node + local PV on worker.
	cpNode := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]any{
			"name":   "node1",
			"labels": map[string]any{controlPlaneRoleLabel: "true"},
		},
		"status": map[string]any{
			"addresses":  []any{map[string]any{"type": "InternalIP", "address": "10.0.1.2"}},
			"conditions": []any{map[string]any{"type": "Ready", "status": "True"}},
		},
	}}
	wNode := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata":   map[string]any{"name": "node2", "uid": "uid-node2"},
		"status": map[string]any{
			"addresses":  []any{map[string]any{"type": "InternalIP", "address": "10.0.1.3"}},
			"conditions": []any{map[string]any{"type": "Ready", "status": "True"}},
		},
	}}
	pv := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "PersistentVolume",
		"metadata":   map[string]any{"name": "pvc-local-1"},
		"spec": map[string]any{
			"nodeAffinity": map[string]any{
				"required": map[string]any{
					"nodeSelectorTerms": []any{map[string]any{
						"matchExpressions": []any{map[string]any{
							"key":      corev1.LabelHostname,
							"operator": "In",
							"values":   []any{"node2"},
						}},
					}},
				},
			},
		},
	}}
	s.put(cpNode)
	s.put(wNode)
	s.put(pv)

	vols, err := b.NodeVolumes(t.Context(), "node2")
	if err != nil {
		t.Fatalf("NodeVolumes(node2): %v", err)
	}
	if !slices.Equal(vols, []string{"pvc-local-1"}) {
		t.Fatalf("NodeVolumes(node2) = %v, want [pvc-local-1]", vols)
	}

	err = b.DrainNode(t.Context(), "node2", orchestrator.RemoveOptions{}, nil)
	var ve *orchestrator.VolumesError
	if !errors.As(err, &ve) || ve.Node != "node2" || !slices.Equal(ve.Volumes, []string{"pvc-local-1"}) {
		t.Fatalf("DrainNode(LoseVolumes=false) = %v, want VolumesError for node2/pvc-local-1", err)
	}

	if err := b.DrainNode(t.Context(), "node2", orchestrator.RemoveOptions{LoseVolumes: true}, nil); err != nil {
		t.Fatalf("DrainNode(LoseVolumes=true): %v", err)
	}
	n2 := s.get(fakeObjKey("", "nodes", "", "node2"))
	unsched, _, _ := unstructured.NestedBool(n2.Object, "spec", "unschedulable")
	if !unsched {
		t.Fatal("node2 not cordoned after DrainNode")
	}

	if err := b.UncordonNode(t.Context(), "node2"); err != nil {
		t.Fatalf("UncordonNode: %v", err)
	}
	n2 = s.get(fakeObjKey("", "nodes", "", "node2"))
	unsched, _, _ = unstructured.NestedBool(n2.Object, "spec", "unschedulable")
	if unsched {
		t.Fatal("node2 still cordoned after UncordonNode")
	}

	if err := b.DeleteNode(t.Context(), "node2", nil); err != nil {
		t.Fatalf("DeleteNode: %v", err)
	}
	if s.get(fakeObjKey("", "nodes", "", "node2")) != nil {
		t.Fatal("node2 still present after DeleteNode")
	}
}

type fakeJoinHost struct {
	mu      sync.Mutex
	files   map[string]string
	cmds    []string
	failCmd string
}

func (h *fakeJoinHost) Run(_ context.Context, cmd string, _ io.Reader) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cmds = append(h.cmds, cmd)
	if h.failCmd != "" && strings.Contains(cmd, h.failCmd) {
		return "", errors.New("simulated failure")
	}
	return "", nil
}

func (h *fakeJoinHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return h.Run(ctx, cmd, nil)
}

func (h *fakeJoinHost) Upload(_ context.Context, file string, r io.Reader, _ fs.FileMode) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.files == nil {
		h.files = map[string]string{}
	}
	h.files[file] = string(b)
	return nil
}

func (h *fakeJoinHost) DialTCP(context.Context, string) (net.Conn, error) {
	return nil, errors.New("not implemented")
}

func TestJoinNodeUsesBootstrapBundleWithoutControlPlaneSSH(t *testing.T) {
	t.Parallel()
	_, b := newFakeClusterServer(t)
	if b.host != nil {
		t.Fatal("expected nil control plane SSH host")
	}

	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.1.2"))
	if err != nil {
		t.Fatal(err)
	}
	nodeTLS := &model.RegistryTLS{
		CACert:     pki.CACert,
		ClientCert: pki.NodeCert,
		ClientKey:  pki.NodeKey,
	}
	bundle := model.JoinBundle{
		EngineVersion: DefaultVersion,
		ControlPlane:  netip.MustParseAddr("10.0.1.2"),
		Token:         "K10deadbeef::abc123.0123456789abcdef",
		Registry:      "moostack.local",
		RegistryPort:  5000,
		RegistryTLS:   nodeTLS,
	}
	worker := model.Node{
		Name:           "node2",
		PrivateAddress: netip.MustParseAddr("10.0.1.3"),
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}

	host := &fakeJoinHost{}
	if err := b.JoinNode(t.Context(), host, worker, bundle, nil); err != nil {
		t.Fatalf("JoinNode: %v", err)
	}
	cfg := host.files[configFile]
	if !strings.Contains(cfg, "token: K10deadbeef::abc123.0123456789abcdef") {
		t.Errorf("config.yaml missing bootstrap token:\n%s", cfg)
	}
	if !strings.Contains(cfg, "server: https://10.0.1.2:6443") {
		t.Errorf("config.yaml missing server address:\n%s", cfg)
	}
	if host.files[registryCACertFile] == "" || host.files[registryCertFile] == "" || host.files[registryKeyFile] == "" {
		t.Error("JoinNode did not upload Zot mTLS pull credentials")
	}

	// Start failure triggers uninstall rollback on worker host.
	failHost := &fakeJoinHost{failCmd: "systemctl start k3s-agent"}
	if err := b.JoinNode(t.Context(), failHost, worker, bundle, nil); err == nil {
		t.Fatal("JoinNode with failing start succeeded, want error")
	}
	if !slices.ContainsFunc(failHost.cmds, func(c string) bool { return strings.Contains(c, "k3s-agent-uninstall.sh") }) {
		t.Errorf("JoinNode did not run uninstall cleanup on failure; cmds=%v", failHost.cmds)
	}
	// Nil host and invalid payload inputs are rejected.
	if err := b.JoinNode(t.Context(), nil, worker, bundle, nil); err == nil {
		t.Fatal("JoinNode(nil host) succeeded, want error")
	}
	badNoIface := worker
	badNoIface.Interface = ""
	if _, err := b.RenderWorkerJoinPayload(badNoIface, bundle); err == nil {
		t.Fatal("RenderWorkerJoinPayload(empty interface) succeeded, want error")
	}
	badPublicPriv := worker
	badPublicPriv.PrivateAddress = netip.MustParseAddr("198.51.100.10")
	if _, err := b.RenderWorkerJoinPayload(badPublicPriv, bundle); err == nil {
		t.Fatal("RenderWorkerJoinPayload(public IP as private) succeeded, want error")
	}
}

func TestRenderWorkerJoinScriptAndPayloadNoInsecureCurl(t *testing.T) {
	t.Parallel()
	_, b := newFakeClusterServer(t)

	caPEM, _, err := generatePrivateServerTLS(netip.MustParseAddr("10.0.1.2"))
	if err != nil {
		t.Fatal(err)
	}
	validCfg := model.WorkerJoinScriptConfig{
		EngineVersion:  DefaultVersion,
		ControlPlane:   netip.MustParseAddr("10.0.1.2"),
		NodeName:       "node2",
		PrivateAddress: netip.MustParseAddr("10.0.1.3"),
		ServerURL:      "https://10.0.1.2",
		ConnectTo:      "console.example.test:443:10.0.1.2:443",
		ServerCACert:   string(caPEM),
		JoinID:         "abc123",
		JoinSecret:     "secret-pull-token",
	}
	script, err := b.RenderWorkerJoinScript(validCfg)
	if err != nil {
		t.Fatalf("RenderWorkerJoinScript: %v", err)
	}
	for _, forbidden := range []string{"curl -k", "curl -sk", "--insecure", `-H "Authorization: Bearer`} {
		if strings.Contains(script, forbidden) {
			t.Errorf("join script must not contain %q", forbidden)
		}
	}
	for _, want := range []string{
		"umask 077",
		"--cacert",
		"--connect-timeout 15",
		"-K \"$AUTH_CFG\"",
		"trap - EXIT INT TERM",
		"for c in curl flock ip base64 awk;",
		"/api/v1/nodes/join/$JOIN_ID/prepare",
		"/api/v1/nodes/join/$JOIN_ID/complete",
		"/api/v1/nodes/join/$JOIN_ID/fail",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("join script missing %q", want)
		}
	}
	cmd := exec.Command("sh", "-n")
	cmd.Stdin = strings.NewReader(script)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("sh -n rejected join script: %v\n%s", err, out)
	}

	// Reject malformed script inputs fail-closed.
	badCases := map[string]func(*model.WorkerJoinScriptConfig){
		"http scheme":    func(c *model.WorkerJoinScriptConfig) { c.ServerURL = "http://10.0.1.2" },
		"url userinfo":   func(c *model.WorkerJoinScriptConfig) { c.ServerURL = "https://u:p@10.0.1.2" },
		"bad join id":    func(c *model.WorkerJoinScriptConfig) { c.JoinID = "../evil" },
		"bad secret":     func(c *model.WorkerJoinScriptConfig) { c.JoinSecret = "a\nb" },
		"bad connect-to": func(c *model.WorkerJoinScriptConfig) { c.ConnectTo = "bad host" },
		"bad ca pem":     func(c *model.WorkerJoinScriptConfig) { c.ServerCACert = "not-a-cert" },
	}
	for name, mutate := range badCases {
		cfg := validCfg
		mutate(&cfg)
		if _, err := b.RenderWorkerJoinScript(cfg); err == nil {
			t.Errorf("RenderWorkerJoinScript(%s) succeeded, want error", name)
		}
	}
	if cmdStr := b.NodeUninstallCommand(); !strings.Contains(cmdStr, "k3s-agent-uninstall.sh") || !strings.Contains(cmdStr, "exit $rc") {
		t.Errorf("NodeUninstallCommand() = %q, want k3s-agent-uninstall.sh with exit status preservation", cmdStr)
	}
}

func TestPrivateServerTLSCertAndCAForPrivateOnlyCluster(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	// Private-only control plane node + moostack-system namespace.
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace",
		"metadata": map[string]any{"name": systemNamespace},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]any{
			"name":   "node1",
			"labels": map[string]any{controlPlaneRoleLabel: "true"},
		},
		"status": map[string]any{
			"addresses":  []any{map[string]any{"type": "InternalIP", "address": "10.0.1.2"}},
			"conditions": []any{map[string]any{"type": "Ready", "status": "True"}},
		},
	}})

	s.onGet = func(_ *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == fakeObjKey("apps", "deployments", systemNamespace, consoleName) && obj != nil {
			cp := obj.DeepCopy()
			_ = unstructured.SetNestedField(cp.Object, obj.GetGeneration(), "status", "observedGeneration")
			_ = unstructured.SetNestedField(cp.Object, int64(1), "status", "availableReplicas")
			_ = unstructured.SetNestedField(cp.Object, int64(1), "status", "readyReplicas")
			_ = unstructured.SetNestedField(cp.Object, int64(1), "status", "updatedReplicas")
			_ = unstructured.SetNestedField(cp.Object, int64(1), "status", "replicas")
			return http.StatusOK, cp.Object, true
		}
		return 0, nil, false
	}

	if err := b.RunConsole(t.Context(), model.ConsoleSpec{
		Version: "v0.1.0",
		Image:   "ghcr.io/moostackhq/server:v0.1.0",
	}, []netip.Addr{netip.MustParseAddr("10.0.1.2")}, nil); err != nil {
		t.Fatalf("RunConsole(private-only): %v", err)
	}

	sec := s.get(fakeObjKey("", "secrets", systemNamespace, serverPrivateTLSSecretName))
	if sec == nil {
		t.Fatal("Secret/moostack-system/tls-server-private not created")
	}
	caPEM, err := b.ServerTLSCA(t.Context())
	if err != nil || caPEM == "" {
		t.Fatalf("ServerTLSCA() = (%q, %v), want non-empty PEM", caPEM, err)
	}
	block, _ := pem.Decode([]byte(caPEM))
	if block == nil {
		t.Fatalf("ServerTLSCA PEM invalid:\n%s", caPEM)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parsing ServerTLSCA cert: %v", err)
	}
	if len(cert.IPAddresses) != 1 || cert.IPAddresses[0].String() != "10.0.1.2" {
		t.Errorf("ServerTLSCA IP SANs = %v, want [10.0.1.2]", cert.IPAddresses)
	}
	store := s.get(fakeObjKey("traefik.io", "tlsstores", systemNamespace, tlsStoreDefaultName))
	if store == nil {
		t.Fatal("TLSStore/default not created for private-only cluster")
	}
	secName, _, _ := unstructured.NestedString(store.Object, "spec", "defaultCertificate", "secretName")
	if secName != serverPrivateTLSSecretName {
		t.Errorf("TLSStore/default secretName = %q, want %q", secName, serverPrivateTLSSecretName)
	}

	// Re-running RunConsole preserves the existing certificate.
	if err := b.RunConsole(t.Context(), model.ConsoleSpec{
		Version: "v0.2.0",
		Image:   "ghcr.io/moostackhq/server:v0.2.0",
	}, []netip.Addr{netip.MustParseAddr("10.0.1.2")}, nil); err != nil {
		t.Fatalf("second RunConsole: %v", err)
	}
	caPEM2, err := b.ServerTLSCA(t.Context())
	if err != nil || caPEM2 != caPEM {
		t.Fatalf("RunConsole rotated tls-server-private unexpectedly")
	}
}
