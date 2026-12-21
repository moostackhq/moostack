package cli

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/dnslookup"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
	"github.com/moostackhq/moostack/internal/tui"
)

func TestClusterExportAndApplyServerRoundTripDirectAndSSH(t *testing.T) {
	defs := defaults.Load()

	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer: true,
			StorageProviders: []model.StorageProviderSpec{
				{Name: "local", BuiltIn: true},
				{
					Name:      "block",
					BuiltIn:   false,
					Versioned: true,
					BackendOptions: []model.StorageOptionSpec{
						{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
					},
					Credentials: []model.StorageCredentialSpec{
						{Name: "token", DefaultSecretKey: "BLOCK_TOKEN", Required: true, Prompt: "Block API token"},
					},
				},
			},
		},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "node2",
		ControlPlane:   false,
		PrivateAddress: netip.MustParseAddr("10.0.0.11"),
		Architecture:   "arm64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.RunConsole(t.Context(), model.ConsoleSpec{
		Version: defs.Components.Server,
		Image:   "ghcr.io/moostackhq/server:" + defs.Components.Server,
	}, []netip.Addr{netip.MustParseAddr("10.0.0.10")}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "cli-cluster.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	now := time.Now().UTC()
	if _, err := st.PutClusterState(t.Context(), store.ClusterRecord{
		Ref: "prod",
		Engine: store.EngineSpec{
			Type:    defs.Engine.Type,
			Version: defs.Engine.Version,
		},
		Components: map[string]string{
			"server":       defs.Components.Server,
			"zot":          defs.Components.Zot,
			"cert_manager": defs.Components.CertManager,
		},
		UpdatedAt: now,
	}, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "node1",
		ControlPlane:   true,
		Target:         "root@h1",
		PrivateAddress: "10.0.0.10",
		PublicAddress:  "192.0.2.10",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "node2",
		ControlPlane:   false,
		Target:         "",
		PrivateAddress: "10.0.0.11",
		Architecture:   "arm64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}

	svc := server.NewServiceWithOptions(orch, st, "boot-cli-cluster")
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(t.Context(), "cli-direct", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(svc, authSvc)
	ts := httptest.NewTLSServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})
	leaf, err := x509.ParseCertificate(ts.TLS.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	pin := apiclient.CertFingerprint(leaf)

	op, _, err := svc.ApplyCluster(t.Context(), server.ClusterApplyRequest{
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 1,
		Spec: server.ClusterDesiredSpec{
			Ref:      "prod",
			Engine:   store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
			Domain:   "console-edited.example.com",
			ACME:     model.ACMEConfig{Email: "console@example.com"},
			Features: model.ClusterFeatures{MetricsServer: true},
			Storage: server.ClusterStorageSpec{
				Default: "block",
				Providers: map[string]server.ClusterStorageProviderSpec{
					"block": {
						Version: "v2.25.0",
						Values:  map[string]string{"token": "${secrets.BLOCK_TOKEN}", "fs": "xfs"},
					},
				},
			},
			Components: server.ClusterComponentsSpec{MetricsServer: "v0.8.1"},
		},
		StorageCredentials: map[string]map[string]string{
			"block": {"token": "console-block-secret-1"},
		},
	})
	if err != nil {
		t.Fatalf("Console ApplyCluster: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := svc.GetOperation(t.Context(), op.ID)
		if cur.Status.Terminal() {
			if cur.Status != store.OpSucceeded {
				t.Fatalf("Console ApplyCluster op failed: %+v", cur)
			}
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	home := t.TempDir()
	workDir := filepath.Join(home, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MOOCTL_TOKEN", tok)
	t.Setenv("MOOCTL_CERT_PIN", pin)

	runDirect := func(args ...string) (string, string, error) {
		var stdout, stderr bytes.Buffer
		env := Env{
			Home:      home,
			ConfigDir: filepath.Join(home, ".config"),
			CacheDir:  filepath.Join(home, ".cache"),
			Dir:       workDir,
			LocalUser: "op",
			Stdout:    &stdout,
			Stderr:    &stderr,
			Root:      filepath.Join(home, "clusters"),
			Exit:      func(int) {},
			Lookup: func(_ context.Context, host string) ([]netip.Addr, error) {
				if host == "console.cli-updated.example.com" {
					return []netip.Addr{netip.MustParseAddr("192.0.2.10")}, nil
				}
				return nil, nil
			},
		}
		err := New(env).Run(t.Context(), append([]string{"mooctl", "--server", ts.URL}, args...))
		return stdout.String(), stderr.String(), err
	}

	exportFile := filepath.Join(workDir, "cluster.yaml")
	_, stderr, err := runDirect("cluster", "export", "-o", exportFile)
	if err != nil {
		t.Fatalf("cluster export: %v\nstderr:\n%s", err, stderr)
	}
	raw, err := os.ReadFile(exportFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "console-block-secret-1") {
		t.Fatalf("cluster export leaked plaintext secret:\n%s", string(raw))
	}
	if !strings.Contains(string(raw), "${secrets.BLOCK_TOKEN}") {
		t.Fatalf("cluster export missing secret ref:\n%s", string(raw))
	}
	parsed, err := clusterdir.ParseCluster(raw)
	if err != nil {
		t.Fatalf("ParseCluster(exported): %v\n%s", err, string(raw))
	}
	if parsed.Nodes["node2"].Target != "" {
		t.Fatalf("UI-enrolled worker target = %q, want empty", parsed.Nodes["node2"].Target)
	}

	stdout, stderr, err := runDirect("cluster", "apply", "--dry-run", "-f", exportFile)
	if err != nil {
		t.Fatalf("round-trip cluster apply --dry-run: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "up to date") {
		t.Fatalf("round-trip stdout = %q (stderr=%q), want up to date", stdout, stderr)
	}

	var savedOut, savedErr bytes.Buffer
	savedCfgDir := filepath.Join(home, ".config", "moostack")
	if err := apiclient.SaveCredentials(savedCfgDir, apiclient.Credentials{
		Active: ts.URL,
		Servers: map[string]apiclient.ServerAuth{
			ts.URL: {URL: ts.URL, Token: tok, CertPin: pin},
		},
	}); err != nil {
		t.Fatal(err)
	}
	savedEnv := Env{
		Home:      home,
		ConfigDir: savedCfgDir,
		CacheDir:  filepath.Join(home, ".cache"),
		Dir:       workDir,
		LocalUser: "op",
		Stdout:    &savedOut,
		Stderr:    &savedErr,
		Root:      filepath.Join(home, "clusters"),
		Exit:      func(int) {},
	}
	if err := New(savedEnv).Run(t.Context(), []string{"mooctl", "cluster", "apply", "--dry-run"}); err != nil {
		t.Fatalf("saved-login cluster apply --dry-run without --server/-f: %v\nstderr:\n%s", err, savedErr.String())
	}
	if !strings.Contains(savedOut.String(), "up to date") {
		t.Fatalf("saved-login stdout = %q, want up to date", savedOut.String())
	}

	edited := strings.Replace(string(raw), "console-edited.example.com", "cli-updated.example.com", 1)
	if err := os.WriteFile(exportFile, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	_, stderr, err = runDirect("cluster", "apply", "--dry-run", "-f", exportFile)
	if err != nil {
		t.Fatalf("edited dry-run: %v\nstderr:\n%s", err, stderr)
	}
	for _, want := range []string{"console-edited.example.com", "cli-updated.example.com", "Console"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("dry-run plan missing %q:\n%s", want, stderr)
		}
	}

	stdout, stderr, err = runDirect("cluster", "apply", "-y", "-f", exportFile)
	if err != nil {
		t.Fatalf("direct cluster apply -y: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "Applied cluster prod") {
		t.Errorf("direct apply stdout = %q, want Applied cluster prod", stdout)
	}
	live, err := orch.ClusterState(t.Context())
	if err != nil || live.Domain != "cli-updated.example.com" {
		t.Fatalf("live domain after direct apply = %q (err=%v), want cli-updated.example.com", live.Domain, err)
	}

	serverBump := strings.Replace(edited, "metrics_server: v0.8.1", "metrics_server: v0.8.1\n  server: v9.9.9", 1)
	if err := os.WriteFile(exportFile, []byte(serverBump), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runDirect("cluster", "apply", "--dry-run", "-f", exportFile); err == nil || !strings.Contains(err.Error(), "SSH") {
		t.Fatalf("direct apply components.server upgrade err = %v, want SSH requirement error", err)
	}

	nodeAdd := edited + "  node3:\n    target: root@h3\n"
	if err := os.WriteFile(exportFile, []byte(nodeAdd), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runDirect("cluster", "apply", "--dry-run", "-f", exportFile); err == nil || !strings.Contains(err.Error(), "SSH") {
		t.Fatalf("direct apply node addition err = %v, want SSH requirement error", err)
	}

	if _, _, err := runDirect("cluster", "apply", "--dry-run", "-c", "prod", "-f", exportFile); err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("-c + -f err = %v, want conflict error", err)
	}
	if _, _, err := runDirect("cluster", "apply", "--dry-run", "--unreachable", "-f", exportFile); err == nil || !strings.Contains(err.Error(), "SSH") {
		t.Fatalf("--unreachable under --server err = %v, want SSH error", err)
	}
	if _, _, err := runDirect("cluster", "export", "-o", ""); err == nil || !strings.Contains(err.Error(), "--output is empty") {
		t.Fatalf("export -o '' err = %v, want non-empty path error", err)
	}

	noStorageYAML := "version: \"1.0\"\nref: prod\nengine:\n  type: " + defs.Engine.Type + "\n  version: " + defs.Engine.Version + "\ndomain: cli-updated.example.com\n"
	if err := os.WriteFile(exportFile, []byte(noStorageYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, stderr, err := runDirect("cluster", "apply", "-y", "-f", exportFile); err != nil {
		t.Fatalf("remove block storage: %v\n%s", err, stderr)
	}
	if err := os.WriteFile(exportFile, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runDirect("cluster", "apply", "--dry-run", "-f", exportFile); err == nil || !strings.Contains(err.Error(), "BLOCK_TOKEN") {
		t.Fatalf("re-adding block without local secret store err = %v, want missing BLOCK_TOKEN error", err)
	}
}

func TestClusterExportAndApplyOverSSHWithConsoleEditsAndSecretConflict(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

	const tok1 = "hc_local_old_token_1111"
	const tok2 = "hc_console_rotated_2222"
	enableHetznerStorage(t, c, home, key, tok1)

	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := c.ensureStateStore(t.Context(), d.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	curState, err := st.GetClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	svc := server.NewServiceWithOptions(c.orch, st, "boot-console-edit")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	spec := server.ClusterDesiredSpecFromCluster(d.Cluster)
	spec.Domain = "console-ssh.example.com"
	op, _, err := svc.ApplyCluster(t.Context(), server.ClusterApplyRequest{
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: curState.Revision,
		Spec:                    spec,
		StorageCredentials: map[string]map[string]string{
			"hetzner": {"token": tok2},
		},
	})
	if err != nil {
		t.Fatalf("Console ApplyCluster: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := svc.GetOperation(t.Context(), op.ID)
		if cur.Status.Terminal() {
			if cur.Status != store.OpSucceeded {
				t.Fatalf("Console ApplyCluster failed: %+v", cur)
			}
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	exportedOut, exportErrOut, err := runStorageCmd(t, c, home, nil, nil, "cluster", "export")
	if err != nil {
		t.Fatalf("SSH cluster export: %v\n%s", err, exportErrOut)
	}
	if strings.Contains(exportedOut, tok2) || strings.Contains(exportedOut, tok1) {
		t.Fatalf("SSH cluster export leaked plaintext token:\n%s", exportedOut)
	}
	if !strings.Contains(exportedOut, "console-ssh.example.com") || !strings.Contains(exportedOut, "${secrets.HCLOUD_TOKEN}") {
		t.Fatalf("SSH cluster export missing domain or secret ref:\n%s", exportedOut)
	}

	_, dryStderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "--dry-run")
	if err != nil {
		t.Fatalf("SSH cluster apply --dry-run with secret conflict: %v\n%s", err, dryStderr)
	}
	for _, want := range []string{"Console", "console-ssh.example.com", "~ hetzner:", "token updated"} {
		if !strings.Contains(dryStderr, want) {
			t.Errorf("dry-run stderr missing %q:\n%s", want, dryStderr)
		}
	}

	missingRefYAML := strings.Replace(exportedOut, "${secrets.HCLOUD_TOKEN}", "${secrets.MISSING_TOKEN}", 1)
	if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(missingRefYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "--dry-run"); err == nil || !strings.Contains(err.Error(), "MISSING_TOKEN") {
		t.Fatalf("missing key in existing local secret store err = %v, want MISSING_TOKEN error", err)
	}

	if err := os.Remove(filepath.Join(dir, "secrets", "cluster.enc.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(exportedOut), 0o644); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "export from server and drop local secret store")
	if _, err := secretstore.Unlock(filepath.Join(dir, "secrets", "cluster.enc.yaml"), secretstore.KeyOptions{KeyFile: key}); err == nil {
		t.Fatal("expected local secret store to be removed")
	}
	noOpOut, noOpErr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "apply", "--dry-run")
	if err != nil {
		t.Fatalf("SSH round-trip dry-run without local age store: %v\n%s", err, noOpErr)
	}
	if !strings.Contains(noOpOut, "up to date") {
		t.Fatalf("SSH round-trip stdout = %q (stderr=%q), want up to date", noOpOut, noOpErr)
	}

	c.dns["console.before-confirm.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
	toctouYAML := strings.Replace(exportedOut, "console-ssh.example.com", "before-confirm.example.com", 1)
	if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(toctouYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	var promptOut bytes.Buffer
	mutatingTerm := &probeTerminal{
		out: &promptOut,
		readLine: func() (string, error) {
			edited := strings.Replace(exportedOut, "console-ssh.example.com", "concurrent-edit.example.com", 1)
			_ = os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(edited), 0o644)
			return "y", nil
		},
	}
	if _, _, err := runStorageCmd(t, c, home, nil, mutatingTerm, "cluster", "apply"); err == nil || !strings.Contains(err.Error(), "changed during confirmation") {
		t.Fatalf("concurrent cluster.yaml edit during confirmation err = %v, want changed during confirmation", err)
	}
	liveAfter, err := c.orch.ClusterState(t.Context())
	if err != nil || liveAfter.Domain != "console-ssh.example.com" {
		t.Fatalf("domain changed despite confirmation TOCTOU refusal: domain=%q err=%v", liveAfter.Domain, err)
	}

	if shouldUseServerClusterApply(
		&clusterdir.Dir{Cluster: clusterdir.Cluster{
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Nodes:  map[string]clusterdir.DeclaredNode{"node2": {Target: "root@h2"}},
		}},
		cluster.State{
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Nodes:  []cluster.Node{{Name: "node2", Target: ""}},
		},
		true,
		&cli.Command{},
	) {
		t.Fatal("shouldUseServerClusterApply returned true when setting SSH target on a targetless node")
	}
}

func TestServerClusterApplyDomainDNSWaitForLoginAndRollback(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	delete(c.dns, "console.c1.example.com")

	if err := prodDir(t, home).SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err == nil || !strings.Contains(err.Error(), "console.c1.example.com doesn't resolve") || !strings.Contains(err.Error(), "*.c1.example.com  A  192.0.2.10") {
		t.Fatalf("unresolved domain err = %v\nstderr:\n%s", err, stderr)
	}
	if live, lerr := c.orch.ClusterState(t.Context()); lerr != nil || live.Domain != "" {
		t.Fatalf("unresolved domain mutated live state: domain=%q err=%v", live.Domain, lerr)
	}

	c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("198.51.100.77")}
	_, dryStderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "--dry-run")
	if err != nil {
		t.Fatalf("dry-run with mismatch IP: %v\n%s", err, dryStderr)
	}
	for _, want := range []string{"Domain: none -> c1.example.com", "198.51.100.77", "do not match any node"} {
		if !strings.Contains(dryStderr, want) {
			t.Errorf("dry-run stderr missing %q:\n%s", want, dryStderr)
		}
	}

	c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
	stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("apply with resolved domain: %v\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "Applied cluster prod") {
		t.Errorf("stdout = %q, want Applied cluster prod", stdout)
	}
	for _, want := range []string{
		"Looking up console.c1.example.com...",
		"Adding the console's route at console.c1.example.com...",
		"Waiting for https://console.c1.example.com/console/login to answer...",
		"Serving the default hosts under c1.example.com...",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("apply stderr missing %q:\n%s", want, stderr)
		}
	}
	if live, lerr := c.orch.ClusterState(t.Context()); lerr != nil || live.Domain != "c1.example.com" {
		t.Fatalf("live domain after apply = %q (err=%v), want c1.example.com", live.Domain, lerr)
	}

	headBefore := headOf(t, home)
	if err := prodDir(t, home).SetDomain("c2.example.com"); err != nil {
		t.Fatal(err)
	}
	unreachable := netip.MustParseAddr("192.0.2.99")
	c.dns["console.c2.example.com"] = []netip.Addr{unreachable}
	c.mu.Lock()
	c.refuses[netip.AddrPortFrom(unreachable, 443).String()] = true
	c.mu.Unlock()

	cancelCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if c.orch.ConsoleHost() == "console.c2.example.com" {
				time.Sleep(50 * time.Millisecond)
				cancel()
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	_, rbStderr, err := runPlanCmd(t, cancelCtx, c, home, home, nil, "cluster", "apply", "-y")
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("apply with unreachable console err = %v, want context.Canceled\n%s", err, rbStderr)
	}
	if !strings.Contains(rbStderr, "Waiting for https://console.c2.example.com/console/login to answer...") {
		t.Errorf("cancelled apply missing wait step:\n%s", rbStderr)
	}
	if !strings.Contains(rbStderr, "Moving the console's route back to console.c1.example.com...") {
		t.Errorf("cancelled apply missing rollback step:\n%s", rbStderr)
	}
	if live, lerr := c.orch.ClusterState(t.Context()); lerr != nil || live.Domain != "c1.example.com" {
		t.Fatalf("live domain after rollback = %q (err=%v), want c1.example.com", live.Domain, lerr)
	}
	if headOf(t, home) != headBefore {
		t.Errorf("cancelled apply committed cluster.yaml: head=%s want %s", headOf(t, home), headBefore)
	}

	if err := prodDir(t, home).SetDomain(""); err != nil {
		t.Fatal(err)
	}
	_, rmStderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("domain removal apply: %v\n%s", err, rmStderr)
	}
	for _, want := range []string{
		"Removing the console's route at console.c1.example.com...",
		"Removing the default hosts...",
	} {
		if !strings.Contains(rmStderr, want) {
			t.Errorf("domain removal stderr missing %q:\n%s", want, rmStderr)
		}
	}
	if strings.Contains(rmStderr, "Looking up") || strings.Contains(rmStderr, "Waiting for https://") {
		t.Errorf("domain removal unexpectedly ran DNS lookup or wait:\n%s", rmStderr)
	}
	if live, lerr := c.orch.ClusterState(t.Context()); lerr != nil || live.Domain != "" {
		t.Fatalf("live domain after removal = %q (err=%v), want empty", live.Domain, lerr)
	}
}

func TestFormatServerClusterPlanWithResolvedAndNodesFromStatus(t *testing.T) {
	t.Parallel()

	nodes := nodesFromStatus(
		[]model.NodeState{{Name: "n1", ControlPlane: true, Address: "fe80::1%eth0"}},
		[]store.NodeRecord{
			{Name: "n1", ControlPlane: true, PrivateAddress: "10.0.0.1", PublicAddress: "192.0.2.10"},
			{Name: "n2", ControlPlane: false, PrivateAddress: "10.0.0.2", PublicAddress: "2001:db8::2%en0"},
		},
	)
	if len(nodes) != 2 || nodes[0].PrivateAddress != netip.MustParseAddr("fe80::1") || nodes[0].PublicAddress != netip.MustParseAddr("192.0.2.10") {
		t.Fatalf("nodesFromStatus[0] = %+v", nodes)
	}
	if nodes[1].PublicAddress != netip.MustParseAddr("2001:db8::2") {
		t.Fatalf("nodesFromStatus[1] = %+v", nodes[1])
	}

	resolved := []netip.Addr{netip.MustParseAddr("192.0.2.10")}
	cases := []struct {
		name string
		from string
		to   string
		warn string
		want []string
	}{
		{
			name: "add",
			to:   "c1.example.com",
			warn: "resolved IPs do not match any node's public or private address",
			want: []string{
				"Domain: none -> c1.example.com",
				"Console URL: https://console.c1.example.com",
				"192.0.2.10",
				"Default hosts: routes with default_host served under *.c1.example.com",
				"Warning: resolved IPs do not match any node's public or private address",
			},
		},
		{
			name: "change",
			from: "c1.example.com",
			to:   "c2.example.com",
			want: []string{
				"Domain: c1.example.com -> c2.example.com",
				"Default hosts: moved from *.c1.example.com to *.c2.example.com",
			},
		},
		{
			name: "remove",
			from: "c1.example.com",
			want: []string{
				"Domain: c1.example.com -> none",
				"Console URL: removed (was https://console.c1.example.com)",
				"Default hosts: removed (was *.c1.example.com)",
			},
		},
		{
			name: "unchanged",
			from: "c1.example.com",
			to:   "c1.example.com",
			want: []string{
				"Domain: c1.example.com",
				"Default hosts: stay under *.c1.example.com",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := formatServerClusterPlanWithResolved(server.ClusterPlanResponse{
				Ref:             "prod",
				ClusterRevision: 3,
				Domain:          &server.PlannedClusterDomain{From: tc.from, To: tc.to},
			}, resolved, tc.warn, false)
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Errorf("%s plan missing %q:\n%s", tc.name, w, out)
				}
			}
		})
	}
}

func TestStreamClusterApplyDomainProbeResilience(t *testing.T) {
	t.Parallel()

	t.Run("retries transient 503 on ReportDomainReady", func(t *testing.T) {
		var attempts atomic.Int32
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) <= 2 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"unavailable","error":"reloading"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer ts.Close()

		pin := apiclient.CertFingerprint(ts.Certificate())
		client, err := apiclient.NewDirect(ts.URL, "tok", pin)
		if err != nil {
			t.Fatal(err)
		}
		if err := reportDomainReadyWithRetry(t.Context(), client, "op-retry", server.DomainReadyRequest{Ready: true}); err != nil {
			t.Fatalf("reportDomainReadyWithRetry = %v, want nil", err)
		}
		if attempts.Load() != 3 {
			t.Fatalf("attempts = %d, want 3", attempts.Load())
		}
	})

	t.Run("early cancel before domain_wait notifies server and streams rollback", func(t *testing.T) {
		var (
			mu          sync.Mutex
			gotReqs     []server.DomainReadyRequest
			readyNotif  = make(chan struct{}, 1)
			sseConnected = make(chan struct{}, 1)
		)
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/domain-ready"):
				var req server.DomainReadyRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				mu.Lock()
				gotReqs = append(gotReqs, req)
				mu.Unlock()
				select {
				case readyNotif <- struct{}{}:
				default:
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"ok":true}`))
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/events"):
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "id: 1\nevent: stage\ndata: {\"name\":\"domain\",\"target\":\"c2.example.com\",\"status\":\"running\"}\n\n")
				fl.Flush()
				select {
				case sseConnected <- struct{}{}:
				default:
				}
				select {
				case <-readyNotif:
					fmt.Fprint(w, "id: 2\nevent: stage\ndata: {\"name\":\"domain_rollback\",\"target\":\"console.c1.example.com\",\"status\":\"running\"}\n\n")
					fmt.Fprint(w, "id: 3\nevent: stage\ndata: {\"name\":\"domain_rollback\",\"target\":\"console.c1.example.com\",\"status\":\"done\"}\n\n")
					fmt.Fprint(w, "id: 4\nevent: error\ndata: {\"error\":\"context canceled\"}\n\n")
					fl.Flush()
				case <-r.Context().Done():
				}
			}
		}))
		defer ts.Close()

		pin := apiclient.CertFingerprint(ts.Certificate())
		client, err := apiclient.NewDirect(ts.URL, "tok", pin)
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			<-sseConnected
			cancel()
		}()

		var stderr bytes.Buffer
		r := tui.New(&stderr, tui.Options{})
		defer r.Close()
		probe := &sshDomainProbe{host: "console.c2.example.com", resolved: []netip.Addr{netip.MustParseAddr("192.0.2.10")}}
		err = streamClusterApplyOperation(ctx, client, "op-early", r, nil, probe, "c1.example.com", "c2.example.com")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("early cancel err = %v, want context.Canceled", err)
		}
		mu.Lock()
		reqs := append([]server.DomainReadyRequest(nil), gotReqs...)
		mu.Unlock()
		if len(reqs) != 1 || reqs[0].Ready {
			t.Fatalf("early cancel domain-ready requests = %+v, want single Ready=false", reqs)
		}
	})

	t.Run("SSE error during domain_wait does not send ReportDomainReady(false)", func(t *testing.T) {
		var domainReadyHits atomic.Int32
		var sseHits atomic.Int32
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/domain-ready"):
				domainReadyHits.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"ok":true}`))
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/events"):
				if sseHits.Add(1) == 1 {
					w.Header().Set("Content-Type", "text/event-stream")
					fl := w.(http.Flusher)
					fmt.Fprint(w, "id: 1\nevent: stage\ndata: {\"name\":\"domain_wait\",\"target\":\"console.c2.example.com\",\"status\":\"running\"}\n\n")
					fl.Flush()
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"code":"forbidden","error":"stream closed"}`))
			}
		}))
		defer ts.Close()

		pin := apiclient.CertFingerprint(ts.Certificate())
		client, err := apiclient.NewDirect(ts.URL, "tok", pin)
		if err != nil {
			t.Fatal(err)
		}

		unreachable := netip.MustParseAddr("192.0.2.99")
		var stderr bytes.Buffer
		r := tui.New(&stderr, tui.Options{})
		defer r.Close()
		probe := &sshDomainProbe{
			cp:       cliClusterHost{r: &stubRemote{}},
			host:     "console.c2.example.com",
			resolved: []netip.Addr{unreachable},
		}
		err = streamClusterApplyOperation(t.Context(), client, "op-sse-err", r, nil, probe, "c1.example.com", "c2.example.com")
		if err == nil {
			t.Fatal("expected SSE error, got nil")
		}
		if domainReadyHits.Load() != 0 {
			t.Fatalf("SSE error triggered %d ReportDomainReady calls, want 0", domainReadyHits.Load())
		}
	})

	t.Run("direct HTTPS enforces DNS lookup and warning without duplicate post-apply warning", func(t *testing.T) {
		defs := defaults.Load()
		orch := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
			},
		}
		if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
			Name:           "node1",
			ControlPlane:   true,
			PrivateAddress: netip.MustParseAddr("10.0.0.10"),
			PublicAddress:  netip.MustParseAddr("192.0.2.10"),
			Architecture:   "amd64",
			MemoryMiB:      2048,
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "direct-dns.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		svc := server.NewService(orch, st)
		authSvc := auth.New(st)
		tok, _, err := authSvc.CreateAPIToken(t.Context(), "direct-dns", 0)
		if err != nil {
			t.Fatal(err)
		}
		srv := server.New(svc, authSvc)
		ts := httptest.NewTLSServer(srv)
		t.Cleanup(func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})

		home := t.TempDir()
		cfgDir := filepath.Join(home, ".config", "moostack")
		if err := os.MkdirAll(cfgDir, 0o700); err != nil {
			t.Fatal(err)
		}
		pin := apiclient.CertFingerprint(ts.Certificate())
		credData, err := json.Marshal(apiclient.Credentials{
			Active: ts.URL,
			Servers: map[string]apiclient.ServerAuth{
				ts.URL: {URL: ts.URL, Token: tok, CertPin: pin},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cfgDir, "servers.json"), credData, 0o600); err != nil {
			t.Fatal(err)
		}
		clusterFile := filepath.Join(t.TempDir(), "cluster.yaml")
		if err := os.WriteFile(clusterFile, []byte(fmt.Sprintf(
			"version: \"1.0\"\nref: prod\ndomain: direct.example.com\nengine:\n  type: %s\n  version: %s\n",
			defs.Engine.Type, defs.Engine.Version,
		)), 0o644); err != nil {
			t.Fatal(err)
		}

		dns := map[string][]netip.Addr{}
		runDirect := func(args ...string) (string, string, error) {
			var out, errBuf bytes.Buffer
			env := Env{
				Home:      home,
				ConfigDir: cfgDir,
				Dir:       home,
				Stdin:     strings.NewReader(""),
				Stdout:    &out,
				Stderr:    &errBuf,
				Lookup: func(_ context.Context, host string) ([]netip.Addr, error) {
					if addrs, ok := dns[host]; ok {
						return addrs, nil
					}
					return nil, dnslookup.ErrNotFound
				},
			}
			err := New(env).Run(t.Context(), append([]string{"mooctl", "--server", ts.URL}, args...))
			return out.String(), errBuf.String(), err
		}

		if _, stderr, err := runDirect("cluster", "apply", "-f", clusterFile, "-y"); err == nil || !strings.Contains(err.Error(), "console.direct.example.com doesn't resolve") {
			t.Fatalf("direct HTTPS unresolved DNS = %v\n%s", err, stderr)
		}

		dns["console.direct.example.com"] = []netip.Addr{netip.MustParseAddr("198.51.100.88")}
		stdout, stderr, err := runDirect("cluster", "apply", "-f", clusterFile, "-y")
		if err != nil {
			t.Fatalf("direct HTTPS mismatch apply: %v\n%s", err, stderr)
		}
		if !strings.Contains(stdout, "Applied cluster prod") {
			t.Errorf("direct HTTPS stdout = %q, want Applied cluster prod", stdout)
		}
		if got := strings.Count(stderr, "do not match any node"); got != 1 {
			t.Errorf("DNS mismatch warning appeared %d times in stderr, want 1:\n%s", got, stderr)
		}
	})

	t.Run("combining worker addition with domain change still runs reachability probe and rolls back on failure", func(t *testing.T) {
		c, home := fakeProd(t)
		c.hosts["root@h1"].public = netip.MustParseAddr("192.0.2.10")
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		unreachable := netip.MustParseAddr("192.0.2.99")
		c.dns["console.combo.example.com"] = []netip.Addr{unreachable}
		c.mu.Lock()
		c.refuses[netip.AddrPortFrom(unreachable, 443).String()] = true
		c.mu.Unlock()

		d := prodDir(t, home)
		if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2"}); err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain("combo.example.com"); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "add worker and set domain")

		cancelCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if c.orch.ConsoleHost() == "console.combo.example.com" {
					time.Sleep(50 * time.Millisecond)
					cancel()
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			cancel()
		}()
		_, rbStderr, err := runPlanCmd(t, cancelCtx, c, home, home, nil, "cluster", "apply", "-y")
		if err == nil {
			t.Fatalf("combined worker add + unreachable domain succeeded, want failure\n%s", rbStderr)
		}
		if got := c.orch.ConsoleHost(); got != "" {
			t.Fatalf("console host after failed combined domain probe = %q, want empty (rolled back)", got)
		}
		stRec, serr := c.stateStore.GetClusterState(t.Context())
		if serr != nil {
			t.Fatal(serr)
		}
		if stRec.Domain != "" {
			t.Fatalf("SQLite domain after failed combined domain probe = %q, want empty", stRec.Domain)
		}

		c.dns["console.combo.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
		d = prodDir(t, home)
		if err := d.SetDeclaredNode("node3", clusterdir.DeclaredNode{Target: "root@h3"}); err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain("combo.example.com"); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "add node3 and set domain")

		mustRun(t, c, home, "cluster", "apply", "-y")
		if got := c.orch.ConsoleHost(); got != "console.combo.example.com" {
			t.Fatalf("console host after combined apply = %q, want console.combo.example.com", got)
		}
		stRec, serr = c.stateStore.GetClusterState(t.Context())
		if serr != nil {
			t.Fatal(serr)
		}
		if stRec.Domain != "combo.example.com" {
			t.Fatalf("SQLite domain after combined apply = %q, want combo.example.com", stRec.Domain)
		}
	})

	t.Run("legacy 404 server falls back cleanly on cluster apply --dry-run without overwriting applied-commit", func(t *testing.T) {
		c, home := fakeProd(t)
		c.hosts["root@h1"].public = netip.MustParseAddr("192.0.2.10")
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.dns["console.dryrun.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
		legacyCommit := strings.Repeat("b", 40)
		c.hosts["root@h1"].files[AppliedCommitFile] = legacyCommit + "\n"

		legacySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":"not_found","error":"not implemented"}`))
		}))
		defer legacySrv.Close()
		pin := apiclient.CertFingerprint(legacySrv.Certificate())

		d := prodDir(t, home)
		if err := d.SetDomain("dryrun.example.com"); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "set domain for legacy dry-run")

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(legacySrv.URL, "legacy-tok", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "apply", "--dry-run"}); err != nil {
			t.Fatalf("cluster apply --dry-run against legacy 404 server: %v\n%s", err, out.String())
		}
		if got := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); got != legacyCommit {
			t.Fatalf("applied-commit changed during legacy --dry-run: got %q, want %q", got, legacyCommit)
		}
	})

	t.Run("ApplyClusterConfig resolves DNS when server plans domain without pre-resolved CLI domain", func(t *testing.T) {
		c, home := fakeProd(t)
		c.hosts["root@h1"].public = netip.MustParseAddr("192.0.2.10")
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		c.dns["console.late.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
		env := fakeEnvFor(c, home, &bytes.Buffer{})
		cpConn, _, err := env.Connect(t.Context(), "root@h1", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer cpConn.Close()
		d := prodDir(t, home)
		apiClient, cleanup, err := env.APIClient(t.Context(), cpConn, d.Cluster, c.orch)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanup()

		desired := d.Cluster
		desired.Domain = "late.example.com"
		nodeClient := &cliClusterNodeClient{
			client: apiClient,
			cpConn: cpConn,
			env:    env,
		}
		if err := nodeClient.ApplyClusterConfig(t.Context(), desired, nil, cluster.ConfirmedConfigPlan{
			Domain: &cluster.PlannedDomainChange{To: "late.example.com"},
		}, nil); err != nil {
			t.Fatalf("ApplyClusterConfig with nil PlannedDomainChange: %v", err)
		}
		if got := c.orch.ConsoleHost(); got != "console.late.example.com" {
			t.Fatalf("console host = %q, want console.late.example.com", got)
		}
	})

	t.Run("successful worker addition and domain change does not report context canceled when domain-ready response lags done event", func(t *testing.T) {
		c, home := fakeProd(t)
		c.hosts["root@h1"].public = netip.MustParseAddr("192.0.2.10")
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.dns["console.lag.example.com"] = []netip.Addr{c.hosts["root@h1"].public}

		d := prodDir(t, home)
		if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2"}); err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain("lag.example.com"); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "add worker and change domain with lagged domain-ready response")

		st, err := c.ensureStateStore(t.Context(), d.Cluster)
		if err != nil {
			t.Fatal(err)
		}
		svc := server.NewServiceWithOptions(c.orch, st, "boot-lag-domain")
		srv := server.NewWithAuthenticator(svc, nil, staticTokenAuth("tok-lag"))
		delayed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/domain-ready") {
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, r)
				select {
				case <-time.After(150 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				for k, vs := range rec.Header() {
					w.Header()[k] = vs
				}
				w.WriteHeader(rec.Code)
				_, _ = w.Write(rec.Body.Bytes())
				return
			}
			srv.ServeHTTP(w, r)
		}))
		t.Cleanup(func() {
			delayed.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewWithHTTPClient(delayed.URL, "tok-lag", delayed.Client(), nil)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "apply", "-y"}); err != nil {
			t.Fatalf("combined worker add + domain change failed: %v\n%s", err, out.String())
		}
		if got := c.orch.ConsoleHost(); got != "console.lag.example.com" {
			t.Fatalf("console host = %q, want console.lag.example.com", got)
		}
	})

	t.Run("domain-only server apply succeeds when domain-ready response lags done event", func(t *testing.T) {
		c, home := fakeProd(t)
		c.hosts["root@h1"].public = netip.MustParseAddr("192.0.2.10")
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.dns["console.lagonly.example.com"] = []netip.Addr{c.hosts["root@h1"].public}

		d := prodDir(t, home)
		if err := d.SetDomain("lagonly.example.com"); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "domain-only change with lagged domain-ready response")

		st, err := c.ensureStateStore(t.Context(), d.Cluster)
		if err != nil {
			t.Fatal(err)
		}
		svc := server.NewServiceWithOptions(c.orch, st, "boot-lag-domain-only")
		srv := server.NewWithAuthenticator(svc, nil, staticTokenAuth("tok-lag-only"))
		delayed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/domain-ready") {
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, r)
				select {
				case <-time.After(150 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				for k, vs := range rec.Header() {
					w.Header()[k] = vs
				}
				w.WriteHeader(rec.Code)
				_, _ = w.Write(rec.Body.Bytes())
				return
			}
			srv.ServeHTTP(w, r)
		}))
		t.Cleanup(func() {
			delayed.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewWithHTTPClient(delayed.URL, "tok-lag-only", delayed.Client(), nil)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "apply", "-y"}); err != nil {
			t.Fatalf("domain-only server apply failed: %v\n%s", err, out.String())
		}
		if got := c.orch.ConsoleHost(); got != "console.lagonly.example.com" {
			t.Fatalf("console host = %q, want console.lagonly.example.com", got)
		}
	})
}
