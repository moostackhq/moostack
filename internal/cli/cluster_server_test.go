package cli

import (
	"bytes"
	"context"
	"crypto/x509"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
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
	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader(tok1+"\n"), nil, "--key", key,
		"cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
		t.Fatalf("initial storage set: %v\n%s", err, stderr)
	}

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
		clusterdir.State{
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Nodes:  []clusterdir.Node{{Name: "node2", Target: ""}},
		},
		true,
		&cli.Command{},
	) {
		t.Fatal("shouldUseServerClusterApply returned true when setting SSH target on a targetless node")
	}
}
