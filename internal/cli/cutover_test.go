package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/terminal"
)

func TestServerStateSentinelAndHostKeysLifecycle(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	dir := prodDir(t, home).Path

	assertNoStateFiles := func(step string) {
		t.Helper()
		for _, name := range []string{"cluster.state.yaml", "cluster.state.yml"} {
			if _, err := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(err) {
				t.Fatalf("%s created legacy %s: %v", step, name, err)
			}
		}
	}

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	assertNoStateFiles("CP bootstrap")

	hkPath := filepath.Join(home, ".config", hostkeys.FileName)
	info, err := os.Stat(hkPath)
	if err != nil {
		t.Fatalf("stat %s: %v", hkPath, err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("%s permissions = %04o, want 0600", hkPath, perm)
	}
	pin, ok := testCPPin(t, home, "prod")
	if !ok {
		t.Fatal("missing CP pin after bootstrap")
	}
	if pin.NodeName != "node1" || pin.Target != "root@h1" {
		t.Errorf("CP pin = %+v, want node1/root@h1", pin)
	}

	gotSentinel := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile])
	if gotSentinel != ServerManagedSentinel {
		t.Fatalf("%s = %q, want %q", AppliedCommitFile, gotSentinel, ServerManagedSentinel)
	}
	if len(gotSentinel) == 40 && strings.Trim(gotSentinel, "0123456789abcdef") == "" {
		t.Fatalf("sentinel %q must not look like a 40-hex commit SHA", gotSentinel)
	}

	c.locked = true
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	assertNoStateFiles("worker add")

	if err := prodDir(t, home).SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
	commitClusterDir(t, home, "set domain")
	mustRun(t, c, home, "cluster", "apply", "-y")
	assertNoStateFiles("config apply")

	mustRun(t, c, home, "cluster", "status")
	exp := mustRun(t, c, home, "cluster", "export")
	if !strings.Contains(exp, "domain: c1.example.com") {
		t.Errorf("cluster export missing domain:\n%s", exp)
	}
	assertNoStateFiles("status+export")

	op, err := c.stateStore.StartOperation(t.Context(), store.StartOperationParams{
		ID:       "op-cutover-lock",
		Kind:     "test.hold",
		BootID:   "boot-other",
		Now:      time.Now().UTC(),
		LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("StartOperation: %v", err)
	}
	if _, err := onFake(t, c, home, "cluster", "node-remove", "-y", "node2"); err == nil || !strings.Contains(err.Error(), "another operation is currently running") {
		t.Fatalf("worker removal while server lock held = %v, want server lock refusal", err)
	}
	if err := c.stateStore.FinishOperation(t.Context(), op.Operation.ID, "boot-other", store.OpSucceeded, "", nil, time.Now().UTC()); err != nil {
		t.Fatalf("FinishOperation: %v", err)
	}

	mustRun(t, c, home, "cluster", "node-remove", "-y", "node2")
	assertNoStateFiles("worker remove")

	if _, err := onFake(t, c, home, "cluster", "node-remove", "--yes", "node1"); err == nil || !strings.Contains(err.Error(), "another mooctl operation") {
		t.Fatalf("CP teardown under SSH flock = %v, want SSH flock refusal", err)
	}
	c.locked = false

	origKey := c.hosts["root@h1"].key
	c.hosts["root@h1"].key = testHostKey(t)
	if _, err := onFake(t, c, home, "cluster", "status"); err == nil || !strings.Contains(err.Error(), "host key mismatch") {
		t.Fatalf("cluster status against MITM CP = %v, want host key mismatch", err)
	}
	c.hosts["root@h1"].key = origKey

	mustRun(t, c, home, "cluster", "node-remove", "--yes", "node1")
	assertNoStateFiles("CP teardown")
	if _, ok := testCPPin(t, home, "prod"); ok {
		t.Errorf("CP pin still present after CP teardown")
	}
	if _, exists := c.hosts["root@h1"].files[AppliedCommitFile]; exists {
		t.Errorf("sentinel %s still present after CP teardown", AppliedCommitFile)
	}
}

func TestClonedClusterFirstConnectTrustPromptAndNonInteractiveRefusal(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")

	hkPath := filepath.Join(home, ".config", hostkeys.FileName)
	if err := os.Remove(hkPath); err != nil {
		t.Fatal(err)
	}

	if _, err := onFake(t, c, home, "cluster", "export"); err == nil || !strings.Contains(err.Error(), "no pinned SSH host key") {
		t.Fatalf("non-interactive cluster export without pin = %v, want refusal", err)
	}
	if _, ok := testCPPin(t, home, "prod"); ok {
		t.Fatal("non-interactive refusal unexpectedly saved a pin")
	}

	var declinePrompt bytes.Buffer
	declineEnv := fakeEnvFor(c, home, &bytes.Buffer{})
	declineEnv.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		pt := &probeTerminal{
			out:      &declinePrompt,
			readLine: func() (string, error) { return "n", nil },
		}
		return pt, pt
	}
	if err := New(declineEnv).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "export"}); err == nil || !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("declining trust prompt = %v, want abort", err)
	}
	wantFP := ssh.FingerprintSHA256(c.hosts["root@h1"].key)
	if !strings.Contains(declinePrompt.String(), wantFP) || !strings.Contains(declinePrompt.String(), "Trust and pin") {
		t.Errorf("trust prompt missing fingerprint %s or question:\n%s", wantFP, declinePrompt.String())
	}
	if _, ok := testCPPin(t, home, "prod"); ok {
		t.Fatal("declined trust prompt saved a pin")
	}

	var acceptOut, acceptPrompt bytes.Buffer
	acceptEnv := fakeEnvFor(c, home, &acceptOut)
	acceptEnv.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		pt := &probeTerminal{
			out:      &acceptPrompt,
			readLine: func() (string, error) { return "y", nil },
		}
		return pt, pt
	}
	if err := New(acceptEnv).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "export"}); err != nil {
		t.Fatalf("accepting trust prompt failed: %v\n%s", err, acceptOut.String())
	}
	if !strings.Contains(acceptOut.String(), "ref: prod") {
		t.Errorf("cluster export after pinning = %q, want ref: prod", acceptOut.String())
	}
	pin, ok := testCPPin(t, home, "prod")
	if !ok || pin.NodeName != "node1" || pin.Target != "root@h1" {
		t.Fatalf("pin after accepting trust prompt = (%+v, %t), want node1/root@h1", pin, ok)
	}
	if _, err := os.Stat(hkPath); err != nil {
		t.Fatalf("expected %s to exist after pinning: %v", hkPath, err)
	}
}

func TestUnknownClusterSubcommandsFailClosedWhileReadOnlyStorageWorks(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")

	for _, args := range [][]string{
		{"cluster", "domain"},
		{"cluster", "domain", "-y", "c1.example.com"},
		{"cluster", "storage", "set", "hetzner"},
		{"cluster", "storage", "default", "local"},
		{"cluster", "storage", "remove", "hetzner"},
	} {
		out, err := onFake(t, c, home, args...)
		if err == nil {
			t.Errorf("unknown command %v succeeded:\n%s", args, out)
		}
	}

	for _, args := range [][]string{
		{"cluster", "storage"},
		{"cluster", "storage", "list"},
		{"cluster", "storage", "providers"},
	} {
		if out, err := onFake(t, c, home, args...); err != nil {
			t.Errorf("read-only %v failed: %v\n%s", args, err, out)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var buf bytes.Buffer
	env := fakeEnvFor(c, home, &buf)
	_ = New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "status"})
}

func TestClusterHostKeyPinningAndLifecycleGuards(t *testing.T) {
	t.Parallel()

	t.Run("interactive status on unprovisioned bare VPS does not poison host-keys.json", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		d := prodDir(t, home)
		if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "declare node1")

		var out, prompt bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &prompt, readLine: func() (string, error) { return "y", nil }}
			return pt, pt
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "status"}); err != nil {
			t.Fatalf("interactive status on unprovisioned cluster: %v", err)
		}
		if _, ok := testCPPin(t, home, "prod"); ok {
			t.Fatal("interactive status poisoned host-keys.json for unprovisioned VPS")
		}
		mustRun(t, c, home, "cluster", "apply", "-y")
	})

	t.Run("cloned repo interactive cluster apply, node-add, and ANSI prompt sanitization", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		hkPath := filepath.Join(home, ".config", hostkeys.FileName)
		if err := os.Remove(hkPath); err != nil {
			t.Fatal(err)
		}

		var prompt bytes.Buffer
		env := fakeEnvFor(c, home, &bytes.Buffer{})
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &prompt, readLine: func() (string, error) { return "y", nil }}
			return pt, pt
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "apply", "-y"}); err != nil {
			t.Fatalf("cloned repo interactive cluster apply: %v", err)
		}
		if _, ok := testCPPin(t, home, "prod"); !ok {
			t.Fatal("cloned repo cluster apply did not save CP pin")
		}

		if err := os.Remove(hkPath); err != nil {
			t.Fatal(err)
		}
		c.host("root@h2", "10.0.0.3")
		env2 := fakeEnvFor(c, home, &bytes.Buffer{})
		env2.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "y", nil }}
			return pt, pt
		}
		if err := New(env2).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h2"}); err != nil {
			t.Fatalf("cloned repo interactive node-add: %v", err)
		}

		cBad, homeBad := fakeProd(t)
		dBad := prodDir(t, homeBad)
		evilTarget := "root@h1\x1b[31mFAKE"
		cBad.hosts[evilTarget] = cBad.hosts["root@h1"]
		if err := dBad.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: evilTarget, ControlPlane: true}); err != nil {
			t.Fatal(err)
		}
		var ansiPrompt bytes.Buffer
		envBad := fakeEnvFor(cBad, homeBad, &bytes.Buffer{})
		envBad.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &ansiPrompt, readLine: func() (string, error) { return "n", nil }}
			return pt, pt
		}
		_ = New(envBad).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "export"})
		if strings.Contains(ansiPrompt.String(), "\x1b") {
			t.Fatalf("trust prompt leaked ANSI escape sequences: %q", ansiPrompt.String())
		}
	})

	t.Run("stale local CP target converges without ConcurrentChangeError loop", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.hosts["ops@h1-new"] = c.hosts["root@h1"]

		cpRec, err := c.stateStore.GetNode(t.Context(), "node1")
		if err != nil {
			t.Fatal(err)
		}
		cpRec.Target = "ops@h1-new"
		if err := c.stateStore.UpsertNode(t.Context(), cpRec); err != nil {
			t.Fatal(err)
		}
		d := prodDir(t, home)
		if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "ops@h1-new", ControlPlane: true}); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "rotate cp target")

		if _, err := onFake(t, c, home, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("cluster apply with stale local CP pin = %v", err)
		}
		pin, ok := testCPPin(t, home, "prod")
		if !ok || pin.Target != "ops@h1-new" {
			t.Fatalf("local pin target not refreshed: %+v", pin)
		}
	})

	t.Run("crash before sentinel and BootstrapCluster self-heals on cluster apply rerun", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		delete(c.hosts["root@h1"].files, AppliedCommitFile)
		if err := c.stateStore.DeleteNode(t.Context(), "node1"); err != nil {
			t.Fatal(err)
		}

		mustRun(t, c, home, "cluster", "apply", "-y")
		if got := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); got != ServerManagedSentinel {
			t.Fatalf("sentinel not repaired on rerun: %q", got)
		}
		if _, err := c.stateStore.GetNode(t.Context(), "node1"); err != nil {
			t.Fatalf("CP node record not repaired on rerun: %v", err)
		}
	})

	t.Run("server upgrade and cluster remove respect server SQLite operation_lock", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		op, err := c.stateStore.StartOperation(t.Context(), store.StartOperationParams{
			ID:       "op-busy-guard",
			Kind:     "test.hold",
			BootID:   "boot-other",
			Now:      time.Now().UTC(),
			LeaseTTL: time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}

		var rmOut bytes.Buffer
		rmEnv := fakeEnvFor(c, home, &rmOut)
		rmEnv.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		if err := New(rmEnv).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"}); err == nil || !strings.Contains(err.Error(), "another operation") {
			t.Fatalf("cluster remove under SQLite lock = %v, want lock refusal", err)
		}

		if err := c.stateStore.FinishOperation(t.Context(), op.Operation.ID, "boot-other", store.OpSucceeded, "", nil, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("cluster remove refuses corrupt worker host key and warns on targetless UI worker", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		if err := c.stateStore.UpsertNode(t.Context(), store.NodeRecord{
			Name:           "ui-worker",
			PrivateAddress: "10.0.0.4",
			Status:         store.NodeStatusActive,
			UpdatedAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		var uiPrompt bytes.Buffer
		uiEnv := fakeEnvFor(c, home, &bytes.Buffer{})
		uiEnv.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &uiPrompt, readLine: func() (string, error) { return "cancel", nil }}
			return pt, pt
		}
		_ = New(uiEnv).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		if !strings.Contains(uiPrompt.String(), "ui-worker") || !strings.Contains(uiPrompt.String(), "manually") {
			t.Fatalf("cluster remove did not warn about targetless UI worker:\n%s", uiPrompt.String())
		}

		if err := c.stateStore.UpsertNode(t.Context(), store.NodeRecord{
			Name:           "corrupt-worker",
			Target:         "root@h2",
			HostKey:        "corrupt-key",
			PrivateAddress: "10.0.0.3",
			Status:         store.NodeStatusActive,
			UpdatedAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		corruptEnv := fakeEnvFor(c, home, &bytes.Buffer{})
		corruptEnv.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		if err := New(corruptEnv).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"}); err == nil || !strings.Contains(err.Error(), "host key") {
			t.Fatalf("cluster remove with corrupt worker host key = %v, want host key refusal", err)
		}
	})

	t.Run("cluster storage providers prints cluster.yaml keys rather than --flag syntax", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.orch.Supported = &orchestrator.Capabilities{
			MetricsServer:    true,
			StorageProviders: []model.StorageProviderSpec{{Name: "hetzner", ProviderOptions: []model.StorageOptionSpec{{Name: "volume_location", Description: "region", RequiresOption: "project_id"}}}},
		}
		out := mustRun(t, c, home, "cluster", "storage", "providers")
		if strings.Contains(out, "--volume-location") || strings.Contains(out, "--project-id") {
			t.Fatalf("cluster storage providers printed --flag syntax:\n%s", out)
		}
		if !strings.Contains(out, "volume_location") || !strings.Contains(out, "requires project_id") {
			t.Fatalf("cluster storage providers missing cluster.yaml key format:\n%s", out)
		}
	})

	t.Run("cluster remove refuses to uninstall worker removed from server state during confirmation", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")

		var rmOut bytes.Buffer
		rmEnv := fakeEnvFor(c, home, &rmOut)
		rmEnv.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{
				out: &bytes.Buffer{},
				readLine: func() (string, error) {
					if err := c.stateStore.DeleteNode(t.Context(), "node2"); err != nil {
						return "", err
					}
					return "prod", nil
				},
			}
			return pt, pt
		}
		err := New(rmEnv).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		if err == nil || !strings.Contains(err.Error(), "nodes changed on the server meanwhile") {
			t.Fatalf("cluster remove after concurrent worker removal = %v, want server node change refusal", err)
		}
		if got := c.orch.made("Uninstall"); len(got) != 0 {
			t.Fatalf("cluster remove ran Uninstall despite worker removed during confirmation: %v", got)
		}
	})

	t.Run("upgrade from legacy server preserves applied-commit marker when bootstrap fails with 404", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		legacyCommit := strings.Repeat("a", 40)
		c.hosts["root@h1"].files[AppliedCommitFile] = legacyCommit + "\n"

		legacySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/status":
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(server.ClusterStatusResponse{
					Nodes: []model.NodeState{{
						Name:         "node1",
						ControlPlane: true,
						Readiness:    model.NodeReady,
						Address:      "10.0.0.1",
						Architecture: "amd64",
						MemoryMiB:    2048,
					}},
				})
			default:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"code":"not_found","error":"endpoint not implemented"}`))
			}
		}))
		defer legacySrv.Close()

		pin := apiclient.CertFingerprint(legacySrv.Certificate())
		var buf bytes.Buffer
		env := fakeEnvFor(c, home, &buf)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(legacySrv.URL, "legacy-tok", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}

		d := prodDir(t, home)
		rawYAML, err := os.ReadFile(filepath.Join(d.Path, "cluster.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		updated := strings.Replace(string(rawYAML), "components:\n", "components:\n  server: v9.9.9\n", 1)
		if updated == string(rawYAML) {
			updated = string(rawYAML) + "\ncomponents:\n  server: v9.9.9\n"
		}
		if err := os.WriteFile(filepath.Join(d.Path, "cluster.yaml"), []byte(updated), 0o644); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "upgrade server from legacy")
		c.orch.Fail("RunConsole", errors.New("simulated upgrade failure"))

		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "apply", "-y"})
		if err == nil {
			t.Fatal("expected upgrade failure, got nil")
		}
		if got := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); got != legacyCommit {
			t.Fatalf("applied-commit overwritten on failed legacy upgrade: got %q, want %q", got, legacyCommit)
		}
	})

	t.Run("cluster remove proceeds cleanly when legacy server returns 404 on cluster state", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		legacySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":"not_found","error":"not implemented"}`))
		}))
		defer legacySrv.Close()
		pin := apiclient.CertFingerprint(legacySrv.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(legacySrv.URL, "legacy-tok", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"}); err != nil {
			t.Fatalf("cluster remove against legacy 404 server: %v\n%s", err, out.String())
		}
		if got := c.orch.made("Uninstall"); len(got) == 0 {
			t.Fatalf("expected Uninstall on legacy 404 cluster remove, got none")
		}
	})

	t.Run("cluster remove refuses to proceed when server lock check returns HTTP 503", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name            string
			lockStatus      int
			bootstrapStatus int
		}{
			{name: "lock endpoint 503", lockStatus: http.StatusServiceUnavailable, bootstrapStatus: http.StatusNoContent},
			{name: "legacy bootstrap check 503", lockStatus: http.StatusNotFound, bootstrapStatus: http.StatusServiceUnavailable},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				c, home := fakeProd(t)
				mustRun(t, c, home, "cluster", "node-add", "root@h1")

				srv503 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					switch {
					case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
						_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
							ClusterState: &store.ClusterRecord{Ref: "prod"},
							NodeRecords: []store.NodeRecord{{
								Name:           "node1",
								ControlPlane:   true,
								Target:         "root@h1",
								PrivateAddress: "10.0.0.1",
								Status:         store.NodeStatusActive,
							}},
						})
					case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
						w.WriteHeader(tc.lockStatus)
						_, _ = w.Write([]byte(`{"code":"service_unavailable","message":"server is shutting down"}`))
					case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/bootstrap":
						w.WriteHeader(tc.bootstrapStatus)
						_, _ = w.Write([]byte(`{"code":"service_unavailable","message":"server is shutting down"}`))
					default:
						w.WriteHeader(http.StatusNotFound)
					}
				}))
				defer srv503.Close()
				pin := apiclient.CertFingerprint(srv503.Certificate())

				var out bytes.Buffer
				env := fakeEnvFor(c, home, &out)
				env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
					cl, err := apiclient.NewDirect(srv503.URL, "tok-503", pin)
					if err != nil {
						return nil, func() {}, err
					}
					return cl, func() {}, nil
				}
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
					pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
					return pt, pt
				}
				err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
				if err == nil {
					t.Fatalf("cluster remove succeeded despite HTTP 503 lock check\n%s", out.String())
				}
				if got := c.orch.made("Uninstall"); len(got) != 0 {
					t.Fatalf("cluster remove ran Uninstall despite HTTP 503 lock check: %v", got)
				}
			})
		}
	})

	t.Run("cluster remove holds server operation lock while uninstalling and releases it on worker failure", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")

		st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
		if err != nil {
			t.Fatal(err)
		}
		svc := server.NewServiceWithOptions(c.orch, st, "boot-remove-lock")
		srv := server.NewWithAuthenticator(svc, nil, staticTokenAuth("tok-rm-lock"))
		ts := httptest.NewServer(srv)
		t.Cleanup(func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})

		curState, err := st.GetClusterState(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		var gotApplyErr error
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		baseOrch := env.Orchestrator
		env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
			return &uninstallHookOrchestrator{
				Orchestrator: baseOrch(host),
				onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
					_, _, gotApplyErr = svc.ApplyApp(ctx, server.AppApplyRequest{
						Spec: model.AppSpec{
							Project: "acme", Environment: "prod", Name: "race",
							Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1", Replicas: 1}},
						},
						Source:                  model.AppSourceConsole,
						ExpectedClusterRevision: curState.Revision,
						ExpectedAppRevision:     0,
					})
					return errors.New("simulated worker uninstall failure")
				},
			}
		}
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewWithHTTPClient(ts.URL, "tok-rm-lock", ts.Client(), nil)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		err = New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		if err == nil || !strings.Contains(err.Error(), "simulated worker uninstall failure") {
			t.Fatalf("cluster remove = %v, want worker uninstall failure", err)
		}
		if !errors.Is(gotApplyErr, store.ErrLockHeld) {
			t.Fatalf("ApplyApp during Uninstall err = %v, want ErrLockHeld", gotApplyErr)
		}
		if berr := svc.BootstrapCluster(t.Context(), server.BootstrapClusterRequest{CheckLockOnly: true}); berr != nil {
			t.Fatalf("server lock remained held after failed cluster remove: %v", berr)
		}
	})

	t.Run("cluster remove aborts teardown when server lock drops during worker uninstall", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")

		st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
		if err != nil {
			t.Fatal(err)
		}
		csRec, err := st.GetClusterState(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		nodeRecs, err := st.ListNodes(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		dropLock := make(chan struct{})
		srvDrop := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
					ClusterState: &csRec,
					NodeRecords:  nodeRecs,
				})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-drop-worker\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-dropLock:
				case <-r.Context().Done():
				}
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srvDrop.Close()
		pin := apiclient.CertFingerprint(srvDrop.Certificate())

		var uninstalled []string
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		baseOrch := env.Orchestrator
		env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
			return &uninstallHookOrchestrator{
				Orchestrator: baseOrch(host),
				onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
					uninstalled = append(uninstalled, n.Name)
					if !n.ControlPlane {
						close(dropLock)
						select {
						case <-ctx.Done():
							return context.Cause(ctx)
						case <-time.After(3 * time.Second):
							return errors.New("worker uninstall context was not canceled on server lock loss")
						}
					}
					return nil
				},
			}
		}
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srvDrop.URL, "tok-drop", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		err = New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("cluster remove err = %v, want ErrLockLost", err)
		}
		if slices.Contains(uninstalled, "node1") {
			t.Fatalf("control plane node1 was uninstalled after server lock loss: %v", uninstalled)
		}
		if _, statErr := os.Stat(prodDir(t, home).Path); statErr != nil {
			t.Fatalf("cluster dir removed after server lock loss: %v", statErr)
		}
	})

	t.Run("cluster remove aborts before control plane uninstall when server lock drops after snapshot", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		dropLock := make(chan struct{})
		lockClosed := make(chan struct{})
		snapCount := 0
		srvDrop := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				snapCount++
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
					ClusterState: &store.ClusterRecord{Ref: "prod"},
					NodeRecords: []store.NodeRecord{
						{Name: "node1", ControlPlane: true, Target: "root@h1", PrivateAddress: "10.0.0.1", Status: store.NodeStatusActive},
					},
				})
				if snapCount == 2 {
					select {
					case <-dropLock:
					default:
						close(dropLock)
					}
					<-lockClosed
				}
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				defer close(lockClosed)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-drop-cp\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-dropLock:
				case <-r.Context().Done():
				}
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-drop-cp/confirm":
				select {
				case <-lockClosed:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`{"code":"lock_lost","message":"cluster lock is no longer held"}`))
				default:
					w.WriteHeader(http.StatusNoContent)
				}
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srvDrop.Close()
		pin := apiclient.CertFingerprint(srvDrop.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srvDrop.URL, "tok-drop-cp", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("cluster remove err = %v, want ErrLockLost", err)
		}
		if got := c.orch.made("Uninstall"); len(got) != 0 {
			t.Fatalf("cluster remove ran Uninstall after server lock dropped before CP teardown: %v", got)
		}
	})

	t.Run("cluster remove finishes CP uninstall when server stream drops during CP uninstall", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		dropLock := make(chan struct{})
		lockClosed := make(chan struct{})
		srvDrop := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
					ClusterState: &store.ClusterRecord{Ref: "prod"},
					NodeRecords: []store.NodeRecord{
						{Name: "node1", ControlPlane: true, Target: "root@h1", PrivateAddress: "10.0.0.1", Status: store.NodeStatusActive},
					},
				})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				defer close(lockClosed)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-cp-die\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-dropLock:
				case <-r.Context().Done():
				}
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-cp-die/confirm":
				select {
				case <-lockClosed:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`{"code":"lock_lost","message":"cluster lock is no longer held"}`))
				default:
					w.WriteHeader(http.StatusNoContent)
				}
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srvDrop.Close()
		pin := apiclient.CertFingerprint(srvDrop.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		baseOrch := env.Orchestrator
		env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
			return &uninstallHookOrchestrator{
				Orchestrator: baseOrch(host),
				onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
					select {
					case <-dropLock:
					default:
						close(dropLock)
					}
					<-lockClosed
					if ctx.Err() != nil {
						return ctx.Err()
					}
					return baseOrch(host).Uninstall(ctx, host, n)
				},
			}
		}
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srvDrop.URL, "tok-cp-die", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"}); err != nil {
			t.Fatalf("cluster remove failed when server stream dropped during CP uninstall: %v\n%s", err, out.String())
		}
	})

	t.Run("last-node removal fails closed when lock check returns HTTP 503", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
		if err != nil {
			t.Fatal(err)
		}
		csRec, err := st.GetClusterState(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		nodeRecs, err := st.ListNodes(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		bootstrapStatus := http.StatusServiceUnavailable
		srv503 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
					ClusterState: &csRec,
					NodeRecords:  nodeRecs,
				})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/bootstrap":
				w.WriteHeader(bootstrapStatus)
				_, _ = w.Write([]byte(`{"code":"service_unavailable","message":"server is shutting down"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv503.Close()
		pin := apiclient.CertFingerprint(srv503.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srv503.URL, "tok-last-503", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "--yes", "node1"}); err == nil {
			t.Fatalf("last-node node-remove succeeded despite HTTP 503 lock check\n%s", out.String())
		}
		if got := c.orch.made("Uninstall"); len(got) != 0 {
			t.Fatalf("last-node node-remove ran Uninstall despite HTTP 503 lock check: %v", got)
		}
		if !c.hosts["root@h1"].k3s {
			t.Fatal("h1 engine uninstalled despite HTTP 503 lock check")
		}

		bootstrapStatus = http.StatusNotFound
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "--yes", "node1"}); err != nil {
			t.Fatalf("last-node node-remove with legacy 404 bootstrap = %v, want nil\n%s", err, out.String())
		}
	})

	t.Run("cluster remove aborts against real server when server shuts down during worker teardown", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")

		st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
		if err != nil {
			t.Fatal(err)
		}
		authSvc := auth.New(st)
		rawTok, _, err := authSvc.CreateAPIToken(t.Context(), "cli-real-lock", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		svc := server.NewServiceWithBootID(c.orch, st, "boot-cli-real-lock")
		srv := server.New(svc, authSvc)
		ts := httptest.NewTLSServer(srv)
		defer func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		}()
		pin := apiclient.CertFingerprint(ts.Certificate())

		var uninstalled []string
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		baseOrch := env.Orchestrator
		env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
			return &uninstallHookOrchestrator{
				Orchestrator: baseOrch(host),
				onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
					uninstalled = append(uninstalled, n.Name)
					if !n.ControlPlane {
						go svc.Shutdown(context.Background())
						select {
						case <-ctx.Done():
							return context.Cause(ctx)
						case <-time.After(5 * time.Second):
							return errors.New("worker uninstall context was not canceled on real server lock loss")
						}
					}
					return nil
				},
			}
		}
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(ts.URL, rawTok, pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		err = New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("cluster remove err = %v, want ErrLockLost", err)
		}
		if slices.Contains(uninstalled, "node1") {
			t.Fatalf("control plane node1 was uninstalled after real server lock loss: %v", uninstalled)
		}
	})

	t.Run("cluster remove confirms server lock before worker uninstall against real server and SQLite", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")

		st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
		if err != nil {
			t.Fatal(err)
		}
		authSvc := auth.New(st)
		rawTok, _, err := authSvc.CreateAPIToken(t.Context(), "cli-worker-confirm", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		svc := server.NewServiceWithBootID(c.orch, st, "boot-cli-worker-confirm")
		srv := server.New(svc, authSvc)

		var stateCalls atomic.Int32
		var released atomic.Bool
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state" {
				if stateCalls.Add(1) == 2 {
					lk, lerr := st.GetOperationLock(r.Context())
					if lerr == nil {
						if rerr := st.ReleaseOperationLock(r.Context(), lk.OperationID, lk.BootID); rerr == nil {
							released.Store(true)
						}
					}
				}
			}
			srv.ServeHTTP(w, r)
		}))
		defer func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		}()
		pin := apiclient.CertFingerprint(ts.Certificate())

		var uninstalled []string
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		baseOrch := env.Orchestrator
		env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
			return &uninstallHookOrchestrator{
				Orchestrator: baseOrch(host),
				onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
					uninstalled = append(uninstalled, n.Name)
					return baseOrch(host).Uninstall(ctx, host, n)
				},
			}
		}
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(ts.URL, rawTok, pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		err = New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		if !released.Load() {
			t.Fatal("test setup did not release SQLite operation lock during snapshot")
		}
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("cluster remove err = %v, want ErrLockLost", err)
		}
		if len(uninstalled) != 0 {
			t.Fatalf("nodes uninstalled after SQLite lease release during snapshot: %v", uninstalled)
		}
	})

	t.Run("cluster remove confirms server lock before every worker in multi-worker teardown", func(t *testing.T) {
		t.Parallel()
		t.Run("real server and SQLite lease stolen between workers aborts before second worker", func(t *testing.T) {
			t.Parallel()
			c, home := fakeProd(t)
			c.host("root@h3", "10.0.0.4")
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			mustRun(t, c, home, "cluster", "node-add", "root@h2")
			mustRun(t, c, home, "cluster", "node-add", "root@h3")

			st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
			if err != nil {
				t.Fatal(err)
			}
			authSvc := auth.New(st)
			rawTok, _, err := authSvc.CreateAPIToken(t.Context(), "cli-multi-worker-confirm", time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			svc := server.NewServiceWithBootID(c.orch, st, "boot-multi-worker")
			srv := server.New(svc, authSvc)

			var deleteCalls atomic.Int32
			ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/cluster/lock/") {
					deleteCalls.Add(1)
				}
				srv.ServeHTTP(w, r)
			}))
			defer func() {
				ts.Close()
				svc.Shutdown(context.Background())
				srv.Wait()
			}()
			pin := apiclient.CertFingerprint(ts.Certificate())

			var uninstalled []string
			var stolen atomic.Bool
			var out bytes.Buffer
			env := fakeEnvFor(c, home, &out)
			baseOrch := env.Orchestrator
			env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
				return &uninstallHookOrchestrator{
					Orchestrator: baseOrch(host),
					onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
						uninstalled = append(uninstalled, n.Name)
						if len(uninstalled) == 1 && !n.ControlPlane {
							lk, lerr := st.GetOperationLock(context.Background())
							if lerr != nil {
								return lerr
							}
							if rerr := st.ReleaseOperationLock(context.Background(), lk.OperationID, lk.BootID); rerr != nil {
								return rerr
							}
							if _, serr := st.StartOperation(context.Background(), store.StartOperationParams{
								ID: "op-stealer", Kind: "app.deploy", BootID: "boot-other",
								Now: time.Now().UTC(), LeaseTTL: time.Minute,
							}); serr != nil {
								return serr
							}
							stolen.Store(true)
						}
						return baseOrch(host).Uninstall(ctx, host, n)
					},
				}
			}
			env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
				cl, err := apiclient.NewDirect(ts.URL, rawTok, pin)
				if err != nil {
					return nil, func() {}, err
				}
				return cl, func() {}, nil
			}
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
				pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
				return pt, pt
			}
			err = New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
			if !stolen.Load() {
				t.Fatal("test setup did not steal SQLite lock after first worker uninstall")
			}
			if !errors.Is(err, orchestrator.ErrLockLost) {
				t.Fatalf("cluster remove err = %v, want ErrLockLost", err)
			}
			if len(uninstalled) != 1 || uninstalled[0] == "node1" {
				t.Fatalf("uninstalled = %v, want only the first worker before aborting", uninstalled)
			}
			if deleteCalls.Load() != 0 {
				t.Fatalf("DELETE /cluster/lock called %d times after lock loss, want 0", deleteCalls.Load())
			}
			curLk, lerr := st.GetOperationLock(t.Context())
			if lerr != nil || curLk.OperationID != "op-stealer" {
				t.Fatalf("stealer lock = (%+v, %v), want op-stealer intact", curLk, lerr)
			}
			if _, statErr := os.Stat(prodDir(t, home).Path); statErr != nil {
				t.Fatalf("cluster dir removed after mid-loop lock loss: %v", statErr)
			}
		})

		t.Run("mid-loop confirm 503 fails closed and releases lock", func(t *testing.T) {
			t.Parallel()
			c, home := fakeProd(t)
			c.host("root@h3", "10.0.0.4")
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			mustRun(t, c, home, "cluster", "node-add", "root@h2")
			mustRun(t, c, home, "cluster", "node-add", "root@h3")

			st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
			if err != nil {
				t.Fatal(err)
			}
			csRec, err := st.GetClusterState(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			nodeRecs, err := st.ListNodes(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			var confirmCalls atomic.Int32
			var deleteCalls atomic.Int32
			released := make(chan struct{})
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
						ClusterState: &csRec,
						NodeRecords:  nodeRecs,
					})
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-503\"}\n\n"))
					if f, ok := w.(http.Flusher); ok {
						f.Flush()
					}
					select {
					case <-released:
					case <-r.Context().Done():
					}
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-503/confirm":
					if confirmCalls.Add(1) == 2 {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = w.Write([]byte(`{"code":"service_unavailable","message":"server busy"}`))
						return
					}
					w.WriteHeader(http.StatusNoContent)
				case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-503":
					if deleteCalls.Add(1) == 1 {
						close(released)
					}
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()
			pin := apiclient.CertFingerprint(srv.Certificate())

			var uninstalled []string
			var out bytes.Buffer
			env := fakeEnvFor(c, home, &out)
			baseOrch := env.Orchestrator
			env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
				return &uninstallHookOrchestrator{
					Orchestrator: baseOrch(host),
					onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
						uninstalled = append(uninstalled, n.Name)
						return baseOrch(host).Uninstall(ctx, host, n)
					},
				}
			}
			env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
				cl, err := apiclient.NewDirect(srv.URL, "tok-503-mid", pin)
				if err != nil {
					return nil, func() {}, err
				}
				return cl, func() {}, nil
			}
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
				pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
				return pt, pt
			}
			err = New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
			if err == nil || errors.Is(err, orchestrator.ErrLockLost) {
				t.Fatalf("cluster remove err = %v, want non-ErrLockLost 503 failure", err)
			}
			if len(uninstalled) != 1 || uninstalled[0] == "node1" {
				t.Fatalf("uninstalled = %v, want only first worker before 503 abort", uninstalled)
			}
			if deleteCalls.Load() != 1 {
				t.Fatalf("DELETE /cluster/lock called %d times, want 1", deleteCalls.Load())
			}
		})

		t.Run("legacy confirm 404 proceeds across workers and cancels on Ctrl-C during confirm", func(t *testing.T) {
			t.Parallel()
			c, home := fakeProd(t)
			c.host("root@h3", "10.0.0.4")
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			mustRun(t, c, home, "cluster", "node-add", "root@h2")
			mustRun(t, c, home, "cluster", "node-add", "root@h3")

			st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
			if err != nil {
				t.Fatal(err)
			}
			csRec, err := st.GetClusterState(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			nodeRecs, err := st.ListNodes(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			var confirm404Calls atomic.Int32
			released := make(chan struct{})
			srv404 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
						ClusterState: &csRec,
						NodeRecords:  nodeRecs,
					})
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-404\"}\n\n"))
					if f, ok := w.(http.Flusher); ok {
						f.Flush()
					}
					select {
					case <-released:
					case <-r.Context().Done():
					}
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-404/confirm":
					confirm404Calls.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"code":"not_found","message":"not implemented"}`))
				case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-404":
					select {
					case <-released:
					default:
						close(released)
					}
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv404.Close()
			pin404 := apiclient.CertFingerprint(srv404.Certificate())

			var uninstalled []string
			env := fakeEnvFor(c, home, &bytes.Buffer{})
			baseOrch := env.Orchestrator
			env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
				return &uninstallHookOrchestrator{
					Orchestrator: baseOrch(host),
					onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
						uninstalled = append(uninstalled, n.Name)
						return baseOrch(host).Uninstall(ctx, host, n)
					},
				}
			}
			env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
				cl, err := apiclient.NewDirect(srv404.URL, "tok-404-mid", pin404)
				if err != nil {
					return nil, func() {}, err
				}
				return cl, func() {}, nil
			}
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
				pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
				return pt, pt
			}
			if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"}); err != nil {
				t.Fatalf("legacy 404 confirm multi-worker remove = %v, want nil", err)
			}
			if len(uninstalled) != 3 || confirm404Calls.Load() != 1 {
				t.Fatalf("uninstalled=%v confirmCalls=%d, want 3 nodes and 1 legacy confirm probe", uninstalled, confirm404Calls.Load())
			}

			c2, home2 := fakeProd(t)
			c2.host("root@h3", "10.0.0.4")
			mustRun(t, c2, home2, "cluster", "node-add", "root@h1")
			mustRun(t, c2, home2, "cluster", "node-add", "root@h2")
			mustRun(t, c2, home2, "cluster", "node-add", "root@h3")
			st2, err := c2.ensureStateStore(t.Context(), prodDir(t, home2).Cluster)
			if err != nil {
				t.Fatal(err)
			}
			csRec2, _ := st2.GetClusterState(t.Context())
			nodeRecs2, _ := st2.ListNodes(t.Context())

			runCtx, cancelRun := context.WithCancel(t.Context())
			defer cancelRun()
			var c2Calls atomic.Int32
			released2 := make(chan struct{})
			srvCancel := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
						ClusterState: &csRec2,
						NodeRecords:  nodeRecs2,
					})
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-cancel\"}\n\n"))
					if f, ok := w.(http.Flusher); ok {
						f.Flush()
					}
					select {
					case <-released2:
					case <-r.Context().Done():
					}
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-cancel/confirm":
					if c2Calls.Add(1) == 2 {
						cancelRun()
						<-r.Context().Done()
						return
					}
					w.WriteHeader(http.StatusNoContent)
				case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-cancel":
					select {
					case <-released2:
					default:
						close(released2)
					}
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srvCancel.Close()
			pinCancel := apiclient.CertFingerprint(srvCancel.Certificate())

			var uninstalled2 []string
			env2 := fakeEnvFor(c2, home2, &bytes.Buffer{})
			baseOrch2 := env2.Orchestrator
			env2.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
				return &uninstallHookOrchestrator{
					Orchestrator: baseOrch2(host),
					onUninstall: func(ctx context.Context, host orchestrator.Host, n model.Node) error {
						uninstalled2 = append(uninstalled2, n.Name)
						return baseOrch2(host).Uninstall(ctx, host, n)
					},
				}
			}
			env2.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
				cl, err := apiclient.NewDirect(srvCancel.URL, "tok-cancel", pinCancel)
				if err != nil {
					return nil, func() {}, err
				}
				return cl, func() {}, nil
			}
			env2.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
				pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
				return pt, pt
			}
			err = New(env2).Run(runCtx, []string{"mooctl", "cluster", "remove", "prod"})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cluster remove err on cancel during confirm = %v, want context.Canceled", err)
			}
			if len(uninstalled2) != 1 {
				t.Fatalf("uninstalled2 = %v, want only first worker before cancel", uninstalled2)
			}
		})
	})

	t.Run("last-node removal with --unreachable refuses 409 lock conflict and tolerates 503 when server state unavailable", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
		if err != nil {
			t.Fatal(err)
		}
		csRec, err := st.GetClusterState(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		nodeRecs, err := st.ListNodes(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		stateStatus := http.StatusOK
		lockStatus := http.StatusServiceUnavailable
		lockBody := `{"code":"service_unavailable","message":"server is shutting down"}`
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				if stateStatus != http.StatusOK {
					w.WriteHeader(stateStatus)
					_, _ = w.Write([]byte(`{"code":"service_unavailable","message":"server unavailable"}`))
					return
				}
				_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
					ClusterState: &csRec,
					NodeRecords:  nodeRecs,
				})
			case r.Method == http.MethodPost && (r.URL.Path == "/api/v1/cluster/lock" || r.URL.Path == "/api/v1/cluster/bootstrap"):
				w.WriteHeader(lockStatus)
				_, _ = w.Write([]byte(lockBody))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()
		pin := apiclient.CertFingerprint(srv.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srv.URL, "tok-unreach", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}

		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "--unreachable", "--yes", "node1"}); err == nil {
			t.Fatalf("last-node --unreachable succeeded despite reachable server state + 503 lock\n%s", out.String())
		}
		if !c.hosts["root@h1"].k3s {
			t.Fatal("h1 engine uninstalled despite reachable server state + 503 lock")
		}

		stateStatus = http.StatusServiceUnavailable
		lockStatus = http.StatusConflict
		lockBody = `{"code":"lock_held","message":"another operation is already running"}`
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "--unreachable", "--yes", "node1"}); err == nil {
			t.Fatalf("last-node --unreachable succeeded despite 409 lock conflict\n%s", out.String())
		}
		if !c.hosts["root@h1"].k3s {
			t.Fatal("h1 engine uninstalled despite 409 lock conflict")
		}

		lockStatus = http.StatusServiceUnavailable
		lockBody = `{"code":"service_unavailable","message":"server is shutting down"}`
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "--unreachable", "--yes", "node1"}); err != nil {
			t.Fatalf("last-node --unreachable with unavailable server state and 503 lock = %v, want nil\n%s", err, out.String())
		}
	})

	t.Run("cluster remove aborts before CP uninstall when server confirm rejects lock even while SSE stream stays open", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		confirmCalled := false
		srvReject := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
					ClusterState: &store.ClusterRecord{Ref: "prod"},
					NodeRecords: []store.NodeRecord{
						{Name: "node1", ControlPlane: true, Target: "root@h1", PrivateAddress: "10.0.0.1", Status: store.NodeStatusActive},
					},
				})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-stale\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-stale/confirm":
				confirmCalled = true
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"code":"lock_lost","message":"cluster lock is no longer held"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srvReject.Close()
		pin := apiclient.CertFingerprint(srvReject.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srvReject.URL, "tok-stale-confirm", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("cluster remove err = %v, want ErrLockLost", err)
		}
		if !confirmCalled {
			t.Fatal("POST /api/v1/cluster/lock/hold-stale/confirm was not called")
		}
		if got := c.orch.made("Uninstall"); len(got) != 0 {
			t.Fatalf("cluster remove ran Uninstall despite confirm lock_lost: %v", got)
		}
	})

	t.Run("cluster remove aborts when re-read server snapshot becomes empty", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		snapCalls := 0
		srvEmpty := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				snapCalls++
				w.Header().Set("Content-Type", "application/json")
				if snapCalls == 1 {
					_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
						ClusterState: &store.ClusterRecord{Ref: "prod"},
						NodeRecords: []store.NodeRecord{
							{Name: "node1", ControlPlane: true, Target: "root@h1", PrivateAddress: "10.0.0.1", Status: store.NodeStatusActive},
						},
					})
					return
				}
				_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-empty\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
			case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-empty":
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srvEmpty.Close()
		pin := apiclient.CertFingerprint(srvEmpty.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srvEmpty.URL, "tok-empty", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"}); err == nil || !strings.Contains(err.Error(), "no longer available") {
			t.Fatalf("cluster remove with empty re-read snapshot = %v, want no longer available error", err)
		}
		if got := c.orch.made("Uninstall"); len(got) != 0 {
			t.Fatalf("cluster remove ran Uninstall despite disappearing snapshot: %v", got)
		}
	})

	t.Run("cluster remove tolerates legacy 404 confirm while stream stays open and fails closed on 503 confirm", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name          string
			confirmStatus int
			wantErr       bool
		}{
			{"legacy 404 confirm succeeds while stream open", http.StatusNotFound, false},
			{"503 confirm fails closed without uninstall", http.StatusServiceUnavailable, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				c, home := fakeProd(t)
				mustRun(t, c, home, "cluster", "node-add", "root@h1")

				srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
						w.Header().Set("Content-Type", "application/json")
						_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
							ClusterState: &store.ClusterRecord{Ref: "prod"},
							NodeRecords: []store.NodeRecord{
								{Name: "node1", ControlPlane: true, Target: "root@h1", PrivateAddress: "10.0.0.1", Status: store.NodeStatusActive},
							},
						})
					case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
						w.Header().Set("Content-Type", "text/event-stream")
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-compat\"}\n\n"))
						if f, ok := w.(http.Flusher); ok {
							f.Flush()
						}
						<-r.Context().Done()
					case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-compat/confirm":
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(tc.confirmStatus)
						_, _ = w.Write([]byte(`{"code":"service_unavailable","message":"busy"}`))
					case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-compat":
						w.WriteHeader(http.StatusNoContent)
					default:
						w.WriteHeader(http.StatusNotFound)
					}
				}))
				defer srv.Close()
				pin := apiclient.CertFingerprint(srv.Certificate())

				var out bytes.Buffer
				env := fakeEnvFor(c, home, &out)
				env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
					cl, err := apiclient.NewDirect(srv.URL, "tok-compat", pin)
					if err != nil {
						return nil, func() {}, err
					}
					return cl, func() {}, nil
				}
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
					pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
					return pt, pt
				}
				err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
				if tc.wantErr {
					if err == nil {
						t.Fatalf("cluster remove succeeded despite confirm %d", tc.confirmStatus)
					}
					if got := c.orch.made("Uninstall"); len(got) != 0 {
						t.Fatalf("Uninstall ran despite confirm %d: %v", tc.confirmStatus, got)
					}
				} else if err != nil {
					t.Fatalf("cluster remove with legacy 404 confirm = %v, want nil", err)
				}
			})
		}
	})

	t.Run("cluster remove --unreachable refuses when CP reconnects before teardown", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")

		c.hosts["root@h1"].unreachable = true
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) {
				c.hosts["root@h1"].unreachable = false
				return "prod", nil
			}}
			return pt, pt
		}
		err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "--unreachable", "prod"})
		if err == nil || !strings.Contains(err.Error(), "became reachable meanwhile") {
			t.Fatalf("cluster remove --unreachable after CP reconnect = %v, want became reachable error", err)
		}
		if got := c.orch.made("Uninstall"); len(got) != 0 {
			t.Fatalf("Uninstall ran despite CP becoming reachable: %v", got)
		}
	})

	t.Run("last-node node-remove confirms lock against real server and aborts when lease is stolen", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		st, err := c.ensureStateStore(t.Context(), prodDir(t, home).Cluster)
		if err != nil {
			t.Fatal(err)
		}
		authSvc := auth.New(st)
		rawTok, _, err := authSvc.CreateAPIToken(t.Context(), "cli-real-confirm", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		svc := server.NewServiceWithBootID(c.orch, st, "boot-cli-real-confirm")
		srv := server.New(svc, authSvc)
		ts := httptest.NewTLSServer(srv)
		defer func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		}()
		pin := apiclient.CertFingerprint(ts.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		baseOrch := env.Orchestrator
		stolen := false
		env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
			return &nodesHookOrchestrator{
				Orchestrator: baseOrch(host),
				onNodes: func(ctx context.Context) ([]model.NodeState, error) {
					if !stolen {
						if lockRec, lerr := st.GetOperationLock(ctx); lerr == nil {
							if opRec, oerr := st.GetOperation(ctx, lockRec.OperationID); oerr == nil && opRec.Kind == "cluster.remove" {
								stolen = true
								_ = st.ReleaseOperationLock(ctx, lockRec.OperationID, lockRec.BootID)
							}
						}
					}
					return baseOrch(host).Nodes(ctx)
				},
			}
		}
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(ts.URL, rawTok, pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "--yes", "node1"})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("node-remove with stolen server lease = %v, want ErrLockLost", err)
		}
		if !stolen {
			t.Fatal("test did not observe cluster.remove lock in SQLite")
		}
		if got := c.orch.made("Uninstall"); len(got) != 0 {
			t.Fatalf("Uninstall ran despite stolen server lease: %v", got)
		}
	})

	t.Run("cluster remove --unreachable fails closed on snapshot 503 after lock acquired and last-node tolerates legacy 404 confirm", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		srv503Snap := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"service_unavailable","message":"db busy"}`))
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-snap-503\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
			case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-snap-503":
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv503Snap.Close()
		pin := apiclient.CertFingerprint(srv503Snap.Certificate())

		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srv503Snap.URL, "tok-snap-503", pin)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "prod", nil }}
			return pt, pt
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "--unreachable", "prod"}); err == nil {
			t.Fatal("cluster remove --unreachable succeeded despite 503 snapshot after serverLock acquired")
		}
		if got := c.orch.made("Uninstall"); len(got) != 0 {
			t.Fatalf("Uninstall ran despite 503 snapshot after lock acquired: %v", got)
		}

		c2, home2 := fakeProd(t)
		mustRun(t, c2, home2, "cluster", "node-add", "root@h1")
		st2, err := c2.ensureStateStore(t.Context(), prodDir(t, home2).Cluster)
		if err != nil {
			t.Fatal(err)
		}
		csRec2, err := st2.GetClusterState(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		nodeRecs2, err := st2.ListNodes(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		srvLegacy404 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/state":
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(server.ClusterStateSnapshotResponse{
					ClusterState: &csRec2,
					NodeRecords:  nodeRecs2,
				})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-legacy-404\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srvLegacy404.Close()
		pin2 := apiclient.CertFingerprint(srvLegacy404.Certificate())
		var out2 bytes.Buffer
		env2 := fakeEnvFor(c2, home2, &out2)
		env2.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
			cl, err := apiclient.NewDirect(srvLegacy404.URL, "tok-leg-404", pin2)
			if err != nil {
				return nil, func() {}, err
			}
			return cl, func() {}, nil
		}
		if err := New(env2).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "--yes", "node1"}); err != nil {
			t.Fatalf("last-node node-remove with legacy 404 confirm = %v, want nil\n%s", err, out2.String())
		}
	})
}

type nodesHookOrchestrator struct {
	orchestrator.Orchestrator
	onNodes func(context.Context) ([]model.NodeState, error)
}

func (n *nodesHookOrchestrator) Nodes(ctx context.Context) ([]model.NodeState, error) {
	if n.onNodes != nil {
		return n.onNodes(ctx)
	}
	return n.Orchestrator.Nodes(ctx)
}

type uninstallHookOrchestrator struct {
	orchestrator.Orchestrator
	onUninstall func(context.Context, orchestrator.Host, model.Node) error
}

func (u *uninstallHookOrchestrator) Uninstall(ctx context.Context, host orchestrator.Host, n model.Node) error {
	if u.onUninstall != nil {
		return u.onUninstall(ctx, host, n)
	}
	return u.Orchestrator.Uninstall(ctx, host, n)
}
