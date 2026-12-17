package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestClusterInitStampsDefaultsExceptConsoleOnEdgeAndDevReleaseURL(t *testing.T) {
	t.Parallel()
	defs := defaults.Load()

	t.Run("release build stamps engine and always-on components", func(t *testing.T) {
		home := newHome(t)
		var out strings.Builder
		env := Env{
			Home:      home,
			ConfigDir: home,
			Root:      filepath.Join(home, "clusters"),
			Stdout:    &out,
			Stderr:    &out,
			BuildInfo: &buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true},
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "init", "prod"}); err != nil {
			t.Fatalf("cluster init: %v\n%s", err, out.String())
		}
		d := prodDir(t, home)
		if d.Cluster.Engine != (clusterdir.Engine{Type: defs.Engine.Type, Version: defs.Engine.Version}) {
			t.Errorf("engine = %+v, want %+v", d.Cluster.Engine, defs.Engine)
		}
		wantComps := clusterdir.Components{
			Console:     defs.Components.Console,
			Zot:         defs.Components.Zot,
			CertManager: defs.Components.CertManager,
		}
		if d.Cluster.Components != wantComps {
			t.Errorf("components = %+v, want %+v", d.Cluster.Components, wantComps)
		}
	})

	t.Run("edge build omits console component so edge tarball track runs", func(t *testing.T) {
		home := newHome(t)
		var out strings.Builder
		env := Env{
			Home:      home,
			ConfigDir: home,
			Root:      filepath.Join(home, "clusters"),
			Stdout:    &out,
			Stderr:    &out,
			BuildInfo: &buildinfo.Info{Version: "edge", Channel: buildinfo.ChannelEdge, Commit: "abcdef1234567", Release: true},
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "init", "prod"}); err != nil {
			t.Fatalf("cluster init: %v\n%s", err, out.String())
		}
		d := prodDir(t, home)
		if d.Cluster.Components.Console != "" {
			t.Errorf("edge cluster init stamped console = %q, want empty", d.Cluster.Components.Console)
		}
		if d.Cluster.Components.Zot != defs.Components.Zot || d.Cluster.Components.CertManager != defs.Components.CertManager {
			t.Errorf("components = %+v, want zot=%s cert_manager=%s", d.Cluster.Components, defs.Components.Zot, defs.Components.CertManager)
		}
	})

	t.Run("dev build omits console component so MOOCTL_RELEASE_URL works", func(t *testing.T) {
		home := newHome(t)
		var out strings.Builder
		env := Env{
			Home:      home,
			ConfigDir: home,
			Root:      filepath.Join(home, "clusters"),
			Stdout:    &out,
			Stderr:    &out,
			BuildInfo: &buildinfo.Info{Version: "dev", Channel: buildinfo.ChannelDev},
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "init", "prod"}); err != nil {
			t.Fatalf("cluster init: %v\n%s", err, out.String())
		}
		d := prodDir(t, home)
		if d.Cluster.Components.Console != "" {
			t.Errorf("dev cluster init stamped console = %q, want empty", d.Cluster.Components.Console)
		}
		if d.Cluster.Components.Zot != defs.Components.Zot || d.Cluster.Components.CertManager != defs.Components.CertManager {
			t.Errorf("components = %+v, want zot=%s cert_manager=%s", d.Cluster.Components, defs.Components.Zot, defs.Components.CertManager)
		}
	})
}

func TestOnDemandComponentVersionsAndReconciliation(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	d := prodDir(t, home)
	state, ok, err := d.State()
	if err != nil || !ok {
		t.Fatalf("State: ok=%v err=%v", ok, err)
	}
	defs := defaults.Load()
	if state.Engine != (clusterdir.Engine{Type: defs.Engine.Type, Version: defs.Engine.Version}) {
		t.Fatalf("state.Engine = %+v", state.Engine)
	}
	if state.Components.Console != defs.Components.Console || state.Components.Zot != defs.Components.Zot || state.Components.CertManager != defs.Components.CertManager {
		t.Fatalf("state.Components = %+v", state.Components)
	}
	if state.Components.MetricsServer != "" || len(state.Storage) != 0 {
		t.Fatalf("optional components/storage recorded before enable: comps=%+v storage=%+v", state.Components, state.Storage)
	}
	if c.consoleRuns != consoleImageRef(defs.Components.Console) {
		t.Fatalf("console image = %q, want %q", c.consoleRuns, consoleImageRef(defs.Components.Console))
	}

	clusterPath := filepath.Join(d.Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	updated := string(raw) + "\nfeatures:\n  metrics_server: true\n"
	if err := os.WriteFile(clusterPath, []byte(updated), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")

	state, _, err = d.State()
	if err != nil {
		t.Fatal(err)
	}
	if state.Components.MetricsServer != defs.Components.MetricsServer {
		t.Fatalf("metrics_server state = %q, want %q", state.Components.MetricsServer, defs.Components.MetricsServer)
	}

	bumped := strings.Replace(updated, "components:\n", "components:\n  console: v0.2.0\n  metrics_server: v0.10.0\n", 1)
	if !strings.Contains(bumped, "console: v0.2.0") {
		bumped = updated + "\ncomponents:\n  console: v0.2.0\n  metrics_server: v0.10.0\n"
	}
	if err := os.WriteFile(clusterPath, []byte(bumped), 0o644); err != nil {
		t.Fatal(err)
	}
	out := mustRun(t, c, home, "cluster", "apply", "-y")
	if !strings.Contains(out, "~ console: v0.1.0 -> v0.2.0") {
		t.Errorf("plan missing console version diff:\n%s", out)
	}
	state, _, err = d.State()
	if err != nil {
		t.Fatal(err)
	}
	if state.Components.Console != "v0.2.0" || state.Components.MetricsServer != "v0.10.0" {
		t.Fatalf("state after upgrade = %+v", state.Components)
	}
	if c.consoleRuns != "ghcr.io/moostackhq/console:v0.2.0" {
		t.Fatalf("console image after apply = %q", c.consoleRuns)
	}

	noComps := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: " + defs.Engine.Version + "\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\nfeatures:\n  metrics_server: true\n"
	if err := os.WriteFile(clusterPath, []byte(noComps), 0o644); err != nil {
		t.Fatal(err)
	}
	out = mustRun(t, c, home, "cluster", "apply", "-y")
	if strings.Contains(out, "Components:") || strings.Contains(out, "Features:") {
		t.Errorf("cluster apply with omitted components unexpectedly reconciled components/features:\n%s", out)
	}
	out = mustRun(t, c, home, "cluster", "apply", "-y")
	if !strings.Contains(out, "up to date") {
		t.Errorf("second cluster apply with omitted components = %q, want up to date", out)
	}
	state, _, err = d.State()
	if err != nil {
		t.Fatal(err)
	}
	if state.Components.Console != "v0.2.0" || state.Components.MetricsServer != "v0.10.0" {
		t.Fatalf("omitting components overwrote state: %+v", state.Components)
	}

	for _, tc := range []struct {
		name string
		yaml string
		want string
	}{
		{"engine", strings.Replace(noComps, defs.Engine.Version, "v1.38.0+k3s1", 1), "engine cannot be changed while provisioned nodes exist"},
		{"zot", noComps + "components:\n  zot: v2.9.9\n", "component zot cannot be changed in place"},
		{"cert_manager", noComps + "components:\n  cert_manager: v1.99.0\n", "component cert_manager cannot be changed in place"},
	} {
		t.Run("refuse "+tc.name, func(t *testing.T) {
			if err := os.WriteFile(clusterPath, []byte(tc.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			var out strings.Builder
			env := fakeEnvFor(c, home, nil)
			env.Stdout, env.Stderr = &out, &out
			err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "apply", "-y"})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("cluster apply(%s) = %v, want %q", tc.name, err, tc.want)
			}
		})
	}
	if err := os.WriteFile(clusterPath, []byte(strings.Replace(noComps, "  metrics_server: true\n", "", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")
	if st, _, err := d.State(); err != nil || st.Components.MetricsServer != "" {
		t.Fatalf("metrics_server state after disable = %q, err=%v", st.Components.MetricsServer, err)
	}
}

func TestStatusReportsAvailableUpdatesAgainstEmbeddedDefaults(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	d := prodDir(t, home)
	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Engine.Version = "v1.36.0+k3s1"
		s.Components.Console = "v0.0.9"
		s.Components.Zot = "v2.0.0"
		s.Components.CertManager = "v1.20.0"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	statusOut := mustRun(t, c, home, "cluster", "status")
	defs := defaults.Load()
	for _, want := range []string{
		"Updates available:",
		"k3s: v1.36.0+k3s1 -> " + defs.Engine.Version,
		"console: v0.0.9 -> " + defs.Components.Console,
		"zot: v2.0.0 -> " + defs.Components.Zot,
		"cert_manager: v1.20.0 -> " + defs.Components.CertManager,
	} {
		if !strings.Contains(statusOut, want) {
			t.Errorf("cluster status missing %q:\n%s", want, statusOut)
		}
	}
}

func TestHetznerCSIVersionReconcileAndRemoval(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}
	key := sshKey(t, home)

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	if st, _, err := prodDir(t, home).State(); err != nil || st.Storage["hetzner"] != "" {
		t.Fatalf("storage[hetzner] recorded before enable: st=%q err=%v", st.Storage["hetzner"], err)
	}

	_, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok_1\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y")
	if err != nil {
		t.Fatalf("storage set hetzner: %v\n%s", err, stderr)
	}
	st, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if st.Storage["hetzner"] != defaults.Load().Storage["k3s"]["hetzner"] {
		t.Fatalf("storage[hetzner] state after enable = %q", st.Storage["hetzner"])
	}

	clusterPath := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	withBump := strings.Replace(string(raw), "    hetzner:\n", "    hetzner:\n      version: v2.26.0\n", 1)
	if !strings.Contains(withBump, "version: v2.26.0") {
		t.Fatalf("failed to inject storage provider version into cluster.yaml:\n%s", raw)
	}
	if err := os.WriteFile(clusterPath, []byte(withBump), 0o644); err != nil {
		t.Fatal(err)
	}
	out := mustRun(t, c, home, "--key", key, "cluster", "apply", "-y")
	if !strings.Contains(out, "~ hetzner version: v2.25.0 -> v2.26.0") {
		t.Errorf("plan missing hetzner version diff:\n%s", out)
	}
	st2, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if st2.Storage["hetzner"] != "v2.26.0" {
		t.Fatalf("storage[hetzner] state after upgrade = %q, want v2.26.0", st2.Storage["hetzner"])
	}

	withTrailing := strings.Replace(withBump, "version: v2.26.0", "version: v2.26.0_", 1)
	if err := os.WriteFile(clusterPath, []byte(withTrailing), 0o644); err != nil {
		t.Fatal(err)
	}
	out2 := mustRun(t, c, home, "--key", key, "cluster", "apply", "-y")
	if !strings.Contains(out2, "~ hetzner version: v2.26.0 -> v2.26.0_") {
		t.Errorf("plan missed hetzner exact-tag reconciliation from v2.26.0 to v2.26.0_:\n%s", out2)
	}
	liveAfter, err := c.orch.ClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if hs, ok := findStorageState(liveAfter.Storage, "hetzner"); !ok || hs.Version != "v2.26.0_" {
		t.Fatalf("live hetzner version after exact-tag upgrade = %+v (ok=%t), want v2.26.0_", hs, ok)
	}

	_, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "remove", "hetzner", "-y")
	if err != nil {
		t.Fatalf("storage remove hetzner: %v\n%s", err, stderr)
	}
	st3, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if st3.Storage["hetzner"] != "" {
		t.Fatalf("storage[hetzner] state remained after removal: %q", st3.Storage["hetzner"])
	}
}

func TestLiveImageDriftWithEmptyLiveVersionReportsStatusDriftAndReconciles(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	key := sshKey(t, home)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")

	clusterPath := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterPath, []byte(string(raw)+"\nfeatures:\n  metrics_server: true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")
	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok_1\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
		t.Fatalf("storage set hetzner: %v\n%s", err, stderr)
	}

	if err := c.orch.Fake.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: defaults.Load().Components.MetricsServer}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	c.orch.Fake.SetFeaturesState(model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: ""})
	c.orch.SetStorageState(testHetznerState("ext4", model.StorageSecretHash(map[string]string{"token": "hc_tok_1"}), "", true))

	statusOut := mustRun(t, c, home, "cluster", "status")
	if !strings.Contains(statusOut, "component metrics_server on prod differs from cluster.state.yaml") {
		t.Errorf("cluster status missed drifted metrics_server with empty live version:\n%s", statusOut)
	}
	if !strings.Contains(statusOut, "storage/hetzner on prod differs from cluster.state.yaml") {
		t.Errorf("cluster status missed drifted storage/hetzner with empty live version:\n%s", statusOut)
	}

	applyOut := mustRun(t, c, home, "--key", key, "cluster", "apply", "-y")
	if !strings.Contains(applyOut, "~ hetzner version: unknown -> "+defaults.Load().Storage["k3s"]["hetzner"]) {
		t.Errorf("cluster apply missed hetzner reconciliation from unknown live version:\n%s", applyOut)
	}
	live, err := c.orch.ClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if live.Features.MetricsServerVersion != defaults.Load().Components.MetricsServer {
		t.Errorf("metrics_server live version after apply = %q, want %q", live.Features.MetricsServerVersion, defaults.Load().Components.MetricsServer)
	}
}

func TestShortcutCommandsRefuseLiveMetricsHetznerAndConsoleDrift(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	key := sshKey(t, home)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	clusterPath := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterPath, []byte(string(raw)+"\nfeatures:\n  metrics_server: true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")
	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok_1\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
		t.Fatalf("storage set hetzner: %v\n%s", err, stderr)
	}

	t.Run("metrics_server empty live version blocks node-add", func(t *testing.T) {
		c.orch.Fake.SetFeaturesState(model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: ""})
		defer c.orch.Fake.SetFeaturesState(model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: defaults.Load().Components.MetricsServer})
		var out strings.Builder
		env := fakeEnvFor(c, home, nil)
		env.Stdout, env.Stderr = &out, &out
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h2"}); err == nil || !strings.Contains(err.Error(), "feature drift") {
			t.Fatalf("node-add with empty metrics_server version = %v, want feature drift refusal", err)
		}
	})

	t.Run("hetzner drifted live version blocks node-add", func(t *testing.T) {
		tokHash := model.StorageSecretHash(map[string]string{"token": "hc_tok_1"})
		c.orch.SetStorageState(testHetznerState("ext4", tokHash, "v2.24.0", true))
		defer c.orch.SetStorageState(testHetznerState("ext4", tokHash, defaults.Load().Storage["k3s"]["hetzner"], true))
		var out strings.Builder
		env := fakeEnvFor(c, home, nil)
		env.Stdout, env.Stderr = &out, &out
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h2"}); err == nil || !strings.Contains(err.Error(), "storage drift") {
			t.Fatalf("node-add with drifted hetzner version = %v, want storage drift refusal", err)
		}
	})

	t.Run("missing live console blocks node-add", func(t *testing.T) {
		c.orch.SetConsoleState(model.ConsoleSpec{})
		var out strings.Builder
		env := fakeEnvFor(c, home, nil)
		env.Stdout, env.Stderr = &out, &out
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h2"}); err == nil || !strings.Contains(err.Error(), "console drift") {
			t.Fatalf("node-add with missing live console = %v, want console drift refusal", err)
		}
	})
}

func TestEdgeAndDevConsoleTracksDeletedRepairAndStatusAgreement(t *testing.T) {
	t.Parallel()

	t.Run("edge explicit components.console overrides tarball track", func(t *testing.T) {
		c, home := fakeProd(t)
		c.release = "http://127.0.0.1:1/should-not-be-called"
		c.buildInfo = &buildinfo.Info{Version: "edge", Channel: buildinfo.ChannelEdge, Commit: "abcdef1234567", Release: true}
		clusterPath := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
		raw, err := os.ReadFile(clusterPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(clusterPath, []byte(strings.Replace(string(raw), "components:\n", "nodes:\n  node1:\n    target: root@h1\n    control_plane: true\ncomponents:\n  console: v0.2.0\n", 1)), 0o644); err != nil {
			t.Fatal(err)
		}
		mustRun(t, c, home, "cluster", "apply", "-y")
		if c.consoleRuns != "ghcr.io/moostackhq/console:v0.2.0" {
			t.Fatalf("console image = %q, want ghcr.io/moostackhq/console:v0.2.0", c.consoleRuns)
		}
	})

	t.Run("deleted live edge console repaired by cluster apply", func(t *testing.T) {
		c, home := fakeProd(t)
		c.buildInfo = &buildinfo.Info{Version: "edge", Channel: buildinfo.ChannelEdge, Commit: "abcdef1234567", Release: true}
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.orch.SetConsoleState(model.ConsoleSpec{})

		statusOut := mustRun(t, c, home, "cluster", "status")
		if !strings.Contains(statusOut, "component console on prod differs from cluster.state.yaml (edge-abcdef1)") {
			t.Fatalf("status missing edge console drift:\n%s", statusOut)
		}
		applyOut := mustRun(t, c, home, "cluster", "apply", "-y")
		if strings.Contains(applyOut, "up to date") {
			t.Fatalf("cluster apply claimed up to date despite deleted edge console:\n%s", applyOut)
		}
		live, err := c.orch.ClusterState(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if live.Console.Image == "" || live.Console.Version != "edge-abcdef1" {
			t.Fatalf("live console after repair = %+v, want edge-abcdef1", live.Console)
		}
	})

	t.Run("explicit OCI tag edge in cluster.yaml agrees between status and apply and survives omission", func(t *testing.T) {
		c, home := fakeProd(t)
		c.buildInfo = &buildinfo.Info{Version: "edge", Channel: buildinfo.ChannelEdge, Commit: "abcdef1234567", Release: true}
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		clusterPath := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
		raw, err := os.ReadFile(clusterPath)
		if err != nil {
			t.Fatal(err)
		}
		withEdgeOCI := strings.Replace(string(raw), "components:\n", "components:\n  console: edge-abcdef1\n", 1)
		if err := os.WriteFile(clusterPath, []byte(withEdgeOCI), 0o644); err != nil {
			t.Fatal(err)
		}
		statusOut := mustRun(t, c, home, "cluster", "status")
		if !strings.Contains(statusOut, "component console on prod differs from cluster.state.yaml") {
			t.Fatalf("status missed OCI vs Zot console mismatch when cluster.yaml sets console: edge-abcdef1:\n%s", statusOut)
		}
		mustRun(t, c, home, "cluster", "apply", "-y")
		if c.consoleRuns != "ghcr.io/moostackhq/console:edge-abcdef1" {
			t.Fatalf("console image after explicit OCI tag = %q", c.consoleRuns)
		}
		if err := os.WriteFile(clusterPath, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		mustRun(t, c, home, "cluster", "apply", "-y")
		if c.consoleRuns != "ghcr.io/moostackhq/console:edge-abcdef1" {
			t.Fatalf("omitting explicit OCI edge tag switched console image to %q", c.consoleRuns)
		}
	})
}

func TestInterruptedStateRecoveryStaleDisabledDriftAndCatalogRemoved(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}
	mustRun(t, c, home, "cluster", "node-add", "root@h1")

	var catOut strings.Builder
	catEnv := fakeEnvFor(c, home, nil)
	catEnv.Stdout, catEnv.Stderr = &catOut, &catOut
	if err := New(catEnv).Run(t.Context(), []string{"mooctl", "catalog", "show"}); err == nil {
		t.Fatalf("mooctl catalog show succeeded, want unknown command refusal")
	}

	d := prodDir(t, home)
	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Components.MetricsServer = "v0.8.0"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	statusOut := mustRun(t, c, home, "cluster", "status")
	if !strings.Contains(statusOut, "component metrics_server in cluster.state.yaml (v0.8.0) is stale while disabled") {
		t.Fatalf("status missed stale disabled metrics_server drift:\n%s", statusOut)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")
	if st, _, err := d.State(); err != nil || st.Components.MetricsServer != "" {
		t.Fatalf("SyncComponents did not clear stale disabled metrics_server: %q err=%v", st.Components.MetricsServer, err)
	}

	c.orch.SetConsoleState(model.ConsoleSpec{})
	mustRun(t, c, home, "cluster", "apply", "-y")
	live, err := c.orch.ClusterState(t.Context())
	if err != nil || live.Console.Image != consoleImageRef(defaults.Load().Components.Console) {
		t.Fatalf("deleted OCI console not repaired by cluster apply: %+v err=%v", live.Console, err)
	}
}

func TestAvailableUpdatesSkipsNonSemverAndChecksOptionalComponents(t *testing.T) {
	t.Parallel()
	defs := defaults.Load()
	updates := availableComponentUpdates(clusterdir.State{
		Engine: clusterdir.Engine{Type: "k3s", Version: defs.Engine.Version},
		Components: clusterdir.Components{
			Console:       "edge-abc1234",
			Zot:           defs.Components.Zot,
			CertManager:   defs.Components.CertManager,
			MetricsServer: "v0.8.0",
		},
		Storage: map[string]string{
			"hetzner": "v2.24.0",
		},
	})
	if len(updates) != 2 || updates[0].Component != "metrics_server" || updates[1].Component != "storage/hetzner" {
		t.Fatalf("availableComponentUpdates = %+v, want metrics_server and storage/hetzner only", updates)
	}
	devUpdates := availableComponentUpdates(clusterdir.State{
		Engine: clusterdir.Engine{Type: "k3s", Version: defs.Engine.Version},
		Components: clusterdir.Components{
			Console:     "dev",
			Zot:         defs.Components.Zot,
			CertManager: defs.Components.CertManager,
		},
	})
	if len(devUpdates) != 0 {
		t.Fatalf("availableComponentUpdates(dev) = %+v, want empty", devUpdates)
	}
}

func TestStatusAndApplyAgreeWhenStateStorageMissingAndLiveDiffersFromDefault(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok\n"), nil, "--key", key,
		"cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
		t.Fatalf("set hetzner: %v\n%s", err, stderr)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Storage = nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "clear state storage")
	liveBefore, _ := c.orch.ClusterState(t.Context())
	for _, s := range liveBefore.Storage {
		if s.Name == "hetzner" {
			old := s.Clone()
			old.Version = "v2.24.0"
			c.orch.SetStorageState(old)
		}
	}

	_, applyErrOut, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "--dry-run")
	if err != nil {
		t.Fatalf("apply --dry-run: %v\n%s", err, applyErrOut)
	}
	if !strings.Contains(applyErrOut, "v2.24.0 ->") {
		t.Fatalf("apply --dry-run missing version upgrade:\n%s", applyErrOut)
	}
	statusOut, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "status")
	if err != nil {
		t.Fatalf("cluster status: %v", err)
	}
	if !strings.Contains(statusOut, "Drift:") || !strings.Contains(statusOut, "storage/hetzner") {
		t.Fatalf("cluster status missed drift when state.Storage missing and live != default:\n%s", statusOut)
	}
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "node-add", "-y", "root@h2"); err == nil || !strings.Contains(err.Error(), "storage drift") {
		t.Fatalf("node-add with missing state.Storage and outdated live version = %v, want storage drift refusal", err)
	}
}
