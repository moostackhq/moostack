package cli

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/catalog"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func writeSignedCatalogCache(t *testing.T, cacheDir string, cat catalog.Catalog) map[string]ed25519.PublicKey {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.MarshalIndent(cat, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	sigDoc, err := catalog.Sign(payload, "test-key-1", priv)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := catalog.CacheDir(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "catalog.json"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "catalog.json.sig"), sigDoc, 0o600); err != nil {
		t.Fatal(err)
	}
	return map[string]ed25519.PublicKey{"test-key-1": pub}
}

func runWithCatalog(t *testing.T, c *fakeCluster, home string, keys map[string]ed25519.PublicKey, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.CatalogKeys = keys
	err := New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod"}, args...))
	return out.String(), err
}

func TestOnDemandStatePinLockingAndRemovalOnDisable(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	if got := c.downloads.Load(); got != 0 {
		t.Fatalf("release track downloaded %d files, want 0", got)
	}

	d := prodDir(t, home)
	state, ok, err := d.State()
	if err != nil || !ok {
		t.Fatalf("State: ok=%t err=%v", ok, err)
	}
	if !state.Engine.HasPin() || state.Engine.SHA256["amd64"] == "" || state.Engine.SHA256["arm64"] == "" {
		t.Fatalf("engine missing cryptographic pins in cluster.state.yaml: %+v", state.Engine)
	}
	if state.Components.Console == nil || state.Components.Console.Channel != "" || !strings.HasPrefix(state.Components.Console.Image, "ghcr.io/moostackhq/console:v0.1.0@sha256:") {
		t.Fatalf("console state = %+v, want GHCR digest without channel", state.Components.Console)
	}
	if state.Components.Zot == nil || state.Components.Zot.Version == "" || state.Components.Zot.SHA256["amd64"] == "" {
		t.Fatalf("zot state = %+v, want version + sha256", state.Components.Zot)
	}
	if state.Components.CertManager == nil || !strings.HasPrefix(state.Components.CertManager.Chart, "oci://quay.io/jetstack/charts/cert-manager@sha256:") {
		t.Fatalf("cert_manager state = %+v, want OCI chart digest", state.Components.CertManager)
	}
	if state.Components.MetricsServer != nil || state.Components.HetznerCSI != nil {
		t.Fatalf("unenabled components recorded prematurely: ms=%+v hc=%+v", state.Components.MetricsServer, state.Components.HetznerCSI)
	}

	clusterPath := filepath.Join(d.Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterPath, append(raw, []byte("\nfeatures:\n  metrics_server: true\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")
	state, _, err = prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if state.Components.MetricsServer == nil || state.Components.MetricsServer.Version != "v0.9.0" || !strings.Contains(state.Components.MetricsServer.Image, "@sha256:") {
		t.Fatalf("metrics_server state after enable = %+v", state.Components.MetricsServer)
	}

	if err := os.WriteFile(clusterPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")
	state, _, err = prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if state.Components.MetricsServer != nil {
		t.Fatalf("metrics_server state still present after disable: %+v", state.Components.MetricsServer)
	}
}

func TestPinLockStabilityAcrossCatalogUpdatesAndStatusUpdateNotices(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	d := prodDir(t, home)
	beforeState, _, err := d.State()
	if err != nil {
		t.Fatal(err)
	}

	base, err := catalog.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	upgraded := base
	upgraded.Serial = 999
	upgraded.PublishedAt = "2026-12-17T00:00:00Z"

	k3sOrig := base.Components.K3s.Versions[base.Components.K3s.Default]
	upgraded.Components.K3s.Default = "v1.37.3+k3s1"
	upgraded.Components.K3s.Versions = map[string]catalog.K3sVersion{
		"v1.37.3+k3s1": k3sOrig,
	}

	conOrig := base.Components.Console.Versions[base.Components.Console.Default]
	conV2 := conOrig
	conV2.Image = "ghcr.io/moostackhq/console:v0.2.0@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	upgraded.Components.Console.Default = "v0.2.0"
	upgraded.Components.Console.Versions = map[string]catalog.ImageVersion{
		"v0.1.0": conOrig,
		"v0.2.0": conV2,
	}

	zotOrig := base.Components.Zot.Versions[base.Components.Zot.Default]
	upgraded.Components.Zot.Default = "v2.1.24"
	upgraded.Components.Zot.Versions = map[string]catalog.ZotVersion{
		"v2.1.24": zotOrig,
	}

	cmOrig := base.Components.CertManager.Versions[base.Components.CertManager.Default]
	cmIncompat := cmOrig
	cmIncompat.MinMooctl = "v9.0.0"
	upgraded.Components.CertManager.Default = "v1.22.0"
	upgraded.Components.CertManager.Versions = map[string]catalog.CertManagerVersion{
		"v1.21.3": cmOrig,
		"v1.22.0": cmIncompat,
	}

	keys := writeSignedCatalogCache(t, filepath.Join(home, ".cache"), upgraded)

	out, err := runWithCatalog(t, c, home, keys, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("cluster apply after catalog update: %v\n%s", err, out)
	}
	if !strings.Contains(out, "is up to date") {
		t.Errorf("cluster apply after catalog update = %q, want up to date", out)
	}

	out, err = runWithCatalog(t, c, home, keys, "cluster", "node-add", "-y", "root@h2")
	if err != nil {
		t.Fatalf("node-add after catalog update: %v\n%s", err, out)
	}
	afterState, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if !afterState.Engine.Equal(beforeState.Engine) || !afterState.Components.Equal(beforeState.Components) {
		t.Fatalf("pins drifted across catalog update + node-add:\n got engine=%+v comps=%+v\nwant engine=%+v comps=%+v",
			afterState.Engine, afterState.Components, beforeState.Engine, beforeState.Components)
	}

	statusOut, err := runWithCatalog(t, c, home, keys, "cluster", "status")
	if err != nil {
		t.Fatalf("cluster status: %v\n%s", err, statusOut)
	}
	for _, want := range []string{
		"Components: console v0.1.0, zot v2.1.23, cert_manager v1.21.3",
		"Updates available:",
		"- k3s: v1.37.2+k3s1 -> v1.37.3+k3s1",
		"- console: v0.1.0 -> v0.2.0",
		"- zot: v2.1.23 -> v2.1.24",
	} {
		if !strings.Contains(statusOut, want) {
			t.Errorf("cluster status missing %q:\n%s", want, statusOut)
		}
	}
	for _, forbid := range []string{"cert_manager: v1.21.3", "metrics_server:", "hetzner_csi:"} {
		if strings.Contains(statusOut, forbid) {
			t.Errorf("cluster status unexpectedly suggested %q:\n%s", forbid, statusOut)
		}
	}

	clusterPath := filepath.Join(d.Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterPath, append(raw, []byte("\ncomponents:\n  console:\n    version: v0.2.0\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = runWithCatalog(t, c, home, keys, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("cluster apply console v0.2.0: %v\n%s", err, out)
	}
	if !strings.Contains(out, "~ console: v0.1.0 -> v0.2.0") {
		t.Errorf("cluster apply plan missing console update:\n%s", out)
	}
	if c.consoleRuns != conV2.Image {
		t.Errorf("live console image = %q, want %q", c.consoleRuns, conV2.Image)
	}
	updatedState, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if updatedState.Components.Console == nil || updatedState.Components.Console.Version != "v0.2.0" || updatedState.Components.Console.Image != conV2.Image {
		t.Fatalf("state console after apply = %+v", updatedState.Components.Console)
	}
}

func TestClusterApplyReconcilesMetricsServerAndHetznerCSIAndRefusesHostComponents(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	d := prodDir(t, home)
	clusterPath := filepath.Join(d.Path, "cluster.yaml")
	baseCluster, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}

	for name, snippet := range map[string]string{
		"zot":          "\ncomponents:\n  zot:\n    version: v2.1.99\n",
		"cert_manager": "\ncomponents:\n  cert_manager:\n    version: v1.22.0\n",
	} {
		if err := os.WriteFile(clusterPath, append(append([]byte(nil), baseCluster...), []byte(snippet)...), 0o644); err != nil {
			t.Fatal(err)
		}
		out, err := onFake(t, c, home, "cluster", "apply", "-y")
		if err == nil || !strings.Contains(err.Error(), "not yet supported") {
			t.Errorf("%s in-place change = %v (%s), want upfront refusal", name, err, out)
		}
	}

	withMS := string(baseCluster) + "\nfeatures:\n  metrics_server: true\n"
	if err := os.WriteFile(clusterPath, []byte(withMS), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")

	const newMSDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	withMSUpgrade := withMS + "components:\n  metrics_server:\n    version: v0.9.1\n    digest: " + newMSDigest + "\n"
	if err := os.WriteFile(clusterPath, []byte(withMSUpgrade), 0o644); err != nil {
		t.Fatal(err)
	}
	out := mustRun(t, c, home, "cluster", "apply", "-y")
	if !strings.Contains(out, "~ metrics_server: v0.9.0 -> v0.9.1") {
		t.Errorf("metrics_server upgrade plan missing version diff:\n%s", out)
	}
	state, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	wantMSImg := "registry.k8s.io/metrics-server/metrics-server:v0.9.1@" + newMSDigest
	if state.Components.MetricsServer == nil || state.Components.MetricsServer.Version != "v0.9.1" || state.Components.MetricsServer.Image != wantMSImg {
		t.Fatalf("metrics_server state after upgrade = %+v", state.Components.MetricsServer)
	}

	baseCat, err := catalog.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	incompatCat := baseCat
	incompatCat.Serial = 500
	msEntry := baseCat.Components.MetricsServer.Versions["v0.9.0"]
	msEntry.MinMooctl = "v9.9.9"
	incompatCat.Components.MetricsServer.Versions = map[string]catalog.ImageVersion{
		"v0.9.0": baseCat.Components.MetricsServer.Versions["v0.9.0"],
		"v0.9.2": msEntry,
	}
	keys := writeSignedCatalogCache(t, filepath.Join(home, ".cache"), incompatCat)
	withIncompatMS := withMS + "components:\n  metrics_server:\n    version: v0.9.2\n"
	if err := os.WriteFile(clusterPath, []byte(withIncompatMS), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runWithCatalog(t, c, home, keys, "cluster", "apply", "-y"); err == nil || !strings.Contains(err.Error(), "requires mooctl >= v9.9.9") {
		t.Errorf("incompatible metrics_server version = %v, want min_mooctl refusal", err)
	}
}

func TestEdgeTrackHonorsExplicitConsolePinInClusterYAML(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.buildInfo = &buildinfo.Info{
		Version: "edge",
		Channel: buildinfo.ChannelEdge,
		Commit:  "861df463416c35c9042a9df97e5ba73b942469bb",
		Release: true,
	}
	d := prodDir(t, home)
	clusterPath := filepath.Join(d.Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	const pinDigest = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	withPin := string(raw) + "\ncomponents:\n  console:\n    version: v0.1.5\n    digest: " + pinDigest + "\n"
	if err := os.WriteFile(clusterPath, []byte(withPin), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")
	withPinAndNode := withPin + "nodes:\n  node1:\n    target: root@h1\n    control_plane: true\n"
	if err := os.WriteFile(clusterPath, []byte(withPinAndNode), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")

	if got := c.downloads.Load(); got != 0 {
		t.Errorf("edge build with explicit console pin downloaded %d tarballs, want 0", got)
	}
	wantImg := "ghcr.io/moostackhq/console:v0.1.5@" + pinDigest
	if c.consoleRuns != wantImg {
		t.Errorf("console image = %q, want %q", c.consoleRuns, wantImg)
	}
	state, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if state.Components.Console == nil || state.Components.Console.Version != "v0.1.5" || state.Components.Console.Image != wantImg || state.Components.Console.Channel != "" {
		t.Fatalf("console state = %+v, want v0.1.5 OCI without edge channel", state.Components.Console)
	}
}

func TestHetznerCSIOnDemandPinningReconcileAndRemoval(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}
	key := sshKey(t, home)

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	if st, _, err := prodDir(t, home).State(); err != nil || st.Components.HetznerCSI != nil {
		t.Fatalf("hetzner_csi recorded before enable: st=%+v err=%v", st.Components.HetznerCSI, err)
	}

	_, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok_1\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y")
	if err != nil {
		t.Fatalf("storage set hetzner: %v\n%s", err, stderr)
	}
	st, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if st.Components.HetznerCSI == nil || st.Components.HetznerCSI.Version != "v2.25.0" || !strings.Contains(st.Components.HetznerCSI.Images.Driver, "@sha256:") {
		t.Fatalf("hetzner_csi state after enable = %+v", st.Components.HetznerCSI)
	}

	baseCat, err := catalog.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	v26 := baseCat.Components.HetznerCSI.Versions["v2.25.0"]
	v26.Images.Driver = "docker.io/hetznercloud/hcloud-csi-driver:v2.26.0@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	upgraded := baseCat
	upgraded.Serial = 777
	upgraded.Components.HetznerCSI.Default = "v2.26.0"
	upgraded.Components.HetznerCSI.Versions = map[string]catalog.HetznerCSIVersion{
		"v2.25.0": baseCat.Components.HetznerCSI.Versions["v2.25.0"],
		"v2.26.0": v26,
	}
	keys := writeSignedCatalogCache(t, filepath.Join(home, ".cache"), upgraded)

	clusterPath := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterPath, append(raw, []byte("\ncomponents:\n  hetzner_csi:\n    version: v2.26.0\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := runWithCatalog(t, c, home, keys, "--key", key, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("cluster apply hetzner_csi v2.26.0: %v\n%s", err, out)
	}
	if !strings.Contains(out, "~ hetzner_csi: v2.25.0 -> v2.26.0") {
		t.Errorf("plan missing hetzner_csi version diff:\n%s", out)
	}
	st2, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if st2.Components.HetznerCSI == nil || st2.Components.HetznerCSI.Version != "v2.26.0" || st2.Components.HetznerCSI.Images.Driver != v26.Images.Driver {
		t.Fatalf("hetzner_csi state after upgrade = %+v", st2.Components.HetznerCSI)
	}

	if err := os.WriteFile(clusterPath, raw[:strings.Index(string(raw), "\nstorage:")], 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = runWithCatalog(t, c, home, keys, "--key", key, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("cluster apply remove hetzner: %v\n%s", err, out)
	}
	st3, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if st3.Components.HetznerCSI != nil {
		t.Fatalf("hetzner_csi still present in cluster.state.yaml after disable: %+v", st3.Components.HetznerCSI)
	}
}

func TestTamperedCatalogCacheFailsClusterInitAndWarnsInStatus(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}
	mustRun(t, c, home, "cluster", "node-add", "root@h1")

	cacheSubdir, err := catalog.CacheDir(filepath.Join(home, ".cache"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(cacheSubdir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cacheSubdir, "catalog.json"), []byte(`{"schema":1}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var initOut bytes.Buffer
	initEnv := fakeEnvFor(c, home, &initOut)
	if err := New(initEnv).Run(t.Context(), []string{"mooctl", "cluster", "init", "other"}); err == nil {
		t.Fatalf("cluster init succeeded with tampered catalog cache:\n%s", initOut.String())
	}

	var statusOut, statusErr bytes.Buffer
	statusEnv := fakeEnvFor(c, home, &statusOut)
	statusEnv.Stderr = &statusErr
	if err := New(statusEnv).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "status"}); err != nil {
		t.Fatalf("cluster status with tampered cache failed: %v\n%s", err, statusErr.String())
	}
	if !strings.Contains(statusErr.String(), "Warning: could not check component updates:") {
		t.Errorf("cluster status stderr missing tampered-cache warning:\n%s", statusErr.String())
	}
}

func TestClusterStorageRemoveHetznerSucceedsWithPinnedComponent(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}
	key := sshKey(t, home)

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok_1\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
		t.Fatalf("storage set hetzner: %v\n%s", err, stderr)
	}
	clusterPath := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterPath, append(raw, []byte("\ncomponents:\n  hetzner_csi:\n    version: v2.25.0\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "--key", key, "cluster", "apply", "-y")

	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "remove", "hetzner", "-y"); err != nil {
		t.Fatalf("storage remove hetzner with components.hetzner_csi set: %v\n%s", err, stderr)
	}
	d := prodDir(t, home)
	if d.Cluster.Storage.Hetzner != nil || d.Cluster.Components.HetznerCSI != nil {
		t.Fatalf("cluster.yaml still has hetzner or hetzner_csi: %+v", d.Cluster)
	}
	st, _, err := d.State()
	if err != nil {
		t.Fatal(err)
	}
	if st.Components.HetznerCSI != nil {
		t.Fatalf("cluster.state.yaml still has hetzner_csi: %+v", st.Components.HetznerCSI)
	}
}

func TestStatusReportsSameVersionPinDriftAndPlusMetadataConvergence(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	d := prodDir(t, home)
	clusterPath := filepath.Join(d.Path, "cluster.yaml")
	base, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}

	const customImg = "ghcr.io/moostackhq/console:custom@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	withPlus := string(base) + "\ncomponents:\n  console:\n    version: v0.1.0+custom\n    image: " + customImg + "\n"
	if err := os.WriteFile(clusterPath, []byte(withPlus), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, c, home, "cluster", "apply", "-y")
	c.orch.Fake.RunConsole(t.Context(), model.ConsoleSpec{Version: "v0.1.0-custom", Image: customImg}, nil, func(orchestrator.Progress) {})
	out := mustRun(t, c, home, "cluster", "apply", "-y")
	if !strings.Contains(out, "is up to date") {
		t.Errorf("cluster apply with +metadata version did not converge:\n%s", out)
	}

	hexAlt := strings.Repeat("e", 64)
	withZotSumDrift := withPlus + "  zot:\n    version: v2.1.23\n    sha256:\n      amd64: " + hexAlt + "\n      arm64: " + hexAlt + "\n"
	if err := os.WriteFile(clusterPath, []byte(withZotSumDrift), 0o644); err != nil {
		t.Fatal(err)
	}
	statusOut := mustRun(t, c, home, "cluster", "status")
	if !strings.Contains(statusOut, "component zot in cluster.yaml (v2.1.23) differs from cluster.state.yaml") {
		t.Errorf("cluster status missed same-version zot sha256 drift:\n%s", statusOut)
	}
}

func TestInterruptedComponentStateRecoveryAndMissingConsoleRepair(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.release = ""
	c.buildInfo = &buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}
	key := sshKey(t, home)

	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok_1\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
		t.Fatalf("storage set hetzner: %v\n%s", err, stderr)
	}

	baseCat, err := catalog.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	v26 := baseCat.Components.HetznerCSI.Versions["v2.25.0"]
	v26.Images.Driver = "docker.io/hetznercloud/hcloud-csi-driver:v2.26.0@sha256:" + strings.Repeat("c", 64)
	upgraded := baseCat
	upgraded.Serial = 801
	upgraded.Components.HetznerCSI.Default = "v2.26.0"
	upgraded.Components.HetznerCSI.Versions = map[string]catalog.HetznerCSIVersion{
		"v2.25.0": baseCat.Components.HetznerCSI.Versions["v2.25.0"],
		"v2.26.0": v26,
	}
	keys := writeSignedCatalogCache(t, filepath.Join(home, ".cache"), upgraded)

	clusterPath := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterPath, append(raw, []byte("\ncomponents:\n  hetzner_csi:\n    version: v2.26.0\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.orch.Fake.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{
			{Name: "local"},
			{
				Name:        "hetzner",
				Version:     "v2.26.0",
				FS:          "ext4",
				Credentials: map[string]string{"token": "hc_tok_1"},
				Images: map[string]string{
					"driver":                v26.Images.Driver,
					"attacher":              v26.Images.Attacher,
					"provisioner":           v26.Images.Provisioner,
					"resizer":               v26.Images.Resizer,
					"node_driver_registrar": v26.Images.NodeDriverRegistrar,
					"livenessprobe":         v26.Images.LivenessProbe,
				},
			},
		},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	if out, err := runWithCatalog(t, c, home, keys, "--key", key, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("recovery apply after interrupted hetzner_csi upgrade: %v\n%s", err, out)
	}
	st, _, err := prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if st.Components.HetznerCSI == nil || st.Components.HetznerCSI.Version != "v2.26.0" {
		t.Fatalf("hetzner_csi state not recovered to v2.26.0: %+v", st.Components.HetznerCSI)
	}

	if err := prodDir(t, home).UpdateState(func(s *clusterdir.State) error {
		s.Components.MetricsServer = &clusterdir.MetricsServerState{
			Version: "v0.9.0",
			Image:   "registry.k8s.io/metrics-server/metrics-server:v0.9.0@sha256:" + strings.Repeat("a", 64),
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if out, err := runWithCatalog(t, c, home, keys, "--key", key, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("recovery apply clearing stale metrics_server state: %v\n%s", err, out)
	}
	st, _, err = prodDir(t, home).State()
	if err != nil {
		t.Fatal(err)
	}
	if st.Components.MetricsServer != nil {
		t.Fatalf("stale metrics_server state not cleared: %+v", st.Components.MetricsServer)
	}

	c.stopConsole()
	statusOut, err := runWithCatalog(t, c, home, keys, "cluster", "status")
	if err != nil {
		t.Fatalf("cluster status with missing console: %v\n%s", err, statusOut)
	}
	if !strings.Contains(statusOut, "component console on prod differs from cluster.state.yaml") {
		t.Errorf("cluster status missed deleted live console deployment:\n%s", statusOut)
	}
	if out, err := runWithCatalog(t, c, home, keys, "--key", key, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("cluster apply repairing missing console: %v\n%s", err, out)
	}
	if c.consoleRuns == "" {
		t.Fatal("cluster apply did not repair missing live console deployment")
	}
}

func TestComponentCompatibilityAndEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("cluster init skips incompatible catalog default k3s", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		c.buildInfo = &buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}
		base, err := catalog.Embedded()
		if err != nil {
			t.Fatal(err)
		}
		k3sV2 := base.Components.K3s.Versions[base.Components.K3s.Default]
		k3sV2.MinMooctl = "v9.0.0"
		cat := base
		cat.Serial = 802
		cat.Components.K3s.Default = "v1.38.0+k3s1"
		cat.Components.K3s.Versions = map[string]catalog.K3sVersion{
			base.Components.K3s.Default: base.Components.K3s.Versions[base.Components.K3s.Default],
			"v1.38.0+k3s1":              k3sV2,
		}
		keys := writeSignedCatalogCache(t, filepath.Join(home, ".cache"), cat)
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.CatalogKeys = keys
		if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "init", "compat"}); err != nil {
			t.Fatalf("cluster init: %v\n%s", err, out.String())
		}
		d, err := clusterdir.Open(filepath.Join(home, "clusters", "default", "compat"))
		if err != nil {
			t.Fatal(err)
		}
		if d.Cluster.Engine.Version != base.Components.K3s.Default {
			t.Fatalf("cluster init picked %q, want compatible %q", d.Cluster.Engine.Version, base.Components.K3s.Default)
		}
	})

	t.Run("orchestratorOf ignores tampered catalog cache", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		sub, err := catalog.CacheDir(cacheDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(sub, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "catalog.json"), []byte(`{"schema":1}`), 0o600); err != nil {
			t.Fatal(err)
		}
		env := Env{CacheDir: cacheDir}
		if _, err := orchestratorOf(env, clusterdir.Cluster{Ref: "prod", Engine: defaultEngine()}, netip.Addr{}, nil); err != nil {
			t.Fatalf("orchestratorOf failed on tampered cache: %v", err)
		}
	})

	t.Run("node-add refuses drifted live metrics_server", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		c.release = ""
		c.buildInfo = &buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		d := prodDir(t, home)
		clusterPath := filepath.Join(d.Path, "cluster.yaml")
		raw, err := os.ReadFile(clusterPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(clusterPath, append(raw, []byte("\nfeatures:\n  metrics_server: true\n")...), 0o644); err != nil {
			t.Fatal(err)
		}
		mustRun(t, c, home, "cluster", "apply", "-y")
		if err := c.orch.Fake.ReconcileFeatures(t.Context(), model.ClusterFeatures{
			MetricsServer:        true,
			MetricsServerVersion: "v0.8.0",
			MetricsServerImage:   "registry.k8s.io/metrics-server/metrics-server:v0.8.0@sha256:" + strings.Repeat("9", 64),
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		if _, err := onFake(t, c, home, "cluster", "node-add", "-y", "root@h2"); err == nil || !strings.Contains(err.Error(), "unapplied feature drift") {
			t.Fatalf("node-add with drifted live metrics_server = %v, want feature drift refusal", err)
		}
	})

	t.Run("dirty edge build records version edge not commit", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		c.buildInfo = &buildinfo.Info{
			Version: "edge",
			Channel: buildinfo.ChannelEdge,
			Commit:  "861df463416c35c9042a9df97e5ba73b942469bb",
			Dirty:   true,
			Release: true,
		}
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		st, _, err := prodDir(t, home).State()
		if err != nil {
			t.Fatal(err)
		}
		if st.Components.Console == nil || st.Components.Console.Version != "edge" || st.Components.Console.Channel != "edge" {
			t.Fatalf("dirty edge console state = %+v, want version=edge channel=edge", st.Components.Console)
		}
	})

	t.Run("dev track honors MOOCTL_RELEASE_URL and refuses empty override", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		c.buildInfo = &buildinfo.Info{Version: "dev", Channel: buildinfo.ChannelDev}
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		st, _, err := prodDir(t, home).State()
		if err != nil {
			t.Fatal(err)
		}
		if st.Components.Console == nil || st.Components.Console.Version != "dev" || st.Components.Console.Channel != "dev" {
			t.Fatalf("dev console state with MOOCTL_RELEASE_URL = %+v, want version=dev channel=dev", st.Components.Console)
		}

		c2, home2 := fakeProd(t)
		c2.buildInfo = &buildinfo.Info{Version: "dev", Channel: buildinfo.ChannelDev}
		c2.release = ""
		c2.releaseSet = true
		if _, err := onFake(t, c2, home2, "cluster", "node-add", "-y", "root@h1"); err == nil || !strings.Contains(err.Error(), "MOOCTL_RELEASE_URL") {
			t.Fatalf("dev node-add with empty MOOCTL_RELEASE_URL = %v, want refusal", err)
		}
	})

	t.Run("labelSafeComponentVersion matches k3s leading-punct truncation", func(t *testing.T) {
		t.Parallel()
		if got := labelSafeComponentVersion("---" + strings.Repeat("a", 63)); got != strings.Repeat("a", 63) {
			t.Errorf("labelSafeComponentVersion = %q (len %d), want 63 a's", got, len(got))
		}
	})
}
