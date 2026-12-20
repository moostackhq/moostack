package cluster_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/big"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/dnslookup"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
)

func TestNewWiringAndDefaults(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	orchFn := func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
		return &preflightOrch{Fake: h.orch}, nil
	}

	if _, err := cluster.New(cluster.Deps{Hosts: h.dialer, Operations: h.ops}); err == nil {
		t.Fatal("New without Orchestrator succeeded, want error")
	}
	if _, err := cluster.New(cluster.Deps{Orchestrator: orchFn, Operations: h.ops}); err == nil {
		t.Fatal("New without Hosts succeeded, want error")
	}
	if _, err := cluster.New(cluster.Deps{Orchestrator: orchFn, Hosts: h.dialer}); err == nil {
		t.Fatal("New without Operations succeeded, want error")
	}
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: orchFn,
		Hosts:        h.dialer,
		Operations:   h.ops,
	})
	if err != nil {
		t.Fatalf("New with defaults: %v", err)
	}
	if rec == nil {
		t.Fatal("New returned nil Reconciler")
	}
	var nilPlan *cluster.Plan
	if nilPlan.HasNodeChanges() || !nilPlan.IsEmpty() || !nilPlan.IsNoOp() {
		t.Error("nil *Plan predicates mismatch")
	}
}

func TestTestHarnessMemHostHonorsCanceledContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("canceled for harness test")
	cancel(cause)

	host := &memHost{target: "root@h1"}
	if _, err := host.Run(ctx, "echo hi", nil); !errors.Is(err, cause) {
		t.Errorf("memHost.Run err = %v, want %v", err, cause)
	}
	if _, err := host.RunStoppable(ctx, "echo hi"); !errors.Is(err, cause) {
		t.Errorf("memHost.RunStoppable err = %v, want %v", err, cause)
	}
	if err := host.Upload(ctx, "/tmp/x", strings.NewReader("x"), 0o600); !errors.Is(err, cause) {
		t.Errorf("memHost.Upload err = %v, want %v", err, cause)
	}
	if _, err := host.DialTCP(ctx, "127.0.0.1:443"); !errors.Is(err, cause) {
		t.Errorf("memHost.DialTCP err = %v, want %v", err, cause)
	}
}

func TestVersionsPartitions(t *testing.T) {
	t.Parallel()
	defs := defaults.Load()

	if !cluster.IsTarballConsoleVersion("edge") || !cluster.IsTarballConsoleVersion("edge-1234567") || !cluster.IsTarballConsoleVersion("dev") {
		t.Error("IsTarballConsoleVersion returned false for tarball versions")
	}
	if cluster.IsTarballConsoleVersion("v0.1.0") || cluster.IsTarballConsoleVersion("") {
		t.Error("IsTarballConsoleVersion returned true for non-tarball versions")
	}
	if cluster.SameLiveComponentVersion("", "---") {
		t.Error("SameLiveComponentVersion(\"\", \"---\") = true, want false")
	}
	if !cluster.SameLiveComponentVersion("v0.1.0", "v0.1.0") || !cluster.SameLiveComponentVersion("", "") {
		t.Error("SameLiveComponentVersion exact/empty want failed")
	}

	releaseBuild := cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}}
	desired := clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: defs.Engine.Type, Version: defs.Engine.Version},
	}
	state := cluster.State{
		Engine: clusterdir.Engine{Type: defs.Engine.Type, Version: "v1.29.0+k3s1"},
		Components: clusterdir.Components{
			Server:      "v0.1.0",
			Zot:         "v2.1.0",
			CertManager: "v1.15.0",
		},
	}

	if _, err := cluster.ResolveVersions(releaseBuild, desired, state, true); err == nil {
		t.Error("ResolveVersions allowed engine version change while provisioned")
	}
	desiredSameEngine := desired
	desiredSameEngine.Engine = state.Engine
	desiredBadZot := desiredSameEngine
	desiredBadZot.Components.Zot = "v2.9.0"
	if _, err := cluster.ResolveVersions(releaseBuild, desiredBadZot, state, true); err == nil {
		t.Error("ResolveVersions allowed zot version change while provisioned")
	}
	desiredBadCM := desiredSameEngine
	desiredBadCM.Components.CertManager = "v1.99.0"
	if _, err := cluster.ResolveVersions(releaseBuild, desiredBadCM, state, true); err == nil {
		t.Error("ResolveVersions allowed cert_manager version change while provisioned")
	}

	edgeBuild := cluster.BuildConfig{Info: buildinfo.Info{Channel: buildinfo.ChannelEdge, Commit: "abcdef1234567890", Release: true}}
	vEdge, err := cluster.ResolveVersions(edgeBuild, desired, cluster.State{}, false)
	if err != nil {
		t.Fatalf("ResolveVersions(edge): %v", err)
	}
	if vEdge.Console.Track != cluster.ConsoleTrackTarball || vEdge.Console.Version != "edge-abcdef1" {
		t.Errorf("edge console = %+v, want tarball edge-abcdef1", vEdge.Console)
	}

	devURLBuild := cluster.BuildConfig{Info: buildinfo.Info{Channel: buildinfo.ChannelDev}, ReleaseURL: "https://example.test/rel", ReleaseURLSet: true}
	vDev, err := cluster.ResolveVersions(devURLBuild, desired, cluster.State{}, false)
	if err != nil {
		t.Fatalf("ResolveVersions(dev url): %v", err)
	}
	if vDev.Console.Track != cluster.ConsoleTrackTarball || vDev.Console.Version != "dev" {
		t.Errorf("dev url console = %+v, want tarball dev", vDev.Console)
	}

	emptyURLBuild := cluster.BuildConfig{Info: buildinfo.Info{Channel: buildinfo.ChannelDev}, ReleaseURL: "", ReleaseURLSet: true}
	if _, err := cluster.ConsoleReleaseURL(emptyURLBuild); err == nil {
		t.Error("ConsoleReleaseURL allowed empty MOOCTL_RELEASE_URL")
	}

	if !cluster.ConsoleLiveDrifted(
		clusterdir.Cluster{},
		cluster.State{Components: clusterdir.Components{Server: "v0.1.0"}},
		model.ClusterState{Console: model.ComponentState{Image: cluster.ConsoleImageRef("v0.2.0"), Version: "v0.2.0"}},
	) {
		t.Error("ConsoleLiveDrifted missed live OCI image drift")
	}

	updates := cluster.AvailableUpdates(cluster.State{
		Engine: clusterdir.Engine{Type: defs.Engine.Type, Version: "v0.0.1"},
		Components: clusterdir.Components{
			Server:        "v0.0.1",
			MetricsServer: "v0.0.1",
		},
	})
	if len(updates) < 2 {
		t.Errorf("AvailableUpdates = %+v, want >= 2 updates", updates)
	}
}

func TestDetectDriftAllKindsAndPolicies(t *testing.T) {
	t.Parallel()
	sp := syntheticCloudProvider()
	localSpec := model.StorageProviderSpec{Name: "local", BuiltIn: true}
	specs := []model.StorageProviderSpec{localSpec, sp}

	dNoLiveNoState := cluster.DetectDrift(cluster.DriftInput{
		Desired: clusterdir.Cluster{
			Ref:   "prod",
			Nodes: map[string]clusterdir.DeclaredNode{"node1": {Target: "root@h1", ControlPlane: true}},
		},
		HasState: false,
		HasLive:  false,
	})
	if len(dNoLiveNoState.Items) != 1 || dNoLiveNoState.Items[0].Kind != cluster.DriftUnprovisionedNodes {
		t.Fatalf("HasState=false HasLive=false drift = %+v, want DriftUnprovisionedNodes", dNoLiveNoState.Items)
	}

	dNoLiveWithState := cluster.DetectDrift(cluster.DriftInput{
		Desired: clusterdir.Cluster{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.32.0"},
			Nodes:  map[string]clusterdir.DeclaredNode{"node1": {Target: "root@h2", ControlPlane: true}},
		},
		State: cluster.State{
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.31.0"},
			Nodes:  []cluster.Node{{Name: "node1", Target: "root@h1", ControlPlane: true}},
		},
		HasState: true,
		HasLive:  false,
	})
	var kindsNoLive []cluster.DriftKind
	for _, it := range dNoLiveWithState.Items {
		kindsNoLive = append(kindsNoLive, it.Kind)
	}
	if !slices.Contains(kindsNoLive, cluster.DriftEngineMismatch) || !slices.Contains(kindsNoLive, cluster.DriftNodeTargetChanged) {
		t.Errorf("HasState=true HasLive=false missed desired-vs-state drift: %v", kindsNoLive)
	}

	dLocalNotReady := cluster.DetectDrift(cluster.DriftInput{
		Desired: clusterdir.Cluster{
			Ref:      "prod",
			Engine:   clusterdir.Engine{Type: "k3s", Version: "v1.31.0"},
			Features: clusterdir.Features{MetricsServer: true},
		},
		State: cluster.State{
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.31.0"},
		},
		HasState: true,
		HasLive:  true,
		Live: model.ClusterState{
			Features: model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.1.0"},
			Storage:  []model.StorageProviderState{{Name: "local", Ready: false}},
		},
		StorageSpecs: specs,
	})
	var gotKinds []cluster.DriftKind
	for _, it := range dLocalNotReady.Items {
		gotKinds = append(gotKinds, it.Kind)
	}
	if slices.Contains(gotKinds, cluster.DriftStorageProviderNotReady) {
		t.Errorf("DetectDrift emitted DriftStorageProviderNotReady for built-in local: %+v", dLocalNotReady.Items)
	}
	if !slices.Contains(gotKinds, cluster.DriftFeatureVersionMismatch) {
		t.Errorf("DetectDrift missed DriftFeatureVersionMismatch when state.Components.MetricsServer empty: %+v", dLocalNotReady.Items)
	}

	h := newTestHarness(t)
	h.bootstrapCP(t)

	dnsErr := &cluster.DNSNotFoundError{
		Domain: "example.com",
		Nodes: []cluster.Node{
			{Name: "n1", PublicAddress: netip.MustParseAddr("::ffff:192.0.2.10")},
			{Name: "n2"},
		},
	}
	msg := dnsErr.Error()
	if !strings.Contains(msg, "  *.example.com  A  192.0.2.10") || strings.Contains(msg, "invalid IP") || strings.Contains(msg, "::ffff:") {
		t.Errorf("DNSNotFoundError.Error() = %q", msg)
	}

	if _, err := h.rec.PlanChange(t.Context(), h.dir, (*cluster.NodeAdd)(nil), nil); !errors.Is(err, cluster.ErrInvalidPlan) {
		t.Errorf("PlanChange(typed nil *NodeAdd) = %v, want ErrInvalidPlan", err)
	}
}

func TestStorageTemplateRefValidation(t *testing.T) {
	t.Parallel()
	for _, badRef := range []string{"${secrets.foo.bar}", "${secrets.123BAD}", "${secrets.bad name!}", "${secrets.a-b}"} {
		tpl, perr := clusterdir.ParseTemplate(badRef)
		if perr == nil {
			if _, ok := tpl.IsSingleSecretRef(); ok {
				t.Errorf("clusterdir accepted invalid ref %q", badRef)
			}
		}
	}
}

func TestDefaultsPortsAndContract(t *testing.T) {
	t.Parallel()

	t.Run("DefaultReleaseFetcher security and cleanup", func(t *testing.T) {
		fetcher := cluster.DefaultReleaseFetcher()
		payload := []byte("console-tarball-content")
		sum := sha256.Sum256(payload)
		var reqPaths []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqPaths = append(reqPaths, r.URL.Path)
			switch r.URL.Path {
			case "/rel/sha256sums.txt":
				fmt.Fprintf(w, "%s  server-linux-amd64.tar\n%s  server-linux-../evil.tar\n", hex.EncodeToString(sum[:]), hex.EncodeToString(sum[:]))
			case "/rel/server-linux-amd64.tar", "/rel/evil.tar":
				w.Write(payload)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		if _, _, err := fetcher.FetchConsole(t.Context(), srv.URL+"/rel", "../evil", nil); err == nil || !strings.Contains(err.Error(), "invalid console architecture") {
			t.Fatalf("FetchConsole(../evil) err = %v, want invalid console architecture", err)
		}
		if len(reqPaths) != 0 {
			t.Errorf("FetchConsole(../evil) made HTTP requests %v, want 0", reqPaths)
		}

		tarPath, cleanup, err := fetcher.FetchConsole(t.Context(), srv.URL+"/rel/", "amd64", nil)
		if err != nil {
			t.Fatalf("FetchConsole(trailing slash): %v", err)
		}
		for _, p := range reqPaths {
			if strings.Contains(p, "//") {
				t.Errorf("FetchConsole sent double slash path %q", p)
			}
		}
		if _, err := os.Stat(tarPath); err != nil {
			t.Fatalf("tarPath missing: %v", err)
		}
		cleanup()
		if _, err := os.Stat(filepath.Dir(tarPath)); !os.IsNotExist(err) {
			t.Errorf("cleanup did not remove temp dir %s", filepath.Dir(tarPath))
		}

		credURL := strings.Replace(srv.URL, "http://", "http://alice:super-secret-pass@", 1) + "/missing"
		_, _, err = fetcher.FetchConsole(t.Context(), credURL, "amd64", nil)
		if err == nil {
			t.Fatal("FetchConsole(404) succeeded, want error")
		}
		if strings.Contains(err.Error(), "super-secret-pass") {
			t.Errorf("FetchConsole leaked URL password in error: %v", err)
		}
	})

	t.Run("DefaultConsoleProbe empty cancel unmap and TLS", func(t *testing.T) {
		probe := cluster.DefaultConsoleProbe()
		if err := probe.WaitForLogin(t.Context(), &memHost{}, "console.example.com", nil, nil); err == nil {
			t.Fatal("WaitForLogin(empty resolved) succeeded, want immediate error")
		}

		ctx, cancel := context.WithCancelCause(t.Context())
		var dialAddrs []string
		host := &scriptedHost{
			onDialTCP: func(_ context.Context, addr string) (net.Conn, error) {
				dialAddrs = append(dialAddrs, addr)
				cancel(errors.New("stop now"))
				return nil, errors.New("dial failed")
			},
		}
		err := probe.WaitForLogin(ctx, host, "console.example.com", []netip.Addr{
			netip.MustParseAddr("::ffff:192.0.2.10"),
			netip.MustParseAddr("192.0.2.11"),
			netip.MustParseAddr("192.0.2.12"),
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "stop now") {
			t.Fatalf("WaitForLogin(cancel) err = %v, want stop now", err)
		}
		if len(dialAddrs) != 1 || dialAddrs[0] != "192.0.2.10:443" {
			t.Errorf("dialAddrs = %v, want [192.0.2.10:443]", dialAddrs)
		}

		cert := selfSignedCert(t, "console.ok.example.com", time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
		tlsSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/console/login" {
				w.WriteHeader(http.StatusOK)
				return
			}
			http.NotFound(w, r)
		}))
		tlsSrv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
		tlsSrv.StartTLS()
		defer tlsSrv.Close()

		srvAddr := tlsSrv.Listener.Addr().String()
		okHost := &scriptedHost{
			onDialTCP: func(ctx context.Context, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "tcp", srvAddr)
			},
		}
		if err := probe.WaitForLogin(t.Context(), okHost, "console.ok.example.com", []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil); err != nil {
			t.Fatalf("WaitForLogin(valid TLS): %v", err)
		}
	})

	t.Run("DefaultRegistry ReadNodeTLS Uninstall and uploadZotPKI", func(t *testing.T) {
		reg := cluster.DefaultRegistry()
		setup, err := reg.PrepareInstall(netip.MustParseAddr("::ffff:10.0.0.1"))
		if err != nil {
			t.Fatalf("PrepareInstall: %v", err)
		}
		files := map[string]string{}
		var ranCmds []string
		host := &scriptedHost{
			onUpload: func(_ context.Context, file string, r io.Reader, _ fs.FileMode) error {
				b, _ := io.ReadAll(r)
				files[file] = string(b)
				return nil
			},
			onRun: func(_ context.Context, cmd string, _ io.Reader) (string, error) {
				ranCmds = append(ranCmds, cmd)
				if after, ok := strings.CutPrefix(cmd, "cat "); ok {
					v, ok := files[strings.TrimSpace(after)]
					if !ok {
						return "", errors.New("missing file")
					}
					return v, nil
				}
				return "", nil
			},
		}
		cpNode := cluster.Node{Name: "node1", PrivateAddress: netip.MustParseAddr("::ffff:10.0.0.1"), Architecture: "amd64"}
		if err := setup.Install(t.Context(), host, cpNode, "v2.1.15"); err != nil {
			t.Fatalf("Install: %v", err)
		}
		tlsCfg, err := reg.ReadNodeTLS(t.Context(), host)
		if err != nil || len(tlsCfg.CACert) == 0 || len(tlsCfg.ClientKey) == 0 {
			t.Fatalf("ReadNodeTLS = %+v, err=%v", tlsCfg, err)
		}

		files[registry.ZotNodeCert] = files[registry.ZotAdminCert]
		files[registry.ZotNodeKey] = files[registry.ZotAdminKey]
		if _, err := reg.ReadNodeTLS(t.Context(), host); err == nil {
			t.Fatal("ReadNodeTLS accepted admin cert for node role")
		}

		cctx, ccancel := context.WithCancelCause(t.Context())
		ccancel(orchestrator.ErrLockLost)
		if _, err := reg.ReadNodeTLS(cctx, host); !errors.Is(err, orchestrator.ErrLockLost) {
			t.Errorf("ReadNodeTLS(canceled) err = %v, want ErrLockLost", err)
		}

		if err := reg.Uninstall(t.Context(), host); err != nil {
			t.Fatalf("Uninstall: %v", err)
		}
		if !slices.Contains(ranCmds, registry.ZotUninstallScript) {
			t.Errorf("Uninstall did not run ZotUninstallScript: %v", ranCmds)
		}
	})
}

func TestApplyTOCTOUAndConcurrencyGuards(t *testing.T) {
	t.Parallel()

	t.Run("RemoveCP refuses concurrent worker added to state or stray live node under lock", func(t *testing.T) {
		h := newTestHarness(t)
		h.bootstrapCP(t)
		plan, err := h.rec.PlanChange(t.Context(), h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove CP): %v", err)
		}
		h.ops.onBegin = func() error {
			return h.orch.AddNode(t.Context(), &memHost{}, model.Node{
				Name:           "stray-worker",
				PrivateAddress: netip.MustParseAddr("10.0.0.99"),
				Architecture:   "amd64",
				RegistryTLS:    cachedTestNodeTLS(),
			}, func(orchestrator.Progress) {})
		}
		_, err = h.rec.Apply(t.Context(), plan, nil)
		var cc *cluster.ConcurrentChangeError
		if !errors.As(err, &cc) || cc.Subject != "stray-worker" {
			t.Fatalf("Apply(RemoveCP with stray worker) err = %v, want ConcurrentChangeError(stray-worker)", err)
		}
		nodesNow, _ := h.orch.Nodes(t.Context())
		if !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
			t.Fatal("control plane node1 was uninstalled despite stray worker TOCTOU")
		}
	})

	t.Run("Concurrent Apply on same Plan allows exactly one under race", func(t *testing.T) {
		h := newTestHarness(t)
		h.bootstrapCP(t)
		raw, _ := os.ReadFile(filepath.Join(h.dir, "cluster.yaml"))
		_ = os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), append(raw, []byte("\nfeatures:\n  metrics_server: true\n")...), 0o644)
		plan, err := h.rec.Plan(t.Context(), h.dir, nil)
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		const n = 16
		var okCount, dupCount atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, aerr := h.rec.Apply(t.Context(), plan, nil)
				switch {
				case aerr == nil:
					okCount.Add(1)
				case errors.Is(aerr, cluster.ErrPlanAlreadyApplied):
					dupCount.Add(1)
				default:
					t.Errorf("unexpected Apply err: %v", aerr)
				}
			}()
		}
		close(start)
		wg.Wait()
		if okCount.Load() != 1 || dupCount.Load() != n-1 {
			t.Errorf("ok=%d dup=%d, want 1/%d", okCount.Load(), dupCount.Load(), n-1)
		}
	})

	t.Run("Duplicate Starting event installs registry once and removingLastCP tolerates ClusterState error", func(t *testing.T) {
		h := newTestHarness(t)
		var installs atomic.Int32
		dupOrch := &dupStartingOrch{preflightOrch: &preflightOrch{Fake: h.orch}}
		countingReg := &countingInstallReg{memRegistry: h.reg, installs: &installs}
		rec, err := cluster.New(cluster.Deps{
			Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) { return dupOrch, nil },
			Hosts:        h.dialer,
			HostKeys:     h.hostKeys,
			Operations:   h.ops,
			Secrets:      h.secrets,
			Registry:     countingReg,
			ConsoleProbe: h.probe,
			DNS:          h.dns,
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
		})
		if err != nil {
			t.Fatal(err)
		}
		pAdd, err := rec.PlanChange(t.Context(), h.dir, cluster.NodeAdd{Target: "root@h1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeAdd): %v", err)
		}
		out, err := rec.Apply(t.Context(), pAdd, nil)
		if err != nil {
			t.Fatalf("Apply(NodeAdd dup Starting): %v", err)
		}
		if installs.Load() != 1 {
			t.Errorf("registry Install count = %d, want 1", installs.Load())
		}
		hasPersist := false
		for _, recStage := range out.Applied {
			if recStage.Stage == cluster.StagePersistConfig {
				hasPersist = true
			}
		}
		if !hasPersist {
			t.Errorf("Applied = %+v, want StagePersistConfig recorded", out.Applied)
		}

		failCSOrch := &failClusterStateOrch{preflightOrch: &preflightOrch{Fake: h.orch}}
		recRM, err := cluster.New(cluster.Deps{
			Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) { return failCSOrch, nil },
			Hosts:        h.dialer,
			HostKeys:     h.hostKeys,
			Operations:   h.ops,
			Secrets:      h.secrets,
			Registry:     h.reg,
			ConsoleProbe: h.probe,
			DNS:          h.dns,
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
		})
		if err != nil {
			t.Fatal(err)
		}
		pRM, err := recRM.PlanChange(t.Context(), h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(removingLastCP with ClusterState error) failed: %v", err)
		}
		if _, err := recRM.Apply(t.Context(), pRM, nil); err != nil {
			t.Fatalf("Apply(removingLastCP with ClusterState error) failed: %v", err)
		}
	})

	t.Run("Tarball console drift preserves ConsoleTrackTarball and nil cleanupTar does not panic", func(t *testing.T) {
		h := newTestHarness(t)
		h.bootstrapCP(t)
		rawYAML, err := os.ReadFile(filepath.Join(h.dir, "cluster.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var cleanedLines []string
		for line := range strings.Lines(string(rawYAML)) {
			if strings.Contains(line, "server:") {
				continue
			}
			cleanedLines = append(cleanedLines, line)
		}
		if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), []byte(strings.Join(cleanedLines, "")), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := h.orch.RunConsole(t.Context(), model.ConsoleSpec{Image: cluster.ConsoleImageRef("v0.9.9"), Version: "v0.9.9"}, nil, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		srv := &fakeNodeServer{
			hasState: true,
			state: cluster.State{
				Engine:     clusterdir.Engine{Type: "k3s", Version: defaults.Load().Engine.Version},
				Components: clusterdir.Components{Server: "edge-1234567", Zot: defaults.Load().Components.Zot, CertManager: defaults.Load().Components.CertManager},
				Nodes: []cluster.Node{{
					Name:           "node1",
					Target:         "root@h1",
					ControlPlane:   true,
					PrivateAddress: netip.MustParseAddr("10.0.0.2"),
					Architecture:   "amd64",
					HostKey:        h.dialer.hosts["root@h1"],
				}},
			},
		}
		nilCleanupRel := &nilCleanupReleaseFetcher{}
		recEdge, err := cluster.New(cluster.Deps{
			Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
				return &preflightOrch{Fake: h.orch}, nil
			},
			Hosts:        h.dialer,
			HostKeys:     h.hostKeys,
			Operations:   h.ops,
			Secrets:      h.secrets,
			Registry:     h.reg,
			ConsoleProbe: h.probe,
			DNS:          h.dns,
			Release:      nilCleanupRel,
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
			Build: cluster.BuildConfig{Info: buildinfo.Info{Channel: buildinfo.ChannelEdge, Commit: "1234567890abcdef"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		p, err := recEdge.Plan(t.Context(), h.dir, nil)
		if err != nil {
			t.Fatalf("Plan(tarball console drift): %v", err)
		}
		if p.Console == nil || p.Console.To.Track != cluster.ConsoleTrackTarball {
			t.Fatalf("Console plan = %+v, want ConsoleTrackTarball", p.Console)
		}
		if _, err := recEdge.Apply(t.Context(), p, nil); err != nil {
			t.Fatalf("Apply(tarball console nil cleanupTar): %v", err)
		}
	})
}

func TestClusterReconcilerStateMachine(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	h.bootstrapCP(t)
	h.secrets.exists = true
	h.secrets.raw = []byte("v1")
	h.secrets.values["BLOCKSTORE_TOKEN"] = "tok-init"
	h.dns.records["console.a.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
	h.dns.records["console.b.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}

	rng := mathrand.New(mathrand.NewPCG(42, 99))
	hasWorker := false
	curDomain := ""

	for step := range 15 {
		op := rng.IntN(3)
		switch op {
		case 0:
			if !hasWorker {
				p, err := h.rec.PlanChange(t.Context(), h.dir, cluster.NodeAdd{Target: "root@h2", Name: "node2"}, nil)
				if err != nil {
					t.Fatalf("step %d NodeAdd plan: %v", step, err)
				}
				if _, err := h.rec.Apply(t.Context(), p, nil); err != nil {
					t.Fatalf("step %d NodeAdd apply: %v", step, err)
				}
				hasWorker = true
			} else {
				p, err := h.rec.PlanChange(t.Context(), h.dir, cluster.NodeRemove{Name: "node2"}, nil)
				if err != nil {
					t.Fatalf("step %d NodeRemove plan: %v", step, err)
				}
				if _, err := h.rec.Apply(t.Context(), p, nil); err != nil {
					t.Fatalf("step %d NodeRemove apply: %v", step, err)
				}
				hasWorker = false
			}
		case 1:
			nextDom := "a.example.com"
			if curDomain == "a.example.com" {
				nextDom = "b.example.com"
			} else if curDomain == "b.example.com" {
				nextDom = ""
			}
			d, err := clusterdir.Open(h.dir)
			if err != nil {
				t.Fatalf("step %d Open: %v", step, err)
			}
			if err := d.SetDomain(nextDom); err != nil {
				t.Fatalf("step %d SetDomain(%q): %v", step, nextDom, err)
			}
			p, err := h.rec.Plan(t.Context(), h.dir, nil)
			if err != nil {
				t.Fatalf("step %d Plan(%q): %v", step, nextDom, err)
			}
			if _, err := h.rec.Apply(t.Context(), p, nil); err != nil {
				t.Fatalf("step %d Apply(%q): %v", step, nextDom, err)
			}
			curDomain = nextDom
		case 2:
			p, err := h.rec.Plan(t.Context(), h.dir, nil)
			if err != nil {
				t.Fatalf("step %d Plan: %v", step, err)
			}
			if !p.IsNoOp() {
				t.Fatalf("step %d converged cluster had non-empty Plan: nodes=%v console=%v storage=%v features=%v domain=%v",
					step, p.HasNodeChanges(), p.Console, p.Storage, p.Features, p.Domain)
			}
		}

		d, err := clusterdir.Open(h.dir)
		if err != nil {
			t.Fatalf("step %d Open: %v", step, err)
		}
		if d.Cluster.Domain != curDomain {
			t.Fatalf("step %d cluster.yaml domain=%q, want %q", step, d.Cluster.Domain, curDomain)
		}
		live, err := h.orch.ClusterState(t.Context())
		if err != nil {
			t.Fatalf("step %d ClusterState: %v", step, err)
		}
		if live.Domain != curDomain {
			t.Fatalf("step %d live domain=%q, want %q", step, live.Domain, curDomain)
		}
	}
}

type errGetSecretStore struct {
	*memSecretStore
	getErr error
}

func (s *errGetSecretStore) Unlock(dir, ref string) (cluster.UnlockedSecretStore, error) {
	u, err := s.memSecretStore.Unlock(dir, ref)
	if err != nil {
		return nil, err
	}
	return &errGetUnlocked{UnlockedSecretStore: u, getErr: s.getErr}, nil
}

type errGetUnlocked struct {
	cluster.UnlockedSecretStore
	getErr error
}

func (u *errGetUnlocked) Get(string) (string, bool, error) {
	return "", false, u.getErr
}

type scriptedHost struct {
	onRun     func(context.Context, string, io.Reader) (string, error)
	onUpload  func(context.Context, string, io.Reader, fs.FileMode) error
	onDialTCP func(context.Context, string) (net.Conn, error)
}

func (h *scriptedHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	if h.onRun != nil {
		return h.onRun(ctx, cmd, stdin)
	}
	return "", nil
}

func (h *scriptedHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return h.Run(ctx, cmd, nil)
}

func (h *scriptedHost) Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if h.onUpload != nil {
		return h.onUpload(ctx, file, r, mode)
	}
	return nil
}

func (h *scriptedHost) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if h.onDialTCP != nil {
		return h.onDialTCP(ctx, addr)
	}
	return nil, errors.New("not implemented")
}

func (h *scriptedHost) Close() error { return nil }

func selfSignedCert(t *testing.T, dnsName string, notBefore, notAfter time.Time) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: dnsName},
		DNSNames:     []string{dnsName},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

type dupStartingOrch struct {
	*preflightOrch
}

func (d *dupStartingOrch) AddNode(ctx context.Context, host orchestrator.Host, node model.Node, tell func(orchestrator.Progress)) error {
	tell(orchestrator.Progress{Step: orchestrator.Installing})
	tell(orchestrator.Progress{Step: orchestrator.Starting})
	tell(orchestrator.Progress{Step: orchestrator.Starting})
	return d.preflightOrch.AddNode(ctx, host, node, tell)
}

type countingInstallReg struct {
	*memRegistry
	installs *atomic.Int32
}

func (r *countingInstallReg) PrepareInstall(cp netip.Addr) (cluster.RegistrySetup, error) {
	base, err := r.memRegistry.PrepareInstall(cp)
	if err != nil {
		return nil, err
	}
	return &countingSetup{RegistrySetup: base, installs: r.installs}, nil
}

type countingSetup struct {
	cluster.RegistrySetup
	installs *atomic.Int32
}

func (s *countingSetup) Install(ctx context.Context, cp cluster.Host, node cluster.Node, zotVersion string) error {
	s.installs.Add(1)
	return s.RegistrySetup.Install(ctx, cp, node, zotVersion)
}

type failClusterStateOrch struct {
	*preflightOrch
}

func (f *failClusterStateOrch) ClusterState(context.Context) (model.ClusterState, error) {
	return model.ClusterState{}, errors.New("api unreachable")
}

type nilCleanupReleaseFetcher struct{}

func (nilCleanupReleaseFetcher) FetchConsole(context.Context, string, string, func(int64, int64)) (string, func(), error) {
	return "/tmp/fake-console.tar", nil, nil
}

type stubDNSResolver struct {
	fn func(ctx context.Context, host string, privateOnly bool) ([]netip.Addr, error)
}

func (s stubDNSResolver) Lookup(ctx context.Context, host string, privateOnly bool) ([]netip.Addr, error) {
	return s.fn(ctx, host, privateOnly)
}

func TestLookupDomainPartitionsAndNilResolver(t *testing.T) {
	t.Parallel()
	pubNodes := []cluster.Node{{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
	}}
	privNodes := []cluster.Node{{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
	}}

	cancelCtx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("cancelled lookup")
	cancel(cause)
	if _, _, err := cluster.LookupDomain(cancelCtx, nil, "c1.example.com", pubNodes, nil); !errors.Is(err, cause) {
		t.Fatalf("LookupDomain(nil resolver, canceled ctx) = %v, want %v", err, cause)
	}

	var gotPrivateOnly bool
	_, _, err := cluster.LookupDomain(t.Context(), stubDNSResolver{fn: func(_ context.Context, _ string, privateOnly bool) ([]netip.Addr, error) {
		gotPrivateOnly = privateOnly
		return nil, dnslookup.ErrNotFound
	}}, "priv.example.com", privNodes, nil)
	var notFound *cluster.DNSNotFoundError
	if !errors.As(err, &notFound) || !gotPrivateOnly {
		t.Fatalf("private-only not found: err=%v privateOnly=%v", err, gotPrivateOnly)
	}

	disagreeErr := &dnslookup.DisagreementError{Host: "console.c1.example.com"}
	if _, _, err := cluster.LookupDomain(t.Context(), stubDNSResolver{fn: func(context.Context, string, bool) ([]netip.Addr, error) {
		return nil, disagreeErr
	}}, "c1.example.com", pubNodes, nil); !errors.Is(err, disagreeErr) {
		t.Fatalf("DisagreementError = %v, want %v", err, disagreeErr)
	}

	if _, _, err := cluster.LookupDomain(t.Context(), stubDNSResolver{fn: func(context.Context, string, bool) ([]netip.Addr, error) {
		return nil, &net.DNSError{Err: "i/o timeout", Name: "console.c1.example.com"}
	}}, "c1.example.com", pubNodes, nil); err == nil || !strings.Contains(err.Error(), "i/o timeout") {
		t.Fatalf("net.DNSError = %v, want i/o timeout", err)
	}

	addrs, warn, err := cluster.LookupDomain(t.Context(), stubDNSResolver{fn: func(context.Context, string, bool) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("::ffff:192.0.2.10")}, nil
	}}, "c1.example.com", pubNodes, nil)
	if err != nil || warn != "" || len(addrs) != 1 || addrs[0] != netip.MustParseAddr("192.0.2.10") {
		t.Fatalf("matched mapped IP: addrs=%v warn=%q err=%v", addrs, warn, err)
	}

	_, warn, err = cluster.LookupDomain(t.Context(), stubDNSResolver{fn: func(context.Context, string, bool) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("198.51.100.99")}, nil
	}}, "c1.example.com", pubNodes, nil)
	if err != nil || !strings.Contains(warn, "do not match any node") {
		t.Fatalf("mismatched IP: warn=%q err=%v", warn, err)
	}
}
