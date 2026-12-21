package cluster_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

type fakeNodeServer struct {
	mu               sync.Mutex
	calls            []string
	rev              int64
	state            cluster.State
	hasState         bool
	snapErr          error
	bootstrapErr     error
	applyErr         error
	applySpec        clusterdir.Cluster
	nodes            map[string]cluster.ServerNodeInfo
	volumes          map[string][]string
	overviewErr      error
	overviewErrAfter int
	overviewCalls    int
	failComplete     error
	failCompleteLeft int
	finalizeOnFail   bool
	failJoinErr      error
	drainErr         error
	beginUninstallErr error
	removeErr        error
	upgradeAcquired  int
	upgradeReleased  int
	upgradeLockErr   error
	bootstrapLockID  string
	confirmedPlan    cluster.ConfirmedConfigPlan
}

func (f *fakeNodeServer) ClusterSnapshot(context.Context) (cluster.State, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.snapErr != nil {
		return cluster.State{}, false, f.snapErr
	}
	if !f.hasState {
		return cluster.State{}, false, nil
	}
	st := f.state
	st.Nodes = slices.Clone(f.state.Nodes)
	return st, true, nil
}

func (f *fakeNodeServer) BootstrapCluster(_ context.Context, _ string, engine clusterdir.Engine, comps clusterdir.Components, cp *cluster.Node) error {
	f.record("BootstrapCluster")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.bootstrapErr != nil {
		return f.bootstrapErr
	}
	if engine == (clusterdir.Engine{}) && comps == (clusterdir.Components{}) && cp == nil {
		return nil
	}
	f.hasState = true
	if engine.Type != "" {
		f.state.Engine = engine
	}
	if comps.Server != "" {
		f.state.Components.Server = comps.Server
	}
	if comps.Zot != "" {
		f.state.Components.Zot = comps.Zot
	}
	if comps.CertManager != "" {
		f.state.Components.CertManager = comps.CertManager
	}
	if cp != nil {
		f.state.Nodes = []cluster.Node{*cp}
		if f.nodes == nil {
			f.nodes = map[string]cluster.ServerNodeInfo{}
		}
		f.nodes[cp.Name] = cluster.ServerNodeInfo{
			Name:         cp.Name,
			ControlPlane: true,
			Managed:      true,
			Status:       "active",
			Target:       cp.Target,
			HostKey:      strings.TrimSpace(string(ssh.MarshalAuthorizedKey(cp.HostKey))),
			Readiness:    model.NodeReady,
		}
	}
	return nil
}

func (f *fakeNodeServer) ApplyClusterConfig(_ context.Context, desired clusterdir.Cluster, _ map[string]map[string]string, confirmed cluster.ConfirmedConfigPlan, _ func(string, orchestrator.Progress)) error {
	f.record("ApplyClusterConfig")
	f.mu.Lock()
	err := f.applyErr
	f.applySpec = desired
	f.confirmedPlan = confirmed
	f.mu.Unlock()
	return err
}

func (f *fakeNodeServer) AcquireUpgradeLock(_ context.Context, _ string, _ time.Duration) (cluster.UpgradeLockReservation, error) {
	f.record("AcquireUpgradeLock")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.upgradeLockErr != nil {
		return cluster.UpgradeLockReservation{}, f.upgradeLockErr
	}
	f.upgradeAcquired++
	return cluster.UpgradeLockReservation{OperationID: "op-upg-fake", Token: "tok-upg-fake"}, nil
}

func (f *fakeNodeServer) RenewUpgradeLock(_ context.Context, opID, token string, _ time.Duration) (cluster.UpgradeLockReservation, error) {
	f.record("RenewUpgradeLock")
	return cluster.UpgradeLockReservation{OperationID: opID, Token: token}, nil
}

func (f *fakeNodeServer) ReleaseUpgradeLock(_ context.Context, _, _ string, _ bool, _ string) error {
	f.record("ReleaseUpgradeLock")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upgradeReleased++
	return nil
}

var _ cluster.UpgradeLockClient = (*fakeNodeServer)(nil)

func (f *fakeNodeServer) BootstrapClusterWithLock(ctx context.Context, ref string, engine clusterdir.Engine, comps clusterdir.Components, cp *cluster.Node, lock *cluster.UpgradeLockReservation) error {
	f.record("BootstrapClusterWithLock")
	f.mu.Lock()
	if lock != nil {
		f.bootstrapLockID = lock.OperationID
	}
	f.mu.Unlock()
	return f.BootstrapCluster(ctx, ref, engine, comps, cp)
}

func (f *fakeNodeServer) record(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

func (f *fakeNodeServer) snapshotCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeNodeServer) NodesOverview(ctx context.Context) (cluster.ServerNodesOverview, error) {
	if err := ctx.Err(); err != nil {
		return cluster.ServerNodesOverview{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.overviewCalls++
	if f.overviewErr != nil && (f.overviewErrAfter == 0 || f.overviewCalls > f.overviewErrAfter) {
		return cluster.ServerNodesOverview{}, f.overviewErr
	}
	var list []cluster.ServerNodeInfo
	for _, n := range f.nodes {
		list = append(list, n)
	}
	return cluster.ServerNodesOverview{
		ClusterRevision:  f.rev,
		Nodes:            list,
		UninstallCommand: "sudo agent-uninstall.sh",
	}, nil
}

func (f *fakeNodeServer) SyncNodeSSH(_ context.Context, name, target, hostKey string) error {
	f.record("SyncNodeSSH " + name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nodes == nil {
		f.nodes = map[string]cluster.ServerNodeInfo{}
	}
	n := f.nodes[name]
	n.Name = name
	n.Target = target
	n.HostKey = hostKey
	f.nodes[name] = n
	return nil
}

func (f *fakeNodeServer) CreateJoinToken(_ context.Context, name, _, target, hostKey string) (cluster.ServerJoinToken, error) {
	f.record("CreateJoinToken " + name)
	return cluster.ServerJoinToken{
		ID:         "jt1",
		JoinSecret: "sec1",
		Bundle: model.JoinBundle{
			EngineVersion: "v1.37.2+k3s1",
			ControlPlane:  netip.MustParseAddr("10.0.0.1"),
			Token:         "K10fake::abc123.0123456789abcdef",
		},
	}, nil
}

func (f *fakeNodeServer) PrepareNodeJoin(_ context.Context, id, _ string, node model.Node, target, hostKey string) error {
	f.record("PrepareNodeJoin " + id + " " + node.Name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nodes == nil {
		f.nodes = map[string]cluster.ServerNodeInfo{}
	}
	f.nodes[node.Name] = cluster.ServerNodeInfo{
		Name:      node.Name,
		Managed:   true,
		Status:    "pending",
		Target:    target,
		HostKey:   hostKey,
		Readiness: model.NodeReady,
	}
	return nil
}

func (f *fakeNodeServer) CompleteNodeJoin(_ context.Context, id, _ string, _ func(orchestrator.Progress)) error {
	f.record("CompleteNodeJoin " + id)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failComplete != nil && !f.finalizeOnFail {
		return f.failComplete
	}
	for name, n := range f.nodes {
		if n.Status == "pending" {
			n.Status = "active"
			f.nodes[name] = n
			var k ssh.PublicKey
			if n.HostKey != "" {
				k, _, _, _, _ = ssh.ParseAuthorizedKey([]byte(n.HostKey))
			}
			f.state.Nodes = append(f.state.Nodes, cluster.Node{
				Name:           name,
				Target:         n.Target,
				HostKey:        k,
				PrivateAddress: netip.MustParseAddr("10.0.0.3"),
				Architecture:   "amd64",
				MemoryMiB:      2048,
			})
		}
	}
	f.rev++
	if f.failComplete != nil {
		err := f.failComplete
		if f.finalizeOnFail {
			f.failComplete = nil
		}
		return err
	}
	return nil
}

func (f *fakeNodeServer) FailNodeJoin(ctx context.Context, id, _, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.record("FailNodeJoin " + id)
	f.mu.Lock()
	defer f.mu.Unlock()
	for name, n := range f.nodes {
		if n.Status == "pending" {
			delete(f.nodes, name)
		}
	}
	return f.failJoinErr
}

func (f *fakeNodeServer) DrainNode(_ context.Context, name string, _ int64, loseVolumes bool, onProgress func(orchestrator.Progress)) (int64, error) {
	f.record("DrainNode " + name)
	if onProgress != nil {
		onProgress(orchestrator.Progress{Step: orchestrator.Draining})
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.drainErr != nil {
		return 0, f.drainErr
	}
	if !loseVolumes && len(f.volumes[name]) > 0 {
		return 0, &orchestrator.VolumesError{Node: name, Volumes: slices.Clone(f.volumes[name])}
	}
	f.rev++
	if n, ok := f.nodes[name]; ok {
		n.Status = "pending-uninstall"
		f.nodes[name] = n
	}
	return f.rev, nil
}

func (f *fakeNodeServer) BeginNodeUninstall(_ context.Context, name string, expectedRev int64, target, hostKey, privateAddr string, force, loseVolumes bool) (int64, string, error) {
	f.record("BeginNodeUninstall " + name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beginUninstallErr != nil {
		return 0, "", f.beginUninstallErr
	}
	if f.rev != expectedRev && expectedRev != 0 {
		return 0, "", errors.New("cluster revision mismatch")
	}
	n, ok := f.nodes[name]
	if ok {
		if !force && n.Status != "pending-uninstall" && n.Status != "uninstalling" {
			return 0, "", errors.New("node is not drained")
		}
		if target != "" && n.Target != "" && n.Target != target {
			return 0, "", errors.New("target changed")
		}
		if hostKey != "" && n.HostKey != "" && n.HostKey != hostKey {
			return 0, "", errors.New("host key changed")
		}
		if privateAddr != "" && n.Address != "" && n.Address != privateAddr {
			return 0, "", errors.New("address changed")
		}
		if !loseVolumes && len(f.volumes[name]) > 0 {
			return 0, "", &orchestrator.VolumesError{Node: name, Volumes: slices.Clone(f.volumes[name])}
		}
		n.Status = "uninstalling"
		f.nodes[name] = n
	}
	f.rev++
	return f.rev, "res-" + name, nil
}

func (f *fakeNodeServer) RemoveNode(_ context.Context, name string, _ int64, force, uninstalled bool, _ string, _ bool, onProgress func(orchestrator.Progress)) error {
	mode := "normal"
	if force {
		mode = "force"
	} else if uninstalled {
		mode = "uninstalled"
	}
	f.record("RemoveNode " + name + " " + mode)
	if onProgress != nil {
		onProgress(orchestrator.Progress{Step: orchestrator.Deleting})
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.removeErr != nil {
		return f.removeErr
	}
	delete(f.nodes, name)
	f.state.Nodes = slices.DeleteFunc(f.state.Nodes, func(n cluster.Node) bool { return n.Name == name })
	f.rev++
	return nil
}

func TestWorkerAddAndSafeRemoveThroughNodeServer(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newTestHarness(t)

	wKey := h.dialer.hosts["root@h2"]
	srv := &fakeNodeServer{
		rev:   1,
		nodes: map[string]cluster.ServerNodeInfo{},
	}
	rec, err := cluster.New(cluster.Deps{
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
		Build: cluster.BuildConfig{
			Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true},
		},
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			return srv, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	h.bootstrapCP(t)
	if !slices.Contains(srv.snapshotCalls(), "BootstrapCluster") {
		t.Fatalf("expected BootstrapCluster during CP bootstrap, got %v", srv.snapshotCalls())
	}
	if h.ops.markedServerManaged.Load() != 1 {
		t.Fatalf("expected MarkServerManaged during CP bootstrap, got %d", h.ops.markedServerManaged.Load())
	}
	if !h.ops.lastLockHadHost {
		t.Fatal("Day-0 CP bootstrap should acquire Day-0 host lock")
	}
	_ = defaults.Load()
	srv.calls = nil

	plan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeAdd): %v", err)
	}
	if _, err := rec.Apply(ctx, plan, nil); err != nil {
		t.Fatalf("Apply(NodeAdd): %v", err)
	}
	if h.ops.lastLockHadHost {
		t.Fatal("Day-1 worker NodeAdd must NOT acquire host SSH flock")
	}
	wantAdd := []string{"CreateJoinToken node2", "PrepareNodeJoin jt1 node2", "CompleteNodeJoin jt1"}
	if got := srv.snapshotCalls(); !slices.Equal(got, wantAdd) {
		t.Fatalf("server calls during NodeAdd = %v, want %v", got, wantAdd)
	}
	srv.nodes["node2"] = cluster.ServerNodeInfo{
		Name: "node2", Target: "root@h2", HostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(wKey))),
		Status: "active", Readiness: model.NodeReady,
	}

	srv.calls = nil
	rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node2"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeRemove): %v", err)
	}
	if _, err := rec.Apply(ctx, rmPlan, nil); err != nil {
		t.Fatalf("Apply(NodeRemove): %v", err)
	}
	wantRm := []string{"DrainNode node2", "BeginNodeUninstall node2", "RemoveNode node2 uninstalled"}
	if got := srv.snapshotCalls(); !slices.Equal(got, wantRm) {
		t.Fatalf("server calls during NodeRemove = %v, want %v", got, wantRm)
	}

	srv.calls = nil
	srv.failComplete = fmt.Errorf("%w: node never became Ready", cluster.ErrJoinRejected)
	failPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeAdd fail): %v", err)
	}
	if _, err := rec.Apply(ctx, failPlan, nil); err == nil {
		t.Fatal("Apply(NodeAdd with CompleteNodeJoin error) succeeded, want error")
	}
	if !slices.Contains(srv.snapshotCalls(), "FailNodeJoin jt1") {
		t.Fatalf("expected FailNodeJoin rollback on failure, got calls=%v", srv.snapshotCalls())
	}

	_ = h.orch.DeleteNode(ctx, "node2", nil)
	srv.calls = nil
	srv.failComplete = errors.New("connection reset by peer")
	srv.finalizeOnFail = true
	dropPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
	if err != nil {
		t.Fatalf("PlanChange(post-finalize drop): %v", err)
	}
	dropName := dropPlan.AddWorkers[0].Node.Name
	if _, err := rec.Apply(ctx, dropPlan, nil); err != nil {
		t.Fatalf("Apply after post-finalization SSE drop = %v, want nil", err)
	}
	srv.finalizeOnFail = false
	if slices.Contains(srv.snapshotCalls(), "FailNodeJoin jt1") {
		t.Fatalf("must not call FailNodeJoin when server already finalized %s", dropName)
	}

	srv.failComplete = nil
	srv.calls = nil
	srv.overviewCalls = 0
	srv.overviewErrAfter = 1
	srv.overviewErr = errors.New("temporary overview failure")
	rmFailPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: dropName}, nil)
	if err != nil {
		t.Fatalf("PlanChange(remove overview fail): %v", err)
	}
	if _, err := rec.Apply(ctx, rmFailPlan, nil); err == nil || !strings.Contains(err.Error(), "refreshing cluster state after draining") {
		t.Fatalf("Apply(NodeRemove with post-drain overview error) = %v, want refresh error", err)
	}
	if slices.Contains(srv.snapshotCalls(), "RemoveNode "+dropName+" uninstalled") {
		t.Fatal("RemoveNode must not run with stale revision after NodesOverview refresh error")
	}

	srv.overviewErr = nil
	srv.overviewErrAfter = 0
	h.orch.PutLiveNode(model.Node{Name: "stray-corrupt", PrivateAddress: netip.MustParseAddr("10.0.0.9")})
	srv.nodes["stray-corrupt"] = cluster.ServerNodeInfo{
		Name: "stray-corrupt", Managed: true, Target: "root@h3", HostKey: "not-a-valid-ssh-key",
		Status: "active", Readiness: model.NodeReady,
	}
	corruptPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "stray-corrupt"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(corrupt key): %v", err)
	}
	if _, err := rec.Apply(ctx, corruptPlan, nil); err == nil || !strings.Contains(err.Error(), "invalid pinned SSH host key") {
		t.Fatalf("Apply(NodeRemove with corrupt SQLite HostKey) = %v, want fail-closed error", err)
	}
}

func TestApplyFailsClosedAndLegacyFallback(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("BootstrapCluster failure skips MarkServerManaged", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		srv := &fakeNodeServer{bootstrapErr: errors.New("bootstrap rejected")}
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		plan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h1", PrivateAddress: netip.MustParseAddr("10.0.0.2")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rec.Apply(ctx, plan, nil); err == nil {
			t.Fatal("Apply succeeded despite BootstrapCluster error, want error")
		}
		if got := h.ops.markedServerManaged.Load(); got != 0 {
			t.Fatalf("MarkServerManaged called %d times despite BootstrapCluster failure, want 0", got)
		}
	})

	t.Run("ClusterSnapshot error during cluster teardown fails closed instead of uninstalling workers", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)
		addPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rec.Apply(ctx, addPlan, nil); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(h.dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveDeclaredNode("node2"); err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveDeclaredNode("node1"); err != nil {
			t.Fatal(err)
		}
		rmPlan, err := rec.Plan(ctx, h.dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		srv.snapErr = errors.New("server snapshot unavailable")
		if _, err := rec.Apply(ctx, rmPlan, nil); !errors.Is(err, srv.snapErr) {
			t.Fatalf("Apply(teardown with ClusterSnapshot error) = %v, want %v", err, srv.snapErr)
		}
		nodesNow, _ := h.orch.Nodes(ctx)
		if !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) ||
			!slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node2" }) {
			t.Fatalf("nodes were removed despite ClusterSnapshot error during teardown: %+v", nodesNow)
		}
	})

	t.Run("ErrServerConfigUnsupported from ApplyClusterConfig falls back to direct orchestrator config", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		srv.applyErr = cluster.ErrServerConfigUnsupported
		d, err := clusterdir.Open(h.dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}); err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain("fallback.example.com"); err != nil {
			t.Fatal(err)
		}
		if h.dns.records == nil {
			h.dns.records = map[string][]netip.Addr{}
		}
		h.dns.records["console.fallback.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
		plan, err := rec.Plan(ctx, h.dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rec.Apply(ctx, plan, nil); err != nil {
			t.Fatalf("Apply with ErrServerConfigUnsupported fallback = %v, want nil", err)
		}
		if got := h.orch.ConsoleHost(); got != "console.fallback.example.com" {
			t.Fatalf("console host after direct fallback = %q, want console.fallback.example.com", got)
		}
	})

	t.Run("last-node removal fails closed on 503 lock check and tolerates ErrServerConfigUnsupported", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		rmPlan503, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove node1): %v", err)
		}
		srv.bootstrapErr = errors.New("server returned 503: service_unavailable")
		if _, err := rec.Apply(ctx, rmPlan503, nil); err == nil || !strings.Contains(err.Error(), "503") {
			t.Fatalf("Apply(last-node remove with 503) = %v, want 503 error", err)
		}
		if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
			t.Fatalf("node1 removed despite 503 lock check: %+v", nodesNow)
		}

		rmPlanLegacy, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove legacy): %v", err)
		}
		srv.bootstrapErr = cluster.ErrServerConfigUnsupported
		if _, err := rec.Apply(ctx, rmPlanLegacy, nil); err != nil {
			t.Fatalf("Apply(last-node remove with ErrServerConfigUnsupported) = %v, want nil", err)
		}
	})

	t.Run("last-node removal fails closed when NodeServer fails without --unreachable", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		var failDial bool
		dialErr := errors.New("server tunnel unavailable")
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				if failDial {
					return nil, nil, dialErr
				}
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove node1): %v", err)
		}
		failDial = true
		if _, err := rec.Apply(ctx, rmPlan, nil); !errors.Is(err, dialErr) {
			t.Fatalf("Apply(last-node remove with NodeServer dial error) = %v, want %v", err, dialErr)
		}
		if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
			t.Fatalf("node1 removed despite NodeServer failure: %+v", nodesNow)
		}
	})

	t.Run("single-node removal fails closed on ClusterSnapshot error", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove node1): %v", err)
		}
		srv.snapErr = errors.New("snapshot 503")
		if _, err := rec.Apply(ctx, rmPlan, nil); !errors.Is(err, srv.snapErr) {
			t.Fatalf("Apply(single-node remove with snapshot error) = %v, want %v", err, srv.snapErr)
		}
		if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
			t.Fatalf("node1 removed despite ClusterSnapshot error: %+v", nodesNow)
		}
	})

	t.Run("last-node removal acquires cluster lock when supported and fails closed on 503", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		baseSrv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		srv := &lockingFakeNodeServer{fakeNodeServer: baseSrv}
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		rmPlan503, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove 503): %v", err)
		}
		srv.lockErr = errors.New("server returned 503: service_unavailable")
		if _, err := rec.Apply(ctx, rmPlan503, nil); err == nil || !strings.Contains(err.Error(), "503") {
			t.Fatalf("Apply(last-node remove with 503 lock) = %v, want 503 error", err)
		}
		if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
			t.Fatalf("node1 removed despite 503 AcquireClusterLock: %+v", nodesNow)
		}

		rmPlanOK, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove ok): %v", err)
		}
		srv.lockErr = nil
		if _, err := rec.Apply(ctx, rmPlanOK, nil); err != nil {
			t.Fatalf("Apply(last-node remove with lock) = %v, want nil", err)
		}
		if srv.lockAcquired != 1 || srv.lockClosed != 1 {
			t.Fatalf("lock acquired=%d closed=%d, want 1 and 1", srv.lockAcquired, srv.lockClosed)
		}
	})

	t.Run("unreachable last-node removal still fails closed on NodeServer error when Plan read server state", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		var failDial bool
		dialErr := errors.New("server tunnel down during apply")
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				if failDial {
					return nil, nil, dialErr
				}
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1", Unreachable: true}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove --unreachable node1): %v", err)
		}
		failDial = true
		if _, err := rec.Apply(ctx, rmPlan, nil); !errors.Is(err, dialErr) {
			t.Fatalf("Apply(--unreachable last-node with FromServer + NodeServer error) = %v, want %v", err, dialErr)
		}
		if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
			t.Fatalf("node1 removed despite NodeServer failure with FromServer: %+v", nodesNow)
		}
	})

	t.Run("last-node removal confirms server lock before CP uninstall and aborts on confirm failure", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		baseSrv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		srv := &lockingFakeNodeServer{fakeNodeServer: baseSrv}
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeRemove node1): %v", err)
		}
		srv.confirmErr = orchestrator.ErrLockLost
		if _, err := rec.Apply(ctx, rmPlan, nil); !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Apply(confirm lost) = %v, want ErrLockLost", err)
		}
		if srv.lockConfirmed != 1 || srv.lockReleased != 1 || srv.lockClosed != 0 {
			t.Fatalf("lock confirmed=%d released=%d closed=%d, want 1/1/0", srv.lockConfirmed, srv.lockReleased, srv.lockClosed)
		}
		if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
			t.Fatalf("node1 uninstalled despite Confirm failure: %+v", nodesNow)
		}

		rmPlan503, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(503 confirm): %v", err)
		}
		srv.confirmErr = errors.New("server returned 503: service_unavailable")
		if _, err := rec.Apply(ctx, rmPlan503, nil); err == nil || !strings.Contains(err.Error(), "503") || errors.Is(err, context.Canceled) {
			t.Fatalf("Apply(503 confirm) = %v, want preserved 503 error (not context.Canceled)", err)
		}

		rmPlan404, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(404 confirm): %v", err)
		}
		srv.confirmErr = errors.New("server returned 404: not_found")
		if _, err := rec.Apply(ctx, rmPlan404, nil); err == nil || !strings.Contains(err.Error(), "404") {
			t.Fatalf("Apply(unexpected 404 confirm) = %v, want preserved 404 error", err)
		}
	})

	t.Run("unreachable CP removal fails closed when ClusterSnapshot errors after AcquireClusterLock succeeded", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		baseSrv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
		srv := &lockingFakeNodeServer{fakeNodeServer: baseSrv}
		rec, err := cluster.New(cluster.Deps{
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
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		srv.snapErr = errors.New("server returned 503: temporary snapshot failure")
		rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1", Unreachable: true}, nil)
		if err != nil {
			t.Fatalf("PlanChange(--unreachable with 503 snapshot): %v", err)
		}
		if _, err := rec.Apply(ctx, rmPlan, nil); !errors.Is(err, srv.snapErr) {
			t.Fatalf("Apply(503 snapshot after AcquireClusterLock succeeded) = %v, want %v", err, srv.snapErr)
		}
		if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
			t.Fatalf("node1 removed despite 503 snapshot after lock acquired: %+v", nodesNow)
		}
	})

	t.Run("unreachable CP removal after SSH reconnects enforces server locking", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name            string
			failDials       int
			lockErr         error
			wantErrContains string
		}{
			{
				name:            "SSH reconnects before Plan HostReachable probe while server rejects lock with ErrLockHeld",
				failDials:       1,
				lockErr:         errors.New("another operation is currently running on the cluster"),
				wantErrContains: "another operation",
			},
			{
				name:            "SSH reconnects before Plan HostReachable probe while server rejects lock with 503 and snapshot succeeds",
				failDials:       1,
				lockErr:         errors.New("server returned 503: service_unavailable"),
				wantErrContains: "503",
			},
			{
				name:            "SSH reconnects between Plan and Apply while server rejects lock with ErrLockHeld",
				failDials:       2,
				lockErr:         errors.New("another operation is currently running on the cluster"),
				wantErrContains: "another operation",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				h := newTestHarness(t)
				baseSrv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
				srv := &lockingFakeNodeServer{fakeNodeServer: baseSrv}
				dialCount := 0
				dialGate := &flakyDialer{
					base: h.dialer,
					shouldFail: func() bool {
						dialCount++
						return dialCount <= tc.failDials
					},
				}
				rec, err := cluster.New(cluster.Deps{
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
					Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
					NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
						return srv, func() {}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				h.rec = rec
				h.bootstrapCP(t)

				recFlaky, err := cluster.New(cluster.Deps{
					Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
						return &preflightOrch{Fake: h.orch}, nil
					},
					Hosts:        dialGate,
					HostKeys:     h.hostKeys,
					Operations:   h.ops,
					Secrets:      h.secrets,
					Registry:     h.reg,
					ConsoleProbe: h.probe,
					DNS:          h.dns,
					Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
					NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
						return srv, func() {}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}

				rmPlan, err := recFlaky.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1", Unreachable: true}, nil)
				if err != nil {
					t.Fatalf("PlanChange(--unreachable node1): %v", err)
				}
				srv.lockErr = tc.lockErr
				if _, err := recFlaky.Apply(ctx, rmPlan, nil); err == nil || !strings.Contains(err.Error(), tc.wantErrContains) {
					t.Fatalf("Apply(--unreachable after SSH reconnect) = %v, want error containing %q", err, tc.wantErrContains)
				}
				if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
					t.Fatalf("node1 uninstalled despite rejected lock after SSH reconnect: %+v", nodesNow)
				}
			})
		}
	})

	t.Run("disappearing server snapshot fails closed instead of tearing down with stale state", func(t *testing.T) {
		t.Parallel()
		for _, unreachable := range []bool{false, true} {
			name := "normal"
			if unreachable {
				name = "unreachable"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				h := newTestHarness(t)
				srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
				rec, err := cluster.New(cluster.Deps{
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
					Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
					NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
						return srv, func() {}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				h.rec = rec
				h.bootstrapCP(t)

				rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1", Unreachable: unreachable}, nil)
				if err != nil {
					t.Fatalf("PlanChange(NodeRemove node1): %v", err)
				}
				srv.mu.Lock()
				srv.hasState = false
				srv.mu.Unlock()
				var ccErr *cluster.ConcurrentChangeError
				if _, err := rec.Apply(ctx, rmPlan, nil); !errors.As(err, &ccErr) {
					t.Fatalf("Apply(disappearing snapshot) = %v, want ConcurrentChangeError", err)
				}
				if nodesNow, _ := h.orch.Nodes(ctx); !slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" }) {
					t.Fatalf("node1 removed despite disappearing server snapshot: %+v", nodesNow)
				}
			})
		}
	})

	t.Run("seeded state-machine over last-node teardown with NodeServer faults, reconnects, and disappearing snapshots", func(t *testing.T) {
		t.Parallel()
		const seed uint64 = 2026122102
		rng := rand.New(rand.NewPCG(seed, seed^0x7171))
		t.Logf("seed=%d", seed)

		for step := range 20 {
			h := newTestHarness(t)
			baseSrv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
			srv := &lockingFakeNodeServer{fakeNodeServer: baseSrv}
			recBoot, err := cluster.New(cluster.Deps{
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
				Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
				NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
					return srv, func() {}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			h.rec = recBoot
			h.bootstrapCP(t)

			unreachable := rng.IntN(2) == 0
			failDials := 0
			if unreachable {
				failDials = rng.IntN(3)
			}
			dialCalls := 0
			dialer := &flakyDialer{
				base: h.dialer,
				shouldFail: func() bool {
					dialCalls++
					return dialCalls <= failDials
				},
			}
			rec, err := cluster.New(cluster.Deps{
				Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
					return &preflightOrch{Fake: h.orch}, nil
				},
				Hosts:        dialer,
				HostKeys:     h.hostKeys,
				Operations:   h.ops,
				Secrets:      h.secrets,
				Registry:     h.reg,
				ConsoleProbe: h.probe,
				DNS:          h.dns,
				Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
				NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
					return srv, func() {}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1", Unreachable: unreachable}, nil)
			if err != nil {
				t.Fatalf("step %d PlanChange: %v", step, err)
			}
			planReadServer := failDials == 0

			faultKind := rng.IntN(5)
			mustRefuse := false
			switch faultKind {
			case 0:
				srv.lockErr = errors.New("another operation is currently running on the cluster")
				mustRefuse = true
			case 1:
				srv.lockErr = errors.New("server returned 503: service_unavailable")
				mustRefuse = true
			case 2:
				srv.confirmErr = orchestrator.ErrLockLost
				mustRefuse = true
			case 3:
				srv.mu.Lock()
				srv.hasState = false
				srv.mu.Unlock()
				mustRefuse = planReadServer
			case 4:
				srv.snapErr = errors.New("server returned 503: snap")
				mustRefuse = true
			}

			_, applyErr := rec.Apply(ctx, rmPlan, nil)
			nodesNow, _ := h.orch.Nodes(ctx)
			stillHasCP := slices.ContainsFunc(nodesNow, func(n model.NodeState) bool { return n.Name == "node1" })
			if mustRefuse {
				if applyErr == nil {
					t.Fatalf("step %d (unreachable=%v failDials=%d fault=%d): Apply succeeded, want refusal", step, unreachable, failDials, faultKind)
				}
				if !stillHasCP {
					t.Fatalf("step %d (unreachable=%v failDials=%d fault=%d): node1 uninstalled despite refusal", step, unreachable, failDials, faultKind)
				}
			} else if applyErr != nil {
				t.Fatalf("step %d (unreachable=%v failDials=%d fault=%d): Apply = %v, want nil", step, unreachable, failDials, faultKind, applyErr)
			}
		}
	})
}

type flakyDialer struct {
	base       cluster.HostDialer
	mu         sync.Mutex
	shouldFail func() bool
}

func (f *flakyDialer) Dial(ctx context.Context, target string, key ssh.PublicKey) (cluster.Host, ssh.PublicKey, error) {
	f.mu.Lock()
	fail := f.shouldFail != nil && f.shouldFail()
	f.mu.Unlock()
	if fail {
		return nil, nil, errors.New("dial tcp " + target + ": no route to host")
	}
	return f.base.Dial(ctx, target, key)
}

type lockingFakeNodeServer struct {
	*fakeNodeServer
	lockErr       error
	confirmErr    error
	lockAcquired  int
	lockConfirmed int
	lockReleased  int
	lockClosed    int
}

func (l *lockingFakeNodeServer) AcquireClusterLock(_ context.Context, _ string) (cluster.ClusterLockHandle, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lockErr != nil {
		return cluster.ClusterLockHandle{}, l.lockErr
	}
	l.lockAcquired++
	lost := make(chan struct{})
	return cluster.ClusterLockHandle{
		Lost: lost,
		Confirm: func(context.Context) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.lockConfirmed++
			return l.confirmErr
		},
		Release: func() {
			l.mu.Lock()
			l.lockReleased++
			l.mu.Unlock()
		},
		Close: func() {
			l.mu.Lock()
			l.lockClosed++
			l.mu.Unlock()
		},
	}, nil
}

func TestWorkerRemovalCancelAfterDrainBlocksUninstall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newTestHarness(t)
	wKey := h.dialer.hosts["root@h2"]
	srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
	var uninstalled []string
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
			return &uninstallTrackOrch{
				preflightOrch: &preflightOrch{Fake: h.orch},
				onUninstall:   func(name string) { uninstalled = append(uninstalled, name) },
			}, nil
		},
		Hosts:        h.dialer,
		HostKeys:     h.hostKeys,
		Operations:   h.ops,
		Secrets:      h.secrets,
		Registry:     h.reg,
		ConsoleProbe: h.probe,
		DNS:          h.dns,
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			return srv, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	h.bootstrapCP(t)
	addPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Apply(ctx, addPlan, nil); err != nil {
		t.Fatal(err)
	}
	srv.nodes["node2"] = cluster.ServerNodeInfo{
		Name: "node2", Target: "root@h2", HostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(wKey))),
		Status: "active", Readiness: model.NodeReady,
	}

	rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node2"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeRemove node2): %v", err)
	}
	srv.beginUninstallErr = errors.New("conflict: node is not drained: node node2 is active")
	if _, err := rec.Apply(ctx, rmPlan, nil); err == nil || !strings.Contains(err.Error(), "not drained") {
		t.Fatalf("Apply(cancel after drain) = %v, want not drained error", err)
	}
	if len(uninstalled) != 0 {
		t.Fatalf("worker host was uninstalled despite BeginNodeUninstall refusal: %v", uninstalled)
	}
}

type uninstallTrackOrch struct {
	*preflightOrch
	onUninstall func(name string)
}

func (u *uninstallTrackOrch) Uninstall(ctx context.Context, host orchestrator.Host, n model.Node) error {
	if u.onUninstall != nil {
		u.onUninstall(n.Name)
	}
	return u.preflightOrch.Uninstall(ctx, host, n)
}

func TestIndeterminateJoinCompletionLeavesHostIntactVsAuthoritativeRejectionUninstalls(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("indeterminate completion error retries and leaves host intact on persistent outage", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		var uninstalled []string
		srv := &fakeNodeServer{
			rev:          1,
			nodes:        map[string]cluster.ServerNodeInfo{},
			failComplete: errors.New("connection reset by peer"),
			overviewErr:  errors.New("503 service unavailable"),
		}
		rec, err := cluster.New(cluster.Deps{
			Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
				return &uninstallTrackOrch{
					preflightOrch: &preflightOrch{Fake: h.orch},
					onUninstall:   func(name string) { uninstalled = append(uninstalled, name) },
				}, nil
			},
			Hosts:        h.dialer,
			HostKeys:     h.hostKeys,
			Operations:   h.ops,
			Secrets:      h.secrets,
			Registry:     h.reg,
			ConsoleProbe: h.probe,
			DNS:          h.dns,
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		addPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeAdd): %v", err)
		}
		_, err = rec.Apply(ctx, addPlan, nil)
		if err == nil || !strings.Contains(err.Error(), "left intact") {
			t.Fatalf("Apply(indeterminate completion outage) = %v, want actionable left-intact error", err)
		}
		if len(uninstalled) != 0 {
			t.Fatalf("indeterminate completion error destructively uninstalled joining worker host: %v", uninstalled)
		}
	})

	t.Run("authoritative join rejection uninstalls host", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		var uninstalled []string
		srv := &fakeNodeServer{
			rev:          1,
			nodes:        map[string]cluster.ServerNodeInfo{},
			failComplete: fmt.Errorf("%w: token revoked", cluster.ErrJoinRejected),
		}
		rec, err := cluster.New(cluster.Deps{
			Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
				return &uninstallTrackOrch{
					preflightOrch: &preflightOrch{Fake: h.orch},
					onUninstall:   func(name string) { uninstalled = append(uninstalled, name) },
				}, nil
			},
			Hosts:        h.dialer,
			HostKeys:     h.hostKeys,
			Operations:   h.ops,
			Secrets:      h.secrets,
			Registry:     h.reg,
			ConsoleProbe: h.probe,
			DNS:          h.dns,
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.rec = rec
		h.bootstrapCP(t)

		addPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
		if err != nil {
			t.Fatalf("PlanChange(NodeAdd): %v", err)
		}
		if _, err := rec.Apply(ctx, addPlan, nil); !errors.Is(err, cluster.ErrJoinRejected) {
			t.Fatalf("Apply(ErrJoinRejected) = %v, want ErrJoinRejected", err)
		}
		if len(uninstalled) != 1 || uninstalled[0] != "node2" {
			t.Fatalf("authoritative ErrJoinRejected uninstalled=%v, want [node2]", uninstalled)
		}
	})
}

func TestCPRemovalBlockedByPendingJoinToken(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newTestHarness(t)
	var uninstalled []string
	srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
			return &uninstallTrackOrch{
				preflightOrch: &preflightOrch{Fake: h.orch},
				onUninstall:   func(name string) { uninstalled = append(uninstalled, name) },
			}, nil
		},
		Hosts:        h.dialer,
		HostKeys:     h.hostKeys,
		Operations:   h.ops,
		Secrets:      h.secrets,
		Registry:     h.reg,
		ConsoleProbe: h.probe,
		DNS:          h.dns,
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			return srv, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	h.bootstrapCP(t)

	rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node1"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeRemove node1): %v", err)
	}
	srv.mu.Lock()
	srv.state.PendingJoins = []cluster.ServerPendingJoin{{
		ID:        "jt-active-1",
		NodeName:  "node2",
		Status:    store.JoinTokenPrepared,
		ExpiresAt: time.Now().UTC().Add(15 * time.Minute),
	}}
	srv.mu.Unlock()

	if _, err := rec.Apply(ctx, rmPlan, nil); err == nil || !strings.Contains(err.Error(), "jt-active-1") {
		t.Fatalf("Apply(CP removal with pending join) = %v, want error naming blocker jt-active-1", err)
	}
	if len(uninstalled) != 0 {
		t.Fatalf("CP was uninstalled despite active pending worker join: %v", uninstalled)
	}
}

func TestConsoleUpgradeHoldsDurableLockAndFailsClosedWhenNodeServerUnavailable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newTestHarness(t)
	srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
	var failNS bool
	rec, err := cluster.New(cluster.Deps{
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
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			if failNS {
				return nil, nil, errors.New("server API unreachable")
			}
			return srv, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	h.bootstrapCP(t)

	recUpg, err := cluster.New(cluster.Deps{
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
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.2.0", Channel: buildinfo.ChannelRelease, Release: true}},
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			if failNS {
				return nil, nil, errors.New("server API unreachable")
			}
			return srv, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	cdUpg, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
	cdUpg.Cluster.Components.Server = "v0.2.0"
	rawCfg, err := clusterdir.MarshalCluster(cdUpg.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), rawCfg, 0o600); err != nil {
		t.Fatal(err)
	}
	upgPlan, err := recUpg.Plan(ctx, h.dir, nil)
	if err != nil {
		t.Fatalf("Plan(upgrade): %v", err)
	}
	if upgPlan.Console == nil {
		t.Fatal("expected Console upgrade in plan")
	}
	failNS = true
	if _, err := recUpg.Apply(ctx, upgPlan, nil); err == nil || !strings.Contains(err.Error(), "server API unreachable") {
		t.Fatalf("Apply(upgrade with unreachable NodeServer) = %v, want fail-closed error", err)
	}
	failNS = false
	upgPlan2, err := recUpg.Plan(ctx, h.dir, nil)
	if err != nil {
		t.Fatalf("Plan(upgrade 2): %v", err)
	}
	if _, err := recUpg.Apply(ctx, upgPlan2, nil); err != nil {
		t.Fatalf("Apply(upgrade): %v", err)
	}
	if srv.upgradeAcquired != 1 || srv.upgradeReleased != 1 || srv.bootstrapLockID != "op-upg-fake" {
		t.Fatalf("upgrade lock lifecycle acquired=%d released=%d bootstrapLockID=%q, want 1/1/op-upg-fake",
			srv.upgradeAcquired, srv.upgradeReleased, srv.bootstrapLockID)
	}
}

func TestApplyCapturesConfirmedConfigPlanForMixedApply(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newTestHarness(t)
	srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
	rec, err := cluster.New(cluster.Deps{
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
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			return srv, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	h.bootstrapCP(t)

	if h.dns.records == nil {
		h.dns.records = map[string][]netip.Addr{}
	}
	h.dns.records["console.apps.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
	cd, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := cd.SetDomain("apps.example.com"); err != nil {
		t.Fatal(err)
	}
	plan, err := rec.Plan(ctx, h.dir, nil)
	if err != nil {
		t.Fatalf("Plan(domain): %v", err)
	}
	if _, err := rec.Apply(ctx, plan, nil); err != nil {
		t.Fatalf("Apply(domain): %v", err)
	}
	if srv.confirmedPlan.Domain == nil || srv.confirmedPlan.Domain.To != "apps.example.com" || srv.confirmedPlan.Features != nil || srv.confirmedPlan.ACME != nil || srv.confirmedPlan.Storage != nil {
		t.Fatalf("ConfirmedConfigPlan passed to ApplyClusterConfig = %+v, want only domain change confirmed", srv.confirmedPlan)
	}
}

func TestWorkerRemoveUnreachableOnReachableWorkerDrainsAndRemovesCleanly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newTestHarness(t)
	wKey := h.dialer.hosts["root@h2"]
	srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
	var uninstalled []string
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
			return &uninstallTrackOrch{
				preflightOrch: &preflightOrch{Fake: h.orch},
				onUninstall:   func(name string) { uninstalled = append(uninstalled, name) },
			}, nil
		},
		Hosts:        h.dialer,
		HostKeys:     h.hostKeys,
		Operations:   h.ops,
		Secrets:      h.secrets,
		Registry:     h.reg,
		ConsoleProbe: h.probe,
		DNS:          h.dns,
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			return srv, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	h.bootstrapCP(t)
	addPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Apply(ctx, addPlan, nil); err != nil {
		t.Fatal(err)
	}
	srv.nodes["node2"] = cluster.ServerNodeInfo{
		Name: "node2", Target: "root@h2", HostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(wKey))),
		Status: "active", Readiness: model.NodeReady,
	}

	rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node2", Unreachable: true}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeRemove --unreachable on reachable worker): %v", err)
	}
	if _, err := rec.Apply(ctx, rmPlan, nil); err != nil {
		t.Fatalf("Apply(NodeRemove --unreachable on reachable worker): %v", err)
	}
	if !slices.Equal(uninstalled, []string{"node2"}) {
		t.Fatalf("uninstalled = %v, want [node2]", uninstalled)
	}
	if _, ok := srv.nodes["node2"]; ok {
		t.Fatal("node2 still present on server after --unreachable removal of reachable worker")
	}
}

func TestWorkerUninstallRefusedBeforeHostUninstallWhenLocalVolumesPresent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	for _, tc := range []struct {
		name        string
		nodeStatus  string
		readiness   model.NodeReadiness
		unreachable bool
		loseVolumes bool
		wantErr     bool
		wantUninst  bool
	}{
		{
			name:        "unreachable NotReady SSH-reachable worker refuses before uninstall",
			nodeStatus:  "active",
			readiness:   model.NodeNotReady,
			unreachable: true,
			loseVolumes: false,
			wantErr:     true,
			wantUninst:  false,
		},
		{
			name:        "unreachable NotReady SSH-reachable worker with lose-volumes uninstalls",
			nodeStatus:  "active",
			readiness:   model.NodeNotReady,
			unreachable: true,
			loseVolumes: true,
			wantErr:     false,
			wantUninst:  true,
		},
		{
			name:        "already drained worker without lose-volumes refuses before uninstall",
			nodeStatus:  "pending-uninstall",
			readiness:   model.NodeReady,
			unreachable: false,
			loseVolumes: false,
			wantErr:     true,
			wantUninst:  false,
		},
		{
			name:        "already drained worker with lose-volumes uninstalls",
			nodeStatus:  "pending-uninstall",
			readiness:   model.NodeReady,
			unreachable: false,
			loseVolumes: true,
			wantErr:     false,
			wantUninst:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newTestHarness(t)
			wKey := h.dialer.hosts["root@h2"]
			srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
			var uninstalled []string
			rec, err := cluster.New(cluster.Deps{
				Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
					return &uninstallTrackOrch{
						preflightOrch: &preflightOrch{Fake: h.orch},
						onUninstall:   func(name string) { uninstalled = append(uninstalled, name) },
					}, nil
				},
				Hosts:        h.dialer,
				HostKeys:     h.hostKeys,
				Operations:   h.ops,
				Secrets:      h.secrets,
				Registry:     h.reg,
				ConsoleProbe: h.probe,
				DNS:          h.dns,
				Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
				NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
					return srv, func() {}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			h.rec = rec
			h.bootstrapCP(t)
			addPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := rec.Apply(ctx, addPlan, nil); err != nil {
				t.Fatal(err)
			}
			srv.nodes["node2"] = cluster.ServerNodeInfo{
				Name:      "node2",
				Target:    "root@h2",
				HostKey:   strings.TrimSpace(string(ssh.MarshalAuthorizedKey(wKey))),
				Address:   "10.0.0.3",
				Status:    tc.nodeStatus,
				Readiness: tc.readiness,
			}
			srv.volumes = map[string][]string{"node2": {"pvc-db"}}

			rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{
				Name:        "node2",
				Unreachable: tc.unreachable,
				LoseVolumes: tc.loseVolumes,
			}, nil)
			if err != nil {
				t.Fatalf("PlanChange: %v", err)
			}
			_, applyErr := rec.Apply(ctx, rmPlan, nil)
			if tc.wantErr {
				if applyErr == nil || !strings.Contains(applyErr.Error(), "pvc-db") || !strings.Contains(applyErr.Error(), "--lose-volumes") {
					t.Fatalf("Apply = %v, want local volume refusal mentioning pvc-db and --lose-volumes", applyErr)
				}
			} else if applyErr != nil {
				t.Fatalf("Apply = %v, want nil", applyErr)
			}
			if gotUninst := len(uninstalled) > 0; gotUninst != tc.wantUninst {
				t.Fatalf("host uninstalled = %v (%v), want %v", gotUninst, uninstalled, tc.wantUninst)
			}
		})
	}
}

func TestUnreachableWorkerUninstallFailureRemainsRetryableWithoutWedge(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newTestHarness(t)
	wKey := h.dialer.hosts["root@h2"]
	srv := &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}}
	var (
		uninstallAttempts int
		forceFlags        []bool
	)
	type forceCaptureServer struct {
		*fakeNodeServer
	}
	var failFirstUninstall = true
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
			return &uninstallTrackOrch{
				preflightOrch: &preflightOrch{Fake: h.orch},
				onUninstall: func(name string) {
					uninstallAttempts++
				},
			}, nil
		},
		Hosts:        h.dialer,
		HostKeys:     h.hostKeys,
		Operations:   h.ops,
		Secrets:      h.secrets,
		Registry:     h.reg,
		ConsoleProbe: h.probe,
		DNS:          h.dns,
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			return &strictUncordonedBeginServer{
				fakeNodeServer: srv,
				onBegin: func(force bool) {
					forceFlags = append(forceFlags, force)
				},
			}, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	h.bootstrapCP(t)
	addPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Apply(ctx, addPlan, nil); err != nil {
		t.Fatal(err)
	}
	srv.nodes["node2"] = cluster.ServerNodeInfo{
		Name:      "node2",
		Target:    "root@h2",
		HostKey:   strings.TrimSpace(string(ssh.MarshalAuthorizedKey(wKey))),
		Address:   "10.0.0.3",
		Status:    "active",
		Readiness: model.NodeNotReady,
	}

	if failFirstUninstall {
		h.orch.Fail("Uninstall", errors.New("ssh reset mid-uninstall"))
	}
	rmPlan1, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node2", Unreachable: true}, nil)
	if err != nil {
		t.Fatalf("PlanChange(1): %v", err)
	}
	if _, err := rec.Apply(ctx, rmPlan1, nil); err == nil {
		t.Fatal("first Apply unexpectedly succeeded despite Uninstall failure")
	}
	if srv.nodes["node2"].Status != "uninstalling" {
		t.Fatalf("node2 status after failed uninstall = %q, want uninstalling", srv.nodes["node2"].Status)
	}

	h.orch.Fail("Uninstall", nil)
	rmPlan2, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node2", Unreachable: true}, nil)
	if err != nil {
		t.Fatalf("PlanChange(2): %v", err)
	}
	if _, err := rec.Apply(ctx, rmPlan2, nil); err != nil {
		t.Fatalf("retry of node-remove --unreachable wedged: %v", err)
	}
	if uninstallAttempts != 2 {
		t.Fatalf("uninstallAttempts = %d, want 2", uninstallAttempts)
	}
	if !slices.Equal(forceFlags, []bool{true, true}) {
		t.Fatalf("BeginNodeUninstall force flags = %v, want [true true]", forceFlags)
	}
	if _, ok := srv.nodes["node2"]; ok {
		t.Fatal("node2 still present on server after retry succeeded")
	}
	_ = forceCaptureServer{}
}

type strictUncordonedBeginServer struct {
	*fakeNodeServer
	onBegin func(force bool)
}

func (s *strictUncordonedBeginServer) BeginNodeUninstall(ctx context.Context, name string, expectedRev int64, target, hostKey, privateAddr string, force, loseVolumes bool) (int64, string, error) {
	if s.onBegin != nil {
		s.onBegin(force)
	}
	if !force {
		return 0, "", errors.New("node is not drained: node is schedulable; drain it before uninstalling")
	}
	return s.fakeNodeServer.BeginNodeUninstall(ctx, name, expectedRev, target, hostKey, privateAddr, force, loseVolumes)
}
