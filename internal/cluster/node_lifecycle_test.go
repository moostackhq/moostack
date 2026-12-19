package cluster_test

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type fakeNodeServer struct {
	mu               sync.Mutex
	calls            []string
	rev              int64
	nodes            map[string]cluster.ServerNodeInfo
	overviewErr      error
	overviewErrAfter int
	overviewCalls    int
	failComplete     error
	failJoinErr      error
	drainErr         error
	removeErr        error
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
	return nil
}

func (f *fakeNodeServer) CompleteNodeJoin(_ context.Context, id, _ string, _ func(orchestrator.Progress)) error {
	f.record("CompleteNodeJoin " + id)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failComplete != nil {
		return f.failComplete
	}
	f.rev++
	return nil
}

func (f *fakeNodeServer) FailNodeJoin(ctx context.Context, id, _, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.record("FailNodeJoin " + id)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.failJoinErr
}

func (f *fakeNodeServer) DrainNode(_ context.Context, name string, _ int64, _ bool, onProgress func(orchestrator.Progress)) error {
	f.record("DrainNode " + name)
	if onProgress != nil {
		onProgress(orchestrator.Progress{Step: orchestrator.Draining})
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.drainErr != nil {
		return f.drainErr
	}
	f.rev++
	if n, ok := f.nodes[name]; ok {
		n.Status = "pending-uninstall"
		f.nodes[name] = n
	}
	return nil
}

func (f *fakeNodeServer) RemoveNode(_ context.Context, name string, _ int64, force, uninstalled, _ bool, onProgress func(orchestrator.Progress)) error {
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
		Operations:   h.ops,
		Secrets:      h.secrets,
		Registry:     h.reg,
		ConsoleProbe: h.probe,
		DNS:          h.dns,
		Build: cluster.BuildConfig{
			Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true},
		},
		NodeServer: func(context.Context, cluster.Host, clusterdir.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			return srv, func() {}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	h.bootstrapCP(t)
	if !slices.Contains(srv.snapshotCalls(), "SyncNodeSSH node1") {
		t.Fatalf("expected SyncNodeSSH node1 during CP bootstrap, got %v", srv.snapshotCalls())
	}
	srv.calls = nil

	// 1. Add worker via NodeAdd -> must call CreateJoinToken -> PrepareNodeJoin -> JoinNode -> CompleteNodeJoin.
	plan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeAdd): %v", err)
	}
	if _, err := rec.Apply(ctx, plan, nil); err != nil {
		t.Fatalf("Apply(NodeAdd): %v", err)
	}
	wantAdd := []string{"CreateJoinToken node2", "PrepareNodeJoin jt1 node2", "CompleteNodeJoin jt1"}
	if got := srv.snapshotCalls(); !slices.Equal(got, wantAdd) {
		t.Fatalf("server calls during NodeAdd = %v, want %v", got, wantAdd)
	}
	// Seed SQLite record for worker2 as server would.
	srv.nodes["node2"] = cluster.ServerNodeInfo{
		Name: "node2", Target: "root@h2", HostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(wKey))),
		Status: "active", Readiness: model.NodeReady,
	}

	// 2. Remove worker via NodeRemove -> DrainNode -> local SSH Uninstall -> RemoveNode(uninstalled=true).
	srv.calls = nil
	rmPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeRemove{Name: "node2"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeRemove): %v", err)
	}
	if _, err := rec.Apply(ctx, rmPlan, nil); err != nil {
		t.Fatalf("Apply(NodeRemove): %v", err)
	}
	wantRm := []string{"DrainNode node2", "RemoveNode node2 uninstalled"}
	if got := srv.snapshotCalls(); !slices.Equal(got, wantRm) {
		t.Fatalf("server calls during NodeRemove = %v, want %v", got, wantRm)
	}

	// 3. Failed CompleteNodeJoin triggers FailNodeJoin rollback.
	srv.calls = nil
	srv.failComplete = errors.New("node never became Ready")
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

	// 4. CompleteNodeJoin drops AFTER server finalized the node -> succeeds without uninstalling worker.
	_ = h.orch.DeleteNode(ctx, "node2", nil)
	srv.calls = nil
	srv.failComplete = errors.New("connection reset by peer")
	dropPlan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h2", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, nil)
	if err != nil {
		t.Fatalf("PlanChange(post-finalize drop): %v", err)
	}
	dropName := dropPlan.AddWorkers[0].Node.Name
	srv.nodes[dropName] = cluster.ServerNodeInfo{
		Name: dropName, Managed: true, Status: "active", Readiness: model.NodeReady,
	}
	if _, err := rec.Apply(ctx, dropPlan, nil); err != nil {
		t.Fatalf("Apply after post-finalization SSE drop = %v, want nil", err)
	}
	if slices.Contains(srv.snapshotCalls(), "FailNodeJoin jt1") {
		t.Fatalf("must not call FailNodeJoin when server already finalized %s", dropName)
	}

	// 5. Post-drain NodesOverview refresh failure aborts before SSH uninstall.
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

	// 6. SQLite-pinned SSH target with corrupt HostKey fails closed.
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
