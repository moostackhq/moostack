package cluster_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/store"
)

func genStateTestKey(t *testing.T) ssh.PublicKey {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	k, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestStateFromServerZeroCPPinAndCorruptHostKey(t *testing.T) {
	t.Parallel()
	cpKey := genStateTestKey(t)

	st, ok := cluster.StateFromServer(nil, nil, nil, model.ClusterState{}, &hostkeys.ControlPlanePin{})
	if ok || len(st.Nodes) != 0 {
		t.Fatalf("StateFromServer(zero cpPin) = (%+v, %t), want empty/false", st, ok)
	}

	st, ok = cluster.StateFromServer(
		&store.ClusterRecord{
			Ref:        "prod",
			Engine:     store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
			Components: map[string]string{"server": "v0.9.0", "zot": "v2.1.15"},
		},
		[]store.NodeRecord{
			{Name: "node1", ControlPlane: true, Target: "root@h1", HostKey: hostkeys.MarshalPublicKey(cpKey), PrivateAddress: "10.0.0.2"},
			{Name: "node2", ControlPlane: false, Target: "root@h2", HostKey: "corrupt-key-data", PrivateAddress: "10.0.0.3"},
		},
		nil,
		model.ClusterState{},
		&hostkeys.ControlPlanePin{},
	)
	if !ok || len(st.Nodes) != 2 {
		t.Fatalf("StateFromServer = (%+v, %t), want 2 nodes", st, ok)
	}
	for _, n := range st.Nodes {
		if n.Name == "" {
			t.Fatalf("StateFromServer injected phantom empty node: %+v", st.Nodes)
		}
		if n.Name == "node2" && (n.HostKey != nil || n.HostKeyError == nil) {
			t.Fatalf("node2 corrupt host key = (key=%v, err=%v), want nil key and non-nil HostKeyError", n.HostKey, n.HostKeyError)
		}
	}

	pin := cluster.PinFromState("prod", st.Nodes[0], st.Nodes)
	if pin.NodeName != "node1" || len(pin.Nodes) != 0 {
		t.Fatalf("PinFromState unexpectedly cached corrupt worker key: %+v", pin)
	}
}

func TestWorkerTargetUpdateRefusesMissingOrCorruptHostKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	for _, tc := range []struct {
		name    string
		nodeRec store.NodeRecord
		wantSub string
	}{
		{
			name:    "targetless UI worker given target",
			nodeRec: store.NodeRecord{Name: "node2", PrivateAddress: "10.0.0.3"},
			wantSub: "no pinned SSH host key",
		},
		{
			name:    "corrupt SQLite worker host key",
			nodeRec: store.NodeRecord{Name: "node2", Target: "root@h2", HostKey: "corrupt-key", PrivateAddress: "10.0.0.3"},
			wantSub: "invalid SSH host key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			if err := h.orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
				Name:           "node2",
				PrivateAddress: netip.MustParseAddr("10.0.0.3"),
				Architecture:   "amd64",
				MemoryMiB:      2048,
			}, func(orchestrator.Progress) {}); err != nil {
				t.Fatal(err)
			}

			d, err := clusterdir.Open(h.dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "ops@h2-new"}); err != nil {
				t.Fatal(err)
			}
			cpKey := h.dialer.hosts["root@h1"]
			st, ok := cluster.StateFromServer(
				&store.ClusterRecord{Ref: "prod", Engine: store.EngineSpec{Type: "k3s", Version: d.Cluster.Engine.Version}},
				[]store.NodeRecord{
					{Name: "node1", ControlPlane: true, Target: "root@h1", HostKey: hostkeys.MarshalPublicKey(cpKey), PrivateAddress: "10.0.0.2"},
					tc.nodeRec,
				},
				nil,
				model.ClusterState{},
				nil,
			)
			if !ok {
				t.Fatal("StateFromServer = false")
			}
			srv.state = st
			srv.hasState = true
			if _, err := rec.Plan(ctx, h.dir, nil); err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("Plan(%s) = %v, want %q", tc.name, err, tc.wantSub)
			}
		})
	}
}

func TestApplyPropagatesClusterSnapshotErrorAndScopesConfigStages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("ClusterSnapshot error fails closed during Apply", func(t *testing.T) {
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

		raw, err := os.ReadFile(filepath.Join(h.dir, "cluster.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), append(raw, []byte("\nfeatures:\n  metrics_server: true\n")...), 0o644); err != nil {
			t.Fatal(err)
		}
		plan, err := rec.Plan(ctx, h.dir, nil)
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		srv.snapErr = errors.New("sqlite busy")
		if _, err := rec.Apply(ctx, plan, nil); err == nil || !strings.Contains(err.Error(), "sqlite busy") {
			t.Fatalf("Apply with ClusterSnapshot error = %v, want sqlite busy", err)
		}
	})

	t.Run("node-add shortcut omits unplanned domain while private-only ACME persists on cluster apply", func(t *testing.T) {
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
		d, err := clusterdir.Open(h.dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain("unplanned.example.com"); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(h.dir, "cluster.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), append(raw, []byte("\nfeatures:\n  metrics_server: true\n")...), 0o644); err != nil {
			t.Fatal(err)
		}
		plan, err := rec.PlanChange(ctx, h.dir, cluster.NodeAdd{Target: "root@h1"}, nil)
		if err != nil {
			t.Fatalf("PlanChange(node-add CP): %v", err)
		}
		if _, err := rec.Apply(ctx, plan, nil); err != nil {
			t.Fatalf("Apply(node-add CP): %v", err)
		}
		if slices.Contains(srv.snapshotCalls(), "ApplyClusterConfig") {
			t.Fatalf("node-add shortcut unexpectedly called ApplyClusterConfig: %v", srv.snapshotCalls())
		}
		if srv.applySpec.Domain != "" {
			t.Fatalf("node-add shortcut sent unplanned Domain %q to ApplyClusterConfig", srv.applySpec.Domain)
		}
	})
}
