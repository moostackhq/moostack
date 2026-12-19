package cluster_test

import (
	"net/netip"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
)

func TestOptionalTargetDriftAndUIEnrolledWorker(t *testing.T) {
	t.Parallel()
	defs := defaults.Load()
	cpKey := genTestKey(t)

	desired := clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: defs.Engine.Type, Version: defs.Engine.Version},
		Components: clusterdir.Components{
			Server:      defs.Components.Server,
			Zot:         defs.Components.Zot,
			CertManager: defs.Components.CertManager,
		},
		Nodes: map[string]clusterdir.DeclaredNode{
			"node1": {ControlPlane: true},
		},
	}
	state := clusterdir.State{
		Engine:     desired.Engine,
		Components: desired.Components,
		Nodes: []clusterdir.Node{{
			Name:           "node1",
			Target:         "root@h1",
			ControlPlane:   true,
			HostKey:        cpKey,
			PrivateAddress: netip.MustParseAddr("10.0.0.2"),
			Architecture:   "amd64",
		}},
	}
	liveNodes := []model.NodeState{{
		Name:         "node1",
		ControlPlane: true,
		Address:      "10.0.0.2",
		Architecture: "amd64",
		Version:      defs.Engine.Version,
		Readiness:    model.NodeReady,
	}}

	drift := cluster.DetectDrift(cluster.DriftInput{
		Desired:   desired,
		State:     state,
		HasState:  true,
		Live:      model.ClusterState{Console: model.ComponentState{Version: defs.Components.Server}},
		LiveNodes: liveNodes,
		HasLive:   true,
	})
	for _, it := range drift.Items {
		if it.Kind == cluster.DriftNodeTargetChanged {
			t.Fatalf("unexpected DriftNodeTargetChanged when declared target is omitted: %+v", it)
		}
	}

	h := newTestHarness(t)
	h.bootstrapCP(t)

	d, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	d.Cluster.Nodes["ui-worker-1"] = clusterdir.DeclaredNode{ControlPlane: false}
	d.Cluster.Components.Server = "v9.9.9"
	raw, err := clusterdir.MarshalCluster(d.Cluster)
	if err != nil {
		t.Fatalf("MarshalCluster: %v", err)
	}
	if err := clusterdir.WriteFile(filepath.Join(h.dir, clusterdir.FileName), raw); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	if _, err := h.rec.Plan(t.Context(), h.dir, nil); err == nil || !strings.Contains(err.Error(), "target is required") {
		t.Fatalf("unprovisioned node without target err = %v, want missing target error", err)
	}

	if err := h.orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "ui-worker-1",
		ControlPlane:   false,
		PrivateAddress: netip.MustParseAddr("10.0.0.9"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("AddNode ui-worker-1: %v", err)
	}
	plan, err := h.rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan with live UI-enrolled worker failed: %v", err)
	}
	if len(plan.AddWorkers) != 0 {
		t.Fatalf("expected live UI-enrolled worker not to be planned for SSH add, got %+v", plan.AddWorkers)
	}
	if plan.Console == nil {
		t.Fatalf("expected components.server update to be planned, got %+v", plan)
	}
}
