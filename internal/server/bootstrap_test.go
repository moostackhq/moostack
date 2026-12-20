package server_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func genAuthorizedKey(t *testing.T) string {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	k, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(ssh.MarshalAuthorizedKey(k)))
}

func TestBootstrapClusterSeedsAuthoritativeStateAndSurfacesInClusterStatus(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		PublicAddress:  netip.MustParseAddr("203.0.113.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	svc := server.NewServiceWithBootID(orch, st, "boot-1")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)

	rawTok, _, err := authSvc.CreateAPIToken(ctx, "test", 0)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewTLSServer(srv)
	defer ts.Close()
	client, err := apiclient.NewDirect(ts.URL, rawTok, apiclient.CertFingerprint(ts.Certificate()))
	if err != nil {
		t.Fatal(err)
	}

	cpKey := genAuthorizedKey(t)
	if err := client.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Components: map[string]string{
			"server":       "v0.9.0",
			"zot":          "v2.1.15",
			"cert_manager": "v1.20.2",
		},
		ControlPlane: &server.BootstrapNode{
			Name:           "node1",
			Target:         "root@203.0.113.10",
			HostKey:        cpKey,
			PrivateAddress: "10.0.0.2",
			Interface:      "eth0",
			PublicAddress:  "203.0.113.10",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		},
	}); err != nil {
		t.Fatalf("BootstrapCluster = %v", err)
	}

	status, err := client.ClusterStatus(ctx)
	if err != nil {
		t.Fatalf("ClusterStatus = %v", err)
	}
	if status.ClusterState == nil {
		t.Fatal("ClusterStatus.ClusterState = nil, want seeded record")
	}
	if status.ClusterState.Ref != "prod" {
		t.Errorf("ClusterState.Ref = %q, want prod", status.ClusterState.Ref)
	}
	if status.ClusterState.Engine != (store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"}) {
		t.Errorf("ClusterState.Engine = %+v, want k3s v1.37.2+k3s1", status.ClusterState.Engine)
	}
	if status.ClusterState.Components["zot"] != "v2.1.15" ||
		status.ClusterState.Components["cert_manager"] != "v1.20.2" ||
		status.ClusterState.Components["server"] != "v0.9.0" {
		t.Errorf("ClusterState.Components = %+v, want server/zot/cert_manager versions", status.ClusterState.Components)
	}
	if len(status.NodeRecords) != 1 {
		t.Fatalf("len(NodeRecords) = %d, want 1", len(status.NodeRecords))
	}
	cp := status.NodeRecords[0]
	if cp.Name != "node1" || !cp.ControlPlane || cp.Target != "root@203.0.113.10" || cp.HostKey != cpKey || cp.PrivateAddress != "10.0.0.2" || cp.PublicAddress != "203.0.113.10" || cp.Interface != "eth0" {
		t.Errorf("NodeRecords[0] = %+v, want seeded CP node", cp)
	}

	if err := client.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Components: map[string]string{
			"server": "v0.10.0",
		},
	}); err != nil {
		t.Fatalf("BootstrapCluster(server upgrade) = %v", err)
	}
	afterUpgrade, err := client.ClusterStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if afterUpgrade.ClusterState.Components["server"] != "v0.10.0" || afterUpgrade.ClusterState.Components["zot"] != "v2.1.15" {
		t.Fatalf("after server upgrade components = %+v", afterUpgrade.ClusterState.Components)
	}

	if err := client.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: "k3s", Version: "v1.30.0+k3s1"},
	}); err == nil {
		t.Fatal("BootstrapCluster(changed engine version) = nil, want immutable error")
	}

	body, _ := json.Marshal(server.BootstrapClusterRequest{Ref: "prod"})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/cluster/bootstrap", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /api/v1/cluster/bootstrap = %d, want 401", rec.Code)
	}
}

func TestClusterStateSnapshotAuthRoundTripAndRedacts500(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatal(err)
	}
	orch := &orchestratortest.Fake{}
	_ = orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		PublicAddress:  netip.MustParseAddr("203.0.113.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {})
	svc := server.NewServiceWithBootID(orch, st, "boot-snap")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)

	rawTok, _, err := authSvc.CreateAPIToken(ctx, "cli", 0)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewTLSServer(srv)
	defer ts.Close()
	client, err := apiclient.NewDirect(ts.URL, rawTok, apiclient.CertFingerprint(ts.Certificate()))
	if err != nil {
		t.Fatal(err)
	}

	unauthReq := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/state", nil)
	unauthRec := httptest.NewRecorder()
	srv.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /api/v1/cluster/state = %d, want 401", unauthRec.Code)
	}

	emptySnap, err := client.ClusterStateSnapshot(ctx)
	if err != nil {
		t.Fatalf("ClusterStateSnapshot(empty) = %v", err)
	}
	if emptySnap.ClusterState != nil || len(emptySnap.NodeRecords) != 0 {
		t.Fatalf("empty snapshot = %+v, want nil/empty", emptySnap)
	}

	cpKey := genAuthorizedKey(t)
	if err := client.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:        "prod",
		Engine:     store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Components: map[string]string{"server": "v0.9.0", "zot": "v2.1.15"},
		ControlPlane: &server.BootstrapNode{
			Name:           "node1",
			Target:         "root@203.0.113.10",
			HostKey:        cpKey,
			PrivateAddress: "10.0.0.2",
			Interface:      "eth0",
			PublicAddress:  "203.0.113.10",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		},
	}); err != nil {
		t.Fatalf("BootstrapCluster: %v", err)
	}

	seededSnap, err := client.ClusterStateSnapshot(ctx)
	if err != nil {
		t.Fatalf("ClusterStateSnapshot(seeded) = %v", err)
	}
	if seededSnap.ClusterState == nil || seededSnap.ClusterState.Ref != "prod" || len(seededSnap.NodeRecords) != 1 || seededSnap.NodeRecords[0].HostKey != cpKey {
		t.Fatalf("seeded snapshot = %+v", seededSnap)
	}

	_ = st.Close()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/state", nil)
	req.Header.Set("Authorization", "Bearer "+rawTok)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("closed DB GET /api/v1/cluster/state = %d, want 500 or 401", rec.Code)
		}
	}

	authSvc2 := auth.New(mustOpenSQLite(t))
	tok2, _, err := authSvc2.CreateAPIToken(ctx, "cli2", 0)
	if err != nil {
		t.Fatal(err)
	}
	srvSplit := server.New(svc, authSvc2)
	req2 := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/state", nil)
	req2.Header.Set("Authorization", "Bearer "+tok2)
	rec2 := httptest.NewRecorder()
	srvSplit.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusInternalServerError {
		t.Fatalf("closed store GET /api/v1/cluster/state = %d, want 500", rec2.Code)
	}
	body := rec2.Body.String()
	if strings.Contains(strings.ToLower(body), "sql") || strings.Contains(strings.ToLower(body), "database") || strings.Contains(strings.ToLower(body), "closed") {
		t.Fatalf("GET /api/v1/cluster/state leaked internal error on 500: %s", body)
	}
	if !strings.Contains(body, "could not read cluster state") {
		t.Fatalf("GET /api/v1/cluster/state 500 body = %s, want redacted message", body)
	}

	status, err := svc.ClusterStatus(ctx)
	if err != nil {
		t.Fatalf("ClusterStatus with failed store = %v, want graceful degradation", err)
	}
	if len(status.Nodes) != 1 || status.ClusterState != nil {
		t.Fatalf("degraded ClusterStatus = %+v", status)
	}
}

func mustOpenSQLite(t *testing.T) store.Store {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "auth.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestBootstrapClusterValidationRefuseFirstAndCPIntegrity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := mustOpenSQLite(t)
	orch := &orchestratortest.Fake{}
	svc := server.NewServiceWithBootID(orch, st, "boot-val")
	cpKey := genAuthorizedKey(t)

	if err := svc.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:        "prod",
		Engine:     store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Components: map[string]string{"server": "v0.9.0", "zot": "v2.1.15", "cert_manager": "v1.17.2"},
		ControlPlane: &server.BootstrapNode{
			Name:           "node1",
			Target:         "root@203.0.113.10",
			HostKey:        cpKey,
			PrivateAddress: "10.0.0.2",
			Interface:      "eth0",
			PublicAddress:  "203.0.113.10",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		},
	}); err != nil {
		t.Fatalf("initial BootstrapCluster: %v", err)
	}
	if err := st.UpsertNode(ctx, store.NodeRecord{
		Name:           "node2",
		ControlPlane:   false,
		PrivateAddress: "10.0.0.3",
		Status:         store.NodeStatusActive,
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	invalidCases := []struct {
		name string
		req  server.BootstrapClusterRequest
	}{
		{"mismatched ref with bad engine", server.BootstrapClusterRequest{Ref: "hijacked", Engine: store.EngineSpec{Type: "k3s", Version: "v1.30.0+k3s1"}}},
		{"mismatched ref alone", server.BootstrapClusterRequest{Ref: "other-cluster"}},
		{"immutable zot", server.BootstrapClusterRequest{Ref: "prod", Components: map[string]string{"zot": "v9.9.9"}}},
		{"immutable cert_manager", server.BootstrapClusterRequest{Ref: "prod", Components: map[string]string{"cert_manager": "v9.9.9"}}},
		{"non-oci server tag", server.BootstrapClusterRequest{Ref: "prod", Components: map[string]string{"server": "v1.0.0+illegal"}}},
		{"edge control char server tag", server.BootstrapClusterRequest{Ref: "prod", Components: map[string]string{"server": "edge-bad\ninjected"}}},
		{"metrics_server while feature off", server.BootstrapClusterRequest{Ref: "prod", Components: map[string]string{"metrics_server": "v0.7.0"}}},
		{"promote worker to CP", server.BootstrapClusterRequest{Ref: "prod", ControlPlane: &server.BootstrapNode{Name: "node2", PrivateAddress: "10.0.0.3"}}},
		{"second CP node", server.BootstrapClusterRequest{Ref: "prod", ControlPlane: &server.BootstrapNode{Name: "node9", PrivateAddress: "10.0.0.9"}}},
		{"public IP as private_address", server.BootstrapClusterRequest{Ref: "prod", ControlPlane: &server.BootstrapNode{Name: "node1", PrivateAddress: "8.8.8.8"}}},
		{"private IP as public_address", server.BootstrapClusterRequest{Ref: "prod", ControlPlane: &server.BootstrapNode{Name: "node1", PrivateAddress: "10.0.0.2", PublicAddress: "10.0.0.5"}}},
		{"shell metachars in interface", server.BootstrapClusterRequest{Ref: "prod", ControlPlane: &server.BootstrapNode{Name: "node1", PrivateAddress: "10.0.0.2", Interface: "eth0; rm -rf /"}}},
		{"unsupported arch", server.BootstrapClusterRequest{Ref: "prod", ControlPlane: &server.BootstrapNode{Name: "node1", PrivateAddress: "10.0.0.2", Architecture: "amd64\ninjected"}}},
		{"target without host_key", server.BootstrapClusterRequest{Ref: "prod", ControlPlane: &server.BootstrapNode{Name: "node1", PrivateAddress: "10.0.0.2", Target: "root@1.2.3.4"}}},
		{"host_key without target", server.BootstrapClusterRequest{Ref: "prod", ControlPlane: &server.BootstrapNode{Name: "node1", PrivateAddress: "10.0.0.2", HostKey: cpKey}}},
	}
	for _, tc := range invalidCases {
		if err := svc.BootstrapCluster(ctx, tc.req); err == nil {
			t.Errorf("BootstrapCluster(%s) = nil, want error", tc.name)
		}
	}

	meta, err := st.ListClusterMeta(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range meta {
		if m.Key == "cluster_ref" && m.Value != "prod" {
			t.Fatalf("refused BootstrapCluster mutated cluster_meta.cluster_ref to %q", m.Value)
		}
	}
	nodes, err := st.ListNodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cpCount := 0
	for _, n := range nodes {
		if n.ControlPlane {
			cpCount++
		}
	}
	if cpCount != 1 {
		t.Fatalf("control plane count = %d, want 1", cpCount)
	}

	if err := svc.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:          "prod",
		ControlPlane: &server.BootstrapNode{Name: "node1", PrivateAddress: "10.0.0.2"},
	}); err != nil {
		t.Fatalf("BootstrapCluster(preserve CP credentials) = %v", err)
	}
	cpNode, err := st.GetNode(ctx, "node1")
	if err != nil {
		t.Fatal(err)
	}
	if cpNode.Target != "root@203.0.113.10" || cpNode.HostKey != cpKey {
		t.Fatalf("CP SSH credentials wiped: target=%q hostKey=%q", cpNode.Target, cpNode.HostKey)
	}
}

func TestBootstrapClusterAndNodeLifecycleRespectOperationLockAndShutdown(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := mustOpenSQLite(t)
	orch := &orchestratortest.Fake{}
	_ = orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		PublicAddress:  netip.MustParseAddr("203.0.113.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {})
	svc := server.NewServiceWithBootID(orch, st, "boot-lock")
	cpKey := genAuthorizedKey(t)

	op, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:       "op-hold",
		Kind:     "test.hold",
		BootID:   "boot-other",
		Now:      time.Now().UTC(),
		LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := svc.BootstrapCluster(ctx, server.BootstrapClusterRequest{Ref: "prod"}); !errors.Is(err, store.ErrLockHeld) {
		t.Fatalf("BootstrapCluster under lock = %v, want ErrLockHeld", err)
	}
	if err := svc.SyncNodeSSH(ctx, "node1", server.SyncNodeSSHRequest{Target: "root@h1", HostKey: cpKey}); !errors.Is(err, store.ErrLockHeld) {
		t.Fatalf("SyncNodeSSH under lock = %v, want ErrLockHeld", err)
	}
	if _, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "node2"}); !errors.Is(err, store.ErrLockHeld) {
		t.Fatalf("CreateJoinToken under lock = %v, want ErrLockHeld", err)
	}

	if err := st.FinishOperation(ctx, op.Operation.ID, "boot-other", store.OpSucceeded, "", nil, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	if err := svc.BootstrapCluster(ctx, server.BootstrapClusterRequest{CheckLockOnly: true}); err != nil {
		t.Fatalf("BootstrapCluster(CheckLockOnly) = %v", err)
	}
	if _, err := st.GetClusterState(ctx); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("CheckLockOnly unexpectedly created cluster_state: %v", err)
	}

	svc.Shutdown(ctx)
	if err := svc.BootstrapCluster(ctx, server.BootstrapClusterRequest{Ref: "prod"}); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("BootstrapCluster after Shutdown = %v, want ErrManagerClosed", err)
	}
}

func FuzzBootstrapCluster(f *testing.F) {
	f.Add("prod", "k3s", "v1.37.2+k3s1", "v0.9.0", "node1", "10.0.0.2", "eth0", "amd64")
	f.Add("bad\nref", "other", "bad+ver", "edge-\n1", "../bad", "8.8.8.8", "eth0;id", "mips")
	f.Fuzz(func(t *testing.T, ref, engType, engVer, srvVer, name, priv, iface, arch string) {
		ctx := t.Context()
		st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "fuzz.db"))
		if err != nil {
			return
		}
		defer st.Close()
		svc := server.NewServiceWithBootID(&orchestratortest.Fake{}, st, "boot-fuzz")
		_ = svc.BootstrapCluster(ctx, server.BootstrapClusterRequest{
			Ref:        ref,
			Engine:     store.EngineSpec{Type: engType, Version: engVer},
			Components: map[string]string{"server": srvVer},
			ControlPlane: &server.BootstrapNode{
				Name:           name,
				PrivateAddress: priv,
				Interface:      iface,
				Architecture:   arch,
			},
		})
	})
}
