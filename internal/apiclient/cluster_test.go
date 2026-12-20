package apiclient_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
)

func TestClusterPlanApplyAndExportClient(t *testing.T) {
	cl := &stubCluster{
		nodes: []model.NodeState{
			{Name: "cp-1", ControlPlane: true, Readiness: model.NodeReady, PublicAddress: "198.51.100.10"},
			{Name: "worker-1", Readiness: model.NodeReady},
		},
		state: model.ClusterState{Domain: "old.example.com"},
		caps:  orchestrator.Capabilities{MetricsServer: true},
	}

	ts, authSvc, pin := startTLSServer(t, cl)
	ctx := t.Context()

	loginClient, err := apiclient.NewDirect(ts.URL, "", pin)
	if err != nil {
		t.Fatalf("NewDirect: %v", err)
	}
	loginResp, err := loginClient.Login(ctx, server.LoginRequest{
		BootstrapToken: authSvc.IssueLoginToken(),
		Password:       "very-secure-test-password",
		TokenName:      "workstation",
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}

	client, err := apiclient.NewDirect(ts.URL, loginResp.Token, pin)
	if err != nil {
		t.Fatalf("NewDirect(token): %v", err)
	}

	spec := server.ClusterDesiredSpec{
		Ref:    "prod",
		Domain: "apps.example.com",
		ACME:   model.ACMEConfig{Email: "ops@example.com"},
		Features: model.ClusterFeatures{
			MetricsServer: true,
		},
	}

	plan, err := client.PlanCluster(ctx, server.ClusterPlanRequest{Spec: spec})
	if err != nil {
		t.Fatalf("PlanCluster: %v", err)
	}
	if plan.Empty {
		t.Fatalf("expected non-empty plan, got %+v", plan)
	}

	op, replayed, err := client.ApplyCluster(ctx, server.ClusterApplyRequest{
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan.ClusterRevision,
		IdempotencyKey:          "apiclient-cluster-apply-1",
		Spec:                    spec,
	})
	if err != nil {
		t.Fatalf("ApplyCluster: %v", err)
	}
	if replayed {
		t.Fatalf("expected replayed=false on first apply")
	}
	op2, replayed2, err := client.ApplyCluster(ctx, server.ClusterApplyRequest{
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan.ClusterRevision,
		IdempotencyKey:          "apiclient-cluster-apply-1",
		Spec:                    spec,
	})
	if err != nil || !replayed2 || op2.ID != op.ID {
		t.Fatalf("idempotent replay = (%+v, replayed=%v, err=%v), want same op %s replayed=true", op2, replayed2, err, op.ID)
	}
	if err := client.StreamOperationEvents(ctx, op.ID, 0, func(ev store.OperationEvent) error {
		if ev.Type == "error" || ev.Type == "interrupted" {
			t.Fatalf("unexpected operation failure event: %s", ev.PayloadJSON)
		}
		return nil
	}); err != nil {
		t.Fatalf("StreamOperationEvents: %v", err)
	}

	_, _, err = client.ApplyCluster(ctx, server.ClusterApplyRequest{
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan.ClusterRevision,
		IdempotencyKey:          "apiclient-cluster-apply-stale",
		Spec: server.ClusterDesiredSpec{
			Domain: "other.example.com",
		},
	})
	var apiErr *apiclient.StatusError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
		t.Fatalf("stale revision error = %v, want 409 StatusError", err)
	}

	raw, err := client.ExportCluster(ctx)
	if err != nil {
		t.Fatalf("ExportCluster: %v", err)
	}
	exported, err := clusterdir.ParseCluster(raw)
	if err != nil {
		t.Fatalf("ParseCluster(exported): %v\n%s", err, raw)
	}
	if exported.Domain != "apps.example.com" || exported.ACME.Email != "ops@example.com" {
		t.Fatalf("exported cluster = %+v", exported)
	}
	if !exported.Features.MetricsServer {
		t.Fatalf("expected metrics_server=true in exported cluster")
	}
	if !strings.Contains(string(raw), "worker-1") {
		t.Fatalf("expected worker-1 in exported YAML:\n%s", raw)
	}
}

func TestExportClusterEnforcesSizeLimitAndCancelCause(t *testing.T) {
	oversized := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte("a"), 4*1024*1024+16))
	}))
	defer oversized.Close()

	pin := apiclient.CertFingerprint(oversized.Certificate())
	client, err := apiclient.NewDirect(oversized.URL, "tok", pin)
	if err != nil {
		t.Fatalf("NewDirect: %v", err)
	}
	if _, err := client.ExportCluster(t.Context()); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized ExportCluster err = %v, want size limit error", err)
	}

	ctx, cancel := context.WithCancelCause(t.Context())
	wantCause := errors.New("export canceled by caller")
	stall := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("version: \"1.0\"\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		cancel(wantCause)
		<-r.Context().Done()
	}))
	defer stall.Close()

	stallClient, err := apiclient.NewDirect(stall.URL, "tok", apiclient.CertFingerprint(stall.Certificate()))
	if err != nil {
		t.Fatalf("NewDirect(stall): %v", err)
	}
	if _, err := stallClient.ExportCluster(ctx); !errors.Is(err, wantCause) {
		t.Fatalf("canceled ExportCluster err = %v, want %v", err, wantCause)
	}
}

func TestBootstrapClusterAndClusterStateSnapshotClient(t *testing.T) {
	cl := &stubCluster{
		nodes: []model.NodeState{
			{Name: "cp-1", ControlPlane: true, Readiness: model.NodeReady, Address: "10.0.0.2", PublicAddress: "198.51.100.10"},
		},
	}
	ts, authSvc, pin := startTLSServer(t, cl)
	ctx := t.Context()

	loginClient, err := apiclient.NewDirect(ts.URL, "", pin)
	if err != nil {
		t.Fatalf("NewDirect: %v", err)
	}
	loginResp, err := loginClient.Login(ctx, server.LoginRequest{
		BootstrapToken: authSvc.IssueLoginToken(),
		Password:       "very-secure-test-password",
		TokenName:      "workstation",
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	client, err := apiclient.NewDirect(ts.URL, loginResp.Token, pin)
	if err != nil {
		t.Fatalf("NewDirect(token): %v", err)
	}

	emptySnap, err := client.ClusterStateSnapshot(ctx)
	if err != nil {
		t.Fatalf("ClusterStateSnapshot(empty): %v", err)
	}
	if emptySnap.ClusterState != nil || len(emptySnap.NodeRecords) != 0 {
		t.Fatalf("empty snapshot = %+v", emptySnap)
	}

	if err := client.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:        "prod",
		Engine:     store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Components: map[string]string{"server": "v0.9.0", "zot": "v2.1.15"},
		ControlPlane: &server.BootstrapNode{
			Name:           "cp-1",
			PrivateAddress: "10.0.0.2",
			PublicAddress:  "198.51.100.10",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		},
	}); err != nil {
		t.Fatalf("BootstrapCluster: %v", err)
	}

	snap, err := client.ClusterStateSnapshot(ctx)
	if err != nil {
		t.Fatalf("ClusterStateSnapshot(seeded): %v", err)
	}
	if snap.ClusterState == nil || snap.ClusterState.Ref != "prod" || len(snap.NodeRecords) != 1 {
		t.Fatalf("seeded snapshot = %+v", snap)
	}

	err = client.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: "k3s", Version: "v1.30.0+k3s1"},
	})
	var apiErr *apiclient.StatusError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("BootstrapCluster(bad engine) = %v, want 400 StatusError", err)
	}

	unauthClient, err := apiclient.NewDirect(ts.URL, "invalid-token", pin)
	if err != nil {
		t.Fatal(err)
	}
	_, err = unauthClient.ClusterStateSnapshot(ctx)
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated ClusterStateSnapshot = %v, want 401 StatusError", err)
	}
}
