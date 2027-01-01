package server_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func testBlockProviderSpec() model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      "block",
		BuiltIn:   false,
		Versioned: true,
		ProviderOptions: []model.StorageOptionSpec{
			{Name: "endpoint", Kind: model.StorageOptionURL},
		},
		BackendOptions: []model.StorageOptionSpec{
			{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
		},
		Credentials: []model.StorageCredentialSpec{
			{Name: "token", DefaultSecretKey: "BLOCK_TOKEN", Required: true, Prompt: "Block API token"},
		},
	}
}

func newClusterTestServer(t testing.TB) (*orchestratortest.Fake, *sqlite.Store, *httptest.Server, string) {
	t.Helper()
	defs := defaults.Load()
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer: true,
			StorageProviders: []model.StorageProviderSpec{
				{Name: "local", BuiltIn: true},
				testBlockProviderSpec(),
			},
		},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "node2",
		ControlPlane:   false,
		PrivateAddress: netip.MustParseAddr("10.0.0.11"),
		Architecture:   "arm64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.RunConsole(t.Context(), model.ConsoleSpec{
		Version: defs.Components.Server,
		Image:   "ghcr.io/moostackhq/server:" + defs.Components.Server,
	}, []netip.Addr{netip.MustParseAddr("10.0.0.10")}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "cluster.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	now := time.Now().UTC()
	if _, err := st.PutClusterState(t.Context(), store.ClusterRecord{
		Ref: "prod",
		Engine: store.EngineSpec{
			Type:    defs.Engine.Type,
			Version: defs.Engine.Version,
		},
		Components: map[string]string{
			"server":       defs.Components.Server,
			"zot":          defs.Components.Zot,
			"cert_manager": defs.Components.CertManager,
		},
		UpdatedAt: now,
	}, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "node1",
		ControlPlane:   true,
		Target:         "root@h1",
		PrivateAddress: "10.0.0.10",
		PublicAddress:  "192.0.2.10",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "node2",
		ControlPlane:   false,
		Target:         "",
		PrivateAddress: "10.0.0.11",
		Architecture:   "arm64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}

	svc := server.NewServiceWithOptions(orch, st, "boot-cluster-test")
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(t.Context(), "test-cli", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})
	return orch, st, ts, tok
}

func apiJSON(t *testing.T, ts *httptest.Server, tok, method, path string, body any, dst any) int {
	t.Helper()
	resp := doAPIJSON(t, ts, tok, method, path, body)
	defer resp.Body.Close()
	if dst != nil {
		if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
			t.Fatalf("decode %s %s (status %d): %v", method, path, resp.StatusCode, err)
		}
	}
	return resp.StatusCode
}

func collectSSEEvents(t *testing.T, ts *httptest.Server, tok, opID string) []store.OperationEvent {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/api/v1/operations/"+opID+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}
	var (
		out      []store.OperationEvent
		evType   string
		dataLine []string
	)
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			if evType != "" || len(dataLine) > 0 {
				out = append(out, store.OperationEvent{
					OperationID: opID,
					Type:        evType,
					PayloadJSON: strings.Join(dataLine, "\n"),
				})
				evType = ""
				dataLine = nil
			}
			continue
		}
		if v, ok := strings.CutPrefix(line, "event: "); ok {
			evType = v
		} else if v, ok := strings.CutPrefix(line, "data: "); ok {
			dataLine = append(dataLine, v)
		}
	}
	if len(out) == 0 {
		t.Fatalf("no SSE events received for %s", opID)
	}
	return out
}

func TestClusterPlanApplyExportRoundTripAndSecrets(t *testing.T) {
	t.Parallel()
	orch, _, ts, tok := newClusterTestServer(t)
	defs := defaults.Load()

	wantSpec := server.ClusterDesiredSpec{
		Ref: "prod",
		Engine: store.EngineSpec{
			Type:    defs.Engine.Type,
			Version: defs.Engine.Version,
		},
		Domain: "c1.example.com",
		ACME:   model.ACMEConfig{Email: "ops@example.com"},
		Features: model.ClusterFeatures{
			MetricsServer: true,
		},
		Storage: server.ClusterStorageSpec{
			Default: "block",
			Providers: map[string]server.ClusterStorageProviderSpec{
				"block": {
					Version: "v2.25.0",
					Values: map[string]string{
						"token": "${secrets.BLOCK_TOKEN}",
						"fs":    "xfs",
					},
				},
			},
		},
		Components: server.ClusterComponentsSpec{
			MetricsServer: "v0.8.1",
		},
	}

	var missingPlan server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{
		Spec: wantSpec,
	}, &missingPlan); status != http.StatusOK {
		t.Fatalf("plan missing secret status = %d, want 200", status)
	}
	if len(missingPlan.MissingSecrets) != 1 || missingPlan.MissingSecrets[0] != "BLOCK_TOKEN" {
		t.Fatalf("MissingSecrets = %v, want [BLOCK_TOKEN]", missingPlan.MissingSecrets)
	}

	tok1Hash := model.StorageSecretHash(map[string]string{"token": "tok-console-1"})
	var planResp server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{
		Spec:                wantSpec,
		StorageSecretHashes: map[string]string{"block": tok1Hash},
	}, &planResp); status != http.StatusOK {
		t.Fatalf("plan status = %d, want 200", status)
	}
	if planResp.Empty || planResp.ClusterRevision != 1 || len(planResp.MissingSecrets) != 0 {
		t.Fatalf("plan = %+v, want non-empty rev=1 no missing secrets", planResp)
	}

	var staleErr server.APIError
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    wantSpec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 0,
		StorageCredentials:      map[string]map[string]string{"block": {"token": "tok-console-1"}},
	}, &staleErr); status != http.StatusConflict || staleErr.Code != "cluster_revision_mismatch" {
		t.Fatalf("stale apply = %d %+v, want 409 cluster_revision_mismatch", status, staleErr)
	}

	var op store.Operation
	applyReq := server.ClusterApplyRequest{
		Spec:                    wantSpec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: planResp.ClusterRevision,
		IdempotencyKey:          "idem-cluster-1",
		StorageCredentials:      map[string]map[string]string{"block": {"token": "tok-console-1"}},
	}
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", applyReq, &op); status != http.StatusAccepted {
		t.Fatalf("apply status = %d, want 202", status)
	}
	var dedupOp store.Operation
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", applyReq, &dedupOp); status != http.StatusOK || dedupOp.ID != op.ID {
		t.Fatalf("dedup apply = %d %+v, want 200 same op %s", status, dedupOp, op.ID)
	}

	events := collectSSEEvents(t, ts, tok, op.ID)
	last := events[len(events)-1]
	if last.Type != "done" {
		t.Fatalf("cluster apply final SSE event = %+v, want done", last)
	}

	live, err := orch.ClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if live.Domain != "c1.example.com" || live.ACME.Email != "ops@example.com" || !live.Features.MetricsServer || live.Features.MetricsServerVersion != "v0.8.1" {
		t.Fatalf("live ClusterState = %+v", live)
	}

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/api/v1/cluster/export", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("export status = %d, want 200", resp.StatusCode)
	}
	var exportBuf strings.Builder
	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			exportBuf.Write(buf[:n])
		}
		if rerr != nil {
			break
		}
	}
	exportedYAML := exportBuf.String()
	if strings.Contains(exportedYAML, "tok-console-1") {
		t.Fatalf("cluster export leaked plaintext secret:\n%s", exportedYAML)
	}
	if !strings.Contains(exportedYAML, "${secrets.BLOCK_TOKEN}") {
		t.Fatalf("cluster export missing secret reference:\n%s", exportedYAML)
	}
	parsed, err := clusterdir.ParseCluster([]byte(exportedYAML))
	if err != nil {
		t.Fatalf("ParseCluster(exported): %v\n%s", err, exportedYAML)
	}
	if parsed.Nodes["node1"].Target != "root@h1" || !parsed.Nodes["node1"].ControlPlane {
		t.Fatalf("exported node1 = %+v, want target=root@h1 control_plane=true", parsed.Nodes["node1"])
	}
	if parsed.Nodes["node2"].Target != "" || parsed.Nodes["node2"].ControlPlane {
		t.Fatalf("exported UI-enrolled node2 = %+v, want empty target and worker role", parsed.Nodes["node2"])
	}

	var rtPlan server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{
		Spec: server.ClusterDesiredSpecFromCluster(parsed),
	}, &rtPlan); status != http.StatusOK {
		t.Fatalf("round-trip plan status = %d, want 200", status)
	}
	if !rtPlan.Empty || len(rtPlan.Changes) != 0 || len(rtPlan.MissingSecrets) != 0 {
		t.Fatalf("round-trip plan not empty: %+v", rtPlan)
	}

	staleHash := model.StorageSecretHash(map[string]string{"token": "older-local-token"})
	var conflictPlan server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{
		Spec:                server.ClusterDesiredSpecFromCluster(parsed),
		StorageSecretHashes: map[string]string{"block": staleHash},
	}, &conflictPlan); status != http.StatusOK {
		t.Fatalf("conflict plan status = %d, want 200", status)
	}
	if conflictPlan.Empty || conflictPlan.ExistingSource != model.AppSourceConsole || conflictPlan.Storage == nil || len(conflictPlan.Storage.Providers) != 1 || !conflictPlan.Storage.Providers[0].CredentialsChanged {
		t.Fatalf("conflict plan did not surface rotated credential diff: %+v", conflictPlan)
	}

	orch.VerifyStorageCredentials = func(_ context.Context, cfg model.StorageProvider) error {
		if cfg.Credentials["token"] == "bad-token" {
			return errors.New("provider API rejected token (HTTP 401)")
		}
		return nil
	}
	var badOp store.Operation
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    server.ClusterDesiredSpecFromCluster(parsed),
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: rtPlan.ClusterRevision,
		StorageCredentials:      map[string]map[string]string{"block": {"token": "bad-token"}},
	}, &badOp); status != http.StatusAccepted {
		t.Fatalf("bad cred apply status = %d, want 202", status)
	}
	badEvents := collectSSEEvents(t, ts, tok, badOp.ID)
	if badEvents[len(badEvents)-1].Type != "error" {
		t.Fatalf("bad cred apply final event = %+v, want error", badEvents[len(badEvents)-1])
	}
	stillCreds, err := orch.StorageCredentials(t.Context(), "block")
	if err != nil || stillCreds["token"] != "tok-console-1" {
		t.Fatalf("working credentials overwritten after VerifyCredentials failure: creds=%v err=%v", stillCreds, err)
	}
}

func TestClusterImmutableComponentsAndServerUpgradeBoundary(t *testing.T) {
	t.Parallel()
	_, _, ts, tok := newClusterTestServer(t)
	defs := defaults.Load()

	base := server.ClusterDesiredSpec{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
	}

	badEngine := base
	badEngine.Engine.Version = "v9.9.9"
	var apiErr server.APIError
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: badEngine}, &apiErr); status != http.StatusBadRequest {
		t.Fatalf("engine change plan = %d %+v, want 400", status, apiErr)
	}

	badZot := base
	badZot.Components.Zot = "v9.9.9"
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: badZot}, &apiErr); status != http.StatusBadRequest {
		t.Fatalf("zot change plan = %d %+v, want 400", status, apiErr)
	}

	badCM := base
	badCM.Components.CertManager = "v9.9.9"
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: badCM}, &apiErr); status != http.StatusBadRequest {
		t.Fatalf("cert_manager change plan = %d %+v, want 400", status, apiErr)
	}

	srvUpgrade := base
	srvUpgrade.Components.Server = "v9.9.9"
	var srvPlan server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: srvUpgrade}, &srvPlan); status != http.StatusOK {
		t.Fatalf("server upgrade plan = %d, want 200", status)
	}
	if !srvPlan.RequiresSSH || len(srvPlan.SSHReasons) == 0 {
		t.Fatalf("server upgrade plan = %+v, want RequiresSSH=true", srvPlan)
	}
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    srvUpgrade,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: srvPlan.ClusterRevision,
	}, &apiErr); status != http.StatusBadRequest || !strings.Contains(apiErr.Message, "SSH") {
		t.Fatalf("server upgrade apply = %d %+v, want 400 mentioning SSH", status, apiErr)
	}
}

func TestClusterApplyPartialFailureCheckpointsCompletedStages(t *testing.T) {
	t.Parallel()
	orch, st, ts, tok := newClusterTestServer(t)
	defs := defaults.Load()

	orch.Fail("ServeConsoleAt", errors.New("simulated domain routing failure"))

	spec := server.ClusterDesiredSpec{
		Ref:      "prod",
		Engine:   store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
		Domain:   "fail.example.com",
		ACME:     model.ACMEConfig{Email: "checkpoint@example.com"},
		Features: model.ClusterFeatures{MetricsServer: true},
	}
	var op store.Operation
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 1,
	}, &op); status != http.StatusAccepted {
		t.Fatalf("partial apply status = %d, want 202", status)
	}
	evs := collectSSEEvents(t, ts, tok, op.ID)
	if evs[len(evs)-1].Type != "error" {
		t.Fatalf("expected error event, got %+v", evs[len(evs)-1])
	}

	rec, err := st.GetClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if rec.ACME.Email != "checkpoint@example.com" || !rec.Features.MetricsServer || rec.Domain != "" {
		t.Fatalf("SQLite checkpoint mismatch after partial failure: %+v", rec)
	}
	if rec.Revision <= 1 {
		t.Fatalf("expected revision to advance on checkpointed stages, got %d", rec.Revision)
	}

	orch.Fail("ServeConsoleAt", nil)
	var retryPlan server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: spec}, &retryPlan); status != http.StatusOK {
		t.Fatalf("retry plan status = %d", status)
	}
	if retryPlan.ACME != nil || retryPlan.Features != nil || retryPlan.Domain == nil {
		t.Fatalf("retry plan should only have Domain left, got: %+v", retryPlan)
	}
	var retryOp store.Operation
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: retryPlan.ClusterRevision,
	}, &retryOp); status != http.StatusAccepted {
		t.Fatalf("retry apply status = %d", status)
	}
	retryEvs := collectSSEEvents(t, ts, tok, retryOp.ID)
	if retryEvs[len(retryEvs)-1].Type != "done" {
		t.Fatalf("retry apply failed: %+v", retryEvs[len(retryEvs)-1])
	}
	var resPayload server.ClusterApplyResult
	for _, ev := range retryEvs {
		if ev.Type == "result" {
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &resPayload)
		}
	}
	if resPayload.ClusterRevision <= retryPlan.ClusterRevision {
		t.Fatalf("retry result revision = %d, want > %d", resPayload.ClusterRevision, retryPlan.ClusterRevision)
	}
}

func TestClusterUnseededImmutableComponentsAndPrivateOnlyACMEPlan(t *testing.T) {
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{MetricsServer: true},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "unseeded.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	svc := server.NewServiceWithOptions(orch, st, "boot-unseeded")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	if _, err := svc.PlanCluster(t.Context(), server.ClusterPlanRequest{
		Spec: server.ClusterDesiredSpec{
			Components: server.ClusterComponentsSpec{Zot: "v9.9.9"},
		},
	}); err == nil || !strings.Contains(err.Error(), "component zot cannot be changed in place") {
		t.Fatalf("unseeded zot mutation err = %v, want immutable refusal", err)
	}
	if _, err := svc.PlanCluster(t.Context(), server.ClusterPlanRequest{
		Spec: server.ClusterDesiredSpec{
			Components: server.ClusterComponentsSpec{CertManager: "v9.9.9"},
		},
	}); err == nil || !strings.Contains(err.Error(), "component cert_manager cannot be changed in place") {
		t.Fatalf("unseeded cert_manager mutation err = %v, want immutable refusal", err)
	}

	plan, err := svc.PlanCluster(t.Context(), server.ClusterPlanRequest{
		Spec: server.ClusterDesiredSpec{
			ACME: model.ACMEConfig{Email: "private-first@example.com"},
		},
	})
	if err != nil {
		t.Fatalf("private-only unseeded PlanCluster: %v", err)
	}
	if plan.Empty || plan.ACME == nil || !plan.ACME.PrivateOnly || plan.ACME.To.Email != "private-first@example.com" {
		t.Fatalf("private-only unseeded plan = %+v, want PrivateOnly ACME plan", plan)
	}
}

func TestClusterDomainRollbackValidationRedactionAndConcurrentLock(t *testing.T) {
	t.Parallel()
	orch, st, ts, tok := newClusterTestServer(t)
	defs := defaults.Load()

	base := server.ClusterDesiredSpec{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
	}

	var apiErr server.APIError
	badRef := base
	badRef.Ref = "other-cluster"
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: badRef}, &apiErr); status != http.StatusBadRequest {
		t.Fatalf("cluster ref rename = %d %+v, want 400", status, apiErr)
	}
	badNode := base
	badNode.Nodes = map[string]server.ClusterNodeSpec{"BAD_NODE": {Target: "root@h1"}}
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: badNode}, &apiErr); status != http.StatusBadRequest {
		t.Fatalf("malformed node name = %d %+v, want 400", status, apiErr)
	}

	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "node-pending",
		ControlPlane:   false,
		Target:         "root@pending",
		PrivateAddress: "10.0.0.99",
		Status:         store.NodeStatusPendingUninstall,
		CreatedAt:      time.Now().UTC(),
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	pendingSpec := base
	pendingSpec.Nodes = map[string]server.ClusterNodeSpec{
		"node1":        {Target: "root@h1", ControlPlane: true},
		"node2":        {ControlPlane: false},
		"node-pending": {Target: "root@pending", ControlPlane: false},
	}
	var pendingPlan server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: pendingSpec}, &pendingPlan); status != http.StatusOK {
		t.Fatalf("pending-uninstall node plan = %d", status)
	}
	if !pendingPlan.RequiresSSH {
		t.Fatalf("declaring a PendingUninstall node absent from live cluster should require SSH, got %+v", pendingPlan)
	}

	orch.Fail("ClusterState", errors.New("secret-internal-backend-detail-12345"))
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: base}, &apiErr); status != http.StatusBadGateway {
		t.Fatalf("plan backend error = %d %+v, want 502", status, apiErr)
	}
	if strings.Contains(apiErr.Message, "secret-internal-backend-detail-12345") {
		t.Fatalf("plan 502 leaked internal error: %q", apiErr.Message)
	}
	expReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/api/v1/cluster/export", nil)
	expReq.Header.Set("Authorization", "Bearer "+tok)
	expResp, err := ts.Client().Do(expReq)
	if err != nil {
		t.Fatal(err)
	}
	var expErr server.APIError
	_ = json.NewDecoder(expResp.Body).Decode(&expErr)
	expResp.Body.Close()
	if expResp.StatusCode != http.StatusBadGateway || strings.Contains(expErr.Message, "secret-internal-backend-detail-12345") {
		t.Fatalf("export 502 = %d %+v, want 502 redacted", expResp.StatusCode, expErr)
	}
	orch.Fail("ClusterState", nil)

	orch.Fail("ServeDefaultHostsUnder", errors.New("default host sync failed"))
	domSpec := base
	domSpec.Domain = "rollback.example.com"
	var op store.Operation
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    domSpec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 1,
	}, &op); status != http.StatusAccepted {
		t.Fatalf("rollback apply status = %d, want 202", status)
	}
	evs := collectSSEEvents(t, ts, tok, op.ID)
	if evs[len(evs)-1].Type != "error" {
		t.Fatalf("expected error event on ServeDefaultHostsUnder failure, got %+v", evs[len(evs)-1])
	}
	rec, err := st.GetClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if rec.Domain != "" {
		t.Fatalf("SQLite domain persisted after ServeDefaultHostsUnder failure: %q", rec.Domain)
	}
	liveAfter, err := orch.ClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if liveAfter.Domain != "" {
		t.Fatalf("live console domain was not rolled back after ServeDefaultHostsUnder failure: %q", liveAfter.Domain)
	}
	orch.Fail("ServeDefaultHostsUnder", nil)

	if err := orch.ServeConsoleAt(t.Context(), "split.example.com"); err != nil {
		t.Fatal(err)
	}
	splitSpec := base
	splitSpec.Domain = "split.example.com"
	var splitPlan server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: splitSpec}, &splitPlan); status != http.StatusOK {
		t.Fatalf("split-brain plan status = %d", status)
	}
	if splitPlan.Empty || splitPlan.Domain == nil {
		t.Fatalf("split-brain plan should heal stored vs live mismatch, got %+v", splitPlan)
	}

	if err := orch.RunConsole(t.Context(), model.ConsoleSpec{
		Version: "v0.9.0",
		Image:   "ghcr.io/moostackhq/server:v0.9.0",
	}, []netip.Addr{netip.MustParseAddr("10.0.0.10")}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	staleSrvSpec := base
	staleSrvSpec.Components.Server = defs.Components.Server
	var livePlan server.ClusterPlanResponse
	if status := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: staleSrvSpec}, &livePlan); status != http.StatusOK {
		t.Fatalf("live version precedence plan = %d", status)
	}
	if !livePlan.RequiresSSH {
		t.Fatalf("expected live Console.Version v0.9.0 to beat stale SQLite %s and trigger RequiresSSH", defs.Components.Server)
	}

	unblock := make(chan struct{})
	started := make(chan struct{}, 1)
	bCl := &blockingACMECluster{Fake: orch, started: started, unblock: unblock}
	bSvc := server.NewServiceWithOptions(bCl, st, "boot-race-test")
	bAuth := auth.New(st)
	bSrv := server.New(bSvc, bAuth)
	bTS := httptest.NewServer(bSrv)
	t.Cleanup(func() {
		bTS.Close()
		bSvc.Shutdown(context.Background())
		bSrv.Wait()
	})
	raceSpec := base
	raceSpec.ACME = model.ACMEConfig{Email: "race@example.com"}
	var raceOp store.Operation
	if status := apiJSON(t, bTS, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    raceSpec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: splitPlan.ClusterRevision,
	}, &raceOp); status != http.StatusAccepted {
		t.Fatalf("first concurrent apply = %d, want 202", status)
	}
	<-started
	var (
		wg          sync.WaitGroup
		contenderSt int
		contenderEr server.APIError
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		contenderSt = apiJSON(t, bTS, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
			Spec:                    raceSpec,
			Source:                  model.AppSourceConsole,
			ExpectedClusterRevision: splitPlan.ClusterRevision,
		}, &contenderEr)
	}()
	wg.Wait()
	close(unblock)
	if contenderSt != http.StatusConflict || contenderEr.Code != "lock_held" {
		t.Fatalf("concurrent contender = %d %+v, want 409 lock_held", contenderSt, contenderEr)
	}
	raceEvs := collectSSEEvents(t, bTS, tok, raceOp.ID)
	if raceEvs[len(raceEvs)-1].Type != "done" {
		t.Fatalf("holder op failed: %+v", raceEvs[len(raceEvs)-1])
	}
}

type blockingACMECluster struct {
	*orchestratortest.Fake
	started chan struct{}
	unblock chan struct{}
}

func (b *blockingACMECluster) ReconcileACME(ctx context.Context, acme model.ACMEConfig, nodes []model.Node, progress func(orchestrator.Progress)) error {
	select {
	case b.started <- struct{}{}:
	default:
	}
	select {
	case <-b.unblock:
	case <-ctx.Done():
		return ctx.Err()
	}
	return b.Fake.ReconcileACME(ctx, acme, nodes, progress)
}

type domainHookCluster struct {
	server.Cluster
	mu                  sync.Mutex
	defaultHostCalls    []string
	consoleCalls        []string
	onServeConsole      func(context.Context, string) error
	onServeDefaultHosts func(context.Context, string) error
}

func (d *domainHookCluster) ServeConsoleAt(ctx context.Context, host string) error {
	d.mu.Lock()
	d.consoleCalls = append(d.consoleCalls, host)
	fn := d.onServeConsole
	d.mu.Unlock()
	if fn != nil {
		return fn(ctx, host)
	}
	return d.Cluster.ServeConsoleAt(ctx, host)
}

func (d *domainHookCluster) ServeDefaultHostsUnder(ctx context.Context, domain string) error {
	d.mu.Lock()
	d.defaultHostCalls = append(d.defaultHostCalls, domain)
	fn := d.onServeDefaultHosts
	d.mu.Unlock()
	if fn != nil {
		return fn(ctx, domain)
	}
	return d.Cluster.ServeDefaultHostsUnder(ctx, domain)
}

func (d *domainHookCluster) DefaultHostCalls() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.defaultHostCalls)
}

func waitForOperationStage(t *testing.T, ts *httptest.Server, tok, opID, stageName, stageStatus string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var op store.Operation
		if stCode := apiJSON(t, ts, tok, http.MethodGet, "/api/v1/operations/"+opID, nil, &op); stCode == http.StatusOK {
			for _, st := range op.Stages {
				if st.Name == stageName && st.Status == stageStatus {
					return
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("operation %s did not reach stage %s=%s within 5s", opID, stageName, stageStatus)
}

func TestClusterApplyWaitForDomainProbeLockTimeoutAndFullRollback(t *testing.T) {
	t.Parallel()
	defs := defaults.Load()
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer:    true,
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	hookOrch := &domainHookCluster{Cluster: orch}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "domain-probe.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	svc := server.NewServiceWithOptions(hookOrch, st, "boot-domain-probe", server.WithDomainProbeTimeout(600*time.Millisecond))
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(t.Context(), "probe-test", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(svc, authSvc)
	ts := httptest.NewTLSServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})

	reqUnauth, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/operations/op-none/domain-ready", strings.NewReader(`{"ready":true}`))
	reqUnauth.Header.Set("Content-Type", "application/json")
	respUnauth, err := ts.Client().Do(reqUnauth)
	if err != nil {
		t.Fatal(err)
	}
	respUnauth.Body.Close()
	if respUnauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated domain-ready = %d, want 401", respUnauth.StatusCode)
	}

	var apiErr struct{ Code string }
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/operations/op-none/domain-ready", server.DomainReadyRequest{Ready: true}, &apiErr); stCode != http.StatusNotFound {
		t.Fatalf("unknown op domain-ready = %d, want 404", stCode)
	}

	baseSpec := server.ClusterDesiredSpec{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
		Domain: "first.example.com",
	}
	var op store.Operation
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:               baseSpec,
		Source:             model.AppSourceCLI,
		WaitForDomainProbe: true,
	}, &op); stCode != http.StatusAccepted {
		t.Fatalf("ApplyCluster(WaitForDomainProbe) = %d, want 202", stCode)
	}

	waitForOperationStage(t, ts, tok, op.ID, "domain_wait", "running")
	if orch.ConsoleHost() != "console.first.example.com" {
		t.Fatalf("console host while waiting = %q, want console.first.example.com", orch.ConsoleHost())
	}

	var lockErr struct{ Code string }
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:   baseSpec,
		Source: model.AppSourceCLI,
	}, &lockErr); stCode != http.StatusConflict || lockErr.Code != "lock_held" {
		t.Fatalf("contender during domain_wait = %d %+v, want 409 lock_held", stCode, lockErr)
	}

	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/operations/"+op.ID+"/domain-ready", server.DomainReadyRequest{Ready: true}, nil); stCode != http.StatusOK {
		t.Fatalf("domain-ready(true) = %d, want 200", stCode)
	}
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/operations/"+op.ID+"/domain-ready", server.DomainReadyRequest{Ready: true}, &apiErr); stCode != http.StatusNotFound {
		t.Fatalf("duplicate domain-ready = %d, want 404", stCode)
	}
	evs := collectSSEEvents(t, ts, tok, op.ID)
	if evs[len(evs)-1].Type != "done" {
		t.Fatalf("domain-ready(true) op ended with %+v, want done", evs[len(evs)-1])
	}
	if live, err := orch.ClusterState(t.Context()); err != nil || live.Domain != "first.example.com" {
		t.Fatalf("live domain = %q (err=%v), want first.example.com", live.Domain, err)
	}

	var plan2 server.ClusterPlanResponse
	spec2 := baseSpec
	spec2.Domain = "second.example.com"
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: spec2}, &plan2); stCode != http.StatusOK {
		t.Fatalf("plan2 = %d", stCode)
	}
	var op2 store.Operation
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    spec2,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan2.ClusterRevision,
		WaitForDomainProbe:      true,
	}, &op2); stCode != http.StatusAccepted {
		t.Fatalf("apply2 = %d", stCode)
	}
	waitForOperationStage(t, ts, tok, op2.ID, "domain_wait", "running")
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/operations/"+op2.ID+"/domain-ready", server.DomainReadyRequest{
		Ready: false,
		Error: "\x1b[31mthe console doesn't answer\n\x00\u009b31mat second",
	}, nil); stCode != http.StatusOK {
		t.Fatalf("domain-ready(false) = %d, want 200", stCode)
	}
	evs2 := collectSSEEvents(t, ts, tok, op2.ID)
	lastEv2 := evs2[len(evs2)-1]
	if lastEv2.Type != "error" {
		t.Fatalf("domain-ready(false) ended with %+v, want error", lastEv2)
	}
	var errPayload2 struct{ Error string }
	if err := json.Unmarshal([]byte(lastEv2.PayloadJSON), &errPayload2); err != nil {
		t.Fatalf("unmarshal error payload: %v", err)
	}
	if errPayload2.Error != "the console doesn't answer at second" {
		t.Fatalf("sanitized domain probe error = %q, want %q", errPayload2.Error, "the console doesn't answer at second")
	}
	if orch.ConsoleHost() != "console.first.example.com" {
		t.Fatalf("console host after ready=false rollback = %q, want console.first.example.com", orch.ConsoleHost())
	}
	if rec, err := st.GetClusterState(t.Context()); err != nil || rec.Domain != "first.example.com" {
		t.Fatalf("sqlite domain after rollback = %q (err=%v), want first.example.com", rec.Domain, err)
	}

	var op3 store.Operation
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    spec2,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan2.ClusterRevision,
		WaitForDomainProbe:      true,
	}, &op3); stCode != http.StatusAccepted {
		t.Fatalf("apply3 (timeout) = %d", stCode)
	}
	evs3 := collectSSEEvents(t, ts, tok, op3.ID)
	if evs3[len(evs3)-1].Type != "error" {
		t.Fatalf("timeout op ended with %+v, want error", evs3[len(evs3)-1])
	}
	if orch.ConsoleHost() != "console.first.example.com" {
		t.Fatalf("console host after timeout rollback = %q, want console.first.example.com", orch.ConsoleHost())
	}

	var failedOnce atomic.Bool
	hookOrch.mu.Lock()
	hookOrch.defaultHostCalls = nil
	hookOrch.onServeDefaultHosts = func(ctx context.Context, domain string) error {
		if failedOnce.CompareAndSwap(false, true) {
			return errors.New("quota exceeded on app routes")
		}
		return orch.ServeDefaultHostsUnder(ctx, domain)
	}
	hookOrch.mu.Unlock()

	var op4 store.Operation
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    spec2,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan2.ClusterRevision,
	}, &op4); stCode != http.StatusAccepted {
		t.Fatalf("apply4 = %d", stCode)
	}
	evs4 := collectSSEEvents(t, ts, tok, op4.ID)
	hookOrch.mu.Lock()
	hookOrch.onServeDefaultHosts = nil
	hookOrch.mu.Unlock()
	if evs4[len(evs4)-1].Type != "error" {
		t.Fatalf("ServeDefaultHostsUnder failure ended with %+v, want error", evs4[len(evs4)-1])
	}
	if orch.ConsoleHost() != "console.first.example.com" {
		t.Fatalf("console host after default-hosts rollback = %q, want console.first.example.com", orch.ConsoleHost())
	}
	wantCalls := []string{"second.example.com", "first.example.com"}
	if got := hookOrch.DefaultHostCalls(); !slices.Equal(got, wantCalls) {
		t.Fatalf("ServeDefaultHostsUnder calls = %v, want %v", got, wantCalls)
	}
	sawDefaultRollbackDone := false
	for _, ev := range evs4 {
		if ev.Type == "stage" && strings.Contains(ev.PayloadJSON, `"domain_default_hosts_rollback"`) && strings.Contains(ev.PayloadJSON, `"done"`) {
			sawDefaultRollbackDone = true
			break
		}
	}
	if !sawDefaultRollbackDone {
		t.Fatalf("expected domain_default_hosts_rollback=done stage in events: %+v", evs4)
	}
}

func TestDomainProbeReadyPartitionsRaceSplitBrainAndEarlyCancel(t *testing.T) {
	t.Parallel()
	defs := defaults.Load()
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer:    true,
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	hookOrch := &domainHookCluster{Cluster: orch}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "domain-probe-edges.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	svc := server.NewServiceWithOptions(hookOrch, st, "boot-domain-edges", server.WithDomainProbeTimeout(5*time.Second))
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(t.Context(), "domain-probe-edges", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(svc, authSvc)
	ts := httptest.NewTLSServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})

	for _, tc := range []struct {
		name     string
		path     string
		body     string
		wantCode int
	}{
		{name: "missing ready field", path: "/api/v1/operations/op-1/domain-ready", body: `{}`, wantCode: http.StatusBadRequest},
		{name: "unknown field", path: "/api/v1/operations/op-1/domain-ready", body: `{"ready":true,"extra":1}`, wantCode: http.StatusBadRequest},
		{name: "malformed json", path: "/api/v1/operations/op-1/domain-ready", body: `{`, wantCode: http.StatusBadRequest},
		{name: "whitespace id", path: "/api/v1/operations/%20%20/domain-ready", body: `{"ready":true}`, wantCode: http.StatusBadRequest},
		{name: "oversized body", path: "/api/v1/operations/op-1/domain-ready", body: `{"ready":false,"error":"` + strings.Repeat("a", 70*1024) + `"}`, wantCode: http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+tok)
			req.Header.Set("Content-Type", "application/json")
			resp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.wantCode {
				t.Errorf("%s: status = %d, want %d", tc.name, resp.StatusCode, tc.wantCode)
			}
		})
	}

	spec := server.ClusterDesiredSpec{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
		Domain: "race.example.com",
	}
	var opRace store.Operation
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:               spec,
		Source:             model.AppSourceCLI,
		WaitForDomainProbe: true,
	}, &opRace); stCode != http.StatusAccepted {
		t.Fatalf("apply race = %d", stCode)
	}
	waitForOperationStage(t, ts, tok, opRace.ID, "domain_wait", "running")

	const callers = 12
	var okCount, notFoundCount atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/operations/"+opRace.ID+"/domain-ready", server.DomainReadyRequest{Ready: true}, nil)
			if code == http.StatusOK {
				okCount.Add(1)
			} else if code == http.StatusNotFound {
				notFoundCount.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if okCount.Load() != 1 || notFoundCount.Load() != callers-1 {
		t.Fatalf("concurrent domain-ready: 200=%d 404=%d, want 1 and %d", okCount.Load(), notFoundCount.Load(), callers-1)
	}
	evsRace := collectSSEEvents(t, ts, tok, opRace.ID)
	if evsRace[len(evsRace)-1].Type != "done" {
		t.Fatalf("race op ended with %+v, want done", evsRace[len(evsRace)-1])
	}

	if err := orch.ServeConsoleAt(t.Context(), "console.broken.example.com"); err != nil {
		t.Fatal(err)
	}
	var planSB server.ClusterPlanResponse
	specSB := spec
	specSB.Domain = "broken.example.com"
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{Spec: specSB}, &planSB); stCode != http.StatusOK {
		t.Fatalf("plan split-brain = %d", stCode)
	}
	var failedSB atomic.Bool
	hookOrch.mu.Lock()
	hookOrch.defaultHostCalls = nil
	hookOrch.onServeDefaultHosts = func(ctx context.Context, domain string) error {
		if failedSB.CompareAndSwap(false, true) {
			return errors.New("default host failed in split-brain")
		}
		return orch.ServeDefaultHostsUnder(ctx, domain)
	}
	hookOrch.mu.Unlock()

	var opSB store.Operation
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    specSB,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: planSB.ClusterRevision,
		WaitForDomainProbe:      true,
	}, &opSB); stCode != http.StatusAccepted {
		t.Fatalf("apply split-brain = %d", stCode)
	}
	waitForOperationStage(t, ts, tok, opSB.ID, "domain_wait", "running")
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/operations/"+opSB.ID+"/domain-ready", server.DomainReadyRequest{Ready: true}, nil); stCode != http.StatusOK {
		t.Fatalf("split-brain domain-ready = %d, want 200", stCode)
	}
	evsSB := collectSSEEvents(t, ts, tok, opSB.ID)
	hookOrch.mu.Lock()
	hookOrch.onServeDefaultHosts = nil
	hookOrch.mu.Unlock()
	if evsSB[len(evsSB)-1].Type != "error" {
		t.Fatalf("split-brain op ended with %+v, want error", evsSB[len(evsSB)-1])
	}
	if orch.ConsoleHost() != "console.race.example.com" {
		t.Fatalf("split-brain rollback console host = %q, want console.race.example.com", orch.ConsoleHost())
	}
	wantSBCalls := []string{"broken.example.com", "race.example.com"}
	if got := hookOrch.DefaultHostCalls(); !slices.Equal(got, wantSBCalls) {
		t.Fatalf("split-brain ServeDefaultHostsUnder calls = %v, want %v", got, wantSBCalls)
	}

	inServeConsole := make(chan struct{})
	releaseServeConsole := make(chan struct{})
	var blockedOnce atomic.Bool
	hookOrch.mu.Lock()
	hookOrch.onServeConsole = func(ctx context.Context, host string) error {
		if blockedOnce.CompareAndSwap(false, true) {
			close(inServeConsole)
			<-releaseServeConsole
		}
		return orch.ServeConsoleAt(ctx, host)
	}
	hookOrch.mu.Unlock()

	var opEarly store.Operation
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    specSB,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: planSB.ClusterRevision,
		WaitForDomainProbe:      true,
	}, &opEarly); stCode != http.StatusAccepted {
		t.Fatalf("apply early cancel = %d", stCode)
	}
	<-inServeConsole
	if stCode := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/operations/"+opEarly.ID+"/domain-ready", server.DomainReadyRequest{
		Ready: false,
		Error: "early user interrupt",
	}, nil); stCode != http.StatusOK {
		t.Fatalf("early domain-ready(false) = %d, want 200", stCode)
	}
	close(releaseServeConsole)
	evsEarly := collectSSEEvents(t, ts, tok, opEarly.ID)
	hookOrch.mu.Lock()
	hookOrch.onServeConsole = nil
	hookOrch.mu.Unlock()
	if evsEarly[len(evsEarly)-1].Type != "error" || !strings.Contains(evsEarly[len(evsEarly)-1].PayloadJSON, "early user interrupt") {
		t.Fatalf("early cancel ended with %+v, want error containing early user interrupt", evsEarly[len(evsEarly)-1])
	}
	if orch.ConsoleHost() != "console.race.example.com" {
		t.Fatalf("console host after early cancel = %q, want console.race.example.com", orch.ConsoleHost())
	}
}

func TestDomainRollbackPreservesStoredDomainAcrossPrecedingStageCheckpoints(t *testing.T) {
	ctx := t.Context()
	orch, st, ts, tok := newClusterTestServer(t)

	cur, err := st.GetClusterState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cur.Domain = "old.example.com"
	newRec, err := st.PutClusterState(ctx, cur, cur.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if err := orch.ServeConsoleAt(ctx, "console.rejected.example.com"); err != nil {
		t.Fatal(err)
	}

	spec := server.ClusterDesiredSpec{
		Ref:      cur.Ref,
		Engine:   cur.Engine,
		Domain:   "rejected.example.com",
		Features: model.ClusterFeatures{MetricsServer: true},
	}
	var op store.Operation
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: newRec.Revision,
		WaitForDomainProbe:      true,
	}, &op); code != http.StatusAccepted {
		t.Fatalf("apply = %d, want 202", code)
	}
	waitForOperationStage(t, ts, tok, op.ID, "domain_wait", "running")
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/operations/"+op.ID+"/domain-ready", server.DomainReadyRequest{
		Ready: false,
		Error: "probe rejected",
	}, nil); code != http.StatusOK {
		t.Fatalf("domain-ready(false) = %d, want 200", code)
	}
	evs := collectSSEEvents(t, ts, tok, op.ID)
	if evs[len(evs)-1].Type != "error" {
		t.Fatalf("expected error event, got %+v", evs[len(evs)-1])
	}
	if orch.ConsoleHost() != "console.old.example.com" {
		t.Fatalf("live console host = %q, want console.old.example.com", orch.ConsoleHost())
	}
	after, err := st.GetClusterState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Domain != "old.example.com" {
		t.Fatalf("SQLite domain after rollback = %q, want old.example.com", after.Domain)
	}
	if !after.Features.MetricsServer {
		t.Fatalf("preceding metrics_server checkpoint was lost: %+v", after.Features)
	}
}

func TestBootstrapClusterSeedsLiveDomainAndPreventsFalseSplitBrain(t *testing.T) {
	ctx := t.Context()
	defs := defaults.Load()
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.ServeConsoleAt(ctx, "console.existing.example.com"); err != nil {
		t.Fatal(err)
	}
	if err := orch.ServeDefaultHostsUnder(ctx, "existing.example.com"); err != nil {
		t.Fatal(err)
	}

	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "fresh.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	svc := server.NewServiceWithOptions(orch, st, "boot-domain-seed")
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(ctx, "test-cli", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})

	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/bootstrap", server.BootstrapClusterRequest{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
	}, nil); code != http.StatusNoContent {
		t.Fatalf("POST /api/v1/cluster/bootstrap = %d, want 204", code)
	}

	cs, err := st.GetClusterState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cs.Domain != "existing.example.com" {
		t.Fatalf("bootstrapped SQLite domain = %q, want existing.example.com", cs.Domain)
	}

	var plan server.ClusterPlanResponse
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{
		Spec: server.ClusterDesiredSpec{
			Ref:    "prod",
			Engine: cs.Engine,
			Domain: "existing.example.com",
		},
	}, &plan); code != http.StatusOK {
		t.Fatalf("POST /api/v1/cluster/plan = %d, want 200", code)
	}
	if plan.Domain != nil {
		t.Fatalf("plan.Domain = %+v, want nil (no false split-brain after bootstrap)", plan.Domain)
	}
}

func FuzzOperationDomainReadyAPI(f *testing.F) {
	f.Add("op-1", []byte(`{"ready":true}`))
	f.Add("op-1", []byte(`{"ready":false,"error":"\u001b[31mboom\u009b0m"}`))
	f.Add("op-1", []byte(`{}`))
	f.Add("op-1", []byte(`{`))

	_, _, ts, tok := newClusterTestServer(f)
	f.Fuzz(func(t *testing.T, opID string, body []byte) {
		if strings.ContainsAny(opID, "/\\?#\r\n") {
			return
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/operations/"+opID+"/domain-ready", strings.NewReader(string(body)))
		if err != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode >= 500 {
			t.Fatalf("POST domain-ready returned %d for id=%q body=%q", resp.StatusCode, opID, string(body))
		}
	})
}

func FuzzClusterPlanAPI(f *testing.F) {
	f.Add([]byte(`{"spec":{"domain":"a.example.com"}}`))
	f.Add([]byte(`{"spec":{"ref":"../bad","nodes":{"n1":{"target":"root@h1"}}}}`))
	f.Add([]byte(`{`))
	f.Add([]byte(`{"spec":{"storage":{"default":"local","providers":{"local":{"values":{"a":"b"}}}}}}`))

	_, _, ts, tok := newClusterTestServer(f)
	f.Fuzz(func(t *testing.T, body []byte) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/cluster/plan", strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode >= 500 {
			t.Fatalf("POST /api/v1/cluster/plan returned %d for payload %q", resp.StatusCode, string(body))
		}
	})
}

func TestClusterLockHoldBlocksMutationsAndReleasesCleanly(t *testing.T) {
	t.Parallel()
	_, st, ts, tok := newClusterTestServer(t)

	for _, tc := range []struct {
		method string
		path   string
		body   string
		token  string
		want   int
	}{
		{http.MethodPost, "/api/v1/cluster/lock", `{}`, "", http.StatusUnauthorized},
		{http.MethodPost, "/api/v1/cluster/lock/abc/confirm", "", "", http.StatusUnauthorized},
		{http.MethodDelete, "/api/v1/cluster/lock/abc", "", "", http.StatusUnauthorized},
		{http.MethodPost, "/api/v1/cluster/lock", `{"kind":"bad.kind"}`, tok, http.StatusBadRequest},
		{http.MethodPost, "/api/v1/cluster/lock", `{"unknown":true}`, tok, http.StatusBadRequest},
		{http.MethodPost, "/api/v1/cluster/lock", `{"kind":"cluster.remove"} trailing`, tok, http.StatusBadRequest},
		{http.MethodPost, "/api/v1/cluster/lock", `{"kind":"cluster.remove"}` + strings.Repeat(" ", 70<<10), tok, http.StatusRequestEntityTooLarge},
		{http.MethodPost, "/api/v1/cluster/lock/nonexistent/confirm", "", tok, http.StatusConflict},
		{http.MethodPost, "/api/v1/cluster/lock/%20%20/confirm", "", tok, http.StatusBadRequest},
		{http.MethodDelete, "/api/v1/cluster/lock/nonexistent", "", tok, http.StatusNotFound},
		{http.MethodDelete, "/api/v1/cluster/lock/%20%20", "", tok, http.StatusBadRequest},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, ts.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		if tc.body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s %s = %d, want %d", tc.method, tc.path, resp.StatusCode, tc.want)
		}
	}

	lockCtx, cancelLock := context.WithCancel(t.Context())
	defer cancelLock()
	req, err := http.NewRequestWithContext(lockCtx, http.MethodPost, ts.URL+"/api/v1/cluster/lock", strings.NewReader(`{"kind":"cluster.remove"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v1/cluster/lock = %d, want 200", resp.StatusCode)
	}
	sc := bufio.NewScanner(resp.Body)
	var holdID string
	for sc.Scan() {
		line := sc.Text()
		if v, ok := strings.CutPrefix(line, "data: "); ok {
			var p struct {
				ID string `json:"id"`
			}
			if json.Unmarshal([]byte(v), &p) == nil {
				holdID = p.ID
			}
		}
		if line == "" && holdID != "" {
			break
		}
	}
	if holdID == "" {
		t.Fatal("did not receive acquired hold id from /api/v1/cluster/lock")
	}

	cur, err := st.GetClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var errResp server.APIError
	code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    server.ClusterDesiredSpec{Ref: cur.Ref, Engine: cur.Engine, Domain: "blocked.example.com"},
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: cur.Revision,
	}, &errResp)
	if code != http.StatusConflict || errResp.Code != "lock_held" {
		t.Fatalf("ApplyCluster while lock held = (%d, %+v), want (409, lock_held)", code, errResp)
	}
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/lock", server.ClusterLockRequest{Kind: "cluster.lock"}, &errResp); code != http.StatusConflict || errResp.Code != "lock_held" {
		t.Fatalf("second POST /api/v1/cluster/lock while lock held = (%d, %+v), want (409, lock_held)", code, errResp)
	}
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/bootstrap", server.BootstrapClusterRequest{CheckLockOnly: true}, &errResp); code != http.StatusConflict || errResp.Code != "lock_held" {
		t.Fatalf("BootstrapCluster(CheckLockOnly) while lock held = (%d, %+v), want (409, lock_held)", code, errResp)
	}

	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/lock/"+holdID+"/confirm", nil, nil); code != http.StatusNoContent {
		t.Fatalf("POST /api/v1/cluster/lock/%s/confirm while held = %d, want 204", holdID, code)
	}
	if code := apiJSON(t, ts, tok, http.MethodDelete, "/api/v1/cluster/lock/"+holdID, nil, nil); code != http.StatusNoContent {
		t.Fatalf("DELETE /api/v1/cluster/lock/%s = %d, want 204", holdID, code)
	}
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/lock/"+holdID+"/confirm", nil, &errResp); code != http.StatusConflict || errResp.Code != "lock_lost" {
		t.Fatalf("POST /api/v1/cluster/lock/%s/confirm after release = (%d, %+v), want (409, lock_lost)", holdID, code, errResp)
	}
	if _, err := st.GetOperationLock(t.Context()); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("operation lock still held after DELETE: err=%v", err)
	}
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/bootstrap", server.BootstrapClusterRequest{CheckLockOnly: true}, nil); code != http.StatusNoContent {
		t.Fatalf("BootstrapCluster after lock release = %d, want 204", code)
	}

	dropCtx, cancelDrop := context.WithCancel(t.Context())
	req2, _ := http.NewRequestWithContext(dropCtx, http.MethodPost, ts.URL+"/api/v1/cluster/lock", nil)
	req2.Header.Set("Authorization", "Bearer "+tok)
	resp2, err := ts.Client().Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	if resp2.StatusCode != http.StatusOK {
		resp2.Body.Close()
		cancelDrop()
		t.Fatalf("empty-body POST /api/v1/cluster/lock = %d, want 200", resp2.StatusCode)
	}
	sc2 := bufio.NewScanner(resp2.Body)
	for sc2.Scan() {
		if sc2.Text() == "" {
			break
		}
	}
	cancelDrop()
	resp2.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := st.GetOperationLock(t.Context()); errors.Is(err, store.ErrNotFound) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if _, err := st.GetOperationLock(t.Context()); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("operation lock was not released after abrupt client disconnect")
	}

	stealCtx, cancelSteal := context.WithCancel(t.Context())
	defer cancelSteal()
	req3, _ := http.NewRequestWithContext(stealCtx, http.MethodPost, ts.URL+"/api/v1/cluster/lock", strings.NewReader(`{"kind":"cluster.remove"}`))
	req3.Header.Set("Authorization", "Bearer "+tok)
	req3.Header.Set("Content-Type", "application/json")
	resp3, err := ts.Client().Do(req3)
	if err != nil {
		t.Fatal(err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("third POST /api/v1/cluster/lock = %d, want 200", resp3.StatusCode)
	}
	var holdID3 string
	sc3 := bufio.NewScanner(resp3.Body)
	for sc3.Scan() {
		line := sc3.Text()
		if data, ok := strings.CutPrefix(line, "data:"); ok {
			var p struct {
				ID string `json:"id"`
			}
			if json.Unmarshal([]byte(strings.TrimSpace(data)), &p) == nil && p.ID != "" {
				holdID3 = p.ID
			}
		}
		if line == "" && holdID3 != "" {
			break
		}
	}
	if holdID3 == "" {
		t.Fatal("missing holdID3")
	}
	lockRec, err := st.GetOperationLock(t.Context())
	if err != nil {
		t.Fatalf("GetOperationLock: %v", err)
	}
	if err := st.ReleaseOperationLock(t.Context(), lockRec.OperationID, lockRec.BootID); err != nil {
		t.Fatalf("ReleaseOperationLock(steal): %v", err)
	}
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/lock/"+holdID3+"/confirm", nil, &errResp); code != http.StatusConflict || errResp.Code != "lock_lost" {
		t.Fatalf("confirm after underlying SQLite lease lost = (%d, %+v), want (409, lock_lost)", code, errResp)
	}
	deadlineOp := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadlineOp) {
		opRec, oerr := st.GetOperation(t.Context(), lockRec.OperationID)
		if oerr == nil && opRec.Status.Terminal() {
			if opRec.Status != store.OpFailed {
				t.Fatalf("lost-lock cluster.remove op status = %q, want failed", opRec.Status)
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("lost-lock cluster.remove op %s did not reach failed terminal state", lockRec.OperationID)
}

func FuzzClusterLockAPI(f *testing.F) {
	f.Add([]byte(`{"kind":"cluster.remove"}`), "missing")
	f.Add([]byte(`{"kind":"cluster.remove"} extra`), "bad id")
	f.Add([]byte(`{`), "op_123")
	f.Add([]byte(``), " ")

	_, _, ts, tok := newClusterTestServer(f)
	f.Fuzz(func(t *testing.T, body []byte, id string) {
		if strings.ContainsAny(id, "/\\?#\r\n") {
			return
		}
		if len(body) == 0 || body[0] == '{' {
			var probe map[string]any
			if json.Unmarshal(body, &probe) == nil {
				if k, ok := probe["kind"].(string); !ok || k == "" || k == "cluster.lock" || k == "cluster.remove" {
					if len(probe) <= 1 {
						return
					}
				}
			}
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/cluster/lock", strings.NewReader(string(body)))
		if err != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode >= 500 {
			t.Fatalf("POST /api/v1/cluster/lock returned %d for body=%q", resp.StatusCode, string(body))
		}

		confReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/cluster/lock/"+url.PathEscape(id)+"/confirm", nil)
		if err != nil {
			return
		}
		confReq.Header.Set("Authorization", "Bearer "+tok)
		confRes, err := ts.Client().Do(confReq)
		if err != nil {
			t.Fatal(err)
		}
		confRes.Body.Close()
		if confRes.StatusCode >= 500 {
			t.Fatalf("POST /api/v1/cluster/lock/%q/confirm returned %d", id, confRes.StatusCode)
		}

		delReq, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, ts.URL+"/api/v1/cluster/lock/"+url.PathEscape(id), nil)
		if err != nil {
			return
		}
		delReq.Header.Set("Authorization", "Bearer "+tok)
		delRes, err := ts.Client().Do(delReq)
		if err != nil {
			t.Fatal(err)
		}
		delRes.Body.Close()
		if delRes.StatusCode >= 500 {
			t.Fatalf("DELETE /api/v1/cluster/lock/%q returned %d", id, delRes.StatusCode)
		}
	})
}

func TestExportClusterPreservesSQLiteOnlyWorkersAndPrivateAddress(t *testing.T) {
	t.Parallel()
	_, st, ts, tok := newClusterTestServer(t)

	now := time.Now().UTC()
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "worker-sqlite",
		ControlPlane:   false,
		Target:         "root@10.0.0.22:22",
		PrivateAddress: "10.0.0.22",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "worker-pending",
		ControlPlane:   false,
		Target:         "root@10.0.0.33:22",
		PrivateAddress: "10.0.0.33",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusPendingUninstall,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/api/v1/cluster/export", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	exported, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/cluster/export = %d: %s", resp.StatusCode, exported)
	}
	yamlText := string(exported)
	if !strings.Contains(yamlText, "worker-sqlite:") || !strings.Contains(yamlText, "10.0.0.22") {
		t.Fatalf("exported cluster.yaml omitted SQLite-only active worker or private_address:\n%s", yamlText)
	}
	if strings.Contains(yamlText, "worker-pending:") {
		t.Fatalf("exported cluster.yaml included pending-uninstall worker:\n%s", yamlText)
	}

	parsedCluster, err := clusterdir.ParseCluster(exported)
	if err != nil {
		t.Fatalf("clusterdir.Parse(exported): %v\n%s", err, yamlText)
	}
	nodesSpec := make(map[string]server.ClusterNodeSpec, len(parsedCluster.Nodes))
	for name, n := range parsedCluster.Nodes {
		priv := ""
		if n.PrivateAddress.IsValid() {
			priv = n.PrivateAddress.String()
		}
		nodesSpec[name] = server.ClusterNodeSpec{
			Target:         n.Target,
			ControlPlane:   n.ControlPlane,
			PrivateAddress: priv,
		}
	}
	var plan server.ClusterPlanResponse
	var planRaw json.RawMessage
	if code := apiJSON(t, ts, tok, http.MethodPost, "/api/v1/cluster/plan", server.ClusterPlanRequest{
		Spec: server.ClusterDesiredSpec{
			Ref:    parsedCluster.Ref,
			Engine: store.EngineSpec{Type: parsedCluster.Engine.Type, Version: parsedCluster.Engine.Version},
			Nodes:  nodesSpec,
		},
	}, &planRaw); code != http.StatusOK {
		t.Fatalf("PlanCluster(exported) = %d: %s\nexported:\n%s", code, string(planRaw), yamlText)
	}
	_ = json.Unmarshal(planRaw, &plan)
	for _, ch := range plan.Changes {
		if ch.Section == "nodes" && ch.Kind == "remove" {
			t.Fatalf("round-tripped exported cluster planned unexpected node removal: %+v", ch)
		}
	}
}

func TestUpgradeLockEndpointsSurviveRestartAndGateBootstrap(t *testing.T) {
	t.Parallel()
	dbPath := filepath.Join(t.TempDir(), "upgrade-lock.db")
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer:    true,
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	st1, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	svc1 := server.NewServiceWithOptions(orch, st1, "boot-upg-1")
	auth1 := auth.New(st1)
	tok, _, err := auth1.CreateAPIToken(t.Context(), "upg-test", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv1 := server.New(svc1, auth1)
	ts1 := httptest.NewTLSServer(srv1)

	var lockResp server.UpgradeLockResponse
	if code := apiJSON(t, ts1, tok, http.MethodPost, "/api/v1/cluster/upgrade-lock", server.UpgradeLockRequest{
		Kind:       "cluster.upgrade",
		TTLSeconds: 300,
	}, &lockResp); code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("acquire upgrade-lock = %d", code)
	}
	if lockResp.OperationID == "" || lockResp.Token == "" {
		t.Fatalf("invalid upgrade lock response: %+v", lockResp)
	}
	ts1.Close()
	svc1.Shutdown(context.Background())
	srv1.Wait()
	_ = st1.Close()

	st2, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.Close() })
	svc2 := server.NewServiceWithOptions(orch, st2, "boot-upg-2")
	if n, err := svc2.RecoverOperations(t.Context()); err != nil || n != 0 {
		t.Fatalf("RecoverOperations during live upgrade lock = (%d, %v), want (0, nil)", n, err)
	}
	auth2 := auth.New(st2)
	srv2 := server.New(svc2, auth2)
	ts2 := httptest.NewTLSServer(srv2)
	t.Cleanup(func() {
		ts2.Close()
		svc2.Shutdown(context.Background())
		srv2.Wait()
	})

	var lockErr struct{ Code string }
	if code := apiJSON(t, ts2, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:   server.ClusterDesiredSpec{Ref: "prod", Engine: store.EngineSpec{Type: defaults.Load().Engine.Type, Version: defaults.Load().Engine.Version}},
		Source: model.AppSourceCLI,
	}, &lockErr); code != http.StatusConflict || lockErr.Code != "lock_held" {
		t.Fatalf("concurrent apply during upgrade lock = %d %+v, want 409 lock_held", code, lockErr)
	}

	if code := apiJSON(t, ts2, tok, http.MethodPost, "/api/v1/cluster/upgrade-lock/"+lockResp.OperationID+"/renew", server.UpgradeLockTokenRequest{
		Token:      "wrong-token",
		TTLSeconds: 300,
	}, nil); code != http.StatusConflict {
		t.Fatalf("renew upgrade-lock with wrong token = %d, want 409", code)
	}
	var renewedResp server.UpgradeLockResponse
	if code := apiJSON(t, ts2, tok, http.MethodPost, "/api/v1/cluster/upgrade-lock/"+lockResp.OperationID+"/renew", server.UpgradeLockTokenRequest{
		Token:      lockResp.Token,
		TTLSeconds: 300,
	}, &renewedResp); code != http.StatusOK || renewedResp.OperationID != lockResp.OperationID {
		t.Fatalf("renew upgrade-lock = %d %+v, want 200", code, renewedResp)
	}

	if code := apiJSON(t, ts2, tok, http.MethodPost, "/api/v1/cluster/bootstrap", server.BootstrapClusterRequest{
		Ref:              "prod",
		Engine:           store.EngineSpec{Type: defaults.Load().Engine.Type, Version: defaults.Load().Engine.Version},
		Components:       map[string]string{"server": "v0.3.0"},
		UpgradeLockID:    lockResp.OperationID,
		UpgradeLockToken: "wrong-token",
	}, nil); code != http.StatusConflict {
		t.Fatalf("bootstrap with wrong upgrade token = %d, want 409", code)
	}
	if code := apiJSON(t, ts2, tok, http.MethodPost, "/api/v1/cluster/bootstrap", server.BootstrapClusterRequest{
		Ref:              "prod",
		Engine:           store.EngineSpec{Type: defaults.Load().Engine.Type, Version: defaults.Load().Engine.Version},
		Components:       map[string]string{"server": "v0.3.0"},
		UpgradeLockID:    lockResp.OperationID,
		UpgradeLockToken: lockResp.Token,
	}, nil); code != http.StatusNoContent && code != http.StatusOK {
		t.Fatalf("bootstrap with valid upgrade token = %d, want 204/200", code)
	}

	if code := apiJSON(t, ts2, tok, http.MethodDelete, "/api/v1/cluster/upgrade-lock/"+lockResp.OperationID, server.UpgradeLockReleaseRequest{
		Token: lockResp.Token,
	}, nil); code != http.StatusNoContent && code != http.StatusOK {
		t.Fatalf("release upgrade-lock = %d, want 204/200", code)
	}
	if code := apiJSON(t, ts2, tok, http.MethodPost, "/api/v1/cluster/apply", server.ClusterApplyRequest{
		Spec:                    server.ClusterDesiredSpec{Ref: "prod", Engine: store.EngineSpec{Type: defaults.Load().Engine.Type, Version: defaults.Load().Engine.Version}},
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 1,
	}, nil); code != http.StatusAccepted {
		t.Fatalf("apply after upgrade-lock release = %d, want 202", code)
	}
}

func TestExportClusterOmitsPublicIPv4AndIPv6PrivateAddresses(t *testing.T) {
	t.Parallel()
	orch, st, ts, tok := newClusterTestServer(t)
	now := time.Now().UTC()
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "pub-worker",
		PrivateAddress: netip.MustParseAddr("198.51.100.42"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "pub-worker",
		Target:         "root@198.51.100.42:22",
		PrivateAddress: "198.51.100.42",
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "v6-worker",
		Target:         "root@[2001:db8::5]:22",
		PrivateAddress: "2001:db8::5",
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatal(err)
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/api/v1/cluster/export", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/cluster/export = %d: %s", res.StatusCode, string(raw))
	}
	if strings.Contains(string(raw), "private_address: 198.51.100.42") || strings.Contains(string(raw), "private_address: 2001:db8::5") {
		t.Fatalf("exported cluster.yaml unexpectedly included non-RFC1918 private_address:\n%s", string(raw))
	}
}
