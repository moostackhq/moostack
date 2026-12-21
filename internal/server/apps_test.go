package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

type fakeRegistryClient struct {
	mu      sync.Mutex
	tagged  []string
	tagErr  error
	pushed  []registry.Pushed
	removed []registry.Pushed
	handler http.Handler
}

func (f *fakeRegistryClient) ProxyHandler() http.Handler {
	if f.handler != nil {
		return f.handler
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
}

func (f *fakeRegistryClient) TagLive(_ context.Context, repo, digest string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tagErr != nil {
		return f.tagErr
	}
	f.tagged = append(f.tagged, repo+"@sha256:"+digest)
	return nil
}

func (f *fakeRegistryClient) PushedUnder(_ context.Context, prefix string) ([]registry.Pushed, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []registry.Pushed
	for _, p := range f.pushed {
		if p.Repository == prefix || strings.HasPrefix(p.Repository, prefix+"/") {
			out = append(out, p)
		}
	}
	return out, nil
}

func (f *fakeRegistryClient) RemovePushed(_ context.Context, pushed []registry.Pushed) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, pushed...)
	return nil
}

func (f *fakeRegistryClient) NodePullTLS() (string, *model.RegistryTLS) { return "", nil }

func newAppTestServer(t *testing.T) (*orchestratortest.Fake, *sqlite.Store, *fakeRegistryClient, *httptest.Server, string) {
	t.Helper()
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "cp-1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		Architecture:   "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.ServeDefaultHostsUnder(t.Context(), "c1.example.com"); err != nil {
		t.Fatal(err)
	}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "apps.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.PutClusterState(t.Context(), store.ClusterRecord{
		Domain:    "c1.example.com",
		UpdatedAt: time.Now().UTC(),
	}, 0); err != nil {
		t.Fatal(err)
	}

	reg := &fakeRegistryClient{}
	svc := server.NewServiceWithOptions(orch, st, "boot-test", server.WithRegistry(reg))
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
	return orch, st, reg, ts, tok
}

func doAPIJSON(t *testing.T, ts *httptest.Server, tok, method, path string, body any) *http.Response {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, ts.URL+path, r)
	if err != nil {
		t.Fatal(err)
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func waitOpTerminal(t *testing.T, ts *httptest.Server, tok, opID string) (store.Operation, []string) {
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
		t.Fatalf("events status = %d, want 200", resp.StatusCode)
	}
	var eventTypes []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if ev, ok := strings.CutPrefix(line, "event: "); ok {
			eventTypes = append(eventTypes, ev)
		}
	}

	opResp := doAPIJSON(t, ts, tok, http.MethodGet, "/api/v1/operations/"+opID, nil)
	defer opResp.Body.Close()
	var op store.Operation
	if err := json.NewDecoder(opResp.Body).Decode(&op); err != nil {
		t.Fatal(err)
	}
	return op, eventTypes
}

func TestAppPlanApplyCrossWorkflowSecretsExportAndRemove(t *testing.T) {
	orch, _, reg, ts, tok := newAppTestServer(t)

	const builtDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cliSpec := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers: []model.ContainerSpec{{
			Name:     "web",
			Image:    registry.Image("acme/prod/shop/web", builtDigest),
			Port:     8080,
			Replicas: 1,
			Env: map[string]string{
				"DB_URL": "${secrets.DB_URL}",
				"MODE":   "prod",
			},
		}},
		Routes: []model.Route{{
			Name:        "web",
			DefaultHost: true,
			Paths:       []model.RoutePath{{Path: "/", Container: "web"}},
		}},
	}

	// 1. CLI Plan (create)
	planResp := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/plan", server.AppPlanRequest{
		Spec:         cliSpec,
		SecretHashes: map[string]string{"DB_URL": model.SecretValueHash("postgres://v1")},
		NeedsBuilds:  true,
	})
	defer planResp.Body.Close()
	if planResp.StatusCode != http.StatusOK {
		t.Fatalf("plan status = %d, want 200", planResp.StatusCode)
	}
	var plan server.AppPlanResponse
	if err := json.NewDecoder(planResp.Body).Decode(&plan); err != nil {
		t.Fatal(err)
	}
	if plan.Action != "create" || plan.AppRevision != 0 || plan.ClusterRevision != 1 {
		t.Fatalf("plan = %+v", plan)
	}
	if !slices.Equal(plan.NodeArchitectures, []string{"amd64"}) {
		t.Fatalf("NodeArchitectures = %v, want [amd64]", plan.NodeArchitectures)
	}

	// 2. CLI Apply (with secret v1 + built image live tag)
	domain := plan.Domain
	applyResp := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    cliSpec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan.ClusterRevision,
		ExpectedAppRevision:     plan.AppRevision,
		IdempotencyKey:          "apply-1",
		Secrets:                 map[string]string{"DB_URL": "postgres://v1"},
		PlannedDomain:           &domain,
		PlannedArches:           plan.NodeArchitectures,
	})
	defer applyResp.Body.Close()
	if applyResp.StatusCode != http.StatusAccepted {
		t.Fatalf("apply status = %d, want 202", applyResp.StatusCode)
	}
	var op store.Operation
	if err := json.NewDecoder(applyResp.Body).Decode(&op); err != nil {
		t.Fatal(err)
	}
	finalOp, events := waitOpTerminal(t, ts, tok, op.ID)
	if finalOp.Status != store.OpSucceeded {
		t.Fatalf("op1 status = %s err=%q", finalOp.Status, finalOp.Error)
	}
	if !slices.Contains(events, "result") || !slices.Contains(events, "done") {
		t.Fatalf("events = %v, want result and done", events)
	}
	if !slices.Contains(reg.tagged, "acme/prod/shop/web@sha256:"+builtDigest) {
		t.Fatalf("registry tagged = %v, want live tag for built image", reg.tagged)
	}

	// 3. Console updates image/replicas WITHOUT re-sending DB_URL -> server preserves DB_URL="postgres://v1"
	consoleSpec := cliSpec
	consoleSpec.Containers = []model.ContainerSpec{{
		Name:     "web",
		Image:    "ghcr.io/acme/shop:2.0",
		Port:     8080,
		Replicas: 2,
		Env:      cliSpec.Containers[0].Env,
	}}
	apply2 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    consoleSpec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     1,
		IdempotencyKey:          "apply-2-console-edit",
	})
	defer apply2.Body.Close()
	if apply2.StatusCode != http.StatusAccepted {
		t.Fatalf("apply2 status = %d, want 202", apply2.StatusCode)
	}
	var op2 store.Operation
	_ = json.NewDecoder(apply2.Body).Decode(&op2)
	finalOp2, _ := waitOpTerminal(t, ts, tok, op2.ID)
	if finalOp2.Status != store.OpSucceeded {
		t.Fatalf("op2 status = %s err=%q", finalOp2.Status, finalOp2.Error)
	}
	storedSecrets, err := orch.AppSecrets(t.Context(), cliSpec.Ref())
	if err != nil || storedSecrets["DB_URL"] != "postgres://v1" {
		t.Fatalf("storedSecrets after Console edit = %v (err=%v), want DB_URL=postgres://v1", storedSecrets, err)
	}

	// 4. Console rotates DB_URL to v2
	apply3 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    consoleSpec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     2,
		IdempotencyKey:          "apply-3-rotate",
		Secrets:                 map[string]string{"DB_URL": "postgres://v2"},
	})
	defer apply3.Body.Close()
	var op3 store.Operation
	_ = json.NewDecoder(apply3.Body).Decode(&op3)
	finalOp3, _ := waitOpTerminal(t, ts, tok, op3.ID)
	if finalOp3.Status != store.OpSucceeded {
		t.Fatalf("op3 status = %s err=%q", finalOp3.Status, finalOp3.Error)
	}

	// 5. CLI plans with OLD local secret hash (v1) -> plan explicitly surfaces changed secret & Console drift!
	plan2Resp := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/plan", server.AppPlanRequest{
		Spec:         cliSpec,
		SecretHashes: map[string]string{"DB_URL": model.SecretValueHash("postgres://v1")},
	})
	defer plan2Resp.Body.Close()
	var plan2 server.AppPlanResponse
	if err := json.NewDecoder(plan2Resp.Body).Decode(&plan2); err != nil {
		t.Fatal(err)
	}
	if plan2.AppRevision != 3 || plan2.ExistingSource != model.AppSourceConsole {
		t.Fatalf("plan2 rev=%d source=%q, want 3 console", plan2.AppRevision, plan2.ExistingSource)
	}
	foundChangedSecret := false
	for _, sc := range plan2.SecretChanges {
		if sc.Key == "DB_URL" && sc.Action == server.SecretActionChanged {
			foundChangedSecret = true
		}
	}
	if !foundChangedSecret {
		t.Fatalf("plan2.SecretChanges = %+v, want DB_URL marked changed", plan2.SecretChanges)
	}
	if len(plan2.Changes) == 0 {
		t.Fatalf("expected plan2.Changes to surface Console image/replica drift")
	}

	// 6. Export app.yaml emits ${secrets.DB_URL}, never plaintext
	expResp := doAPIJSON(t, ts, tok, http.MethodGet, "/api/v1/apps/acme/prod/shop/export", nil)
	defer expResp.Body.Close()
	if expResp.StatusCode != http.StatusOK {
		t.Fatalf("export status = %d, want 200", expResp.StatusCode)
	}
	expBytes, _ := io.ReadAll(expResp.Body)
	expYAML := string(expBytes)
	if strings.Contains(expYAML, "postgres://v2") || !strings.Contains(expYAML, "${secrets.DB_URL}") {
		t.Fatalf("export YAML unexpected:\n%s", expYAML)
	}

	// 7. Re-plan & re-apply exported app with NO local secrets -> server retains & resolves DB_URL!
	plan3Resp := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/plan", server.AppPlanRequest{
		Spec: consoleSpec,
	})
	defer plan3Resp.Body.Close()
	var plan3 server.AppPlanResponse
	_ = json.NewDecoder(plan3Resp.Body).Decode(&plan3)
	if len(plan3.MissingSecrets) != 0 {
		t.Fatalf("plan3.MissingSecrets = %v, want empty (retained on server)", plan3.MissingSecrets)
	}
	foundRetained := false
	for _, sc := range plan3.SecretChanges {
		if sc.Key == "DB_URL" && sc.Action == server.SecretActionRetained {
			foundRetained = true
		}
	}
	if !foundRetained {
		t.Fatalf("plan3.SecretChanges = %+v, want DB_URL retained", plan3.SecretChanges)
	}

	// 8. Remove plan + remove apply
	reg.pushed = []registry.Pushed{{Repository: "acme/prod/shop/web", Tag: "live", Digest: "sha256:" + builtDigest}}
	rmPlanResp := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/acme/prod/shop/remove/plan", nil)
	defer rmPlanResp.Body.Close()
	if rmPlanResp.StatusCode != http.StatusOK {
		t.Fatalf("remove plan status = %d, want 200", rmPlanResp.StatusCode)
	}
	var rmPlan server.AppRemovePlanResponse
	_ = json.NewDecoder(rmPlanResp.Body).Decode(&rmPlan)
	if rmPlan.AppRevision != 3 || rmPlan.ClusterRevision != 1 || len(rmPlan.Pushed) != 1 {
		t.Fatalf("rmPlan = %+v", rmPlan)
	}

	rmResp := doAPIJSON(t, ts, tok, http.MethodDelete, "/api/v1/apps/acme/prod/shop", server.AppRemoveRequest{
		ExpectedClusterRevision: rmPlan.ClusterRevision,
		ExpectedAppRevision:     rmPlan.AppRevision,
		IdempotencyKey:          "rm-1",
	})
	defer rmResp.Body.Close()
	if rmResp.StatusCode != http.StatusAccepted {
		t.Fatalf("remove status = %d, want 202", rmResp.StatusCode)
	}
	var rmOp store.Operation
	_ = json.NewDecoder(rmResp.Body).Decode(&rmOp)
	finalRm, _ := waitOpTerminal(t, ts, tok, rmOp.ID)
	if finalRm.Status != store.OpSucceeded {
		t.Fatalf("rmOp status = %s err=%q", finalRm.Status, finalRm.Error)
	}
	if len(reg.removed) != 1 {
		t.Fatalf("reg.removed = %+v, want 1 removed image", reg.removed)
	}
	if _, err := orch.App(t.Context(), cliSpec.Ref()); !strings.Contains(err.Error(), "no such app") {
		t.Fatalf("expected app removed from orchestrator, err=%v", err)
	}
}

func TestAppApplyRejectsStaleRevisionsAndLiveConditionDrift(t *testing.T) {
	orch, st, _, ts, tok := newAppTestServer(t)

	spec := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "api",
		Containers: []model.ContainerSpec{{
			Name:     "web",
			Image:    "nginx:1",
			Port:     80,
			Replicas: 1,
		}},
	}

	// Wrong cluster_revision -> 409
	r1 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 99,
		ExpectedAppRevision:     0,
		IdempotencyKey:          "stale-cluster",
	})
	defer r1.Body.Close()
	if r1.StatusCode != http.StatusConflict {
		t.Fatalf("stale cluster rev status = %d, want 409", r1.StatusCode)
	}

	// Wrong app_revision -> 409
	r2 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     5,
		IdempotencyKey:          "stale-app",
	})
	defer r2.Body.Close()
	if r2.StatusCode != http.StatusConflict {
		t.Fatalf("stale app rev status = %d, want 409", r2.StatusCode)
	}

	// Concurrent live arch drift during local build (new arm64 node joined after plan) -> fails operation cleanly
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "w-arm",
		PrivateAddress: netip.MustParseAddr("10.0.0.11"),
		Architecture:   "arm64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	r3 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     0,
		IdempotencyKey:          "arch-drift",
		PlannedArches:           []string{"amd64"},
	})
	defer r3.Body.Close()
	if r3.StatusCode != http.StatusAccepted {
		t.Fatalf("arch drift apply status = %d, want 202", r3.StatusCode)
	}
	var op3 store.Operation
	_ = json.NewDecoder(r3.Body).Decode(&op3)
	final3, _ := waitOpTerminal(t, ts, tok, op3.ID)
	if final3.Status != store.OpFailed || !strings.Contains(final3.Error, "architectures") {
		t.Fatalf("arch drift op = %+v, want failed mentioning architectures", final3)
	}
	if _, err := st.GetApp(t.Context(), spec.Ref()); err == nil {
		t.Fatal("failed arch-drift deploy must not persist app in SQLite")
	}

	// Pull credentials resolved and never stored in plaintext in SQLite
	privSpec := spec
	privSpec.Name = "priv"
	privSpec.PullCredentials = []model.PullCredentialSpec{{
		Server:         "ghcr.io",
		Username:       "bot",
		PasswordSecret: "GHCR_TOKEN",
	}}
	r4 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    privSpec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     0,
		IdempotencyKey:          "priv-1",
		Secrets:                 map[string]string{"GHCR_TOKEN": "ghp_super_secret"},
	})
	defer r4.Body.Close()
	var op4 store.Operation
	_ = json.NewDecoder(r4.Body).Decode(&op4)
	final4, _ := waitOpTerminal(t, ts, tok, op4.ID)
	if final4.Status != store.OpSucceeded {
		t.Fatalf("priv deploy status = %s err=%q", final4.Status, final4.Error)
	}
	appRec, err := st.GetApp(t.Context(), privSpec.Ref())
	if err != nil {
		t.Fatal(err)
	}
	rawJSON, _ := json.Marshal(appRec)
	if strings.Contains(string(rawJSON), "ghp_super_secret") {
		t.Fatal("SQLite AppRecord leaked pull credential password")
	}
	if appRec.SecretHashes["GHCR_TOKEN"] != model.SecretValueHash("ghp_super_secret") {
		t.Fatalf("GHCR_TOKEN hash mismatch: %v", appRec.SecretHashes)
	}
	_ = appfile.Version
}

func TestAppApplyRecoversWhenLiveAppDeletedOutOfBand(t *testing.T) {
	orch, _, _, ts, tok := newAppTestServer(t)

	spec := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "recreate",
		Containers: []model.ContainerSpec{{
			Name:     "web",
			Image:    "nginx:1",
			Port:     80,
			Replicas: 1,
		}},
	}

	// Deploy initially.
	r1 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     0,
		IdempotencyKey:          "oob-1",
		PlannedAction:           "create",
	})
	var op1 store.Operation
	_ = json.NewDecoder(r1.Body).Decode(&op1)
	r1.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, op1.ID); final.Status != store.OpSucceeded {
		t.Fatalf("initial deploy = %+v", final)
	}

	// Delete live orchestrator app out-of-band while SQLite record remains.
	if err := orch.Remove(t.Context(), spec.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	pResp := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/plan", server.AppPlanRequest{Spec: spec})
	var plan server.AppPlanResponse
	_ = json.NewDecoder(pResp.Body).Decode(&plan)
	pResp.Body.Close()
	if pResp.StatusCode != http.StatusOK {
		t.Fatalf("plan status = %d, want 200", pResp.StatusCode)
	}

	r2 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan.ClusterRevision,
		ExpectedAppRevision:     plan.AppRevision,
		IdempotencyKey:          "oob-2",
		PlannedAction:           plan.Action,
	})
	var op2 store.Operation
	_ = json.NewDecoder(r2.Body).Decode(&op2)
	r2.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, op2.ID); final.Status != store.OpSucceeded {
		t.Fatalf("recreate deploy failed: %+v", final)
	}
	if _, err := orch.App(t.Context(), spec.Ref()); err != nil {
		t.Fatalf("expected live app recreated, err=%v", err)
	}
}

func TestRemoveAppPreservesZotImagesOnClusterFailureAndCleansOrphanSQLiteRecord(t *testing.T) {
	orch, st, reg, ts, tok := newAppTestServer(t)

	spec := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "rmorder",
		Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1", Port: 80, Replicas: 1}},
	}
	r1 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: spec, Source: model.AppSourceCLI, ExpectedClusterRevision: 1, ExpectedAppRevision: 0, IdempotencyKey: "rmo-1",
	})
	var op1 store.Operation
	_ = json.NewDecoder(r1.Body).Decode(&op1)
	r1.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, op1.ID); final.Status != store.OpSucceeded {
		t.Fatalf("initial deploy = %+v", final)
	}

	// If cluster.Remove fails, Zot images must NOT be deleted.
	reg.pushed = []registry.Pushed{{Repository: "acme/prod/rmorder/web", Tag: "live", Digest: "sha256:" + strings.Repeat("b", 64)}}
	orch.Fail("Remove", io.ErrUnexpectedEOF)
	rFail := doAPIJSON(t, ts, tok, http.MethodDelete, "/api/v1/apps/acme/prod/rmorder", server.AppRemoveRequest{
		ExpectedClusterRevision: 1, ExpectedAppRevision: 1, IdempotencyKey: "rmo-fail",
	})
	var opFail store.Operation
	_ = json.NewDecoder(rFail.Body).Decode(&opFail)
	rFail.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, opFail.ID); final.Status != store.OpFailed {
		t.Fatalf("expected remove failure, got %+v", final)
	}
	if len(reg.removed) != 0 {
		t.Fatalf("RemoveApp deleted Zot images before cluster.Remove succeeded: %+v", reg.removed)
	}
	orch.Fail("Remove", nil)

	// Delete live orchestrator app out-of-band while SQLite record + Zot images remain,
	// then run PlanRemoveApp -> RemoveApp with PlannedApp (CLI path) -> must succeed and clean both!
	if err := orch.Remove(t.Context(), spec.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	pResp := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/acme/prod/rmorder/remove/plan", nil)
	var rmPlan server.AppRemovePlanResponse
	_ = json.NewDecoder(pResp.Body).Decode(&rmPlan)
	pResp.Body.Close()
	if pResp.StatusCode != http.StatusOK {
		t.Fatalf("remove plan on orphan status = %d, want 200", pResp.StatusCode)
	}
	planned := rmPlan.App
	rClean := doAPIJSON(t, ts, tok, http.MethodDelete, "/api/v1/apps/acme/prod/rmorder", server.AppRemoveRequest{
		ExpectedClusterRevision: rmPlan.ClusterRevision,
		ExpectedAppRevision:     rmPlan.AppRevision,
		IdempotencyKey:          "rmo-clean",
		PlannedApp:              &planned,
		PlannedPushed:           rmPlan.Pushed,
		HasPlannedPushed:        true,
	})
	var opClean store.Operation
	_ = json.NewDecoder(rClean.Body).Decode(&opClean)
	rClean.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, opClean.ID); final.Status != store.OpSucceeded {
		t.Fatalf("orphan remove failed: %+v", final)
	}
	if _, err := st.GetApp(t.Context(), spec.Ref()); err != store.ErrNotFound {
		t.Fatalf("expected SQLite record deleted, err=%v", err)
	}
	if len(reg.removed) != 1 {
		t.Fatalf("expected orphaned Zot image removed, got %+v", reg.removed)
	}
}

func TestStaleRemoveRequestCannotDeleteRecreatedApp(t *testing.T) {
	orch, st, _, ts, tok := newAppTestServer(t)
	ctx := t.Context()

	specV1 := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "reborn",
		Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1", Port: 80, Replicas: 1}},
	}
	r1 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: specV1, Source: model.AppSourceCLI, ExpectedClusterRevision: 1, ExpectedAppRevision: 0, IdempotencyKey: "reborn-create-1",
	})
	var op1 store.Operation
	_ = json.NewDecoder(r1.Body).Decode(&op1)
	r1.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, op1.ID); final.Status != store.OpSucceeded {
		t.Fatalf("initial deploy = %+v", final)
	}
	rDel := doAPIJSON(t, ts, tok, http.MethodDelete, "/api/v1/apps/acme/prod/reborn", server.AppRemoveRequest{
		ExpectedClusterRevision: 1, ExpectedAppRevision: 1, IdempotencyKey: "reborn-del-1",
	})
	var opDel store.Operation
	_ = json.NewDecoder(rDel.Body).Decode(&opDel)
	rDel.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, opDel.ID); final.Status != store.OpSucceeded {
		t.Fatalf("delete = %+v", final)
	}

	specV2 := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "reborn",
		Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:2", Port: 80, Replicas: 1}},
	}
	r2 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: specV2, Source: model.AppSourceCLI, ExpectedClusterRevision: 1, ExpectedAppRevision: 0, IdempotencyKey: "reborn-create-2",
	})
	var op2 store.Operation
	_ = json.NewDecoder(r2.Body).Decode(&op2)
	r2.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, op2.ID); final.Status != store.OpSucceeded {
		t.Fatalf("recreate deploy = %+v", final)
	}
	recreatedRec, err := st.GetApp(ctx, specV2.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if recreatedRec.Revision != 2 {
		t.Fatalf("recreated app revision = %d, want 2", recreatedRec.Revision)
	}

	rStale := doAPIJSON(t, ts, tok, http.MethodDelete, "/api/v1/apps/acme/prod/reborn", server.AppRemoveRequest{
		ExpectedClusterRevision: 1, ExpectedAppRevision: 1, IdempotencyKey: "reborn-stale-del",
	})
	rStale.Body.Close()
	if rStale.StatusCode != http.StatusConflict {
		t.Fatalf("stale remove status = %d, want 409 Conflict", rStale.StatusCode)
	}
	if _, err := orch.App(ctx, specV2.Ref()); err != nil {
		t.Fatalf("recreated live app was deleted by stale remove: %v", err)
	}
	if rec, err := st.GetApp(ctx, specV2.Ref()); err != nil || rec.Spec.Containers[0].Image != "nginx:2" {
		t.Fatalf("recreated SQLite record damaged: rec=%+v err=%v", rec, err)
	}

	stalePlanned := model.AppState{
		Containers: []string{"web"},
		Images:     []string{"nginx:1"},
	}
	rImgDrift := doAPIJSON(t, ts, tok, http.MethodDelete, "/api/v1/apps/acme/prod/reborn", server.AppRemoveRequest{
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     2,
		IdempotencyKey:          "reborn-img-drift",
		PlannedApp:              &stalePlanned,
	})
	var opImgDrift store.Operation
	_ = json.NewDecoder(rImgDrift.Body).Decode(&opImgDrift)
	rImgDrift.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, opImgDrift.ID); final.Status != store.OpFailed || !strings.Contains(final.Error, "changed meanwhile") {
		t.Fatalf("image-drift remove = %+v, want failed with changed meanwhile", final)
	}
	if _, err := orch.App(ctx, specV2.Ref()); err != nil {
		t.Fatalf("live app deleted despite image drift: %v", err)
	}
}

func TestRemoveAppMissingLiveWithZeroRevPreservesRegistryImages(t *testing.T) {
	_, _, reg, ts, tok := newAppTestServer(t)
	reg.pushed = []registry.Pushed{{Repository: "acme/prod/ghost/web", Tag: "live", Digest: "sha256:" + strings.Repeat("c", 64)}}

	r := doAPIJSON(t, ts, tok, http.MethodDelete, "/api/v1/apps/acme/prod/ghost", server.AppRemoveRequest{
		ExpectedClusterRevision: 1, ExpectedAppRevision: 0, IdempotencyKey: "ghost-rm",
	})
	var op store.Operation
	_ = json.NewDecoder(r.Body).Decode(&op)
	r.Body.Close()
	if final, _ := waitOpTerminal(t, ts, tok, op.ID); final.Status != store.OpFailed {
		t.Fatalf("remove of nonexistent app = %+v, want failed", final)
	}
	if len(reg.removed) != 0 {
		t.Fatalf("RemoveApp deleted registry images for nonexistent app: %+v", reg.removed)
	}
}

func TestRegistryTagLiveFailureDoesNotLeaveSQLiteBehindLiveDeployAndSecrets(t *testing.T) {
	orch, st, reg, ts, tok := newAppTestServer(t)
	ctx := t.Context()

	digest := strings.Repeat("a", 64)
	spec := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "tagfail",
		Containers: []model.ContainerSpec{{
			Name:     "web",
			Image:    registry.Image("acme/prod/tagfail/web", digest),
			Port:     80,
			Replicas: 1,
			Env:      map[string]string{"TOKEN": "${secrets.API_KEY}"},
		}},
	}
	reg.tagErr = errors.New("zot tag write failed")

	r1 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    spec,
		Secrets:                 map[string]string{"API_KEY": "super-secret-v1"},
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     0,
		IdempotencyKey:          "tagfail-1",
	})
	var op store.Operation
	_ = json.NewDecoder(r1.Body).Decode(&op)
	r1.Body.Close()
	final, _ := waitOpTerminal(t, ts, tok, op.ID)
	if final.Status != store.OpFailed || !strings.Contains(final.Error, "zot tag write failed") {
		t.Fatalf("expected failed op with tag error, got %+v", final)
	}

	if _, err := orch.App(ctx, spec.Ref()); err != nil {
		t.Fatalf("live app missing: %v", err)
	}
	rec, err := st.GetApp(ctx, spec.Ref())
	if err != nil {
		t.Fatalf("SQLite missing app record after TagLive failure: %v", err)
	}
	if rec.Revision != 1 || rec.Spec.Containers[0].Image != spec.Containers[0].Image {
		t.Fatalf("SQLite app record behind live deploy: %+v", rec)
	}
	if rec.SecretHashes["API_KEY"] != model.SecretValueHash("super-secret-v1") {
		t.Fatalf("SQLite secret hash behind live secrets: %+v", rec.SecretHashes)
	}

	reg.tagErr = nil
	r2 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     rec.Revision,
		IdempotencyKey:          "tagfail-retry",
	})
	var op2 store.Operation
	_ = json.NewDecoder(r2.Body).Decode(&op2)
	r2.Body.Close()
	if final2, _ := waitOpTerminal(t, ts, tok, op2.ID); final2.Status != store.OpSucceeded {
		t.Fatalf("retry deploy after TagLive recovery failed: %+v", final2)
	}
	if len(reg.tagged) != 1 {
		t.Fatalf("expected :live tagged on retry, got %v", reg.tagged)
	}
}

func TestAppApplyAndPlanValidatePlannedActionAndPreserveUnusedSecrets(t *testing.T) {
	_, _, _, ts, tok := newAppTestServer(t)

	spec := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "keepsec",
		Containers: []model.ContainerSpec{{
			Name: "web", Image: "nginx:1", Port: 80, Replicas: 1,
			Env: map[string]string{"DB_URL": "${secrets.DB_URL}"},
		}},
	}
	rBad := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: spec, Source: model.AppSourceCLI, ExpectedClusterRevision: 1, ExpectedAppRevision: 0,
		PlannedAction: "invalid-action",
	})
	rBad.Body.Close()
	if rBad.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid planned_action status = %d, want 400", rBad.StatusCode)
	}

	r1 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: spec, Source: model.AppSourceConsole, ExpectedClusterRevision: 1, ExpectedAppRevision: 0,
		Secrets: map[string]string{"DB_URL": "postgres://v1"}, PlannedAction: "create",
	})
	var op1 store.Operation
	_ = json.NewDecoder(r1.Body).Decode(&op1)
	r1.Body.Close()
	if fin, _ := waitOpTerminal(t, ts, tok, op1.ID); fin.Status != store.OpSucceeded {
		t.Fatalf("create = %+v", fin)
	}

	noRefSpec := spec
	noRefSpec.Containers = []model.ContainerSpec{{Name: "web", Image: "nginx:1", Port: 80, Replicas: 1}}
	pKeep := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/plan", server.AppPlanRequest{
		Spec: noRefSpec, PreserveUnusedSecrets: true,
	})
	var planKeep server.AppPlanResponse
	_ = json.NewDecoder(pKeep.Body).Decode(&planKeep)
	pKeep.Body.Close()
	for _, sc := range planKeep.SecretChanges {
		if sc.Key == "DB_URL" && sc.Action == server.SecretActionRemoved {
			t.Fatalf("PlanApp(PreserveUnusedSecrets: true) marked DB_URL removed: %+v", planKeep.SecretChanges)
		}
	}
}

type failCommitIntentStore struct {
	store.Store
	failCommit atomic.Int32
}

func (s *failCommitIntentStore) CommitAppIntent(ctx context.Context, rec store.AppRecord, expectedRevision int64, operationID string) (store.AppRecord, error) {
	if s.failCommit.Load() > 0 {
		s.failCommit.Add(-1)
		return store.AppRecord{}, errors.New("injected SQLite failure after cluster deploy")
	}
	return s.Store.CommitAppIntent(ctx, rec, expectedRevision, operationID)
}

func TestAppDeployMetadataFailureLeavesRecoverableIntentAndPlanReadsLiveSecrets(t *testing.T) {
	t.Parallel()
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(t.TempDir(), "intent-recovery.db")
	rawStore, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	wrapped := &failCommitIntentStore{Store: rawStore}
	wrapped.failCommit.Store(1)

	svc := server.NewServiceWithOptions(orch, wrapped, "boot-intent-1")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	spec := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "pay",
		Containers: []model.ContainerSpec{{
			Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1,
			Env: map[string]string{"API_KEY": "${secrets.API_KEY}"},
		}},
	}
	op, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Spec: spec, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 0,
		Secrets: map[string]string{"API_KEY": "live-secret-v1"},
	})
	if err != nil {
		t.Fatalf("ApplyApp: %v", err)
	}
	ch, unsub, _ := svc.SubscribeOperation(t.Context(), op.ID, 0)
	for range ch {
	}
	unsub()
	gotOp, _ := svc.GetOperation(t.Context(), op.ID)
	if gotOp.Status != store.OpFailed {
		t.Fatalf("op status after CommitAppIntent failure = %q, want failed", gotOp.Status)
	}

	ref := spec.Ref()
	if _, err := rawStore.GetAppIntent(t.Context(), ref); err != nil {
		t.Fatalf("expected pending AppIntent after CommitAppIntent failure, got %v", err)
	}
	plan, err := svc.PlanApp(t.Context(), server.AppPlanRequest{
		Spec:         spec,
		SecretHashes: map[string]string{"API_KEY": model.SecretValueHash("live-secret-v1")},
	})
	if err != nil {
		t.Fatalf("PlanApp after intent failure: %v", err)
	}
	if plan.Action != "update" || plan.AppRevision != 1 {
		t.Fatalf("PlanApp after reconciliation = (action=%q, rev=%d), want (update, 1)", plan.Action, plan.AppRevision)
	}
	for _, sc := range plan.SecretChanges {
		if sc.Key == "API_KEY" && sc.Action != server.SecretActionUnchanged {
			t.Fatalf("API_KEY secret action = %q, want unchanged (must see live secret hash)", sc.Action)
		}
	}
	if _, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Spec: spec, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 0,
	}); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("stale ApplyApp(rev=0) after reconciled intent = %v, want ErrAppRevisionMismatch", err)
	}

	specV2 := spec
	specV2.Containers = []model.ContainerSpec{{
		Name: "web", Image: "nginx:1.28", Port: 80, Replicas: 1,
		Env: map[string]string{"API_KEY": "${secrets.API_KEY}"},
	}}
	wrapped.failCommit.Store(1)
	op2, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Spec: specV2, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 1,
		Secrets: map[string]string{"API_KEY": "live-secret-v2"},
	})
	if err != nil {
		t.Fatalf("second ApplyApp: %v", err)
	}
	ch2, unsub2, _ := svc.SubscribeOperation(t.Context(), op2.ID, 0)
	for range ch2 {
	}
	unsub2()
	if _, err := rawStore.GetAppIntent(t.Context(), ref); err != nil {
		t.Fatalf("expected pending AppIntent after v2 CommitAppIntent failure, got %v", err)
	}

	svcRestarted := server.NewServiceWithOptions(orch, rawStore, "boot-intent-restart")
	t.Cleanup(func() { svcRestarted.Shutdown(context.Background()) })
	if err := svcRestarted.ReconcilePendingAppIntents(t.Context()); err != nil {
		t.Fatalf("ReconcilePendingAppIntents: %v", err)
	}
	recV2, err := rawStore.GetApp(t.Context(), ref)
	if err != nil || recV2.Revision != 2 || recV2.Spec.Containers[0].Image != "nginx:1.28" {
		t.Fatalf("reconciled v2 record = (%+v, %v), want rev 2 / nginx:1.28", recV2, err)
	}
	if recV2.SecretHashes["API_KEY"] != model.SecretValueHash("live-secret-v2") {
		t.Fatalf("reconciled v2 secret hash = %q, want live-secret-v2 hash", recV2.SecretHashes["API_KEY"])
	}
}

func TestIdempotencyKeyConflictAcrossTargetsAndPayloads(t *testing.T) {
	t.Parallel()
	orch, _, _, ts, tok := newAppTestServer(t)

	specA := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "app-a",
		Containers: []model.ContainerSpec{{
			Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1,
			Env: map[string]string{"SECRET_A": "${secrets.SECRET_A}"},
		}},
	}
	specB := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "app-b",
		Containers: []model.ContainerSpec{{
			Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1,
			Env: map[string]string{"SECRET_B": "${secrets.SECRET_B}"},
		}},
	}
	r1 := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: specA, Source: model.AppSourceCLI, ExpectedClusterRevision: 1, ExpectedAppRevision: 0,
		Secrets: map[string]string{"SECRET_A": "val-a"}, IdempotencyKey: "shared-key-1",
	})
	var op1 store.Operation
	_ = json.NewDecoder(r1.Body).Decode(&op1)
	r1.Body.Close()
	if r1.StatusCode != http.StatusAccepted {
		t.Fatalf("first apply = %d, want 202", r1.StatusCode)
	}
	if fin, _ := waitOpTerminal(t, ts, tok, op1.ID); fin.Status != store.OpSucceeded {
		t.Fatalf("op1 = %+v", fin)
	}

	rDiffApp := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: specB, Source: model.AppSourceCLI, ExpectedClusterRevision: 1, ExpectedAppRevision: 0,
		Secrets: map[string]string{"SECRET_B": "val-b"}, IdempotencyKey: "shared-key-1",
	})
	rDiffApp.Body.Close()
	if rDiffApp.StatusCode != http.StatusConflict {
		t.Fatalf("same key for app-b = %d, want 409", rDiffApp.StatusCode)
	}
	if secsB, _ := orch.AppSecrets(t.Context(), specB.Ref()); len(secsB) != 0 {
		t.Fatalf("app-b secrets written on idempotency conflict: %+v", secsB)
	}

	rDiffPayload := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: specA, Source: model.AppSourceCLI, ExpectedClusterRevision: 1, ExpectedAppRevision: 0,
		Secrets: map[string]string{"SECRET_A": "val-a-changed"}, IdempotencyKey: "shared-key-1",
	})
	rDiffPayload.Body.Close()
	if rDiffPayload.StatusCode != http.StatusConflict {
		t.Fatalf("same key with changed secret = %d, want 409", rDiffPayload.StatusCode)
	}

	rDup := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/apps/apply", server.AppApplyRequest{
		Spec: specA, Source: model.AppSourceCLI, ExpectedClusterRevision: 1, ExpectedAppRevision: 0,
		Secrets: map[string]string{"SECRET_A": "val-a"}, IdempotencyKey: "shared-key-1",
	})
	var opDup store.Operation
	_ = json.NewDecoder(rDup.Body).Decode(&opDup)
	rDup.Body.Close()
	if rDup.StatusCode != http.StatusOK || opDup.ID != op1.ID {
		t.Fatalf("identical retry = (%d, %q), want (200, %q)", rDup.StatusCode, opDup.ID, op1.ID)
	}
}

type pendingNodesCaptureOrch struct {
	*orchestratortest.Fake
	mu          sync.Mutex
	seenPending [][]model.Node
	seenApps    []model.App
}

func (o *pendingNodesCaptureOrch) Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	o.mu.Lock()
	if pending, ok := orchestrator.PendingNodes(ctx); ok {
		o.seenPending = append(o.seenPending, pending)
	}
	o.seenApps = append(o.seenApps, app)
	o.mu.Unlock()
	return o.Fake.Deploy(ctx, app, tell)
}

func TestDeployAttachesActivePendingNodesToOrchestratorContext(t *testing.T) {
	t.Parallel()
	base := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := base.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	orch := &pendingNodesCaptureOrch{Fake: base}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "pending-ctx.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	svc := server.NewServiceWithOptions(orch, st, "boot-pending-ctx")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	if err := st.CreateJoinToken(t.Context(), store.JoinTokenRecord{
		ID:               "jt-pending-1",
		SecretHash:       [32]byte{1, 2, 3, 4},
		BootstrapTokenID: "bt-1",
		NodeName:         "worker2",
		PrivateAddress: "10.0.0.22",
		PublicAddress:  "198.51.100.22",
		Status:         store.JoinTokenPrepared,
		CreatedAt:      time.Now().UTC(),
		ExpiresAt:      time.Now().UTC().Add(15 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	op, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Spec: model.AppSpec{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
		},
		Source: model.AppSourceCLI,
	})
	if err != nil {
		t.Fatalf("ApplyApp: %v", err)
	}
	ch, unsub, _ := svc.SubscribeOperation(t.Context(), op.ID, 0)
	for range ch {
	}
	unsub()

	orch.mu.Lock()
	defer orch.mu.Unlock()
	if len(orch.seenPending) != 1 || len(orch.seenPending[0]) != 1 || orch.seenPending[0][0].Name != "worker2" || orch.seenPending[0][0].PrivateAddress.String() != "10.0.0.22" {
		t.Fatalf("Deploy pending nodes context = %+v, want [worker2@10.0.0.22]", orch.seenPending)
	}
}

func TestAppApplyResolvesUppercaseSchemePullCredentials(t *testing.T) {
	t.Parallel()
	base := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := base.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	orch := &pendingNodesCaptureOrch{Fake: base}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "pull-creds.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	svc := server.NewServiceWithOptions(orch, st, "boot-pull-creds")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	spec := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "priv",
		Containers: []model.ContainerSpec{{Name: "web", Image: "ghcr.io/acme/web:v1", Port: 80, Replicas: 1}},
		PullCredentials: []model.PullCredentialSpec{{
			Server: "GHCR.IO", Username: "u1", PasswordSecret: "GHCR_TOKEN",
		}},
	}
	op, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Spec: spec, Source: model.AppSourceCLI, Secrets: map[string]string{"GHCR_TOKEN": "tok-1"},
	})
	if err != nil {
		t.Fatalf("ApplyApp(1): %v", err)
	}
	ch, unsub, _ := svc.SubscribeOperation(t.Context(), op.ID, 0)
	for range ch {
	}
	unsub()

	spec2 := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "priv",
		Containers: []model.ContainerSpec{{Name: "web", Image: "ghcr.io/acme/web:v2", Port: 80, Replicas: 1}},
	}
	op2, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Spec: spec2, Source: model.AppSourceCLI, ExpectedAppRevision: 1,
	})
	if err != nil {
		t.Fatalf("ApplyApp(2): %v", err)
	}
	ch2, unsub2, _ := svc.SubscribeOperation(t.Context(), op2.ID, 0)
	for range ch2 {
	}
	unsub2()

	orch.mu.Lock()
	defer orch.mu.Unlock()
	if len(orch.seenApps) != 2 {
		t.Fatalf("seenApps = %d, want 2", len(orch.seenApps))
	}
	gotCreds := orch.seenApps[1].RegistryCredentials
	if len(gotCreds) != 1 || gotCreds[0].Password != "tok-1" {
		t.Fatalf("carried resolved RegistryCredentials = %+v, want password tok-1", gotCreds)
	}
}
