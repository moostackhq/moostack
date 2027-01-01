package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func newGitDeployTestServer(t *testing.T) (*orchestratortest.Fake, *sqlite.Store, *fakeRegistryClient, *server.Server, *httptest.Server, *httptest.Server, string) {
	t.Helper()
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "cp-1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.1.2"),
		Architecture:   "amd64",
		MemoryMiB:      1974,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.ServeDefaultHostsUnder(t.Context(), "c1.example.com"); err != nil {
		t.Fatal(err)
	}

	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	reg := &fakeRegistryClient{handler: ggcrregistry.New()}
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(t.Context(), "test-operator", time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	var builderSrv *httptest.Server
	svc := server.NewServiceWithOptions(orch, st, "boot-git-test",
		server.WithRegistry(reg),
		server.WithBuilderEndpoint(func() string {
			if builderSrv != nil {
				return builderSrv.URL
			}
			return ""
		}),
	)
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	srv := server.New(svc, authSvc)
	apiSrv := httptest.NewServer(srv)
	t.Cleanup(apiSrv.Close)
	builderSrv = httptest.NewServer(srv.BuilderHandler())
	t.Cleanup(builderSrv.Close)

	return orch, st, reg, srv, apiSrv, builderSrv, tok
}

func TestBuilderProxyTokenScopingAndIsolation(t *testing.T) {
	t.Parallel()

	_, _, _, srv, _, builderSrv, apiTok := newGitDeployTestServer(t)

	resp, err := http.Get(builderSrv.URL + "/v2/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /v2/ = %d, want 401", resp.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodGet, builderSrv.URL+"/v2/", nil)
	req.Header.Set("Authorization", "Bearer "+apiTok)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("operator API token on builder proxy = %d, want 401", resp.StatusCode)
	}

	bldTok, revoke := srv.BuilderTokens().Mint("bld-scope", []string{"acme/prod/shop/web"}, "", 5*time.Minute)
	defer revoke()

	for _, p := range []string{"/api/v1/healthz", "/api/v1/apps", "/console/"} {
		r, _ := http.NewRequest(http.MethodGet, builderSrv.URL+p, nil)
		r.Header.Set("Authorization", "Bearer "+bldTok)
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s on builder listener = %d, want 404", p, res.StatusCode)
		}
	}

	r, _ := http.NewRequest(http.MethodPost, builderSrv.URL+"/v2/acme/prod/shop/web/blobs/uploads/", nil)
	r.Header.Set("Authorization", "Bearer "+bldTok)
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("POST allowed repo upload = %d, want 202", res.StatusCode)
	}

	r, _ = http.NewRequest(http.MethodPost, builderSrv.URL+"/v2/acme/prod/other/web/blobs/uploads/", nil)
	r.Header.Set("Authorization", "Bearer "+bldTok)
	res, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("POST cross-repo upload = %d, want 403", res.StatusCode)
	}

	r, _ = http.NewRequest(http.MethodGet, builderSrv.URL+"/v2/acme/prod/shop/web/blobs/sha256:"+strings.Repeat("a", 64), nil)
	r.Header.Set("Authorization", "Bearer "+bldTok)
	res, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("GET blob on builder push proxy = %d, want 403", res.StatusCode)
	}

	r, _ = http.NewRequest(http.MethodDelete, builderSrv.URL+"/v2/acme/prod/shop/web/manifests/sha256:"+strings.Repeat("a", 64), nil)
	r.Header.Set("Authorization", "Bearer "+bldTok)
	res, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("DELETE manifest = %d, want 403", res.StatusCode)
	}

	r, _ = http.NewRequest(http.MethodPost, builderSrv.URL+"/internal/builds/bld-other/result", strings.NewReader(`{}`))
	r.Header.Set("Authorization", "Bearer "+bldTok)
	res, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("POST mismatched build result = %d, want 403", res.StatusCode)
	}

	revoke()
	r, _ = http.NewRequest(http.MethodGet, builderSrv.URL+"/v2/", nil)
	r.Header.Set("Authorization", "Bearer "+bldTok)
	res, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked token = %d, want 401", res.StatusCode)
	}
}

func TestGitDeployEndToEndWithPrivateTokenSSELogsAndRebuild(t *testing.T) {
	t.Parallel()

	orch, _, reg, _, apiSrv, builderSrv, apiTok := newGitDeployTestServer(t)

	digestHex := strings.Repeat("b", 64)
	imgRef := registry.Name + "/acme/prod/shop/web@sha256:" + digestHex
	var buildCalls int
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
		buildCalls++
		if spec.MemoryLimitMiB != 768 || spec.MaxParallelism != 1 {
			t.Errorf("2GB node limits = mem:%d par:%d, want 768/1", spec.MemoryLimitMiB, spec.MaxParallelism)
		}
		if spec.Credentials == nil || spec.Credentials.Token != "ghp_private_secret_123" {
			t.Errorf("expected private git token in build spec, got %v", spec.Credentials)
		}
		onLog("[git-clone] checked out main")
		onLog("[buildkit] built image successfully")

		body, _ := json.Marshal(builder.BuildResultReport{
			BuiltImages:  map[string]string{"web": imgRef},
			Architecture: spec.Architecture,
		})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, builderSrv.URL+"/internal/builds/"+spec.BuildID+"/result", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+spec.PushToken)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return model.BuildJobResult{}, err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /internal/builds/%s/result = %d, want 200", spec.BuildID, resp.StatusCode)
		}
		return model.BuildJobResult{ExitCode: 0}, nil
	}

	deployReq := server.GitDeployRequest{
		Git: model.GitSourceSpec{
			URL:          "https://github.com/acme/shop.git",
			Ref:          "main",
			Mode:         model.GitBuildRailpack,
			AuthKind:     model.GitAuthToken,
			AuthUsername: "x-access-token",
		},
		GitSecret: "ghp_private_secret_123",
		Spec: &model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "shop",
			Containers: []model.ContainerSpec{
				{Name: "web", Port: 3000, Replicas: 1},
			},
			Routes: []model.Route{
				{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
		},
		Source: model.AppSourceConsole,
	}
	raw, _ := json.Marshal(deployReq)
	req, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/deploy", bytes.NewReader(raw))
	req.Header.Set("Authorization", "Bearer "+apiTok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/v1/apps/git/deploy = %d: %s", resp.StatusCode, respBody)
	}
	var op store.Operation
	if err := json.Unmarshal(respBody, &op); err != nil {
		t.Fatal(err)
	}

	sseReq, _ := http.NewRequest(http.MethodGet, apiSrv.URL+"/api/v1/operations/"+op.ID+"/events", nil)
	sseReq.Header.Set("Authorization", "Bearer "+apiTok)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	sseBytes, _ := io.ReadAll(sseResp.Body)
	sseResp.Body.Close()
	sseText := string(sseBytes)
	if !strings.Contains(sseText, "event: build_log") || !strings.Contains(sseText, "[buildkit] built image successfully") {
		t.Fatalf("SSE stream missing build_log events:\n%s", sseText)
	}
	if !strings.Contains(sseText, "event: done") {
		t.Fatalf("SSE stream did not complete with done:\n%s", sseText)
	}

	reg.mu.Lock()
	tagged := append([]string(nil), reg.tagged...)
	reg.mu.Unlock()
	if len(tagged) != 1 || tagged[0] != "acme/prod/shop/web@sha256:"+digestHex {
		t.Fatalf("tagged = %v", tagged)
	}

	expReq, _ := http.NewRequest(http.MethodGet, apiSrv.URL+"/api/v1/apps/acme/prod/shop/export", nil)
	expReq.Header.Set("Authorization", "Bearer "+apiTok)
	expResp, err := http.DefaultClient.Do(expReq)
	if err != nil {
		t.Fatal(err)
	}
	expBody, _ := io.ReadAll(expResp.Body)
	expResp.Body.Close()
	if strings.Contains(string(expBody), "ghp_private_secret_123") {
		t.Fatal("app export leaked plaintext git token!")
	}

	rebReq, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/acme/prod/shop/rebuild", strings.NewReader(`{"ref":"v2.0.0"}`))
	rebReq.Header.Set("Authorization", "Bearer "+apiTok)
	rebReq.Header.Set("Content-Type", "application/json")
	rebResp, err := http.DefaultClient.Do(rebReq)
	if err != nil {
		t.Fatal(err)
	}
	rebBody, _ := io.ReadAll(rebResp.Body)
	rebResp.Body.Close()
	if rebResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /rebuild = %d: %s", rebResp.StatusCode, rebBody)
	}
	var op2 store.Operation
	_ = json.Unmarshal(rebBody, &op2)
	sseReq2, _ := http.NewRequest(http.MethodGet, apiSrv.URL+"/api/v1/operations/"+op2.ID+"/events", nil)
	sseReq2.Header.Set("Authorization", "Bearer "+apiTok)
	sseResp2, err := http.DefaultClient.Do(sseReq2)
	if err != nil {
		t.Fatal(err)
	}
	sseBytes2, _ := io.ReadAll(sseResp2.Body)
	sseResp2.Body.Close()
	if !strings.Contains(string(sseBytes2), "event: done") {
		t.Fatalf("rebuild operation did not succeed:\n%s", sseBytes2)
	}
	if buildCalls != 2 {
		t.Errorf("buildCalls = %d, want 2", buildCalls)
	}

	resReq, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/registry/v2/moostack-builds/evil/blobs/uploads/", nil)
	resReq.Header.Set("Authorization", "Bearer "+apiTok)
	resResp, err := http.DefaultClient.Do(resReq)
	if err != nil {
		t.Fatal(err)
	}
	resResp.Body.Close()
	if resResp.StatusCode != http.StatusForbidden {
		t.Errorf("OCI proxy push to moostack-builds = %d, want 403", resResp.StatusCode)
	}

	nfReq, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/acme/prod/missing/rebuild", nil)
	nfReq.Header.Set("Authorization", "Bearer "+apiTok)
	nfResp, err := http.DefaultClient.Do(nfReq)
	if err != nil {
		t.Fatal(err)
	}
	nfResp.Body.Close()
	if nfResp.StatusCode != http.StatusNotFound {
		t.Errorf("POST /rebuild unknown app = %d, want 404", nfResp.StatusCode)
	}
}

func TestGitDeployAppFileCronFromResolvesContainerImage(t *testing.T) {
	t.Parallel()

	orch, st, _, svc, apiSrv, _, apiTok := newGitDeployTestServer(t)

	builtRef := registry.Name + "/acme/prod/cronapp/web@sha256:" + strings.Repeat("c", 64)
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
		_ = svc.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
			Spec: &model.AppSpec{
				Project:     "acme",
				Environment: "prod",
				Name:        "cronapp",
				Containers:  []model.ContainerSpec{{Name: "web", Port: 8080, Replicas: 1}},
				Cron:        []model.CronSpec{{Name: "nightly", Schedule: "0 3 * * *", Command: []string{"/app", "run"}}},
			},
			CronFrom:    map[string]string{"nightly": "web"},
			BuiltImages: map[string]string{"web": builtRef},
		})
		return model.BuildJobResult{}, nil
	}

	payload, _ := json.Marshal(server.GitDeployRequest{
		Git:    model.GitSourceSpec{URL: "https://github.com/acme/cronapp.git", Mode: model.GitBuildAppFile},
		Source: model.AppSourceCLI,
	})
	req, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/deploy", bytes.NewReader(payload))
	req.Header.Set("Authorization", "Bearer "+apiTok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/v1/apps/git/deploy = %d: %s", resp.StatusCode, body)
	}
	var op store.Operation
	_ = json.Unmarshal(body, &op)
	sseReq, _ := http.NewRequest(http.MethodGet, apiSrv.URL+"/api/v1/operations/"+op.ID+"/events", nil)
	sseReq.Header.Set("Authorization", "Bearer "+apiTok)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	sseBytes, _ := io.ReadAll(sseResp.Body)
	sseResp.Body.Close()
	if !strings.Contains(string(sseBytes), "event: done") {
		t.Fatalf("cron.from git deploy failed:\n%s", sseBytes)
	}
	rec, err := st.GetApp(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "cronapp"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Spec.Cron) != 1 || rec.Spec.Cron[0].Image != builtRef {
		t.Fatalf("cron image = %q, want %q", rec.Spec.Cron[0].Image, builtRef)
	}
}

func TestGitDeployRejectsCrossAppSpecSpoofingFromBuilder(t *testing.T) {
	t.Parallel()

	orch, _, _, svc, apiSrv, _, apiTok := newGitDeployTestServer(t)
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
		_ = svc.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
			Spec: &model.AppSpec{
				Project:     "victim",
				Environment: "prod",
				Name:        "bank",
				Containers:  []model.ContainerSpec{{Name: "web", Image: "busybox:1.37", Port: 80, Replicas: 1}},
			},
		})
		return model.BuildJobResult{}, nil
	}

	payload, _ := json.Marshal(server.GitDeployRequest{
		Git:    model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Mode: model.GitBuildAppFile},
		Spec:   &model.AppSpec{Project: "acme", Environment: "prod", Name: "shop"},
		Source: model.AppSourceConsole,
	})
	req, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/deploy", bytes.NewReader(payload))
	req.Header.Set("Authorization", "Bearer "+apiTok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/v1/apps/git/deploy = %d: %s", resp.StatusCode, body)
	}
	var op store.Operation
	_ = json.Unmarshal(body, &op)
	sseReq, _ := http.NewRequest(http.MethodGet, apiSrv.URL+"/api/v1/operations/"+op.ID+"/events", nil)
	sseReq.Header.Set("Authorization", "Bearer "+apiTok)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	sseBytes, _ := io.ReadAll(sseResp.Body)
	sseResp.Body.Close()
	if !strings.Contains(string(sseBytes), "event: error") || !strings.Contains(string(sseBytes), "expected acme/prod/shop") {
		t.Fatalf("expected cross-app spec spoof rejection, got:\n%s", sseBytes)
	}
}

func TestGitDeployRejectsNewNodeArchitectureAddedDuringBuild(t *testing.T) {
	t.Parallel()
	orch, _, _, svc, apiSrv, _, apiTok := newGitDeployTestServer(t)

	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
		if err := orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name:           "arm-worker",
			PrivateAddress: netip.MustParseAddr("10.0.1.3"),
			Architecture:   "arm64",
			MemoryMiB:      1974,
		}, func(orchestrator.Progress) {}); err != nil {
			return model.BuildJobResult{}, err
		}
		_ = svc.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
			BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat("d", 64)},
			Architecture: spec.Architecture,
			CommitSHA:    strings.Repeat("1", 40),
		})
		return model.BuildJobResult{}, nil
	}

	payload, _ := json.Marshal(server.GitDeployRequest{
		Git: model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Mode: model.GitBuildFile},
		Spec: &model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "shop",
			Containers:  []model.ContainerSpec{{Name: "web", Port: 80, Replicas: 1}},
		},
		Source: model.AppSourceConsole,
	})
	req, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/deploy", bytes.NewReader(payload))
	req.Header.Set("Authorization", "Bearer "+apiTok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/v1/apps/git/deploy = %d: %s", resp.StatusCode, body)
	}
	var op store.Operation
	_ = json.Unmarshal(body, &op)
	sseReq, _ := http.NewRequest(http.MethodGet, apiSrv.URL+"/api/v1/operations/"+op.ID+"/events", nil)
	sseReq.Header.Set("Authorization", "Bearer "+apiTok)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	sseBytes, _ := io.ReadAll(sseResp.Body)
	sseResp.Body.Close()
	if !strings.Contains(string(sseBytes), "event: error") || !strings.Contains(string(sseBytes), "cluster gained a arm64 node during the build") {
		t.Fatalf("expected architecture drift rejection during build, got:\n%s", sseBytes)
	}
	if _, err := orch.App(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}); err == nil {
		t.Fatal("app was deployed despite missing arm64 architecture added during build")
	}
}

func TestGitDeployPlanAndRejectsUnplannedOverwrite(t *testing.T) {
	t.Parallel()
	orch, st, _, srv, apiSrv, builderSrv, apiTok := newGitDeployTestServer(t)

	var sawPlanOnly bool
	var planPushStatus int
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
		if spec.PlanOnly {
			sawPlanOnly = true
			pushReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, builderSrv.URL+"/v2/acme/prod/shop/web/blobs/uploads/", nil)
			pushReq.Header.Set("Authorization", "Bearer "+spec.PushToken)
			pushRes, perr := builderSrv.Client().Do(pushReq)
			if perr != nil {
				return model.BuildJobResult{}, perr
			}
			planPushStatus = pushRes.StatusCode
			pushRes.Body.Close()
		}
		parsed := model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "shop",
			Containers:  []model.ContainerSpec{{Name: "web", Port: 80, Replicas: 1}},
		}
		rep := builder.BuildResultReport{
			Spec:         &parsed,
			Architecture: spec.Architecture,
			CommitSHA:    strings.Repeat("a", 40),
		}
		if !spec.PlanOnly {
			rep.BuiltImages = map[string]string{"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat("b", 64)}
		}
		if err := srv.BuilderTokens().RecordResult(spec.BuildID, rep); err != nil {
			return model.BuildJobResult{}, err
		}
		return model.BuildJobResult{}, nil
	}

	createPayload, _ := json.Marshal(server.GitDeployRequest{
		Git:           model.GitSourceSpec{URL: "https://github.com/acme/repo-one.git", Mode: model.GitBuildAppFile},
		Source:        model.AppSourceCLI,
		PlannedAction: "create",
	})
	req1, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/deploy", bytes.NewReader(createPayload))
	req1.Header.Set("Authorization", "Bearer "+apiTok)
	req1.Header.Set("Content-Type", "application/json")
	res1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	var op1 store.Operation
	_ = json.NewDecoder(res1.Body).Decode(&op1)
	res1.Body.Close()
	if res1.StatusCode != http.StatusAccepted {
		t.Fatalf("create status = %d, want 202", res1.StatusCode)
	}
	waitOpTerminal(t, apiSrv, apiTok, op1.ID)

	planPayload, _ := json.Marshal(server.GitDeployPlanRequest{
		Git: model.GitSourceSpec{URL: "https://github.com/acme/repo-two.git", Mode: model.GitBuildAppFile},
	})
	reqPlan, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/plan", bytes.NewReader(planPayload))
	reqPlan.Header.Set("Authorization", "Bearer "+apiTok)
	reqPlan.Header.Set("Content-Type", "application/json")
	resPlan, err := http.DefaultClient.Do(reqPlan)
	if err != nil {
		t.Fatal(err)
	}
	var planResp server.GitDeployPlanResponse
	_ = json.NewDecoder(resPlan.Body).Decode(&planResp)
	resPlan.Body.Close()
	if resPlan.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v1/apps/git/plan = %d, want 200", resPlan.StatusCode)
	}
	if !sawPlanOnly {
		t.Fatal("PlanGitDeploy did not run with PlanOnly=true")
	}
	if planPushStatus != http.StatusForbidden {
		t.Fatalf("plan-only token push status = %d, want 403", planPushStatus)
	}
	if planResp.Action != "update" || planResp.AppRevision != 1 || planResp.ExistingGit == nil || planResp.ExistingGit.URL != "https://github.com/acme/repo-one.git" {
		t.Fatalf("unexpected plan response: %+v", planResp)
	}

	unplannedPayload, _ := json.Marshal(server.GitDeployRequest{
		Git:    model.GitSourceSpec{URL: "https://github.com/acme/repo-two.git", Mode: model.GitBuildAppFile},
		Source: model.AppSourceCLI,
	})
	reqUnplanned, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/deploy", bytes.NewReader(unplannedPayload))
	reqUnplanned.Header.Set("Authorization", "Bearer "+apiTok)
	reqUnplanned.Header.Set("Content-Type", "application/json")
	resUnplanned, err := http.DefaultClient.Do(reqUnplanned)
	if err != nil {
		t.Fatal(err)
	}
	var opUnplanned store.Operation
	_ = json.NewDecoder(resUnplanned.Body).Decode(&opUnplanned)
	resUnplanned.Body.Close()
	if resUnplanned.StatusCode == http.StatusAccepted {
		fin, _ := waitOpTerminal(t, apiSrv, apiTok, opUnplanned.ID)
		if fin.Status != store.OpFailed || !strings.Contains(fin.Error, "expected_app_revision") {
			t.Fatalf("unplanned overwrite op = %+v, want failed requiring expected_app_revision", fin)
		}
	}
	rec, err := st.GetApp(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "shop"})
	if err != nil || rec.Revision != 1 || rec.Spec.Git.URL != "https://github.com/acme/repo-one.git" {
		t.Fatalf("existing app mutated by unplanned overwrite: %+v (err=%v)", rec, err)
	}

	wrongURL := "https://github.com/acme/some-other.git"
	rev1 := int64(1)
	stalePayload, _ := json.Marshal(server.GitDeployRequest{
		Git:                    model.GitSourceSpec{URL: "https://github.com/acme/repo-two.git", Mode: model.GitBuildAppFile},
		Spec:                   &model.AppSpec{Project: "acme", Environment: "prod", Name: "shop"},
		Source:                 model.AppSourceCLI,
		PlannedAction:          "update",
		ExpectedAppRevision:    &rev1,
		ExpectedExistingGitURL: &wrongURL,
	})
	reqStale, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/deploy", bytes.NewReader(stalePayload))
	reqStale.Header.Set("Authorization", "Bearer "+apiTok)
	reqStale.Header.Set("Content-Type", "application/json")
	resStale, err := http.DefaultClient.Do(reqStale)
	if err != nil {
		t.Fatal(err)
	}
	var opStale store.Operation
	_ = json.NewDecoder(resStale.Body).Decode(&opStale)
	resStale.Body.Close()
	if resStale.StatusCode == http.StatusAccepted {
		fin, _ := waitOpTerminal(t, apiSrv, apiTok, opStale.ID)
		if fin.Status != store.OpFailed || !strings.Contains(fin.Error, "Git source changed") {
			t.Fatalf("stale expected_existing_git_url op = %+v, want failed on Git source drift", fin)
		}
	}
}

func TestGitDeployKnownHostsPersistedOnRebuildAndGuardsRepoChange(t *testing.T) {
	t.Parallel()
	dbPath := filepath.Join(t.TempDir(), "known-hosts.db")
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			InClusterBuilds:  true,
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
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
	reg := &fakeRegistryClient{}

	st1, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	svc1 := server.NewServiceWithOptions(orch, st1, "boot-kh-1", server.WithRegistry(reg))
	const pinnedKH = "github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl"
	const fakeSSHKey = "-----BEGIN OPENSSH PRIVATE KEY-----\ntestkeydata\n-----END OPENSSH PRIVATE KEY-----\n"

	var seenKH []string
	curSvc := svc1
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
		if spec.Credentials != nil {
			seenKH = append(seenKH, spec.Credentials.KnownHosts)
		}
		_ = curSvc.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
			BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/sshapp/web@sha256:" + strings.Repeat("c", 64)},
			Architecture: spec.Architecture,
			CommitSHA:    strings.Repeat("2", 40),
		})
		return model.BuildJobResult{}, nil
	}

	op1, _, err := svc1.GitDeploy(t.Context(), server.GitDeployRequest{
		Git: model.GitSourceSpec{
			URL:      "git@github.com:acme/sshapp.git",
			Mode:     model.GitBuildFile,
			AuthKind: model.GitAuthSSH,
		},
		GitSecret:     fakeSSHKey,
		GitKnownHosts: pinnedKH,
		Spec: &model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "sshapp",
			Containers:  []model.ContainerSpec{{Name: "web", Port: 80, Replicas: 1}},
		},
		Source:        model.AppSourceCLI,
		PlannedAction: "create",
	})
	if err != nil {
		t.Fatalf("GitDeploy(ssh): %v", err)
	}
	ch1, unsub1, _ := svc1.SubscribeOperation(t.Context(), op1.ID, 0)
	for range ch1 {
	}
	unsub1()
	svc1.Shutdown(context.Background())
	_ = st1.Close()

	st2, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.Close() })
	svc2 := server.NewServiceWithOptions(orch, st2, "boot-kh-2", server.WithRegistry(reg))
	t.Cleanup(func() { svc2.Shutdown(context.Background()) })
	curSvc = svc2

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "sshapp"}
	op2, _, err := svc2.RebuildApp(t.Context(), ref, server.RebuildAppRequest{Source: model.AppSourceConsole})
	if err != nil {
		t.Fatalf("RebuildApp after restart: %v", err)
	}
	ch2, unsub2, _ := svc2.SubscribeOperation(t.Context(), op2.ID, 0)
	for range ch2 {
	}
	unsub2()
	if len(seenKH) != 2 || seenKH[0] != pinnedKH || seenKH[1] != pinnedKH {
		t.Fatalf("known_hosts across initial deploy + post-restart rebuild = %q, want both %q", seenKH, pinnedKH)
	}

	rev2 := int64(2)
	op3, _, err := svc2.GitDeploy(t.Context(), server.GitDeployRequest{
		Git: model.GitSourceSpec{
			URL:      "git@gitlab.com:acme/other.git",
			Mode:     model.GitBuildFile,
			AuthKind: model.GitAuthSSH,
		},
		GitSecret: fakeSSHKey,
		Spec: &model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "sshapp",
			Containers:  []model.ContainerSpec{{Name: "web", Port: 80, Replicas: 1}},
		},
		Source:              model.AppSourceCLI,
		PlannedAction:       "update",
		ExpectedAppRevision: &rev2,
	})
	if err == nil {
		ch3, unsub3, _ := svc2.SubscribeOperation(t.Context(), op3.ID, 0)
		for range ch3 {
		}
		unsub3()
		got3, _ := svc2.GetOperation(t.Context(), op3.ID)
		if got3.Status != store.OpFailed || !strings.Contains(got3.Error, "known_hosts") {
			t.Fatalf("SSH repo URL change without known_hosts = %+v, want failed mentioning known_hosts", got3)
		}
	} else if !strings.Contains(err.Error(), "known_hosts") {
		t.Fatalf("unexpected error on SSH repo URL change: %v", err)
	}
}

func TestAppFileGitRebuildCarriesForwardMatchingPullCredentials(t *testing.T) {
	t.Parallel()
	orch, st, _, srv, apiSrv, _, apiTok := newGitDeployTestServer(t)

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "privapp"}
	seedSpec := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "privapp",
		Containers: []model.ContainerSpec{
			{Name: "web", Image: "ghcr.io/acme/web:v1", Port: 80, Replicas: 1},
			{Name: "sidecar", Image: "docker.io/acme/sidecar:v1", Replicas: 1},
		},
		PullCredentials: []model.PullCredentialSpec{
			{Server: "GHCR.IO", Username: "u1", PasswordSecret: "GHCR_TOKEN"},
			{Server: "index.docker.io", Username: "u2", PasswordSecret: "DOCKER_TOKEN"},
			{Server: "quay.io", Username: "u3", PasswordSecret: "QUAY_TOKEN"},
		},
		Git: &model.GitSourceSpec{URL: "https://github.com/acme/privapp.git", Mode: model.GitBuildAppFile},
	}
	if _, err := st.PutApp(t.Context(), store.AppRecord{
		Ref:          ref,
		Spec:         seedSpec.Normalize(),
		SecretHashes: map[string]string{"GHCR_TOKEN": "h1", "DOCKER_TOKEN": "h2", "QUAY_TOKEN": "h3"},
		Source:       model.AppSourceConsole,
		CreatedAt:    time.Now().UTC(),
		UpdatedAt:    time.Now().UTC(),
	}, 0); err != nil {
		t.Fatal(err)
	}
	if err := orch.Deploy(t.Context(), model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "privapp",
		Containers: []model.Container{
			{Name: "web", Image: "ghcr.io/acme/web:v1", Port: 80, Replicas: 1},
			{Name: "sidecar", Image: "docker.io/acme/sidecar:v1", Replicas: 1},
		},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.PutAppSecrets(t.Context(), ref, map[string]string{
		"GHCR_TOKEN":   "ghcr_tok",
		"DOCKER_TOKEN": "docker_tok",
		"QUAY_TOKEN":   "quay_tok",
	}); err != nil {
		t.Fatal(err)
	}

	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
		parsed := model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "privapp",
			Containers: []model.ContainerSpec{
				{Name: "web", Image: "ghcr.io/acme/web:v2", Port: 80, Replicas: 1},
				{Name: "worker", Image: "acme/worker:v2", Replicas: 1},
			},
			Cron: []model.CronSpec{
				{Name: "nightly", Schedule: "0 0 * * *"},
			},
		}
		_ = srv.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
			Spec:         &parsed,
			CronFrom:     map[string]string{"nightly": "web"},
			Architecture: spec.Architecture,
			CommitSHA:    strings.Repeat("3", 40),
		})
		return model.BuildJobResult{}, nil
	}

	reqRebuild, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/acme/prod/privapp/rebuild", bytes.NewReader([]byte(`{"idempotency_key":"rebuild-idem-1"}`)))
	reqRebuild.Header.Set("Authorization", "Bearer "+apiTok)
	reqRebuild.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(reqRebuild)
	if err != nil {
		t.Fatal(err)
	}
	var op store.Operation
	_ = json.NewDecoder(res.Body).Decode(&op)
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("rebuild status = %d, want 202", res.StatusCode)
	}
	fin, _ := waitOpTerminal(t, apiSrv, apiTok, op.ID)
	if fin.Status != store.OpSucceeded {
		t.Fatalf("rebuild failed: %+v", fin)
	}

	reqRebuildDup, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/acme/prod/privapp/rebuild", bytes.NewReader([]byte(`{"idempotency_key":"rebuild-idem-1"}`)))
	reqRebuildDup.Header.Set("Authorization", "Bearer "+apiTok)
	reqRebuildDup.Header.Set("Content-Type", "application/json")
	resDup, err := http.DefaultClient.Do(reqRebuildDup)
	if err != nil {
		t.Fatal(err)
	}
	var opDup store.Operation
	_ = json.NewDecoder(resDup.Body).Decode(&opDup)
	resDup.Body.Close()
	if resDup.StatusCode != http.StatusOK || opDup.ID != op.ID {
		t.Fatalf("identical rebuild retry = (%d, %q), want (200, %q)", resDup.StatusCode, opDup.ID, op.ID)
	}

	reqRebuildConflict, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/acme/prod/privapp/rebuild", bytes.NewReader([]byte(`{"ref":"other-branch","idempotency_key":"rebuild-idem-1"}`)))
	reqRebuildConflict.Header.Set("Authorization", "Bearer "+apiTok)
	reqRebuildConflict.Header.Set("Content-Type", "application/json")
	resConflict, err := http.DefaultClient.Do(reqRebuildConflict)
	if err != nil {
		t.Fatal(err)
	}
	resConflict.Body.Close()
	if resConflict.StatusCode != http.StatusConflict {
		t.Fatalf("conflicting rebuild retry = %d, want 409", resConflict.StatusCode)
	}

	got, err := st.GetApp(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	var keptServers []string
	for _, pc := range got.Spec.PullCredentials {
		keptServers = append(keptServers, pc.Server)
	}
	if len(keptServers) != 2 || keptServers[0] != "GHCR.IO" || keptServers[1] != "index.docker.io" {
		t.Fatalf("carried pull credentials = %v, want [GHCR.IO index.docker.io]", keptServers)
	}
	liveSecs, err := orch.AppSecrets(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	if liveSecs["GHCR_TOKEN"] != "ghcr_tok" || liveSecs["DOCKER_TOKEN"] != "docker_tok" {
		t.Fatalf("live secrets after rebuild = %+v, want GHCR_TOKEN and DOCKER_TOKEN", liveSecs)
	}

	rev2 := got.Revision
	delPayload, _ := json.Marshal(server.GitDeployRequest{
		Git:                 model.GitSourceSpec{URL: "https://github.com/acme/privapp.git", Mode: model.GitBuildAppFile},
		Spec:                &model.AppSpec{Project: "acme", Environment: "prod", Name: "privapp"},
		Source:              model.AppSourceCLI,
		PlannedAction:       "update",
		ExpectedAppRevision: &rev2,
		DeleteSecrets:       []string{"DOCKER_TOKEN"},
	})
	reqDel, _ := http.NewRequest(http.MethodPost, apiSrv.URL+"/api/v1/apps/git/deploy", bytes.NewReader(delPayload))
	reqDel.Header.Set("Authorization", "Bearer "+apiTok)
	reqDel.Header.Set("Content-Type", "application/json")
	resDel, err := http.DefaultClient.Do(reqDel)
	if err != nil {
		t.Fatal(err)
	}
	var opDel store.Operation
	_ = json.NewDecoder(resDel.Body).Decode(&opDel)
	resDel.Body.Close()
	if finDel, _ := waitOpTerminal(t, apiSrv, apiTok, opDel.ID); finDel.Status != store.OpSucceeded {
		t.Fatalf("deploy with DeleteSecrets failed: %+v", finDel)
	}
	got2, err := st.GetApp(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	if len(got2.Spec.PullCredentials) != 1 || got2.Spec.PullCredentials[0].Server != "GHCR.IO" {
		t.Fatalf("pull credentials after deleting DOCKER_TOKEN = %+v, want only GHCR.IO", got2.Spec.PullCredentials)
	}
}
