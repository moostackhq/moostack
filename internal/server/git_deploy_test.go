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
