package console_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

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

type stubGitRegistry struct{}

func (stubGitRegistry) ProxyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
}
func (stubGitRegistry) TagLive(context.Context, string, string) error { return nil }
func (stubGitRegistry) PushedUnder(context.Context, string) ([]registry.Pushed, error) {
	return nil, nil
}
func (stubGitRegistry) RemovePushed(context.Context, []registry.Pushed) error { return nil }
func (stubGitRegistry) NodePullTLS() (string, *model.RegistryTLS)             { return "", nil }

func newGitConsoleServer(t *testing.T) (*orchestratortest.Fake, store.Store, *server.Server, *httptest.Server, *http.Cookie) {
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

	authSvc := auth.New(st)
	svc := server.NewServiceWithOptions(orch, st, "boot-console-git", server.WithRegistry(stubGitRegistry{}))
	t.Cleanup(func() { svc.Shutdown(context.Background()) })
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	cookies := loginConsoleSession(t, ts, authSvc)
	return orch, st, srv, ts, cookies[0]
}

func TestConsoleGitDeployFormSubmitAndRebuild(t *testing.T) {
	t.Parallel()

	orch, st, srv, ts, cookie := newGitConsoleServer(t)
	digestHex := strings.Repeat("c", 64)
	imgRef := registry.Name + "/acme/prod/gitapp/web@sha256:" + digestHex

	var seenSpec model.BuildJobSpec
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
		seenSpec = spec
		onLog("[git-clone] cloned " + spec.Git.URL)
		onLog("[buildkit] done")
		if err := srv.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
			BuiltImages:  map[string]string{"web": imgRef},
			Architecture: spec.Architecture,
		}); err != nil {
			return model.BuildJobResult{}, err
		}
		return model.BuildJobResult{ExitCode: 0}, nil
	}

	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/console/", nil)
	req.AddCookie(cookie)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes := readAllClose(t, resp)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(bodyBytes), `/console/apps/new/git`) {
		t.Fatalf("GET /console/ = %d, missing /console/apps/new/git link", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/console/apps/new/git", nil)
	req.AddCookie(cookie)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	formHTML := string(readAllClose(t, resp))
	if resp.StatusCode != http.StatusOK || !strings.Contains(formHTML, `name="git_url"`) || !strings.Contains(formHTML, `name="git_mode"`) {
		t.Fatalf("GET /console/apps/new/git = %d, missing git form fields", resp.StatusCode)
	}

	form := url.Values{
		"cluster_revision": {"0"},
		"git_url":          {"https://github.com/acme/gitapp.git"},
		"git_ref":          {"main"},
		"git_mode":         {"railpack"},
		"git_auth_kind":    {"token"},
		"git_auth_user":    {"x-access-token"},
		"git_secret":       {"ghp_console_token"},
		"git_use_cache":    {"on"},
		"project":          {"acme"},
		"environment":      {"prod"},
		"name":             {"gitapp"},
		"container_name":   {"web"},
		"port":             {"3000"},
		"replicas":         {"1"},
		"route_mode":       {"default"},
		"route_name":       {"web"},
	}
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/console/apps/new/git", strings.NewReader(form.Encode()))
	req.AddCookie(cookie)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	postBody := readAllClose(t, resp)
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /console/apps/new/git = %d, want 303\n%s", resp.StatusCode, postBody)
	}
	opLoc := resp.Header.Get("Location")
	if !strings.HasPrefix(opLoc, "/console/operations/") {
		t.Fatalf("redirect = %q, want /console/operations/...", opLoc)
	}

	sseReq, _ := http.NewRequest(http.MethodGet, ts.URL+opLoc+"/events", nil)
	sseReq.AddCookie(cookie)
	sseResp, err := client.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	sseText := string(readAllClose(t, sseResp))
	if !strings.Contains(sseText, "event: build_log") || !strings.Contains(sseText, "event: done") {
		t.Fatalf("Console operation SSE missing build_log or done:\n%s", sseText)
	}
	if seenSpec.Git.URL != "https://github.com/acme/gitapp.git" || seenSpec.Credentials == nil || seenSpec.Credentials.Token != "ghp_console_token" {
		t.Fatalf("unexpected build spec: %+v", seenSpec)
	}

	opPageReq, _ := http.NewRequest(http.MethodGet, ts.URL+opLoc, nil)
	opPageReq.AddCookie(cookie)
	opPageResp, err := client.Do(opPageReq)
	if err != nil {
		t.Fatal(err)
	}
	opPageHTML := string(readAllClose(t, opPageResp))
	if !strings.Contains(opPageHTML, "[git-clone] cloned https://github.com/acme/gitapp.git") {
		t.Fatalf("completed operation page missing persisted build logs:\n%s", opPageHTML)
	}

	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/console/projects/acme/prod/gitapp", nil)
	req.AddCookie(cookie)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	appHTML := string(readAllClose(t, resp))
	if resp.StatusCode != http.StatusOK || !strings.Contains(appHTML, "https://github.com/acme/gitapp.git") || !strings.Contains(appHTML, "/rebuild") {
		t.Fatalf("app page missing git info or rebuild button:\n%s", appHTML)
	}
	if strings.Contains(appHTML, "ghp_console_token") {
		t.Fatal("app page leaked plaintext git token!")
	}

	for _, badRebForm := range []url.Values{
		{"git_ref": {"v1.1.0"}},
		{"git_ref": {"v1.1.0"}, "cluster_revision": {"0"}},
		{"git_ref": {"v1.1.0"}, "app_revision": {"1"}},
	} {
		req, _ = http.NewRequest(http.MethodPost, ts.URL+"/console/projects/acme/prod/gitapp/rebuild", strings.NewReader(badRebForm.Encode()))
		req.AddCookie(cookie)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		resp, err = client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = readAllClose(t, resp)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("POST /rebuild %v = %d, want 400", badRebForm, resp.StatusCode)
		}
	}

	rebForm := url.Values{
		"git_ref":          {"v1.1.0"},
		"cluster_revision": {extractHiddenInput(t, appHTML, "cluster_revision")},
		"app_revision":     {extractHiddenInput(t, appHTML, "app_revision")},
	}
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/console/projects/acme/prod/gitapp/rebuild", strings.NewReader(rebForm.Encode()))
	req.AddCookie(cookie)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = readAllClose(t, resp)
	if resp.StatusCode != http.StatusSeeOther || !strings.HasPrefix(resp.Header.Get("Location"), "/console/operations/") {
		t.Fatalf("POST /rebuild = %d loc=%q, want 303 to operation", resp.StatusCode, resp.Header.Get("Location"))
	}

	rebOpLoc := resp.Header.Get("Location")
	rebSSEReq, _ := http.NewRequest(http.MethodGet, ts.URL+rebOpLoc+"/events", nil)
	rebSSEReq.AddCookie(cookie)
	rebSSEResp, err := client.Do(rebSSEReq)
	if err != nil {
		t.Fatal(err)
	}
	if rebText := string(readAllClose(t, rebSSEResp)); !strings.Contains(rebText, "event: done") {
		t.Fatalf("rebuild SSE failed:\n%s", rebText)
	}

	if count := strings.Count(appHTML, "/rebuild\""); count != 1 {
		t.Errorf("expected exactly 1 rebuild form in app.html, got %d", count)
	}

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "gitapp"}
	editForm := url.Values{
		"cluster_revision": {"0"},
		"app_revision":     {"2"},
		"project":          {"acme"},
		"environment":      {"prod"},
		"name":             {"gitapp"},
		"container_name":   {"web"},
		"image":            {imgRef},
		"port":             {"8080"},
		"replicas":         {"2"},
		"route_mode":       {"none"},
		"route_name":       {"web"},
	}
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/console/projects/acme/prod/gitapp/edit", strings.NewReader(editForm.Encode()))
	req.AddCookie(cookie)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	editBody := readAllClose(t, resp)
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /edit = %d, want 303\n%s", resp.StatusCode, editBody)
	}
	editOpLoc := resp.Header.Get("Location")
	editSSEReq, _ := http.NewRequest(http.MethodGet, ts.URL+editOpLoc+"/events", nil)
	editSSEReq.AddCookie(cookie)
	editSSEResp, err := client.Do(editSSEReq)
	if err != nil {
		t.Fatal(err)
	}
	if editText := string(readAllClose(t, editSSEResp)); !strings.Contains(editText, "event: done") {
		t.Fatalf("edit SSE failed:\n%s", editText)
	}
	rec, err := st.GetApp(t.Context(), ref)
	if err != nil || rec.Spec.Git == nil || rec.Spec.Git.URL != "https://github.com/acme/gitapp.git" {
		t.Fatalf("Console edit lost spec.Git: err=%v git=%+v", err, rec.Spec.Git)
	}

	rotForm := url.Values{
		"cluster_revision": {"0"},
		"app_revision":     {"3"},
		"action":           {"set"},
		"key":              {model.GitCredentialSecretKey},
		"value":            {"ghp_rotated_token"},
	}
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/console/projects/acme/prod/gitapp/secrets", strings.NewReader(rotForm.Encode()))
	req.AddCookie(cookie)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	rotBody := readAllClose(t, resp)
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /secrets rotate git credential = %d, want 303\n%s", resp.StatusCode, rotBody)
	}
	rotOpLoc := resp.Header.Get("Location")
	rotSSEReq, _ := http.NewRequest(http.MethodGet, ts.URL+rotOpLoc+"/events", nil)
	rotSSEReq.AddCookie(cookie)
	rotSSEResp, err := client.Do(rotSSEReq)
	if err != nil {
		t.Fatal(err)
	}
	if rotText := string(readAllClose(t, rotSSEResp)); !strings.Contains(rotText, "event: done") {
		t.Fatalf("rotate secret SSE failed:\n%s", rotText)
	}
	rec, err = st.GetApp(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Spec.Containers[0].Env[model.GitCredentialSecretKey] != "" {
		t.Fatalf("rotating %s leaked it into container Env: %v", model.GitCredentialSecretKey, rec.Spec.Containers[0].Env)
	}
}

func TestConsoleGitNewAppCannotOverwriteExistingWorkloadWithoutSQLiteRecord(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	orch, st, _, ts, cookie := newGitConsoleServer(t)

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "existing"}
	if err := orch.Deploy(ctx, model.App{
		Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
		Containers: []model.Container{{Name: "web", Image: "nginx:1.24", Replicas: 1}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	form := url.Values{
		"cluster_revision": {"0"},
		"git_url":          {"https://github.com/acme/existing.git"},
		"git_ref":          {"main"},
		"git_mode":         {"railpack"},
		"project":          {"acme"},
		"environment":      {"prod"},
		"name":             {"existing"},
		"container_name":   {"web"},
		"port":             {"3000"},
		"replicas":         {"1"},
		"route_mode":       {"none"},
		"route_name":       {"web"},
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/console/apps/new/git", strings.NewReader(form.Encode()))
	req.AddCookie(cookie)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body := string(readAllClose(t, resp))
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("POST /console/apps/new/git over existing workload = %d, want 409 Conflict\n%s", resp.StatusCode, body)
	}
	if _, err := st.GetApp(ctx, ref); err != store.ErrNotFound {
		t.Fatalf("SQLite record unexpectedly created: err=%v", err)
	}
}

func readAllClose(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	defer resp.Body.Close()
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}
		if err != nil {
			break
		}
	}
	return buf
}
