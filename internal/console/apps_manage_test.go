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
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func loginConsoleSession(t *testing.T, ts *httptest.Server, authSvc *auth.Service) []*http.Cookie {
	t.Helper()
	tok := authSvc.IssueLoginToken()
	form := url.Values{"token": {tok}}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/console/login", strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("login status = %d, want 303", resp.StatusCode)
	}
	return resp.Cookies()
}

func consoleReq(t *testing.T, method, rawURL string, cookies []*http.Cookie, form url.Values, crossSite bool) *http.Response {
	t.Helper()
	var body *strings.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	} else {
		body = strings.NewReader("")
	}
	req, err := http.NewRequestWithContext(t.Context(), method, rawURL, body)
	if err != nil {
		t.Fatal(err)
	}
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if crossSite {
		req.Header.Set("Sec-Fetch-Site", "cross-site")
	} else {
		req.Header.Set("Sec-Fetch-Site", "same-origin")
	}
	for _, c := range cookies {
		req.AddCookie(c)
	}
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func waitConsoleOp(t *testing.T, svc *server.Service, opID string) store.Operation {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		op, err := svc.GetOperation(t.Context(), opID)
		if err == nil && op.Status.Terminal() {
			return op
		}
		time.Sleep(15 * time.Millisecond)
	}
	op, _ := svc.GetOperation(t.Context(), opID)
	t.Fatalf("operation %s did not finish in time: %+v", opID, op)
	return op
}

func TestConsoleAppDeployEditRotateSecretsExportAndRemove(t *testing.T) {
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
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "console.db"))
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

	svc := server.NewServiceWithBootID(orch, st, "boot-console")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})

	// 1. Unauthenticated redirect
	unauth := consoleReq(t, http.MethodGet, ts.URL+"/console/apps/new", nil, nil, false)
	unauth.Body.Close()
	if unauth.StatusCode != http.StatusSeeOther || unauth.Header.Get("Location") != "/console/login" {
		t.Fatalf("unauthenticated /console/apps/new = %d loc=%q", unauth.StatusCode, unauth.Header.Get("Location"))
	}

	cookies := loginConsoleSession(t, ts, authSvc)

	// 2. Cross-site POST blocked
	csResp := consoleReq(t, http.MethodPost, ts.URL+"/console/apps/new", cookies, url.Values{"name": {"shop"}}, true)
	csResp.Body.Close()
	if csResp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-site POST status = %d, want 403", csResp.StatusCode)
	}

	// 3. Deploy new image-based app with env secret + pull credentials
	deployForm := url.Values{
		"project":           {"acme"},
		"environment":       {"prod"},
		"name":              {"shop"},
		"container_name":    {"web"},
		"image":             {"ghcr.io/acme/shop:1.0"},
		"port":              {"8080"},
		"replicas":          {"1"},
		"env":               {"MODE=prod\nDB_URL=${secrets.DB_URL}"},
		"route_mode":        {"default"},
		"route_name":        {"web"},
		"pull_server":       {"ghcr.io"},
		"pull_username":     {"bot"},
		"pull_password":     {"ghp_secret_pull_1"},
		"secrets":           {"DB_URL=postgres://secret_v1"},
		"cluster_revision":  {"1"},
		"app_revision":      {"0"},
	}
	resp := consoleReq(t, http.MethodPost, ts.URL+"/console/apps/new", cookies, deployForm, false)
	respBody := readBody(t, resp)
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /console/apps/new status = %d, want 303\n%s", resp.StatusCode, respBody)
	}
	loc := resp.Header.Get("Location")
	opID, ok := strings.CutPrefix(loc, "/console/operations/")
	if !ok || opID == "" {
		t.Fatalf("redirect Location = %q, want /console/operations/<id>", loc)
	}
	op := waitConsoleOp(t, svc, opID)
	if op.Status != store.OpSucceeded {
		t.Fatalf("deploy op status = %s err=%q", op.Status, op.Error)
	}

	// 4. Inspect app page: shows masked secrets, NEVER plaintext
	appResp := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/shop", cookies, nil, false)
	appBody := readBody(t, appResp)
	if appResp.StatusCode != http.StatusOK {
		t.Fatalf("GET app page status = %d", appResp.StatusCode)
	}
	if strings.Contains(appBody, "postgres://secret_v1") || strings.Contains(appBody, "ghp_secret_pull_1") {
		t.Fatal("app page leaked secret plaintext")
	}
	if !strings.Contains(appBody, "DB_URL") || !strings.Contains(appBody, "Edit") || !strings.Contains(appBody, "Secrets") {
		t.Fatalf("app page missing expected management UI:\n%s", appBody)
	}

	// 5. Edit image/replicas without re-entering secrets -> preserves DB_URL & pull password!
	editForm := url.Values{
		"container_name":   {"web"},
		"image":            {"ghcr.io/acme/shop:2.0"},
		"port":             {"8080"},
		"replicas":         {"2"},
		"env":              {"MODE=prod\nDB_URL=${secrets.DB_URL}"},
		"route_mode":       {"default"},
		"route_name":       {"web"},
		"pull_server":      {"ghcr.io"},
		"pull_username":    {"bot"},
		"pull_password":    {""},
		"cluster_revision": {"1"},
		"app_revision":     {"1"},
	}
	editResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/shop/edit", cookies, editForm, false)
	editResp.Body.Close()
	if editResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST edit status = %d, want 303", editResp.StatusCode)
	}
	editOpID := strings.TrimPrefix(editResp.Header.Get("Location"), "/console/operations/")
	editOp := waitConsoleOp(t, svc, editOpID)
	if editOp.Status != store.OpSucceeded {
		t.Fatalf("edit op status = %s err=%q", editOp.Status, editOp.Error)
	}
	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	secs, err := orch.AppSecrets(t.Context(), ref)
	if err != nil || secs["DB_URL"] != "postgres://secret_v1" {
		t.Fatalf("secrets after edit = %v (err=%v), want DB_URL preserved", secs, err)
	}

	// 6. Rotate secret via /secrets form
	rotResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/shop/secrets", cookies, url.Values{
		"action":           {"set"},
		"key":              {"DB_URL"},
		"value":            {"postgres://secret_v2"},
		"cluster_revision": {"1"},
		"app_revision":     {"2"},
	}, false)
	rotResp.Body.Close()
	if rotResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST secrets status = %d, want 303", rotResp.StatusCode)
	}
	rotOpID := strings.TrimPrefix(rotResp.Header.Get("Location"), "/console/operations/")
	rotOp := waitConsoleOp(t, svc, rotOpID)
	if rotOp.Status != store.OpSucceeded {
		t.Fatalf("rotate op status = %s err=%q", rotOp.Status, rotOp.Error)
	}
	secs2, err := orch.AppSecrets(t.Context(), ref)
	if err != nil || secs2["DB_URL"] != "postgres://secret_v2" {
		t.Fatalf("secrets after rotate = %v (err=%v), want DB_URL=postgres://secret_v2", secs2, err)
	}

	// 7. Export YAML
	expResp := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/shop/export", cookies, nil, false)
	expBody := readBody(t, expResp)
	if expResp.StatusCode != http.StatusOK {
		t.Fatalf("GET export status = %d", expResp.StatusCode)
	}
	if strings.Contains(expBody, "secret_v2") || !strings.Contains(expBody, "${secrets.DB_URL}") {
		t.Fatalf("export body unexpected:\n%s", expBody)
	}

	// 8. Remove app
	rmResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/shop/remove", cookies, url.Values{
		"cluster_revision": {"1"},
		"app_revision":     {"3"},
	}, false)
	rmResp.Body.Close()
	if rmResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST remove status = %d, want 303", rmResp.StatusCode)
	}
	rmOpID := strings.TrimPrefix(rmResp.Header.Get("Location"), "/console/operations/")
	rmOp := waitConsoleOp(t, svc, rmOpID)
	if rmOp.Status != store.OpSucceeded {
		t.Fatalf("remove op status = %s err=%q", rmOp.Status, rmOp.Error)
	}
	if _, err := orch.App(t.Context(), ref); err != orchestrator.ErrNoApp {
		t.Fatalf("expected app removed, got err=%v", err)
	}
}

func TestConsoleAppFormQuotedCommandArgs(t *testing.T) {
	t.Parallel()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "cp-1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		Architecture:   "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	svc := server.NewServiceWithBootID(orch, st, "boot-console-cmd")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)

	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
	})
	cookies := loginConsoleSession(t, ts, authSvc)

	resp := consoleReq(t, http.MethodPost, ts.URL+"/console/apps/new", cookies, url.Values{
		"project":          {"acme"},
		"environment":      {"prod"},
		"name":             {"cmdapp"},
		"container_name":   {"web"},
		"image":            {"busybox:1.37"},
		"replicas":         {"1"},
		"command":          {"sh -c 'echo GREETING=$GREETING; sleep 3600'"},
		"route_mode":       {"none"},
		"cluster_revision": {"0"},
		"app_revision":     {"0"},
	}, false)
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /console/apps/new = %d, want 303", resp.StatusCode)
	}
	opID := strings.TrimPrefix(resp.Header.Get("Location"), "/console/operations/")
	op := waitConsoleOp(t, svc, opID)
	if op.Status != store.OpSucceeded {
		t.Fatalf("deploy op = %s err=%q", op.Status, op.Error)
	}
	rec, err := st.GetApp(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "cmdapp"})
	if err != nil {
		t.Fatal(err)
	}
	got := rec.Spec.Containers[0].Command
	want := []string{"sh", "-c", "echo GREETING=$GREETING; sleep 3600"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("persisted command = %#v, want %#v", got, want)
	}
}

func TestConsoleEditPreservesRemappedSecretsAndAdvancedFields(t *testing.T) {
	t.Parallel()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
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
	svc := server.NewServiceWithBootID(orch, st, "boot-console-remap")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
	})
	cookies := loginConsoleSession(t, ts, authSvc)

	// Deploy CLI app with remapped slash secret, PreStart, Strategy, StopDelay, Cron, extra Route.
	cliSpec := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "rich",
		Containers: []model.ContainerSpec{{
			Name:      "web",
			Image:     "nginx:1.26",
			Port:      8080,
			Replicas:  1,
			Env:       map[string]string{"SHARED": "${secrets.ONE}"},
			PreStart:  &model.CommandSpec{Command: []string{"migrate"}},
			Strategy:  model.StrategyRecreate,
			StopDelay: 15,
		}},
		Cron: []model.CronSpec{{
			Name:     "nightly",
			Image:    "busybox:1.37",
			Schedule: "0 3 * * *",
			Command:  []string{"true"},
		}},
		Routes: []model.Route{
			{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "admin", Host: "admin.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
		Secrets: map[string]string{"ONE": "shop/prod/shared"},
	}
	op, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Spec:                    cliSpec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 0,
		ExpectedAppRevision:     0,
		Secrets:                 map[string]string{"shop/prod/shared": "v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if fin := waitConsoleOp(t, svc, op.ID); fin.Status != store.OpSucceeded {
		t.Fatalf("cli deploy = %+v", fin)
	}

	// Edit image via Console form -> preserves remapped secret, PreStart, Strategy, StopDelay, Cron, extra Route!
	editResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/rich/edit", cookies, url.Values{
		"container_name":   {"web"},
		"image":            {"nginx:1.27"},
		"port":             {"8080"},
		"replicas":         {"2"},
		"env":              {"SHARED=${secrets.ONE}"},
		"route_mode":       {"default"},
		"route_name":       {"site"},
		"cluster_revision": {"0"},
		"app_revision":     {"1"},
	}, false)
	editBody := readBody(t, editResp)
	if editResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST edit = %d, want 303\n%s", editResp.StatusCode, editBody)
	}
	if fin := waitConsoleOp(t, svc, strings.TrimPrefix(editResp.Header.Get("Location"), "/console/operations/")); fin.Status != store.OpSucceeded {
		t.Fatalf("edit op = %+v", fin)
	}
	rec, err := st.GetApp(t.Context(), cliSpec.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if rec.Spec.Secrets["ONE"] != "shop/prod/shared" {
		t.Fatalf("secret remap lost: %v", rec.Spec.Secrets)
	}
	if rec.Spec.Containers[0].PreStart == nil || rec.Spec.Containers[0].Strategy != model.StrategyRecreate || rec.Spec.Containers[0].StopDelay != 15 {
		t.Fatalf("container advanced fields lost: %+v", rec.Spec.Containers[0])
	}
	if len(rec.Spec.Routes) != 2 || len(rec.Spec.Cron) != 1 {
		t.Fatalf("routes/cron lost: routes=%d cron=%d", len(rec.Spec.Routes), len(rec.Spec.Cron))
	}

	// Rotate the remapped slash-key secret on Console -> must NOT inject a duplicate env var!
	rotResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/rich/secrets", cookies, url.Values{
		"action":           {"set"},
		"key":              {"shop/prod/shared"},
		"value":            {"v2"},
		"cluster_revision": {"0"},
		"app_revision":     {"2"},
	}, false)
	rotBody := readBody(t, rotResp)
	if rotResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST rotate remapped secret = %d, want 303\n%s", rotResp.StatusCode, rotBody)
	}
	if fin := waitConsoleOp(t, svc, strings.TrimPrefix(rotResp.Header.Get("Location"), "/console/operations/")); fin.Status != store.OpSucceeded {
		t.Fatalf("rotate op = %+v", fin)
	}
	rec2, err := st.GetApp(t.Context(), cliSpec.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if len(rec2.Spec.Containers[0].Env) != 1 || rec2.Spec.Containers[0].Env["SHARED"] != "${secrets.ONE}" {
		t.Fatalf("rotate injected duplicate env var: %v", rec2.Spec.Containers[0].Env)
	}
	secs, err := orch.AppSecrets(t.Context(), cliSpec.Ref())
	if err != nil || secs["shop/prod/shared"] != "v2" {
		t.Fatalf("rotated secret = %v (err=%v), want v2", secs, err)
	}
}

func TestConsoleFormRevisionsQuoteEscapesAndCSRFAllRoutes(t *testing.T) {
	t.Parallel()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	svc := server.NewServiceWithBootID(orch, st, "boot-console-sec")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
	})
	cookies := loginConsoleSession(t, ts, authSvc)

	// Unauthenticated GET/POST blocked across all new routes.
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/console/apps/new"},
		{http.MethodGet, "/console/projects/acme/prod/shop/edit"},
		{http.MethodGet, "/console/projects/acme/prod/shop/secrets"},
		{http.MethodGet, "/console/projects/acme/prod/shop/export"},
		{http.MethodGet, "/console/operations/op_1"},
	} {
		resp := consoleReq(t, route.method, ts.URL+route.path, nil, nil, false)
		resp.Body.Close()
		if resp.StatusCode != http.StatusSeeOther {
			t.Errorf("unauth %s %s = %d, want 303", route.method, route.path, resp.StatusCode)
		}
	}
	for _, path := range []string{
		"/console/apps/new",
		"/console/projects/acme/prod/shop/edit",
		"/console/projects/acme/prod/shop/secrets",
		"/console/projects/acme/prod/shop/remove",
	} {
		resp := consoleReq(t, http.MethodPost, ts.URL+path, cookies, url.Values{"cluster_revision": {"0"}, "app_revision": {"0"}}, true)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("cross-site POST %s = %d, want 403", path, resp.StatusCode)
		}
	}

	// Missing/corrupt revision fields must return 400 Bad Request, never default to 0.
	badRev := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/shop/remove", cookies, url.Values{
		"cluster_revision": {"not-a-number"},
		"app_revision":     {"0"},
	}, false)
	badRev.Body.Close()
	if badRev.StatusCode != http.StatusBadRequest {
		t.Fatalf("corrupt revision on /remove = %d, want 400", badRev.StatusCode)
	}

	// Command with both single and double quotes round-trips through Console form cleanly.
	quoteResp := consoleReq(t, http.MethodPost, ts.URL+"/console/apps/new", cookies, url.Values{
		"project": {"acme"}, "environment": {"prod"}, "name": {"quoted"},
		"container_name": {"web"}, "image": {"busybox:1.37"}, "replicas": {"1"},
		"command":          {`sh -c "echo \"it's ok\""`},
		"route_mode":       {"none"},
		"cluster_revision": {"0"},
		"app_revision":     {"0"},
	}, false)
	quoteBody := readBody(t, quoteResp)
	if quoteResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST quoted command = %d, want 303\n%s", quoteResp.StatusCode, quoteBody)
	}
	if fin := waitConsoleOp(t, svc, strings.TrimPrefix(quoteResp.Header.Get("Location"), "/console/operations/")); fin.Status != store.OpSucceeded {
		t.Fatalf("quoted op = %+v", fin)
	}
	rec, err := st.GetApp(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "quoted"})
	if err != nil {
		t.Fatal(err)
	}
	if got := rec.Spec.Containers[0].Command; len(got) != 3 || got[2] != `echo "it's ok"` {
		t.Fatalf("quoted command = %#v", got)
	}
}

func extractHiddenInput(t *testing.T, htmlBody, name string) string {
	t.Helper()
	needle := `name="` + name + `" value="`
	idx := strings.Index(htmlBody, needle)
	if idx < 0 {
		t.Fatalf("hidden input %q not found in HTML", name)
	}
	rest := htmlBody[idx+len(needle):]
	end := strings.IndexByte(rest, '"')
	if end < 0 {
		t.Fatalf("unterminated value for hidden input %q", name)
	}
	return strings.ReplaceAll(rest[:end], "&#34;", `"`)
}

func TestStaleConsoleRemoveCannotDeleteNewerDeploymentAfterFailedSecretWrite(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
		Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	svc := server.NewServiceWithBootID(orch, st, "boot-console-stale-rm")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})
	cookies := loginConsoleSession(t, ts, authSvc)

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	r1 := consoleReq(t, http.MethodPost, ts.URL+"/console/apps/new", cookies, url.Values{
		"project": {"acme"}, "environment": {"prod"}, "name": {"shop"},
		"container_name": {"web"}, "image": {"nginx:1.25"}, "replicas": {"1"},
		"env": {"DB_URL=${secrets.DB_URL}"}, "secrets": {"DB_URL=postgres://v1"},
		"route_mode": {"none"}, "cluster_revision": {"0"}, "app_revision": {"0"},
	}, false)
	r1.Body.Close()
	if r1.StatusCode != http.StatusSeeOther {
		t.Fatalf("deploy v1 = %d, want 303", r1.StatusCode)
	}
	if op := waitConsoleOp(t, svc, strings.TrimPrefix(r1.Header.Get("Location"), "/console/operations/")); op.Status != store.OpSucceeded {
		t.Fatalf("deploy v1 op = %+v", op)
	}

	pageResp := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/shop", cookies, nil, false)
	pageBody := readBody(t, pageResp)
	if pageResp.StatusCode != http.StatusOK {
		t.Fatalf("GET app page = %d", pageResp.StatusCode)
	}
	staleClusterRev := extractHiddenInput(t, pageBody, "cluster_revision")
	staleAppRev := extractHiddenInput(t, pageBody, "app_revision")
	stalePlannedApp := extractHiddenInput(t, pageBody, "planned_app")
	stalePlannedPushed := extractHiddenInput(t, pageBody, "planned_pushed")
	if stalePlannedPushed != "[]" {
		t.Fatalf("planned_pushed = %q, want []", stalePlannedPushed)
	}

	orch.Fail("PutAppSecrets", context.DeadlineExceeded)
	opV2, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
		Spec: model.AppSpec{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.ContainerSpec{{
				Name: "web", Image: "nginx:1.26", Replicas: 1,
				Env: map[string]string{"DB_URL": "${secrets.DB_URL}"},
			}},
		},
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 0,
		ExpectedAppRevision:     1,
		Secrets:                 map[string]string{"DB_URL": "postgres://v2"},
	})
	if err != nil {
		t.Fatalf("ApplyApp v2: %v", err)
	}
	if fin := waitConsoleOp(t, svc, opV2.ID); fin.Status != store.OpFailed {
		t.Fatalf("v2 op = %+v, want failed at PutAppSecrets", fin)
	}
	orch.Fail("PutAppSecrets", nil)

	rmStale := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/shop/remove", cookies, url.Values{
		"cluster_revision": {staleClusterRev},
		"app_revision":     {staleAppRev},
		"planned_app":      {stalePlannedApp},
		"planned_pushed":   {stalePlannedPushed},
	}, false)
	rmStaleBody := readBody(t, rmStale)
	if rmStale.StatusCode != http.StatusConflict {
		t.Fatalf("stale Console remove status = %d, want 409 Conflict\n%s", rmStale.StatusCode, rmStaleBody)
	}
	liveApp, err := orch.App(ctx, ref)
	if err != nil {
		t.Fatalf("newer deployment was deleted by stale remove: %v", err)
	}
	if len(liveApp.Images) != 1 || liveApp.Images[0] != "nginx:1.26" {
		t.Fatalf("live app images = %v, want [nginx:1.26]", liveApp.Images)
	}

	rmRevOnly := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/shop/remove", cookies, url.Values{
		"cluster_revision": {staleClusterRev},
		"app_revision":     {staleAppRev},
	}, false)
	rmRevOnly.Body.Close()
	if rmRevOnly.StatusCode != http.StatusConflict {
		t.Fatalf("stale rev-only Console remove status = %d, want 409 Conflict", rmRevOnly.StatusCode)
	}
	if _, err := orch.App(ctx, ref); err != nil {
		t.Fatalf("newer deployment was deleted by rev-only stale remove: %v", err)
	}

	recAfterFail, err := st.GetApp(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if recAfterFail.SecretHashes["DB_URL"] != model.SecretValueHash("postgres://v1") {
		t.Fatalf("SecretHashes after failed PutAppSecrets = %v, want hash of v1", recAfterFail.SecretHashes)
	}

	oobRef := model.AppRef{Project: "acme", Environment: "prod", Name: "oob"}
	if err := orch.Deploy(ctx, model.App{
		Project: oobRef.Project, Environment: oobRef.Environment, Name: oobRef.Name,
		Containers: []model.Container{{Name: "web", Image: "nginx:1.24", Replicas: 1}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	oobPage := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/oob", cookies, nil, false)
	oobBody := readBody(t, oobPage)
	oobPlannedApp := extractHiddenInput(t, oobBody, "planned_app")

	for _, badForm := range []url.Values{
		{"cluster_revision": {"0"}, "app_revision": {"0"}},
		{"cluster_revision": {"0"}, "app_revision": {"0"}, "planned_app": {"null"}},
		{"cluster_revision": {"0"}, "app_revision": {"0"}, "planned_app": {`{"project":"acme","environment":"prod","name":"other"}`}},
		{"cluster_revision": {"0"}, "app_revision": {"0"}, "planned_app": {oobPlannedApp}, "planned_pushed": {"null"}},
	} {
		badResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/oob/remove", cookies, badForm, false)
		badResp.Body.Close()
		if badResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("bad /remove form %v = %d, want 400", badForm, badResp.StatusCode)
		}
	}

	if err := orch.Deploy(ctx, model.App{
		Project: oobRef.Project, Environment: oobRef.Environment, Name: oobRef.Name,
		Containers: []model.Container{{Name: "web", Image: "nginx:1.25", Replicas: 1}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	driftResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/oob/remove", cookies, url.Values{
		"cluster_revision": {"0"},
		"app_revision":     {"0"},
		"planned_app":      {oobPlannedApp},
	}, false)
	driftResp.Body.Close()
	if driftResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("drift /remove = %d, want 303 to failed op", driftResp.StatusCode)
	}
	driftOp := waitConsoleOp(t, svc, strings.TrimPrefix(driftResp.Header.Get("Location"), "/console/operations/"))
	if driftOp.Status != store.OpFailed || !strings.Contains(driftOp.Error, "changed meanwhile") {
		t.Fatalf("drift remove op = %+v, want failed with changed meanwhile", driftOp)
	}
	if gotOOB, err := orch.App(ctx, oobRef); err != nil || len(gotOOB.Images) != 1 || gotOOB.Images[0] != "nginx:1.25" {
		t.Fatalf("oob app damaged by stale planned_app remove: app=%+v err=%v", gotOOB, err)
	}
}

func TestConsoleNewAppCannotOverwriteExistingWorkloadWithoutSQLiteRecord(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
		Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "legacy"}
	if err := orch.Deploy(ctx, model.App{
		Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
		Containers: []model.Container{{Name: "web", Image: "nginx:1.24", Replicas: 1}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	svc := server.NewServiceWithBootID(orch, st, "boot-console-no-overwrite")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})
	cookies := loginConsoleSession(t, ts, authSvc)

	resp := consoleReq(t, http.MethodPost, ts.URL+"/console/apps/new", cookies, url.Values{
		"project": {"acme"}, "environment": {"prod"}, "name": {"legacy"},
		"container_name": {"web"}, "image": {"busybox:1.37"}, "replicas": {"1"},
		"route_mode": {"none"}, "cluster_revision": {"0"}, "app_revision": {"0"},
	}, false)
	body := readBody(t, resp)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("POST /console/apps/new over existing live workload = %d, want 409 Conflict\n%s", resp.StatusCode, body)
	}
	if !strings.Contains(body, "already exists") {
		t.Fatalf("expected already exists message in response:\n%s", body)
	}
	liveApp, err := orch.App(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if len(liveApp.Images) != 1 || liveApp.Images[0] != "nginx:1.24" {
		t.Fatalf("existing live workload was overwritten: images=%v", liveApp.Images)
	}
	if _, err := st.GetApp(ctx, ref); err != store.ErrNotFound {
		t.Fatalf("SQLite record unexpectedly created: err=%v", err)
	}
}

func TestConsoleRenameRoutePreservesExistingPathsAndRemovingEnvRefPreservesSecret(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(ctx, orchestratortest.Host{}, model.Node{
		Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.ServeDefaultHostsUnder(ctx, "c1.example.com"); err != nil {
		t.Fatal(err)
	}
	svc := server.NewServiceWithBootID(orch, st, "boot-console-route-secret")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})
	cookies := loginConsoleSession(t, ts, authSvc)

	spec := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "api",
		Containers: []model.ContainerSpec{{
			Name: "web", Image: "nginx:1.26", Port: 8080, Replicas: 1,
			Env: map[string]string{
				"MODE":   "prod",
				"DB_URL": "${secrets.DB_URL}",
			},
		}},
		Routes: []model.Route{
			{
				Name:        "ingress",
				DefaultHost: true,
				Paths: []model.RoutePath{
					{Path: "/api", Container: "web"},
					{Path: "/events", Container: "web"},
				},
			},
			{
				Name:  "metrics",
				Host:  "metrics.example.com",
				Paths: []model.RoutePath{{Path: "/metrics", Container: "web"}},
			},
		},
	}
	op, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: 0,
		ExpectedAppRevision:     0,
		Secrets:                 map[string]string{"DB_URL": "postgres://keep-me"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if fin := waitConsoleOp(t, svc, op.ID); fin.Status != store.OpSucceeded {
		t.Fatalf("seed deploy = %+v", fin)
	}

	editResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/api/edit", cookies, url.Values{
		"container_name":   {"web"},
		"image":            {"nginx:1.27"},
		"port":             {"8080"},
		"replicas":         {"1"},
		"env":              {"MODE=prod"},
		"route_mode":       {"default"},
		"route_name":       {"public"},
		"orig_route_name":  {"ingress"},
		"cluster_revision": {"0"},
		"app_revision":     {"1"},
	}, false)
	editBody := readBody(t, editResp)
	if editResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST edit = %d, want 303\n%s", editResp.StatusCode, editBody)
	}
	if fin := waitConsoleOp(t, svc, strings.TrimPrefix(editResp.Header.Get("Location"), "/console/operations/")); fin.Status != store.OpSucceeded {
		t.Fatalf("edit op = %+v", fin)
	}

	rec, err := st.GetApp(ctx, spec.Ref())
	if err != nil {
		t.Fatal(err)
	}
	var renamed *model.Route
	hasMetrics := false
	for i := range rec.Spec.Routes {
		if rec.Spec.Routes[i].Name == "public" {
			renamed = &rec.Spec.Routes[i]
		}
		if rec.Spec.Routes[i].Name == "metrics" {
			hasMetrics = true
		}
	}
	if renamed == nil {
		t.Fatalf("renamed route 'public' missing: %+v", rec.Spec.Routes)
	}
	if len(renamed.Paths) != 2 || renamed.Paths[0].Path != "/api" || renamed.Paths[1].Path != "/events" {
		t.Fatalf("renamed route paths = %+v, want /api and /events preserved", renamed.Paths)
	}
	if !hasMetrics {
		t.Fatalf("sibling route 'metrics' lost: %+v", rec.Spec.Routes)
	}

	secs, err := orch.AppSecrets(ctx, spec.Ref())
	if err != nil || secs["DB_URL"] != "postgres://keep-me" {
		t.Fatalf("AppSecrets after removing env ref = %v (err=%v), want DB_URL preserved", secs, err)
	}
	if rec.SecretHashes["DB_URL"] != model.SecretValueHash("postgres://keep-me") {
		t.Fatalf("SQLite SecretHashes = %v, want DB_URL hash preserved", rec.SecretHashes)
	}

	rotUnused := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/api/secrets", cookies, url.Values{
		"action":           {"set"},
		"key":              {"DB_URL"},
		"value":            {"postgres://rotated-unused"},
		"cluster_revision": {"0"},
		"app_revision":     {"2"},
	}, false)
	rotUnused.Body.Close()
	if rotUnused.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /secrets rotate unused = %d, want 303", rotUnused.StatusCode)
	}
	if fin := waitConsoleOp(t, svc, strings.TrimPrefix(rotUnused.Header.Get("Location"), "/console/operations/")); fin.Status != store.OpSucceeded {
		t.Fatalf("rotate unused op = %+v", fin)
	}
	recRot, _ := st.GetApp(ctx, spec.Ref())
	if _, injected := recRot.Spec.Containers[0].Env["DB_URL"]; injected {
		t.Fatalf("rotating unused secret injected it into container Env: %v", recRot.Spec.Containers[0].Env)
	}
	secsRot, _ := orch.AppSecrets(ctx, spec.Ref())
	if secsRot["DB_URL"] != "postgres://rotated-unused" {
		t.Fatalf("rotated unused secret = %q, want postgres://rotated-unused", secsRot["DB_URL"])
	}

	collideResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/api/edit", cookies, url.Values{
		"container_name":   {"web"},
		"image":            {"nginx:1.27"},
		"port":             {"8080"},
		"replicas":         {"1"},
		"env":              {"MODE=prod"},
		"route_mode":       {"default"},
		"route_name":       {"metrics"},
		"orig_route_name":  {"public"},
		"cluster_revision": {"0"},
		"app_revision":     {"3"},
	}, false)
	collideResp.Body.Close()
	if collideResp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("renaming route to sibling name = %d, want 422", collideResp.StatusCode)
	}

	reAddResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/api/edit", cookies, url.Values{
		"container_name":   {"frontend"},
		"image":            {"nginx:1.27"},
		"port":             {"8080"},
		"replicas":         {"1"},
		"env":              {"MODE=prod\nDB_URL=${secrets.DB_URL}"},
		"route_mode":       {"default"},
		"route_name":       {"public"},
		"orig_route_name":  {"public"},
		"cluster_revision": {"0"},
		"app_revision":     {"3"},
	}, false)
	reAddBody := readBody(t, reAddResp)
	if reAddResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("re-referencing preserved secret = %d, want 303\n%s", reAddResp.StatusCode, reAddBody)
	}
	if fin := waitConsoleOp(t, svc, strings.TrimPrefix(reAddResp.Header.Get("Location"), "/console/operations/")); fin.Status != store.OpSucceeded {
		t.Fatalf("re-add op = %+v", fin)
	}
	recRenamed, _ := st.GetApp(ctx, spec.Ref())
	for _, rt := range recRenamed.Spec.Routes {
		for _, p := range rt.Paths {
			if p.Container != "frontend" {
				t.Fatalf("route %s path %s container = %q, want frontend", rt.Name, p.Path, p.Container)
			}
		}
	}

	delResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/api/secrets", cookies, url.Values{
		"action":           {"delete"},
		"key":              {"DB_URL"},
		"cluster_revision": {"0"},
		"app_revision":     {"4"},
	}, false)
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /secrets delete = %d, want 303", delResp.StatusCode)
	}
	if fin := waitConsoleOp(t, svc, strings.TrimPrefix(delResp.Header.Get("Location"), "/console/operations/")); fin.Status != store.OpSucceeded {
		t.Fatalf("delete secret op = %+v", fin)
	}
	secsAfterDel, err := orch.AppSecrets(ctx, spec.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := secsAfterDel["DB_URL"]; exists {
		t.Fatalf("DB_URL still present after explicit delete: %v", secsAfterDel)
	}
}

type hookOrchestrator struct {
	*orchestratortest.Fake
	onBeforeApps func()
	onApps       func()
	onRunning    func()
}

func (h *hookOrchestrator) Apps(ctx context.Context) ([]model.AppState, error) {
	if h.onBeforeApps != nil {
		h.onBeforeApps()
	}
	apps, err := h.Fake.Apps(ctx)
	if h.onApps != nil {
		h.onApps()
	}
	return apps, err
}

func (h *hookOrchestrator) Running(ctx context.Context) ([]model.Running, error) {
	running, err := h.Fake.Running(ctx)
	if h.onRunning != nil {
		h.onRunning()
	}
	return running, err
}

func TestConsoleRemoveFormMatchesDisplayedDeploymentWhenReplacedMidRender(t *testing.T) {
	t.Parallel()

	t.Run("managed app replaced during page render cannot be deleted by unchanged form", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		baseOrch := &orchestratortest.Fake{}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		orch := &hookOrchestrator{Fake: baseOrch}
		svc := server.NewServiceWithBootID(orch, st, "boot-mid-render")
		authSvc := auth.New(st)
		srv := server.New(svc, authSvc)
		ts := httptest.NewServer(srv)
		t.Cleanup(func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})
		cookies := loginConsoleSession(t, ts, authSvc)

		ref := model.AppRef{Project: "acme", Environment: "prod", Name: "web"}
		op1, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
			Spec: model.AppSpec{
				Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
				Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.26", Replicas: 1}},
			},
			Source:                  model.AppSourceConsole,
			ExpectedClusterRevision: 0,
			ExpectedAppRevision:     0,
		})
		if err != nil {
			t.Fatalf("deploy 1.26: %v", err)
		}
		if fin := waitConsoleOp(t, svc, op1.ID); fin.Status != store.OpSucceeded {
			t.Fatalf("deploy 1.26 op = %+v", fin)
		}

		replaced := false
		orch.onRunning = func() {
			if replaced {
				return
			}
			replaced = true
			op2, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
				Spec: model.AppSpec{
					Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
					Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Replicas: 1}},
				},
				Source:                  model.AppSourceConsole,
				ExpectedClusterRevision: 0,
				ExpectedAppRevision:     1,
			})
			if err != nil {
				t.Errorf("mid-render deploy 1.27: %v", err)
				return
			}
			if fin := waitConsoleOp(t, svc, op2.ID); fin.Status != store.OpSucceeded {
				t.Errorf("mid-render deploy 1.27 op = %+v", fin)
			}
		}

		pageResp := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/web", cookies, nil, false)
		pageBody := readBody(t, pageResp)
		if pageResp.StatusCode != http.StatusOK {
			t.Fatalf("GET app page = %d\n%s", pageResp.StatusCode, pageBody)
		}
		if !replaced {
			t.Fatal("mid-render hook did not fire")
		}
		if !strings.Contains(pageBody, "nginx:1.26") {
			t.Fatalf("page did not display nginx:1.26:\n%s", pageBody)
		}

		rmResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/web/remove", cookies, url.Values{
			"cluster_revision": {extractHiddenInput(t, pageBody, "cluster_revision")},
			"app_revision":     {extractHiddenInput(t, pageBody, "app_revision")},
			"planned_app":      {extractHiddenInput(t, pageBody, "planned_app")},
			"planned_pushed":   {extractHiddenInput(t, pageBody, "planned_pushed")},
		}, false)
		rmBody := readBody(t, rmResp)
		if rmResp.StatusCode != http.StatusConflict {
			t.Fatalf("submitting unchanged remove form after mid-render replace = %d, want 409\n%s", rmResp.StatusCode, rmBody)
		}
		liveApp, err := baseOrch.App(ctx, ref)
		if err != nil {
			t.Fatalf("nginx:1.27 was deleted: %v", err)
		}
		if len(liveApp.Images) != 1 || liveApp.Images[0] != "nginx:1.27" {
			t.Fatalf("live app images = %v, want [nginx:1.27]", liveApp.Images)
		}
	})

	t.Run("out-of-band app replaced during page render cannot be deleted by unchanged form", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		baseOrch := &orchestratortest.Fake{}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		ref := model.AppRef{Project: "acme", Environment: "prod", Name: "oob"}
		if err := baseOrch.Deploy(ctx, model.App{
			Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
			Containers: []model.Container{{Name: "web", Image: "nginx:1.26", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}

		orch := &hookOrchestrator{Fake: baseOrch}
		svc := server.NewServiceWithBootID(orch, st, "boot-mid-render-oob")
		authSvc := auth.New(st)
		srv := server.New(svc, authSvc)
		ts := httptest.NewServer(srv)
		t.Cleanup(func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})
		cookies := loginConsoleSession(t, ts, authSvc)

		replaced := false
		orch.onApps = func() {
			if replaced {
				return
			}
			replaced = true
			if err := baseOrch.Deploy(ctx, model.App{
				Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
				Containers: []model.Container{{Name: "web", Image: "nginx:1.27", Replicas: 1}},
			}, func(orchestrator.Progress) {}); err != nil {
				t.Errorf("mid-render OOB deploy 1.27: %v", err)
			}
		}

		pageResp := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/oob", cookies, nil, false)
		pageBody := readBody(t, pageResp)
		if pageResp.StatusCode != http.StatusOK {
			t.Fatalf("GET oob page = %d\n%s", pageResp.StatusCode, pageBody)
		}
		if !replaced {
			t.Fatal("mid-render Apps hook did not fire")
		}
		if !strings.Contains(pageBody, "nginx:1.26") {
			t.Fatalf("oob page did not display nginx:1.26:\n%s", pageBody)
		}

		rmResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/oob/remove", cookies, url.Values{
			"cluster_revision": {extractHiddenInput(t, pageBody, "cluster_revision")},
			"app_revision":     {extractHiddenInput(t, pageBody, "app_revision")},
			"planned_app":      {extractHiddenInput(t, pageBody, "planned_app")},
			"planned_pushed":   {extractHiddenInput(t, pageBody, "planned_pushed")},
		}, false)
		rmResp.Body.Close()
		if rmResp.StatusCode != http.StatusSeeOther {
			t.Fatalf("OOB remove status = %d, want 303 to failed op", rmResp.StatusCode)
		}
		fin := waitConsoleOp(t, svc, strings.TrimPrefix(rmResp.Header.Get("Location"), "/console/operations/"))
		if fin.Status != store.OpFailed || !strings.Contains(fin.Error, "changed meanwhile") {
			t.Fatalf("OOB remove op = %+v, want failed with changed meanwhile", fin)
		}
		liveApp, err := baseOrch.App(ctx, ref)
		if err != nil {
			t.Fatalf("OOB nginx:1.27 was deleted: %v", err)
		}
		if len(liveApp.Images) != 1 || liveApp.Images[0] != "nginx:1.27" {
			t.Fatalf("OOB live app images = %v, want [nginx:1.27]", liveApp.Images)
		}
	})

	t.Run("mid-render deploy before Apps displays planned image and rejects stale submit", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		baseOrch := &orchestratortest.Fake{}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		orch := &hookOrchestrator{Fake: baseOrch}
		svc := server.NewServiceWithBootID(orch, st, "boot-mid-before-apps")
		authSvc := auth.New(st)
		srv := server.New(svc, authSvc)
		ts := httptest.NewServer(srv)
		t.Cleanup(func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})
		cookies := loginConsoleSession(t, ts, authSvc)

		ref := model.AppRef{Project: "acme", Environment: "prod", Name: "web"}
		op1, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
			Spec: model.AppSpec{
				Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
				Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.26", Replicas: 1}},
			},
			Source:                  model.AppSourceConsole,
			ExpectedClusterRevision: 0,
			ExpectedAppRevision:     0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if fin := waitConsoleOp(t, svc, op1.ID); fin.Status != store.OpSucceeded {
			t.Fatalf("deploy 1.26 op = %+v", fin)
		}

		replaced := false
		orch.onBeforeApps = func() {
			if replaced {
				return
			}
			replaced = true
			op2, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
				Spec: model.AppSpec{
					Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
					Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Replicas: 1}},
				},
				Source:                  model.AppSourceConsole,
				ExpectedClusterRevision: 0,
				ExpectedAppRevision:     1,
			})
			if err != nil {
				t.Errorf("mid-render deploy 1.27: %v", err)
				return
			}
			if fin := waitConsoleOp(t, svc, op2.ID); fin.Status != store.OpSucceeded {
				t.Errorf("mid-render deploy 1.27 op = %+v", fin)
			}
		}

		pageResp := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/web", cookies, nil, false)
		pageBody := readBody(t, pageResp)
		if pageResp.StatusCode != http.StatusOK {
			t.Fatalf("GET app page = %d\n%s", pageResp.StatusCode, pageBody)
		}
		plannedApp := extractHiddenInput(t, pageBody, "planned_app")
		if !strings.Contains(pageBody, `<tr><th scope="row">Images</th><td><div class="text-sm text-base-content/80 break-all">nginx:1.26</div></td></tr>`) {
			t.Fatalf("summary Images row did not display nginx:1.26:\n%s", pageBody)
		}
		if !strings.Contains(plannedApp, "nginx:1.26") || strings.Contains(plannedApp, "nginx:1.27") {
			t.Fatalf("planned_app = %q, want nginx:1.26 and not nginx:1.27", plannedApp)
		}
		if !strings.Contains(pageBody, "r1 (console)") {
			t.Fatalf("page missing consistent revision/source from PlanRemoveApp record:\n%s", pageBody)
		}

		rmResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/web/remove", cookies, url.Values{
			"cluster_revision": {extractHiddenInput(t, pageBody, "cluster_revision")},
			"app_revision":     {extractHiddenInput(t, pageBody, "app_revision")},
			"planned_app":      {plannedApp},
			"planned_pushed":   {extractHiddenInput(t, pageBody, "planned_pushed")},
		}, false)
		rmResp.Body.Close()
		if rmResp.StatusCode != http.StatusConflict {
			t.Fatalf("stale remove after mid-render replace before Apps = %d, want 409", rmResp.StatusCode)
		}
		liveApp, err := baseOrch.App(ctx, ref)
		if err != nil || len(liveApp.Images) != 1 || liveApp.Images[0] != "nginx:1.27" {
			t.Fatalf("nginx:1.27 damaged: app=%+v err=%v", liveApp, err)
		}
	})

	t.Run("PlanRemoveApp failure hides Remove form instead of omitting planned_pushed", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		baseOrch := &orchestratortest.Fake{}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		ref := model.AppRef{Project: "acme", Environment: "prod", Name: "regapp"}
		if err := baseOrch.Deploy(ctx, model.App{
			Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
			Containers: []model.Container{{Name: "web", Image: registry.Name + "/acme/prod/regapp/web:live", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		svc := server.NewServiceWithBootID(baseOrch, st, "boot-rm-plan-err")
		authSvc := auth.New(st)
		srv := server.New(svc, authSvc)
		ts := httptest.NewServer(srv)
		t.Cleanup(func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})
		cookies := loginConsoleSession(t, ts, authSvc)

		pageResp := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/regapp", cookies, nil, false)
		pageBody := readBody(t, pageResp)
		if pageResp.StatusCode != http.StatusOK {
			t.Fatalf("GET app page = %d\n%s", pageResp.StatusCode, pageBody)
		}
		if strings.Contains(pageBody, "/remove\"") {
			t.Fatalf("Remove form rendered when PlanRemoveApp failed:\n%s", pageBody)
		}
	})

	t.Run("OOB replica-only change is rejected by RemoveApp", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		baseOrch := &orchestratortest.Fake{}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64",
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		ref := model.AppRef{Project: "acme", Environment: "prod", Name: "scaled"}
		if err := baseOrch.Deploy(ctx, model.App{
			Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
			Containers: []model.Container{{Name: "web", Image: "nginx:1.26", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		svc := server.NewServiceWithBootID(baseOrch, st, "boot-oob-want")
		authSvc := auth.New(st)
		srv := server.New(svc, authSvc)
		ts := httptest.NewServer(srv)
		t.Cleanup(func() {
			ts.Close()
			svc.Shutdown(context.Background())
			srv.Wait()
		})
		cookies := loginConsoleSession(t, ts, authSvc)

		pageResp := consoleReq(t, http.MethodGet, ts.URL+"/console/projects/acme/prod/scaled", cookies, nil, false)
		pageBody := readBody(t, pageResp)
		if pageResp.StatusCode != http.StatusOK {
			t.Fatalf("GET scaled page = %d\n%s", pageResp.StatusCode, pageBody)
		}

		if err := baseOrch.Deploy(ctx, model.App{
			Project: ref.Project, Environment: ref.Environment, Name: ref.Name,
			Containers: []model.Container{{Name: "web", Image: "nginx:1.26", Replicas: 3}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}

		rmResp := consoleReq(t, http.MethodPost, ts.URL+"/console/projects/acme/prod/scaled/remove", cookies, url.Values{
			"cluster_revision": {extractHiddenInput(t, pageBody, "cluster_revision")},
			"app_revision":     {extractHiddenInput(t, pageBody, "app_revision")},
			"planned_app":      {extractHiddenInput(t, pageBody, "planned_app")},
			"planned_pushed":   {extractHiddenInput(t, pageBody, "planned_pushed")},
		}, false)
		rmResp.Body.Close()
		if rmResp.StatusCode != http.StatusSeeOther {
			t.Fatalf("remove status = %d, want 303 to failed op", rmResp.StatusCode)
		}
		fin := waitConsoleOp(t, svc, strings.TrimPrefix(rmResp.Header.Get("Location"), "/console/operations/"))
		if fin.Status != store.OpFailed || !strings.Contains(fin.Error, "changed meanwhile") {
			t.Fatalf("replica-drift remove op = %+v, want failed with changed meanwhile", fin)
		}
		if live, err := baseOrch.App(ctx, ref); err != nil || live.Want != 3 {
			t.Fatalf("scaled app damaged: app=%+v err=%v", live, err)
		}
	})
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	var sb strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			sb.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
	return sb.String()
}
