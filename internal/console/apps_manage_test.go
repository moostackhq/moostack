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
