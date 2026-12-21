package console_test

import (
	"bufio"
	"context"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"path/filepath"
	"strings"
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

func TestConsoleClusterManagePlanApplyExportAndSSE(t *testing.T) {
	defs := defaults.Load()
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer: true,
			StorageProviders: []model.StorageProviderSpec{
				{Name: "local", BuiltIn: true},
				{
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
				},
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

	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "console-cluster.db"))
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

	svc := server.NewServiceWithBootID(orch, st, "boot-console-cluster")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})

	unauth := consoleReq(t, http.MethodGet, ts.URL+"/console/cluster", nil, nil, false)
	unauth.Body.Close()
	if unauth.StatusCode != http.StatusSeeOther || unauth.Header.Get("Location") != "/console/login" {
		t.Fatalf("unauthenticated /console/cluster = %d loc=%q", unauth.StatusCode, unauth.Header.Get("Location"))
	}
	unauthExp := consoleReq(t, http.MethodGet, ts.URL+"/console/cluster/export", nil, nil, false)
	unauthExp.Body.Close()
	if unauthExp.StatusCode != http.StatusSeeOther {
		t.Fatalf("unauthenticated /console/cluster/export = %d, want 303", unauthExp.StatusCode)
	}

	cookies := loginConsoleSession(t, ts, authSvc)

	csResp := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, url.Values{"action": {"apply"}}, true)
	csResp.Body.Close()
	if csResp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-site POST /console/cluster = %d, want 403", csResp.StatusCode)
	}

	getResp := consoleReq(t, http.MethodGet, ts.URL+"/console/cluster", cookies, nil, false)
	bodyBytes, _ := io.ReadAll(getResp.Body)
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /console/cluster = %d, want 200", getResp.StatusCode)
	}
	if csp := getResp.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "default-src 'self'") {
		t.Errorf("CSP = %q, want default-src 'self'", csp)
	}
	body := html.UnescapeString(string(bodyBytes))
	for _, want := range []string{"prod", defs.Engine.Version, "block", "Metrics server"} {
		if !strings.Contains(body, want) {
			t.Errorf("/console/cluster missing %q", want)
		}
	}

	const secretTok = "console-super-secret-token-xyz"
	planForm := url.Values{
		"action":                     {"plan"},
		"cluster_revision":           {"1"},
		"domain":                     {"c1.example.com"},
		"acme_email":                 {"ops@example.com"},
		"metrics_server":             {"on"},
		"metrics_server_version":     {"v0.8.1"},
		"storage_default":            {"block"},
		"storage_provider_block":     {"on"},
		"storage_version_block":      {"v2.25.0"},
		"storage_backopt_block_fs":   {"xfs"},
		"storage_cred_block_token":   {secretTok},
	}
	planResp := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, planForm, false)
	planBytes, _ := io.ReadAll(planResp.Body)
	planResp.Body.Close()
	if planResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /console/cluster (plan) = %d, want 200\n%s", planResp.StatusCode, string(planBytes))
	}
	planHTML := string(planBytes)
	if strings.Contains(planHTML, secretTok) {
		t.Fatalf("plan preview leaked write-only secret in HTML!")
	}
	for _, want := range []string{"Plan preview", "c1.example.com", "metrics_server", "block"} {
		if !strings.Contains(planHTML, want) {
			t.Errorf("plan preview missing %q", want)
		}
	}

	staleForm := url.Values{}
	for k, v := range planForm {
		staleForm[k] = v
	}
	staleForm.Set("action", "apply")
	staleForm.Set("cluster_revision", "0")
	staleResp := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, staleForm, false)
	staleBody, _ := io.ReadAll(staleResp.Body)
	staleResp.Body.Close()
	if staleResp.StatusCode != http.StatusConflict {
		t.Fatalf("stale apply status = %d, want 409", staleResp.StatusCode)
	}
	staleHTML := string(staleBody)
	if !strings.Contains(staleHTML, `Conflicting changes (cluster is now at revision 1)`) {
		t.Fatalf("409 response missing conflict diff heading:\n%s", staleHTML)
	}
	if !strings.Contains(staleHTML, `name="cluster_revision" value="0"`) {
		t.Fatalf("409 response must not silently refresh hidden cluster_revision onto stale fields:\n%s", staleHTML)
	}
	if strings.Contains(staleHTML, `value="apply"`) {
		t.Fatalf("409 response must require refreshed preview or reload instead of offering direct apply:\n%s", staleHTML)
	}
	if strings.Contains(staleHTML, secretTok) {
		t.Fatalf("409 response leaked write-only secret")
	}

	applyForm := url.Values{}
	for k, v := range planForm {
		applyForm[k] = v
	}
	applyForm.Set("action", "apply")
	applyResp := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, applyForm, false)
	applyResp.Body.Close()
	if applyResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("apply status = %d, want 303", applyResp.StatusCode)
	}
	loc := applyResp.Header.Get("Location")
	opID, ok := strings.CutPrefix(loc, "/console/operations/")
	if !ok || opID == "" {
		t.Fatalf("apply redirect = %q, want /console/operations/<id>", loc)
	}

	sseResp := consoleReq(t, http.MethodGet, ts.URL+"/console/operations/"+opID+"/events", cookies, nil, false)
	if sseResp.StatusCode != http.StatusOK {
		sseResp.Body.Close()
		t.Fatalf("console SSE status = %d, want 200", sseResp.StatusCode)
	}
	if ct := sseResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("console SSE Content-Type = %q, want text/event-stream", ct)
	}
	var gotDone bool
	sc := bufio.NewScanner(sseResp.Body)
	for sc.Scan() {
		if sc.Text() == "event: done" {
			gotDone = true
		}
	}
	sseResp.Body.Close()
	if !gotDone {
		t.Fatal("console SSE stream did not emit done event")
	}

	opPageResp := consoleReq(t, http.MethodGet, ts.URL+loc, cookies, nil, false)
	opHTMLBytes, _ := io.ReadAll(opPageResp.Body)
	opPageResp.Body.Close()
	opHTML := string(opHTMLBytes)
	if !strings.Contains(opHTML, "/console/cluster") || !strings.Contains(opHTML, "/console/static/operation.js") {
		t.Errorf("operation page missing cluster back-link or operation.js:\n%s", opHTML)
	}
	if !strings.Contains(opHTML, `data-stage="`) {
		t.Errorf("operation page stage rows missing data-stage attribute for SSE deduplication:\n%s", opHTML)
	}

	expResp := consoleReq(t, http.MethodGet, ts.URL+"/console/cluster/export", cookies, nil, false)
	expBytes, _ := io.ReadAll(expResp.Body)
	expResp.Body.Close()
	if expResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /console/cluster/export = %d, want 200", expResp.StatusCode)
	}
	expText := string(expBytes)
	if strings.Contains(expText, secretTok) {
		t.Fatal("Console cluster export leaked plaintext secret!")
	}
	parsed, err := clusterdir.ParseCluster(expBytes)
	if err != nil {
		t.Fatalf("ParseCluster(console export): %v\n%s", err, expText)
	}
	if parsed.Domain != "c1.example.com" || !parsed.Features.MetricsServer || parsed.Storage.Default != "block" {
		t.Fatalf("exported cluster mismatch: %+v", parsed)
	}

	unauthSSE := consoleReq(t, http.MethodGet, ts.URL+"/console/operations/"+opID+"/events", nil, nil, false)
	unauthSSE.Body.Close()
	if unauthSSE.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated SSE status = %d, want 401", unauthSSE.StatusCode)
	}
	badAfter := consoleReq(t, http.MethodGet, ts.URL+"/console/operations/"+opID+"/events?after=-5", cookies, nil, false)
	badAfter.Body.Close()
	if badAfter.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid after SSE status = %d, want 400", badAfter.StatusCode)
	}
	missingSSE := consoleReq(t, http.MethodGet, ts.URL+"/console/operations/nonexistent/events", cookies, nil, false)
	missingSSE.Body.Close()
	if missingSSE.StatusCode != http.StatusNotFound {
		t.Fatalf("missing op SSE status = %d, want 404", missingSSE.StatusCode)
	}

	dupBackendForm := url.Values{
		"action":                     {"plan"},
		"cluster_revision":           {"5"},
		"storage_default":            {"block"},
		"storage_provider_block":     {"on"},
		"storage_backends_block":     {"fast fs=ext4\nfast fs=xfs"},
		"storage_cred_block_token":   {"ephemeral-secret-never-echo"},
	}
	dupResp := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, dupBackendForm, false)
	dupBody, _ := io.ReadAll(dupResp.Body)
	dupResp.Body.Close()
	if dupResp.StatusCode != http.StatusBadRequest || !strings.Contains(string(dupBody), "duplicate backend") {
		t.Fatalf("duplicate extra backend = %d\n%s", dupResp.StatusCode, string(dupBody))
	}
	if strings.Contains(string(dupBody), "ephemeral-secret-never-echo") {
		t.Fatalf("400 extra-backend error leaked write-only secret")
	}

	disabledInvalidExtra := url.Values{
		"action":                 {"plan"},
		"cluster_revision":       {"5"},
		"storage_default":        {"local"},
		"storage_backends_block": {"fast badtoken"},
	}
	disResp := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, disabledInvalidExtra, false)
	disBody, _ := io.ReadAll(disResp.Body)
	disResp.Body.Close()
	if disResp.StatusCode != http.StatusOK {
		t.Fatalf("disabled provider stale extra backends = %d, want 200\n%s", disResp.StatusCode, string(disBody))
	}

	svc.Shutdown(context.Background())
	closedSSE := consoleReq(t, http.MethodGet, ts.URL+"/console/operations/"+opID+"/events", cookies, nil, false)
	closedSSE.Body.Close()
	if closedSSE.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("post-shutdown SSE status = %d, want 503", closedSSE.StatusCode)
	}
}

func TestConsoleClusterConflictTwoSessionDifferentFieldsCannotSilentlyOverwrite(t *testing.T) {
	t.Parallel()
	defs := defaults.Load()
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer:    true,
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), PublicAddress: netip.MustParseAddr("192.0.2.10"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "console-conflict.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.PutClusterState(t.Context(), store.ClusterRecord{
		Ref:        "prod",
		Engine:     store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
		Components: map[string]string{"server": defs.Components.Server, "zot": defs.Components.Zot, "cert_manager": defs.Components.CertManager},
		UpdatedAt:  time.Now().UTC(),
	}, 0); err != nil {
		t.Fatal(err)
	}
	svc := server.NewServiceWithBootID(orch, st, "boot-console-conflict")
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})
	cookies := loginConsoleSession(t, ts, authSvc)

	form1 := url.Values{
		"action":           {"apply"},
		"cluster_revision": {"1"},
		"domain":           {"session1.example.com"},
		"storage_default":  {"local"},
	}
	r1 := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, form1, false)
	r1.Body.Close()
	if r1.StatusCode != http.StatusSeeOther {
		t.Fatalf("session 1 apply status = %d, want 303", r1.StatusCode)
	}
	opID := strings.TrimPrefix(r1.Header.Get("Location"), "/console/operations/")
	ch, unsub, err := svc.SubscribeOperation(t.Context(), opID, 0)
	if err != nil {
		t.Fatal(err)
	}
	for range ch {
	}
	unsub()

	form2 := url.Values{
		"action":           {"apply"},
		"cluster_revision": {"1"},
		"domain":           {""},
		"metrics_server":   {"on"},
		"storage_default":  {"local"},
	}
	r2 := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, form2, false)
	bodyBytes, _ := io.ReadAll(r2.Body)
	r2.Body.Close()
	body := string(bodyBytes)
	if r2.StatusCode != http.StatusConflict {
		t.Fatalf("session 2 stale apply status = %d, want 409\n%s", r2.StatusCode, body)
	}
	if !strings.Contains(body, "session1.example.com") {
		t.Fatalf("409 conflict page did not display session 1's current domain value:\n%s", body)
	}
	if !strings.Contains(body, `name="cluster_revision" value="1"`) {
		t.Fatalf("409 conflict page silently bumped hidden cluster_revision instead of keeping 1:\n%s", body)
	}
	if strings.Contains(body, `value="apply"`) {
		t.Fatalf("409 conflict page still rendered direct apply button:\n%s", body)
	}
	if !strings.Contains(body, "Reload latest settings") {
		t.Fatalf("409 conflict page missing Reload latest settings link:\n%s", body)
	}

	rRetry := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, form2, false)
	rRetry.Body.Close()
	if rRetry.StatusCode != http.StatusConflict {
		t.Fatalf("blind retry with stale revision = %d, want 409", rRetry.StatusCode)
	}

	if _, err := svc.AcquireUpgradeLock(t.Context(), "cluster.upgrade", 2*time.Minute); err != nil {
		t.Fatalf("AcquireUpgradeLock: %v", err)
	}
	formLocked := url.Values{
		"action":           {"apply"},
		"cluster_revision": {"2"},
		"domain":           {"session1.example.com"},
		"metrics_server":   {"on"},
		"storage_default":  {"local"},
	}
	rLock := consoleReq(t, http.MethodPost, ts.URL+"/console/cluster", cookies, formLocked, false)
	lockBodyBytes, _ := io.ReadAll(rLock.Body)
	rLock.Body.Close()
	lockBody := string(lockBodyBytes)
	if rLock.StatusCode != http.StatusConflict {
		t.Fatalf("apply during active lock status = %d, want 409", rLock.StatusCode)
	}
	if strings.Contains(lockBody, "Reload latest settings") {
		t.Fatalf("lock_held conflict misrendered as revision conflict:\n%s", lockBody)
	}
}
