package console_test

import (
	"context"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestConsoleNodeEnrollmentAndTwoPhaseRemoval(t *testing.T) {
	ctx := t.Context()
	orch := &orchestratortest.Fake{}
	orch.PutLiveNode(model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.1.2"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	orch.PutLiveNode(model.Node{
		Name:           "node2",
		PrivateAddress: netip.MustParseAddr("10.0.1.3"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	orch.Volumes = map[string][]string{"node2": {"pvc-app-1"}}
	orch.SetServerTLSCA("-----BEGIN CERTIFICATE-----\nCONSOLE-CA\n-----END CERTIFICATE-----\n")

	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "console-nodes.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Ref:    "demo",
		Engine: store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Source: model.AppSourceCLI,
	}, 0); err != nil {
		t.Fatal(err)
	}
	for _, nr := range []store.NodeRecord{
		{Name: "node1", ControlPlane: true, PrivateAddress: "10.0.1.2", Status: store.NodeStatusActive},
		{Name: "node2", PrivateAddress: "10.0.1.3", Status: store.NodeStatusActive},
	} {
		if err := st.UpsertNode(ctx, nr); err != nil {
			t.Fatal(err)
		}
	}

	svc := server.NewServiceWithBootID(orch, st, "boot-console-nodes")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })
	authSvc := auth.New(st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	cookies := loginConsoleSession(t, ts, authSvc)
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	doReq := func(method, path string, form url.Values) (*http.Response, string) {
		t.Helper()
		var body io.Reader
		if form != nil {
			body = strings.NewReader(form.Encode())
		}
		req, err := http.NewRequestWithContext(ctx, method, ts.URL+path, body)
		if err != nil {
			t.Fatal(err)
		}
		for _, ck := range cookies {
			req.AddCookie(ck)
		}
		if form != nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		r, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		raw, _ := io.ReadAll(r.Body)
		r.Body.Close()
		return r, string(raw)
	}

	// 1. GET /console/nodes renders Add node form and worker remove controls.
	r, page := doReq(http.MethodGet, "/console/nodes", nil)
	if r.StatusCode != http.StatusOK {
		t.Fatalf("GET /console/nodes = %d", r.StatusCode)
	}
	if !strings.Contains(page, "/console/nodes/join-tokens") || !strings.Contains(page, "/console/nodes/node2/drain") {
		t.Fatalf("nodes page missing join-tokens or drain forms:\n%s", page)
	}
	if strings.Contains(page, "/console/nodes/node1/drain") {
		t.Fatal("nodes page must not offer drain/remove for control plane node1")
	}

	// 2. Generate join token via Console -> CA-pinned command, zero -k, and revoke works.
	r, page = doReq(http.MethodPost, "/console/nodes/join-tokens", url.Values{"name": {"node3"}})
	if r.StatusCode != http.StatusOK {
		t.Fatalf("POST /console/nodes/join-tokens = %d\n%s", r.StatusCode, page)
	}
	unescaped := html.UnescapeString(page)
	if !strings.Contains(unescaped, "--cacert") || strings.Contains(unescaped, " -k") || strings.Contains(unescaped, "--insecure") {
		t.Fatalf("Console join command missing --cacert or contains insecure flag:\n%s", unescaped)
	}
	toks, _ := st.ListJoinTokens(ctx)
	if len(toks) != 1 {
		t.Fatalf("expected 1 join token in store, got %d", len(toks))
	}
	r, _ = doReq(http.MethodPost, "/console/nodes/join-tokens/"+toks[0].ID+"/revoke", url.Values{})
	if r.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST revoke = %d, want 303", r.StatusCode)
	}
	if len(orch.JoinTokens()) != 0 {
		t.Fatalf("orchestrator join token not revoked: %v", orch.JoinTokens())
	}

	// 3. Phase 1 drain without lose_volumes shows local volume warning inline.
	curState, _ := st.GetClusterState(ctx)
	r, page = doReq(http.MethodPost, "/console/nodes/node2/drain", url.Values{
		"cluster_revision": {strconv.FormatInt(curState.Revision, 10)},
	})
	if r.StatusCode != http.StatusConflict || !strings.Contains(page, "pvc-app-1") {
		t.Fatalf("drain without lose_volumes = %d, want 409 mentioning pvc-app-1:\n%s", r.StatusCode, page)
	}

	// 4. Phase 1 drain with lose_volumes=on redirects to operation page ("Back to Nodes") and marks pending-uninstall.
	r, _ = doReq(http.MethodPost, "/console/nodes/node2/drain", url.Values{
		"cluster_revision": {strconv.FormatInt(curState.Revision, 10)},
		"lose_volumes":     {"on"},
	})
	if r.StatusCode != http.StatusSeeOther || !strings.HasPrefix(r.Header.Get("Location"), "/console/operations/") {
		t.Fatalf("drain(lose_volumes=on) = %d loc=%q, want 303 to /console/operations/", r.StatusCode, r.Header.Get("Location"))
	}
	opID := strings.TrimPrefix(r.Header.Get("Location"), "/console/operations/")
	opResp, opPage := doReq(http.MethodGet, "/console/operations/"+opID, nil)
	if opResp.StatusCode != http.StatusOK || !strings.Contains(opPage, "Back to Nodes") || !strings.Contains(opPage, `href="/console/nodes"`) {
		t.Fatalf("node.drain operation page = %d, want Back to Nodes link:\n%s", opResp.StatusCode, opPage)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		op, _ := svc.GetOperation(ctx, opID)
		if op.Status == store.OpSucceeded {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 4b. CancelNodeRemove restores node2 to active, then re-drain for Phase 2 testing.
	curState, _ = st.GetClusterState(ctx)
	r, _ = doReq(http.MethodPost, "/console/nodes/node2/cancel-remove", url.Values{
		"cluster_revision": {strconv.FormatInt(curState.Revision, 10)},
	})
	if r.StatusCode != http.StatusSeeOther || r.Header.Get("Location") != "/console/nodes" {
		t.Fatalf("cancel-remove = %d loc=%q, want 303 /console/nodes", r.StatusCode, r.Header.Get("Location"))
	}
	curState, _ = st.GetClusterState(ctx)
	r, _ = doReq(http.MethodPost, "/console/nodes/node2/drain", url.Values{
		"cluster_revision": {strconv.FormatInt(curState.Revision, 10)},
		"lose_volumes":     {"on"},
	})
	if r.StatusCode != http.StatusSeeOther {
		t.Fatalf("re-drain = %d, want 303", r.StatusCode)
	}
	reDrainOpID := strings.TrimPrefix(r.Header.Get("Location"), "/console/operations/")
	for time.Now().Before(deadline) {
		op, _ := svc.GetOperation(ctx, reDrainOpID)
		if op.Status == store.OpSucceeded {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 5. GET /console/nodes shows pending-uninstall + host uninstall command, and never auto-injects hidden lose_volumes=1.
	r, page = doReq(http.MethodGet, "/console/nodes", nil)
	if !strings.Contains(page, "pending-uninstall") || !strings.Contains(page, "agent-uninstall.sh") {
		t.Fatalf("nodes page missing pending-uninstall or uninstall command:\n%s", page)
	}
	if strings.Contains(page, `<input type="hidden" name="lose_volumes"`) {
		t.Fatalf("nodes page must not auto-inject hidden lose_volumes input on Force remove")
	}

	// 6. Phase 2 remove while node2 still Ready -> refuses cleanly with 409 inline error.
	curState, _ = st.GetClusterState(ctx)
	r, page = doReq(http.MethodPost, "/console/nodes/node2/remove", url.Values{
		"cluster_revision": {strconv.FormatInt(curState.Revision, 10)},
	})
	if r.StatusCode != http.StatusConflict || !strings.Contains(page, "still Ready") {
		t.Fatalf("remove while Ready = %d, want 409 still Ready:\n%s", r.StatusCode, page)
	}

	// 7. Once node2 stops (NotReady), Phase 2 remove succeeds and deletes node2.
	orch.SetNodeNotReady("node2", true)
	r, _ = doReq(http.MethodPost, "/console/nodes/node2/remove", url.Values{
		"cluster_revision": {strconv.FormatInt(curState.Revision, 10)},
	})
	if r.StatusCode != http.StatusSeeOther || !strings.HasPrefix(r.Header.Get("Location"), "/console/operations/") {
		t.Fatalf("remove after NotReady = %d loc=%q, want 303 to /console/operations/", r.StatusCode, r.Header.Get("Location"))
	}
	opID2 := strings.TrimPrefix(r.Header.Get("Location"), "/console/operations/")
	for time.Now().Before(deadline) {
		op, _ := svc.GetOperation(ctx, opID2)
		if op.Status == store.OpSucceeded {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := st.GetNode(ctx, "node2"); err != store.ErrNotFound {
		t.Fatalf("SQLite GetNode(node2) after Console remove = %v, want ErrNotFound", err)
	}
}

func TestConsoleNodeSecurityInputValidationAndErrorRedaction(t *testing.T) {
	ctx := t.Context()
	orch := &orchestratortest.Fake{}
	orch.PutLiveNode(model.Node{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.1.2"), Architecture: "amd64", MemoryMiB: 2048})
	orch.PutLiveNode(model.Node{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.1.3"), Architecture: "amd64", MemoryMiB: 2048})
	orch.Volumes = map[string][]string{"node2": {"vol-1"}}
	orch.SetServerTLSCA("-----BEGIN CERTIFICATE-----\nCONSOLE-CA\n-----END CERTIFICATE-----\n")

	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "console-nodes-sec.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Ref:    "demo",
		Engine: store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Source: model.AppSourceCLI,
	}, 0); err != nil {
		t.Fatal(err)
	}
	for _, nr := range []store.NodeRecord{
		{Name: "node1", ControlPlane: true, PrivateAddress: "10.0.1.2", Status: store.NodeStatusActive},
		{Name: "node2", PrivateAddress: "10.0.1.3", Status: store.NodeStatusActive},
	} {
		if err := st.UpsertNode(ctx, nr); err != nil {
			t.Fatal(err)
		}
	}

	svc := server.NewServiceWithBootID(orch, st, "boot-console-nodes-sec")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })
	authSvc := auth.New(st)
	ts := httptest.NewServer(server.New(svc, authSvc))
	t.Cleanup(ts.Close)

	cookies := loginConsoleSession(t, ts, authSvc)
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	doReq := func(method, path string, form url.Values, auth bool, extraHeaders map[string]string) (*http.Response, string) {
		t.Helper()
		var body io.Reader
		if form != nil {
			body = strings.NewReader(form.Encode())
		}
		req, err := http.NewRequestWithContext(ctx, method, ts.URL+path, body)
		if err != nil {
			t.Fatal(err)
		}
		if auth {
			for _, ck := range cookies {
				req.AddCookie(ck)
			}
		}
		if form != nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		r, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		raw, _ := io.ReadAll(r.Body)
		r.Body.Close()
		return r, string(raw)
	}

	// Unauthenticated POST redirects to /console/login.
	r, _ := doReq(http.MethodPost, "/console/nodes/join-tokens", url.Values{}, false, nil)
	if r.StatusCode != http.StatusSeeOther || r.Header.Get("Location") != "/console/login" {
		t.Fatalf("unauthenticated POST = %d loc=%q, want 303 /console/login", r.StatusCode, r.Header.Get("Location"))
	}

	// Cross-site POST rejected by CSRF protection.
	r, _ = doReq(http.MethodPost, "/console/nodes/join-tokens", url.Values{}, true, map[string]string{
		"Sec-Fetch-Site": "cross-site",
		"Origin":         "https://evil.example",
	})
	if r.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-site POST = %d, want 403", r.StatusCode)
	}

	// Missing and negative cluster_revision return 400.
	for _, rev := range []string{"", "-1", "abc"} {
		r, _ = doReq(http.MethodPost, "/console/nodes/node2/drain", url.Values{"cluster_revision": {rev}}, true, nil)
		if r.StatusCode != http.StatusBadRequest {
			t.Errorf("drain with cluster_revision=%q = %d, want 400", rev, r.StatusCode)
		}
	}

	// force=false and lose_volumes=false must NOT be treated as true.
	curState, _ := st.GetClusterState(ctx)
	r, page := doReq(http.MethodPost, "/console/nodes/node2/remove", url.Values{
		"cluster_revision": {strconv.FormatInt(curState.Revision, 10)},
		"force":            {"false"},
		"lose_volumes":     {"false"},
	}, true, nil)
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("remove with force=false on active worker = %d, want 409 refusal:\n%s", r.StatusCode, page)
	}
	r, page = doReq(http.MethodPost, "/console/nodes/node2/remove", url.Values{
		"cluster_revision": {strconv.FormatInt(curState.Revision, 10)},
		"force":            {"1"},
		"lose_volumes":     {"false"},
	}, true, nil)
	if r.StatusCode != http.StatusConflict || !strings.Contains(page, "vol-1") {
		t.Fatalf("force remove with lose_volumes=false = %d, want 409 volume refusal:\n%s", r.StatusCode, page)
	}

	// Invalid name preserves use_private_link checkbox and escapes HTML metacharacters.
	r, page = doReq(http.MethodPost, "/console/nodes/join-tokens", url.Values{
		"name":             {"<script>alert(1)</script>"},
		"use_private_link": {"on"},
	}, true, nil)
	if r.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid join token name = %d, want 400", r.StatusCode)
	}
	if strings.Contains(page, "<script>alert(1)</script>") {
		t.Fatalf("unescaped HTML rendered in nodes page")
	}
	if !strings.Contains(page, `name="use_private_link" class="checkbox checkbox-sm" checked`) {
		t.Fatalf("use_private_link checkbox state was not preserved on validation error")
	}

	// Oversized form returns 413.
	r, _ = doReq(http.MethodPost, "/console/nodes/join-tokens", url.Values{
		"name": {strings.Repeat("a", 300<<10)},
	}, true, nil)
	if r.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized form = %d, want 413", r.StatusCode)
	}

	// Internal orchestrator error returns 500 and redacts raw backend details.
	orch.Fail("CreateJoinToken", context.DeadlineExceeded)
	r, page = doReq(http.MethodPost, "/console/nodes/join-tokens", url.Values{"name": {"node9"}}, true, nil)
	orch.Fail("CreateJoinToken", nil)
	if r.StatusCode != http.StatusInternalServerError || strings.Contains(page, "deadline exceeded") {
		t.Fatalf("internal error = %d (leaked=%v), want 500 with redacted message", r.StatusCode, strings.Contains(page, "deadline exceeded"))
	}
}
