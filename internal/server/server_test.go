package server_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

type fakeCluster struct {
	nodes  []model.NodeState
	state  model.ClusterState
	envs   []model.EnvironmentRef
	apps   []model.AppState
	runs   []model.Running
	caps   orchestrator.Capabilities
	logsFn func(ctx context.Context, app model.AppRef, o orchestrator.LogOptions, w io.Writer) error
	execFn func(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error
}

func (f *fakeCluster) Capabilities() orchestrator.Capabilities { return f.caps }
func (f *fakeCluster) IsReservedScope(name string) bool {
	return name == "default" || name == "moostack-system"
}
func (f *fakeCluster) ClusterState(context.Context) (model.ClusterState, error) {
	return f.state, nil
}
func (f *fakeCluster) ReconcileACME(context.Context, model.ACMEConfig, []model.Node, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) ReconcileFeatures(context.Context, model.ClusterFeatures, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) ReconcileStorage(context.Context, model.StorageConfig, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) StorageCredentials(context.Context, string) (map[string]string, error) {
	return nil, nil
}
func (f *fakeCluster) ServeConsoleAt(context.Context, string) error         { return nil }
func (f *fakeCluster) ServeDefaultHostsUnder(context.Context, string) error { return nil }
func (f *fakeCluster) Check(model.App) error                                { return nil }
func (f *fakeCluster) CheckOnCluster(context.Context, model.App) error { return nil }
func (f *fakeCluster) AppSecrets(context.Context, model.AppRef) (map[string]string, error) {
	return map[string]string{}, nil
}
func (f *fakeCluster) PutAppSecrets(context.Context, model.AppRef, map[string]string) error {
	return nil
}
func (f *fakeCluster) Deploy(context.Context, model.App, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) Certificate(context.Context, model.AppRef, []string, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) Remove(context.Context, model.AppRef, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) Environments(context.Context) ([]model.EnvironmentRef, error) {
	return f.envs, nil
}
func (f *fakeCluster) Apps(context.Context) ([]model.AppState, error) {
	return f.apps, nil
}
func (f *fakeCluster) App(_ context.Context, ref model.AppRef) (model.AppState, error) {
	for _, a := range f.apps {
		if a.Ref() == ref {
			return a, nil
		}
	}
	return model.AppState{}, orchestrator.ErrNoApp
}
func (f *fakeCluster) Running(context.Context) ([]model.Running, error) {
	return f.runs, nil
}
func (f *fakeCluster) ContainerLogs(_ context.Context, _ string, _ orchestrator.LogOptions, w io.Writer) error {
	_, err := io.WriteString(w, "container log line\n")
	return err
}
func (f *fakeCluster) Nodes(context.Context) ([]model.NodeState, error) {
	return f.nodes, nil
}
func (f *fakeCluster) CreateJoinToken(context.Context, time.Duration) (model.JoinToken, error) {
	return model.JoinToken{}, nil
}
func (f *fakeCluster) DeleteJoinToken(context.Context, string) error { return nil }
func (f *fakeCluster) ReconcileNodeIsolation(context.Context, []model.Node, string) error {
	return nil
}
func (f *fakeCluster) ReconcileNodeCertificates(context.Context, model.ACMEConfig, model.Node, string) error {
	return nil
}
func (f *fakeCluster) DrainNode(context.Context, string, orchestrator.RemoveOptions, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) UncordonNode(context.Context, string) error { return nil }
func (f *fakeCluster) DeleteNode(context.Context, string, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) WaitNodeReady(context.Context, model.Node, func(orchestrator.Progress)) error {
	return nil
}
func (f *fakeCluster) NodeVolumes(context.Context, string) ([]string, error) { return nil, nil }
func (f *fakeCluster) RenderWorkerJoinScript(model.WorkerJoinScriptConfig) (string, error) {
	return "", nil
}
func (f *fakeCluster) RenderWorkerJoinPayload(model.Node, model.JoinBundle) (model.WorkerJoinPayload, error) {
	return model.WorkerJoinPayload{}, nil
}
func (f *fakeCluster) NodeUninstallCommand() string { return "sudo agent-uninstall.sh" }
func (f *fakeCluster) ServerImage(context.Context) (string, error) {
	return "ghcr.io/moostackhq/server:v0.1.0", nil
}
func (f *fakeCluster) RunBuildJob(context.Context, model.BuildJobSpec, func(string)) (model.BuildJobResult, error) {
	return model.BuildJobResult{}, nil
}
func (f *fakeCluster) ServerTLSCA(context.Context) (string, error) {
	return "", nil
}
func (f *fakeCluster) Logs(ctx context.Context, app model.AppRef, o orchestrator.LogOptions, w io.Writer) error {
	if f.logsFn != nil {
		return f.logsFn(ctx, app, o, w)
	}
	if _, err := f.App(ctx, app); err != nil {
		return err
	}
	_, err := io.WriteString(w, "[pod/web-1/web] hello\n[pod/web-1/web] world\n")
	return err
}
func (f *fakeCluster) Exec(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error {
	if f.execFn != nil {
		return f.execFn(ctx, app, o)
	}
	return orchestrator.ErrNoApp
}

func newTestServer(t *testing.T, cluster *fakeCluster) (*server.Server, *auth.Service, *httptest.Server) {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	authSvc := auth.New(st)
	svc := server.NewService(cluster, st)
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return srv, authSvc, ts
}

func sampleCluster() *fakeCluster {
	return &fakeCluster{
		nodes: []model.NodeState{{
			Name:         "node1",
			ControlPlane: true,
			Readiness:    model.NodeReady,
			Architecture: "amd64",
			Version:      "v1.37.2+k3s1",
			MemoryMiB:    2048,
			Address:      "10.0.0.10",
		}},
		state: model.ClusterState{
			Domain:   "c1.example.com",
			Features: model.ClusterFeatures{MetricsServer: true},
			Storage:  []model.StorageProviderState{{Name: "local", Ready: true}},
		},
		envs: []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
		apps: []model.AppState{{
			Project:     "acme",
			Environment: "prod",
			Name:        "web",
			Ready:       1,
			Want:        1,
			Containers:  []string{"web"},
			Images:      []string{"nginx:1.27"},
			Hosts:       []string{"web.example.com"},
		}},
		runs: []model.Running{{
			Project:     "acme",
			Environment: "prod",
			App:         "web",
			Instance:    "web-abc-123",
			Container:   "web",
			Image:       "nginx:1.27",
			ID:          "acme-prod-web/web-abc-123/web",
		}},
		caps: orchestrator.Capabilities{
			MetricsServer: true,
			StorageProviders: []model.StorageProviderSpec{
				{Name: "local", BuiltIn: true},
			},
		},
	}
}

func TestAPIAuthAndReadEndpoints(t *testing.T) {
	fc := sampleCluster()
	_, authSvc, ts := newTestServer(t, fc)

	res, err := http.Get(ts.URL + "/api/v1/healthz")
	if err != nil {
		t.Fatalf("GET healthz: %v", err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", res.StatusCode)
	}

	for _, path := range []string{
		"/api/v1/auth/tokens",
		"/api/v1/cluster/status",
		"/api/v1/cluster/nodes",
		"/api/v1/apps",
		"/api/v1/apps/acme/prod/web",
		"/api/v1/apps/acme/prod/web/logs",
		"/api/v1/apps/acme/prod/web/exec?command=true",
	} {
		r, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusUnauthorized {
			t.Errorf("unauthenticated GET %s status = %d, want 401", path, r.StatusCode)
		}
	}

	boot := authSvc.IssueLoginToken()
	loginBody := `{"bootstrap_token":"` + boot + `","password":"very-strong-password-123","token_name":"laptop"}`
	lr, err := http.Post(ts.URL+"/api/v1/auth/login", "application/json", strings.NewReader(loginBody))
	if err != nil {
		t.Fatalf("POST /api/v1/auth/login: %v", err)
	}
	defer lr.Body.Close()
	if lr.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(lr.Body)
		t.Fatalf("login status = %d: %s", lr.StatusCode, b)
	}
	var loginResp server.LoginResponse
	if err := json.NewDecoder(lr.Body).Decode(&loginResp); err != nil {
		t.Fatalf("decode login response: %v", err)
	}
	if !auth.IsAPIToken(loginResp.Token) {
		t.Fatalf("returned token %q is not a valid API token", loginResp.Token)
	}

	authGet := func(path string) *http.Response {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+path, nil)
		req.Header.Set("Authorization", "Bearer "+loginResp.Token)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		return r
	}

	sr := authGet("/api/v1/cluster/status")
	defer sr.Body.Close()
	if sr.StatusCode != http.StatusOK {
		t.Fatalf("cluster/status = %d, want 200", sr.StatusCode)
	}
	var status server.ClusterStatusResponse
	if err := json.NewDecoder(sr.Body).Decode(&status); err != nil {
		t.Fatalf("decode cluster status: %v", err)
	}
	if len(status.Nodes) != 1 || status.Nodes[0].Name != "node1" || status.State.Domain != "c1.example.com" || len(status.Apps) != 1 {
		t.Errorf("unexpected cluster status: %+v", status)
	}

	nr := authGet("/api/v1/cluster/nodes")
	defer nr.Body.Close()
	var nodes []model.NodeState
	if err := json.NewDecoder(nr.Body).Decode(&nodes); err != nil {
		t.Fatalf("decode nodes: %v", err)
	}
	if len(nodes) != 1 || nodes[0].Name != "node1" {
		t.Errorf("unexpected nodes: %+v", nodes)
	}

	ar := authGet("/api/v1/apps")
	defer ar.Body.Close()
	var apps []model.AppState
	if err := json.NewDecoder(ar.Body).Decode(&apps); err != nil {
		t.Fatalf("decode apps: %v", err)
	}
	if len(apps) != 1 || apps[0].Name != "web" {
		t.Errorf("unexpected apps: %+v", apps)
	}

	dr := authGet("/api/v1/apps/acme/prod/web")
	defer dr.Body.Close()
	var detail server.AppDetailResponse
	if err := json.NewDecoder(dr.Body).Decode(&detail); err != nil {
		t.Fatalf("decode app detail: %v", err)
	}
	if detail.App.Name != "web" || len(detail.Running) != 1 || detail.Running[0].Instance != "web-abc-123" {
		t.Errorf("unexpected app detail: %+v", detail)
	}

	mr := authGet("/api/v1/apps/acme/prod/missing")
	mr.Body.Close()
	if mr.StatusCode != http.StatusNotFound {
		t.Errorf("missing app status = %d, want 404", mr.StatusCode)
	}
}

func TestLogsStreamingChunkedAndSSE(t *testing.T) {
	fc := sampleCluster()
	_, authSvc, ts := newTestServer(t, fc)
	tok, err := authSvc.MintSSHToken(t.Context())
	if err != nil {
		t.Fatalf("MintSSHToken: %v", err)
	}

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/apps/acme/prod/web/logs?tail=50", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET logs: %v", err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("logs status = %d, want 200 (%s)", res.StatusCode, body)
	}
	if !strings.Contains(string(body), "[pod/web-1/web] hello\n") {
		t.Errorf("unexpected log body: %q", body)
	}

	sseReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/apps/acme/prod/web/logs?tail=50", nil)
	sseReq.Header.Set("Authorization", "Bearer "+tok)
	sseReq.Header.Set("Accept", "text/event-stream")
	sseRes, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("GET SSE logs: %v", err)
	}
	defer sseRes.Body.Close()
	if ct := sseRes.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q, want text/event-stream", ct)
	}
	sc := bufio.NewScanner(sseRes.Body)
	var sseLines []string
	for sc.Scan() {
		sseLines = append(sseLines, sc.Text())
	}
	joined := strings.Join(sseLines, "\n")
	if !strings.Contains(joined, "data: [pod/web-1/web] hello") {
		t.Errorf("SSE body missing log line:\n%s", joined)
	}

	missReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/apps/acme/prod/nope/logs", nil)
	missReq.Header.Set("Authorization", "Bearer "+tok)
	missRes, err := http.DefaultClient.Do(missReq)
	if err != nil {
		t.Fatalf("GET missing logs: %v", err)
	}
	missRes.Body.Close()
	if missRes.StatusCode != http.StatusNotFound {
		t.Errorf("missing app logs status = %d, want 404", missRes.StatusCode)
	}
}

func TestExecWebSocketOriginCheckAndFraming(t *testing.T) {
	fc := sampleCluster()
	var gotResize orchestrator.TerminalSize
	fc.execFn = func(_ context.Context, app model.AppRef, o orchestrator.ExecOptions) error {
		if app.Name != "web" {
			return orchestrator.ErrNoApp
		}
		if o.Ready != nil {
			if err := o.Ready(); err != nil {
				return err
			}
		}
		if o.Resize != nil {
			select {
			case gotResize = <-o.Resize:
			case <-time.After(2 * time.Second):
			}
		}
		in, _ := io.ReadAll(o.Stdin)
		_, _ = io.WriteString(o.Stdout, "echo:"+string(in))
		_, _ = io.WriteString(o.Stderr, "err-line")
		return &orchestrator.ExitError{Code: 7}
	}

	_, authSvc, ts := newTestServer(t, fc)
	tok, err := authSvc.MintSSHToken(t.Context())
	if err != nil {
		t.Fatalf("MintSSHToken: %v", err)
	}

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/api/v1/apps/acme/prod/web/exec?command=/bin/sh&stdin=true&tty=true"

	badHeaders := http.Header{
		"Authorization": []string{"Bearer " + tok},
		"Origin":        []string{"https://evil.example.com"},
	}
	_, badRes, badErr := websocket.DefaultDialer.Dial(wsURL, badHeaders)
	if badErr == nil {
		t.Fatal("cross-origin exec websocket succeeded, want rejection")
	}
	if badRes == nil || badRes.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin status = %v, want 403", badRes)
	}

	goodHeaders := http.Header{
		"Authorization": []string{"Bearer " + tok},
	}
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, goodHeaders)
	if err != nil {
		t.Fatalf("Dial exec ws: %v", err)
	}
	defer conn.Close()

	resizeMsg := append([]byte{server.ExecChannelResize}, []byte(`{"width":120,"height":40}`)...)
	if err := conn.WriteMessage(websocket.BinaryMessage, resizeMsg); err != nil {
		t.Fatalf("write resize: %v", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, append([]byte{server.ExecChannelStdin}, []byte("hello")...)); err != nil {
		t.Fatalf("write stdin: %v", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, []byte{server.ExecChannelStdinEOF}); err != nil {
		t.Fatalf("write stdin eof: %v", err)
	}

	var stdout, stderr bytes.Buffer
	var status server.ExecStatusFrame
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			if errors.Is(err, io.EOF) || websocket.IsCloseError(err, websocket.CloseNormalClosure) {
				break
			}
			t.Fatalf("ReadMessage: %v", err)
		}
		if mt != websocket.BinaryMessage || len(data) == 0 {
			continue
		}
		switch data[0] {
		case server.ExecChannelStdout:
			stdout.Write(data[1:])
		case server.ExecChannelStderr:
			stderr.Write(data[1:])
		case server.ExecChannelStatus:
			if err := json.Unmarshal(data[1:], &status); err != nil {
				t.Fatalf("unmarshal status: %v", err)
			}
		}
	}

	if gotResize.Width != 120 || gotResize.Height != 40 {
		t.Errorf("resize = %+v, want 120x40", gotResize)
	}
	if stdout.String() != "echo:hello" {
		t.Errorf("stdout = %q, want %q", stdout.String(), "echo:hello")
	}
	if stderr.String() != "err-line" {
		t.Errorf("stderr = %q, want %q", stderr.String(), "err-line")
	}
	if status.Code != 7 {
		t.Errorf("exit code = %d, want 7 (status=%+v)", status.Code, status)
	}
}

func TestTokenSocketLoginAndAPITokens(t *testing.T) {
	fc := sampleCluster()
	srv, authSvc, _ := newTestServer(t, fc)

	sockPath := filepath.Join(t.TempDir(), "server.sock")
	ln, err := server.ListenTokenSocket(sockPath)
	if err != nil {
		t.Fatalf("ListenTokenSocket: %v", err)
	}
	defer ln.Close()
	go srv.ServeTokens(t.Context(), ln)

	loginTok, err := server.RequestLoginToken(t.Context(), sockPath)
	if err != nil {
		t.Fatalf("RequestLoginToken: %v", err)
	}
	if !auth.IsLoginToken(loginTok) {
		t.Fatalf("RequestLoginToken = %q, invalid format", loginTok)
	}
	if !authSvc.RedeemLoginToken(loginTok) {
		t.Fatal("minted login token not recognized by authSvc")
	}

	apiTok, err := server.RequestAPIToken(t.Context(), sockPath)
	if err != nil {
		t.Fatalf("RequestAPIToken: %v", err)
	}
	if !auth.IsAPIToken(apiTok) {
		t.Fatalf("RequestAPIToken = %q, invalid format", apiTok)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/status", nil)
	req.Header.Set("Authorization", "Bearer "+apiTok)
	p, err := authSvc.Authenticate(t.Context(), req)
	if err != nil || p.Method != auth.MethodSSHToken {
		t.Fatalf("Authenticate(ssh token) = (%+v, %v), want ssh_token", p, err)
	}
}

func TestConsoleSetupAndSharedServiceLayer(t *testing.T) {
	fc := sampleCluster()
	dbPath := filepath.Join(t.TempDir(), "console-shared.db")
	st, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	authSvc := auth.New(st)
	svc := server.NewService(fc, st)
	srv := server.New(svc, authSvc)

	boot := authSvc.IssueLoginToken()
	form := "token=" + boot + "&password=correct-horse-battery&confirm=correct-horse-battery"
	setupReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/console/setup", strings.NewReader(form))
	setupReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	setupRec := httptest.NewRecorder()
	srv.ServeHTTP(setupRec, setupReq)
	if setupRec.Code != http.StatusSeeOther || setupRec.Header().Get("Location") != "/console/" {
		t.Fatalf("POST /console/setup = %d loc=%q body=%s", setupRec.Code, setupRec.Header().Get("Location"), setupRec.Body.String())
	}
	cookies := setupRec.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != auth.SessionCookieName {
		t.Fatalf("setup cookies = %+v", cookies)
	}

	pageReq := httptest.NewRequest(http.MethodGet, "https://console.example.com/console/", nil)
	pageReq.AddCookie(cookies[0])
	pageRec := httptest.NewRecorder()
	srv.ServeHTTP(pageRec, pageReq)
	if pageRec.Code != http.StatusOK || !strings.Contains(pageRec.Body.String(), "acme") || !strings.Contains(pageRec.Body.String(), "web.example.com") {
		t.Fatalf("GET /console/ = %d:\n%s", pageRec.Code, pageRec.Body.String())
	}
	_ = st.Close()

	st2, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("reopen sqlite: %v", err)
	}
	defer st2.Close()
	srv2 := server.New(server.NewService(fc, st2), auth.New(st2))

	afterRestartReq := httptest.NewRequest(http.MethodGet, "https://console.example.com/console/", nil)
	afterRestartReq.AddCookie(cookies[0])
	afterRestartRec := httptest.NewRecorder()
	srv2.ServeHTTP(afterRestartRec, afterRestartReq)
	if afterRestartRec.Code != http.StatusOK {
		t.Fatalf("session did not survive restart: status = %d", afterRestartRec.Code)
	}

	pwdReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/console/login", strings.NewReader("password=correct-horse-battery"))
	pwdReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	pwdRec := httptest.NewRecorder()
	srv2.ServeHTTP(pwdRec, pwdReq)
	if pwdRec.Code != http.StatusSeeOther || pwdRec.Header().Get("Location") != "/console/" {
		t.Fatalf("password login after restart = %d loc=%q", pwdRec.Code, pwdRec.Header().Get("Location"))
	}
}

func TestSSETrailingUnterminatedLineBootstrapSessionCleanupAndExecOriginScheme(t *testing.T) {
	fc := &fakeCluster{
		logsFn: func(_ context.Context, _ model.AppRef, _ orchestrator.LogOptions, w io.Writer) error {
			_, err := io.WriteString(w, "line1\ntrailing-no-newline")
			return err
		},
	}
	dbPath := filepath.Join(t.TempDir(), "s.db")
	st, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer st.Close()
	authSvc := auth.New(st)
	srv := server.New(server.NewService(fc, st), authSvc)

	boot := authSvc.IssueLoginToken()
	loginBody := `{"bootstrap_token":"` + boot + `","password":"correct-horse-battery","token_name":"ci"}`
	loginReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/api/v1/auth/login", strings.NewReader(loginBody))
	loginRec := httptest.NewRecorder()
	srv.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("bootstrap login = %d %s", loginRec.Code, loginRec.Body.String())
	}
	var loginResp server.LoginResponse
	if err := json.Unmarshal(loginRec.Body.Bytes(), &loginResp); err != nil {
		t.Fatal(err)
	}
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	var sessCount int
	if err := rawDB.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM sessions`).Scan(&sessCount); err != nil {
		t.Fatalf("counting sessions: %v", err)
	}
	if sessCount != 0 {
		t.Fatalf("bootstrap login leaked %d orphaned sessions", sessCount)
	}

	logReq := httptest.NewRequest(http.MethodGet, "https://console.example.com/api/v1/apps/acme/prod/web/logs", nil)
	logReq.Header.Set("Authorization", "Bearer "+loginResp.Token)
	logReq.Header.Set("Accept", "text/event-stream")
	logRec := httptest.NewRecorder()
	srv.ServeHTTP(logRec, logReq)
	if logRec.Code != http.StatusOK {
		t.Fatalf("SSE logs = %d %s", logRec.Code, logRec.Body.String())
	}
	gotSSE := logRec.Body.String()
	if !strings.Contains(gotSSE, "data: line1\n\n") || !strings.Contains(gotSSE, "data: trailing-no-newline\n\n") || !strings.Contains(gotSSE, "event: done\n") {
		t.Fatalf("SSE logs dropped trailing line:\n%s", gotSSE)
	}

	schemeReq := httptest.NewRequest(http.MethodGet, "https://console.example.com/api/v1/apps/acme/prod/web/exec?command=true", nil)
	schemeReq.Header.Set("Authorization", "Bearer "+loginResp.Token)
	schemeReq.Header.Set("X-Forwarded-Proto", "https")
	schemeReq.Header.Set("Origin", "http://console.example.com")
	schemeRec := httptest.NewRecorder()
	srv.ServeHTTP(schemeRec, schemeReq)
	if schemeRec.Code != http.StatusForbidden {
		t.Fatalf("exec with http:// Origin on HTTPS request = %d, want 403", schemeRec.Code)
	}

	sessID, err := authSvc.LoginWithPassword(t.Context(), "correct-horse-battery")
	if err != nil {
		t.Fatal(err)
	}
	cookieReq := httptest.NewRequest(http.MethodGet, "https://console.example.com/api/v1/apps/acme/prod/web/exec?command=true", nil)
	cookieReq.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessID})
	cookieRec := httptest.NewRecorder()
	srv.ServeHTTP(cookieRec, cookieReq)
	if cookieRec.Code != http.StatusForbidden {
		t.Fatalf("exec with session cookie and empty Origin = %d, want 403", cookieRec.Code)
	}
}

func TestTokenCRUDValidationOverflowRefuseFirstAndStoreErrors(t *testing.T) {
	fc := sampleCluster()
	dbPath := filepath.Join(t.TempDir(), "tokens.db")
	st, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	authSvc := auth.New(st)
	srv := server.New(server.NewService(fc, st), authSvc)

	boot := authSvc.IssueLoginToken()
	badNameReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/api/v1/auth/login",
		strings.NewReader(`{"bootstrap_token":"`+boot+`","password":"correct-horse-battery","token_name":"`+strings.Repeat("x", 129)+`"}`))
	badNameRec := httptest.NewRecorder()
	srv.ServeHTTP(badNameRec, badNameReq)
	if badNameRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid token_name login = %d, want 400", badNameRec.Code)
	}
	if has, err := authSvc.HasPassword(t.Context()); err != nil || has {
		t.Fatalf("invalid token_name mutated admin password: has=%v err=%v", has, err)
	}

	goodLoginReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/api/v1/auth/login",
		strings.NewReader(`{"bootstrap_token":"`+boot+`","password":"correct-horse-battery","token_name":"ops"}`))
	goodLoginRec := httptest.NewRecorder()
	srv.ServeHTTP(goodLoginRec, goodLoginReq)
	if goodLoginRec.Code != http.StatusOK {
		t.Fatalf("bootstrap login after refused token_name = %d %s", goodLoginRec.Code, goodLoginRec.Body.String())
	}
	var loginResp server.LoginResponse
	if err := json.Unmarshal(goodLoginRec.Body.Bytes(), &loginResp); err != nil {
		t.Fatal(err)
	}

	pwdLoginReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/api/v1/auth/login",
		strings.NewReader(`{"password":"correct-horse-battery","token_name":"pwd-ci"}`))
	pwdLoginRec := httptest.NewRecorder()
	srv.ServeHTTP(pwdLoginRec, pwdLoginReq)
	if pwdLoginRec.Code != http.StatusOK {
		t.Fatalf("password login = %d %s", pwdLoginRec.Code, pwdLoginRec.Body.String())
	}
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	var sessCount int
	if err := rawDB.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM sessions`).Scan(&sessCount); err != nil {
		t.Fatal(err)
	}
	if sessCount != 0 {
		t.Fatalf("password API login leaked %d sessions", sessCount)
	}

	for _, body := range []string{
		`{"name":"overflow","ttl_seconds":10000000000}`,
		`{"name":"too_long","ttl_seconds":400000000}`,
		`{"name":"neg","ttl_seconds":-1}`,
		`{"name":"ok"}{"trailing":true}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "https://console.example.com/api/v1/auth/tokens", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+loginResp.Token)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("POST /api/v1/auth/tokens %s = %d, want 400", body, rec.Code)
		}
	}

	hugeReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/api/v1/auth/tokens",
		strings.NewReader(`{"name":"`+strings.Repeat("a", 70<<10)+`"}`))
	hugeReq.Header.Set("Authorization", "Bearer "+loginResp.Token)
	hugeRec := httptest.NewRecorder()
	srv.ServeHTTP(hugeRec, hugeReq)
	if hugeRec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized POST /api/v1/auth/tokens = %d, want 413", hugeRec.Code)
	}

	createReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/api/v1/auth/tokens",
		strings.NewReader(`{"name":"deploy-bot","ttl_seconds":3600}`))
	createReq.Header.Set("Authorization", "Bearer "+loginResp.Token)
	createRec := httptest.NewRecorder()
	srv.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusCreated {
		t.Fatalf("POST /api/v1/auth/tokens = %d %s", createRec.Code, createRec.Body.String())
	}
	var created server.LoginResponse
	if err := json.Unmarshal(createRec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}

	listReq := httptest.NewRequest(http.MethodGet, "https://console.example.com/api/v1/auth/tokens", nil)
	listReq.Header.Set("Authorization", "Bearer "+loginResp.Token)
	listRec := httptest.NewRecorder()
	srv.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/auth/tokens = %d", listRec.Code)
	}
	var listed []server.TokenInfo
	if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed) != 3 {
		t.Fatalf("listed tokens = %d, want 3", len(listed))
	}

	delReq := httptest.NewRequest(http.MethodDelete, "https://console.example.com/api/v1/auth/tokens/"+created.TokenID, nil)
	delReq.Header.Set("Authorization", "Bearer "+loginResp.Token)
	delRec := httptest.NewRecorder()
	srv.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("DELETE token = %d, want 204", delRec.Code)
	}

	missDel := httptest.NewRequest(http.MethodDelete, "https://console.example.com/api/v1/auth/tokens/tok_does_not_exist", nil)
	missDel.Header.Set("Authorization", "Bearer "+loginResp.Token)
	missRec := httptest.NewRecorder()
	srv.ServeHTTP(missRec, missDel)
	if missRec.Code != http.StatusNotFound {
		t.Fatalf("DELETE missing token = %d, want 404", missRec.Code)
	}

	for _, badExec := range []string{
		"/api/v1/apps/acme/prod/web/exec?command=true&tty=maybe",
		"/api/v1/apps/acme/prod/web/exec?command=true&stdin=maybe",
		"/api/v1/apps/acme/prod/web/exec?command=true&resize=maybe",
	} {
		req := httptest.NewRequest(http.MethodGet, "https://console.example.com"+badExec, nil)
		req.Header.Set("Authorization", "Bearer "+loginResp.Token)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("GET %s = %d, want 400", badExec, rec.Code)
		}
	}

	badOrigin := httptest.NewRequest(http.MethodGet, "https://console.example.com/api/v1/apps/acme/prod/web/exec?command=true", nil)
	badOrigin.Header.Set("Authorization", "Bearer "+loginResp.Token)
	badOrigin.Header.Set("X-Forwarded-Proto", "https")
	badOrigin.Header.Set("Origin", "https://user@console.example.com/path")
	badOriginRec := httptest.NewRecorder()
	srv.ServeHTTP(badOriginRec, badOrigin)
	if badOriginRec.Code != http.StatusForbidden {
		t.Errorf("malformed Origin = %d, want 403", badOriginRec.Code)
	}

	_ = st.Close()
	hzReq := httptest.NewRequest(http.MethodGet, "https://console.example.com/api/v1/healthz", nil)
	hzRec := httptest.NewRecorder()
	srv.ServeHTTP(hzRec, hzReq)
	if hzRec.Code != http.StatusServiceUnavailable {
		t.Errorf("healthz on closed store = %d, want 503", hzRec.Code)
	}
}

func TestServerShutdownCancelsActiveExecAndTokenSocketIsNonBlocking(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	fc := &fakeCluster{
		execFn: func(ctx context.Context, _ model.AppRef, o orchestrator.ExecOptions) error {
			if o.Ready != nil {
				if err := o.Ready(); err != nil {
					return err
				}
			}
			close(started)
			<-ctx.Done()
			close(canceled)
			return ctx.Err()
		},
	}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "shutdown.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	authSvc := auth.New(st)
	srv := server.New(server.NewService(fc, st), authSvc)

	webLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(t.TempDir(), "server.sock")
	tokLn, err := server.ListenTokenSocket(sockPath)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(sockPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("token socket mode = %o, want 0600", info.Mode().Perm())
	}

	srvCtx, stopSrv := context.WithCancel(t.Context())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(srvCtx, webLn, tokLn) }()

	if _, err := server.ListenTokenSocket(sockPath); err == nil {
		t.Error("second ListenTokenSocket on active socket succeeded")
	}
	regularFile := filepath.Join(t.TempDir(), "not-a-socket")
	if err := os.WriteFile(regularFile, []byte("hi"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := server.ListenTokenSocket(regularFile); err == nil {
		t.Error("ListenTokenSocket over regular file succeeded")
	}

	stalled, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()

	tokCtx, cancelTok := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancelTok()
	apiTok, err := server.RequestAPIToken(tokCtx, sockPath)
	if err != nil {
		t.Fatalf("RequestAPIToken blocked by stalled peer: %v", err)
	}

	wsURL := "ws://" + webLn.Addr().String() + "/api/v1/apps/acme/prod/web/exec?command=sleep&command=60"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Authorization": []string{"Bearer " + apiTok}})
	if err != nil {
		t.Fatalf("Dial exec ws: %v", err)
	}
	defer conn.Close()
	if err := conn.WriteMessage(websocket.BinaryMessage, []byte{server.ExecChannelReady}); err != nil {
		t.Fatal(err)
	}
	<-started

	stopSrv()
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("active WebSocket exec was not canceled on server shutdown")
	}
	select {
	case <-serveDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Server.Serve did not finish after shutdown")
	}
}

func FuzzAPIUnauthenticatedRejected(f *testing.F) {
	f.Add("/api/v1/cluster/status")
	f.Add("/api/v1/auth/tokens")
	f.Add("/api/v1/apps/acme/prod/web/logs")
	f.Add("/api/v1/operations")
	f.Add("/api/v1/operations/op_1")
	f.Add("/api/v1/operations/op_1/events")
	f.Fuzz(func(t *testing.T, path string) {
		if !strings.HasPrefix(path, "/api/v1/") || path == "/api/v1/healthz" || path == "/api/v1/auth/login" || strings.ContainsAny(path, "\r\n ") {
			return
		}
		st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "fuzz.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		srv := server.New(server.NewService(sampleCluster(), st), auth.New(st))
		req, err := http.NewRequest(http.MethodGet, "https://console.example.com"+path, nil)
		if err != nil {
			return
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code == http.StatusOK {
			t.Fatalf("unauthenticated GET %q returned 200", path)
		}
	})
}
