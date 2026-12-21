package apiclient_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

type stubCluster struct {
	nodes  []model.NodeState
	state  model.ClusterState
	envs   []model.EnvironmentRef
	apps   []model.AppState
	runs   []model.Running
	caps   orchestrator.Capabilities
	logsFn func(ctx context.Context, app model.AppRef, o orchestrator.LogOptions, w io.Writer) error
	execFn func(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error
}

func (s *stubCluster) Capabilities() orchestrator.Capabilities { return s.caps }
func (s *stubCluster) ClusterState(context.Context) (model.ClusterState, error) {
	return s.state, nil
}
func (s *stubCluster) Environments(context.Context) ([]model.EnvironmentRef, error) {
	return s.envs, nil
}
func (s *stubCluster) Apps(context.Context) ([]model.AppState, error) { return s.apps, nil }
func (s *stubCluster) App(_ context.Context, ref model.AppRef) (model.AppState, error) {
	for _, a := range s.apps {
		if a.Ref() == ref {
			return a, nil
		}
	}
	return model.AppState{}, orchestrator.ErrNoApp
}
func (s *stubCluster) Running(context.Context) ([]model.Running, error) { return s.runs, nil }
func (s *stubCluster) ContainerLogs(context.Context, string, orchestrator.LogOptions, io.Writer) error {
	return nil
}
func (s *stubCluster) Nodes(context.Context) ([]model.NodeState, error) { return s.nodes, nil }
func (s *stubCluster) CreateJoinToken(context.Context, time.Duration) (model.JoinToken, error) {
	return model.JoinToken{}, nil
}
func (s *stubCluster) DeleteJoinToken(context.Context, string) error { return nil }
func (s *stubCluster) ReconcileNodeIsolation(context.Context, []model.Node, string) error {
	return nil
}
func (s *stubCluster) ReconcileNodeCertificates(context.Context, model.ACMEConfig, model.Node, string) error {
	return nil
}
func (s *stubCluster) DrainNode(context.Context, string, orchestrator.RemoveOptions, func(orchestrator.Progress)) error {
	return nil
}
func (s *stubCluster) UncordonNode(context.Context, string) error { return nil }
func (s *stubCluster) DeleteNode(context.Context, string, func(orchestrator.Progress)) error {
	return nil
}
func (s *stubCluster) WaitNodeReady(context.Context, model.Node, func(orchestrator.Progress)) error {
	return nil
}
func (s *stubCluster) NodeVolumes(context.Context, string) ([]string, error) { return nil, nil }
func (s *stubCluster) RenderWorkerJoinScript(model.WorkerJoinScriptConfig) (string, error) {
	return "", nil
}
func (s *stubCluster) RenderWorkerJoinPayload(model.Node, model.JoinBundle) (model.WorkerJoinPayload, error) {
	return model.WorkerJoinPayload{}, nil
}
func (s *stubCluster) NodeUninstallCommand() string { return "sudo agent-uninstall.sh" }
func (s *stubCluster) ServerImage(context.Context) (string, error) {
	return "ghcr.io/moostackhq/server:v0.1.0", nil
}
func (s *stubCluster) RunBuildJob(context.Context, model.BuildJobSpec, func(string)) (model.BuildJobResult, error) {
	return model.BuildJobResult{}, nil
}
func (s *stubCluster) ServerTLSCA(context.Context) (string, error) {
	return "", nil
}
func (s *stubCluster) IsReservedScope(name string) bool {
	return name == "default" || name == "moostack-system"
}
func (s *stubCluster) Check(model.App) error                            { return nil }
func (s *stubCluster) CheckOnCluster(context.Context, model.App) error  { return nil }
func (s *stubCluster) AppSecrets(context.Context, model.AppRef) (map[string]string, error) {
	return nil, nil
}
func (s *stubCluster) PutAppSecrets(context.Context, model.AppRef, map[string]string) error {
	return nil
}
func (s *stubCluster) Deploy(context.Context, model.App, func(orchestrator.Progress)) error {
	return nil
}
func (s *stubCluster) Certificate(context.Context, model.AppRef, []string, func(orchestrator.Progress)) error {
	return nil
}
func (s *stubCluster) Remove(context.Context, model.AppRef, func(orchestrator.Progress)) error {
	return nil
}
func (s *stubCluster) ReconcileACME(_ context.Context, acme model.ACMEConfig, _ []model.Node, _ func(orchestrator.Progress)) error {
	s.state.ACME = acme
	return nil
}
func (s *stubCluster) ReconcileFeatures(_ context.Context, want model.ClusterFeatures, _ func(orchestrator.Progress)) error {
	s.state.Features = want
	return nil
}
func (s *stubCluster) ReconcileStorage(context.Context, model.StorageConfig, func(orchestrator.Progress)) error {
	return nil
}
func (s *stubCluster) StorageCredentials(context.Context, string) (map[string]string, error) {
	return nil, nil
}
func (s *stubCluster) ServeConsoleAt(context.Context, string) error { return nil }
func (s *stubCluster) ServeDefaultHostsUnder(_ context.Context, domain string) error {
	s.state.Domain = domain
	return nil
}
func (s *stubCluster) Logs(ctx context.Context, app model.AppRef, o orchestrator.LogOptions, w io.Writer) error {
	if s.logsFn != nil {
		return s.logsFn(ctx, app, o, w)
	}
	if _, err := s.App(ctx, app); err != nil {
		return err
	}
	_, err := io.WriteString(w, "[pod/web-1/web] line-one\n")
	return err
}
func (s *stubCluster) Exec(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error {
	if s.execFn != nil {
		return s.execFn(ctx, app, o)
	}
	return orchestrator.ErrNoApp
}

func startTLSServer(t *testing.T, cl *stubCluster) (*httptest.Server, *auth.Service, string) {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	authSvc := auth.New(st)
	srv := server.New(server.NewService(cl, st), authSvc)
	ts := httptest.NewTLSServer(srv)
	t.Cleanup(ts.Close)
	leaf, err := x509.ParseCertificate(ts.TLS.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	return ts, authSvc, apiclient.CertFingerprint(leaf)
}

func TestDirectHTTPSWithCertPinAndSSHTransportParity(t *testing.T) {
	var gotResize orchestrator.TerminalSize
	cl := &stubCluster{
		nodes: []model.NodeState{{Name: "node1", ControlPlane: true, Readiness: model.NodeReady}},
		state: model.ClusterState{Domain: "c1.example.com"},
		envs:  []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
		apps:  []model.AppState{{Project: "acme", Environment: "prod", Name: "web", Ready: 1, Want: 1}},
		execFn: func(_ context.Context, app model.AppRef, o orchestrator.ExecOptions) error {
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
				case <-time.After(time.Second):
				}
			}
			in, _ := io.ReadAll(o.Stdin)
			_, _ = io.WriteString(o.Stdout, "out:"+string(in))
			_, _ = io.WriteString(o.Stderr, "err")
			return &orchestrator.ExitError{Code: 3}
		},
	}

	ts, authSvc, pin := startTLSServer(t, cl)
	ctx := t.Context()

	probed, err := apiclient.ProbeCertPin(ctx, ts.URL)
	if err != nil {
		t.Fatalf("ProbeCertPin: %v", err)
	}
	if probed != pin {
		t.Fatalf("ProbeCertPin = %q, want %q", probed, pin)
	}

	badClient, err := apiclient.NewDirect(ts.URL, "", strings.Repeat("0", 64))
	if err != nil {
		t.Fatalf("NewDirect(bad pin): %v", err)
	}
	if _, err := badClient.ClusterStatus(ctx); err == nil {
		t.Fatal("wrong cert pin succeeded, want TLS verification failure")
	}
	if err := badClient.Exec(ctx, model.AppRef{Project: "acme", Environment: "prod", Name: "web"}, orchestrator.ExecOptions{
		Command: []string{"true"},
	}); err == nil {
		t.Fatal("wrong cert pin succeeded on WebSocket Exec, want TLS verification failure")
	}

	loginClient, err := apiclient.NewDirect(ts.URL, "", pin)
	if err != nil {
		t.Fatalf("NewDirect: %v", err)
	}
	boot := authSvc.IssueLoginToken()
	loginResp, err := loginClient.Login(ctx, server.LoginRequest{
		BootstrapToken: boot,
		Password:       "very-secure-test-password",
		TokenName:      "workstation",
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	directClient, err := apiclient.NewDirect(ts.URL, loginResp.Token, pin)
	if err != nil {
		t.Fatalf("NewDirect(token): %v", err)
	}

	sshTok, err := authSvc.MintSSHToken(ctx)
	if err != nil {
		t.Fatalf("MintSSHToken: %v", err)
	}
	tcpAddr := ts.Listener.Addr().(*net.TCPAddr)
	sshClient, err := apiclient.NewSSH(
		ts.URL,
		func(ctx context.Context, _ string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", tcpAddr.String())
			if err != nil {
				return nil, err
			}
			return undatedConn{conn}, nil
		},
		[]netip.Addr{netip.MustParseAddr("127.0.0.1")},
		sshTok,
	)
	if err != nil {
		t.Fatalf("NewSSH: %v", err)
	}

	for name, client := range map[string]*apiclient.Client{
		"direct_https": directClient,
		"ssh_dialtcp":  sshClient,
	} {
		t.Run(name, func(t *testing.T) {
			status, err := client.ClusterStatus(ctx)
			if err != nil {
				t.Fatalf("ClusterStatus: %v", err)
			}
			if len(status.Nodes) != 1 || status.Nodes[0].Name != "node1" || status.State.Domain != "c1.example.com" {
				t.Errorf("unexpected status: %+v", status)
			}
			nodes, err := client.Nodes(ctx)
			if err != nil || len(nodes) != 1 || nodes[0].Name != "node1" {
				t.Errorf("Nodes = (%+v, %v)", nodes, err)
			}
			apps, err := client.Apps(ctx)
			if err != nil || len(apps) != 1 || apps[0].Name != "web" {
				t.Errorf("Apps = (%+v, %v)", apps, err)
			}
			detail, err := client.App(ctx, model.AppRef{Project: "acme", Environment: "prod", Name: "web"})
			if err != nil || detail.App.Name != "web" {
				t.Errorf("App = (%+v, %v)", detail, err)
			}
			if _, err := client.App(ctx, model.AppRef{Project: "acme", Environment: "prod", Name: "missing"}); !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("missing App err = %v, want ErrNoApp", err)
			}

			var logBuf bytes.Buffer
			if err := client.Logs(ctx, model.AppRef{Project: "acme", Environment: "prod", Name: "web"}, orchestrator.LogOptions{Tail: 20}, &logBuf); err != nil {
				t.Fatalf("Logs: %v", err)
			}
			if logBuf.String() != "[pod/web-1/web] line-one\n" {
				t.Errorf("Logs = %q", logBuf.String())
			}

			if err := client.Logs(ctx, model.AppRef{Project: "acme", Environment: "prod", Name: "missing"}, orchestrator.LogOptions{Tail: 20}, io.Discard); !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("missing Logs err = %v, want ErrNoApp", err)
			}

			resizeCh := make(chan orchestrator.TerminalSize, 1)
			resizeCh <- orchestrator.TerminalSize{Width: 100, Height: 30}
			var outBuf, errBuf bytes.Buffer
			readyCalled := false
			execErr := client.Exec(ctx, model.AppRef{Project: "acme", Environment: "prod", Name: "web"}, orchestrator.ExecOptions{
				Command: []string{"/bin/sh"},
				Stdin:   strings.NewReader("ping"),
				Stdout:  &outBuf,
				Stderr:  &errBuf,
				TTY:     true,
				Resize:  resizeCh,
				Ready: func() error {
					readyCalled = true
					return nil
				},
			})
			var exitErr *orchestrator.ExitError
			if !errors.As(execErr, &exitErr) || exitErr.Code != 3 {
				t.Fatalf("Exec err = %v, want ExitError{Code: 3}", execErr)
			}
			if !readyCalled {
				t.Error("Ready callback was not called")
			}
			if gotResize.Width != 100 || gotResize.Height != 30 {
				t.Errorf("resize = %+v, want 100x30", gotResize)
			}
			if outBuf.String() != "out:ping" || errBuf.String() != "err" {
				t.Errorf("stdout=%q stderr=%q", outBuf.String(), errBuf.String())
			}
		})
	}
}

func TestCredentialsStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	creds, err := apiclient.LoadCredentials(dir)
	if err != nil {
		t.Fatalf("LoadCredentials(empty): %v", err)
	}
	if len(creds.Servers) != 0 {
		t.Fatalf("empty creds had %d servers", len(creds.Servers))
	}

	creds.Set(apiclient.ServerAuth{
		URL:     "https://console.example.com/",
		Token:   "mst_secret",
		TokenID: "tok_1",
		CertPin: strings.Repeat("a", 64),
	})
	if err := apiclient.SaveCredentials(dir, creds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	st, err := os.Stat(filepath.Join(dir, "servers.json"))
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Errorf("servers.json mode = %o, want 0600", st.Mode().Perm())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Errorf("leftover temp file %s", e.Name())
		}
	}
	reloaded, err := apiclient.LoadCredentials(dir)
	if err != nil {
		t.Fatalf("LoadCredentials(reloaded): %v", err)
	}
	got, ok := reloaded.Lookup("https://CONSOLE.EXAMPLE.COM")
	if !ok || got.Token != "mst_secret" || reloaded.Active != "https://console.example.com" {
		t.Fatalf("reloaded = %+v (got=%+v, ok=%v)", reloaded, got, ok)
	}
	if !reloaded.Remove("https://console.example.com") || reloaded.Active != "" {
		t.Fatalf("Remove failed: %+v", reloaded)
	}

	var wg sync.WaitGroup
	for _, u := range []string{"https://a.example.com", "https://b.example.com"} {
		wg.Add(1)
		go func(srvURL string) {
			defer wg.Done()
			if err := apiclient.UpdateCredentials(dir, func(c *apiclient.Credentials) error {
				c.Set(apiclient.ServerAuth{URL: srvURL, Token: "mst_" + srvURL})
				return nil
			}); err != nil {
				t.Errorf("UpdateCredentials(%s): %v", srvURL, err)
			}
		}(u)
	}
	wg.Wait()
	both, err := apiclient.LoadCredentials(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(both.Servers) != 3 {
		t.Errorf("concurrent UpdateCredentials lost entries: %+v", both.Servers)
	}
}

func TestSecurityAndFailureSemantics(t *testing.T) {
	ctx := t.Context()

	for _, badURL := range []string{
		"http://console.example.com",
		"https://user:pass@console.example.com",
		"ftp://console.example.com",
	} {
		if _, err := apiclient.NormalizeURL(badURL); err == nil {
			t.Errorf("NormalizeURL(%q) succeeded, want error", badURL)
		}
		if _, err := apiclient.NewDirect(badURL, "mst_tok", strings.Repeat("a", 64)); err == nil {
			t.Errorf("NewDirect(%q) succeeded, want error", badURL)
		}
	}

	upgrader := websocket.Upgrader{Subprotocols: []string{server.ExecSubprotocol}}
	closeNoStatus := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		_ = conn.Close()
	}))
	defer closeNoStatus.Close()
	pin1 := apiclient.CertFingerprint(closeNoStatus.Certificate())
	c1, err := apiclient.NewDirect(closeNoStatus.URL, "mst_tok", pin1)
	if err != nil {
		t.Fatal(err)
	}
	if err := c1.Exec(ctx, model.AppRef{Project: "a", Environment: "b", Name: "c"}, orchestrator.ExecOptions{
		Command: []string{"true"},
	}); err == nil || !strings.Contains(err.Error(), "ended before the command finished") {
		t.Errorf("clean close without status frame = %v, want ended-before-finished error", err)
	}

	midStreamErr := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "partial-log\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		panic(http.ErrAbortHandler)
	}))
	defer midStreamErr.Close()
	pin2 := apiclient.CertFingerprint(midStreamErr.Certificate())
	c2, err := apiclient.NewDirect(midStreamErr.URL, "mst_tok", pin2)
	if err != nil {
		t.Fatal(err)
	}
	var logBuf bytes.Buffer
	if err := c2.Logs(ctx, model.AppRef{Project: "a", Environment: "b", Name: "c"}, orchestrator.LogOptions{Tail: 10}, &logBuf); err == nil {
		t.Errorf("mid-stream aborted Logs returned nil (got %q), want error", logBuf.String())
	}

	stalled := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer stalled.Close()
	tcpAddr := stalled.Listener.Addr().(*net.TCPAddr)
	sshStall, err := apiclient.NewSSH(
		stalled.URL,
		func(ctx context.Context, _ string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", tcpAddr.String())
			if err != nil {
				return nil, err
			}
			return undatedConn{conn}, nil
		},
		[]netip.Addr{netip.MustParseAddr("127.0.0.1")},
		"mst_tok",
	)
	if err != nil {
		t.Fatal(err)
	}
	stallCtx, cancelStall := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelStall()
	start := time.Now()
	if err := sshStall.Exec(stallCtx, model.AppRef{Project: "a", Environment: "b", Name: "c"}, orchestrator.ExecOptions{
		Command: []string{"true"},
	}); err == nil {
		t.Fatal("stalled SSH WebSocket Exec succeeded")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("stalled SSH WebSocket Exec took %v to cancel, want <3s", elapsed)
	}

	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = pr.Close()
	_ = pw.Close()
	ts, authSvc, pin3 := startTLSServer(t, &stubCluster{
		execFn: func(_ context.Context, _ model.AppRef, o orchestrator.ExecOptions) error {
			if o.Ready != nil {
				_ = o.Ready()
			}
			_, _ = io.ReadAll(o.Stdin)
			return nil
		},
	})
	tok3, err := authSvc.MintSSHToken(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c3, err := apiclient.NewDirect(ts.URL, tok3, pin3)
	if err != nil {
		t.Fatal(err)
	}
	if err := c3.Exec(ctx, model.AppRef{Project: "a", Environment: "b", Name: "c"}, orchestrator.ExecOptions{
		Command: []string{"true"},
		Stdin:   pr,
	}); err != nil {
		t.Errorf("Exec with closed *os.File stdin err = %v", err)
	}
}

type undatedConn struct{ net.Conn }

func (undatedConn) SetDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}
func (undatedConn) SetReadDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}
func (undatedConn) SetWriteDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}
