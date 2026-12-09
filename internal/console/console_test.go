package console_test

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
)

var update = flag.Bool("update", false, "rewrite the golden files")

var cluster = func() *orchestratortest.Fake {
	f := &orchestratortest.Fake{Own: []model.Running{
		{Instance: "coredns-7b98449c4-x2x9v", Container: "coredns", Image: "rancher/mirrored-coredns-coredns:1.12.0", Started: time.Date(2026, 1, 1, 9, 30, 0, 0, time.FixedZone("CET", 3600))},
	}}
	for _, app := range []model.App{
		{Project: "acme", Environment: "prod", Name: "shop", Containers: []model.Container{
			{Name: "web", Image: "registry.moostack.internal:5000/shop/web@sha256:0a1b", Replicas: 2},
			{Name: "worker", Image: "registry.moostack.internal:5000/shop/worker@sha256:2c3d", Replicas: 1},
		}},
		{Project: "acme", Environment: "staging", Name: "shop", Containers: []model.Container{
			{Name: "web", Image: "registry.moostack.internal:5000/shop/web@sha256:6a7b", Replicas: 1},
		}},
		{Project: "acme", Environment: "prod", Name: "blog", Containers: []model.Container{{Name: "web", Image: "registry.moostack.internal:5000/blog/web@sha256:4e5f", Replicas: 1}}},
	} {
		if err := f.Deploy(context.Background(), app, func(orchestrator.Progress) {}); err != nil {
			panic(err)
		}
	}
	return f
}()

func golden(t *testing.T, name, body string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if body != string(want) {
		t.Errorf("the page isn't %s; run with -update and review the change:\n%s", path, body)
	}
}

func recordOutput(t *testing.T) func() string {
	t.Helper()
	var log bytes.Buffer
	var mu sync.Mutex
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return log.Write(p)
	}), &slog.HandlerOptions{Level: slog.LevelDebug})))
	output, err := os.Create(filepath.Join(t.TempDir(), "output"))
	if err != nil {
		t.Fatal(err)
	}
	stdout, stderr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = output, output
	t.Cleanup(func() {
		slog.SetDefault(old)
		os.Stdout, os.Stderr = stdout, stderr
		output.Close()
	})
	return func() string {
		printed, err := os.ReadFile(output.Name())
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		return log.String() + string(printed)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func socketPath(t testing.TB) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "console")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "console.sock")
}

func send(t *testing.T, c *console.Console, method, path string, session *http.Cookie, form url.Values) (*http.Response, string) {
	t.Helper()
	var reqBody io.Reader
	if form != nil {
		reqBody = strings.NewReader(form.Encode())
	}
	req := httptest.NewRequest(method, path, reqBody)
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if session != nil {
		req.AddCookie(session)
	}
	rec := httptest.NewRecorder()
	c.ServeHTTP(rec, req)
	res := rec.Result()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res, string(body)
}

func login(t *testing.T, c *console.Console, token string) (*http.Response, string, *http.Cookie) {
	t.Helper()
	res, body := send(t, c, http.MethodPost, "/console/login", nil, url.Values{"token": {token}})
	for _, cookie := range res.Cookies() {
		if cookie.Value != "" {
			return res, body, cookie
		}
	}
	return res, body, nil
}

func newSession(t *testing.T, c *console.Console) *http.Cookie {
	t.Helper()
	res, body, session := login(t, c, c.IssueToken())
	if session == nil {
		t.Fatalf("logging in with a new token: status %d, no session:\n%s", res.StatusCode, body)
	}
	return session
}

func newSessionWith(t *testing.T, c *console.Console, token string) *http.Cookie {
	t.Helper()
	res, body, session := login(t, c, token)
	if session == nil {
		t.Fatalf("logging in: status %d, no session:\n%s", res.StatusCode, body)
	}
	return session
}

func refused(t *testing.T, what string, res *http.Response, body string, session *http.Cookie) {
	t.Helper()
	if res.StatusCode != http.StatusUnauthorized || !strings.Contains(body, "The token wasn&#39;t accepted.") || !strings.Contains(body, `name="token"`) {
		t.Errorf("%s: status %d, want the login page saying the token wasn't accepted:\n%s", what, res.StatusCode, body)
	}
	if session != nil {
		t.Errorf("%s: a session", what)
	}
}

func assertClientCancelSilent(t *testing.T, path string, o orchestrator.Orchestrator, started <-chan struct{}) {
	t.Helper()
	if logged := runClientCancel(t, console.New(o), path, started); logged != "" {
		t.Errorf("%s: logged error for cancelled client:\n%s", path, logged)
	}
}

func runClientCancel(t *testing.T, h http.Handler, path string, started <-chan struct{}) string {
	t.Helper()
	written := recordOutput(t)
	c, ok := h.(*console.Console)
	var session *http.Cookie
	if ok {
		session = newSession(t, c)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx)
	if session != nil {
		req.AddCookie(session)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(httptest.NewRecorder(), req)
	}()
	select {
	case <-started:
	case <-done:
		t.Fatalf("%s: handler returned before blocking call started", path)
	}
	cancel()
	<-done
	return strings.TrimSpace(written())
}

func TestRunClientCancelDetectsLoggingOnCancel(t *testing.T) {
	started := make(chan struct{})
	noisy := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		slog.ErrorContext(r.Context(), "reading the cluster", "err", r.Context().Err())
	})
	if got := runClientCancel(t, noisy, "/console/", started); !strings.Contains(got, "reading the cluster") {
		t.Errorf("runClientCancel missed logged error: %q", got)
	}
}

func TestTheStylesheetIsServed(t *testing.T) {
	res, body := send(t, console.New(cluster), http.MethodGet, "/console/static/style.css", nil, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", res.StatusCode)
	}
	if got := res.Header.Get("Content-Type"); got != "text/css; charset=utf-8" {
		t.Errorf("Content-Type %q", got)
	}
	if !strings.Contains(body, "{") {
		t.Errorf("no rules in the stylesheet:\n%s", body)
	}
}

func TestConsoleWithoutASlashRedirectsToThePage(t *testing.T) {
	res, _ := send(t, console.New(cluster), http.MethodGet, "/console", nil, nil)
	if res.StatusCode != http.StatusPermanentRedirect || res.Header.Get("Location") != "/console/" {
		t.Errorf("status %d to %q, want 308 to /console/", res.StatusCode, res.Header.Get("Location"))
	}
}

func TestNothingIsServedOutsideTheRoutes(t *testing.T) {
	for _, path := range []string{"/", "/style.css", "/console/nothing", "/console/containers", "/console/nodes/", "/console/nodes/node1", "/console/system/", "/console/system/coredns", "/console/projects/", "/console/projects/acme/", "/console/projects/acme/prod/", "/console/projects/acme/prod/shop/", "/console/projects/acme/prod/shop/extra", "/console/style.css", "/console/static/", "/console/static/nothing.css", "/console/static/style.css/x", "/console/templates/projects.html", "/consolex"} {
		if res, _ := send(t, console.New(cluster), http.MethodGet, path, nil, nil); res.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s: status %d, want 404", path, res.StatusCode)
		}
	}
}

func FuzzAnyRequestWithoutASessionGetsOnlyTheLoginPageAndStaticFiles(f *testing.F) {
	for _, seed := range [][3]string{
		{"GET", "/console/", ""}, {"GET", "/console", ""}, {"GET", "/console/nodes", ""}, {"GET", "/console/system", ""}, {"GET", "/console/projects/acme", ""}, {"GET", "/console/projects/missing", ""}, {"GET", "/console/projects/acme/prod", ""}, {"GET", "/console/projects/acme/prod/shop", ""}, {"GET", "/console/container?id=x", ""}, {"GET", "/console/static/style.css", ""}, {"GET", "/console/static/", ""},
		{"GET", "/console/static/..", ""}, {"POST", "/console/", ""}, {"GET", "/", ""}, {"HEAD", "/console/", ""}, {"GET", "/console//", ""},
		{"GET", "/console/%2e%2e/", ""}, {"OPTIONS", "*", ""}, {"GET", "/console/?x=<script>", ""}, {"DELETE", "/console/static/style.css", ""},
		{"GET", "/console/login", ""}, {"POST", "/console/login", ""}, {"POST", "/console/logout", ""}, {"GET", "/console/logout", ""},
		{"POST", "/console/login?token=AAAAAAAAAAAAAAAAAAAAAAAAAA", ""}, {"GET", "/console/login/", ""},
		{"POST", "/console/login", "token=AAAAAAAAAAAAAAAAAAAAAAAAAA"}, {"POST", "/console/login", "token=%zz"}, {"POST", "/console/login", "token"},
		{"POST", "/console/login", "token=A&token=B;x"}, {"POST", "/console/logout", "token=AAAAAAAAAAAAAAAAAAAAAAAAAA"},
	} {
		f.Add(seed[0], seed[1], seed[2])
	}
	h := console.New(cluster)
	f.Fuzz(func(t *testing.T, method, target, form string) {
		req, err := http.NewRequest(method, "http://console.test"+target, strings.NewReader(form))
		if err != nil || !strings.HasPrefix(req.URL.Path, "/") {
			t.Skip()
		}
		req.RequestURI = target
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code >= 500 {
			t.Errorf("%s %q with %q: status %d", method, target, form, rec.Code)
		}
		if rec.Code == http.StatusOK && req.URL.Path != "/console/login" && req.URL.Path != "/console/static/style.css" {
			t.Errorf("%s %q with %q: served without a session", method, target, form)
		}
		if len(rec.Result().Cookies()) != 0 {
			t.Errorf("%s %q with %q: a cookie without a token or a session", method, target, form)
		}
	})
}

func TestRecordOutputRecordsTheLogStandardOutputAndStandardError(t *testing.T) {
	written := recordOutput(t)
	slog.Info("to the log")
	fmt.Fprintln(os.Stdout, "to standard output")
	fmt.Fprintln(os.Stderr, "to standard error")
	for _, want := range []string{"to the log", "to standard output", "to standard error"} {
		if !strings.Contains(written(), want) {
			t.Errorf("the record lacks %q:\n%s", want, written())
		}
	}
}

func TestEveryRouteForbidsFramingAndOtherOrigins(t *testing.T) {
	c := console.New(cluster)
	session := newSession(t, c)
	for _, request := range [][2]string{
		{http.MethodGet, "/console"}, {http.MethodGet, "/console/"}, {http.MethodGet, "/console/projects/acme"}, {http.MethodGet, "/console/projects/missing"},
		{http.MethodGet, "/console/projects/acme/prod"}, {http.MethodGet, "/console/projects/acme/missing"},
		{http.MethodGet, "/console/projects/acme/prod/shop"}, {http.MethodGet, "/console/projects/acme/prod/missing"},
		{http.MethodGet, "/console/container?id=acme%2Fprod%2Fshop%2Fweb-1%2Fweb"}, {http.MethodGet, "/console/container?id=%2Fcoredns-7b98449c4-x2x9v%2Fcoredns"}, {http.MethodGet, "/console/container?id=missing"},
		{http.MethodGet, "/console/nodes"}, {http.MethodGet, "/console/system"},
		{http.MethodGet, "/console/login"}, {http.MethodPost, "/console/login"},
		{http.MethodPost, "/console/logout"}, {http.MethodGet, "/console/static/style.css"}, {http.MethodGet, "/nothing"},
	} {
		for _, cookie := range []*http.Cookie{nil, session} {
			res, _ := send(t, c, request[0], request[1], cookie, nil)
			if got := res.Header.Get("Content-Security-Policy"); got != "default-src 'self'; img-src 'self' data:; form-action 'self'; frame-ancestors 'none'" {
				t.Errorf("%s %s: Content-Security-Policy %q", request[0], request[1], got)
			}
			if got := res.Header.Get("X-Content-Type-Options"); got != "nosniff" {
				t.Errorf("%s %s: X-Content-Type-Options %q", request[0], request[1], got)
			}
		}
	}
	failing := console.New(stubOrchestrator{envsErr: errors.New("down"), nodesErr: errors.New("down"), runningErr: errors.New("down")})
	failingSession := newSession(t, failing)
	for _, path := range []string{"/console/", "/console/nodes", "/console/system"} {
		res, _ := send(t, failing, http.MethodGet, path, failingSession, nil)
		if res.StatusCode != http.StatusBadGateway {
			t.Errorf("failing %s: status %d, want 502", path, res.StatusCode)
		}
		if got := res.Header.Get("Content-Security-Policy"); got != "default-src 'self'; img-src 'self' data:; form-action 'self'; frame-ancestors 'none'" {
			t.Errorf("502 %s: Content-Security-Policy %q", path, got)
		}
		if got := res.Header.Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("502 %s: X-Content-Type-Options %q", path, got)
		}
	}
}

func FuzzAuthenticatedProjectRoutesNever500OrLeakScript(f *testing.F) {
	for _, seed := range []string{"acme", "missing", "..", ".", "%2e%2e", "<script>alert(1)</script>", "a/b", "a?x=1#y", ""} {
		f.Add(seed)
	}
	c := console.New(cluster)
	form := url.Values{"token": {c.IssueToken()}}.Encode()
	loginReq := httptest.NewRequest(http.MethodPost, "/console/login", strings.NewReader(form))
	loginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	loginRec := httptest.NewRecorder()
	c.ServeHTTP(loginRec, loginReq)
	var session *http.Cookie
	for _, cookie := range loginRec.Result().Cookies() {
		if cookie.Value != "" {
			session = cookie
			break
		}
	}
	if session == nil {
		f.Fatal("logging in produced no session cookie")
	}
	f.Fuzz(func(t *testing.T, segment string) {
		esc := url.PathEscape(segment)
		for _, target := range []string{
			"/console/projects/" + esc,
			"/console/projects/acme/" + esc,
			"/console/projects/" + esc + "/prod",
			"/console/projects/acme/prod/" + esc,
			"/console/container?id=" + url.QueryEscape(segment),
			"/console/nodes?q=" + url.QueryEscape(segment),
			"/console/nodes/" + esc,
			"/console/system?q=" + url.QueryEscape(segment),
			"/console/system/" + esc,
		} {
			req, err := http.NewRequest(http.MethodGet, "http://console.test"+target, nil)
			if err != nil {
				continue
			}
			req.AddCookie(session)
			rec := httptest.NewRecorder()
			c.ServeHTTP(rec, req)
			if rec.Code >= 500 {
				t.Errorf("GET %q: status %d", target, rec.Code)
			}
			if strings.Contains(rec.Body.String(), "<script") {
				t.Errorf("GET %q: body contains raw script tag:\n%s", target, rec.Body.String())
			}
		}
	})
}

func TestALoginOrLogoutSentFromAnotherSiteIsRefused(t *testing.T) {
	c := console.New(cluster)
	session := newSession(t, c)
	token := c.IssueToken()
	request := func(path string, header, value string, form url.Values) *http.Response {
		req := httptest.NewRequest(http.MethodPost, "https://console.test"+path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set(header, value)
		req.AddCookie(session)
		rec := httptest.NewRecorder()
		c.ServeHTTP(rec, req)
		return rec.Result()
	}
	for _, from := range [][2]string{{"Sec-Fetch-Site", "cross-site"}, {"Sec-Fetch-Site", "same-site"}, {"Origin", "https://elsewhere.test"}} {
		if res := request("/console/login", from[0], from[1], url.Values{"token": {token}}); res.StatusCode != http.StatusForbidden || len(res.Cookies()) != 0 {
			t.Errorf("a login with %s: %s: status %d with %d cookies, want 403 and none", from[0], from[1], res.StatusCode, len(res.Cookies()))
		}
		if res := request("/console/logout", from[0], from[1], nil); res.StatusCode != http.StatusForbidden || len(res.Cookies()) != 0 {
			t.Errorf("a logout with %s: %s: status %d with %d cookies, want 403 and none", from[0], from[1], res.StatusCode, len(res.Cookies()))
		}
	}
	if res, _ := send(t, c, http.MethodGet, "/console/", session, nil); res.StatusCode != http.StatusOK {
		t.Errorf("the session after the refused logouts: status %d, want 200", res.StatusCode)
	}
	for _, from := range [][2]string{{"Sec-Fetch-Site", "same-origin"}, {"Sec-Fetch-Site", "none"}, {"Origin", "https://console.test"}} {
		if res := request("/console/logout", from[0], from[1], nil); res.StatusCode != http.StatusSeeOther {
			t.Errorf("a logout with %s: %s: status %d, want 303", from[0], from[1], res.StatusCode)
		}
	}
	if res := request("/console/login", "Sec-Fetch-Site", "same-origin", url.Values{"token": {token}}); res.StatusCode != http.StatusSeeOther {
		t.Errorf("the token after the refused logins: status %d, want 303: a refused login used it up", res.StatusCode)
	}
}
