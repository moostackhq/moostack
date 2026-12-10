package console_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
)

func projectsPage(t *testing.T, o orchestrator.Reader) (*http.Response, string) {
	t.Helper()
	c := console.New(o)
	return send(t, c, http.MethodGet, "/console/", newSession(t, c), nil)
}

type stubReader struct {
	Reader     orchestrator.Reader
	envs       []model.EnvironmentRef
	envsErr    error
	apps       []model.AppState
	appsErr    error
	running    []model.Running
	runningErr error
	nodes      []model.NodeState
	nodesErr   error
}

var _ orchestrator.Reader = stubReader{}

func (s stubReader) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	if s.envsErr != nil {
		return nil, s.envsErr
	}
	if s.envs != nil || s.Reader == nil {
		return s.envs, nil
	}
	return s.Reader.Environments(ctx)
}

func (s stubReader) Apps(ctx context.Context) ([]model.AppState, error) {
	if s.appsErr != nil {
		return nil, s.appsErr
	}
	if s.apps != nil || s.Reader == nil {
		return s.apps, nil
	}
	return s.Reader.Apps(ctx)
}

func (s stubReader) Running(ctx context.Context) ([]model.Running, error) {
	if s.runningErr != nil {
		return nil, s.runningErr
	}
	if s.running != nil || s.Reader == nil {
		return s.running, nil
	}
	return s.Reader.Running(ctx)
}

func (s stubReader) ContainerLogs(ctx context.Context, id string, o orchestrator.LogOptions, w io.Writer) error {
	if s.Reader == nil {
		return orchestrator.ErrNoContainer
	}
	return s.Reader.ContainerLogs(ctx, id, o, w)
}

func (s stubReader) Nodes(ctx context.Context) ([]model.NodeState, error) {
	if s.nodesErr != nil {
		return nil, s.nodesErr
	}
	if s.nodes != nil || s.Reader == nil {
		return s.nodes, nil
	}
	return s.Reader.Nodes(ctx)
}

func TestProjectsOverviewRendersShellDrawerAndEnvironmentCards(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: "blog", Name: "prod"},
			{Project: "shop", Name: "preview"},
			{Project: "shop", Name: "prod"},
		},
		apps: []model.AppState{
			{Project: "blog", Environment: "prod", Name: "blog", Ready: 1, Want: 1, Hosts: []string{"blog.example.com", "www.blog.example.com"}, Images: []string{"ghcr.io/example/blog:1"}},
			{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2, Hosts: []string{"api.shop.example.com"}, Images: []string{"moostack.local/shop/prod/api/api@sha256:9f3a1c02e4b1"}},
			{Project: "shop", Environment: "prod", Name: "idle", Ready: 0, Want: 0},
			{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2, Hosts: []string{"shop.example.com"}, Images: []string{"moostack.local/shop/prod/web/web@sha256:0661d8f5d565"}},
		},
	}

	res, body := projectsPage(t, o)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	if got := res.Header.Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Errorf("Content-Type %q", got)
	}
	if got := res.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", got)
	}
	for _, want := range []string{
		`<a href="/console/" class="text-xl font-bold link link-hover">Console</a>`,
		`popovertarget="console-nav"`,
		`<span class="truncate">Projects</span>`,
		`<form method="post" action="/console/logout">`,
		`<nav id="console-nav" popover aria-label="Console navigation"`,
		`<li><a href="/console/" aria-current="page">Projects</a></li>`,
		`<li><a href="/console/nodes">Nodes</a></li>`,
		`<li><a href="/console/system">System</a></li>`,
		`<li><details><summary>blog</summary><ul>`,
		`<li><a href="/console/projects/blog/prod">prod</a></li>`,
		`<li><details><summary>shop</summary><ul>`,
		`<li><a href="/console/projects/shop/preview">preview</a></li>`,
		`<li><a href="/console/projects/shop/prod">prod</a></li>`,
		`<a class="link link-hover" href="/console/projects/blog">blog</a>`,
		`<a class="link link-hover" href="/console/projects/shop">shop</a>`,
		`<span class="badge badge-ghost badge-sm">1 app</span>`,
		`<span class="badge badge-ghost badge-sm">0 apps</span>`,
		`<span class="badge badge-ghost badge-sm">3 apps</span>`,
		`No apps.`,
		`<a class="link font-medium" href="/console/projects/shop/prod/api">api</a>`,
		`✗ 0/2`,
		`- 0/0`,
		`✓ 2/2`,
		`<a class="link link-hover" href="https://blog.example.com" target="_blank" rel="noopener noreferrer">blog.example.com</a>`,
		`<a class="link link-hover" href="https://www.blog.example.com" target="_blank" rel="noopener noreferrer">www.blog.example.com</a>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the page lacks %s:\n%s", want, body)
		}
	}
	for _, forbid := range []string{
		"ghcr.io/example/blog:1",
		"moostack.local/shop/prod/api/api",
		"<details open>",
		"<script",
		"style=",
		"onclick=",
	} {
		if strings.Contains(body, forbid) {
			t.Errorf("the page unexpectedly contains %s:\n%s", forbid, body)
		}
	}
	_, nav, _ := strings.Cut(body, `<nav id="console-nav"`)
	nav, _, _ = strings.Cut(nav, `</nav>`)
	if strings.Contains(nav, "badge") {
		t.Errorf("the drawer contains badges:\n%s", nav)
	}
}

func TestReadyBadgeBoundaryStates(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{{Project: "shop", Name: "prod"}},
		apps: []model.AppState{
			{Project: "shop", Environment: "prod", Name: "a-zero", Ready: 0, Want: 0},
			{Project: "shop", Environment: "prod", Name: "b-draining", Ready: 1, Want: 0},
			{Project: "shop", Environment: "prod", Name: "c-down", Ready: 0, Want: 2},
			{Project: "shop", Environment: "prod", Name: "d-partial", Ready: 1, Want: 2},
			{Project: "shop", Environment: "prod", Name: "e-ready", Ready: 2, Want: 2},
			{Project: "shop", Environment: "prod", Name: "f-surge", Ready: 3, Want: 2},
		},
	}
	_, body := projectsPage(t, o)
	for _, want := range []string{
		`<span class="badge badge-ghost badge-sm">- 0/0</span>`,
		`<span class="badge badge-ghost badge-sm">- 1/0</span>`,
		`<span class="badge badge-error badge-soft badge-sm">✗ 0/2</span>`,
		`<span class="badge badge-error badge-soft badge-sm">✗ 1/2</span>`,
		`<span class="badge badge-success badge-soft badge-sm">✓ 2/2</span>`,
		`<span class="badge badge-success badge-soft badge-sm">✓ 3/2</span>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing ready badge %s:\n%s", want, body)
		}
	}
}

func TestEmptyNamesAreIgnoredOnProjectsViews(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: "", Name: "prod"},
			{Project: "shop", Name: ""},
		},
		apps: []model.AppState{
			{Project: "shop", Environment: "prod", Name: "", Ready: 1, Want: 1},
			{Project: "", Environment: "prod", Name: "web", Ready: 1, Want: 1},
			{Project: "shop", Environment: "", Name: "web", Ready: 1, Want: 1},
		},
	}
	res, body := projectsPage(t, o)
	if res.StatusCode != http.StatusOK || !strings.Contains(body, "No projects.") || strings.Contains(body, "/console/projects//") {
		t.Errorf("empty-field entries were not ignored (status %d):\n%s", res.StatusCode, body)
	}
}

func TestEmptyClusterShowsNoProjectsAndOmitsDrawerQuickJump(t *testing.T) {
	res, body := projectsPage(t, &orchestratortest.Fake{})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", res.StatusCode)
	}
	for _, want := range []string{
		"No projects.",
		`<li><a href="/console/" aria-current="page">Projects</a></li>`,
		`<li><a href="/console/nodes">Nodes</a></li>`,
		`<li><a href="/console/system">System</a></li>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the empty projects page lacks %s:\n%s", want, body)
		}
	}
	for _, forbid := range []string{
		"<table",
		"Projects &amp; environments",
		`class="divider`,
		"<details",
	} {
		if strings.Contains(body, forbid) {
			t.Errorf("the empty projects page unexpectedly contains %s:\n%s", forbid, body)
		}
	}
}

func TestProjectsOverviewUnionsEnvironmentsAndAppsInSortedOrder(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: "shop", Name: "preview"},
		},
		apps: []model.AppState{
			{Project: "shop", Environment: "prod", Name: "web", Ready: 1, Want: 1},
			{Project: "shop", Environment: "prod", Name: "api", Ready: 1, Want: 1},
			{Project: "alpha", Environment: "staging", Name: "app", Ready: 1, Want: 1},
		},
	}
	res, body := projectsPage(t, o)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", res.StatusCode)
	}
	alphaIdx := strings.Index(body, `<a class="link link-hover" href="/console/projects/alpha">alpha</a>`)
	shopIdx := strings.Index(body, `<a class="link link-hover" href="/console/projects/shop">shop</a>`)
	if alphaIdx < 0 || shopIdx < 0 || alphaIdx > shopIdx {
		t.Errorf("projects not sorted (alpha=%d, shop=%d):\n%s", alphaIdx, shopIdx, body)
	}
	apiIdx := strings.Index(body, ">api</a>")
	webIdx := strings.Index(body, ">web</a>")
	if apiIdx < 0 || webIdx < 0 || apiIdx > webIdx {
		t.Errorf("apps not sorted (api=%d, web=%d):\n%s", apiIdx, webIdx, body)
	}
	for _, want := range []string{
		`<li><a href="/console/projects/alpha/staging">staging</a></li>`,
		`<li><a href="/console/projects/shop/preview">preview</a></li>`,
		`<li><a href="/console/projects/shop/prod">prod</a></li>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("drawer lacks union entry %s:\n%s", want, body)
		}
	}
}

func TestProjectsOverviewEscapesNamesAndHosts(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: `<i>p</i>`, Name: `<s>e</s>`},
		},
		apps: []model.AppState{
			{
				Project:     `<i>p</i>`,
				Environment: `<s>e</s>`,
				Name:        `<b>app</b>`,
				Ready:       1,
				Want:        1,
				Hosts:       []string{"", "   ", "ok.example.com", "*.example.com", "good.example.com@evil.test", "evil.test/login?next=1", `evil.test" onclick="alert(1)`, `<script>alert(2)</script>`},
			},
		},
	}
	for _, path := range []string{"/console/", "/console/projects/%3Ci%3Ep%3C%2Fi%3E"} {
		t.Run(path, func(t *testing.T) {
			c := console.New(o)
			res, body := send(t, c, http.MethodGet, path, newSession(t, c), nil)
			if res.StatusCode != http.StatusOK {
				t.Fatalf("GET %s: status %d, want 200:\n%s", path, res.StatusCode, body)
			}
			for _, raw := range []string{"<i>p</i>", "<s>e</s>", "<b>app</b>", "<script>", `onclick="alert(1)"`, `href="https://"`, `href="https://*.example.com"`, `href="https://good.example.com@evil.test"`, `href="https://evil.test/login`} {
				if strings.Contains(body, raw) {
					t.Errorf("the page holds %s:\n%s", raw, body)
				}
			}
			for _, shown := range []string{
				"&lt;i&gt;p&lt;/i&gt;",
				"&lt;s&gt;e&lt;/s&gt;",
				"&lt;b&gt;app&lt;/b&gt;",
				`href="/console/projects/%3Ci%3Ep%3C%2Fi%3E/%3Cs%3Ee%3C%2Fs%3E"`,
				`href="/console/projects/%3Ci%3Ep%3C%2Fi%3E/%3Cs%3Ee%3C%2Fs%3E/%3Cb%3Eapp%3C%2Fb%3E"`,
				`<a class="link link-hover" href="https://ok.example.com" target="_blank" rel="noopener noreferrer">ok.example.com</a>`,
				`<span>*.example.com</span>`,
				`<span>good.example.com@evil.test</span>`,
			} {
				if !strings.Contains(body, shown) {
					t.Errorf("the page lacks escaped %s:\n%s", shown, body)
				}
			}
		})
	}
}

func TestProjectsOverviewClusterReadErrors(t *testing.T) {
	t.Run("environments error degrades drawer to fixed links and logs error", func(t *testing.T) {
		written := recordOutput(t)
		o := stubReader{
			envsErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := projectsPage(t, o)
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if got := res.Header.Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control %q, want no-store", got)
		}
		for _, want := range []string{
			`<h1 class="text-2xl font-bold mb-4">Error</h1>`,
			"The cluster can&#39;t be read.",
			`<span class="truncate">Menu</span>`,
			`<li><a href="/console/">Projects</a></li>`,
			`<li><a href="/console/nodes">Nodes</a></li>`,
			`<li><a href="/console/system">System</a></li>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("502 page lacks %s:\n%s", want, body)
			}
		}
		for _, forbid := range []string{"No projects.", "10.43.0.1", "Projects &amp; environments", `aria-current="page"`} {
			if strings.Contains(body, forbid) {
				t.Errorf("502 page unexpectedly contains %s:\n%s", forbid, body)
			}
		}
		if !strings.Contains(written(), "reading the cluster") {
			t.Errorf("real cluster error was not logged:\n%s", written())
		}
	})

	t.Run("apps error returns 502 with sorted deduplicated drawer", func(t *testing.T) {
		written := recordOutput(t)
		o := stubReader{
			envs: []model.EnvironmentRef{
				{Project: "shop", Name: "prod"},
				{Project: "blog", Name: "prod"},
				{Project: "shop", Name: "preview"},
				{Project: "shop", Name: "preview"},
			},
			appsErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := projectsPage(t, o)
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if got := res.Header.Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control %q, want no-store", got)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") {
			t.Errorf("502 page lacks error message:\n%s", body)
		}
		if strings.Contains(body, "10.43.0.1") || strings.Contains(body, "No apps.") || strings.Contains(body, "No projects.") {
			t.Errorf("502 page leaked detail or showed empty state:\n%s", body)
		}
		if strings.Count(body, "<summary>shop</summary>") != 1 || strings.Count(body, ">preview</a>") != 1 {
			t.Errorf("502 drawer duplicated or split groups:\n%s", body)
		}
		if strings.Index(body, "<summary>blog</summary>") > strings.Index(body, "<summary>shop</summary>") {
			t.Errorf("502 drawer projects not sorted:\n%s", body)
		}
		if !strings.Contains(written(), "reading the cluster") {
			t.Errorf("real cluster error was not logged:\n%s", written())
		}
	})
}

type stalledEnvs struct {
	orchestrator.Reader
	started chan struct{}
}

func (s stalledEnvs) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	if s.started != nil {
		close(s.started)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

type stalledApps struct {
	orchestrator.Reader
	started chan struct{}
}

func (s stalledApps) Apps(ctx context.Context) ([]model.AppState, error) {
	if s.started != nil {
		close(s.started)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

type slowEnvsStalledApps struct {
	orchestrator.Reader
	delay time.Duration
}

func (s slowEnvsStalledApps) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	select {
	case <-time.After(s.delay):
		return s.Reader.Environments(ctx)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s slowEnvsStalledApps) Apps(ctx context.Context) ([]model.AppState, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestProjectsOverviewTimesOutAfter20Seconds(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
		o    orchestrator.Reader
	}{
		{"projects stalled Environments", "/console/", stalledEnvs{}},
		{"projects stalled Apps", "/console/", stalledApps{Reader: cluster}},
		{"projects shared 20s budget across slow Environments and stalled Apps", "/console/", slowEnvsStalledApps{cluster, 12 * time.Second}},
		{"single project stalled Environments", "/console/projects/acme", stalledEnvs{}},
		{"single project stalled Apps", "/console/projects/acme", stalledApps{Reader: cluster}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				c := console.New(tc.o)
				res, body := send(t, c, http.MethodGet, tc.path, newSession(t, c), nil)
				if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
					t.Errorf("status %d, want 502:\n%s", res.StatusCode, body)
				}
				if took := time.Since(start); took != 20*time.Second {
					t.Errorf("the page took %v, want 20s", took)
				}
			})
		})
	}
}

func TestAClientThatLeavesIsNotLoggedAsAClusterThatCantBeRead(t *testing.T) {
	for _, tc := range []struct {
		name  string
		path  string
		build func(started chan struct{}) orchestrator.Reader
	}{
		{"projects during Environments", "/console/", func(started chan struct{}) orchestrator.Reader { return stalledEnvs{started: started} }},
		{"projects during Apps", "/console/", func(started chan struct{}) orchestrator.Reader {
			return stalledApps{Reader: cluster, started: started}
		}},
		{"single project during Environments", "/console/projects/acme", func(started chan struct{}) orchestrator.Reader { return stalledEnvs{started: started} }},
		{"single project during Apps", "/console/projects/acme", func(started chan struct{}) orchestrator.Reader {
			return stalledApps{Reader: cluster, started: started}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			assertClientCancelSilent(t, tc.path, tc.build(started), started)
		})
	}
}

type countingReads struct {
	orchestrator.Reader
	reads        atomic.Int32
	envsReads    atomic.Int32
	appsReads    atomic.Int32
	runningReads atomic.Int32
	nodesReads   atomic.Int32
}

func (c *countingReads) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	c.reads.Add(1)
	c.envsReads.Add(1)
	return c.Reader.Environments(ctx)
}

func (c *countingReads) Apps(ctx context.Context) ([]model.AppState, error) {
	c.reads.Add(1)
	c.appsReads.Add(1)
	return c.Reader.Apps(ctx)
}

func (c *countingReads) Running(ctx context.Context) ([]model.Running, error) {
	c.reads.Add(1)
	c.runningReads.Add(1)
	return c.Reader.Running(ctx)
}

func (c *countingReads) Nodes(ctx context.Context) ([]model.NodeState, error) {
	c.reads.Add(1)
	c.nodesReads.Add(1)
	return c.Reader.Nodes(ctx)
}

func TestWithoutASessionProjectsRedirectsAndDoesNotReadCluster(t *testing.T) {
	counted := &countingReads{Reader: cluster}
	c := console.New(counted)
	for name, session := range map[string]*http.Cookie{
		"no cookie":      nil,
		"an unknown one": {Name: "__Secure-console", Value: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
		"an empty one":   {Name: "__Secure-console", Value: ""},
	} {
		res, body := send(t, c, http.MethodGet, "/console/", session, nil)
		if res.StatusCode != http.StatusSeeOther || res.Header.Get("Location") != "/console/login" {
			t.Errorf("%s: status %d to %q, want 303 to /console/login", name, res.StatusCode, res.Header.Get("Location"))
		}
		if strings.Contains(body, "acme") || strings.Contains(body, "shop") {
			t.Errorf("%s: response leaked project data:\n%s", name, body)
		}
	}
	if reads := counted.reads.Load(); reads != 0 {
		t.Errorf("the cluster was read %d times without a session", reads)
	}
	send(t, c, http.MethodGet, "/console/", newSession(t, c), nil)
	if reads := counted.reads.Load(); reads != 2 {
		t.Errorf("the cluster was read %d times for one authenticated request, want 2 (Environments + Apps)", reads)
	}
}

func TestOnlyGetIsAllowedOnProjectsPage(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		rec := httptest.NewRecorder()
		console.New(cluster).ServeHTTP(rec, httptest.NewRequest(method, "/console/", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /console/: status %d, want 405", method, rec.Code)
		}
	}
}

func projectPage(t *testing.T, o orchestrator.Reader, project string) (*http.Response, string) {
	t.Helper()
	c := console.New(o)
	return send(t, c, http.MethodGet, "/console/projects/"+project, newSession(t, c), nil)
}

func TestSingleProjectViewShowsOnlyThatProjectWithBreadcrumbsAndOpenDrawerGroup(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: "blog", Name: "prod"},
			{Project: "shop", Name: "preview"},
			{Project: "shop", Name: "prod"},
		},
		apps: []model.AppState{
			{Project: "blog", Environment: "prod", Name: "blog", Ready: 1, Want: 1, Hosts: []string{"blog.example.com"}},
			{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2, Hosts: []string{"api.shop.example.com"}, Images: []string{"moostack.local/shop/prod/api/api@sha256:9f3a1c02e4b1"}},
			{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2, Hosts: []string{"shop.example.com"}},
		},
	}

	res, body := projectPage(t, o, "shop")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	if got := res.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", got)
	}
	for _, want := range []string{
		`<title>shop — Console</title>`,
		`<span class="truncate">shop</span>`,
		`<li><a href="/console/">Projects</a></li>`,
		`<li><details><summary>blog</summary><ul>`,
		`<li><details open><summary>shop</summary><ul>`,
		`<nav class="breadcrumbs text-sm mb-2" aria-label="Breadcrumb">`,
		`<li>shop</li>`,
		`<h1 class="text-2xl font-bold mb-6">shop</h1>`,
		`<h2 class="card-title text-base"><a class="link link-hover" href="/console/projects/shop/preview">preview</a></h2>`,
		`<span class="badge badge-ghost badge-sm">0 apps</span>`,
		`No apps.`,
		`<h2 class="card-title text-base"><a class="link link-hover" href="/console/projects/shop/prod">prod</a></h2>`,
		`<span class="badge badge-ghost badge-sm">2 apps</span>`,
		`<a class="link font-medium" href="/console/projects/shop/prod/api">api</a>`,
		`✗ 0/2`,
		`✓ 2/2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("project page lacks %s:\n%s", want, body)
		}
	}
	if got := strings.Count(body, "<details open>"); got != 1 {
		t.Errorf("got %d open details groups, want 1:\n%s", got, body)
	}
	for _, forbid := range []string{
		`aria-current="page"`,
		"blog.example.com",
		"moostack.local/shop/prod/api/api",
		"<script",
		"style=",
		"onclick=",
	} {
		if strings.Contains(body, forbid) {
			t.Errorf("project page unexpectedly contains %s:\n%s", forbid, body)
		}
	}
}

func TestProjectsAndProjectViewsGolden(t *testing.T) {
	res, body := projectsPage(t, cluster)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("projects status %d, want 200", res.StatusCode)
	}
	golden(t, "projects.golden.html", body)

	res, body = projectPage(t, cluster, "acme")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("project status %d, want 200", res.StatusCode)
	}
	golden(t, "project.golden.html", body)
}

func TestSingleProjectViewForEmptyEnvironmentAndAppsOnlyUnion(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: "emptyproj", Name: "staging"},
		},
		apps: []model.AppState{
			{Project: "newproj", Environment: "prod", Name: "api", Ready: 1, Want: 1},
		},
	}

	res, body := projectPage(t, o, "emptyproj")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("empty project: status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, want := range []string{
		`<h1 class="text-2xl font-bold mb-6">emptyproj</h1>`,
		`<span class="badge badge-ghost badge-sm">0 apps</span>`,
		`No apps.`,
		`<details open><summary>emptyproj</summary>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("empty project page lacks %s:\n%s", want, body)
		}
	}

	res, body = projectPage(t, o, "newproj")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("union project: status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, want := range []string{
		`<h1 class="text-2xl font-bold mb-6">newproj</h1>`,
		`<a class="link font-medium" href="/console/projects/newproj/prod/api">api</a>`,
		`<details open><summary>newproj</summary>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("union project page lacks %s:\n%s", want, body)
		}
	}
}

func TestUnknownProjectReturns404InsideConsoleShell(t *testing.T) {
	t.Run("with existing projects in drawer", func(t *testing.T) {
		res, body := projectPage(t, cluster, "missing")
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("status %d, want 404", res.StatusCode)
		}
		if got := res.Header.Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control %q, want no-store", got)
		}
		for _, want := range []string{
			`<title>Not found — Console</title>`,
			`<span class="truncate">Menu</span>`,
			`<nav id="console-nav" popover aria-label="Console navigation"`,
			`<nav class="breadcrumbs text-sm mb-2" aria-label="Breadcrumb">`,
			`<li><a href="/console/">Projects</a></li>`,
			`<h1 class="text-2xl font-bold mb-4">Not found</h1>`,
			`<p role="alert" class="alert alert-error">No such project.</p>`,
			`<li><details><summary>acme</summary><ul>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("404 project page lacks %s:\n%s", want, body)
			}
		}
		for _, forbid := range []string{"<details open>", `aria-current="page"`, "<table"} {
			if strings.Contains(body, forbid) {
				t.Errorf("404 project page unexpectedly contains %s:\n%s", forbid, body)
			}
		}
	})

	t.Run("on an empty cluster omits drawer quick-jump", func(t *testing.T) {
		res, body := projectPage(t, &orchestratortest.Fake{}, "missing")
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("status %d, want 404", res.StatusCode)
		}
		if !strings.Contains(body, "No such project.") {
			t.Errorf("404 page lacks alert:\n%s", body)
		}
		if strings.Contains(body, "Projects &amp; environments") {
			t.Errorf("404 page on empty cluster has quick-jump:\n%s", body)
		}
	})
}

func TestSingleProjectClusterReadErrors(t *testing.T) {
	t.Run("environments error degrades drawer to fixed links", func(t *testing.T) {
		res, body := projectPage(t, stubReader{envsErr: errors.New("dial tcp 10.43.0.1:443: connection refused")}, "acme")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if got := res.Header.Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control %q, want no-store", got)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || !strings.Contains(body, `<span class="truncate">Menu</span>`) {
			t.Errorf("502 page lacks expected shell/alert:\n%s", body)
		}
		if strings.Contains(body, "10.43.0.1") || strings.Contains(body, "No such project.") || strings.Contains(body, "Projects &amp; environments") {
			t.Errorf("502 page leaked detail, showed wrong alert, or included quick-jump:\n%s", body)
		}
	})

	t.Run("apps error keeps drawer quick-jump", func(t *testing.T) {
		res, body := projectPage(t, stubReader{envs: []model.EnvironmentRef{{Project: "acme", Name: "prod"}}, appsErr: errors.New("dial tcp 10.43.0.1:443: connection refused")}, "acme")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || !strings.Contains(body, "<summary>acme</summary>") {
			t.Errorf("502 page lacks expected alert or drawer:\n%s", body)
		}
		if strings.Contains(body, "10.43.0.1") || strings.Contains(body, "No such project.") {
			t.Errorf("502 page leaked detail or wrong alert:\n%s", body)
		}
	})
}

func TestWithoutASessionProjectRedirectsAndDoesNotReadCluster(t *testing.T) {
	counted := &countingReads{Reader: cluster}
	c := console.New(counted)
	for name, session := range map[string]*http.Cookie{
		"no cookie":      nil,
		"an unknown one": {Name: "__Secure-console", Value: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
	} {
		res, body := send(t, c, http.MethodGet, "/console/projects/acme", session, nil)
		if res.StatusCode != http.StatusSeeOther || res.Header.Get("Location") != "/console/login" {
			t.Errorf("%s: status %d to %q, want 303 to /console/login", name, res.StatusCode, res.Header.Get("Location"))
		}
		if strings.Contains(body, "acme") {
			t.Errorf("%s: leaked project name:\n%s", name, body)
		}
	}
	if reads := counted.reads.Load(); reads != 0 {
		t.Errorf("the cluster was read %d times without a session", reads)
	}
}

func TestOnlyGetIsAllowedOnProjectPage(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		rec := httptest.NewRecorder()
		console.New(cluster).ServeHTTP(rec, httptest.NewRequest(method, "/console/projects/acme", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /console/projects/acme: status %d, want 405", method, rec.Code)
		}
	}
}

func TestStylesheetContainsPopoverAndCardRules(t *testing.T) {
	res, body := send(t, console.New(cluster), http.MethodGet, "/console/static/style.css", nil, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", res.StatusCode)
	}
	for _, want := range []string{".navbar-center", ".card", ".menu-title", ".badge-soft", ".badge-warning", ".whitespace-nowrap", ".divider", ".w-32", ".break-all"} {
		if !strings.Contains(body, want) {
			t.Errorf("stylesheet lacks %s — rebuild with go generate ./internal/console", want)
		}
	}
}

func TestStubReaderImplementsFiveMethodReader(t *testing.T) {
	ctx := context.Background()
	empty := stubReader{}
	if envs, err := empty.Environments(ctx); err != nil || envs != nil {
		t.Errorf("empty Environments = %v, %v", envs, err)
	}
	if apps, err := empty.Apps(ctx); err != nil || apps != nil {
		t.Errorf("empty Apps = %v, %v", apps, err)
	}
	if running, err := empty.Running(ctx); err != nil || running != nil {
		t.Errorf("empty Running = %v, %v", running, err)
	}
	if nodes, err := empty.Nodes(ctx); err != nil || nodes != nil {
		t.Errorf("empty Nodes = %v, %v", nodes, err)
	}
	if err := empty.ContainerLogs(ctx, "sys/dns-1/dns", orchestrator.LogOptions{}, io.Discard); !errors.Is(err, orchestrator.ErrNoContainer) {
		t.Errorf("empty ContainerLogs = %v, want ErrNoContainer", err)
	}

	boom := errors.New("boom")
	errOverData := stubReader{
		Reader:     cluster,
		envs:       []model.EnvironmentRef{{Project: "a", Name: "b"}},
		envsErr:    boom,
		apps:       []model.AppState{{Project: "a", Environment: "b", Name: "c"}},
		appsErr:    boom,
		running:    []model.Running{{ID: "x"}},
		runningErr: boom,
		nodes:      []model.NodeState{{Name: "n1"}},
		nodesErr:   boom,
	}
	if _, err := errOverData.Environments(ctx); !errors.Is(err, boom) {
		t.Errorf("envsErr = %v, want boom", err)
	}
	if _, err := errOverData.Apps(ctx); !errors.Is(err, boom) {
		t.Errorf("appsErr = %v, want boom", err)
	}
	if _, err := errOverData.Running(ctx); !errors.Is(err, boom) {
		t.Errorf("runningErr = %v, want boom", err)
	}
	if _, err := errOverData.Nodes(ctx); !errors.Is(err, boom) {
		t.Errorf("nodesErr = %v, want boom", err)
	}

	var buf bytes.Buffer
	delegating := stubReader{Reader: stubReader{
		Reader:  dns("hello\n"),
		envs:    []model.EnvironmentRef{{Project: "p", Name: "e"}},
		apps:    []model.AppState{{Project: "p", Environment: "e", Name: "a"}},
		running: []model.Running{{ID: "sys/dns-1/dns"}},
		nodes:   []model.NodeState{{Name: "n1", Readiness: model.NodeReady}},
	}}
	if envs, err := delegating.Environments(ctx); err != nil || len(envs) != 1 || envs[0].Project != "p" {
		t.Errorf("delegating Environments = %v, %v", envs, err)
	}
	if apps, err := delegating.Apps(ctx); err != nil || len(apps) != 1 || apps[0].Name != "a" {
		t.Errorf("delegating Apps = %v, %v", apps, err)
	}
	if running, err := delegating.Running(ctx); err != nil || len(running) != 1 || running[0].ID != "sys/dns-1/dns" {
		t.Errorf("delegating Running = %v, %v", running, err)
	}
	if nodes, err := delegating.Nodes(ctx); err != nil || len(nodes) != 1 || nodes[0].Name != "n1" {
		t.Errorf("delegating Nodes = %v, %v", nodes, err)
	}
	if err := delegating.ContainerLogs(ctx, "sys/dns-1/dns", orchestrator.LogOptions{}, &buf); err != nil || buf.String() != "hello\n" {
		t.Errorf("delegating ContainerLogs = %q, %v; want hello\\n", buf.String(), err)
	}
}

func TestConcurrentProjectViewsWithSharedSlicesAndLogout(t *testing.T) {
	sharedEnvs := []model.EnvironmentRef{
		{Project: "shop", Name: "staging"},
		{Project: "blog", Name: "prod"},
		{Project: "shop", Name: "prod"},
	}
	sharedApps := []model.AppState{
		{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2, Images: []string{"example.test/web:1"}},
		{Project: "shop", Environment: "prod", Name: "api", Ready: 1, Want: 1, Images: []string{"example.test/api:1"}},
	}
	sharedRunning := []model.Running{
		{Project: "shop", Environment: "prod", App: "web", Instance: "web-2", Container: "web", Image: "example.test/web:1", ID: "shop-prod/web-2/web"},
		{Project: "shop", Environment: "prod", App: "web", Instance: "web-1", Container: "web", Image: "example.test/web:1", ID: "shop-prod/web-1/web"},
	}
	envsOrig := slices.Clone(sharedEnvs)
	appsOrig := slices.Clone(sharedApps)
	runningOrig := slices.Clone(sharedRunning)

	c := console.New(stubReader{
		envs:    sharedEnvs,
		apps:    sharedApps,
		running: sharedRunning,
	})
	session := newSession(t, c)
	paths := []string{
		"/console/",
		"/console/projects/shop",
		"/console/projects/shop/prod",
		"/console/projects/shop/prod/web",
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for _, path := range paths {
				res, _ := send(t, c, http.MethodGet, path, session, nil)
				if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusSeeOther {
					t.Errorf("GET %s: status %d", path, res.StatusCode)
				}
			}
		})
	}
	wg.Go(func() {
		send(t, c, http.MethodPost, "/console/logout", session, nil)
	})
	wg.Wait()
	if !slices.Equal(sharedEnvs, envsOrig) {
		t.Errorf("concurrent project views mutated shared envs slice: %+v", sharedEnvs)
	}
	if len(sharedApps) != len(appsOrig) || sharedApps[0].Name != appsOrig[0].Name || sharedApps[1].Name != appsOrig[1].Name {
		t.Errorf("concurrent project views mutated shared apps slice: %+v", sharedApps)
	}
	if !slices.Equal(sharedRunning, runningOrig) {
		t.Errorf("concurrent project views mutated shared running slice: %+v", sharedRunning)
	}
}
