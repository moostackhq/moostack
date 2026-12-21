package console_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

func appPage(t *testing.T, o orchestrator.Reader, project, environment, app string) (*http.Response, string) {
	t.Helper()
	c := console.New(o)
	return send(t, c, http.MethodGet, "/console/projects/"+project+"/"+environment+"/"+app, newSession(t, c), nil)
}

func TestAppViewShowsBreadcrumbsSummaryAndRunningContainers(t *testing.T) {
	d := "0661d8f5d565" + strings.Repeat("a", 52)
	cet := time.FixedZone("CET", 3600)
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: "blog", Name: "prod"},
			{Project: "shop", Name: "prod"},
			{Project: "shop", Name: "staging"},
		},
		apps: []model.AppState{
			{
				Project:     "shop",
				Environment: "staging",
				Name:        "shop",
				Ready:       3,
				Want:        4,
				Hosts:       []string{"staging.shop.example.com"},
				Images:      []string{"moostack.local/shop/staging/shop/jobs@sha256:" + d, "moostack.local/shop/staging/shop/jobs@sha256:" + d, "valkey/valkey:8"},
			},
			{
				Project:     "shop",
				Environment: "prod",
				Name:        "shop",
				Ready:       1,
				Want:        1,
				Hosts:       []string{"shop.example.com"},
				Images:      []string{"example.test/prod:1"},
			},
		},
		running: []model.Running{
			{Project: "", Environment: "", App: "", Instance: "dns-1", Container: "dns", Image: "example.test/dns:1", ID: "sys/dns-1/dns", Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
			{Project: "shop", Environment: "prod", App: "shop", Instance: "prod-1", Container: "web", Image: "example.test/prod:1", ID: "shop-prod/prod-1/web", Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
			{Project: "shop", Environment: "staging", App: "other", Instance: "other-1", Container: "api", Image: "example.test/other:1", ID: "shop-staging/other-1/api", Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
			{Project: "shop", Environment: "staging", App: "shop", Instance: "shop-jobs-2", Container: "jobs", Image: "moostack.local/shop/staging/shop/jobs@sha256:" + d, ID: "shop-staging/shop-jobs-2/jobs", Started: time.Date(2026, 12, 8, 14, 5, 2, 0, cet)},
			{Project: "shop", Environment: "staging", App: "shop", Instance: "shop-cache-0", Container: "cache", Image: "valkey/valkey:8", ID: "shop-staging/shop-cache-0/cache", Started: time.Date(2026, 12, 8, 10, 0, 1, 0, time.UTC)},
			{Project: "shop", Environment: "staging", App: "shop", Instance: "shop-jobs-1", Container: "jobs", Image: "moostack.local/shop/staging/shop/jobs@sha256:" + d, ID: "shop-staging/shop-jobs-1/jobs-b", Started: time.Date(2026, 12, 8, 13, 5, 0, 0, time.UTC)},
			{Project: "shop", Environment: "staging", App: "shop", Instance: "shop-jobs-1", Container: "jobs", Image: "moostack.local/shop/staging/shop/jobs@sha256:" + d, ID: "shop-staging/shop-jobs-1/jobs-a", Started: time.Date(2026, 12, 8, 13, 5, 0, 0, time.UTC)},
		},
	}

	res, body := appPage(t, o, "shop", "staging", "shop")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	if got := res.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", got)
	}
	for _, want := range []string{
		`<title>shop — Console</title>`,
		`<span class="truncate">shop / staging</span>`,
		`<li><details open><summary>shop</summary><ul>`,
		`<li><a href="/console/projects/shop/staging" aria-current="page">staging</a></li>`,
		`<nav class="breadcrumbs text-sm mb-2" aria-label="Breadcrumb">`,
		`<li><a href="/console/">Projects</a></li>`,
		`<li><a href="/console/projects/shop">shop</a></li>`,
		`<li><a href="/console/projects/shop/staging">staging</a></li>`,
		`<li>shop</li>`,
		`<h1 class="text-2xl font-bold mb-4">shop</h1>`,
		`<th scope="row" class="w-32">Ready</th>`,
		`✗ 3/4`,
		`<th scope="row">Hosts</th>`,
		`<a class="link link-hover" href="https://staging.shop.example.com" target="_blank" rel="noopener noreferrer">staging.shop.example.com</a>`,
		`<th scope="row">Images</th>`,
		`moostack.local/shop/staging/shop/jobs@sha256:0661d8f5d565`,
		`valkey/valkey:8`,
		`<h2 class="text-lg font-bold mb-2">Running containers</h2>`,
		`<th>Container</th><th>Instance</th><th>Image</th><th>Started</th>`,
		`<a class="link font-medium" href="/console/container?id=shop-staging%2Fshop-cache-0%2Fcache">cache</a>`,
		`<td>shop-cache-0</td>`,
		`<time datetime="2026-12-08T10:00:01Z">2026-12-08 10:00:01 UTC</time>`,
		`<a class="link font-medium" href="/console/container?id=shop-staging%2Fshop-jobs-1%2Fjobs-a">jobs</a>`,
		`<a class="link font-medium" href="/console/container?id=shop-staging%2Fshop-jobs-1%2Fjobs-b">jobs</a>`,
		`<td>shop-jobs-1</td>`,
		`<a class="link font-medium" href="/console/container?id=shop-staging%2Fshop-jobs-2%2Fjobs">jobs</a>`,
		`<td>shop-jobs-2</td>`,
		`<time datetime="2026-12-08T13:05:02Z">2026-12-08 13:05:02 UTC</time>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("app page lacks %s:\n%s", want, body)
		}
	}
	cacheIdx := strings.Index(body, "shop-cache-0")
	jobs1AIdx := strings.Index(body, "jobs-a")
	jobs1BIdx := strings.Index(body, "jobs-b")
	jobs2Idx := strings.Index(body, "shop-jobs-2")
	if cacheIdx < 0 || jobs1AIdx < 0 || jobs1BIdx < 0 || jobs2Idx < 0 || !(cacheIdx < jobs1AIdx && jobs1AIdx < jobs1BIdx && jobs1BIdx < jobs2Idx) {
		t.Errorf("running containers not sorted deterministically (cache=%d, jobs1a=%d, jobs1b=%d, jobs2=%d):\n%s", cacheIdx, jobs1AIdx, jobs1BIdx, jobs2Idx, body)
	}
	for _, forbid := range []string{
		d,
		"dns-1",
		"prod-1",
		"other-1",
		"<script",
		"style=",
		"onclick=",
	} {
		if strings.Contains(body, forbid) {
			t.Errorf("app page unexpectedly contains %s:\n%s", forbid, body)
		}
	}
}

func TestAppViewWithZeroRunningContainersShowsAlertWhenWantPositiveAndMutedNoteWhenWantZero(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{{Project: "shop", Name: "prod"}},
		apps: []model.AppState{
			{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2, Hosts: []string{"api.shop.example.com"}, Images: []string{"example.test/api:1"}},
			{Project: "shop", Environment: "prod", Name: "one", Ready: 0, Want: 1, Images: []string{"example.test/one:1"}},
			{Project: "shop", Environment: "prod", Name: "idle", Ready: 0, Want: 0},
		},
		running: []model.Running{},
	}

	t.Run("want > 1 shows error alert", func(t *testing.T) {
		res, body := appPage(t, o, "shop", "prod", "api")
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		for _, want := range []string{
			`✗ 0/2`,
			`<p role="alert" class="alert alert-error">No running containers (2 desired replicas).</p>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("degraded app page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, "<th>Instance</th>") {
			t.Errorf("degraded app page rendered an empty containers table:\n%s", body)
		}
	})

	t.Run("want == 1 uses singular replica", func(t *testing.T) {
		res, body := appPage(t, o, "shop", "prod", "one")
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		if !strings.Contains(body, `<p role="alert" class="alert alert-error">No running containers (1 desired replica).</p>`) {
			t.Errorf("want==1 app page lacks singular alert:\n%s", body)
		}
	})

	t.Run("want == 0 shows muted note and dash for empty images without error alert", func(t *testing.T) {
		res, body := appPage(t, o, "shop", "prod", "idle")
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		for _, want := range []string{
			`- 0/0`,
			`<th scope="row">Images</th><td><span class="text-base-content/70">—</span></td>`,
			`<p class="text-base-content/70">No running containers.</p>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("idle app page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, `role="alert"`) || strings.Contains(body, "<th>Instance</th>") {
			t.Errorf("idle app page unexpectedly has an alert or containers table:\n%s", body)
		}
	})

	t.Run("snapshot skew with ready positive and zero running keeps alert consistent", func(t *testing.T) {
		skew := stubReader{
			envs:    []model.EnvironmentRef{{Project: "shop", Name: "prod"}},
			apps:    []model.AppState{{Project: "shop", Environment: "prod", Name: "api", Ready: 1, Want: 2}},
			running: []model.Running{},
		}
		res, body := appPage(t, skew, "shop", "prod", "api")
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		if !strings.Contains(body, `✗ 1/2`) || !strings.Contains(body, `<p role="alert" class="alert alert-error">No running containers (2 desired replicas).</p>`) {
			t.Errorf("skewed app page unexpected:\n%s", body)
		}
	})
}

func TestAppViewMultiCallClusterReadErrorsReturn502(t *testing.T) {
	t.Run("environments failure returns 502 with degraded drawer", func(t *testing.T) {
		res, body := appPage(t, stubReader{envsErr: errors.New("dial tcp 10.43.0.1:443: connection refused")}, "acme", "prod", "shop")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || strings.Contains(body, "10.43.0.1") || strings.Contains(body, "Projects &amp; environments") || strings.Contains(body, "No running containers.") {
			t.Errorf("unexpected 502 page:\n%s", body)
		}
	})

	t.Run("apps failure returns 502 with populated drawer", func(t *testing.T) {
		res, body := appPage(t, stubReader{
			envs:    []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
			appsErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}, "acme", "prod", "shop")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || !strings.Contains(body, "<summary>acme</summary>") || strings.Contains(body, "No running containers.") {
			t.Errorf("unexpected 502 page:\n%s", body)
		}
	})

	t.Run("running failure returns 502 instead of misleading No running containers", func(t *testing.T) {
		written := recordOutput(t)
		res, body := appPage(t, stubReader{
			envs:       []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
			apps:       []model.AppState{{Project: "acme", Environment: "prod", Name: "shop", Ready: 1, Want: 1}},
			runningErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}, "acme", "prod", "shop")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502:\n%s", res.StatusCode, body)
		}
		if got := res.Header.Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control %q, want no-store", got)
		}
		for _, want := range []string{
			`<title>Error — Console</title>`,
			`<h1 class="text-2xl font-bold mb-4">Error</h1>`,
			`The cluster can&#39;t be read.`,
			`<span class="truncate">Menu</span>`,
			`<summary>acme</summary>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("502 page lacks %s:\n%s", want, body)
			}
		}
		for _, forbid := range []string{"No running containers", "10.43.0.1", `aria-current="page"`} {
			if strings.Contains(body, forbid) {
				t.Errorf("502 page unexpectedly contains %s:\n%s", forbid, body)
			}
		}
		if !strings.Contains(written(), "reading the cluster") {
			t.Errorf("Running error was not logged:\n%s", written())
		}
	})
}

type stalledRunning struct {
	orchestrator.Reader
	started chan struct{}
}

func (s stalledRunning) Running(ctx context.Context) ([]model.Running, error) {
	if s.started != nil {
		close(s.started)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

type slowAppsStalledRunning struct {
	orchestrator.Reader
	delay time.Duration
}

func (s slowAppsStalledRunning) Apps(ctx context.Context) ([]model.AppState, error) {
	select {
	case <-time.After(s.delay):
		return s.Reader.Apps(ctx)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s slowAppsStalledRunning) Running(ctx context.Context) ([]model.Running, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestAppViewTimesOutAfter20SecondsAndSilencesClientCancel(t *testing.T) {
	t.Run("shared 20s budget across slow Apps and stalled Running", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			res, body := appPage(t, slowAppsStalledRunning{cluster, 12 * time.Second}, "acme", "prod", "shop")
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d, want 502:\n%s", res.StatusCode, body)
			}
			if took := time.Since(start); took != 20*time.Second {
				t.Errorf("took %v, want 20s", took)
			}
		})
	})

	t.Run("shared 20s budget across slow Environments slow Apps and stalled Running", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			res, body := appPage(t, slowEnvsAppsStalledRunning{cluster, 7 * time.Second}, "acme", "prod", "shop")
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d, want 502:\n%s", res.StatusCode, body)
			}
			if took := time.Since(start); took != 20*time.Second {
				t.Errorf("took %v, want 20s", took)
			}
		})
	})

	t.Run("client leaving during Environments Apps or Running is not logged as cluster error", func(t *testing.T) {
		for name, build := range map[string]func(started chan struct{}) orchestrator.Reader{
			"Environments": func(started chan struct{}) orchestrator.Reader {
				return stalledEnvs{Reader: cluster, started: started}
			},
			"Apps": func(started chan struct{}) orchestrator.Reader {
				return stalledApps{Reader: cluster, started: started}
			},
			"Running": func(started chan struct{}) orchestrator.Reader {
				return stalledRunning{Reader: cluster, started: started}
			},
		} {
			t.Run(name, func(t *testing.T) {
				started := make(chan struct{})
				assertClientCancelSilent(t, "/console/projects/acme/prod/shop", build(started), started)
			})
		}
	})
}

type slowEnvsAppsStalledRunning struct {
	orchestrator.Reader
	delay time.Duration
}

func (s slowEnvsAppsStalledRunning) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	select {
	case <-time.After(s.delay):
		return s.Reader.Environments(ctx)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s slowEnvsAppsStalledRunning) Apps(ctx context.Context) ([]model.AppState, error) {
	select {
	case <-time.After(s.delay):
		return s.Reader.Apps(ctx)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s slowEnvsAppsStalledRunning) Running(ctx context.Context) ([]model.Running, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestUnknownAppReturns404WithNearestValidParentBreadcrumbs(t *testing.T) {
	t.Run("existing environment missing app links back to environment", func(t *testing.T) {
		res, body := appPage(t, cluster, "acme", "prod", "missing")
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("status %d, want 404", res.StatusCode)
		}
		for _, want := range []string{
			`<title>Not found — Console</title>`,
			`<span class="truncate">Menu</span>`,
			`<li><a href="/console/">Projects</a></li>`,
			`<li><a href="/console/projects/acme">acme</a></li>`,
			`<li><a href="/console/projects/acme/prod">prod</a></li>`,
			`<p role="alert" class="alert alert-error">No such app.</p>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("404 app page lacks %s:\n%s", want, body)
			}
		}
		for _, forbid := range []string{"<details open>", `aria-current="page"`, "<table"} {
			if strings.Contains(body, forbid) {
				t.Errorf("404 app page unexpectedly contains %s:\n%s", forbid, body)
			}
		}
	})

	t.Run("existing project missing environment links back to project", func(t *testing.T) {
		res, body := appPage(t, cluster, "acme", "missing", "shop")
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("status %d, want 404", res.StatusCode)
		}
		for _, want := range []string{
			`<li><a href="/console/">Projects</a></li>`,
			`<li><a href="/console/projects/acme">acme</a></li>`,
			`<p role="alert" class="alert alert-error">No such app.</p>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("404 app page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, `/console/projects/acme/missing`) {
			t.Errorf("404 page linked to nonexistent environment:\n%s", body)
		}
	})

	t.Run("missing project links back only to Projects", func(t *testing.T) {
		res, body := appPage(t, cluster, "missing", "prod", "shop")
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("status %d, want 404", res.StatusCode)
		}
		for _, want := range []string{
			`<li><a href="/console/">Projects</a></li>`,
			`<p role="alert" class="alert alert-error">No such app.</p>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("404 app page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, `/console/projects/missing`) {
			t.Errorf("404 page linked to nonexistent project:\n%s", body)
		}
	})

	t.Run("empty cluster omits drawer quick-jump", func(t *testing.T) {
		res, body := appPage(t, &orchestratortest.Fake{}, "acme", "prod", "shop")
		if res.StatusCode != http.StatusNotFound || !strings.Contains(body, "No such app.") || strings.Contains(body, "Projects &amp; environments") {
			t.Errorf("unexpected 404 on empty cluster (status %d):\n%s", res.StatusCode, body)
		}
	})

	t.Run("404 returns before calling Running even if Running is down", func(t *testing.T) {
		counted := &countingReads{Reader: stubReader{
			envs:       []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
			apps:       []model.AppState{{Project: "acme", Environment: "prod", Name: "shop", Ready: 1, Want: 1}},
			runningErr: errors.New("pods unavailable"),
		}}
		res, body := appPage(t, counted, "acme", "prod", "missing")
		if res.StatusCode != http.StatusNotFound || !strings.Contains(body, "No such app.") {
			t.Fatalf("status %d, want 404:\n%s", res.StatusCode, body)
		}
		if got := counted.runningReads.Load(); got != 0 {
			t.Errorf("404 app page called Running %d times, want 0", got)
		}
	})
}

func TestAppViewUnionsAppsOnlyEnvironmentInDrawer(t *testing.T) {
	o := stubReader{
		apps: []model.AppState{
			{Project: "shop", Environment: "canary", Name: "web", Ready: 1, Want: 1, Images: []string{"example.test/web:1"}},
		},
		running: []model.Running{},
	}
	res, body := appPage(t, o, "shop", "canary", "web")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, want := range []string{
		`<li><details open><summary>shop</summary><ul>`,
		`<li><a href="/console/projects/shop/canary" aria-current="page">canary</a></li>`,
		`<h1 class="text-2xl font-bold mb-4">web</h1>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("app page lacks union drawer entry %s:\n%s", want, body)
		}
	}
}

func TestConcurrentEnvironmentAndAppViewsWithLogout(t *testing.T) {
	c := console.New(cluster)
	session := newSession(t, c)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for _, path := range []string{"/console/projects/acme/prod", "/console/projects/acme/prod/shop"} {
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
}

func TestAppViewAuthAndMethodGuards(t *testing.T) {
	counted := &countingReads{Reader: cluster}
	c := console.New(counted)
	for name, session := range map[string]*http.Cookie{
		"no cookie":      nil,
		"an unknown one": {Name: "__Secure-console", Value: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
	} {
		res, body := send(t, c, http.MethodGet, "/console/projects/acme/prod/shop", session, nil)
		if res.StatusCode != http.StatusSeeOther || res.Header.Get("Location") != "/console/login" {
			t.Errorf("%s: status %d to %q, want 303 to /console/login", name, res.StatusCode, res.Header.Get("Location"))
		}
		if strings.Contains(body, "acme") || strings.Contains(body, "shop") {
			t.Errorf("%s: leaked app data:\n%s", name, body)
		}
	}
	if reads := counted.reads.Load(); reads != 0 {
		t.Errorf("the cluster was read %d times without a session", reads)
	}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		rec := httptest.NewRecorder()
		console.New(cluster).ServeHTTP(rec, httptest.NewRequest(method, "/console/projects/acme/prod/shop", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /console/projects/acme/prod/shop: status %d, want 405", method, rec.Code)
		}
	}
}

func TestAppViewEscapesAllFields(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{{Project: `<i>p</i>`, Name: `<s>e</s>`}},
		apps: []model.AppState{{
			Project:     `<i>p</i>`,
			Environment: `<s>e</s>`,
			Name:        `<b>app</b>`,
			Ready:       1,
			Want:        1,
			Hosts:       []string{`evil.test" onclick="alert(1)`},
			Images:      []string{`<script>img()</script>`},
		}},
		running: []model.Running{{
			Project:     `<i>p</i>`,
			Environment: `<s>e</s>`,
			App:         `<b>app</b>`,
			Container:   `<em>c</em>`,
			Instance:    `<script>inst()</script>`,
			Image:       `<script>runimg()</script>`,
			ID:          `"><script>id()</script>`,
			Started:     time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC),
		}},
	}
	c := console.New(o)
	res, body := send(t, c, http.MethodGet, "/console/projects/%3Ci%3Ep%3C%2Fi%3E/%3Cs%3Ee%3C%2Fs%3E/%3Cb%3Eapp%3C%2Fb%3E", newSession(t, c), nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, raw := range []string{"<i>p</i>", "<s>e</s>", "<b>app</b>", "<em>c</em>", "<script>", `onclick="alert(1)"`} {
		if strings.Contains(body, raw) {
			t.Errorf("app page holds unescaped %s:\n%s", raw, body)
		}
	}
	for _, want := range []string{
		`href="/console/container?id=` + url.QueryEscape(`"><script>id()</script>`) + `"`,
		"&lt;em&gt;c&lt;/em&gt;",
		"&lt;script&gt;inst()&lt;/script&gt;",
		"&lt;script&gt;runimg()&lt;/script&gt;",
		"&lt;script&gt;img()&lt;/script&gt;",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("app page lacks escaped %s:\n%s", want, body)
		}
	}
}

func TestAppPageAndProjectsRenderCronOnlyAppWithoutError(t *testing.T) {
	t.Parallel()
	o := stubReader{
		envs: []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
		apps: []model.AppState{{
			Project: "acme", Environment: "prod", Name: "nightly",
			Cron:   []string{"backup"},
			Images: []string{"alpine:3"},
		}},
	}
	res, body := appPage(t, o, "acme", "prod", "nightly")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("app page status %d, want 200:\n%s", res.StatusCode, body)
	}
	if strings.Contains(body, "alert-error") || !strings.Contains(body, "alpine:3") || !strings.Contains(body, "No running containers.") {
		t.Errorf("unexpected cron-only app page:\n%s", body)
	}
	c := console.New(o)
	pRes, pBody := send(t, c, http.MethodGet, "/console/", newSession(t, c), nil)
	if pRes.StatusCode != http.StatusOK || strings.Contains(pBody, "alert-error") || !strings.Contains(pBody, "nightly") {
		t.Errorf("unexpected cron-only projects page (%d):\n%s", pRes.StatusCode, pBody)
	}
}

type stalledRemovePlanManager struct {
	planDelay time.Duration
	rec       store.AppRecord
	rt        console.ClusterRuntimeInfo
}

func (m stalledRemovePlanManager) ClusterRuntime(ctx context.Context) (console.ClusterRuntimeInfo, error) {
	if ctx.Err() != nil {
		return console.ClusterRuntimeInfo{}, ctx.Err()
	}
	return m.rt, nil
}

func (m stalledRemovePlanManager) GetAppRecord(ctx context.Context, _ model.AppRef) (store.AppRecord, error) {
	if ctx.Err() != nil {
		return store.AppRecord{}, ctx.Err()
	}
	return m.rec, nil
}

func (m stalledRemovePlanManager) PlanApp(context.Context, model.AppSpec, map[string]string, []string) (console.PlanAppResult, error) {
	return console.PlanAppResult{}, errors.New("unused")
}

func (m stalledRemovePlanManager) ApplyApp(context.Context, model.AppSpec, int64, int64, map[string]string, []string, string) (store.Operation, error) {
	return store.Operation{}, errors.New("unused")
}

func (m stalledRemovePlanManager) PlanRemoveApp(ctx context.Context, _ model.AppRef) (console.RemoveAppPlan, error) {
	if m.planDelay > 0 {
		select {
		case <-time.After(m.planDelay):
		case <-ctx.Done():
			return console.RemoveAppPlan{}, ctx.Err()
		}
	} else {
		<-ctx.Done()
		return console.RemoveAppPlan{}, ctx.Err()
	}
	return console.RemoveAppPlan{}, nil
}

func (m stalledRemovePlanManager) RemoveApp(context.Context, model.AppRef, int64, int64, *model.AppState, []registry.Pushed, bool) (store.Operation, error) {
	return store.Operation{}, errors.New("unused")
}

func (m stalledRemovePlanManager) ExportApp(context.Context, model.AppRef) ([]byte, error) {
	return nil, errors.New("unused")
}

func (m stalledRemovePlanManager) GetOperation(context.Context, string) (store.Operation, error) {
	return store.Operation{}, errors.New("unused")
}

func TestAppPageRemovalPlanningTimeoutDoesNotBreakPage(t *testing.T) {
	t.Run("stalled removal planning times out at 5s and renders page without Remove form", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := stubReader{
				envs: []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
				apps: []model.AppState{{
					Project: "acme", Environment: "prod", Name: "web",
					Ready: 1, Want: 1, Images: []string{"nginx:1.27"},
				}},
			}
			mgr := stalledRemovePlanManager{
				rec: store.AppRecord{
					Ref:      model.AppRef{Project: "acme", Environment: "prod", Name: "web"},
					Revision: 3, Source: model.AppSourceConsole,
				},
				rt: console.ClusterRuntimeInfo{ClusterRevision: 7},
			}
			c := console.NewWithAppManager(o, nil, mgr)
			start := time.Now()
			res, body := send(t, c, http.MethodGet, "/console/projects/acme/prod/web", newSession(t, c), nil)
			took := time.Since(start)
			if res.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200:\n%s", res.StatusCode, body)
			}
			if took != 5*time.Second {
				t.Fatalf("took %v, want 5s removePlanTimeout", took)
			}
			if !strings.Contains(body, "nginx:1.27") || !strings.Contains(body, "r3 (console)") {
				t.Fatalf("app page missing app details after removal-plan timeout:\n%s", body)
			}
			if strings.Contains(body, "/remove\"") {
				t.Fatalf("Remove form rendered despite PlanRemoveApp timeout:\n%s", body)
			}
		})
	})

	t.Run("slow removal planning under 5s still renders Remove form", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := stubReader{
				envs: []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
				apps: []model.AppState{{
					Project: "acme", Environment: "prod", Name: "web",
					Ready: 1, Want: 1, Images: []string{"nginx:1.27"},
				}},
			}
			mgr := stalledRemovePlanManager{
				planDelay: 2 * time.Second,
				rec: store.AppRecord{
					Ref:      model.AppRef{Project: "acme", Environment: "prod", Name: "web"},
					Revision: 3, Source: model.AppSourceConsole,
				},
				rt: console.ClusterRuntimeInfo{ClusterRevision: 7},
			}
			c := console.NewWithAppManager(o, nil, mgr)
			start := time.Now()
			res, body := send(t, c, http.MethodGet, "/console/projects/acme/prod/web", newSession(t, c), nil)
			took := time.Since(start)
			if res.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200:\n%s", res.StatusCode, body)
			}
			if took != 2*time.Second {
				t.Fatalf("took %v, want 2s", took)
			}
			if !strings.Contains(body, "/remove\"") {
				t.Fatalf("Remove form missing when PlanRemoveApp finished within 5s:\n%s", body)
			}
		})
	})

	t.Run("client disconnect during removal planning cancels immediately without warning", func(t *testing.T) {
		written := recordOutput(t)
		synctest.Test(t, func(t *testing.T) {
			o := stubReader{
				envs: []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
				apps: []model.AppState{{
					Project: "acme", Environment: "prod", Name: "web",
					Ready: 1, Want: 1, Images: []string{"nginx:1.27"},
				}},
			}
			c := console.NewWithAppManager(o, nil, stalledRemovePlanManager{})
			ctx, cancel := context.WithCancel(t.Context())
			req := httptest.NewRequest(http.MethodGet, "/console/projects/acme/prod/web", nil).WithContext(ctx)
			req.AddCookie(newSession(t, c))
			rec := httptest.NewRecorder()
			done := make(chan struct{})
			go func() {
				defer close(done)
				c.ServeHTTP(rec, req)
			}()
			time.Sleep(time.Second)
			cancel()
			<-done
		})
		if strings.Contains(written(), "planning app removal") {
			t.Fatalf("client disconnect logged removal-plan warning:\n%s", written())
		}
	})
}
