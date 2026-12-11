package console_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
)

func environmentPage(t *testing.T, o orchestrator.Reader, project, environment string) (*http.Response, string) {
	t.Helper()
	c := console.New(o)
	return send(t, c, http.MethodGet, "/console/projects/"+project+"/"+environment, newSession(t, c), nil)
}

func TestEnvironmentViewShowsBreadcrumbsDrawerAppsHostsAndShortDeduplicatedImages(t *testing.T) {
	d1 := "9f3a1c02e4b1" + strings.Repeat("a", 52)
	d2 := "0661d8f5d565" + strings.Repeat("b", 52)
	d2Dup := "0661d8f5d565" + strings.Repeat("c", 52)
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: "blog", Name: "prod"},
			{Project: "shop", Name: "preview"},
			{Project: "shop", Name: "prod"},
		},
		apps: []model.AppState{
			{Project: "blog", Environment: "prod", Name: "blog", Ready: 1, Want: 1, Hosts: []string{"blog.example.com"}, Images: []string{"ghcr.io/example/blog:1"}},
			{
				Project:     "shop",
				Environment: "prod",
				Name:        "api",
				Ready:       0,
				Want:        2,
				Hosts:       []string{"api.shop.example.com"},
				Images:      []string{"moostack.local/shop/prod/api/api@sha256:" + d1},
			},
			{
				Project:     "shop",
				Environment: "prod",
				Name:        "idle",
				Ready:       0,
				Want:        0,
			},
			{
				Project:     "shop",
				Environment: "prod",
				Name:        "web",
				Ready:       2,
				Want:        2,
				Hosts:       []string{"shop.example.com", "www.shop.example.com"},
				Images: []string{
					"moostack.local/shop/prod/web/web@sha256:" + d2,
					"moostack.local/shop/prod/web/web@sha256:" + d2Dup,
					"valkey/valkey:8",
					"valkey/valkey:8",
				},
			},
		},
	}

	res, body := environmentPage(t, o, "shop", "prod")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	if got := res.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", got)
	}
	for _, want := range []string{
		`<title>shop / prod — Console</title>`,
		`<span class="truncate">shop / prod</span>`,
		`<li><details><summary>blog</summary><ul>`,
		`<li><details open><summary>shop</summary><ul>`,
		`<li><a href="/console/projects/shop/prod" aria-current="page">prod</a></li>`,
		`<nav class="breadcrumbs text-sm mb-2" aria-label="Breadcrumb">`,
		`<li><a href="/console/">Projects</a></li>`,
		`<li><a href="/console/projects/shop">shop</a></li>`,
		`<li>prod</li>`,
		`<h1 class="text-2xl font-bold mb-4">shop / prod</h1>`,
		`<th>App</th><th>Ready</th><th>Hosts</th><th>Images</th>`,
		`<a class="link font-medium" href="/console/projects/shop/prod/api">api</a>`,
		`✗ 0/2`,
		`- 0/0`,
		`✓ 2/2`,
		`<a class="link link-hover" href="https://api.shop.example.com" target="_blank" rel="noopener noreferrer">api.shop.example.com</a>`,
		`<a class="link link-hover" href="https://shop.example.com" target="_blank" rel="noopener noreferrer">shop.example.com</a>`,
		`<a class="link link-hover" href="https://www.shop.example.com" target="_blank" rel="noopener noreferrer">www.shop.example.com</a>`,
		`moostack.local/shop/prod/api/api@sha256:9f3a1c02e4b1`,
		`moostack.local/shop/prod/web/web@sha256:0661d8f5d565`,
		`valkey/valkey:8`,
		`<td><span class="text-base-content/70">—</span></td><td><span class="text-base-content/70">—</span></td>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("environment page lacks %s:\n%s", want, body)
		}
	}
	if got := strings.Count(body, `aria-current="page"`); got != 1 {
		t.Errorf("aria-current count = %d, want 1:\n%s", got, body)
	}
	if got := strings.Count(body, "<details open>"); got != 1 {
		t.Errorf("open details count = %d, want 1:\n%s", got, body)
	}
	if got := strings.Count(body, "moostack.local/shop/prod/web/web@sha256:0661d8f5d565"); got != 1 {
		t.Errorf("shortened duplicate image appeared %d times, want 1:\n%s", got, body)
	}
	if got := strings.Count(body, "valkey/valkey:8"); got != 1 {
		t.Errorf("duplicate tagged image appeared %d times, want 1:\n%s", got, body)
	}
	for _, forbid := range []string{
		d1,
		d2,
		"blog.example.com",
		"ghcr.io/example/blog:1",
		"<script",
		"style=",
		"onclick=",
	} {
		if strings.Contains(body, forbid) {
			t.Errorf("environment page unexpectedly contains %s:\n%s", forbid, body)
		}
	}
}

func TestEmptyEnvironmentViewShowsNoAppsInThisEnvironment(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{
			{Project: "shop", Name: "preview"},
		},
	}
	res, body := environmentPage(t, o, "shop", "preview")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, want := range []string{
		`<title>shop / preview — Console</title>`,
		`<span class="truncate">shop / preview</span>`,
		`<h1 class="text-2xl font-bold mb-4">shop / preview</h1>`,
		`No apps in this environment.`,
		`<li><a href="/console/projects/shop">shop</a></li>`,
		`<li>preview</li>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("empty environment page lacks %s:\n%s", want, body)
		}
	}
	if strings.Contains(body, "<table") {
		t.Errorf("empty environment page unexpectedly contains a table:\n%s", body)
	}
}

func TestUnknownEnvironmentReturns404WithNearestValidParentBreadcrumbs(t *testing.T) {
	t.Run("existing project missing environment links back to project", func(t *testing.T) {
		res, body := environmentPage(t, cluster, "acme", "missing")
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("status %d, want 404", res.StatusCode)
		}
		if got := res.Header.Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control %q, want no-store", got)
		}
		for _, want := range []string{
			`<title>Not found — Console</title>`,
			`<span class="truncate">Menu</span>`,
			`<nav class="breadcrumbs text-sm mb-2" aria-label="Breadcrumb">`,
			`<li><a href="/console/">Projects</a></li>`,
			`<li><a href="/console/projects/acme">acme</a></li>`,
			`<h1 class="text-2xl font-bold mb-4">Not found</h1>`,
			`<p role="alert" class="alert alert-error">No such environment.</p>`,
			`<li><details><summary>acme</summary><ul>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("404 environment page lacks %s:\n%s", want, body)
			}
		}
		for _, forbid := range []string{"<details open>", `aria-current="page"`, "<table"} {
			if strings.Contains(body, forbid) {
				t.Errorf("404 environment page unexpectedly contains %s:\n%s", forbid, body)
			}
		}
	})

	t.Run("missing project links back only to Projects", func(t *testing.T) {
		res, body := environmentPage(t, cluster, "missing", "prod")
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("status %d, want 404", res.StatusCode)
		}
		for _, want := range []string{
			`<span class="truncate">Menu</span>`,
			`<li><a href="/console/">Projects</a></li>`,
			`<p role="alert" class="alert alert-error">No such environment.</p>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("404 missing-project environment page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, `/console/projects/missing`) {
			t.Errorf("404 page linked to nonexistent project:\n%s", body)
		}
	})
}

func TestEnvironmentViewClusterReadErrorsAndTimeouts(t *testing.T) {
	t.Run("environments error returns 502 with degraded drawer", func(t *testing.T) {
		res, body := environmentPage(t, stubReader{envsErr: errors.New("dial tcp 10.43.0.1:443: connection refused")}, "acme", "prod")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || strings.Contains(body, "10.43.0.1") || strings.Contains(body, "Projects &amp; environments") {
			t.Errorf("unexpected 502 page:\n%s", body)
		}
	})

	t.Run("apps error returns 502 with populated drawer", func(t *testing.T) {
		res, body := environmentPage(t, stubReader{
			envs:    []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
			appsErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}, "acme", "prod")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || !strings.Contains(body, "<summary>acme</summary>") || strings.Contains(body, "No apps in this environment.") {
			t.Errorf("unexpected 502 page:\n%s", body)
		}
	})

	t.Run("times out after 20 seconds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			res, body := environmentPage(t, stalledApps{Reader: cluster}, "acme", "prod")
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d, want 502:\n%s", res.StatusCode, body)
			}
			if took := time.Since(start); took != 20*time.Second {
				t.Errorf("took %v, want 20s", took)
			}
		})
	})

	t.Run("client leaving is not logged as cluster error", func(t *testing.T) {
		started := make(chan struct{})
		assertClientCancelSilent(t, "/console/projects/acme/prod", stalledApps{Reader: cluster, started: started}, started)
	})
}

func TestEnvironmentViewAuthAndMethodGuards(t *testing.T) {
	counted := &countingReads{Reader: cluster}
	c := console.New(counted)
	for name, session := range map[string]*http.Cookie{
		"no cookie":      nil,
		"an unknown one": {Name: "__Secure-console", Value: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
	} {
		res, body := send(t, c, http.MethodGet, "/console/projects/acme/prod", session, nil)
		if res.StatusCode != http.StatusSeeOther || res.Header.Get("Location") != "/console/login" {
			t.Errorf("%s: status %d to %q, want 303 to /console/login", name, res.StatusCode, res.Header.Get("Location"))
		}
		if strings.Contains(body, "acme") || strings.Contains(body, "shop") {
			t.Errorf("%s: response leaked environment data:\n%s", name, body)
		}
	}
	if reads := counted.reads.Load(); reads != 0 {
		t.Errorf("the cluster was read %d times without a session", reads)
	}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		rec := httptest.NewRecorder()
		console.New(cluster).ServeHTTP(rec, httptest.NewRequest(method, "/console/projects/acme/prod", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /console/projects/acme/prod: status %d, want 405", method, rec.Code)
		}
	}
}

func TestEnvironmentViewEscapesNamesHostsAndImages(t *testing.T) {
	o := stubReader{
		envs: []model.EnvironmentRef{{Project: `<i>p</i>`, Name: `<s>e</s>`}},
		apps: []model.AppState{{
			Project:     `<i>p</i>`,
			Environment: `<s>e</s>`,
			Name:        `<b>app</b>`,
			Ready:       1,
			Want:        1,
			Hosts:       []string{"ok.example.com", `evil.test" onclick="alert(1)`},
			Images:      []string{`<script>alert(1)</script>`},
		}},
	}
	c := console.New(o)
	res, body := send(t, c, http.MethodGet, "/console/projects/%3Ci%3Ep%3C%2Fi%3E/%3Cs%3Ee%3C%2Fs%3E", newSession(t, c), nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, raw := range []string{"<i>p</i>", "<s>e</s>", "<b>app</b>", "<script>", `onclick="alert(1)"`} {
		if strings.Contains(body, raw) {
			t.Errorf("environment page holds unescaped %s:\n%s", raw, body)
		}
	}
	for _, want := range []string{
		"&lt;i&gt;p&lt;/i&gt;",
		"&lt;s&gt;e&lt;/s&gt;",
		"&lt;b&gt;app&lt;/b&gt;",
		"&lt;script&gt;alert(1)&lt;/script&gt;",
		`<a class="link link-hover" href="https://ok.example.com" target="_blank" rel="noopener noreferrer">ok.example.com</a>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("environment page lacks escaped %s:\n%s", want, body)
		}
	}
}

func TestEnvironmentViewUnionsAppsOnlyEnvironment(t *testing.T) {
	o := stubReader{
		apps: []model.AppState{
			{Project: "shop", Environment: "canary", Name: "web", Ready: 1, Want: 1, Images: []string{"example.test/web:1"}},
		},
	}
	res, body := environmentPage(t, o, "shop", "canary")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, want := range []string{
		`<li><details open><summary>shop</summary><ul>`,
		`<li><a href="/console/projects/shop/canary" aria-current="page">canary</a></li>`,
		`<a class="link font-medium" href="/console/projects/shop/canary/web">web</a>`,
		"example.test/web:1",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("environment page lacks union entry %s:\n%s", want, body)
		}
	}
}

func TestEnvironmentViewEmptyClusterReturns404(t *testing.T) {
	res, body := environmentPage(t, &orchestratortest.Fake{}, "shop", "prod")
	if res.StatusCode != http.StatusNotFound || !strings.Contains(body, "No such environment.") || strings.Contains(body, "Projects &amp; environments") {
		t.Errorf("unexpected 404 on empty cluster (status %d):\n%s", res.StatusCode, body)
	}
}

func TestEnvironmentAndAppViewsGolden(t *testing.T) {
	res, body := environmentPage(t, cluster, "acme", "prod")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("environment status %d, want 200", res.StatusCode)
	}
	golden(t, "environment.golden.html", body)

	res, body = appPage(t, cluster, "acme", "prod", "shop")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("app status %d, want 200", res.StatusCode)
	}
	golden(t, "app.golden.html", body)
}

func TestConsoleLifecycleDropsEnvironmentAfterLastAppRemoval(t *testing.T) {
	f := &orchestratortest.Fake{}
	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers:  []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
	}
	if err := f.Deploy(t.Context(), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if res, _ := environmentPage(t, f, "acme", "prod"); res.StatusCode != http.StatusOK {
		t.Fatalf("before Remove: environment page status %d, want 200", res.StatusCode)
	}
	if err := f.Remove(t.Context(), app.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if res, body := environmentPage(t, f, "acme", "prod"); res.StatusCode != http.StatusNotFound || !strings.Contains(body, "No such environment.") {
		t.Fatalf("after last Remove: environment page status %d, want 404:\n%s", res.StatusCode, body)
	}
	if res, body := projectsPage(t, f); res.StatusCode != http.StatusOK || !strings.Contains(body, "No projects.") {
		t.Fatalf("after last Remove: projects page status %d, want 200 with No projects.:\n%s", res.StatusCode, body)
	}
}
