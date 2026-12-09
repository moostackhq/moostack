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
)

func systemPage(t *testing.T, o orchestrator.Orchestrator) (*http.Response, string) {
	t.Helper()
	c := console.New(o)
	return send(t, c, http.MethodGet, "/console/system", newSession(t, c), nil)
}

func TestSystemViewListsOnlyClusterServiceContainersAndNeverCallsApps(t *testing.T) {
	d := "0661d8f5d565" + strings.Repeat("a", 52)
	cet := time.FixedZone("CET", 3600)
	o := &countingReads{
		Orchestrator: stubOrchestrator{
			envs: []model.EnvironmentRef{
				{Project: "shop", Name: "prod"},
				{Project: "blog", Name: "prod"},
			},
			running: []model.Running{
				{Project: "shop", Environment: "prod", App: "web", Instance: "web-1", Container: "web", Image: "example.test/web:1", ID: "shop-prod/web-1/web", Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
				{Instance: "proxy-abc", Container: "proxy", Image: "moostack.local/sys/proxy@sha256:" + d, ID: "sys/proxy-abc/proxy", Started: time.Date(2026, 12, 8, 10, 30, 0, 0, cet)},
				{Instance: "dns-2", Container: "dns", Image: "example.test/dns:1.12.0", ID: "sys/dns-2/dns", Started: time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)},
				{Instance: "dns-1", Container: "dns", Image: "example.test/dns:1.12.0", ID: "sys/dns-1/dns", Started: time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)},
			},
		},
	}

	res, body := systemPage(t, o)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	if got := res.Header.Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Errorf("Content-Type %q", got)
	}
	if got := res.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", got)
	}
	if o.appsReads.Load() != 0 {
		t.Errorf("system page called Apps %d times, want 0", o.appsReads.Load())
	}
	if o.nodesReads.Load() != 0 {
		t.Errorf("system page called Nodes %d times, want 0", o.nodesReads.Load())
	}
	if o.envsReads.Load() != 1 || o.runningReads.Load() != 1 || o.reads.Load() != 2 {
		t.Errorf("reads = (total=%d, envs=%d, running=%d), want (2, 1, 1)", o.reads.Load(), o.envsReads.Load(), o.runningReads.Load())
	}

	for _, want := range []string{
		`<title>System — Console</title>`,
		`<span class="truncate">System</span>`,
		`<nav id="console-nav" popover aria-label="Console navigation"`,
		`<li><a href="/console/">Projects</a></li>`,
		`<li><a href="/console/nodes">Nodes</a></li>`,
		`<li><a href="/console/system" aria-current="page">System</a></li>`,
		`<li><details><summary>blog</summary><ul>`,
		`<li><details><summary>shop</summary><ul>`,
		`<h1 class="text-2xl font-bold mb-4">System</h1>`,
		`<tr><th>Container</th><th>Instance</th><th>Image</th><th>Started</th></tr>`,
		`<a class="link font-medium" href="/console/container?id=sys%2Fdns-1%2Fdns">dns</a>`,
		`<td>dns-1</td>`,
		`<a class="link font-medium" href="/console/container?id=sys%2Fdns-2%2Fdns">dns</a>`,
		`<td>dns-2</td>`,
		`<a class="link font-medium" href="/console/container?id=sys%2Fproxy-abc%2Fproxy">proxy</a>`,
		`<td>proxy-abc</td>`,
		`<td class="break-all">moostack.local/sys/proxy@sha256:0661d8f5d565</td>`,
		`<time datetime="2026-12-08T09:30:00Z">2026-12-08 09:30:00 UTC</time>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("system page lacks %s:\n%s", want, body)
		}
	}
	c1 := strings.Index(body, "dns-1")
	c2 := strings.Index(body, "dns-2")
	pr := strings.Index(body, "proxy-abc")
	if c1 < 0 || !(c1 < c2 && c2 < pr) {
		t.Errorf("system containers not sorted deterministically (%d, %d, %d):\n%s", c1, c2, pr, body)
	}
	if strings.Count(body, `aria-current="page"`) != 1 {
		t.Errorf("expected exactly one aria-current:\n%s", body)
	}
	for _, forbid := range []string{d, "web-1", "<details open>", `aria-label="Breadcrumb"`, "<script", "style=", "onclick="} {
		if strings.Contains(body, forbid) {
			t.Errorf("system page unexpectedly contains %s:\n%s", forbid, body)
		}
	}
	golden(t, "system.golden.html", body)
}

func TestSystemViewEmptyPartialOwnershipAndEscaping(t *testing.T) {
	t.Run("no system containers even when app containers run", func(t *testing.T) {
		o := stubOrchestrator{
			envs: []model.EnvironmentRef{{Project: "shop", Name: "prod"}},
			running: []model.Running{
				{Project: "shop", Environment: "prod", App: "web", Instance: "web-1", Container: "web", Image: "example.test/web:1", ID: "shop-prod/web-1/web", Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
			},
		}
		res, body := systemPage(t, o)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		if !strings.Contains(body, `<p class="text-base-content/70">No running system containers.</p>`) {
			t.Errorf("empty system page lacks empty message:\n%s", body)
		}
		if strings.Contains(body, "<table") || strings.Contains(body, "web-1") {
			t.Errorf("empty system page unexpectedly rendered table or app container:\n%s", body)
		}
	})

	t.Run("partial ownership containers appear on system view and HTML/query values are escaped", func(t *testing.T) {
		o := stubOrchestrator{
			running: []model.Running{
				{Project: "shop", Environment: "prod", App: "", Instance: "no-app-1", Container: "no-app", Image: "example.test/orphan:1", ID: "sys/orphan+1/c&x=1", Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
				{Project: "", Environment: "prod", App: "web", Instance: "no-proj-1", Container: "no-proj", Image: "example.test/orphan:2", ID: "sys/no-proj-1/no-proj", Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
				{Project: "shop", Environment: "", App: "web", Instance: "no-env-1", Container: "no-env", Image: "example.test/orphan:3", ID: "sys/no-env-1/no-env", Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
				{Instance: `<inst>`, Container: `<script>c()</script>`, Image: `<img>`, ID: `"><script>id()</script>`, Started: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)},
			},
		}
		res, body := systemPage(t, o)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		for _, want := range []string{
			`<a class="link font-medium" href="/console/container?id=sys%2Forphan%2B1%2Fc%26x%3D1">no-app</a>`,
			`<td>no-app-1</td>`,
			`<a class="link font-medium" href="/console/container?id=sys%2Fno-proj-1%2Fno-proj">no-proj</a>`,
			`<td>no-proj-1</td>`,
			`<a class="link font-medium" href="/console/container?id=sys%2Fno-env-1%2Fno-env">no-env</a>`,
			`<td>no-env-1</td>`,
			`&lt;script&gt;c()&lt;/script&gt;`,
			`&lt;inst&gt;`,
			`&lt;img&gt;`,
			`/console/container?id=%22%3E%3Cscript%3Eid%28%29%3C%2Fscript%3E`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("system escaping page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, "<script") {
			t.Errorf("system page leaked raw script tag:\n%s", body)
		}
	})
}

func TestSystemViewDrawerDegradationAndClusterErrors(t *testing.T) {
	t.Run("environments failure degrades drawer while still rendering system containers and discarding partial envs", func(t *testing.T) {
		written := recordOutput(t)
		o := partialEnvsErr{
			Orchestrator: stubOrchestrator{
				running: []model.Running{{Instance: "dns-1", Container: "dns", Image: "example.test/dns:1", ID: "sys/dns-1/dns", Started: time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)}},
			},
			partial: []model.EnvironmentRef{{Project: "leaked", Name: "prod"}},
			err:     errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := systemPage(t, o)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		for _, want := range []string{
			`<span class="truncate">System</span>`,
			`<li><a href="/console/system" aria-current="page">System</a></li>`,
			`<td>dns-1</td>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("degraded system page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, "Projects &amp; environments") || strings.Contains(body, "leaked") || strings.Contains(body, "10.43.0.1") {
			t.Errorf("degraded system page has quick-jump or leaked error:\n%s", body)
		}
		if !strings.Contains(written(), "reading environments for navigation") {
			t.Errorf("Environments error was not logged:\n%s", written())
		}
	})

	t.Run("running failure returns 502 with populated drawer when environments succeeded", func(t *testing.T) {
		written := recordOutput(t)
		o := stubOrchestrator{
			envs:       []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
			runningErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := systemPage(t, o)
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502:\n%s", res.StatusCode, body)
		}
		if got := res.Header.Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control %q, want no-store", got)
		}
		for _, want := range []string{
			`<title>Error — Console</title>`,
			`<span class="truncate">Menu</span>`,
			`<p role="alert" class="alert alert-error">The cluster can&#39;t be read.</p>`,
			`<summary>acme</summary>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("502 system page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, "10.43.0.1") || strings.Contains(body, "No running system containers.") {
			t.Errorf("502 system page leaked internal error or empty note:\n%s", body)
		}
		if !strings.Contains(written(), "reading the cluster") {
			t.Errorf("Running error was not logged:\n%s", written())
		}
	})

	t.Run("running failure returns 502 with degraded drawer when environments also failed", func(t *testing.T) {
		o := stubOrchestrator{
			envsErr:    errors.New("dial tcp 10.43.0.1:443: connection refused"),
			runningErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := systemPage(t, o)
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || strings.Contains(body, "Projects &amp; environments") || strings.Contains(body, "10.43.0.1") {
			t.Errorf("unexpected 502 system page:\n%s", body)
		}
	})
}

func TestSystemViewStopsWaitingOnStalledCluster(t *testing.T) {
	t.Run("during Environments short-circuits Running", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			counted := &countingReads{Orchestrator: cluster}
			start := time.Now()
			res, body := systemPage(t, stalledEnvs{Orchestrator: counted})
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d:\n%s", res.StatusCode, body)
			}
			if waited := time.Since(start); waited < 19*time.Second || waited > 21*time.Second {
				t.Errorf("waited %s, want ~20s", waited)
			}
			if got := counted.runningReads.Load(); got != 0 {
				t.Errorf("Running called %d times after Environments timeout, want 0", got)
			}
		})
	})

	t.Run("during Running shares single 20s deadline with Environments", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := slowEnvs{Orchestrator: stalledRunning{Orchestrator: cluster}, delay: 12 * time.Second}
			start := time.Now()
			res, body := systemPage(t, o)
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d:\n%s", res.StatusCode, body)
			}
			if waited := time.Since(start); waited < 19*time.Second || waited > 21*time.Second {
				t.Errorf("waited %s, want shared 20s budget", waited)
			}
		})
	})
}

func TestSystemViewDoesNotLogErrorWhenClientCancels(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(started chan struct{}) orchestrator.Orchestrator
	}{
		{"during Environments", func(started chan struct{}) orchestrator.Orchestrator {
			return stalledEnvs{Orchestrator: cluster, started: started}
		}},
		{"during Running", func(started chan struct{}) orchestrator.Orchestrator {
			return stalledRunning{Orchestrator: cluster, started: started}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			assertClientCancelSilent(t, "/console/system", tc.build(started), started)
		})
	}
}

func TestWithoutASessionSystemRedirectsAndDoesNotReadCluster(t *testing.T) {
	counted := &countingReads{Orchestrator: cluster}
	c := console.New(counted)
	for name, session := range map[string]*http.Cookie{
		"no cookie":      nil,
		"an unknown one": {Name: "__Secure-console", Value: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
		"an empty one":   {Name: "__Secure-console", Value: ""},
	} {
		res, body := send(t, c, http.MethodGet, "/console/system", session, nil)
		if res.StatusCode != http.StatusSeeOther || res.Header.Get("Location") != "/console/login" {
			t.Errorf("%s: status %d to %q, want 303 to /console/login", name, res.StatusCode, res.Header.Get("Location"))
		}
		if strings.Contains(body, "coredns") {
			t.Errorf("%s: leaked system container data:\n%s", name, body)
		}
	}
	if reads := counted.reads.Load(); reads != 0 {
		t.Errorf("the cluster was read %d times without a session", reads)
	}
}

func TestOnlyGetIsAllowedOnSystemPage(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		rec := httptest.NewRecorder()
		console.New(cluster).ServeHTTP(rec, httptest.NewRequest(method, "/console/system", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /console/system: status %d, want 405", method, rec.Code)
		}
	}
}
