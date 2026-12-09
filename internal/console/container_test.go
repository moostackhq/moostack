package console_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
)

func containerPage(t *testing.T, o orchestrator.Orchestrator, id string) (*http.Response, string) {
	t.Helper()
	c := console.New(o)
	return send(t, c, http.MethodGet, "/console/container?id="+url.QueryEscape(id), newSession(t, c), nil)
}

func dns(logs string) *orchestratortest.Fake {
	return &orchestratortest.Fake{
		Own:             []model.Running{{ID: "sys/dns-1/dns", Instance: "dns-1", Container: "dns", Image: "example.test/dns:1", Started: time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)}},
		ContainerLogged: map[string]string{"sys/dns-1/dns": logs},
	}
}

func TestTheContainerPageShowsItsNameInstanceImageStartAndLogs(t *testing.T) {
	f := &orchestratortest.Fake{
		Own:             cluster.Own,
		ContainerLogged: map[string]string{"/coredns-7b98449c4-x2x9v/coredns": ".:53\n[INFO] plugin/reload: Running configuration\nCoreDNS-1.12.0\n"},
	}
	res, body := containerPage(t, f, "/coredns-7b98449c4-x2x9v/coredns")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", res.StatusCode)
	}
	if got := res.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", got)
	}
	golden(t, "container.golden.html", body)
}

func TestTheContainerPageOfAnAppsContainerShowsThatInstance(t *testing.T) {
	counted := &countingReads{Orchestrator: cluster}
	res, body := containerPage(t, counted, "acme/prod/shop/web-2/web")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	if counted.appsReads.Load() != 0 {
		t.Errorf("container page called Apps %d times, want 0", counted.appsReads.Load())
	}
	if counted.envsReads.Load() != 1 {
		t.Errorf("container page called Environments %d times, want 1", counted.envsReads.Load())
	}
	for _, shown := range []string{
		`<title>web — Console</title>`,
		`<span class="truncate">acme / prod</span>`,
		`<nav id="console-nav" popover aria-label="Console navigation"`,
		`<li><details open><summary>acme</summary><ul>`,
		`<li><a href="/console/projects/acme/prod" aria-current="page">prod</a></li>`,
		`<nav class="breadcrumbs text-sm mb-2" aria-label="Breadcrumb">`,
		`<li><a href="/console/">Projects</a></li>`,
		`<li><a href="/console/projects/acme">acme</a></li>`,
		`<li><a href="/console/projects/acme/prod">prod</a></li>`,
		`<li><a href="/console/projects/acme/prod/shop">shop</a></li>`,
		`<li>web</li>`,
		`<h1 class="text-2xl font-bold mb-4">web</h1>`,
		`<td class="break-all">web-2</td>`,
		`<td class="break-all">registry.moostack.internal:5000/shop/web@sha256:0a1b</td>`,
		`>2026-01-02 03:04:05 UTC</time>`,
		`>web-2 web: running` + "\n</pre>",
	} {
		if !strings.Contains(body, shown) {
			t.Errorf("the page doesn't show %s:\n%s", shown, body)
		}
	}
	for _, forbid := range []string{"web-1", `<script`, "style=", "onclick="} {
		if strings.Contains(body, forbid) {
			t.Errorf("the page unexpectedly contains %s:\n%s", forbid, body)
		}
	}
}

func TestSystemContainerPageShowsSystemBreadcrumbsDrawerWithoutCallingApps(t *testing.T) {
	counted := &countingReads{Orchestrator: cluster}
	res, body := containerPage(t, counted, "/coredns-7b98449c4-x2x9v/coredns")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	if counted.appsReads.Load() != 0 {
		t.Errorf("system container page called Apps %d times, want 0", counted.appsReads.Load())
	}
	if counted.envsReads.Load() != 1 {
		t.Errorf("system container page called Environments %d times, want 1", counted.envsReads.Load())
	}
	for _, shown := range []string{
		`<title>coredns — Console</title>`,
		`<span class="truncate">System</span>`,
		`<li><a href="/console/system" aria-current="page">System</a></li>`,
		`<li><details><summary>acme</summary><ul>`,
		`<nav class="breadcrumbs text-sm mb-2" aria-label="Breadcrumb">`,
		`<li><a href="/console/system">System</a></li>`,
		`<li>coredns</li>`,
		`<h1 class="text-2xl font-bold mb-4">coredns</h1>`,
		`<h2 class="mt-6 text-lg font-bold">Logs</h2>`,
	} {
		if !strings.Contains(body, shown) {
			t.Errorf("system container page lacks %s:\n%s", shown, body)
		}
	}
	if strings.Contains(body, "<details open>") {
		t.Errorf("system container page unexpectedly opened a project group:\n%s", body)
	}
}

func TestContainerPageMultiProjectSameEnvNameDisambiguatesDrawer(t *testing.T) {
	rc := model.Running{
		Project: "shop", Environment: "prod", App: "web",
		Instance: "web-1", Container: "web", Image: "example.test/web:1",
		ID: "shop-prod/web-1/web", Started: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	o := stubOrchestrator{
		Orchestrator: &orchestratortest.Fake{
			Own:             []model.Running{rc},
			ContainerLogged: map[string]string{rc.ID: "ok\n"},
		},
		envs: []model.EnvironmentRef{
			{Project: "blog", Name: "prod"},
			{Project: "shop", Name: "prod"},
		},
	}
	res, body := containerPage(t, o, "shop-prod/web-1/web")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, want := range []string{
		`<li><details><summary>blog</summary><ul>`,
		`<li><a href="/console/projects/blog/prod">prod</a></li>`,
		`<li><details open><summary>shop</summary><ul>`,
		`<li><a href="/console/projects/shop/prod" aria-current="page">prod</a></li>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("multi-project container page lacks %s:\n%s", want, body)
		}
	}
	if strings.Count(body, `aria-current="page"`) != 1 || strings.Count(body, "<details open>") != 1 {
		t.Errorf("unexpected active/open counts:\n%s", body)
	}
}

type partialEnvsErr struct {
	orchestrator.Orchestrator
	partial []model.EnvironmentRef
	err     error
}

func (p partialEnvsErr) Environments(context.Context) ([]model.EnvironmentRef, error) {
	return p.partial, p.err
}

func TestContainerPageDegradesDrawerWhenEnvironmentsFail(t *testing.T) {
	t.Run("system container still renders with fixed drawer links logs error and discards partial envs", func(t *testing.T) {
		written := recordOutput(t)
		o := partialEnvsErr{
			Orchestrator: dns("up\n"),
			partial:      []model.EnvironmentRef{{Project: "leaked", Name: "prod"}},
			err:          errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := containerPage(t, o, "sys/dns-1/dns")
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		for _, want := range []string{
			`<td class="break-all">dns-1</td>`,
			`>up` + "\n</pre>",
			`<li><a href="/console/system" aria-current="page">System</a></li>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("degraded container page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, "Projects &amp; environments") || strings.Contains(body, "leaked") || strings.Contains(body, "10.43.0.1") {
			t.Errorf("degraded container page has quick-jump or leaked error:\n%s", body)
		}
		if !strings.Contains(written(), "reading environments for navigation") {
			t.Errorf("Environments error was not logged:\n%s", written())
		}
	})

	t.Run("app container still renders breadcrumbs with fixed drawer links when Environments fail", func(t *testing.T) {
		o := stubOrchestrator{
			Orchestrator: cluster,
			envsErr:      errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := containerPage(t, o, "acme/prod/shop/web-1/web")
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		for _, want := range []string{
			`<span class="truncate">acme / prod</span>`,
			`<li><a href="/console/projects/acme/prod/shop">shop</a></li>`,
			`<td class="break-all">web-1</td>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("degraded app container page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, "Projects &amp; environments") {
			t.Errorf("degraded app container page unexpectedly has quick-jump:\n%s", body)
		}
	})

	t.Run("502 when Running also fails keeps degraded drawer and logs error", func(t *testing.T) {
		written := recordOutput(t)
		o := stubOrchestrator{
			envsErr:    errors.New("dial tcp 10.43.0.1:443: connection refused"),
			runningErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := containerPage(t, o, "sys/dns-1/dns")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || strings.Contains(body, "Projects &amp; environments") {
			t.Errorf("unexpected 502 container page:\n%s", body)
		}
		if !strings.Contains(written(), "reading the cluster") {
			t.Errorf("Running error was not logged:\n%s", written())
		}
	})

	t.Run("502 when Running fails after Environments succeeded preserves drawer", func(t *testing.T) {
		written := recordOutput(t)
		o := stubOrchestrator{
			envs:       []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
			runningErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := containerPage(t, o, "acme/prod/shop/web-1/web")
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || !strings.Contains(body, "<summary>acme</summary>") {
			t.Errorf("unexpected 502 container page:\n%s", body)
		}
		if !strings.Contains(written(), "reading the cluster") {
			t.Errorf("Running error was not logged:\n%s", written())
		}
	})
}

func TestTheStartIsShownInUTC(t *testing.T) {
	_, body := containerPage(t, cluster, "/coredns-7b98449c4-x2x9v/coredns")
	if want := `<time datetime="2026-01-01T08:30:00Z">2026-01-01 08:30:00 UTC</time>`; !strings.Contains(body, want) {
		t.Errorf("the page doesn't show %s:\n%s", want, body)
	}
}

func TestAContainerThatLoggedNothingSaysSo(t *testing.T) {
	res, body := containerPage(t, dns(""), "sys/dns-1/dns")
	if res.StatusCode != http.StatusOK || !strings.Contains(body, "No logs.") || strings.Contains(body, "<pre") {
		t.Errorf("status %d, want 200 and a page saying there are no logs:\n%s", res.StatusCode, body)
	}
}

type asked struct {
	orchestrator.Orchestrator
	options []orchestrator.LogOptions
}

func (a *asked) ContainerLogs(ctx context.Context, id string, o orchestrator.LogOptions, w io.Writer) error {
	a.options = append(a.options, o)
	return a.Orchestrator.ContainerLogs(ctx, id, o, w)
}

func TestThePageAsksForTheLast100LinesAndDoesntFollow(t *testing.T) {
	a := &asked{Orchestrator: dns("up\n")}
	containerPage(t, a, "sys/dns-1/dns")
	if len(a.options) != 1 || a.options[0] != (orchestrator.LogOptions{Tail: 100}) {
		t.Errorf("the page asked for the logs with %+v, want once, the last 100 lines", a.options)
	}
}

func TestLogsOverOneMebibyteAreCutThere(t *testing.T) {
	line := strings.Repeat("x", 1023) + "\n"
	for name, logs := range map[string]string{
		"exactly the most": strings.Repeat(line, 1024),
		"one byte more":    strings.Repeat(line, 1024) + "y",
		"twice the most":   strings.Repeat(line, 2048),
	} {
		res, body := containerPage(t, dns(logs), "sys/dns-1/dns")
		if res.StatusCode != http.StatusOK {
			t.Errorf("%s: status %d, want 200", name, res.StatusCode)
		}
		_, logs, _ := strings.Cut(body, "<pre")
		_, logs, _ = strings.Cut(logs, ">")
		logs, _, _ = strings.Cut(logs, "</pre>")
		if len(logs) != 1<<20 || strings.Contains(logs, "y") {
			t.Errorf("%s: the page shows %d bytes of logs, want the first %d", name, len(logs), 1<<20)
		}
	}
}

func TestNamesAndLogsOnTheContainerPageAreEscaped(t *testing.T) {
	f := &orchestratortest.Fake{
		Own: []model.Running{{
			Project:     `<i>p</i>`,
			Environment: `<s>e</s>`,
			App:         `<b>a</b>`,
			ID:          `"><script>i()</script>`,
			Instance:    `"><script>p()</script>`,
			Container:   "<i>c</i>",
			Image:       "<script>alert(1)</script>",
		}},
		ContainerLogged: map[string]string{`"><script>i()</script>`: "</pre><script>alert(2)</script>\n"},
	}
	res, body := containerPage(t, f, `"><script>i()</script>`)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, raw := range []string{"<script>", "<i>c</i>", "<i>p</i>", "<s>e</s>", "<b>a</b>"} {
		if strings.Contains(body, raw) {
			t.Errorf("the page holds %s unescaped:\n%s", raw, body)
		}
	}
	for _, shown := range []string{
		"&lt;i&gt;p&lt;/i&gt;",
		"&lt;s&gt;e&lt;/s&gt;",
		"&lt;b&gt;a&lt;/b&gt;",
		`href="/console/projects/%3Ci%3Ep%3C%2Fi%3E/%3Cs%3Ee%3C%2Fs%3E/%3Cb%3Ea%3C%2Fb%3E"`,
		"&lt;i&gt;c&lt;/i&gt;",
		"&lt;script&gt;alert(1)&lt;/script&gt;",
		"&lt;/pre&gt;&lt;script&gt;alert(2)&lt;/script&gt;",
	} {
		if !strings.Contains(body, shown) {
			t.Errorf("the page doesn't show %s:\n%s", shown, body)
		}
	}
}

func TestAContainerThatDoesntRunIsNotFound(t *testing.T) {
	goneSys := dns("up\n")
	goneSys.Fail("ContainerLogs", orchestrator.ErrNoContainer)
	goneApp := &orchestratortest.Fake{}
	if err := goneApp.Deploy(context.Background(), model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	goneApp.Fail("ContainerLogs", orchestrator.ErrNoContainer)

	for name, at := range map[string]struct {
		cluster     orchestrator.Orchestrator
		id          string
		breadcrumbs []string
		wantDrawer  bool
	}{
		"an unknown ID":                     {cluster, "acme/prod/shop/web-9/web", []string{`<li><a href="/console/">Projects</a></li>`}, true},
		"no ID":                             {cluster, "", []string{`<li><a href="/console/">Projects</a></li>`}, true},
		"a system container that just left": {goneSys, "sys/dns-1/dns", []string{`<li><a href="/console/system">System</a></li>`}, false},
		"an app container that just left": {goneApp, "acme/prod/shop/web-1/web", []string{
			`<li><a href="/console/">Projects</a></li>`,
			`<li><a href="/console/projects/acme">acme</a></li>`,
			`<li><a href="/console/projects/acme/prod">prod</a></li>`,
			`<li><a href="/console/projects/acme/prod/shop">shop</a></li>`,
		}, true},
	} {
		res, body := containerPage(t, at.cluster, at.id)
		if res.StatusCode != http.StatusNotFound || !strings.Contains(body, "No such running container.") {
			t.Errorf("%s: status %d, want the 404 page:\n%s", name, res.StatusCode, body)
		}
		if got := res.Header.Get("Cache-Control"); got != "no-store" {
			t.Errorf("%s: Cache-Control %q, want no-store", name, got)
		}
		_, bc, _ := strings.Cut(body, `aria-label="Breadcrumb"`)
		bc, _, _ = strings.Cut(bc, `</nav>`)
		for _, want := range append([]string{`<title>Not found — Console</title>`, `<span class="truncate">Menu</span>`, `<h1 class="text-2xl font-bold mb-4">Not found</h1>`, `<nav id="console-nav" popover`}, at.breadcrumbs...) {
			if !strings.Contains(body, want) {
				t.Errorf("%s: 404 page lacks %s:\n%s", name, want, body)
			}
		}
		if at.wantDrawer && !strings.Contains(body, `<summary>acme</summary>`) {
			t.Errorf("%s: 404 page lacks populated drawer:\n%s", name, body)
		}
		for _, want := range at.breadcrumbs {
			if !strings.Contains(bc, want) {
				t.Errorf("%s: 404 breadcrumbs lack %s:\n%s", name, want, bc)
			}
		}
		for _, forbid := range []string{"<table", "<details open>", `aria-current="page"`} {
			if strings.Contains(body, forbid) {
				t.Errorf("%s: 404 page unexpectedly contains %s:\n%s", name, forbid, body)
			}
		}
	}
}

type partialLogsErr struct{ orchestrator.Orchestrator }

func (partialLogsErr) ContainerLogs(_ context.Context, _ string, _ orchestrator.LogOptions, w io.Writer) error {
	w.Write([]byte("partial-secret-line\n"))
	return errors.New("stream reset")
}

func TestLogsThatCantBeReadAreAnErrorOnTheContainersPage(t *testing.T) {
	written := recordOutput(t)
	f := dns("up\n")
	f.Fail("ContainerLogs", errors.New("dial tcp 10.43.0.1:443: connection refused"))
	res, body := containerPage(t, f, "sys/dns-1/dns")
	if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The logs can&#39;t be read.") {
		t.Errorf("status %d, want 502 and a page saying the logs can't be read:\n%s", res.StatusCode, body)
	}
	for _, want := range []string{`<nav id="console-nav" popover`, `<li><a href="/console/system">System</a></li>`, `<td class="break-all">dns-1</td>`} {
		if !strings.Contains(body, want) {
			t.Errorf("the page lacks %s:\n%s", want, body)
		}
	}
	if strings.Contains(body, "10.43.0.1") || strings.Contains(body, "No logs.") {
		t.Errorf("the page shows the error's detail, or says there are no logs:\n%s", body)
	}
	if !strings.Contains(written(), "reading a container's logs") {
		t.Errorf("log error was not logged:\n%s", written())
	}

	res, body = containerPage(t, partialLogsErr{dns("up\n")}, "sys/dns-1/dns")
	if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The logs can&#39;t be read.") || strings.Contains(body, "partial-secret-line") {
		t.Errorf("partial logs before error leaked or wrong status (%d):\n%s", res.StatusCode, body)
	}
}

func TestTheContainerPageOfAClusterThatCantBeReadIsAnErrorPage(t *testing.T) {
	f := dns("up\n")
	f.Fail("Running", errors.New("dial tcp 10.43.0.1:443: connection refused"))
	res, body := containerPage(t, f, "sys/dns-1/dns")
	if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") || strings.Contains(body, "10.43.0.1") {
		t.Errorf("status %d, want the 502 page without the error's detail:\n%s", res.StatusCode, body)
	}
	if got := res.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", got)
	}
	for _, want := range []string{`<title>Error — Console</title>`, `<h1 class="text-2xl font-bold mb-4">Error</h1>`, `<nav id="console-nav" popover`} {
		if !strings.Contains(body, want) {
			t.Errorf("502 page lacks %s:\n%s", want, body)
		}
	}
}

type stalledLogs struct {
	orchestrator.Orchestrator
	started chan struct{}
}

func (s stalledLogs) ContainerLogs(ctx context.Context, _ string, _ orchestrator.LogOptions, _ io.Writer) error {
	if s.started != nil {
		close(s.started)
	}
	<-ctx.Done()
	return ctx.Err()
}

type slowContainerChain struct {
	orchestrator.Orchestrator
	envsDelay    time.Duration
	runningDelay time.Duration
	stallRunning bool
	stallLogs    bool
}

func (s slowContainerChain) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	if s.envsDelay > 0 {
		select {
		case <-time.After(s.envsDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Orchestrator.Environments(ctx)
}

func (s slowContainerChain) Running(ctx context.Context) ([]model.Running, error) {
	if s.stallRunning {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if s.runningDelay > 0 {
		select {
		case <-time.After(s.runningDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Orchestrator.Running(ctx)
}

func (s slowContainerChain) ContainerLogs(ctx context.Context, id string, o orchestrator.LogOptions, w io.Writer) error {
	if s.stallLogs {
		<-ctx.Done()
		return ctx.Err()
	}
	return s.Orchestrator.ContainerLogs(ctx, id, o, w)
}

func TestLogsThatDontComeAreAnErrorAfter20Seconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		res, body := containerPage(t, stalledLogs{Orchestrator: dns("up\n")}, "sys/dns-1/dns")
		if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The logs can&#39;t be read.") {
			t.Errorf("status %d, want 502 and a page saying the logs can't be read:\n%s", res.StatusCode, body)
		}
		if took := time.Since(start); took != 20*time.Second {
			t.Errorf("the page took %v, want 20s", took)
		}
	})
}

func TestContainerPageShared20sBudgetAndEnvironmentsTimeoutShortCircuit(t *testing.T) {
	t.Run("Environments timeout short-circuits before Running", func(t *testing.T) {
		written := recordOutput(t)
		synctest.Test(t, func(t *testing.T) {
			counted := &countingReads{Orchestrator: dns("up\n")}
			start := time.Now()
			res, body := containerPage(t, stalledEnvs{Orchestrator: counted}, "sys/dns-1/dns")
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d, want 502:\n%s", res.StatusCode, body)
			}
			if took := time.Since(start); took != 20*time.Second {
				t.Errorf("took %v, want 20s", took)
			}
			if got := counted.runningReads.Load(); got != 0 {
				t.Errorf("Running called %d times after Environments timeout, want 0", got)
			}
		})
		if !strings.Contains(written(), "reading the cluster") || strings.Contains(written(), "reading environments for navigation") {
			t.Errorf("unexpected log output:\n%s", written())
		}
	})

	t.Run("slow Environments and stalled Running share 20s budget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			res, body := containerPage(t, slowContainerChain{Orchestrator: dns("up\n"), envsDelay: 12 * time.Second, stallRunning: true}, "sys/dns-1/dns")
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d, want 502:\n%s", res.StatusCode, body)
			}
			if took := time.Since(start); took != 20*time.Second {
				t.Errorf("took %v, want 20s", took)
			}
		})
	})

	t.Run("slow Environments slow Running and stalled ContainerLogs share 20s budget", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			res, body := containerPage(t, slowContainerChain{Orchestrator: dns("up\n"), envsDelay: 7 * time.Second, runningDelay: 6 * time.Second, stallLogs: true}, "sys/dns-1/dns")
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The logs can&#39;t be read.") {
				t.Errorf("status %d, want 502:\n%s", res.StatusCode, body)
			}
			if took := time.Since(start); took != 20*time.Second {
				t.Errorf("took %v, want 20s", took)
			}
		})
	})
}

func TestContainerPageClientLeavingIsNotLoggedAsClusterError(t *testing.T) {
	for name, build := range map[string]func(started chan struct{}) orchestrator.Orchestrator{
		"Environments": func(started chan struct{}) orchestrator.Orchestrator {
			return stalledEnvs{Orchestrator: cluster, started: started}
		},
		"Running": func(started chan struct{}) orchestrator.Orchestrator {
			return stalledRunning{Orchestrator: cluster, started: started}
		},
		"ContainerLogs": func(started chan struct{}) orchestrator.Orchestrator {
			return stalledLogs{Orchestrator: cluster, started: started}
		},
	} {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			assertClientCancelSilent(t, "/console/container?id=acme%2Fprod%2Fshop%2Fweb-1%2Fweb", build(started), started)
		})
	}
}

func TestEndToEndNavigationFollowingRenderedLinks(t *testing.T) {
	extractHref := func(t *testing.T, htmlBody, label string) string {
		t.Helper()
		needle := ">" + label + "</a>"
		idx := strings.Index(htmlBody, needle)
		if idx < 0 {
			t.Fatalf("no link with label %q in:\n%s", label, htmlBody)
		}
		prefix := htmlBody[:idx]
		hrefIdx := strings.LastIndex(prefix, `href="`)
		if hrefIdx < 0 {
			t.Fatalf("no href before %q", label)
		}
		raw, _, _ := strings.Cut(prefix[hrefIdx+len(`href="`):], `"`)
		return strings.ReplaceAll(raw, "&amp;", "&")
	}

	rc := model.Running{
		Project: "acme", Environment: "prod", App: "shop",
		Instance: "web-1", Container: "web", Image: "example.test/web:1",
		ID: "acme/prod/shop/web-1/web", Started: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	sysRC := model.Running{
		Instance: "dns-1", Container: "dns", Image: "example.test/dns:1",
		ID: "sys/dns-1/dns", Started: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	o := stubOrchestrator{
		Orchestrator: &orchestratortest.Fake{
			Own:             []model.Running{rc, sysRC},
			ContainerLogged: map[string]string{rc.ID: "ready\n", sysRC.ID: "serving dns\n"},
		},
		envs:  []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
		apps:  []model.AppState{{Project: "acme", Environment: "prod", Name: "shop", Ready: 1, Want: 1, Images: []string{"example.test/web:1"}}},
		nodes: []model.NodeState{{Name: "node1", ControlPlane: true, Ready: "yes", Version: "v1.37.2+k3s1", Architecture: "amd64", MemoryMiB: 1974, Address: "10.0.0.2"}},
	}
	c := console.New(o)
	session := newSession(t, c)

	res, body := send(t, c, http.MethodGet, "/console/", session, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("/console/: status %d", res.StatusCode)
	}
	nodesHref := extractHref(t, body, "Nodes")
	res, nodesBody := send(t, c, http.MethodGet, nodesHref, session, nil)
	if res.StatusCode != http.StatusOK || !strings.Contains(nodesBody, ">node1<") {
		t.Fatalf("%s: status %d:\n%s", nodesHref, res.StatusCode, nodesBody)
	}
	sysHref := extractHref(t, nodesBody, "System")
	res, sysBody := send(t, c, http.MethodGet, sysHref, session, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("%s: status %d:\n%s", sysHref, res.StatusCode, sysBody)
	}
	sysContainerHref := extractHref(t, sysBody, "dns")
	res, sysContainerBody := send(t, c, http.MethodGet, sysContainerHref, session, nil)
	if res.StatusCode != http.StatusOK || !strings.Contains(sysContainerBody, "serving dns\n</pre>") {
		t.Fatalf("%s: status %d:\n%s", sysContainerHref, res.StatusCode, sysContainerBody)
	}
	_, sysBC, _ := strings.Cut(sysContainerBody, `aria-label="Breadcrumb"`)
	sysBC, _, _ = strings.Cut(sysBC, `</nav>`)
	if back := extractHref(t, sysBC, "System"); back != "/console/system" {
		t.Errorf("system container breadcrumb = %q, want /console/system", back)
	} else if res, _ = send(t, c, http.MethodGet, back, session, nil); res.StatusCode != http.StatusOK {
		t.Errorf("breadcrumb System -> %s: status %d, want 200", back, res.StatusCode)
	}

	projHref := extractHref(t, body, "acme")
	res, body = send(t, c, http.MethodGet, projHref, session, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("%s: status %d", projHref, res.StatusCode)
	}
	envHref := extractHref(t, body, "prod")
	res, body = send(t, c, http.MethodGet, envHref, session, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("%s: status %d", envHref, res.StatusCode)
	}
	appLink := extractHref(t, body, "shop")
	res, body = send(t, c, http.MethodGet, appLink, session, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("%s: status %d", appLink, res.StatusCode)
	}
	cHref := extractHref(t, body, "web")
	res, body = send(t, c, http.MethodGet, cHref, session, nil)
	if res.StatusCode != http.StatusOK || !strings.Contains(body, "ready\n</pre>") {
		t.Fatalf("%s: status %d:\n%s", cHref, res.StatusCode, body)
	}
	_, bc, _ := strings.Cut(body, `aria-label="Breadcrumb"`)
	bc, _, _ = strings.Cut(bc, `</nav>`)
	for _, label := range []string{"shop", "prod", "acme", "Projects"} {
		back := extractHref(t, bc, label)
		res, _ = send(t, c, http.MethodGet, back, session, nil)
		if res.StatusCode != http.StatusOK {
			t.Errorf("breadcrumb %q -> %s: status %d, want 200", label, back, res.StatusCode)
		}
	}
}

func TestWithoutASessionTheContainerPageRedirectsToTheLoginPage(t *testing.T) {
	counted := &countingReads{Orchestrator: cluster}
	c := console.New(counted)
	for name, session := range map[string]*http.Cookie{
		"no cookie":      nil,
		"an unknown one": {Name: "__Secure-console", Value: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
	} {
		res, body := send(t, c, http.MethodGet, "/console/container?id=acme%2Fprod%2Fshop%2Fweb-1%2Fweb", session, nil)
		if res.StatusCode != http.StatusSeeOther || res.Header.Get("Location") != "/console/login" {
			t.Errorf("%s: status %d to %q, want 303 to /console/login", name, res.StatusCode, res.Header.Get("Location"))
		}
		if strings.Contains(body, "web-1") {
			t.Errorf("%s: the answer shows the container:\n%s", name, body)
		}
	}
	if reads := counted.reads.Load(); reads != 0 {
		t.Errorf("the cluster was read %d times without a session", reads)
	}
}

func TestOnlyGetIsAllowedOnTheContainerPage(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		rec := httptest.NewRecorder()
		console.New(cluster).ServeHTTP(rec, httptest.NewRequest(method, "/console/container?id=acme%2Fprod%2Fshop%2Fweb-1%2Fweb", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /console/container: status %d, want 405", method, rec.Code)
		}
	}
}
