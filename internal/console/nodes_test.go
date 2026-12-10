package console_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func nodesPage(t *testing.T, o orchestrator.Reader) (*http.Response, string) {
	t.Helper()
	c := console.New(o)
	return send(t, c, http.MethodGet, "/console/nodes", newSession(t, c), nil)
}

func TestNodesViewShowsNodesTableDrawerAndNeverCallsApps(t *testing.T) {
	o := &countingReads{
		Reader: stubReader{
			envs: []model.EnvironmentRef{
				{Project: "shop", Name: "prod"},
				{Project: "blog", Name: "prod"},
			},
			nodes: []model.NodeState{
				{Name: "node4", ControlPlane: false, Readiness: model.NodeReadinessUnknown, Version: "v1.37.2+k3s1", Architecture: "arm64", MemoryMiB: 4096, Address: "10.0.0.5"},
				{Name: "node2", ControlPlane: false, Readiness: model.NodeReady, Cordoned: true, Version: "v1.37.2+k3s1", Architecture: "amd64", MemoryMiB: 1974, Address: "10.0.0.3"},
				{Name: "node1", ControlPlane: true, Readiness: model.NodeReady, Version: "v1.37.2+k3s1", Architecture: "amd64", MemoryMiB: 1974, Address: "10.0.0.2"},
				{Name: "node3", ControlPlane: false, Readiness: model.NodeNotReady, Version: "v1.37.2+k3s1", Architecture: "amd64", MemoryMiB: 3948, Address: "10.0.0.4"},
			},
		},
	}

	res, body := nodesPage(t, o)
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
		t.Errorf("nodes page called Apps %d times, want 0", o.appsReads.Load())
	}
	if o.runningReads.Load() != 0 {
		t.Errorf("nodes page called Running %d times, want 0", o.runningReads.Load())
	}
	if o.envsReads.Load() != 1 || o.nodesReads.Load() != 1 || o.reads.Load() != 2 {
		t.Errorf("reads = (total=%d, envs=%d, nodes=%d), want (2, 1, 1)", o.reads.Load(), o.envsReads.Load(), o.nodesReads.Load())
	}

	for _, want := range []string{
		`<title>Nodes — Console</title>`,
		`<span class="truncate">Nodes</span>`,
		`<nav id="console-nav" popover aria-label="Console navigation"`,
		`<li><a href="/console/">Projects</a></li>`,
		`<li><a href="/console/nodes" aria-current="page">Nodes</a></li>`,
		`<li><a href="/console/system">System</a></li>`,
		`<li><details><summary>blog</summary><ul>`,
		`<li><details><summary>shop</summary><ul>`,
		`<h1 class="text-2xl font-bold mb-4">Nodes</h1>`,
		`<tr><th>Node</th><th>Role</th><th>Ready</th><th>k3s</th><th>Arch</th><th>Memory</th><th>Private address</th></tr>`,
		`<td class="font-medium">node1</td><td>control plane</td><td><span class="badge badge-success badge-soft badge-sm whitespace-nowrap">✓ yes</span></td><td>v1.37.2&#43;k3s1</td><td>amd64</td><td>1974 MiB</td><td>10.0.0.2</td>`,
		`<td class="font-medium">node2</td><td>node</td><td><span class="badge badge-warning badge-soft badge-sm whitespace-nowrap">! yes, cordoned</span></td><td>v1.37.2&#43;k3s1</td><td>amd64</td><td>1974 MiB</td><td>10.0.0.3</td>`,
		`<td class="font-medium">node3</td><td>node</td><td><span class="badge badge-error badge-soft badge-sm whitespace-nowrap">✗ no</span></td><td>v1.37.2&#43;k3s1</td><td>amd64</td><td>3948 MiB</td><td>10.0.0.4</td>`,
		`<td class="font-medium">node4</td><td>node</td><td><span class="badge badge-error badge-soft badge-sm whitespace-nowrap">✗ ?</span></td><td>v1.37.2&#43;k3s1</td><td>arm64</td><td>4096 MiB</td><td>10.0.0.5</td>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("nodes page lacks %s:\n%s", want, body)
		}
	}
	n1 := strings.Index(body, ">node1<")
	n2 := strings.Index(body, ">node2<")
	n3 := strings.Index(body, ">node3<")
	n4 := strings.Index(body, ">node4<")
	if n1 < 0 || !(n1 < n2 && n2 < n3 && n3 < n4) {
		t.Errorf("nodes not sorted deterministically (%d, %d, %d, %d):\n%s", n1, n2, n3, n4, body)
	}
	if strings.Count(body, `aria-current="page"`) != 1 {
		t.Errorf("expected exactly one aria-current:\n%s", body)
	}
	for _, forbid := range []string{"<details open>", `aria-label="Breadcrumb"`, "<script", "style=", "onclick="} {
		if strings.Contains(body, forbid) {
			t.Errorf("nodes page unexpectedly contains %s:\n%s", forbid, body)
		}
	}
	golden(t, "nodes.golden.html", body)
}

func TestNodesViewEmptyAndEdgeReadyStatesAndEscaping(t *testing.T) {
	t.Run("empty nodes shows muted note and omits table", func(t *testing.T) {
		res, body := nodesPage(t, stubReader{nodes: []model.NodeState{}})
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		if !strings.Contains(body, `<p class="text-base-content/70">No nodes.</p>`) {
			t.Errorf("empty nodes page lacks empty message:\n%s", body)
		}
		if strings.Contains(body, "<table") || strings.Contains(body, "Projects &amp; environments") {
			t.Errorf("empty nodes page unexpectedly rendered table or quick-jump:\n%s", body)
		}
	})

	t.Run("empty optional fields, trimming, tie-break sorting, ready edge states, and HTML escaping", func(t *testing.T) {
		o := stubReader{
			nodes: []model.NodeState{
				{Name: "a-blank", Readiness: model.NodeReadinessUnknown, Version: "   ", Architecture: "\t", Address: "  "},
				{Name: "b-padded", Readiness: model.NodeReady, Version: " v1.37.2 ", Architecture: " amd64 ", MemoryMiB: 512, Address: " 10.0.0.9 "},
				{Name: "c-ready-cordoned", Readiness: model.NodeReady, Cordoned: true},
				{Name: "c-no-cordoned", Readiness: model.NodeNotReady, Cordoned: true},
				{Name: "d-unknown-cordoned", Readiness: model.NodeReadinessUnknown, Cordoned: true},
				{Name: "e-invalid-readiness", Readiness: model.NodeReadiness(99)},
				{Name: "e-invalid-cordoned", Readiness: model.NodeReadiness(99), Cordoned: true},
				{Name: "dup", Readiness: model.NodeReady, Address: "10.0.0.20"},
				{Name: "dup", Readiness: model.NodeReady, Address: "10.0.0.10"},
				{Name: `<script>n()</script>`, Readiness: model.NodeNotReady, Version: `<v>`, Architecture: `<a>`, MemoryMiB: -1, Address: `<ip>`},
			},
		}
		res, body := nodesPage(t, o)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		for _, want := range []string{
			`<td class="font-medium">a-blank</td><td>node</td><td><span class="badge badge-error badge-soft badge-sm whitespace-nowrap">✗ ?</span></td><td><span class="text-base-content/70">—</span></td><td><span class="text-base-content/70">—</span></td><td><span class="text-base-content/70">—</span></td><td><span class="text-base-content/70">—</span></td>`,
			`<td class="font-medium">b-padded</td><td>node</td><td><span class="badge badge-success badge-soft badge-sm whitespace-nowrap">✓ yes</span></td><td>v1.37.2</td><td>amd64</td><td>512 MiB</td><td>10.0.0.9</td>`,
			`<td class="font-medium">c-ready-cordoned</td><td>node</td><td><span class="badge badge-warning badge-soft badge-sm whitespace-nowrap">! yes, cordoned</span></td>`,
			`<td class="font-medium">c-no-cordoned</td><td>node</td><td><span class="badge badge-error badge-soft badge-sm whitespace-nowrap">✗ no, cordoned</span></td>`,
			`<td class="font-medium">d-unknown-cordoned</td><td>node</td><td><span class="badge badge-error badge-soft badge-sm whitespace-nowrap">✗ ?, cordoned</span></td>`,
			`<td class="font-medium">e-invalid-readiness</td><td>node</td><td><span class="badge badge-error badge-soft badge-sm whitespace-nowrap">✗ ?</span></td>`,
			`<td class="font-medium">e-invalid-cordoned</td><td>node</td><td><span class="badge badge-error badge-soft badge-sm whitespace-nowrap">✗ ?, cordoned</span></td>`,
			`&lt;script&gt;n()&lt;/script&gt;`,
			`&lt;v&gt;`,
			`&lt;a&gt;`,
			`&lt;ip&gt;`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("nodes edge page lacks %s:\n%s", want, body)
			}
		}
		a10 := strings.Index(body, "<td>10.0.0.10</td>")
		a20 := strings.Index(body, "<td>10.0.0.20</td>")
		if a10 < 0 || a20 < 0 || a10 >= a20 {
			t.Errorf("same-name nodes not tie-broken by address (10=%d, 20=%d):\n%s", a10, a20, body)
		}
		if strings.Contains(body, "<script") || strings.Contains(body, "-1 MiB") {
			t.Errorf("nodes edge page leaked unescaped HTML or negative memory:\n%s", body)
		}
	})
}

func TestNodesViewDrawerDegradationAndClusterErrors(t *testing.T) {
	t.Run("environments failure degrades drawer while still rendering nodes and discarding partial envs", func(t *testing.T) {
		written := recordOutput(t)
		o := partialEnvsErr{
			Reader: stubReader{
				nodes: []model.NodeState{{Name: "cp-1", ControlPlane: true, Readiness: model.NodeReady, Version: "v1.37.2+k3s1", Architecture: "amd64", MemoryMiB: 2048, Address: "10.0.0.2"}},
			},
			partial: []model.EnvironmentRef{{Project: "leaked", Name: "prod"}},
			err:     errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := nodesPage(t, o)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
		}
		for _, want := range []string{
			`<span class="truncate">Nodes</span>`,
			`<li><a href="/console/nodes" aria-current="page">Nodes</a></li>`,
			`<td class="font-medium">cp-1</td>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("degraded nodes page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, "Projects &amp; environments") || strings.Contains(body, "leaked") || strings.Contains(body, "10.43.0.1") {
			t.Errorf("degraded nodes page has quick-jump or leaked error:\n%s", body)
		}
		if !strings.Contains(written(), "reading environments for navigation") {
			t.Errorf("Environments error was not logged:\n%s", written())
		}
	})

	t.Run("nodes failure returns 502 with populated drawer when environments succeeded", func(t *testing.T) {
		written := recordOutput(t)
		o := stubReader{
			envs:     []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
			nodesErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := nodesPage(t, o)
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
				t.Errorf("502 nodes page lacks %s:\n%s", want, body)
			}
		}
		if strings.Contains(body, "10.43.0.1") || strings.Contains(body, "No nodes.") {
			t.Errorf("502 nodes page leaked internal error or empty note:\n%s", body)
		}
		if !strings.Contains(written(), "reading the cluster") {
			t.Errorf("Nodes error was not logged:\n%s", written())
		}
	})

	t.Run("nodes failure returns 502 with degraded drawer when environments also failed", func(t *testing.T) {
		o := stubReader{
			envsErr:  errors.New("dial tcp 10.43.0.1:443: connection refused"),
			nodesErr: errors.New("dial tcp 10.43.0.1:443: connection refused"),
		}
		res, body := nodesPage(t, o)
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", res.StatusCode)
		}
		if !strings.Contains(body, "The cluster can&#39;t be read.") || strings.Contains(body, "Projects &amp; environments") || strings.Contains(body, "10.43.0.1") {
			t.Errorf("unexpected 502 nodes page:\n%s", body)
		}
	})
}

type stalledNodes struct {
	orchestrator.Reader
	started chan struct{}
}

func (s stalledNodes) Nodes(ctx context.Context) ([]model.NodeState, error) {
	if s.started != nil {
		close(s.started)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestNodesViewStopsWaitingOnStalledCluster(t *testing.T) {
	t.Run("during Environments short-circuits Nodes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			counted := &countingReads{Reader: stubReader{nodes: []model.NodeState{{Name: "n1", Readiness: model.NodeReady}}}}
			start := time.Now()
			res, body := nodesPage(t, stalledEnvs{Reader: counted})
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d:\n%s", res.StatusCode, body)
			}
			if waited := time.Since(start); waited < 19*time.Second || waited > 21*time.Second {
				t.Errorf("waited %s, want ~20s", waited)
			}
			if got := counted.nodesReads.Load(); got != 0 {
				t.Errorf("Nodes called %d times after Environments timeout, want 0", got)
			}
		})
	})

	t.Run("during Nodes shares single 20s deadline with Environments", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := slowEnvs{
				Reader: stalledNodes{Reader: cluster},
				delay:        12 * time.Second,
			}
			start := time.Now()
			res, body := nodesPage(t, o)
			if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "The cluster can&#39;t be read.") {
				t.Errorf("status %d:\n%s", res.StatusCode, body)
			}
			if waited := time.Since(start); waited < 19*time.Second || waited > 21*time.Second {
				t.Errorf("waited %s, want shared 20s budget", waited)
			}
		})
	})
}

type slowEnvs struct {
	orchestrator.Reader
	delay time.Duration
}

func (s slowEnvs) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	select {
	case <-time.After(s.delay):
		return []model.EnvironmentRef{{Project: "acme", Name: "prod"}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestConcurrentNodesAndSystemViewsWithLogout(t *testing.T) {
	sharedNodes := []model.NodeState{
		{Name: "node2", ControlPlane: false, Readiness: model.NodeReady, Cordoned: true, Version: "v1.37.2+k3s1", Architecture: "amd64", MemoryMiB: 1974, Address: "10.0.0.3"},
		{Name: "node1", ControlPlane: true, Readiness: model.NodeReady, Version: "v1.37.2+k3s1", Architecture: "amd64", MemoryMiB: 1974, Address: "10.0.0.2"},
	}
	o := stubReader{
		Reader: cluster,
		nodes:        sharedNodes,
	}
	c := console.New(o)
	session := newSession(t, c)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for _, path := range []string{"/console/nodes", "/console/system"} {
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
	if sharedNodes[0].Name != "node2" || sharedNodes[1].Name != "node1" {
		t.Errorf("buildNodes mutated caller's shared slice: %+v", sharedNodes)
	}
}

func TestNodesViewDoesNotLogErrorWhenClientCancels(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(started chan struct{}) orchestrator.Reader
	}{
		{"during Environments", func(started chan struct{}) orchestrator.Reader {
			return stalledEnvs{Reader: cluster, started: started}
		}},
		{"during Nodes", func(started chan struct{}) orchestrator.Reader {
			return stalledNodes{Reader: cluster, started: started}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			assertClientCancelSilent(t, "/console/nodes", tc.build(started), started)
		})
	}
}

func TestWithoutASessionNodesRedirectsAndDoesNotReadCluster(t *testing.T) {
	counted := &countingReads{
		Reader: stubReader{
			envs:  []model.EnvironmentRef{{Project: "acme", Name: "prod"}},
			nodes: []model.NodeState{{Name: "node1", ControlPlane: true, Readiness: model.NodeReady}},
		},
	}
	c := console.New(counted)
	for name, session := range map[string]*http.Cookie{
		"no cookie":      nil,
		"an unknown one": {Name: "__Secure-console", Value: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
		"an empty one":   {Name: "__Secure-console", Value: ""},
	} {
		res, body := send(t, c, http.MethodGet, "/console/nodes", session, nil)
		if res.StatusCode != http.StatusSeeOther || res.Header.Get("Location") != "/console/login" {
			t.Errorf("%s: status %d to %q, want 303 to /console/login", name, res.StatusCode, res.Header.Get("Location"))
		}
		if strings.Contains(body, "node1") {
			t.Errorf("%s: leaked node data:\n%s", name, body)
		}
	}
	if reads := counted.reads.Load(); reads != 0 {
		t.Errorf("the cluster was read %d times without a session", reads)
	}
}

func TestOnlyGetIsAllowedOnNodesPage(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		rec := httptest.NewRecorder()
		console.New(cluster).ServeHTTP(rec, httptest.NewRequest(method, "/console/nodes", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /console/nodes: status %d, want 405", method, rec.Code)
		}
	}
}
