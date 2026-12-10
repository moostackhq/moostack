package console

import (
	"bytes"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/model"
)

func TestShellNavigationLabelsActiveStatesAndDrawerRendering(t *testing.T) {
	envs := []model.EnvironmentRef{
		{Project: "shop", Name: "prod"},
		{Project: "", Name: "ignored"},
		{Project: "ignored", Name: ""},
		{Project: "blog", Name: "prod"},
		{Project: "shop", Name: "preview"},
		{Project: "shop", Name: "preview"},
	}

	cases := []struct {
		name        string
		s           shell
		wantLabel   string
		wantProj    bool
		wantNodes   bool
		wantSys     bool
		wantCurrent int
		wantHTML    []string
	}{
		{
			name:        "projects overview",
			s:           shell{Section: sectionProjects, Drawer: buildDrawer(envs, "", "")},
			wantLabel:   "Projects",
			wantProj:    true,
			wantCurrent: 1,
			wantHTML:    []string{`<li><a href="/console/" aria-current="page">Projects</a></li>`, `<li><details><summary>blog</summary>`, `<li><details><summary>shop</summary>`},
		},
		{
			name:        "single project",
			s:           shell{Section: sectionProjects, ActiveProject: "shop", Drawer: buildDrawer(envs, "shop", "")},
			wantLabel:   "shop",
			wantCurrent: 0,
			wantHTML:    []string{`<li><a href="/console/">Projects</a></li>`, `<li><details open><summary>shop</summary>`, `<li><details><summary>blog</summary>`},
		},
		{
			name:        "environment",
			s:           shell{Section: sectionProjects, ActiveProject: "shop", ActiveEnvironment: "prod", Drawer: buildDrawer(envs, "shop", "prod")},
			wantLabel:   "shop / prod",
			wantCurrent: 1,
			wantHTML:    []string{`<span class="truncate">shop / prod</span>`, `<li><details open><summary>shop</summary>`, `<li><a href="/console/projects/shop/prod" aria-current="page">prod</a></li>`, `<li><a href="/console/projects/blog/prod">prod</a></li>`},
		},
		{
			name:        "nodes",
			s:           shell{Section: sectionNodes, Drawer: buildDrawer(envs, "", "")},
			wantLabel:   "Nodes",
			wantNodes:   true,
			wantCurrent: 1,
			wantHTML:    []string{`<span class="truncate">Nodes</span>`, `<li><a href="/console/nodes" aria-current="page">Nodes</a></li>`},
		},
		{
			name:        "system",
			s:           shell{Section: sectionSystem, Drawer: buildDrawer(envs, "", "")},
			wantLabel:   "System",
			wantSys:     true,
			wantCurrent: 1,
			wantHTML:    []string{`<span class="truncate">System</span>`, `<li><a href="/console/system" aria-current="page">System</a></li>`},
		},
		{
			name:        "error menu",
			s:           shell{Section: sectionNone},
			wantLabel:   "Menu",
			wantCurrent: 0,
			wantHTML:    []string{`<span class="truncate">Menu</span>`},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.s.MenuLabel(); got != tc.wantLabel {
				t.Errorf("MenuLabel() = %q, want %q", got, tc.wantLabel)
			}
			if tc.s.ProjectsActive() != tc.wantProj || tc.s.NodesActive() != tc.wantNodes || tc.s.SystemActive() != tc.wantSys {
				t.Errorf("active flags = (%v, %v, %v), want (%v, %v, %v)", tc.s.ProjectsActive(), tc.s.NodesActive(), tc.s.SystemActive(), tc.wantProj, tc.wantNodes, tc.wantSys)
			}
			var buf bytes.Buffer
			if err := templates.ExecuteTemplate(&buf, "shell-top", tc.s); err != nil {
				t.Fatal(err)
			}
			html := buf.String()
			if got := strings.Count(html, `aria-current="page"`); got != tc.wantCurrent {
				t.Errorf("aria-current count = %d, want %d:\n%s", got, tc.wantCurrent, html)
			}
			for _, want := range tc.wantHTML {
				if !strings.Contains(html, want) {
					t.Errorf("shell-top lacks %s:\n%s", want, html)
				}
			}
			if tc.s.Drawer != nil {
				if strings.Count(html, "<summary>shop</summary>") != 1 {
					t.Errorf("shop group duplicated or split:\n%s", html)
				}
				if strings.Count(html, ">preview</a>") != 1 {
					t.Errorf("preview link duplicated:\n%s", html)
				}
				if strings.Contains(html, "ignored") {
					t.Errorf("empty-field environment leaked into drawer:\n%s", html)
				}
				if strings.Index(html, "<summary>blog</summary>") > strings.Index(html, "<summary>shop</summary>") {
					t.Errorf("drawer projects out of order:\n%s", html)
				}
			}
		})
	}
}

func TestBuildHostsValidatesLinkableHostnames(t *testing.T) {
	got := buildHosts([]string{
		"",
		"   ",
		"blog.example.com",
		"  api-1.shop.example.com  ",
		"*.example.com",
		"good.example.com@evil.test",
		"evil.test/login?next=1#frag",
		"//evil.test",
		"https://already.example.com",
		`evil.test" onclick="alert(1)`,
	})
	want := []hostView{
		{Host: "blog.example.com", Linkable: true},
		{Host: "api-1.shop.example.com", Linkable: true},
		{Host: "*.example.com", Linkable: false},
		{Host: "good.example.com@evil.test", Linkable: false},
		{Host: "evil.test/login?next=1#frag", Linkable: false},
		{Host: "//evil.test", Linkable: false},
		{Host: "https://already.example.com", Linkable: false},
		{Host: `evil.test" onclick="alert(1)`, Linkable: false},
	}
	if len(got) != len(want) {
		t.Fatalf("buildHosts len = %d (%+v), want %d (%+v)", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("buildHosts[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestShortImageAndUniqueShortImages(t *testing.T) {
	for image, want := range map[string]string{
		"valkey/valkey:8":                                              "valkey/valkey:8",
		"example.test/app@nodigestcolon":                               "example.test/app@nodigestcolon",
		"example.test/app@sha256:0123456789a":                          "example.test/app@sha256:0123456789a",
		"example.test/app@sha256:0123456789ab":                         "example.test/app@sha256:0123456789ab",
		"example.test/app@sha256:0123456789abc":                        "example.test/app@sha256:0123456789ab",
		"example.test/app:v1@sha256:0661d8f5d56599a9d355618bc035ff3ff": "example.test/app:v1@sha256:0661d8f5d565",
		"example.test/app@sha256:a🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥":                        "example.test/app@sha256:a🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥",
	} {
		got := model.ShortImage(image)
		if got != want {
			t.Errorf("model.ShortImage(%q) = %q, want %q", image, got, want)
		}
		if !utf8.ValidString(got) {
			t.Errorf("model.ShortImage(%q) produced invalid UTF-8: %q", image, got)
		}
	}

	got := uniqueShortImages([]string{
		"",
		"   ",
		"\t\n",
		"  valkey/valkey:8  ",
		"moostack.local/shop/web@sha256:0661d8f5d565aaaaaaaa",
		"moostack.local/shop/web@sha256:0661d8f5d565bbbbbbbb",
		"valkey/valkey:8",
	})
	want := []string{"valkey/valkey:8", "moostack.local/shop/web@sha256:0661d8f5d565"}
	if !slices.Equal(got, want) {
		t.Errorf("uniqueShortImages = %q, want %q", got, want)
	}
	if empty := uniqueShortImages([]string{"", "   "}); len(empty) != 0 {
		t.Errorf("uniqueShortImages(blank) = %q, want empty", empty)
	}
}

func TestContainerAndProjectHrefRoundTrips(t *testing.T) {
	for _, id := range []string{
		"",
		"acme/prod/shop/web-1/web",
		"sys/pod+1/web&x=1#frag",
		"a b/c%20d/e=f",
		`"><script>id()</script>`,
	} {
		raw := containerHref(id)
		parsed, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", raw, err)
		}
		if parsed.Path != "/console/container" {
			t.Errorf("containerHref(%q) path = %q", id, parsed.Path)
		}
		if got := parsed.Query().Get("id"); got != id || len(parsed.Query()) != 1 {
			t.Errorf("containerHref(%q) -> %q parsed query %v", id, raw, parsed.Query())
		}
	}
	for _, parts := range [][3]string{
		{"shop", "prod", "web"},
		{"a/b", "c?d#e", "f%20g"},
		{"<i>p</i>", "<s>e</s>", "<b>a</b>"},
	} {
		envSegs := strings.Split(strings.TrimPrefix(environmentHref(parts[0], parts[1]), "/console/projects/"), "/")
		if len(envSegs) != 2 {
			t.Fatalf("environmentHref(%q, %q) segments = %q", parts[0], parts[1], envSegs)
		}
		for i, seg := range envSegs {
			if decoded, err := url.PathUnescape(seg); err != nil || decoded != parts[i] {
				t.Errorf("environmentHref segment %d = %q decoded to %q (%v), want %q", i, seg, decoded, err, parts[i])
			}
		}
		appSegs := strings.Split(strings.TrimPrefix(appHref(parts[0], parts[1], parts[2]), "/console/projects/"), "/")
		if len(appSegs) != 3 {
			t.Fatalf("appHref(%q, %q, %q) segments = %q", parts[0], parts[1], parts[2], appSegs)
		}
		for i, seg := range appSegs {
			if decoded, err := url.PathUnescape(seg); err != nil || decoded != parts[i] {
				t.Errorf("appHref segment %d = %q decoded to %q (%v), want %q", i, seg, decoded, err, parts[i])
			}
		}
	}
}

func TestContainerShellOwnershipPartitions(t *testing.T) {
	envs := []model.EnvironmentRef{{Project: "acme", Name: "prod"}}
	for _, tc := range []struct {
		name    string
		running model.Running
		wantSec navSection
		wantBC  []breadcrumb
	}{
		{
			name:    "full ownership",
			running: model.Running{Project: "acme", Environment: "prod", App: "shop", Container: "web"},
			wantSec: sectionProjects,
			wantBC: []breadcrumb{
				{Label: "Projects", Href: "/console/"},
				{Label: "acme", Href: "/console/projects/acme"},
				{Label: "prod", Href: "/console/projects/acme/prod"},
				{Label: "shop", Href: "/console/projects/acme/prod/shop"},
				{Label: "web"},
			},
		},
		{
			name:    "system container",
			running: model.Running{Container: "dns"},
			wantSec: sectionSystem,
			wantBC:  []breadcrumb{{Label: "System", Href: "/console/system"}, {Label: "dns"}},
		},
		{
			name:    "missing app",
			running: model.Running{Project: "acme", Environment: "prod", Container: "c"},
			wantSec: sectionSystem,
			wantBC:  []breadcrumb{{Label: "System", Href: "/console/system"}, {Label: "c"}},
		},
		{
			name:    "missing environment",
			running: model.Running{Project: "acme", App: "shop", Container: "c"},
			wantSec: sectionSystem,
			wantBC:  []breadcrumb{{Label: "System", Href: "/console/system"}, {Label: "c"}},
		},
		{
			name:    "missing project",
			running: model.Running{Environment: "prod", App: "shop", Container: "c"},
			wantSec: sectionSystem,
			wantBC:  []breadcrumb{{Label: "System", Href: "/console/system"}, {Label: "c"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := containerShell(envs, tc.running)
			if got.Section != tc.wantSec {
				t.Errorf("Section = %q, want %q", got.Section, tc.wantSec)
			}
			if !slices.Equal(got.Breadcrumbs, tc.wantBC) {
				t.Errorf("Breadcrumbs = %+v, want %+v", got.Breadcrumbs, tc.wantBC)
			}
		})
	}
}

func FuzzProjectAndHostEncoding(f *testing.F) {
	for _, seed := range [][6]string{
		{"shop", "prod", "web", "shop.example.com", "moostack.local/shop/web@sha256:0661d8f5d56599a9d355", "shop/prod/web/web-1/web"},
		{"<i>p</i>", "<s>e</s>", "<b>app</b>", `evil.test" onclick="alert(1)`, `<script>img()</script>`, `"><script>id()</script>`},
		{"a/b", "c?d#e", "f%20g", "good.example.com@evil.test", "example.test/a@sha256:a🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥", "ns/pod+1/web&x=1#f"},
		{"", "prod", "web", "*.example.com", "", ""},
		{"shop", "", "web", "https://evil.test/path", "   ", "sys/dns-1/dns"},
		{"shop", "prod", "", "//evil.test", "example.test/a@nodigest", "a b"},
		{"shop", "prod", "api", "   ", "valkey/valkey:8", "id"},
	} {
		f.Add(seed[0], seed[1], seed[2], seed[3], seed[4], seed[5])
	}
	f.Fuzz(func(t *testing.T, proj, env, app, host, image, cid string) {
		if !utf8.ValidString(proj) || !utf8.ValidString(env) || !utf8.ValidString(app) || !utf8.ValidString(host) || !utf8.ValidString(image) || !utf8.ValidString(cid) {
			t.Skip()
		}
		envs := []model.EnvironmentRef{{Project: proj, Name: env}}
		apps := []model.AppState{{Project: proj, Environment: env, Name: app, Ready: 1, Want: 1, Hosts: []string{host}, Images: []string{image}}}
		projects, refs := groupProjects(envs, apps)
		drawer := buildDrawer(refs, proj, env)

		checkHTML := func(name string, data any) {
			t.Helper()
			var buf bytes.Buffer
			if err := templates.ExecuteTemplate(&buf, name, data); err != nil {
				t.Fatalf("rendering %s: %v", name, err)
			}
			html := buf.String()
			if !utf8.ValidString(html) {
				t.Errorf("%s rendered invalid UTF-8", name)
			}
			if strings.Contains(html, "<script") {
				t.Errorf("%s contains unescaped script tag:\n%s", name, html)
			}
			for rest := html; ; {
				_, after, ok := strings.Cut(rest, `href="https://`)
				if !ok {
					break
				}
				target, next, _ := strings.Cut(after, `"`)
				if err := model.CheckHost(target); err != nil {
					t.Errorf("%s rendered non-hostname https link %q: %v", name, target, err)
				}
				rest = next
			}
		}

		checkHTML("projects.html", projectsPage{
			shell:    shell{Title: "Projects", Section: sectionProjects, Drawer: drawer},
			Projects: projects,
		})
		if len(projects) > 0 && len(projects[0].Environments) > 0 {
			ev := projects[0].Environments[0]
			checkHTML("environment.html", environmentPage{
				shell:       shell{Title: proj + " / " + env, Section: sectionProjects, ActiveProject: proj, ActiveEnvironment: env, Drawer: drawer},
				Project:     proj,
				Environment: ev,
			})
			if len(ev.Apps) > 0 {
				checkHTML("app.html", appPage{
					shell: shell{Title: app, Section: sectionProjects, ActiveProject: proj, ActiveEnvironment: env, Drawer: drawer},
					App:   ev.Apps[0],
					Containers: []runningContainerView{{
						Container: app,
						Href:      containerHref(cid),
						Instance:  cid,
						Image:     model.ShortImage(image),
						Started:   time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
					}},
				})
			}
		}
		rc := model.Running{
			Project: proj, Environment: env, App: app,
			ID: cid, Instance: cid, Container: app, Image: image,
			Started: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		}
		checkHTML("container.html", containerPage{
			shell:     containerShell(refs, rc),
			Container: rc,
			Logs:      image,
		})
		checkHTML("nodes.html", nodesPage{
			shell: shell{Title: "Nodes", Section: sectionNodes, Drawer: drawer},
			Nodes: buildNodes([]model.NodeState{{
				Name: proj, ControlPlane: true, Readiness: model.NodeReadiness(len(env) % 4), Cordoned: len(app)%2 == 1, Version: app, Architecture: host, MemoryMiB: len(cid), Address: image,
			}}),
		})
		checkHTML("system.html", systemPage{
			shell:      shell{Title: "System", Section: sectionSystem, Drawer: drawer},
			Containers: buildRunningContainers([]model.Running{{Container: app, Instance: host, Image: image, ID: cid, Started: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}),
		})

		if parsed, err := url.Parse(containerHref(cid)); err != nil || parsed.Query().Get("id") != cid {
			t.Errorf("containerHref(%q) round-trip failed: %v", cid, err)
		}
		if proj != "" && env != "" {
			seg := strings.TrimPrefix(projectHref(proj), "/console/projects/")
			if decoded, err := url.PathUnescape(seg); err != nil || decoded != proj {
				t.Errorf("projectHref(%q) -> %q decoded to %q (%v)", proj, seg, decoded, err)
			}
		}
	})
}
