package console

import (
	"bytes"
	"net/url"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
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

func FuzzProjectAndHostEncoding(f *testing.F) {
	for _, seed := range [][4]string{
		{"shop", "prod", "web", "shop.example.com"},
		{"<i>p</i>", "<s>e</s>", "<b>app</b>", `evil.test" onclick="alert(1)`},
		{"a/b", "c?d#e", "f%20g", "good.example.com@evil.test"},
		{"", "prod", "web", "*.example.com"},
		{"shop", "", "web", "https://evil.test/path"},
		{"shop", "prod", "", "//evil.test"},
		{"shop", "prod", "api", "   "},
	} {
		f.Add(seed[0], seed[1], seed[2], seed[3])
	}
	f.Fuzz(func(t *testing.T, proj, env, app, host string) {
		envs := []model.EnvironmentRef{{Project: proj, Name: env}}
		apps := []model.AppState{{Project: proj, Environment: env, Name: app, Ready: 1, Want: 1, Hosts: []string{host}}}
		projects, refs := groupProjects(envs, apps)
		drawer := buildDrawer(refs, proj, env)
		var buf bytes.Buffer
		err := templates.ExecuteTemplate(&buf, "projects.html", projectsPage{
			shell:    shell{Title: "Projects", Section: sectionProjects, Drawer: drawer},
			Projects: projects,
		})
		if err != nil {
			t.Fatalf("rendering projects.html: %v", err)
		}
		html := buf.String()
		if strings.Contains(html, "<script") {
			t.Errorf("unescaped script tag in rendered HTML:\n%s", html)
		}
		for rest := html; ; {
			_, after, ok := strings.Cut(rest, `href="https://`)
			if !ok {
				break
			}
			target, next, _ := strings.Cut(after, `"`)
			if err := orchestrator.CheckHost(target); err != nil {
				t.Errorf("rendered non-hostname https link %q: %v", target, err)
			}
			rest = next
		}
		if proj != "" && env != "" {
			seg := strings.TrimPrefix(projectHref(proj), "/console/projects/")
			if decoded, err := url.PathUnescape(seg); err != nil || decoded != proj {
				t.Errorf("projectHref(%q) -> %q decoded to %q (%v)", proj, seg, decoded, err)
			}
		}
	})
}
