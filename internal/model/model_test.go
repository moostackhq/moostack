package model_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"log/slog"
	"math"
	"math/big"
	"os"
	"path"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/model"
	"go.yaml.in/yaml/v3"
)

func TestEnvironmentRefFormatsAndCompares(t *testing.T) {
	ref := model.EnvironmentRef{Project: "shop", Name: "prod"}
	if got, want := ref.String(), "shop/prod"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
	got := []model.EnvironmentRef{
		{Project: "shop", Name: "staging"},
		{Project: "blog", Name: "prod"},
		{Project: "shop", Name: "prod"},
		{Project: "shop", Name: "preview"},
	}
	slices.SortFunc(got, model.EnvironmentRef.Compare)
	want := []model.EnvironmentRef{
		{Project: "blog", Name: "prod"},
		{Project: "shop", Name: "preview"},
		{Project: "shop", Name: "prod"},
		{Project: "shop", Name: "staging"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("sorted = %v, want %v", got, want)
	}
	if model.EnvironmentRef.Compare(ref, ref) != 0 {
		t.Errorf("Compare(%v, %v) != 0", ref, ref)
	}
}

func TestCheckHostTakesHostNamesUpTo253Characters(t *testing.T) {
	longest := strings.Repeat(strings.Repeat("a", 49)+".", 5) + "com"
	if len(longest) != 253 {
		t.Fatalf("the test's longest host has %d characters", len(longest))
	}
	for _, host := range []string{"console.c1.example.com", "a", "a-1.b", "1a.2b", strings.Repeat("a", 63) + ".example.com", longest} {
		if err := model.CheckHost(host); err != nil {
			t.Errorf("CheckHost(%q): %v", host, err)
		}
	}
	for name, host := range map[string]string{
		"254 characters":           "a" + longest,
		"a label of 64":            strings.Repeat("a", 64) + ".example.com",
		"empty":                    "",
		"capitals":                 "Console.example.com",
		"an underscore":            "con_sole.example.com",
		"a space":                  "console .example.com",
		"a label ending in hyphen": "console-.example.com",
		"a label starting with it": "-console.example.com",
		"an empty label":           "console..example.com",
		"a dot at its end":         "console.example.com.",
		"a wildcard":               "*.example.com",
		"a port":                   "console.example.com:443",
		"a path":                   "console.example.com/console",
		"a backtick":               "console.example.com`)",
		"a quote":                  "console.example.com\"",
		"a line break":             "console.example.com\n---",
		"a letter beyond ASCII":    "consol\u00e9.example.com",
	} {
		if err := model.CheckHost(host); err == nil || !strings.Contains(err.Error(), "isn't a host name") {
			t.Errorf("CheckHost of %s: %v, want a refusal", name, err)
		}
	}
	if err := model.CheckHost(strings.Repeat("\x1b[31m", 1<<17)); err == nil || len(err.Error()) > 1400 || strings.Contains(err.Error(), "\x1b") {
		t.Errorf("CheckHost of a megabyte of escapes: an error of %d bytes, want a short one without them", len(err.Error()))
	}
}

func FuzzCheckHost(f *testing.F) {
	for _, host := range []string{"console.c1.example.com", "a", "A", "a_b", "a..b", "-a", "a-", "a.b.", "a b", "a`b", "a\nb", ""} {
		f.Add(host)
	}
	f.Fuzz(func(t *testing.T, host string) {
		if model.CheckHost(host) != nil {
			return
		}
		if host == "" || len(host) > 253 {
			t.Fatalf("a host of %d characters is taken", len(host))
		}
		for _, label := range strings.Split(host, ".") {
			if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' || strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" {
				t.Fatalf("%q is taken with the label %q", host, label)
			}
		}
	})
}

func TestParseUserChecksFormatAndInt32Range(t *testing.T) {
	for _, tc := range []struct {
		in    string
		id    int64
		group *int64
	}{
		{"0", 0, nil},
		{"33", 33, nil},
		{"33:34", 33, new(int64(34))},
		{strconv.FormatInt(math.MaxInt32, 10), math.MaxInt32, nil},
		{"0:" + strconv.FormatInt(math.MaxInt32, 10), 0, new(int64(math.MaxInt32))},
	} {
		got, err := model.ParseUser(tc.in)
		if err != nil {
			t.Errorf("ParseUser(%q): %v", tc.in, err)
			continue
		}
		if got == nil || got.ID != tc.id || (got.Group == nil) != (tc.group == nil) || (tc.group != nil && *got.Group != *tc.group) {
			t.Errorf("ParseUser(%q) = %+v, want ID=%d Group=%v", tc.in, got, tc.id, tc.group)
		}
	}
	for _, bad := range []string{
		"", "www-data", "-1", "33:-1", "+1", "33:+1", "33:", ":33", "33:33:33", " 33", "33 ",
		"00", "033", "33:033", strings.Repeat("0", 1000) + "33",
		"2147483648", "33:2147483648", "4294967296", "33:4294967296",
		"9223372036854775807", "9223372036854775808", "33:9223372036854775808", "99999999999999999999", "0:99999999999999999999",
	} {
		if got, err := model.ParseUser(bad); err == nil {
			t.Errorf("ParseUser(%q) = %+v, want refusal", bad, got)
		}
	}
}

func FuzzParseUser(f *testing.F) {
	for _, s := range []string{"0", "33", "33:34", "0:0", "2147483647:2147483647", "2147483648", "9223372036854775808", "00", "033", "-1", "33:", ":33", "33:33:33", "root", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		u, err := model.ParseUser(s)
		if err != nil {
			if strings.ContainsFunc(err.Error(), unicode.IsControl) {
				t.Fatalf("ParseUser(%q) error holds a control character: %q", s, err)
			}
			return
		}
		if u == nil || u.ID < 0 || u.ID > math.MaxInt32 {
			t.Fatalf("ParseUser(%q) = %+v, out of range", s, u)
		}
		want := strconv.FormatInt(u.ID, 10)
		if u.Group != nil {
			if *u.Group < 0 || *u.Group > math.MaxInt32 {
				t.Fatalf("ParseUser(%q) group = %d, out of range", s, *u.Group)
			}
			want += ":" + strconv.FormatInt(*u.Group, 10)
		}
		if want != s {
			t.Fatalf("ParseUser(%q) round-trips to %q", s, want)
		}
	})
}

func TestCheckEnvNameChecksPOSIXIdentifierRules(t *testing.T) {
	for _, ok := range []string{"A", "a", "_", "_0", "A_9", "zZ_09"} {
		if err := model.CheckEnvName(ok); err != nil {
			t.Errorf("CheckEnvName(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{"", "0", "1FOO", "0A", "A-B", "A=B", "A.B", "A B", "A\n", "É", "a\x00b"} {
		if err := model.CheckEnvName(bad); err == nil {
			t.Errorf("CheckEnvName(%q) = nil, want refusal", bad)
		}
	}
}

func FuzzCheckEnvName(f *testing.F) {
	for _, s := range []string{"", "_", "_0", "A", "z", "0A", "1FOO", "A_9", "A-B", "A=B", "A\n", "É"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		err := model.CheckEnvName(s)
		valid := len(s) > 0 && ((s[0] >= 'A' && s[0] <= 'Z') || (s[0] >= 'a' && s[0] <= 'z') || s[0] == '_')
		for i := 1; valid && i < len(s); i++ {
			b := s[i]
			valid = (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
		}
		if (err == nil) != valid {
			t.Fatalf("CheckEnvName(%q) = %v, want valid=%t", s, err, valid)
		}
		if err != nil && strings.ContainsFunc(err.Error(), unicode.IsControl) {
			t.Fatalf("CheckEnvName(%q) error holds a control character: %q", s, err)
		}
	})
}

func TestCheckRoutePathAcceptsCleanPathsAndRefusesOthers(t *testing.T) {
	for _, ok := range []string{"/", "/api", "/api/v1", "/a-b_c.d/1", "/foo:bar", "/.well-known", "/.well-known/security.txt", "/.well-known/acme-challenge-other"} {
		if err := model.CheckRoutePath(ok); err != nil {
			t.Errorf("CheckRoutePath(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{"", "api", "api/", "/api/", "//api", "/.", "/..", "/a/./b", "/a/../b", "/a b", "/a\tb", "/a\nb", "/a\x00b", "/api?a=1", "/api#frag", "/.well-known/acme-challenge", "/.well-known/acme-challenge/token"} {
		if err := model.CheckRoutePath(bad); err == nil {
			t.Errorf("CheckRoutePath(%q) = nil, want refusal", bad)
		}
	}
}

func FuzzCheckRoutePath(f *testing.F) {
	for _, s := range []string{
		"", "/", "/api", "/api/", "//api", "/a/./b", "/a/../b",
		"/.well-known", "/.well-known/acme-challenge", "/.well-known/acme-challenge/token",
		"/.well-known/acme-challenge/" + strings.Repeat("a", 500),
		"/.well-known/acme-challenge-other",
		"/a\nb", "/api?x=1", "/api#f",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		err := model.CheckRoutePath(s)
		clean := strings.HasPrefix(s, "/") && path.Clean(s) == s && !strings.ContainsFunc(s, func(r rune) bool {
			return unicode.IsSpace(r) || unicode.IsControl(r) || r == '?' || r == '#'
		})
		reserved := s == "/.well-known/acme-challenge" || strings.HasPrefix(s, "/.well-known/acme-challenge/")
		if (err == nil) != (clean && !reserved) {
			t.Fatalf("CheckRoutePath(%q) = %v, want valid=%t", s, err, clean && !reserved)
		}
		if err != nil {
			if strings.ContainsFunc(err.Error(), unicode.IsControl) {
				t.Fatalf("CheckRoutePath(%q) error holds control character: %q", s, err)
			}
			if len(err.Error()) > 1500 {
				t.Fatalf("CheckRoutePath(%q) error is unbounded (%d bytes)", s, len(err.Error()))
			}
		}
	})
}

func TestCheckDefaultHostsRefusesAHostThatCantBeGivenAndNoOther(t *testing.T) {
	long := strings.Repeat("a", 58)
	asking := func(app, domain string, routes ...model.Route) model.App {
		return model.App{Name: app, Domain: domain, Routes: routes}
	}
	site := model.Route{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}
	for name, c := range map[string]struct {
		app     model.App
		route   string
		wantMsg string
	}{
		"no route asks":                          {asking(long+"aaaaa", "c1.example.com", model.Route{Name: "site", Host: "shop.example.com"}), "", ""},
		"a route asks":                           {asking("shop", "c1.example.com", site), "", ""},
		"without a domain":                       {asking("shop", "", site), "", ""},
		"a label of 63 characters":               {asking(long, "", site), "", ""},
		"a label of 64 characters":               {asking(long+"a", "", site), "site", long + "a-site is longer than 63 characters; shorten the app's name or the route's"},
		"a host of 253 characters":               {asking("shop", strings.Repeat(strings.Repeat("d", 60)+".", 4)[:242]+"d", site), "", ""},
		"a host of 254 characters":               {asking("shop", strings.Repeat(strings.Repeat("d", 60)+".", 4)[:242]+"dd", site), "site", "shop-site under the cluster domain is longer than 253 characters; shorten the app's name or the route's"},
		"a domain that is no host name":          {asking("shop", "C1.example.com", site), "site", `"shop-site.C1.example.com" isn't a host name`},
		"a name with a dot, with a domain":       {asking("shop.c1", "example.com", site), "site", `"shop.c1-site" isn't one label of a host name`},
		"a name with a dot, without a domain":    {asking("shop.c1", "", site), "", ""},
		"a name that is no label, with a domain": {asking("sh_op", "c1.example.com", site), "site", `"sh_op-site.c1.example.com" isn't a host name`},
		"the host of another route":              {asking("shop", "c1.example.com", model.Route{Name: "custom", Host: "shop-site.c1.example.com"}, site), "site", "shop-site.c1.example.com is custom's host already"},
		"that host, without a domain":            {asking("shop", "", model.Route{Name: "custom", Host: "shop-site.c1.example.com"}, site), "", ""},
		"the second of two that ask":             {asking("shop", "C1.example.com", model.Route{Name: "a", Host: "a.example.com"}, model.Route{Name: "api", DefaultHost: true}), "api", `"shop-api.C1.example.com" isn't a host name`},
	} {
		err := model.CheckDefaultHosts(c.app)
		if c.wantMsg == "" {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		var ve *model.ValidationError
		if !errors.As(err, &ve) || ve.Field != model.FieldRouteDefaultHost || ve.Target != c.route || ve.Message != c.wantMsg {
			t.Errorf("%s: got %#v (%v), want FieldRouteDefaultHost target=%q msg=%q", name, ve, err, c.route, c.wantMsg)
		}
		if strings.Contains(err.Error(), "default_host") {
			t.Errorf("%s: model error leaks YAML key syntax: %q", name, err.Error())
		}
	}
}

func FuzzCheckDefaultHosts(f *testing.F) {
	f.Add("shop", "site", "c1.example.com", "shop.example.com")
	f.Add("shop", "site", "c1.example.com", "shop-site.c1.example.com")
	f.Add("shop", "site", "", "shop.example.com")
	f.Add("Shop", "site", "c1.example.com", "")
	f.Add("shop", "site\n---", "c1.example.com", "")
	f.Add("shop", "site", "c1.example.com`) || PathPrefix(`/", "")
	f.Add("shop.c1", "site", "example.com", "")
	f.Add(strings.Repeat("a", 60), "site", "c1.example.com", "")
	f.Fuzz(func(t *testing.T, app, route, domain, customHost string) {
		routes := []model.Route{{Name: route, DefaultHost: true}}
		if customHost != "" {
			routes = append(routes, model.Route{Name: "other", Host: customHost})
		}
		a := model.App{Name: app, Domain: domain, Routes: routes}
		if err := model.CheckDefaultHosts(a); err != nil {
			if strings.ContainsFunc(err.Error(), unicode.IsControl) {
				t.Fatalf("CheckDefaultHosts refusal holds a control character: %q", err)
			}
			return
		}
		if len(app)+1+len(route) > 63 {
			t.Fatalf("the default host of %q's %q is taken", app, route)
		}
		host := a.RouteHost(a.Routes[0])
		if domain == "" {
			if host != "" {
				t.Fatalf("without a domain the default host is %q", host)
			}
			return
		}
		if customHost == host {
			t.Fatalf("CheckDefaultHosts accepted default host %q colliding with custom host", host)
		}
		if err := model.CheckHost(host); err != nil || host != app+"-"+route+"."+domain || strings.Contains(app+route, ".") {
			t.Fatalf("the default host %q is taken: %v", host, err)
		}
	})
}

func TestAppRouteHelpersReturnHostsInRouteOrderAndHealthcheckFallback(t *testing.T) {
	app := model.App{
		Name:   "shop",
		Domain: "c1.example.com",
		Routes: []model.Route{
			{Name: "zeta", Host: "z.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "alpha", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}, {Path: "/api", Container: "api"}}},
			{Name: "beta", Host: "b.example.com", Paths: []model.RoutePath{{Path: "/api", Container: "api"}, {Path: "/", Container: "web"}}},
			{Name: "gamma", Host: "g.example.com", Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
		},
	}
	if got := model.DefaultHostLabel("shop", "alpha"); got != "shop-alpha" {
		t.Fatalf("DefaultHostLabel = %q, want shop-alpha", got)
	}
	if got := app.RouteHost(app.Routes[0]); got != "z.example.com" {
		t.Fatalf("RouteHost(custom) = %q, want z.example.com", got)
	}
	if got := app.RouteHost(app.Routes[1]); got != "shop-alpha.c1.example.com" {
		t.Fatalf("RouteHost(default) = %q, want shop-alpha.c1.example.com", got)
	}
	if got, want := app.Hosts(), []string{"shop-alpha.c1.example.com", "b.example.com", "g.example.com", "z.example.com"}; !slices.Equal(got, want) {
		t.Fatalf("Hosts() = %v, want %v (route-name order)", got, want)
	}
	if got := app.DefaultHealthcheckHost("web"); got != "b.example.com" {
		t.Fatalf("DefaultHealthcheckHost(web) = %q, want b.example.com (skips default_host alpha, picks beta before zeta)", got)
	}
	if got := app.DefaultHealthcheckHost("api"); got != "b.example.com" {
		t.Fatalf("DefaultHealthcheckHost(api) = %q, want b.example.com (beta before gamma)", got)
	}
	if got := app.DefaultHealthcheckHost("worker"); got != "" {
		t.Fatalf("DefaultHealthcheckHost(worker) = %q, want empty", got)
	}
	onlyDefault := model.App{
		Name:   "shop",
		Domain: "c1.example.com",
		Routes: []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	if got := onlyDefault.DefaultHealthcheckHost("web"); got != "" {
		t.Fatalf("DefaultHealthcheckHost with only default_host = %q, want empty", got)
	}
	app.Domain = ""
	if got := app.RouteHost(app.Routes[1]); got != "" {
		t.Fatalf("RouteHost(default, no domain) = %q, want empty", got)
	}
	if got, want := app.Hosts(), []string{"b.example.com", "g.example.com", "z.example.com"}; !slices.Equal(got, want) {
		t.Fatalf("Hosts(no domain) = %v, want %v", got, want)
	}
}

func TestAppCheckEnforcesProductWideInvariantsWithoutYAMLSyntax(t *testing.T) {
	valid := func() model.App {
		return model.App{
			Project:     "acme",
			Environment: "main",
			Name:        "shop",
			Containers:  []model.Container{{Name: "web", Image: "nginx:1", Port: 80, Replicas: 1}},
		}
	}
	if err := valid().Check(); err != nil {
		t.Fatalf("valid app refused: %v", err)
	}
	for name, edit := range map[string]func(*model.App){
		"no routes without port": func(a *model.App) {
			a.Containers[0].Port = 0
		},
		"multi-path custom and default routes": func(a *model.App) {
			a.Domain = "c1.example.com"
			a.Containers = append(a.Containers, model.Container{Name: "api", Image: "api:1", Port: 3000, Replicas: 1})
			a.Routes = []model.Route{
				{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}, {Path: "/api", Container: "api"}}},
				{Name: "preview", DefaultHost: true, Paths: []model.RoutePath{{Path: "/api", Container: "api"}}},
			}
		},
		"healthcheck host with path and no routes": func(a *model.App) {
			a.Containers[0].Healthcheck = &model.Healthcheck{Path: "/up", Host: "internal.example.com"}
		},
		"healthcheck host with path and custom route": func(a *model.App) {
			a.Routes = []model.Route{{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
			a.Containers[0].Healthcheck = &model.Healthcheck{Path: "/up", Host: "www.shop.example.com"}
		},
		"command with empty-string argument": func(a *model.App) {
			a.Containers[0].Command = []string{"", "--flag", ""}
		},
		"entrypoint and command": func(a *model.App) {
			a.Containers[0].Entrypoint = []string{"/bin/app"}
			a.Containers[0].Command = []string{"--serve"}
		},
		"container user uid and gid": func(a *model.App) {
			a.Containers[0].User = &model.User{ID: 0, Group: new(int64(1000))}
		},
		"pre-start entrypoint only": func(a *model.App) {
			a.Containers[0].PreStart = &model.Command{Entrypoint: []string{"bin/migrate"}}
		},
		"pre-start command with empty-string arg": func(a *model.App) {
			a.Containers[0].PreStart = &model.Command{Command: []string{""}}
		},
		"pre-start entrypoint and command": func(a *model.App) {
			a.Containers[0].PreStart = &model.Command{Entrypoint: []string{"bin/migrate"}, Command: []string{"--timeout", "30s"}}
		},
		"cron-only app without command or entrypoint": func(a *model.App) {
			a.Containers = nil
			a.Cron = []model.Cron{{Name: "nightly", Image: "alpine:3", Schedule: "0 3 * * *"}}
		},
		"cron job sharing name with container": func(a *model.App) {
			a.Cron = []model.Cron{{
				Name:       "web",
				Image:      "alpine:3",
				Schedule:   "*/5 * * * *",
				Entrypoint: []string{"/bin/sh"},
				Command:    []string{"-c", ""},
				User:       &model.User{ID: 1000, Group: new(int64(1000))},
				Env:        map[string]model.Value{"A": {Value: "1"}},
				Volumes:    []model.Volume{{Name: "uploads", Path: "/uploads"}},
			}}
		},
		"cron job with pre-build empty image": func(a *model.App) {
			a.Containers = nil
			a.Cron = []model.Cron{{Name: "report", Schedule: "0 4 * * *"}}
		},
		"secret-bearing env with empty and non-empty values": func(a *model.App) {
			a.Containers[0].Env = map[string]model.Value{
				"PRE_UNLOCK":  {Secret: true},
				"POST_UNLOCK": {Value: "postgres://user:pw@db/app", Secret: true},
				"PLAIN":       {Value: "info"},
			}
			a.Cron = []model.Cron{{
				Name:     "nightly",
				Image:    "alpine:3",
				Schedule: "0 3 * * *",
				Env: map[string]model.Value{
					"TOKEN": {Value: "s3cr3t", Secret: true},
					"EMPTY": {Secret: true},
				},
			}}
		},
	} {
		t.Run("valid/"+name, func(t *testing.T) {
			app := valid()
			edit(&app)
			if err := app.Check(); err != nil {
				t.Fatalf("Check() = %v, want nil", err)
			}
		})
	}
	for name, tc := range map[string]struct {
		edit  func(*model.App)
		field model.Field
		cont  string
		item  string
	}{
		"missing project":           {func(a *model.App) { a.Project = "" }, model.FieldProject, "", ""},
		"bad project":               {func(a *model.App) { a.Project = "Acme" }, model.FieldProject, "", ""},
		"digit-start project":       {func(a *model.App) { a.Project = "1acme" }, model.FieldProject, "", ""},
		"missing environment":       {func(a *model.App) { a.Environment = "" }, model.FieldEnvironment, "", ""},
		"dot in environment":        {func(a *model.App) { a.Environment = "eu.prod" }, model.FieldEnvironment, "", ""},
		"missing name":              {func(a *model.App) { a.Name = "" }, model.FieldName, "", ""},
		"digit-start name":          {func(a *model.App) { a.Name = "1shop" }, model.FieldName, "", ""},
		"no containers or cron":     {func(a *model.App) { a.Containers = nil }, model.FieldContainers, "", ""},
		"bad container name":        {func(a *model.App) { a.Containers[0].Name = "Web" }, model.FieldContainers, "", ""},
		"duplicate container":       {func(a *model.App) { a.Containers = append(a.Containers, model.Container{Name: "web", Image: "i"}) }, model.FieldContainers, "", ""},
		"image whitespace":          {func(a *model.App) { a.Containers[0].Image = "nginx latest" }, model.FieldImage, "web", ""},
		"image carriage return":     {func(a *model.App) { a.Containers[0].Image = "nginx:1\r" }, model.FieldImage, "web", ""},
		"image escape sequence":     {func(a *model.App) { a.Containers[0].Image = "nginx:1\x1b[31m" }, model.FieldImage, "web", ""},
		"empty entrypoint slice":    {func(a *model.App) { a.Containers[0].Entrypoint = []string{} }, model.FieldEntrypoint, "web", ""},
		"empty entrypoint arg0":     {func(a *model.App) { a.Containers[0].Entrypoint = []string{""} }, model.FieldEntrypoint, "web", ""},
		"empty command slice":       {func(a *model.App) { a.Containers[0].Command = []string{} }, model.FieldCommand, "web", ""},
		"container negative uid":    {func(a *model.App) { a.Containers[0].User = &model.User{ID: -1} }, model.FieldUser, "web", ""},
		"container uid over int32":  {func(a *model.App) { a.Containers[0].User = &model.User{ID: math.MaxInt32 + 1} }, model.FieldUser, "web", ""},
		"container negative gid":    {func(a *model.App) { a.Containers[0].User = &model.User{ID: 1, Group: new(int64(-1))} }, model.FieldUser, "web", ""},
		"container gid over int32":  {func(a *model.App) { a.Containers[0].User = &model.User{ID: 1, Group: new(int64(math.MaxInt32 + 1))} }, model.FieldUser, "web", ""},
		"negative port":                {func(a *model.App) { a.Containers[0].Port = -1 }, model.FieldPort, "web", ""},
		"port too high":                {func(a *model.App) { a.Containers[0].Port = 65536 }, model.FieldPort, "web", ""},
		"bad route name":               {func(a *model.App) { a.Routes = []model.Route{{Name: "Site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}} }, model.FieldRoutes, "", ""},
		"duplicate route name":         {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}, {Name: "site", Host: "b.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}} }, model.FieldRoutes, "", ""},
		"route neither host nor def":   {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}} }, model.FieldRoutes, "site", ""},
		"route both host and def":      {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}} }, model.FieldRoutes, "site", ""},
		"route bad host":               {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a b", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}} }, model.FieldRouteHost, "site", ""},
		"duplicate custom host":        {func(a *model.App) { a.Routes = []model.Route{{Name: "a", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}, {Name: "b", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}} }, model.FieldRouteHost, "b", ""},
		"route empty paths":            {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com"}} }, model.FieldRoutePaths, "site", ""},
		"route unclean path":           {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/api/", Container: "web"}}}} }, model.FieldRoutePaths, "site", ""},
		"route query path":             {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/api?x=1", Container: "web"}}}} }, model.FieldRoutePaths, "site", ""},
		"route acme challenge path":    {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/.well-known/acme-challenge", Container: "web"}}}} }, model.FieldRoutePaths, "site", ""},
		"route acme challenge subpath": {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/.well-known/acme-challenge/tok", Container: "web"}}}} }, model.FieldRoutePaths, "site", ""},
		"route duplicate path":         {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/api", Container: "web"}, {Path: "/api", Container: "web"}}}} }, model.FieldRoutePaths, "site", "/api"},
		"route unknown container":      {func(a *model.App) { a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/api", Container: "missing"}}}} }, model.FieldRoutePaths, "site", "/api"},
		"route target without port":    {func(a *model.App) { a.Containers[0].Port = 0; a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}} }, model.FieldRoutePaths, "site", "/"},
		"route custom vs default host": {func(a *model.App) { a.Domain = "c1.example.com"; a.Routes = []model.Route{{Name: "custom", Host: "shop-site.c1.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}, {Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}} }, model.FieldRouteDefaultHost, "site", ""},
		"zero replicas":             {func(a *model.App) { a.Containers[0].Replicas = 0 }, model.FieldReplicas, "web", ""},
		"negative replicas":         {func(a *model.App) { a.Containers[0].Replicas = -1 }, model.FieldReplicas, "web", ""},
		"bad env name":              {func(a *model.App) { a.Containers[0].Env = map[string]model.Value{"A=B": {Value: "1"}} }, model.FieldEnv, "web", ""},
		"bad secret env name":       {func(a *model.App) { a.Containers[0].Env = map[string]model.Value{"A=B": {Value: "1", Secret: true}} }, model.FieldEnv, "web", ""},
		"bad volume name":           {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "Data", Path: "/d"}} }, model.FieldVolumes, "web", ""},
		"volume name too long":      {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: strings.Repeat("a", 64), Path: "/d"}} }, model.FieldVolumes, "web", ""},
		"duplicate volume name":     {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "/a"}, {Name: "d", Path: "/b"}} }, model.FieldVolumes, "web", "d"},
		"relative volume path":      {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "data"}} }, model.FieldVolumes, "web", "d"},
		"root volume path":          {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "/"}} }, model.FieldVolumes, "web", "d"},
		"unclean trailing slash":    {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "/data/"}} }, model.FieldVolumes, "web", "d"},
		"unclean dotdot path":       {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "/a/../b"}} }, model.FieldVolumes, "web", "d"},
		"unclean double slash":      {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "//data"}} }, model.FieldVolumes, "web", "d"},
		"duplicate volume path":     {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "a", Path: "/d"}, {Name: "b", Path: "/d"}} }, model.FieldVolumes, "web", "b"},
		"volume two replicas":          {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "/d"}}; a.Containers[0].Replicas = 2 }, model.FieldReplicas, "web", ""},
		"volume two replicas rolling":  {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "/d"}}; a.Containers[0].Replicas = 2; a.Containers[0].Strategy = model.StrategyRolling }, model.FieldReplicas, "web", ""},
		"volume two replicas recreate": {func(a *model.App) { a.Containers[0].Volumes = []model.Volume{{Name: "d", Path: "/d"}}; a.Containers[0].Replicas = 2; a.Containers[0].Strategy = model.StrategyRecreate }, model.FieldReplicas, "web", ""},
		"invalid strategy negative":    {func(a *model.App) { a.Containers[0].Strategy = model.DeployStrategy(-1) }, model.FieldStrategy, "web", ""},
		"invalid strategy unknown":     {func(a *model.App) { a.Containers[0].Strategy = model.DeployStrategy(3) }, model.FieldStrategy, "web", ""},
		"pre-start neither":         {func(a *model.App) { a.Containers[0].PreStart = &model.Command{} }, model.FieldPreStart, "web", ""},
		"pre-start empty ep":        {func(a *model.App) { a.Containers[0].PreStart = &model.Command{Entrypoint: []string{}} }, model.FieldPreStartEntrypoint, "web", ""},
		"pre-start empty ep arg0":   {func(a *model.App) { a.Containers[0].PreStart = &model.Command{Entrypoint: []string{""}} }, model.FieldPreStartEntrypoint, "web", ""},
		"pre-start empty cmd":       {func(a *model.App) { a.Containers[0].PreStart = &model.Command{Command: []string{}} }, model.FieldPreStartCommand, "web", ""},
		"pre-start negative uid":    {func(a *model.App) { a.Containers[0].PreStart = &model.Command{Command: []string{"a"}, User: &model.User{ID: -1}} }, model.FieldPreStartUser, "web", ""},
		"pre-start uid over int32":  {func(a *model.App) { a.Containers[0].PreStart = &model.Command{Command: []string{"a"}, User: &model.User{ID: math.MaxInt32 + 1}} }, model.FieldPreStartUser, "web", ""},
		"pre-start negative gid":    {func(a *model.App) { a.Containers[0].PreStart = &model.Command{Command: []string{"a"}, User: &model.User{ID: 1, Group: new(int64(-1))}} }, model.FieldPreStartUser, "web", ""},
		"pre-start gid over int32":  {func(a *model.App) { a.Containers[0].PreStart = &model.Command{Command: []string{"a"}, User: &model.User{ID: 1, Group: new(int64(math.MaxInt32 + 1))}} }, model.FieldPreStartUser, "web", ""},
		"bad cron name":             {func(a *model.App) { a.Cron = []model.Cron{{Name: "Nightly", Schedule: "0 3 * * *"}} }, model.FieldCron, "", ""},
		"duplicate cron name":       {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *"}, {Name: "a", Schedule: "0 4 * * *"}} }, model.FieldCron, "", ""},
		"cron image whitespace":     {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Image: "alpine latest", Schedule: "0 3 * * *"}} }, model.FieldCronImage, "a", ""},
		"cron image control char":   {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Image: "alpine:3\r", Schedule: "0 3 * * *"}} }, model.FieldCronImage, "a", ""},
		"bad cron schedule":         {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "@daily"}} }, model.FieldCronSchedule, "a", ""},
		"cron schedule newline":     {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0\n3 * * *"}} }, model.FieldCronSchedule, "a", ""},
		"cron schedule tab":         {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0\t3 * * *"}} }, model.FieldCronSchedule, "a", ""},
		"cron schedule nbsp":        {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0\u00a03 * * *"}} }, model.FieldCronSchedule, "a", ""},
		"cron schedule tz prefix":   {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "CRON_TZ=UTC 0 3 * *"}} }, model.FieldCronSchedule, "a", ""},
		"cron schedule spaces only": {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "     "}} }, model.FieldCronSchedule, "a", ""},
		"cron schedule nul byte":    {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0\x003 * * *"}} }, model.FieldCronSchedule, "a", ""},
		"empty cron ep":             {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Entrypoint: []string{""}}} }, model.FieldCronEntrypoint, "a", ""},
		"empty cron ep slice":       {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Entrypoint: []string{}}} }, model.FieldCronEntrypoint, "a", ""},
		"empty cron cmd":            {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Command: []string{}}} }, model.FieldCronCommand, "a", ""},
		"cron negative uid":         {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", User: &model.User{ID: -1}}} }, model.FieldCronUser, "a", ""},
		"cron negative gid":         {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", User: &model.User{ID: 1, Group: new(int64(-1))}}} }, model.FieldCronUser, "a", ""},
		"cron uid over int32":       {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", User: &model.User{ID: math.MaxInt32 + 1}}} }, model.FieldCronUser, "a", ""},
		"cron gid over int32":       {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", User: &model.User{ID: 1, Group: new(int64(math.MaxInt32 + 1))}}} }, model.FieldCronUser, "a", ""},
		"cron bad env name":         {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Env: map[string]model.Value{"A-B": {Value: "1"}}}} }, model.FieldCronEnv, "a", ""},
		"cron bad secret env name":  {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Env: map[string]model.Value{"A-B": {Value: "1", Secret: true}}}} }, model.FieldCronEnv, "a", ""},
		"cron bad volume name":      {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "Data", Path: "/d"}}}} }, model.FieldCronVolumes, "a", ""},
		"cron duplicate vol name":   {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "d", Path: "/a"}, {Name: "d", Path: "/b"}}}} }, model.FieldCronVolumes, "a", "d"},
		"cron relative vol path":    {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "d", Path: "data"}}}} }, model.FieldCronVolumes, "a", "d"},
		"cron root vol path":        {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "d", Path: "/"}}}} }, model.FieldCronVolumes, "a", "d"},
		"cron trailing slash vol":   {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "d", Path: "/data/"}}}} }, model.FieldCronVolumes, "a", "d"},
		"cron dotdot vol path":      {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "d", Path: "/a/../b"}}}} }, model.FieldCronVolumes, "a", "d"},
		"cron double slash vol":     {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "d", Path: "//data"}}}} }, model.FieldCronVolumes, "a", "d"},
		"cron duplicate vol path":   {func(a *model.App) { a.Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "x", Path: "/d"}, {Name: "y", Path: "/d"}}}} }, model.FieldCronVolumes, "a", "y"},
		"cron-only proxy route":     {func(a *model.App) { a.Containers = nil; a.Cron = []model.Cron{{Name: "job", Image: "alpine:3", Schedule: "0 3 * * *"}}; a.Routes = []model.Route{{Name: "site", Host: "a.example.com", Paths: []model.RoutePath{{Path: "/", Container: "job"}}}} }, model.FieldRoutePaths, "site", "/"},
		"healthcheck neither":       {func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{} }, model.FieldHealthcheck, "web", ""},
		"healthcheck both":          {func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{Path: "/up", Command: []string{"a"}} }, model.FieldHealthcheck, "web", ""},
		"healthcheck bad path":      {func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{Path: "up"} }, model.FieldHealthcheckPath, "web", ""},
		"healthcheck path no port":  {func(a *model.App) { a.Containers[0].Port = 0; a.Containers[0].Healthcheck = &model.Healthcheck{Path: "/up"} }, model.FieldHealthcheckPath, "web", ""},
		"healthcheck empty cmd":        {func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{Command: []string{}} }, model.FieldHealthcheckCommand, "web", ""},
		"healthcheck empty arg0":       {func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{Command: []string{""}} }, model.FieldHealthcheckCommand, "web", ""},
		"healthcheck host alone":       {func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{Host: "a.example.com"} }, model.FieldHealthcheck, "web", ""},
		"healthcheck host with cmd":    {func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{Command: []string{"ok"}, Host: "a.example.com"} }, model.FieldHealthcheckHost, "web", ""},
		"healthcheck bad host":         {func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{Path: "/up", Host: "a b"} }, model.FieldHealthcheckHost, "web", ""},
		"healthcheck host with bad cmd":{func(a *model.App) { a.Containers[0].Healthcheck = &model.Healthcheck{Command: []string{"ok"}, Host: "a b"} }, model.FieldHealthcheckHost, "web", ""},
		"negative stop delay":       {func(a *model.App) { a.Containers[0].StopDelay = -1 }, model.FieldStopDelay, "web", ""},
	} {
		t.Run(name, func(t *testing.T) {
			app := valid()
			tc.edit(&app)
			err := app.Check()
			var ve *model.ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("Check() = %v (%T), want *model.ValidationError", err, err)
			}
			if ve.Field != tc.field || ve.Target != tc.cont || ve.Item != tc.item {
				t.Errorf("got %+v, want field=%v target=%q item=%q", ve, tc.field, tc.cont, tc.item)
			}
			if (name == "zero replicas" || name == "negative replicas") && ve.Message != "must be at least 1" {
				t.Errorf("replicas error message = %q, want %q", ve.Message, "must be at least 1")
			}
			for _, yamlKey := range []string{"default_host", "pre_start", "stop_delay", "rolling"} {
				if strings.Contains(err.Error(), yamlKey) {
					t.Errorf("model error leaks YAML key %q: %q", yamlKey, err.Error())
				}
			}
		})
	}
}

func TestValidationErrorFormatsAllFieldsWithoutYAMLSyntax(t *testing.T) {
	for name, tc := range map[string]struct {
		ve   model.ValidationError
		want string
	}{
		"none":                {model.ValidationError{Field: model.FieldNone, Message: "bad"}, "bad"},
		"project":             {model.ValidationError{Field: model.FieldProject, Message: "bad"}, "project: bad"},
		"missing project":     {model.ValidationError{Field: model.FieldProject, Message: "the app has no project", Missing: true}, "the app has no project"},
		"environment":         {model.ValidationError{Field: model.FieldEnvironment, Message: "bad"}, "environment: bad"},
		"missing environment": {model.ValidationError{Field: model.FieldEnvironment, Message: "the app has no environment", Missing: true}, "the app has no environment"},
		"name":                {model.ValidationError{Field: model.FieldName, Message: "bad"}, "name: bad"},
		"missing name":        {model.ValidationError{Field: model.FieldName, Message: "the app has no name", Missing: true}, "the app has no name"},
		"containers":          {model.ValidationError{Field: model.FieldContainers, Message: "bad"}, "containers: bad"},
		"missing containers":  {model.ValidationError{Field: model.FieldContainers, Message: "the app has no containers", Missing: true}, "the app has no containers"},
		"image":               {model.ValidationError{Field: model.FieldImage, Target: "web", Message: "bad"}, "container web: image: bad"},
		"entrypoint":          {model.ValidationError{Field: model.FieldEntrypoint, Target: "web", Message: "bad"}, "container web: entrypoint: bad"},
		"command":             {model.ValidationError{Field: model.FieldCommand, Target: "web", Message: "bad"}, "container web: command: bad"},
		"user":                {model.ValidationError{Field: model.FieldUser, Target: "web", Message: "bad"}, "container web: user: bad"},
		"port":                {model.ValidationError{Field: model.FieldPort, Target: "web", Message: "bad"}, "container web: port: bad"},
		"routes":              {model.ValidationError{Field: model.FieldRoutes, Message: "bad"}, "routes: bad"},
		"route target":        {model.ValidationError{Field: model.FieldRoutes, Target: "site", Message: "bad"}, "route site: bad"},
		"route host":          {model.ValidationError{Field: model.FieldRouteHost, Target: "site", Message: "bad"}, "route site: host: bad"},
		"route default host":  {model.ValidationError{Field: model.FieldRouteDefaultHost, Target: "site", Message: "bad"}, "route site: default host: bad"},
		"route paths":         {model.ValidationError{Field: model.FieldRoutePaths, Target: "site", Message: "bad"}, "route site: paths: bad"},
		"route path item":     {model.ValidationError{Field: model.FieldRoutePaths, Target: "site", Item: "/api", Message: "bad"}, "route site: paths: /api: bad"},
		"replicas":            {model.ValidationError{Field: model.FieldReplicas, Target: "web", Message: "bad"}, "container web: replicas: bad"},
		"env":                 {model.ValidationError{Field: model.FieldEnv, Target: "web", Item: "A", Message: "bad"}, "container web: env: A: bad"},
		"volumes":             {model.ValidationError{Field: model.FieldVolumes, Target: "web", Item: "data", Message: "bad"}, "container web: volumes: data: bad"},
		"strategy":            {model.ValidationError{Field: model.FieldStrategy, Target: "web", Message: "bad"}, "container web: strategy: bad"},
		"pre-start":           {model.ValidationError{Field: model.FieldPreStart, Target: "web", Message: "bad"}, "container web: pre-start: bad"},
		"pre-start entrypoint": {model.ValidationError{Field: model.FieldPreStartEntrypoint, Target: "web", Message: "bad"}, "container web: pre-start: entrypoint: bad"},
		"pre-start command":   {model.ValidationError{Field: model.FieldPreStartCommand, Target: "web", Message: "bad"}, "container web: pre-start: command: bad"},
		"pre-start user":      {model.ValidationError{Field: model.FieldPreStartUser, Target: "web", Message: "bad"}, "container web: pre-start: user: bad"},
		"cron":                {model.ValidationError{Field: model.FieldCron, Message: "bad"}, "cron: bad"},
		"cron target":         {model.ValidationError{Field: model.FieldCron, Target: "nightly", Message: "bad"}, "cron nightly: bad"},
		"cron image":          {model.ValidationError{Field: model.FieldCronImage, Target: "nightly", Message: "bad"}, "cron nightly: image: bad"},
		"cron schedule":       {model.ValidationError{Field: model.FieldCronSchedule, Target: "nightly", Message: "bad"}, "cron nightly: schedule: bad"},
		"cron entrypoint":     {model.ValidationError{Field: model.FieldCronEntrypoint, Target: "nightly", Message: "bad"}, "cron nightly: entrypoint: bad"},
		"cron command":        {model.ValidationError{Field: model.FieldCronCommand, Target: "nightly", Message: "bad"}, "cron nightly: command: bad"},
		"cron user":           {model.ValidationError{Field: model.FieldCronUser, Target: "nightly", Message: "bad"}, "cron nightly: user: bad"},
		"cron env":            {model.ValidationError{Field: model.FieldCronEnv, Target: "nightly", Item: "A", Message: "bad"}, "cron nightly: env: A: bad"},
		"cron volumes":        {model.ValidationError{Field: model.FieldCronVolumes, Target: "nightly", Item: "data", Message: "bad"}, "cron nightly: volumes: data: bad"},
		"healthcheck":         {model.ValidationError{Field: model.FieldHealthcheck, Target: "web", Message: "bad"}, "container web: healthcheck: bad"},
		"healthcheck path":    {model.ValidationError{Field: model.FieldHealthcheckPath, Target: "web", Message: "bad"}, "container web: healthcheck path: bad"},
		"healthcheck command": {model.ValidationError{Field: model.FieldHealthcheckCommand, Target: "web", Message: "bad"}, "container web: healthcheck command: bad"},
		"healthcheck host":    {model.ValidationError{Field: model.FieldHealthcheckHost, Target: "web", Message: "bad"}, "container web: healthcheck host: bad"},
		"stop delay":          {model.ValidationError{Field: model.FieldStopDelay, Target: "web", Message: "bad"}, "container web: stop delay: bad"},
		"control chars":       {model.ValidationError{Field: model.FieldEnv, Target: "w\x1b", Item: "a\nb", Message: "bad"}, `container "w\x1b": env: "a\nb": bad`},
	} {
		t.Run(name, func(t *testing.T) {
			if got := tc.ve.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}
}

func FuzzAppCheck(f *testing.F) {
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "site", "shop.example.com", "/", "api.example.com", "c1.example.com", true, 1, "A", "0 3 * * *", "/data", int64(33), int64(33), true, int(model.StrategyDefault), "/up", "health.example.com", "")
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "site", "shop.example.com", "/api", "", "c1.example.com", false, 3, "A", "0 3 * * *", "/data", int64(33), int64(33), false, int(model.StrategyRecreate), "", "", "")
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "site", "shop.example.com", "/api/", "shop.example.com", "c1.example.com", true, 2, "A", "0 3 * * *", "/data", int64(33), int64(33), true, int(model.StrategyRolling), "/up", "", "")
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "site", "shop-site.c1.example.com", "/", "", "c1.example.com", true, 1, "A", "0 3 * * *", "/data", int64(33), int64(33), false, int(model.StrategyDefault), "", "health.example.com", "ok")
	f.Add("Acme", "main", "1shop", "Web", "nginx\r", 0, "Site", "a b", "bad", "", "C1.example.com", true, -1, "1BAD", "0\n3 * * *", "/", int64(-1), int64(math.MaxInt32+1), true, -1, "up", "a b", "ok")
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "site", "shop.example.com", "/", "", "c1.example.com", false, 1, "1BAD", "0 3 * * *", "/data", int64(33), int64(33), false, int(model.StrategyDefault), "", "", "")
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "site", "shop.example.com", "/", "", "c1.example.com", false, 1, "A", "0 3 * * *", "/", int64(33), int64(33), true, int(model.StrategyDefault), "", "", "")
	f.Fuzz(func(t *testing.T, project, env, name, cname, image string, port int, rname, host1, rpath, siblingHost, domain string, defHost bool, replicas int, envKey, schedule, volPath string, uid, gid int64, hasVol bool, strategy int, hcPath, hcHost, hcCmd string) {
		var volumes []model.Volume
		if hasVol {
			volumes = []model.Volume{{Name: cname, Path: volPath}}
		}
		var hc *model.Healthcheck
		if hcPath != "" || hcHost != "" || hcCmd != "" {
			hc = &model.Healthcheck{Path: hcPath, Host: hcHost}
			if hcCmd != "" {
				hc.Command = []string{hcCmd}
			}
		}
		containers := []model.Container{{
			Name:        cname,
			Image:       image,
			Port:        port,
			Replicas:    replicas,
			Env:         map[string]model.Value{envKey: {Value: "v", Secret: true}},
			Volumes:     volumes,
			Strategy:    model.DeployStrategy(strategy),
			PreStart:    &model.Command{Command: []string{"init"}, User: &model.User{ID: uid, Group: &gid}},
			Healthcheck: hc,
		}}
		crons := []model.Cron{{
			Name:       cname,
			Image:      image,
			Schedule:   schedule,
			Entrypoint: []string{"/bin/sh"},
			Command:    []string{"run"},
			User:       &model.User{ID: uid, Group: &gid},
			Env:        map[string]model.Value{envKey: {Value: "v", Secret: true}},
			Volumes:    volumes,
		}}
		cronOnly := model.App{
			Project:     "acme",
			Environment: "main",
			Name:        "nightly",
			Cron: []model.Cron{{
				Name:       cname,
				Image:      image,
				Schedule:   schedule,
				Entrypoint: []string{"/bin/sh"},
				Command:    []string{"run"},
				User:       &model.User{ID: uid, Group: &gid},
				Env:        map[string]model.Value{envKey: {Value: "v", Secret: true}},
				Volumes:    volumes,
			}},
		}
		if cerr := cronOnly.Check(); cerr != nil {
			var ve *model.ValidationError
			if !errors.As(cerr, &ve) {
				t.Fatalf("cron-only App.Check() returned non-ValidationError %T: %v", cerr, cerr)
			}
		} else {
			if model.CheckName(cname) != nil || model.CheckEnvName(envKey) != nil {
				t.Fatalf("cron-only App.Check accepted invalid name=%q or env=%q", cname, envKey)
			}
			if uid < 0 || uid > math.MaxInt32 || gid < 0 || gid > math.MaxInt32 {
				t.Fatalf("cron-only App.Check accepted out-of-range user %d:%d", uid, gid)
			}
			if hasVol && (volPath == "/" || !strings.HasPrefix(volPath, "/") || path.Clean(volPath) != volPath) {
				t.Fatalf("cron-only App.Check accepted invalid volume path %q", volPath)
			}
			if strings.ContainsFunc(image, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
				t.Fatalf("cron-only App.Check accepted invalid image %q", image)
			}
			if strings.ContainsFunc(schedule, func(r rune) bool { return unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') }) {
				t.Fatalf("cron-only App.Check accepted invalid schedule %q", schedule)
			}
		}
		var routes []model.Route
		if host1 != "" || defHost {
			routes = append(routes, model.Route{
				Name:        rname,
				Host:        host1,
				DefaultHost: defHost,
				Paths:       []model.RoutePath{{Path: rpath, Container: cname}},
			})
		}
		if siblingHost != "" {
			siblingName := "other"
			if rname == siblingName {
				siblingName = "extra"
			}
			routes = append(routes, model.Route{
				Name:  siblingName,
				Host:  siblingHost,
				Paths: []model.RoutePath{{Path: "/", Container: cname}},
			})
		}
		app := model.App{
			Project:     project,
			Environment: env,
			Name:        name,
			Domain:      domain,
			Containers:  containers,
			Cron:        crons,
			Routes:      routes,
		}
		err := app.Check()
		if err != nil {
			var ve *model.ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("App.Check() returned non-ValidationError %T: %v", err, err)
			}
			for _, yamlKey := range []string{"default_host", "pre_start", "stop_delay", "rolling"} {
				if strings.Contains(err.Error(), yamlKey) {
					t.Fatalf("App.Check() leaked YAML key %q: %q", yamlKey, err.Error())
				}
			}
			return
		}
		if model.CheckName(project) != nil || model.CheckName(env) != nil || model.CheckName(name) != nil || model.CheckName(cname) != nil {
			t.Fatalf("App.Check accepted invalid names: %q/%q/%q/%q", project, env, name, cname)
		}
		if model.CheckEnvName(envKey) != nil {
			t.Fatalf("App.Check accepted invalid env key %q", envKey)
		}
		if uid < 0 || uid > math.MaxInt32 || gid < 0 || gid > math.MaxInt32 {
			t.Fatalf("App.Check accepted out-of-range user %d:%d", uid, gid)
		}
		if port < 0 || port > 65535 || replicas < 1 || (hasVol && replicas > 1) {
			t.Fatalf("App.Check accepted invalid port=%d replicas=%d hasVol=%t", port, replicas, hasVol)
		}
		seenHosts := map[string]bool{}
		for _, r := range routes {
			if (r.Host != "") == r.DefaultHost {
				t.Fatalf("App.Check accepted route %+v without host XOR default_host", r)
			}
			if port == 0 {
				t.Fatalf("App.Check accepted route %+v targeting portless container", r)
			}
			if r.Host != "" {
				if model.CheckHost(r.Host) != nil || seenHosts[r.Host] {
					t.Fatalf("App.Check accepted invalid/duplicate custom host %q", r.Host)
				}
				seenHosts[r.Host] = true
			}
			for _, p := range r.Paths {
				if model.CheckRoutePath(p.Path) != nil {
					t.Fatalf("App.Check accepted invalid route path %q", p.Path)
				}
			}
		}
		for _, r := range routes {
			if r.DefaultHost {
				if dh := app.RouteHost(r); dh != "" && seenHosts[dh] {
					t.Fatalf("App.Check accepted default host %q colliding with custom hosts", dh)
				}
			}
		}
		if hc != nil && hc.Host != "" && (hc.Path == "" || hc.Command != nil || model.CheckHost(hc.Host) != nil) {
			t.Fatalf("App.Check accepted invalid healthcheck host %q with path %q cmd %v", hc.Host, hc.Path, hc.Command)
		}
		switch model.DeployStrategy(strategy) {
		case model.StrategyDefault, model.StrategyRolling, model.StrategyRecreate:
		default:
			t.Fatalf("App.Check accepted unknown strategy %d", strategy)
		}
		if strings.ContainsFunc(schedule, func(r rune) bool { return unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') }) {
			t.Fatalf("App.Check accepted non-space whitespace in schedule %q", schedule)
		}
		if strings.ContainsFunc(image, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
			t.Fatalf("App.Check accepted whitespace/control in image %q", image)
		}
	})
}

func TestNodeStateReadinessZeroValueAndStates(t *testing.T) {
	var zero model.NodeState
	if zero.Readiness != model.NodeReadinessUnknown || zero.Cordoned {
		t.Fatalf("zero NodeState = %+v, want NodeReadinessUnknown and Cordoned=false", zero)
	}
	if model.NodeReady == model.NodeReadinessUnknown || model.NodeNotReady == model.NodeReadinessUnknown || model.NodeReady == model.NodeNotReady {
		t.Fatalf("NodeReadiness values collide: unknown=%d ready=%d notReady=%d", model.NodeReadinessUnknown, model.NodeReady, model.NodeNotReady)
	}
}

func TestGroupProjectsUnionsFiltersSortsAndDoesNotMutateInputs(t *testing.T) {
	if got := model.GroupProjects(nil, nil); got != nil {
		t.Fatalf("GroupProjects(nil, nil) = %+v, want nil", got)
	}
	if got := model.GroupProjects(
		[]model.EnvironmentRef{{Project: "", Name: "prod"}, {Project: "shop", Name: ""}},
		[]model.AppState{
			{Project: "", Environment: "prod", Name: "web"},
			{Project: "shop", Environment: "", Name: "web"},
			{Project: "shop", Environment: "prod", Name: ""},
		},
	); got != nil {
		t.Fatalf("GroupProjects(only empty refs) = %+v, want nil", got)
	}

	envs := []model.EnvironmentRef{
		{Project: "shop", Name: "staging"},
		{Project: "", Name: "ignored"},
		{Project: "ignored", Name: ""},
		{Project: "blog", Name: "prod"},
		{Project: "shop", Name: "preview"},
		{Project: "shop", Name: "preview"},
	}
	envsOrig := slices.Clone(envs)
	apps := []model.AppState{
		{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2},
		{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2},
		{Project: "shop", Environment: "staging", Name: "worker", Ready: 1, Want: 1},
		{Project: "alpha", Environment: "dev", Name: "svc", Ready: 1, Want: 1},
		{Project: "", Environment: "prod", Name: "dropped"},
		{Project: "shop", Environment: "", Name: "dropped"},
		{Project: "shop", Environment: "prod", Name: ""},
	}
	appsOrig := slices.Clone(apps)

	got := model.GroupProjects(envs, apps)
	want := []model.ProjectGroup{
		{
			Name: "alpha",
			Environments: []model.EnvironmentGroup{
				{Name: "dev", Apps: []model.AppState{{Project: "alpha", Environment: "dev", Name: "svc", Ready: 1, Want: 1}}},
			},
		},
		{
			Name: "blog",
			Environments: []model.EnvironmentGroup{
				{Name: "prod", Apps: nil},
			},
		},
		{
			Name: "shop",
			Environments: []model.EnvironmentGroup{
				{Name: "preview", Apps: nil},
				{Name: "prod", Apps: []model.AppState{
					{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2},
					{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2},
				}},
				{Name: "staging", Apps: []model.AppState{
					{Project: "shop", Environment: "staging", Name: "worker", Ready: 1, Want: 1},
				}},
			},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("GroupProjects:\n got %#v\nwant %#v", got, want)
	}
	if !slices.Equal(envs, envsOrig) {
		t.Errorf("GroupProjects mutated envs input")
	}
	if !reflect.DeepEqual(apps, appsOrig) {
		t.Errorf("GroupProjects mutated apps input")
	}

	var dupApps []model.AppState
	for i := range 20 {
		name := []string{"web", "api", "db"}[i%3]
		dupApps = append(dupApps, model.AppState{Project: "shop", Environment: "prod", Name: name, Ready: i, Want: 20})
	}
	dupGot := model.GroupProjects(nil, dupApps)
	if len(dupGot) != 1 || len(dupGot[0].Environments) != 1 || len(dupGot[0].Environments[0].Apps) != len(dupApps) {
		t.Fatalf("GroupProjects(dupApps) = %#v, want %d apps", dupGot, len(dupApps))
	}
	gotApps := dupGot[0].Environments[0].Apps
	for i := 1; i < len(gotApps); i++ {
		if gotApps[i-1].Name > gotApps[i].Name {
			t.Fatalf("GroupProjects apps out of order at %d: %q > %q", i, gotApps[i-1].Name, gotApps[i].Name)
		}
		if gotApps[i-1].Name == gotApps[i].Name && gotApps[i-1].Ready >= gotApps[i].Ready {
			t.Errorf("GroupProjects did not preserve relative order for duplicate app %q: Ready %d before %d", gotApps[i].Name, gotApps[i-1].Ready, gotApps[i].Ready)
		}
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if g := model.GroupProjects(envs, apps); len(g) != 3 {
					t.Errorf("concurrent GroupProjects len = %d, want 3", len(g))
				}
			}
		})
	}
	wg.Wait()
}

func TestShortImageShortensDigestsByRune(t *testing.T) {
	for image, want := range map[string]string{
		"":                                                             "",
		"valkey/valkey:8":                                              "valkey/valkey:8",
		"registry.example.com:5000/app:v1.2.3-0123456789abcdef":        "registry.example.com:5000/app:v1.2.3-0123456789abcdef",
		"app@0123456789abcdef0123":                                     "app@0123456789abcdef0123",
		"example.test/app@nodigestcolon":                               "example.test/app@nodigestcolon",
		"example.test/app@sha256:":                                     "example.test/app@sha256:",
		"example.test/app@:0123456789abcdef":                           "example.test/app@:0123456789ab",
		"@sha256:0123456789abcdef":                                     "@sha256:0123456789ab",
		"moostack.local/shop/jobs@sha256:1":                            "moostack.local/shop/jobs@sha256:1",
		"example.test/app@sha256:0123456789a":                          "example.test/app@sha256:0123456789a",
		"example.test/app@sha256:0123456789ab":                         "example.test/app@sha256:0123456789ab",
		"example.test/app@sha256:0123456789abc":                        "example.test/app@sha256:0123456789ab",
		"example.test/app:v1@sha256:0661d8f5d56599a9d355618bc035ff3ff": "example.test/app:v1@sha256:0661d8f5d565",
		"example.test/app@sha256:a🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥":                        "example.test/app@sha256:a🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥",
		"example.test/app@sha256:éééééééééééé":                         "example.test/app@sha256:éééééééééééé",
		"example.test/app@sha256:ééééééééééééé":                        "example.test/app@sha256:éééééééééééé",
		"user@example.com/repo:tag@sha256:0123456789abcdef":            "user@example.com/repo:tag@sha256:0",
	} {
		got := model.ShortImage(image)
		if got != want {
			t.Errorf("ShortImage(%q) = %q, want %q", image, got, want)
		}
		if !utf8.ValidString(got) {
			t.Errorf("ShortImage(%q) produced invalid UTF-8: %q", image, got)
		}
	}
	if got := model.ShortImage("example.test/app@sha256:\xff" + strings.Repeat("a", 20)); got != "example.test/app@sha256:\ufffdaaaaaaaaaaa" {
		t.Errorf("ShortImage(invalid UTF-8) = %q", got)
	}
}

func FuzzShortImage(f *testing.F) {
	for _, s := range []string{
		"",
		"valkey/valkey:8",
		"example.test/app@nodigest",
		"example.test/app@sha256:",
		"example.test/app@sha256:0661d8f5d56599a9d355618bc035ff3ff",
		"example.test/app@sha256:a🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥",
		"example.test/app@sha256:ééééééééééééé",
		"example.test/app@sha256:\xff" + strings.Repeat("a", 20),
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, image string) {
		got := model.ShortImage(image)
		if utf8.ValidString(image) && !utf8.ValidString(got) {
			t.Fatalf("ShortImage(%q) produced invalid UTF-8: %q", image, got)
		}
		if model.ShortImage(got) != got {
			t.Fatalf("ShortImage(%q) = %q is not idempotent: %q", image, got, model.ShortImage(got))
		}
		if _, digest, ok := strings.Cut(got, "@"); ok {
			if _, hex, ok := strings.Cut(digest, ":"); ok && utf8.RuneCountInString(hex) > 12 {
				t.Fatalf("ShortImage(%q) = %q left %d runes in digest", image, got, utf8.RuneCountInString(hex))
			}
		}
	})
}

func TestAppCheckAcceptsRollingAndRecreateOnAllContainers(t *testing.T) {
	vol := []model.Volume{{Name: "data", Path: "/data"}}
	for name, c := range map[string]model.Container{
		"no volumes default":            {Name: "web", Image: "nginx:1", Replicas: 1},
		"no volumes rolling":            {Name: "web", Image: "nginx:1", Replicas: 1, Strategy: model.StrategyRolling},
		"no volumes rolling replicas":   {Name: "web", Image: "nginx:1", Replicas: 3, Strategy: model.StrategyRolling},
		"no volumes recreate":           {Name: "web", Image: "nginx:1", Replicas: 1, Strategy: model.StrategyRecreate},
		"no volumes recreate replicas":  {Name: "web", Image: "nginx:1", Replicas: 3, Strategy: model.StrategyRecreate},
		"volumes default":               {Name: "db", Image: "postgres:17", Replicas: 1, Volumes: vol},
		"volumes rolling":               {Name: "db", Image: "postgres:17", Replicas: 1, Volumes: vol, Strategy: model.StrategyRolling},
		"volumes recreate":              {Name: "db", Image: "postgres:17", Replicas: 1, Volumes: vol, Strategy: model.StrategyRecreate},
	} {
		t.Run(name, func(t *testing.T) {
			app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{c}}
			if err := app.Check(); err != nil {
				t.Errorf("Check() = %v, want nil", err)
			}
		})
	}
}

func TestAppVolumes(t *testing.T) {
	for name, tc := range map[string]struct {
		app  model.App
		want []string
	}{
		"no containers": {
			app:  model.App{Project: "acme", Environment: "main", Name: "shop"},
			want: nil,
		},
		"no volumes": {
			app: model.App{
				Project: "acme", Environment: "main", Name: "shop",
				Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
			},
			want: nil,
		},
		"shared and distinct volumes sorted and deduplicated": {
			app: model.App{
				Project: "acme", Environment: "main", Name: "shop",
				Containers: []model.Container{
					{Name: "web", Image: "nginx:1", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/app/uploads"}, {Name: "cache", Path: "/cache"}}},
					{Name: "worker", Image: "worker:1", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/data/uploads"}, {Name: "assets", Path: "/assets"}}},
				},
			},
			want: []string{"assets", "cache", "uploads"},
		},
		"skips empty volume names": {
			app: model.App{
				Project: "acme", Environment: "main", Name: "shop",
				Containers: []model.Container{
					{Name: "web", Image: "nginx:1", Replicas: 1, Volumes: []model.Volume{{Name: "", Path: "/x"}, {Name: "data", Path: "/data"}}},
				},
			},
			want: []string{"data"},
		},
		"containers and cron jobs share and add volumes": {
			app: model.App{
				Project: "acme", Environment: "main", Name: "shop",
				Containers: []model.Container{
					{Name: "web", Image: "nginx:1", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/app/uploads"}}},
				},
				Cron: []model.Cron{
					{Name: "cleanup", Image: "nginx:1", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "uploads", Path: "/uploads"}, {Name: "reports", Path: "/reports"}}},
				},
			},
			want: []string{"reports", "uploads"},
		},
		"cron-only app volumes": {
			app: model.App{
				Project: "acme", Environment: "main", Name: "nightly",
				Cron: []model.Cron{
					{Name: "backup", Image: "alpine:3", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "", Path: "/x"}, {Name: "backups", Path: "/backups"}}},
				},
			},
			want: []string{"backups"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := tc.app.Volumes()
			if !slices.Equal(got, tc.want) {
				t.Errorf("Volumes() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAppCheckAcceptsSharedNestedAndMaxLengthVolumes(t *testing.T) {
	maxVol := strings.Repeat("v", 63)
	app := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{
			{
				Name: "web", Image: "nginx:1", Replicas: 1,
				Volumes: []model.Volume{
					{Name: "uploads", Path: "/srv/uploads"},
					{Name: "nested", Path: "/srv/uploads/sub"},
					{Name: maxVol, Path: "/max"},
				},
			},
			{
				Name: "worker", Image: "worker:1", Replicas: 1,
				Volumes: []model.Volume{
					{Name: "uploads", Path: "/var/work/uploads"},
				},
			},
			{
				Name: "sidecar", Image: "sidecar:1", Replicas: 1,
				Volumes: []model.Volume{
					{Name: "uploads", Path: "/srv/uploads"},
				},
			},
		},
	}
	if err := app.CheckFields(); err != nil {
		t.Fatalf("CheckFields() = %v, want nil", err)
	}
	if got, want := app.Volumes(), []string{"nested", "uploads", maxVol}; !slices.Equal(got, want) {
		t.Errorf("Volumes() = %q, want %q", got, want)
	}
}

func TestContainerRecreate(t *testing.T) {
	var zero model.Container
	if zero.Strategy != model.StrategyDefault {
		t.Fatalf("zero Container.Strategy = %d, want StrategyDefault (%d)", zero.Strategy, model.StrategyDefault)
	}
	if model.StrategyRolling == model.StrategyDefault || model.StrategyRecreate == model.StrategyDefault || model.StrategyRolling == model.StrategyRecreate {
		t.Fatalf("DeployStrategy constants collide: default=%d rolling=%d recreate=%d", model.StrategyDefault, model.StrategyRolling, model.StrategyRecreate)
	}
	vol := []model.Volume{{Name: "data", Path: "/data"}}
	for name, tc := range map[string]struct {
		c    model.Container
		want bool
	}{
		"no volumes default":  {model.Container{Name: "web"}, false},
		"no volumes rolling":  {model.Container{Name: "web", Strategy: model.StrategyRolling}, false},
		"no volumes recreate": {model.Container{Name: "web", Strategy: model.StrategyRecreate}, true},
		"no volumes negative": {model.Container{Name: "web", Strategy: model.DeployStrategy(-1)}, false},
		"no volumes unknown":  {model.Container{Name: "web", Strategy: model.DeployStrategy(3)}, false},
		"volumes default":     {model.Container{Name: "db", Volumes: vol}, true},
		"volumes rolling":     {model.Container{Name: "db", Volumes: vol, Strategy: model.StrategyRolling}, false},
		"volumes recreate":    {model.Container{Name: "db", Volumes: vol, Strategy: model.StrategyRecreate}, true},
		"volumes negative":    {model.Container{Name: "db", Volumes: vol, Strategy: model.DeployStrategy(-1)}, true},
		"volumes unknown":     {model.Container{Name: "db", Volumes: vol, Strategy: model.DeployStrategy(3)}, true},
	} {
		t.Run(name, func(t *testing.T) {
			if got := tc.c.Recreate(); got != tc.want {
				t.Errorf("Recreate() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestUserCloneDeepCopiesUserAndGroup(t *testing.T) {
	if (*model.User)(nil).Clone() != nil {
		t.Fatal("nil User.Clone() != nil")
	}
	uidOnly := &model.User{ID: 1000}
	gotUID := uidOnly.Clone()
	if gotUID == uidOnly || gotUID.ID != 1000 || gotUID.Group != nil {
		t.Fatalf("uid-only Clone() = %+v, want distinct copy of %+v", gotUID, uidOnly)
	}
	gotUID.ID = 0
	if uidOnly.ID != 1000 {
		t.Fatalf("mutating cloned UID changed original to %d", uidOnly.ID)
	}

	gid := int64(2000)
	withGroup := &model.User{ID: 1000, Group: &gid}
	gotGroup := withGroup.Clone()
	if gotGroup == withGroup || gotGroup.Group == nil || gotGroup.Group == withGroup.Group || *gotGroup.Group != 2000 {
		t.Fatalf("uid+gid Clone() = %+v, want deep copy of %+v", gotGroup, withGroup)
	}
	gotGroup.ID = 0
	*gotGroup.Group = 0
	if withGroup.ID != 1000 || *withGroup.Group != 2000 {
		t.Fatalf("mutating cloned User/Group changed original to %d:%d", withGroup.ID, *withGroup.Group)
	}
}

func TestStorageBackendNeverLogsOrSerializesCredentials(t *testing.T) {
	const secretVal = "super-secret-api-token-98765"
	const secretKey = "API_TOKEN"
	b := model.StorageBackend{
		Name:        "cloud",
		FS:          "ext4",
		Endpoint:    "https://api.example.test/v1",
		CA:          "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n",
		SecretHash:  "0123456789abcdef",
		Credentials: map[string]string{secretKey: secretVal},
	}
	cfg := model.StorageConfig{
		Default:  "cloud",
		Backends: []model.StorageBackend{b},
	}

	for name, out := range map[string]string{
		"String":        b.String(),
		"GoString":      b.GoString(),
		"fmt %v":        fmt.Sprintf("%v", b),
		"fmt %+v":       fmt.Sprintf("%+v", b),
		"fmt %#v":       fmt.Sprintf("%#v", b),
		"ptr fmt %+v":   fmt.Sprintf("%+v", &b),
		"cfg fmt %+v":   fmt.Sprintf("%+v", cfg),
		"cfg fmt %#v":   fmt.Sprintf("%#v", cfg),
	} {
		if strings.Contains(out, secretVal) || strings.Contains(out, secretKey) {
			t.Errorf("%s leaked credentials: %s", name, out)
		}
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	logger.Info("reconcile", "backend", b, "config", cfg)
	if strings.Contains(logBuf.String(), secretVal) || strings.Contains(logBuf.String(), secretKey) {
		t.Errorf("slog text leaked credentials: %s", logBuf.String())
	}

	var jsonLogBuf bytes.Buffer
	jsonLogger := slog.New(slog.NewJSONHandler(&jsonLogBuf, nil))
	jsonLogger.Info("reconcile", "backend", b, "config", cfg)
	if strings.Contains(jsonLogBuf.String(), secretVal) || strings.Contains(jsonLogBuf.String(), secretKey) {
		t.Errorf("slog json leaked credentials: %s", jsonLogBuf.String())
	}

	emptyVal := model.StorageBackend{Name: "cloud", Credentials: map[string]string{secretKey: ""}}
	if strings.Contains(emptyVal.String(), secretKey) || strings.Contains(emptyVal.GoString(), secretKey) {
		t.Errorf("empty-value credentials leaked key: %s / %s", emptyVal.String(), emptyVal.GoString())
	}
	var nilPtr *model.StorageBackend
	if got := fmt.Sprintf("%v", nilPtr); got != "<nil>" {
		t.Errorf("nil *StorageBackend fmt = %q, want <nil>", got)
	}

	nilCreds := model.StorageBackend{Name: "local"}
	if !strings.Contains(nilCreds.String(), "Credentials:<none>") || !strings.Contains(nilCreds.GoString(), "Credentials:nil") {
		t.Errorf("nil Credentials formatting = %s / %s", nilCreds.String(), nilCreds.GoString())
	}
	if cl := nilCreds.Clone(); cl.Credentials != nil {
		t.Errorf("Clone of nil Credentials = %v, want nil", cl.Credentials)
	}
	emptyCreds := model.StorageBackend{Name: "local", Credentials: map[string]string{}}
	if !strings.Contains(emptyCreds.String(), "Credentials:<none>") || !strings.Contains(emptyCreds.GoString(), "Credentials:map[string]string{}") {
		t.Errorf("empty Credentials formatting = %s / %s", emptyCreds.String(), emptyCreds.GoString())
	}
	if cl := emptyCreds.Clone(); cl.Credentials == nil || len(cl.Credentials) != 0 {
		t.Errorf("Clone of empty Credentials = %v, want empty non-nil map", cl.Credentials)
	}
	var emptyLogBuf bytes.Buffer
	slog.New(slog.NewTextHandler(&emptyLogBuf, nil)).Info("empty", "backend", nilCreds)
	if strings.Contains(emptyLogBuf.String(), "credentials=") || !strings.Contains(emptyLogBuf.String(), "has_ca=false") {
		t.Errorf("slog for nil Credentials = %s", emptyLogBuf.String())
	}

	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatalf("json.Marshal(StorageBackend): %v", err)
	}
	if strings.Contains(string(raw), secretVal) || strings.Contains(string(raw), secretKey) || strings.Contains(string(raw), "Credentials") {
		t.Errorf("json.Marshal(StorageBackend) serialized credentials: %s", raw)
	}

	rawCfg, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal(StorageConfig): %v", err)
	}
	if strings.Contains(string(rawCfg), secretVal) || strings.Contains(string(rawCfg), secretKey) {
		t.Errorf("json.Marshal(StorageConfig) serialized credentials: %s", rawCfg)
	}

	field, ok := reflect.TypeFor[model.StorageBackend]().FieldByName("Credentials")
	if !ok {
		t.Fatal("StorageBackend missing Credentials field")
	}
	if got := field.Tag.Get("json"); got != "-" {
		t.Errorf("Credentials json tag = %q, want \"-\"", got)
	}
	if got := field.Tag.Get("yaml"); got != "-" {
		t.Errorf("Credentials yaml tag = %q, want \"-\"", got)
	}

	cloned := b.Clone()
	cloned.Credentials[secretKey] = "mutated"
	if b.Credentials[secretKey] != secretVal {
		t.Errorf("mutating Clone().Credentials changed original to %q", b.Credentials[secretKey])
	}
}

func TestClusterStateAndVolumeSpecsHoldExpectedFields(t *testing.T) {
	state := model.ClusterState{
		Features: model.ClusterFeatures{MetricsServer: true},
		ACME: model.ACMEConfig{
			Email:  "ops@example.com",
			Server: "https://acme.example.test/dir",
			CA:     "pem",
		},
		Domain: "prod.example.com",
		Storage: []model.StorageState{
			{
				Name:       "local",
				FS:         "ext4",
				Endpoint:   "https://storage.example.test/v1",
				CA:         "ca-pem",
				SecretHash: "abcdef0123456789",
				Ready:      true,
				InUseBy:    []string{"acme/prod/shop/data"},
			},
		},
	}
	if !state.Features.MetricsServer || state.ACME.Email != "ops@example.com" || state.Domain != "prod.example.com" || len(state.Storage) != 1 || !state.Storage[0].Ready {
		t.Fatalf("unexpected ClusterState: %+v", state)
	}

	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		VolumeSpecs: []model.VolumeSpec{
			{Name: "uploads", Storage: "block", SizeBytes: 20 << 30, SizeRaw: "20Gi"},
		},
	}
	if len(app.VolumeSpecs) != 1 || app.VolumeSpecs[0].Name != "uploads" || app.VolumeSpecs[0].Storage != "block" || app.VolumeSpecs[0].SizeBytes != 20<<30 || app.VolumeSpecs[0].SizeRaw != "20Gi" {
		t.Fatalf("unexpected App.VolumeSpecs: %+v", app.VolumeSpecs)
	}
}

func TestModelIsStdlibOnlyAndProductFree(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{"k3s", "kubectl", "kubernetes", "docker", "traefik", "hetzner", "hcloud", "cert-manager", "namespace", "zot"}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, ".") {
				t.Errorf("%s imports non-stdlib package %q", name, p)
			}
		}
		lower := strings.ToLower(string(src))
		for _, word := range forbidden {
			if strings.Contains(lower, word) {
				t.Errorf("%s mentions product term %q", name, word)
			}
		}
	}
}

func TestStorageSecretHashMatchesNISTVector(t *testing.T) {
	if got, want := model.StorageSecretHash("abc"), "ba7816bf8f01cfea"; got != want {
		t.Errorf("StorageSecretHash(\"abc\") = %q, want %q", got, want)
	}
	if got, want := model.StorageSecretHash(""), "e3b0c44298fc1c14"; got != want {
		t.Errorf("StorageSecretHash(\"\") = %q, want %q", got, want)
	}
}

func testCAAndLeaf(t *testing.T, cn string, eku []x509.ExtKeyUsage, notBefore, notAfter time.Time) (caPEM, caKeyPEM, certPEM, keyPEM []byte) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caKeyDER, err := x509.MarshalECPrivateKey(caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           eku,
		BasicConstraintsValid: true,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: caKeyDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})
}

func TestRegistryTLSValidCloneAndRedaction(t *testing.T) {
	now := time.Now()
	caPEM, caKeyPEM, certPEM, keyPEM := testCAAndLeaf(t, "node", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, now.Add(-time.Hour), now.Add(time.Hour))
	otherCA, _, otherCert, otherKey := testCAAndLeaf(t, "node", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, now.Add(-time.Hour), now.Add(time.Hour))
	srvCA, _, srvCert, srvKey := testCAAndLeaf(t, "server", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, now.Add(-time.Hour), now.Add(time.Hour))
	expCA, _, expCert, expKey := testCAAndLeaf(t, "node", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, now.Add(-2*time.Hour), now.Add(-time.Hour))

	var nilTLS *model.RegistryTLS
	if nilTLS.Valid() {
		t.Error("nil RegistryTLS.Valid() = true")
	}
	if nilTLS.Clone() != nil {
		t.Error("nil RegistryTLS.Clone() != nil")
	}
	for name, tc := range map[string]*model.RegistryTLS{
		"empty":                  {},
		"whitespace":             {CACert: []byte(" \n"), ClientCert: []byte(" \n"), ClientKey: []byte(" \n")},
		"missing ca":             {ClientCert: certPEM, ClientKey: keyPEM},
		"missing cert":           {CACert: caPEM, ClientKey: keyPEM},
		"missing key":            {CACert: caPEM, ClientCert: certPEM},
		"non-pem":                {CACert: []byte("not-pem"), ClientCert: []byte("not-pem"), ClientKey: []byte("not-pem")},
		"trailing garbage in ca": {CACert: append(bytes.Clone(caPEM), []byte("garbage")...), ClientCert: certPEM, ClientKey: keyPEM},
		"non-ca leaf as ca":      {CACert: certPEM, ClientCert: certPEM, ClientKey: keyPEM},
		"mismatched pair":        {CACert: caPEM, ClientCert: certPEM, ClientKey: otherKey},
		"ca cert as client":      {CACert: caPEM, ClientCert: caPEM, ClientKey: caKeyPEM},
		"wrong ca":               {CACert: otherCA, ClientCert: certPEM, ClientKey: keyPEM},
		"server auth only":       {CACert: srvCA, ClientCert: srvCert, ClientKey: srvKey},
		"expired client":         {CACert: expCA, ClientCert: expCert, ClientKey: expKey},
		"foreign cert and key":   {CACert: caPEM, ClientCert: otherCert, ClientKey: otherKey},
	} {
		if tc.Valid() {
			t.Errorf("%s: Valid() = true", name)
		}
	}

	orig := &model.RegistryTLS{
		CACert:     caPEM,
		ClientCert: certPEM,
		ClientKey:  keyPEM,
	}
	if !orig.Valid() {
		t.Fatalf("orig.Valid() = false: %v", orig.Validate())
	}
	origCA := string(orig.CACert)
	origCert := string(orig.ClientCert)
	origKey := string(orig.ClientKey)
	cloned := orig.Clone()
	cloned.CACert[0] = 'X'
	cloned.ClientCert[0] = 'X'
	cloned.ClientKey[0] = 'X'
	if string(orig.CACert) != origCA || string(orig.ClientCert) != origCert || string(orig.ClientKey) != origKey {
		t.Error("Clone aliased backing slices")
	}

	sentinel := &model.RegistryTLS{
		CACert:     caPEM,
		ClientCert: certPEM,
		ClientKey:  []byte("SECRET-CLIENT-KEY-MATERIAL"),
	}
	sentinelVal := *sentinel
	var jsonBuf, textBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&jsonBuf, nil)).Info("node", "ptr", sentinel, "val", sentinelVal, "nil", nilTLS, "node", model.Node{Name: "n1", RegistryTLS: sentinel})
	slog.New(slog.NewTextHandler(&textBuf, nil)).Info("node", "ptr", sentinel, "val", sentinelVal, "nil", nilTLS, "node", model.Node{Name: "n1", RegistryTLS: sentinel})
	nodeJSON, err := json.Marshal(model.Node{Name: "n1", RegistryTLS: sentinel})
	if err != nil {
		t.Fatal(err)
	}
	nodeYAML, err := yaml.Marshal(model.Node{Name: "n1", RegistryTLS: sentinel})
	if err != nil {
		t.Fatal(err)
	}
	tlsJSON, err := json.Marshal(sentinel)
	if err != nil {
		t.Fatal(err)
	}
	tlsYAML, err := yaml.Marshal(sentinel)
	if err != nil {
		t.Fatal(err)
	}
	rendered := strings.Join([]string{
		fmt.Sprintf("%v", sentinel),
		fmt.Sprintf("%+v", sentinel),
		fmt.Sprintf("%#v", sentinel),
		fmt.Sprintf("%v", sentinelVal),
		fmt.Sprintf("%+v", sentinelVal),
		fmt.Sprintf("%#v", sentinelVal),
		fmt.Sprintf("%v %#v", nilTLS, nilTLS),
		fmt.Sprintf("%+v", model.Node{Name: "n1", RegistryTLS: sentinel}),
		jsonBuf.String(),
		textBuf.String(),
		string(nodeJSON),
		string(nodeYAML),
		string(tlsJSON),
		string(tlsYAML),
	}, "\n")
	if strings.Contains(rendered, "SECRET-CLIENT-KEY-MATERIAL") ||
		strings.Contains(rendered, fmt.Sprintf("%v", sentinel.ClientKey)) ||
		strings.Contains(rendered, fmt.Sprintf("%#v", sentinel.ClientKey)) ||
		strings.Contains(rendered, base64.StdEncoding.EncodeToString(sentinel.ClientKey)) {
		t.Fatalf("RegistryTLS leaked ClientKey:\n%s", rendered)
	}
	if !strings.Contains(fmt.Sprintf("%v", sentinelVal), "<redacted>") || !strings.Contains(fmt.Sprintf("%#v", sentinelVal), "<redacted>") {
		t.Fatalf("value RegistryTLS was not redacted: %v / %#v", sentinelVal, sentinelVal)
	}
	if strings.Contains(strings.ToLower(rendered), "panic") {
		t.Fatalf("typed-nil RegistryTLS panicked in slog:\n%s", rendered)
	}
	if !strings.Contains(jsonBuf.String(), `"nil":null`) || !strings.Contains(textBuf.String(), "nil=<nil>") {
		t.Fatalf("typed-nil RegistryTLS unexpected slog output:\njson: %s\ntext: %s", jsonBuf.String(), textBuf.String())
	}
	for label, raw := range map[string]string{
		"node json": string(nodeJSON),
		"node yaml": string(nodeYAML),
		"tls json":  string(tlsJSON),
		"tls yaml":  string(tlsYAML),
	} {
		if strings.Contains(raw, "BEGIN CERTIFICATE") || strings.Contains(raw, "RegistryTLS") || strings.Contains(raw, "CACert") {
			t.Errorf("%s did not omit RegistryTLS: %s", label, raw)
		}
	}
}
