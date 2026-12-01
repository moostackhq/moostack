package orchestrator_test

import (
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestCheckHostTakesHostNamesUpTo253Characters(t *testing.T) {
	longest := strings.Repeat(strings.Repeat("a", 49)+".", 5) + "com"
	if len(longest) != 253 {
		t.Fatalf("the test's longest host has %d characters", len(longest))
	}
	for _, host := range []string{"console.c1.example.com", "a", "a-1.b", "1a.2b", strings.Repeat("a", 63) + ".example.com", longest} {
		if err := orchestrator.CheckHost(host); err != nil {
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
		if err := orchestrator.CheckHost(host); err == nil || !strings.Contains(err.Error(), "isn't a host name") {
			t.Errorf("CheckHost of %s: %v, want a refusal", name, err)
		}
	}
	if err := orchestrator.CheckHost(strings.Repeat("\x1b[31m", 1<<17)); err == nil || len(err.Error()) > 1400 || strings.Contains(err.Error(), "\x1b") {
		t.Errorf("CheckHost of a megabyte of escapes: an error of %d bytes, want a short one without them", len(err.Error()))
	}
}

func TestANoCertificateErrorNamesEachHostWithWhyOrderedByHost(t *testing.T) {
	err := &orchestrator.NoCertificateError{Why: map[string]string{}}
	var want []string
	for _, host := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		err.Why[host+".example.com"] = "the challenge is pending"
		want = append(want, host+".example.com has no certificate yet: the challenge is pending")
	}
	if want := strings.Join(want, "; "); err.Error() != want {
		t.Errorf("the error is %q, want %q", err.Error(), want)
	}
}

// A host that is taken is lowercase letters, digits, hyphens and dots.
func FuzzCheckHost(f *testing.F) {
	for _, host := range []string{"console.c1.example.com", "a", "A", "a_b", "a..b", "-a", "a-", "a.b.", "a b", "a`b", "a\nb", ""} {
		f.Add(host)
	}
	f.Fuzz(func(t *testing.T, host string) {
		if orchestrator.CheckHost(host) != nil {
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

func TestCheckDefaultHostsRefusesAHostThatCantBeGivenAndNoOther(t *testing.T) {
	long := strings.Repeat("a", 59)
	asking := func(app, domain string, containers ...model.Container) model.App {
		return model.App{Name: app, Domain: domain, Containers: containers}
	}
	web := model.Container{Name: "web", Port: 80, DefaultHost: true}
	for name, c := range map[string]struct {
		app  model.App
		want string
	}{
		"no container asks":                      {asking(long+"aaaa", "c1.example.com", model.Container{Name: "web"}), ""},
		"a container asks":                       {asking("shop", "c1.example.com", web), ""},
		"without a domain":                       {asking("shop", "", web), ""},
		"no port":                                {asking("shop", "", model.Container{Name: "web", DefaultHost: true}), "containers: web: default_host: the container has no port"},
		"a label of 63 characters":               {asking(long, "", web), ""},
		"a label of 64 characters":               {asking(long+"a", "", web), "containers: web: default_host: " + long + "a-web is longer than 63 characters; shorten the app's name or the container's"},
		"a host of 253 characters":               {asking("shop", strings.Repeat(strings.Repeat("d", 60)+".", 4)[:243]+"d", web), ""},
		"a host of 254 characters":               {asking("shop", strings.Repeat(strings.Repeat("d", 60)+".", 4)[:243]+"dd", web), "containers: web: default_host: shop-web under the cluster domain is longer than 253 characters; shorten the app's name or the container's"},
		"a domain that is no host name":          {asking("shop", "C1.example.com", web), `containers: web: default_host: "shop-web.C1.example.com" isn't a host name`},
		"a name with a dot, with a domain":       {asking("shop.c1", "example.com", web), `containers: web: default_host: "shop.c1-web" isn't one label of a host name`},
		"a name with a dot, without a domain":    {asking("shop.c1", "", web), ""},
		"a name that is no label, with a domain": {asking("sh_op", "c1.example.com", web), `containers: web: default_host: "sh_op-web.c1.example.com" isn't a host name`},
		"the host of another container":          {asking("shop", "c1.example.com", model.Container{Name: "api", Port: 80, Host: "shop-web.c1.example.com"}, web), "containers: web: default_host: shop-web.c1.example.com is api's host already"},
		"its own host":                           {asking("shop", "c1.example.com", model.Container{Name: "web", Port: 80, Host: "shop-web.c1.example.com", DefaultHost: true}), "containers: web: default_host: shop-web.c1.example.com is web's host already"},
		"that host, without a domain":            {asking("shop", "", model.Container{Name: "api", Port: 80, Host: "shop-web.c1.example.com"}, web), ""},
		"the second of two that ask":             {asking("shop", "", web, model.Container{Name: "api", DefaultHost: true}), "containers: api: default_host: the container has no port"},
	} {
		err := orchestrator.CheckDefaultHosts(c.app)
		if c.want == "" && err != nil || c.want != "" && (err == nil || err.Error() != c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
}

// The default host of an app that is taken, under a domain, is a host
// name whose first label is the app's name, a hyphen and the
// container's.
func FuzzCheckDefaultHosts(f *testing.F) {
	f.Add("shop", "web", "c1.example.com", 80)
	f.Add("shop", "web", "", 80)
	f.Add("shop", "web", "c1.example.com", 0)
	f.Add("Shop", "web", "c1.example.com", 80)
	f.Add("shop", "web\n---", "c1.example.com", 80)
	f.Add("shop", "web", "c1.example.com`) || PathPrefix(`/", 80)
	f.Add("shop.c1", "web", "example.com", 80)
	f.Add(strings.Repeat("a", 60), "web", "c1.example.com", 80)
	f.Fuzz(func(t *testing.T, app, container, domain string, port int) {
		a := model.App{Name: app, Domain: domain, Containers: []model.Container{{Name: container, Port: port, DefaultHost: true}}}
		if orchestrator.CheckDefaultHosts(a) != nil {
			return
		}
		if port == 0 || len(app)+1+len(container) > 63 {
			t.Fatalf("the default host of %q's %q, with the port %d, is taken", app, container, port)
		}
		host := a.DefaultHost(a.Containers[0])
		if domain == "" {
			if host != "" {
				t.Fatalf("without a domain the default host is %q", host)
			}
			return
		}
		if err := orchestrator.CheckHost(host); err != nil || host != app+"-"+container+"."+domain || strings.Contains(app+container, ".") {
			t.Fatalf("the default host %q is taken: %v", host, err)
		}
	})
}

func TestDefaultHostUnderIsTheLabelUnderTheDomainOrSaysWhyItCantBeServed(t *testing.T) {
	host, err := orchestrator.DefaultHostUnder("shop", "web", "c1.example.com")
	if err != nil || host != "shop-web.c1.example.com" {
		t.Errorf("DefaultHostUnder: %q, %v", host, err)
	}
	longest := strings.Repeat("a.", 121) + "ab"
	if host, err := orchestrator.DefaultHostUnder("shop", "web", longest); err != nil || len(host) != 253 {
		t.Errorf("DefaultHostUnder of a host of 253 characters: %d characters, %v", len(host), err)
	}
	for why, c := range map[string]struct{ app, container, domain, want string }{
		"a label with a dot":            {"shop", "web.v2", "c1.example.com", `the default host of shop's web.v2: "shop-web.v2" isn't one label of a host name`},
		"a host of 254 characters":      {"shop", "webs", longest, "the default host of shop's webs: shop-webs under " + longest + " is longer than 253 characters; shorten the app's name or the container's, or give a shorter domain"},
		"a label of 64 characters":      {"shop", strings.Repeat("w", 59), "c1.example.com", `the default host of shop's ` + strings.Repeat("w", 59) + `: "shop-` + strings.Repeat("w", 59) + `.c1.example.com" isn't a host name`},
		"a label with a capital":        {"shop", "Web", "c1.example.com", `the default host of shop's Web: "shop-Web.c1.example.com" isn't a host name`},
		"a domain that is no host name": {"shop", "web", "c1..example.com", `the default host of shop's web: "shop-web.c1..example.com" isn't a host name`},
	} {
		host, err := orchestrator.DefaultHostUnder(c.app, c.container, c.domain)
		if err == nil || err.Error() != c.want || host != "" {
			t.Errorf("DefaultHostUnder with %s: %q, %v\nwant %s", why, host, err, c.want)
		}
	}
}

func TestDefaultHostServedNamesTheHostBothAppsAndWhatToDo(t *testing.T) {
	err := orchestrator.DefaultHostServed("shop", "web", "shop-web.c1.example.com", "blog")
	if want := "shop-web.c1.example.com, the default host of shop's web, is a host of blog already; give that host up or rename the container"; err.Error() != want {
		t.Errorf("DefaultHostServed: %v\nwant %s", err, want)
	}
}

func FuzzADeployAndADomainTakeTheSameDefaultHosts(f *testing.F) {
	f.Add("shop", "web", "c1.example.com")
	f.Add("shop.c1", "web", "example.com")
	f.Add("Shop", "web", "c1.example.com")
	f.Add("shop", "web", "c1..example.com")
	f.Add(strings.Repeat("a", 63), "web", "c1.example.com")
	f.Add("shop", "web", strings.Repeat("a.", 126)+"a")
	f.Fuzz(func(t *testing.T, app, container, domain string) {
		if domain == "" {
			return
		}
		deployed := model.App{Name: app, Domain: domain, Containers: []model.Container{{Name: container, Port: 80, DefaultHost: true}}}
		byDeploy := orchestrator.CheckDefaultHosts(deployed)
		host, byDomain := orchestrator.DefaultHostUnder(app, container, domain)
		if (byDeploy == nil) != (byDomain == nil) {
			t.Fatalf("%q's %q under %q: CheckDefaultHosts says %v, DefaultHostUnder %v", app, container, domain, byDeploy, byDomain)
		}
		if byDomain == nil && host != deployed.DefaultHost(deployed.Containers[0]) {
			t.Fatalf("%q's %q under %q: DefaultHostUnder gives %q, the app's default host is %q", app, container, domain, host, deployed.DefaultHost(deployed.Containers[0]))
		}
	})
}
