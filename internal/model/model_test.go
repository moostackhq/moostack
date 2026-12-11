package model_test

import (
	"errors"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/model"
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

func TestCheckDefaultHostsRefusesAHostThatCantBeGivenAndNoOther(t *testing.T) {
	long := strings.Repeat("a", 59)
	asking := func(app, domain string, containers ...model.Container) model.App {
		return model.App{Name: app, Domain: domain, Containers: containers}
	}
	web := model.Container{Name: "web", Port: 80, DefaultHost: true}
	for name, c := range map[string]struct {
		app       model.App
		container string
		wantMsg   string
	}{
		"no container asks":                      {asking(long+"aaaa", "c1.example.com", model.Container{Name: "web"}), "", ""},
		"a container asks":                       {asking("shop", "c1.example.com", web), "", ""},
		"without a domain":                       {asking("shop", "", web), "", ""},
		"no port":                                {asking("shop", "", model.Container{Name: "web", DefaultHost: true}), "web", "give the port the container serves HTTP on too"},
		"negative port":                          {asking("shop", "", model.Container{Name: "web", Port: -1, DefaultHost: true}), "web", "give the port the container listens on, 1 to 65535"},
		"port over 65535":                        {asking("shop", "", model.Container{Name: "web", Port: 65536, DefaultHost: true}), "web", "give the port the container listens on, 1 to 65535"},
		"a label of 63 characters":               {asking(long, "", web), "", ""},
		"a label of 64 characters":               {asking(long+"a", "", web), "web", long + "a-web is longer than 63 characters; shorten the app's name or the container's"},
		"a host of 253 characters":               {asking("shop", strings.Repeat(strings.Repeat("d", 60)+".", 4)[:243]+"d", web), "", ""},
		"a host of 254 characters":               {asking("shop", strings.Repeat(strings.Repeat("d", 60)+".", 4)[:243]+"dd", web), "web", "shop-web under the cluster domain is longer than 253 characters; shorten the app's name or the container's"},
		"a domain that is no host name":          {asking("shop", "C1.example.com", web), "web", `"shop-web.C1.example.com" isn't a host name`},
		"a name with a dot, with a domain":       {asking("shop.c1", "example.com", web), "web", `"shop.c1-web" isn't one label of a host name`},
		"a name with a dot, without a domain":    {asking("shop.c1", "", web), "", ""},
		"a name that is no label, with a domain": {asking("sh_op", "c1.example.com", web), "web", `"sh_op-web.c1.example.com" isn't a host name`},
		"the host of another container":          {asking("shop", "c1.example.com", model.Container{Name: "api", Port: 80, Hosts: []string{"api.example.com", "shop-web.c1.example.com"}}, web), "web", "shop-web.c1.example.com is api's host already"},
		"its own host":                           {asking("shop", "c1.example.com", model.Container{Name: "web", Port: 80, Hosts: []string{"shop.example.com", "shop-web.c1.example.com"}, DefaultHost: true}), "web", "shop-web.c1.example.com is web's host already"},
		"that host, without a domain":            {asking("shop", "", model.Container{Name: "api", Port: 80, Hosts: []string{"shop-web.c1.example.com"}}, web), "", ""},
		"the second of two that ask":             {asking("shop", "", web, model.Container{Name: "api", DefaultHost: true}), "api", "give the port the container serves HTTP on too"},
	} {
		err := model.CheckDefaultHosts(c.app)
		if c.wantMsg == "" {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		var ve *model.ValidationError
		if !errors.As(err, &ve) || ve.Field != model.FieldDefaultHost || ve.Container != c.container || ve.Message != c.wantMsg {
			t.Errorf("%s: got %#v (%v), want FieldDefaultHost container=%q msg=%q", name, ve, err, c.container, c.wantMsg)
		}
		if strings.Contains(err.Error(), "default_host") {
			t.Errorf("%s: model error leaks YAML key syntax: %q", name, err.Error())
		}
	}
}

func FuzzCheckDefaultHosts(f *testing.F) {
	f.Add("shop", "web", "c1.example.com", "shop.example.com", 80)
	f.Add("shop", "web", "c1.example.com", "shop-web.c1.example.com", 80)
	f.Add("shop", "web", "", "shop.example.com", 80)
	f.Add("shop", "web", "c1.example.com", "", 0)
	f.Add("Shop", "web", "c1.example.com", "", 80)
	f.Add("shop", "web\n---", "c1.example.com", "", 80)
	f.Add("shop", "web", "c1.example.com`) || PathPrefix(`/", "", 80)
	f.Add("shop.c1", "web", "example.com", "", 80)
	f.Add(strings.Repeat("a", 60), "web", "c1.example.com", "", 80)
	f.Fuzz(func(t *testing.T, app, container, domain, customHost string, port int) {
		var hosts []string
		if customHost != "" {
			hosts = []string{customHost}
		}
		a := model.App{Name: app, Domain: domain, Containers: []model.Container{{Name: container, Port: port, Hosts: hosts, DefaultHost: true}}}
		if err := model.CheckDefaultHosts(a); err != nil {
			if strings.ContainsFunc(err.Error(), unicode.IsControl) {
				t.Fatalf("CheckDefaultHosts refusal holds a control character: %q", err)
			}
			return
		}
		if port < 1 || port > 65535 || len(app)+1+len(container) > 63 {
			t.Fatalf("the default host of %q's %q, with the port %d, is taken", app, container, port)
		}
		host := a.DefaultHost(a.Containers[0])
		if domain == "" {
			if host != "" {
				t.Fatalf("without a domain the default host is %q", host)
			}
			return
		}
		if slices.Contains(hosts, host) {
			t.Fatalf("CheckDefaultHosts accepted default host %q colliding with custom hosts %v", host, hosts)
		}
		if err := model.CheckHost(host); err != nil || host != app+"-"+container+"."+domain || strings.Contains(app+container, ".") {
			t.Fatalf("the default host %q is taken: %v", host, err)
		}
	})
}

func TestAppHostsReturnsCustomHostsThenDefaultHost(t *testing.T) {
	app := model.App{Name: "shop", Domain: "c1.example.com"}
	if got := app.Hosts(model.Container{Name: "worker"}); len(got) != 0 {
		t.Fatalf("Hosts(worker) = %v, want empty", got)
	}
	if got := app.Hosts(model.Container{Name: "empty", Hosts: []string{}}); len(got) != 0 {
		t.Fatalf("Hosts(empty) = %v, want empty", got)
	}
	if got := app.Hosts(model.Container{Name: "def", Port: 80, DefaultHost: true}); !slices.Equal(got, []string{"shop-def.c1.example.com"}) {
		t.Fatalf("Hosts(def) = %v, want [shop-def.c1.example.com]", got)
	}
	if got := app.Hosts(model.Container{Name: "blank", Port: 80, Hosts: []string{"", "shop.example.com", ""}}); !slices.Equal(got, []string{"shop.example.com"}) {
		t.Fatalf("Hosts(blank) = %v, want [shop.example.com]", got)
	}
	c := model.Container{Name: "web", Port: 80, Hosts: []string{"shop.example.com", "www.shop.example.com"}, DefaultHost: true}
	got := app.Hosts(c)
	want := []string{"shop.example.com", "www.shop.example.com", "shop-web.c1.example.com"}
	if !slices.Equal(got, want) {
		t.Fatalf("Hosts(web) = %v, want %v", got, want)
	}
	got[0] = "mutated.example.com"
	if c.Hosts[0] != "shop.example.com" {
		t.Fatalf("Hosts mutated c.Hosts: %v", c.Hosts)
	}
	app.Domain = ""
	if got := app.Hosts(c); !slices.Equal(got, []string{"shop.example.com", "www.shop.example.com"}) {
		t.Fatalf("Hosts(web, no domain) = %v, want custom hosts only", got)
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
		"empty hosts slice without port": func(a *model.App) {
			a.Containers[0].Port = 0
			a.Containers[0].Hosts = []string{}
		},
		"multiple hosts with port": func(a *model.App) {
			a.Containers[0].Hosts = []string{"shop.example.com", "www.shop.example.com"}
		},
		"healthcheck host with path and no custom hosts": func(a *model.App) {
			a.Containers[0].Healthcheck = &model.Healthcheck{Path: "/up", Host: "internal.example.com"}
		},
		"healthcheck host with path and custom hosts": func(a *model.App) {
			a.Containers[0].Hosts = []string{"shop.example.com", "www.shop.example.com"}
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
		"no containers":             {func(a *model.App) { a.Containers = nil }, model.FieldContainers, "", ""},
		"bad container name":        {func(a *model.App) { a.Containers[0].Name = "Web" }, model.FieldContainers, "", ""},
		"duplicate container":       {func(a *model.App) { a.Containers = append(a.Containers, model.Container{Name: "web", Image: "i"}) }, model.FieldContainers, "", ""},
		"bad secret key":            {func(a *model.App) { a.Secrets = map[string]string{"bad-key": "1"} }, model.FieldSecrets, "", ""},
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
		"negative port":             {func(a *model.App) { a.Containers[0].Port = -1 }, model.FieldPort, "web", ""},
		"port too high":             {func(a *model.App) { a.Containers[0].Port = 65536 }, model.FieldPort, "web", ""},
		"bad host":                     {func(a *model.App) { a.Containers[0].Hosts = []string{"a b"} }, model.FieldHosts, "web", ""},
		"bad second host":              {func(a *model.App) { a.Containers[0].Hosts = []string{"a.example.com", "a b"} }, model.FieldHosts, "web", ""},
		"empty host entry":             {func(a *model.App) { a.Containers[0].Hosts = []string{""} }, model.FieldHosts, "web", ""},
		"host without port":            {func(a *model.App) { a.Containers[0].Port = 0; a.Containers[0].Hosts = []string{"a.example.com"} }, model.FieldHosts, "web", ""},
		"duplicate host in container":  {func(a *model.App) { a.Containers[0].Hosts = []string{"a.example.com", "a.example.com"} }, model.FieldHosts, "web", ""},
		"duplicate host across app":    {func(a *model.App) { a.Containers[0].Hosts = []string{"a.example.com", "b.example.com"}; a.Containers = append(a.Containers, model.Container{Name: "api", Port: 80, Hosts: []string{"b.example.com"}}) }, model.FieldHosts, "api", ""},
		"default host without port": {func(a *model.App) { a.Containers[0].Port = 0; a.Containers[0].DefaultHost = true }, model.FieldDefaultHost, "web", ""},
		"zero replicas":             {func(a *model.App) { a.Containers[0].Replicas = 0 }, model.FieldReplicas, "web", ""},
		"negative replicas":         {func(a *model.App) { a.Containers[0].Replicas = -1 }, model.FieldReplicas, "web", ""},
		"bad env name":              {func(a *model.App) { a.Containers[0].Env = map[string]model.Value{"A=B": {Value: "1"}} }, model.FieldEnv, "web", ""},
		"missing secret ref":        {func(a *model.App) { a.Containers[0].Env = map[string]model.Value{"A": {Secret: "B"}} }, model.FieldEnv, "web", "A"},
		"value and secret both set": {func(a *model.App) { a.Secrets = map[string]string{"B": "1"}; a.Containers[0].Env = map[string]model.Value{"A": {Value: "x", Secret: "B"}} }, model.FieldEnv, "web", "A"},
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
		"bad cron name":             {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "Nightly", Schedule: "0 3 * * *", Command: model.Command{Command: []string{"a"}}}} }, model.FieldCron, "web", ""},
		"duplicate cron name":       {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Command: model.Command{Command: []string{"x"}}}, {Name: "a", Schedule: "0 4 * * *", Command: model.Command{Command: []string{"y"}}}} }, model.FieldCron, "web", "a"},
		"bad cron schedule":         {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "@daily", Command: model.Command{Command: []string{"x"}}}} }, model.FieldCronSchedule, "web", "a"},
		"cron schedule newline":     {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0\n3 * * *", Command: model.Command{Command: []string{"x"}}}} }, model.FieldCronSchedule, "web", "a"},
		"cron schedule tab":         {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0\t3 * * *", Command: model.Command{Command: []string{"x"}}}} }, model.FieldCronSchedule, "web", "a"},
		"cron schedule nbsp":        {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0\u00a03 * * *", Command: model.Command{Command: []string{"x"}}}} }, model.FieldCronSchedule, "web", "a"},
		"empty cron neither":        {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *"}} }, model.FieldCron, "web", "a"},
		"empty cron ep":             {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Command: model.Command{Entrypoint: []string{""}}}} }, model.FieldCronEntrypoint, "web", "a"},
		"empty cron cmd":            {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Command: model.Command{Command: []string{}}}} }, model.FieldCronCommand, "web", "a"},
		"cron negative uid":         {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Command: model.Command{Command: []string{"x"}, User: &model.User{ID: -1}}}} }, model.FieldCronUser, "web", "a"},
		"cron negative gid":         {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Command: model.Command{Command: []string{"x"}, User: &model.User{ID: 1, Group: new(int64(-1))}}}} }, model.FieldCronUser, "web", "a"},
		"cron uid over int32":       {func(a *model.App) { a.Containers[0].Cron = []model.Cron{{Name: "a", Schedule: "0 3 * * *", Command: model.Command{Command: []string{"x"}, User: &model.User{ID: math.MaxInt32 + 1}}}} }, model.FieldCronUser, "web", "a"},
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
			if ve.Field != tc.field || ve.Container != tc.cont || ve.Item != tc.item {
				t.Errorf("got %+v, want field=%v container=%q item=%q", ve, tc.field, tc.cont, tc.item)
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
		"secrets":             {model.ValidationError{Field: model.FieldSecrets, Message: "bad"}, "secrets: bad"},
		"containers":          {model.ValidationError{Field: model.FieldContainers, Message: "bad"}, "containers: bad"},
		"missing containers":  {model.ValidationError{Field: model.FieldContainers, Message: "the app has no containers", Missing: true}, "the app has no containers"},
		"image":               {model.ValidationError{Field: model.FieldImage, Container: "web", Message: "bad"}, "container web: image: bad"},
		"entrypoint":          {model.ValidationError{Field: model.FieldEntrypoint, Container: "web", Message: "bad"}, "container web: entrypoint: bad"},
		"command":             {model.ValidationError{Field: model.FieldCommand, Container: "web", Message: "bad"}, "container web: command: bad"},
		"user":                {model.ValidationError{Field: model.FieldUser, Container: "web", Message: "bad"}, "container web: user: bad"},
		"port":                {model.ValidationError{Field: model.FieldPort, Container: "web", Message: "bad"}, "container web: port: bad"},
		"hosts":               {model.ValidationError{Field: model.FieldHosts, Container: "web", Message: "bad"}, "container web: hosts: bad"},
		"default host":        {model.ValidationError{Field: model.FieldDefaultHost, Container: "web", Message: "bad"}, "container web: default host: bad"},
		"replicas":            {model.ValidationError{Field: model.FieldReplicas, Container: "web", Message: "bad"}, "container web: replicas: bad"},
		"env":                 {model.ValidationError{Field: model.FieldEnv, Container: "web", Item: "A", Message: "bad"}, "container web: env: A: bad"},
		"volumes":             {model.ValidationError{Field: model.FieldVolumes, Container: "web", Item: "data", Message: "bad"}, "container web: volumes: data: bad"},
		"strategy":            {model.ValidationError{Field: model.FieldStrategy, Container: "web", Message: "bad"}, "container web: strategy: bad"},
		"pre-start":           {model.ValidationError{Field: model.FieldPreStart, Container: "web", Message: "bad"}, "container web: pre-start: bad"},
		"pre-start entrypoint": {model.ValidationError{Field: model.FieldPreStartEntrypoint, Container: "web", Message: "bad"}, "container web: pre-start: entrypoint: bad"},
		"pre-start command":   {model.ValidationError{Field: model.FieldPreStartCommand, Container: "web", Message: "bad"}, "container web: pre-start: command: bad"},
		"pre-start user":      {model.ValidationError{Field: model.FieldPreStartUser, Container: "web", Message: "bad"}, "container web: pre-start: user: bad"},
		"cron":                {model.ValidationError{Field: model.FieldCron, Container: "web", Item: "nightly", Message: "bad"}, "container web: cron: nightly: bad"},
		"cron schedule":       {model.ValidationError{Field: model.FieldCronSchedule, Container: "web", Item: "nightly", Message: "bad"}, "container web: cron schedule: nightly: bad"},
		"cron entrypoint":     {model.ValidationError{Field: model.FieldCronEntrypoint, Container: "web", Item: "nightly", Message: "bad"}, "container web: cron entrypoint: nightly: bad"},
		"cron command":        {model.ValidationError{Field: model.FieldCronCommand, Container: "web", Item: "nightly", Message: "bad"}, "container web: cron command: nightly: bad"},
		"cron user":           {model.ValidationError{Field: model.FieldCronUser, Container: "web", Item: "nightly", Message: "bad"}, "container web: cron user: nightly: bad"},
		"healthcheck":         {model.ValidationError{Field: model.FieldHealthcheck, Container: "web", Message: "bad"}, "container web: healthcheck: bad"},
		"healthcheck path":    {model.ValidationError{Field: model.FieldHealthcheckPath, Container: "web", Message: "bad"}, "container web: healthcheck path: bad"},
		"healthcheck command": {model.ValidationError{Field: model.FieldHealthcheckCommand, Container: "web", Message: "bad"}, "container web: healthcheck command: bad"},
		"healthcheck host":    {model.ValidationError{Field: model.FieldHealthcheckHost, Container: "web", Message: "bad"}, "container web: healthcheck host: bad"},
		"stop delay":          {model.ValidationError{Field: model.FieldStopDelay, Container: "web", Message: "bad"}, "container web: stop delay: bad"},
		"control chars":       {model.ValidationError{Field: model.FieldEnv, Container: "w\x1b", Item: "a\nb", Message: "bad"}, `container "w\x1b": env: "a\nb": bad`},
	} {
		t.Run(name, func(t *testing.T) {
			if got := tc.ve.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}
}

func FuzzAppCheck(f *testing.F) {
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "shop.example.com", "www.shop.example.com", "api.example.com", "c1.example.com", true, 1, "A", "0 3 * * *", "/data", int64(33), int64(33), true, int(model.StrategyDefault), "/up", "health.example.com", "", false)
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "shop.example.com", "", "", "c1.example.com", true, 3, "A", "0 3 * * *", "/data", int64(33), int64(33), false, int(model.StrategyRecreate), "", "", "", false)
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "shop.example.com", "shop.example.com", "", "c1.example.com", true, 2, "A", "0 3 * * *", "/data", int64(33), int64(33), true, int(model.StrategyRolling), "/up", "", "", false)
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "shop.example.com", "", "shop.example.com", "c1.example.com", true, 1, "A", "0 3 * * *", "/data", int64(33), int64(33), false, int(model.StrategyDefault), "", "health.example.com", "ok", true)
	f.Add("acme", "main", "shop", "web", "nginx:1", 80, "shop-web.c1.example.com", "", "", "c1.example.com", true, 1, "A", "0 3 * * *", "/data", int64(33), int64(33), false, int(model.StrategyDefault), "", "", "", true)
	f.Add("Acme", "main", "1shop", "Web", "nginx\r", 0, "a b", "c d", "", "C1.example.com", true, -1, "1BAD", "0\n3 * * *", "/", int64(-1), int64(math.MaxInt32+1), true, -1, "up", "a b", "ok", false)
	f.Fuzz(func(t *testing.T, project, env, name, cname, image string, port int, host1, host2, siblingHost, domain string, defHost bool, replicas int, envKey, schedule, volPath string, uid, gid int64, hasVol bool, strategy int, hcPath, hcHost, hcCmd string, includeEmptyHost bool) {
		var volumes []model.Volume
		if hasVol {
			volumes = []model.Volume{{Name: cname, Path: volPath}}
		}
		var hosts []string
		if host1 != "" {
			hosts = append(hosts, host1)
		}
		if host2 != "" {
			hosts = append(hosts, host2)
		}
		if includeEmptyHost {
			hosts = append(hosts, "")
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
			Hosts:       hosts,
			DefaultHost: defHost,
			Replicas:    replicas,
			Env:         map[string]model.Value{envKey: {Secret: envKey}},
			Volumes:     volumes,
			Strategy:    model.DeployStrategy(strategy),
			PreStart:    &model.Command{Command: []string{"init"}, User: &model.User{ID: uid, Group: &gid}},
			Cron:        []model.Cron{{Name: cname, Schedule: schedule, Command: model.Command{Command: []string{"run"}, User: &model.User{ID: uid}}}},
			Healthcheck: hc,
		}}
		if siblingHost != "" {
			siblingName := "api"
			if cname == siblingName {
				siblingName = "other"
			}
			containers = append(containers, model.Container{
				Name:     siblingName,
				Image:    image,
				Port:     port,
				Hosts:    []string{siblingHost},
				Replicas: 1,
			})
		}
		app := model.App{
			Project:     project,
			Environment: env,
			Name:        name,
			Domain:      domain,
			Secrets:     map[string]string{envKey: "v"},
			Containers:  containers,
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
		if len(hosts) > 0 && port == 0 {
			t.Fatalf("App.Check accepted hosts %v without port", hosts)
		}
		seenHosts := map[string]bool{}
		for _, c := range containers {
			for _, h := range c.Hosts {
				if model.CheckHost(h) != nil {
					t.Fatalf("App.Check accepted invalid host %q", h)
				}
				if seenHosts[h] {
					t.Fatalf("App.Check accepted duplicate host %q", h)
				}
				seenHosts[h] = true
			}
			if dh := app.DefaultHost(c); dh != "" && seenHosts[dh] {
				t.Fatalf("App.Check accepted default host %q colliding with custom hosts", dh)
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
