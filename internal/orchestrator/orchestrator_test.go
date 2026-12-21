package orchestrator_test

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestReaderHasFiveReadOnlyMethodsEmbeddedInOrchestrator(t *testing.T) {
	readerType := reflect.TypeFor[orchestrator.Reader]()
	orchType := reflect.TypeFor[orchestrator.Orchestrator]()
	if !orchType.Implements(readerType) {
		t.Fatal("Orchestrator does not implement Reader")
	}
	var got []string
	for i := range readerType.NumMethod() {
		got = append(got, readerType.Method(i).Name)
	}
	want := []string{"Apps", "ContainerLogs", "Environments", "Nodes", "Running"}
	if !slices.Equal(got, want) {
		t.Errorf("Reader methods = %v, want %v", got, want)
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

func TestDefaultHostUnderIsTheLabelUnderTheDomainOrSaysWhyItCantBeServed(t *testing.T) {
	host, err := orchestrator.DefaultHostUnder("shop", "site", "c1.example.com")
	if err != nil || host != "shop-site.c1.example.com" {
		t.Errorf("DefaultHostUnder: %q, %v", host, err)
	}
	longest := strings.Repeat("a.", 121) + "a"
	if host, err := orchestrator.DefaultHostUnder("shop", "site", longest); err != nil || len(host) != 253 {
		t.Errorf("DefaultHostUnder of a host of 253 characters: %d characters, %v", len(host), err)
	}
	for why, c := range map[string]struct{ app, route, domain, want string }{
		"a label with a dot":            {"shop", "site.v2", "c1.example.com", `the default host of shop's site.v2: "shop-site.v2" isn't one label of a host name`},
		"a host of 254 characters":      {"shop", "sites", longest, "the default host of shop's sites: shop-sites under " + longest + " is longer than 253 characters; shorten the app's name or the route's, or give a shorter domain"},
		"a label of 64 characters":      {"shop", strings.Repeat("w", 59), "c1.example.com", `the default host of shop's ` + strings.Repeat("w", 59) + `: "shop-` + strings.Repeat("w", 59) + `.c1.example.com" isn't a host name`},
		"a label with a capital":        {"shop", "Site", "c1.example.com", `the default host of shop's Site: "shop-Site.c1.example.com" isn't a host name`},
		"a domain that is no host name": {"shop", "site", "c1..example.com", `the default host of shop's site: "shop-site.c1..example.com" isn't a host name`},
	} {
		host, err := orchestrator.DefaultHostUnder(c.app, c.route, c.domain)
		if err == nil || err.Error() != c.want || host != "" {
			t.Errorf("DefaultHostUnder with %s: %q, %v\nwant %s", why, host, err, c.want)
		}
	}
}

func TestDefaultHostServedNamesTheHostBothAppsAndWhatToDo(t *testing.T) {
	err := orchestrator.DefaultHostServed("shop", "site", "shop-site.c1.example.com", "blog")
	if want := "shop-site.c1.example.com, the default host of shop's site, is a host of blog already; give that host up or rename the route"; err.Error() != want {
		t.Errorf("DefaultHostServed: %v\nwant %s", err, want)
	}
}

func TestHostConflictErrorsReturnStructuredValidationErrorsForRoutes(t *testing.T) {
	for name, tc := range map[string]struct {
		err     error
		field   model.Field
		target  string
		wantMsg string
	}{
		"LabelTaken": {
			orchestrator.LabelTaken("site", "shop-site", "acme/prod/other", "web"),
			model.FieldRouteDefaultHost, "site",
			"route site: default host: shop-site is the default host of acme/prod/other's web already; rename the app or the route",
		},
		"DefaultHostTaken": {
			orchestrator.DefaultHostTaken("site", "shop-site.c1.example.com", "acme/prod/blog"),
			model.FieldRouteDefaultHost, "site",
			"route site: default host: shop-site.c1.example.com is a host of acme/prod/blog already; rename the app or the route",
		},
		"HostTaken": {
			orchestrator.HostTaken("site", "shop-site.c1.example.com", "acme/prod/shop", "site"),
			model.FieldRouteHost, "site",
			"route site: host: shop-site.c1.example.com is the default host of acme/prod/shop's site already; give another host",
		},
		"HostServed": {
			orchestrator.HostServed("site", "www.example.com", "acme/prod/blog"),
			model.FieldRouteHost, "site",
			"route site: host: www.example.com is a host of acme/prod/blog already; give another host",
		},
	} {
		var ve *model.ValidationError
		if !errors.As(tc.err, &ve) || ve.Field != tc.field || ve.Target != tc.target {
			t.Errorf("%s: got %#v (%T), want ValidationError field=%v target=%q", name, tc.err, tc.err, tc.field, tc.target)
		}
		if got := tc.err.Error(); got != tc.wantMsg {
			t.Errorf("%s = %q, want %q", name, got, tc.wantMsg)
		}
	}
}

func TestAppTakenNamesBothApps(t *testing.T) {
	other := model.AppRef{Project: "acme-eu", Environment: "prod", Name: "web"}
	app := model.AppRef{Project: "acme", Environment: "eu-prod", Name: "web"}
	got := orchestrator.AppTaken(other, app).Error()
	want := "the cluster has acme-eu/prod/web, named as acme/eu-prod/web is; name the project, the environment or the app otherwise"
	if got != want {
		t.Errorf("AppTaken = %q, want %q", got, want)
	}
}

func FuzzADeployAndADomainTakeTheSameDefaultHosts(f *testing.F) {
	f.Add("shop", "site", "c1.example.com")
	f.Add("shop.c1", "site", "example.com")
	f.Add("Shop", "site", "c1.example.com")
	f.Add("shop", "site", "c1..example.com")
	f.Add(strings.Repeat("a", 63), "site", "c1.example.com")
	f.Add("shop", "site", strings.Repeat("a.", 126)+"a")
	f.Fuzz(func(t *testing.T, app, route, domain string) {
		if domain == "" {
			return
		}
		deployed := model.App{Name: app, Domain: domain, Routes: []model.Route{{Name: route, DefaultHost: true}}}
		byDeploy := model.CheckDefaultHosts(deployed)
		host, byDomain := orchestrator.DefaultHostUnder(app, route, domain)
		if (byDeploy == nil) != (byDomain == nil) {
			t.Fatalf("%q's %q under %q: CheckDefaultHosts says %v, DefaultHostUnder %v", app, route, domain, byDeploy, byDomain)
		}
		if byDomain == nil && host != deployed.RouteHost(deployed.Routes[0]) {
			t.Fatalf("%q's %q under %q: DefaultHostUnder gives %q, the app's default host is %q", app, route, domain, host, deployed.RouteHost(deployed.Routes[0]))
		}
	})
}

func TestWithLockAndIsLockLost(t *testing.T) {
	t.Parallel()
	base := context.Background()
	if orchestrator.LockLost(base) != nil {
		t.Fatal("LockLost(background) != nil")
	}
	if orchestrator.LockLost(orchestrator.WithLock(base, nil)) != nil {
		t.Fatal("WithLock(ctx, nil) returned non-nil channel")
	}

	lost := make(chan struct{})
	ctx := orchestrator.WithLock(base, lost)
	if orchestrator.LockLost(ctx) != lost {
		t.Fatal("LockLost did not return attached channel")
	}
	detached := context.WithoutCancel(ctx)
	if orchestrator.LockLost(detached) != lost {
		t.Fatal("LockLost did not survive context.WithoutCancel")
	}
	if orchestrator.IsLockLost(ctx, nil) {
		t.Fatal("IsLockLost true while channel open")
	}
	otherErr := errors.New("other")
	if orchestrator.IsLockLost(ctx, otherErr) {
		t.Fatal("IsLockLost true for unrelated error")
	}
	if !orchestrator.IsLockLost(ctx, orchestrator.ErrLockLost) {
		t.Fatal("IsLockLost false for ErrLockLost error")
	}

	cancelCtx, cancel := context.WithCancelCause(base)
	cancel(orchestrator.ErrLockLost)
	if !orchestrator.IsLockLost(cancelCtx, otherErr) {
		t.Fatal("IsLockLost false for ErrLockLost context cause")
	}

	otherCancelCtx, cancelOther := context.WithCancelCause(ctx)
	cancelOther(otherErr)
	if orchestrator.IsLockLost(otherCancelCtx, otherErr) {
		t.Fatal("IsLockLost true for unrelated cancel cause with open channel")
	}
	close(lost)
	if !orchestrator.IsLockLost(otherCancelCtx, otherErr) {
		t.Fatal("IsLockLost false after lock channel closed")
	}
	if !orchestrator.IsLockLost(detached, nil) {
		t.Fatal("IsLockLost false on WithoutCancel after lock channel closed")
	}
}

func TestOrchestratorPortExposesClusterReconcileMethodsAndCapabilities(t *testing.T) {
	caps := orchestrator.Capabilities{
		MetricsServer: true,
		StorageProviders: []model.StorageProviderSpec{
			{Name: "local", BuiltIn: true},
		},
	}
	if !caps.MetricsServer || len(caps.StorageProviders) != 1 || caps.StorageProviders[0].Name != "local" || !caps.StorageProviders[0].BuiltIn {
		t.Fatalf("unexpected Capabilities: %+v", caps)
	}

	orchType := reflect.TypeFor[orchestrator.Orchestrator]()
	readerType := reflect.TypeFor[orchestrator.Reader]()
	for _, name := range []string{
		"App", "Capabilities", "ClusterState", "ReconcileACME", "ReconcileFeatures", "ReconcileStorage",
		"CreateJoinToken", "DeleteJoinToken", "ReconcileNodeIsolation", "ReconcileNodeCertificates",
		"DrainNode", "UncordonNode", "DeleteNode", "WaitNodeReady", "NodeVolumes",
		"JoinNode", "RenderWorkerJoinScript", "RenderWorkerJoinPayload", "NodeUninstallCommand", "ServerTLSCA",
	} {
		if _, ok := orchType.MethodByName(name); !ok {
			t.Errorf("Orchestrator missing method %s", name)
		}
		if _, ok := readerType.MethodByName(name); ok {
			t.Errorf("Reader must not expose %s", name)
		}
	}
}

func TestOrchestratorPortIsProductFree(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"k3s", "k8s", "kube", "kubectl", "kubernetes", "docker", "traefik", "cert-manager", "namespace",
		"hetzner", "hcloud", "digitalocean", "linode", "vultr", "scaleway",
		"csi", "storageclass", "persistentvolume", "volumeattachment", "statefulset", "daemonset", "local-path",
	}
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
			if strings.Contains(p, ".") && p != "github.com/moostackhq/moostack/internal/model" {
				t.Errorf("%s imports forbidden package %q", name, p)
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

func TestWithLockChainsParentAndChildLocksSynchronously(t *testing.T) {
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	parentLost := make(chan struct{})
	childLost := make(chan struct{})

	parentCtx := orchestrator.WithLock(baseCtx, parentLost)
	childCtx := orchestrator.WithLock(parentCtx, childLost)

	if orchestrator.IsLockLost(childCtx, nil) {
		t.Fatal("IsLockLost = true before any lock closed")
	}

	close(parentLost)
	if !orchestrator.IsLockLost(childCtx, context.Canceled) {
		t.Fatal("IsLockLost(childCtx) = false after parent lock closed")
	}
	select {
	case <-orchestrator.LockLost(childCtx):
	case <-time.After(time.Second):
		t.Fatal("LockLost(childCtx) did not close after parent lock closed")
	}

	base2Ctx, cancelBase2 := context.WithCancel(context.Background())
	defer cancelBase2()
	parent2Lost := make(chan struct{})
	child2Lost := make(chan struct{})
	parent2Ctx := orchestrator.WithLock(base2Ctx, parent2Lost)
	child2Ctx := orchestrator.WithLock(parent2Ctx, child2Lost)

	close(child2Lost)
	if !orchestrator.IsLockLost(child2Ctx, nil) {
		t.Fatal("IsLockLost(child2Ctx) = false after child lock closed")
	}
	select {
	case <-orchestrator.LockLost(child2Ctx):
	case <-time.After(time.Second):
		t.Fatal("LockLost(child2Ctx) did not close after child lock closed")
	}
	if orchestrator.IsLockLost(parent2Ctx, nil) {
		t.Fatal("IsLockLost(parent2Ctx) = true after only child lock closed")
	}
}
