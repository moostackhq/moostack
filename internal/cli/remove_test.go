package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/random"
	ggcrremote "github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/terminal"
)

func removing(t *testing.T, c *fakeCluster, home string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errs bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &out, &errs
	err = New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod", "deploy", "--remove", "-y"}, args...))
	return out.String(), errs.String(), err
}

func TestDeployRemove(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, twoHosts)
	mustRun(t, c, home, "deploy")

	before := len(c.orch.made(""))
	stdout, stderr, err := removing(t, c, home)
	if err != nil {
		t.Errorf("deploy --remove: %v", err)
	}
	golden(t, "remove.stdout.golden", stdout)
	golden(t, "remove.stderr.golden", stderr)
	if calls, want := c.orch.made("")[before:], []string{"Apps", "Apps", "Remove web"}; !slices.Equal(calls, want) {
		t.Errorf("the calls to the orchestrator were %q, want %q", calls, want)
	}
	if _, found := c.apps["web"]; found || c.locked {
		t.Errorf("after the removal the app is there: %t, and the lock held: %t", found, c.locked)
	}

	mustRun(t, c, home, "deploy")
	if stdout, _, err := removing(t, c, home, "prod"); err != nil || stdout != "Removed web from prod\n" {
		t.Errorf("deploy --remove prod: %v, printed %q", err, stdout)
	}
	if _, found := c.apps["web"]; found {
		t.Error("web is still there after a removal that names its environment")
	}
}

func TestDeployRemoveUsesActiveClusterOrCFlagAndRefusesClusterInDeployFile(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, twoHosts)
	os.WriteFile("deploy.staging.yaml", []byte("cluster: nowhere\n"), 0o644)
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
		return out.String(), err
	}
	if out, err := run("deploy", "-y"); err != nil {
		t.Fatalf("deploy: %v\n%s", err, out)
	}
	if out, err := run("deploy", "--remove", "staging"); err == nil || !strings.Contains(err.Error(), "deploy.staging.yaml: cluster:") {
		t.Errorf("deploy --remove staging with cluster key: %v, want cluster refusal\n%s", err, out)
	}
	if out, err := run("-c", "nowhere", "deploy", "--remove"); err == nil || !strings.Contains(err.Error(), "there is no cluster directory at") || !strings.Contains(err.Error(), "nowhere") {
		t.Errorf("-c nowhere deploy --remove: %v, want missing cluster dir\n%s", err, out)
	}
	if _, found := c.apps["web"]; !found {
		t.Fatal("a refused removal removed the app from prod's cluster")
	}
	if out, err := run("deploy", "--remove", "-y"); err != nil || !strings.HasSuffix(out, "Removed web from prod\n") {
		t.Errorf("deploy --remove: %v\n%s", err, out)
	}
	if _, found := c.apps["web"]; found {
		t.Error("web is still there after its removal")
	}
}

func TestDeployRemoveRefusesWhatIsNoAppBeforeItRemovesAnything(t *testing.T) {
	c, home := deployingProd(t)
	web := webApp(t)
	t.Chdir(web)
	mustRun(t, c, home, "deploy")
	other := t.TempDir()
	writeApp(t, other, "name: other\n")
	var transcript strings.Builder
	for _, tc := range []struct {
		in      string
		args    []string
		want    string
		reached bool
	}{
		{other, nil, "there is no app other on prod", true},
		{other, []string{"prod"}, "there is no app other on prod", true},
		{web, []string{""}, "the environment named is empty", false},
		{web, []string{"staging"}, "there is no deploy.staging.yaml here", false},
		{web, []string{"web"}, "there is no deploy.web.yaml here", false},
		{web, []string{"Web;rm"}, `environment: "Web;rm" may hold only lowercase letters, digits and hyphens`, false},
		{web, []string{"../prod"}, `environment: "../prod" may hold only lowercase letters, digits and hyphens`, false},
		{home, nil, "there is no deploy.yaml here; run mooctl deploy --remove in the app's directory", false},
		{home, []string{"prod"}, "there is no deploy.yaml here; run mooctl deploy --remove in the app's directory", false},
		{web, []string{"prod", "staging"}, "mooctl deploy takes 1 argument, not 2; see --help", false},
	} {
		t.Chdir(tc.in)
		before := len(c.orch.made(""))
		stdout, stderr, err := removing(t, c, home, tc.args...)
		if err == nil || err.Error() != tc.want {
			t.Errorf("deploy --remove %q: %v, want %q", tc.args, err, tc.want)
		}
		fmt.Fprintf(&transcript, "# in %s\n$ mooctl deploy --remove %s\n%sError: %v\n", map[string]string{other: "an app that isn't on the cluster", web: "an app on the cluster", home: "no app's directory"}[tc.in], typed(tc.args), stderr, err)
		var want []string
		said := ""
		if tc.reached {
			want = []string{"Apps"}
			said = "Connecting to prod...\n"
		}
		if stdout != "" || stderr != said {
			t.Errorf("deploy --remove %q printed %q on stdout and %q on stderr, want %q there", tc.args, stdout, stderr, said)
		}
		if calls := c.orch.made("")[before:]; !slices.Equal(calls, want) {
			t.Errorf("deploy --remove %q made the calls %q, want %q", tc.args, calls, want)
		}
	}
	if _, found := c.apps["web"]; !found || c.locked {
		t.Errorf("after the refusals web is there: %t, and the lock held: %t", found, c.locked)
	}
	golden(t, "remove-refusals.golden", transcript.String())
}

func TestRemovingAnAppThatIsntThereAsksTheRegistryNothing(t *testing.T) {
	c, home := deployingProd(t)
	web := webApp(t)
	t.Chdir(web)
	mustRun(t, c, home, "deploy")
	var requests atomic.Int32
	images := ggcrregistry.New(ggcrregistry.Logger(log.New(io.Discard, "", 0)))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		images.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	c.registry = server.Listener.Addr().String()
	inAppNamed(t, "other")
	if _, _, err := removing(t, c, home, "prod"); err == nil || err.Error() != "there is no app other on prod" {
		t.Fatalf("deploy --remove of other: %v", err)
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("the removal of an app that isn't there made %d requests to the registry", n)
	}
	t.Chdir(web)
	if _, _, err := removing(t, c, home, "prod"); err != nil || requests.Load() == 0 {
		t.Errorf("deploy --remove of web: %v, with %d requests to the registry", err, requests.Load())
	}
}

func TestARemovalWhoseLockIsLostWhileItLooksForTheAppRemovesNothing(t *testing.T) {
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	mustRun(t, c, home, "deploy")
	c.orch.onApps = func() {
		c.mu.Lock()
		locked := c.locked
		c.mu.Unlock()
		if !locked {
			return
		}
		c.lock.Close()
		time.Sleep(100 * time.Millisecond)
	}
	stdout, stderr, err := removing(t, c, home, "prod")
	if err == nil || stdout != "" || !strings.HasSuffix(stderr, "Checking prod...\n") {
		t.Errorf("deploy --remove: %v, printed %q and %q, want a failure at Checking", err, stdout, stderr)
	}
	if calls := c.orch.made("Remove"); len(calls) != 0 || c.apps["web"] == nil {
		t.Errorf("the removal went on without its lock, by the calls %q", calls)
	}
}

func TestARemoveThatCantReachTheRegistryRemovesNothing(t *testing.T) {
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	mustRun(t, c, home, "deploy")
	registry := c.registry
	c.registry = ""
	if out, err := onFake(t, c, home, "deploy", "--remove", "prod"); err == nil {
		t.Fatalf("--remove passed without the registry:\n%s", out)
	}
	if _, found := c.apps["web"]; !found || len(c.orch.made("Remove")) != 0 {
		t.Fatalf("web went though its images stayed, by the calls %q", c.orch.made("Remove"))
	}
	c.registry = registry
	mustRun(t, c, home, "deploy", "--remove", "prod")
	if _, found := c.apps["web"]; found {
		t.Error("the rerun left web")
	}
}

func TestARemovalThatFailsOnTheClusterSaysWhyAndRunAgainFinishes(t *testing.T) {
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	mustRun(t, c, home, "deploy")
	c.orch.Fail("Remove", errors.New("removing web: it is still there"))
	stdout, stderr, err := removing(t, c, home, "prod")
	if err == nil || err.Error() != "removing web: it is still there" {
		t.Errorf("deploy --remove: %v, want the orchestrator's error", err)
	}
	wantStderr := "Connecting to prod...\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: web\n  Volumes deleted: none\n  Registry images removed: none\nChecking prod...\nRemoving web from prod...\n"
	if stdout != "" || stderr != wantStderr || c.locked {
		t.Errorf("the failed removal printed %q on stdout and %q on stderr, and holds the lock: %t", stdout, stderr, c.locked)
	}
	c.orch.Fail("Remove", nil)
	if stdout, _, err := removing(t, c, home, "prod"); err != nil || stdout != "Removed web from prod\n" {
		t.Errorf("deploy --remove again: %v, printed %q", err, stdout)
	}

	mustRun(t, c, home, "deploy")
	c.orch.Fail("Apps", errors.New("the connection is lost"))
	if _, stderr, err := removing(t, c, home, "prod"); err == nil || err.Error() != "looking for web: the connection is lost" || stderr != "Connecting to prod...\n" {
		t.Errorf("deploy --remove with the apps unread: %v, printed %q", err, stderr)
	}
	c.orch.Fail("Apps", nil)
	c.orch.Fail("Remove", orchestrator.ErrNoApp)
	if stdout, _, err := removing(t, c, home, "prod"); err == nil || err.Error() != "there is no app web on prod" || stdout != "" {
		t.Errorf("deploy --remove of an app gone meanwhile: %v, printed %q", err, stdout)
	}
}

func TestARemovalWhoseLockIsLostEndsWithThatAsItsCause(t *testing.T) {
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	mustRun(t, c, home, "deploy")
	c.orch.onRemove = func() {
		c.lock.Close()
		time.Sleep(100 * time.Millisecond)
	}
	stdout, _, err := removing(t, c, home, "prod")
	if err == nil || err.Error() != "the connection that holds the operation lock dropped" || stdout != "" {
		t.Errorf("deploy --remove: %v, printed %q, want the lost lock and no result", err, stdout)
	}
	if _, found := c.apps["web"]; !found {
		t.Error("the removal went on without its lock")
	}
}

func TestARemovalInterruptedEndsWithItsCause(t *testing.T) {
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	mustRun(t, c, home, "deploy")
	ctx, interrupt := context.WithCancelCause(t.Context())
	c.orch.onRemove = func() { interrupt(errors.New("interrupted")) }
	var out bytes.Buffer
	err := New(fakeEnvFor(c, home, &out)).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y", "prod"})
	if err == nil || err.Error() != "interrupted" || strings.Contains(out.String(), "Removed") {
		t.Errorf("deploy --remove: %v, printed %q, want the interrupt and no result", err, out.String())
	}
}

func TestARemovalCutWhileTheRegistryIsAskedEndsWithItsCauseAndRemovesNothing(t *testing.T) {
	for name, cut := range map[string]func(c *fakeCluster, interrupt context.CancelCauseFunc){
		"the connection that holds the operation lock dropped": func(c *fakeCluster, _ context.CancelCauseFunc) { c.lock.Close() },
		"interrupted": func(_ *fakeCluster, interrupt context.CancelCauseFunc) { interrupt(errors.New("interrupted")) },
	} {
		t.Run(name, func(t *testing.T) {
			c, home := deployingProd(t)
			t.Chdir(webApp(t))
			mustRun(t, c, home, "deploy")
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			images := ggcrregistry.New(ggcrregistry.Logger(log.New(io.Discard, "", 0)))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c.mu.Lock()
				locked := c.locked
				c.mu.Unlock()
				if locked {
					cut(c, interrupt)
					time.Sleep(200 * time.Millisecond)
				}
				images.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			c.registry = server.Listener.Addr().String()
			var out, errs bytes.Buffer
			env := fakeEnvFor(c, home, nil)
			env.Stdout, env.Stderr = &out, &errs
			err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y", "prod"})
			if err == nil || err.Error() != name {
				t.Errorf("deploy --remove: %v, want %q alone", err, name)
			}
			wantErrs := "Connecting to prod...\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: web\n  Volumes deleted: none\n  Registry images removed: none\nChecking prod...\n"
			if c.apps["web"] == nil || len(c.orch.made("Remove")) != 0 || out.String() != "" || errs.String() != wantErrs {
				t.Errorf("the removal cut at the registry made the calls %q and printed %q and %q", c.orch.made("Remove"), out.String(), errs.String())
			}
		})
	}
}

func TestARemovalInterruptedWhileTheReplicasStopSaysThroughAPipeWhatStillStopped(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, twoHosts)
	mustRun(t, c, home, "deploy")
	ctx, interrupt := context.WithCancelCause(t.Context())
	c.orch.onItem = func() { interrupt(errors.New("interrupted")) }
	var out, errs bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &out, &errs
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y", "prod"})
	if err == nil || err.Error() != "interrupted" || out.String() != "" {
		t.Errorf("deploy --remove: %v, printed %q, want the interrupt and no result", err, out.String())
	}
	if want := "Connecting to prod...\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: api, web\n  Volumes deleted: none\n  Registry images removed: none\nChecking prod...\nRemoving web from prod...\n  api: 1 replica stopping\n  web: 1 replica stopping\n"; errs.String() != want {
		t.Errorf("the interrupted removal said\n%s\nwant\n%s", errs.String(), want)
	}
}

func tagsOf(t *testing.T, c *fakeCluster, repository string) []string {
	t.Helper()
	repo, err := name.NewRepository(c.registry+"/"+repository, name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	tags, _ := ggcrremote.List(repo)
	return tags
}

func place(t *testing.T, c *fakeCluster, environment, app string) {
	t.Helper()
	a := model.App{Project: "acme", Environment: environment, Name: app, Containers: []model.Container{{Name: "web", Image: "example.test/" + app + ":1", Replicas: 2}, {Name: "worker", Image: "example.test/" + app + ":1"}}}
	if err := c.orch.Fake.Deploy(t.Context(), a, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	push(t, c, repository("acme", environment, app))
}

func push(t *testing.T, c *fakeCluster, repository string) {
	t.Helper()
	img, err := random.Image(64, 1)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := name.NewTag(c.registry+"/"+repository+":1", name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	if err := ggcrremote.Write(tag, img); err != nil {
		t.Fatal(err)
	}
}

func withEnvironment(t *testing.T, apps ...string) (*fakeCluster, string) {
	t.Helper()
	c, home := deployingProd(t)
	place(t, c, "staging", "web")
	seed := model.App{Project: "acme", Environment: "main", Name: "seed", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
	others := model.App{Project: "other", Environment: "main", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
	if err := c.orch.Fake.Deploy(t.Context(), others, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	push(t, c, "other/main/web")
	push(t, c, "acme/main/ghost/web")
	push(t, c, "acme/mainly/web")
	if err := c.orch.Fake.Deploy(t.Context(), seed, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := c.orch.Fake.Remove(t.Context(), seed.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	for _, app := range apps {
		place(t, c, "main", app)
	}
	return c, home
}

func appsOn(t *testing.T, c *fakeCluster) string {
	t.Helper()
	apps, err := c.orch.Fake.Apps(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var refs []string
	for _, a := range apps {
		refs = append(refs, a.Ref().String())
	}
	return strings.Join(refs, " ")
}

func mainIsGoneAndStagingLeft(t *testing.T, c *fakeCluster, when string) {
	t.Helper()
	if got := appsOn(t, c); got != "acme/staging/web other/main/web" {
		t.Errorf("%s the cluster has the apps %q, want staging's web and the other project's alone", when, got)
	}
	if err := removeEnvironmentOf(c.orch.Fake, t.Context(), "acme", "main", func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoEnvironment) {
		t.Errorf("%s the cluster still has the environment: removing it gives %v", when, err)
	}
	var main, others []string
	for _, repository := range []string{"acme/main/web", "acme/main/api", "acme/main/ghost/web"} {
		main = append(main, tagsOf(t, c, repository)...)
	}
	for _, repository := range []string{"acme/staging/web", "other/main/web", "acme/mainly/web"} {
		others = append(others, tagsOf(t, c, repository)...)
	}
	if len(main) != 0 || len(others) != 3 {
		t.Errorf("%s the registry has the images %q of acme/main and %q of acme/staging, other/main and acme/mainly, want none and one of each", when, main, others)
	}
	if c.locked {
		t.Errorf("%s the operation lock is held", when)
	}
}

func TestRemovingAnEnvironmentRemovesEachOfItsAppsWithItsImagesAndThenTheEnvironment(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t, "web", "api")
	before := len(c.orch.made(""))
	out, err := typing(t, c, home, []string{"acme/main"}, "cluster", "environment", "remove", "acme/main")
	if err != nil {
		t.Errorf("cluster environment remove: %v", err)
	}
	golden(t, "environment-remove.golden", out)
	if calls, want := c.orch.made("")[before:], []string{"Environment acme/main", "Environment acme/main", "RemoveEnvironment acme/main"}; !slices.Equal(calls, want) {
		t.Errorf("the calls to the orchestrator were %q, want %q", calls, want)
	}
	mainIsGoneAndStagingLeft(t, c, "after the removal")
}

func TestRemovingAnEnvironmentPrintsItsResultOnStandardOutputTheStepsOnStandardErrorAndAsksOnTheTerminal(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t)
	var stdout, stderr, asked bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		tt := &typist{out: &asked, lines: []string{" acme/main "}}
		return tt, tt
	}
	before := len(c.orch.made(""))
	if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "environment", "remove", "acme/main"}); err != nil {
		t.Fatal(err)
	}
	if want := "Removed acme/main from prod\n"; stdout.String() != want {
		t.Errorf("standard output:\n%s\nwant:\n%s", stdout.String(), want)
	}
	if want := "Connecting to prod...\nChecking acme/main...\nRemoving the images of acme/main from prod...\nRemoving acme/main from prod...\n"; stderr.String() != want {
		t.Errorf("standard error:\n%s\nwant:\n%s", stderr.String(), want)
	}
	if want := "Removing environment acme/main from prod:\n- everything in the environment is deleted\nThis can't be undone. Type acme/main to remove it: "; asked.String() != want {
		t.Errorf("the terminal got:\n%s\nwant:\n%s", asked.String(), want)
	}
	if calls, want := c.orch.made("")[before:], []string{"Environment acme/main", "Environment acme/main", "RemoveEnvironment acme/main"}; !slices.Equal(calls, want) {
		t.Errorf("the calls to the orchestrator were %q, want %q", calls, want)
	}
	mainIsGoneAndStagingLeft(t, c, "after the removal of the environment without apps")
}

func TestRemovingAnEnvironmentRefusesWhatItCantRemoveAndRemovesNothing(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t, "web")
	var transcript strings.Builder
	for _, tc := range []struct {
		args  []string
		types []string
		want  string
		calls []string
	}{
		{nil, nil, "mooctl cluster environment remove takes 1 argument, not 0; see --help", nil},
		{[]string{"acme", "main"}, nil, "mooctl cluster environment remove takes 1 argument, not 2; see --help", nil},
		{[]string{"main"}, nil, `"main" isn't <project>/<environment>`, nil},
		{[]string{"acme/main/web"}, nil, `"acme/main/web" isn't <project>/<environment>`, nil},
		{[]string{"/main"}, nil, `"/main" isn't <project>/<environment>`, nil},
		{[]string{"acme/"}, nil, `"acme/" isn't <project>/<environment>`, nil},
		{[]string{""}, nil, `"" isn't <project>/<environment>`, nil},
		{[]string{"Acme/main"}, nil, `project: "Acme" may hold only lowercase letters, digits and hyphens`, nil},
		{[]string{"acme/Main;rm"}, nil, `environment: "Main;rm" may hold only lowercase letters, digits and hyphens`, nil},
		{[]string{strings.Repeat("a", 64) + "/" + strings.Repeat("b", 64)}, nil, `project: "` + strings.Repeat("a", 64) + `" must be 1 to 63 characters`, nil},
		{[]string{"acme/" + strings.Repeat("b", 64)}, nil, `environment: "` + strings.Repeat("b", 64) + `" must be 1 to 63 characters`, nil},
		{[]string{strings.Repeat("a", 400)}, nil, `"` + strings.Repeat("a", 300) + `" isn't <project>/<environment>`, nil},
		{[]string{strings.Repeat("a", 400) + "/main"}, nil, `project: "` + strings.Repeat("a", 300) + `" must be 1 to 63 characters`, nil},
		{[]string{"acme/" + strings.Repeat("b", 400)}, nil, `environment: "` + strings.Repeat("b", 300) + `" must be 1 to 63 characters`, nil},
		{[]string{"9acme/main"}, nil, `project: "9acme" must start with a letter`, nil},
		{[]string{"acme-/main"}, nil, `project: "acme-" must not start or end with a hyphen`, nil},
		{[]string{"kube/system"}, []string{"kube/system"}, "there is no environment kube/system on prod", []string{"Environment kube/system"}},
		{[]string{"acme/prod"}, []string{"acme/prod"}, "there is no environment acme/prod on prod", []string{"Environment acme/prod"}},
		{[]string{"main/acme"}, []string{"main/acme"}, "there is no environment main/acme on prod", []string{"Environment main/acme"}},
		{[]string{"acme/main"}, []string{"main"}, "that isn't acme/main; nothing was removed", []string{"Environment acme/main"}},
		{[]string{"acme/main"}, []string{"acme/staging"}, "that isn't acme/main; nothing was removed", []string{"Environment acme/main"}},
		{[]string{"acme/main"}, []string{"yes"}, "that isn't acme/main; nothing was removed", []string{"Environment acme/main"}},
		{[]string{"acme/main"}, []string{""}, "that isn't acme/main; nothing was removed", []string{"Environment acme/main"}},
		{[]string{"acme/main"}, nil, "reading the environment's name: EOF", []string{"Environment acme/main"}},
	} {
		before := len(c.orch.made(""))
		out, err := typing(t, c, home, tc.types, append([]string{"cluster", "environment", "remove"}, tc.args...)...)
		if err == nil || err.Error() != tc.want {
			t.Errorf("cluster environment remove %q, with %q typed: %v, want %q", tc.args, tc.types, err, tc.want)
		}
		if calls := c.orch.made("")[before:]; !slices.Equal(calls, tc.calls) {
			t.Errorf("cluster environment remove %q, with %q typed, made the calls %q, want %q", tc.args, tc.types, calls, tc.calls)
		}
		if len(tc.calls) > 0 && tc.calls[0] == "Environment acme/main" {
			fmt.Fprintf(&transcript, "# with %q typed\n", tc.types)
		} else if strings.Contains(out, "Type ") {
			t.Errorf("cluster environment remove %q asked for the name:\n%s", tc.args, out)
		}
		if out != "" && !strings.HasSuffix(out, "\n") {
			out += "\n"
		}
		fmt.Fprintf(&transcript, "$ mooctl cluster environment remove %s\n%sError: %v\n", typed(tc.args), out, err)
	}
	if got := appsOn(t, c); got != "acme/main/web acme/staging/web other/main/web" || len(tagsOf(t, c, "acme/main/web")) != 1 || c.locked {
		t.Errorf("after the refusals the cluster has the apps %q, main's web has the images %q, and the lock is held: %t", got, tagsOf(t, c, "acme/main/web"), c.locked)
	}
	golden(t, "environment-remove-refusals.golden", transcript.String())
}

func TestRemovingAnEnvironmentNeedsATerminalBeforeItConnects(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t, "web")
	before := len(c.orch.made(""))
	out, err := onFake(t, c, home, "cluster", "environment", "remove", "acme/main")
	if want := "cluster environment remove asks for the environment's name on a terminal, and there is none"; err == nil || err.Error() != want || out != "" {
		t.Errorf("cluster environment remove: %v, printed %q; want %q and nothing printed", err, out, want)
	}
	if calls := c.orch.made("")[before:]; len(calls) != 0 || appsOn(t, c) != "acme/main/web acme/staging/web other/main/web" {
		t.Errorf("without a terminal the removal made the calls %q and left the apps %q", calls, appsOn(t, c))
	}
}

func TestRemovingAnEnvironmentWaitsForNoOtherOperation(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t, "web")
	c.locked = true
	out, err := typing(t, c, home, []string{"acme/main"}, "cluster", "environment", "remove", "acme/main")
	if want := "taking the operation lock: another mooctl operation is running on this cluster; wait for it to finish"; err == nil || err.Error() != want {
		t.Errorf("cluster environment remove: %v, want %q", err, want)
	}
	if out != "Connecting to prod...\n" || len(c.orch.made("Environment")) != 0 || appsOn(t, c) != "acme/main/web acme/staging/web other/main/web" {
		t.Errorf("under another's lock the removal printed %q, made the calls %q and left the apps %q", out, c.orch.made("Environment"), appsOn(t, c))
	}
}

type failingAt struct {
	orchestrator.Orchestrator
	op func() error
}

func (o failingAt) Apps(ctx context.Context) ([]model.AppState, error) {
	if err := o.op(); err != nil {
		return nil, err
	}
	return o.Orchestrator.Apps(ctx)
}

func (o failingAt) Environment(ctx context.Context, project, environment string) (orchestrator.Environment, error) {
	if err := o.op(); err != nil {
		return orchestrator.Environment{}, err
	}
	return o.Orchestrator.Environment(ctx, project, environment)
}

func (o failingAt) Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error {
	if err := o.op(); err != nil {
		return err
	}
	return o.Orchestrator.Remove(ctx, app, tell)
}

func (o failingAt) RemoveEnvironment(ctx context.Context, e orchestrator.Environment, tell func(orchestrator.Progress)) error {
	if err := o.op(); err != nil {
		return err
	}
	return o.Orchestrator.RemoveEnvironment(ctx, e, tell)
}

func TestARemovalOfAnEnvironmentThatFailsAtAnyCallOrRequestRemovesNoOtherAndRunAgainFinishes(t *testing.T) {
	t.Parallel()
	for _, apps := range [][]string{nil, {"web"}, {"web", "api"}} {
		t.Run(fmt.Sprintf("%d apps", len(apps)), func(t *testing.T) {
			for at := 1; ; at++ {
				if at > 200 {
					t.Fatal("a removal made more than 200 calls and requests")
				}
				c, home := withEnvironment(t, apps...)
				var mu sync.Mutex
				done, failed := 0, ""
				op := func(what string) error {
					mu.Lock()
					defer mu.Unlock()
					if done++; done == at {
						failed = what
						return errors.New("the connection is lost")
					}
					return nil
				}
				images, err := name.NewRegistry(c.registry, name.Insecure)
				if err != nil {
					t.Fatal(err)
				}
				direct := c.registry
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if op(r.Method+" "+r.URL.Path) != nil {
						http.Error(w, "the connection is lost", http.StatusForbidden)
						return
					}
					r.URL.Scheme, r.URL.Host, r.RequestURI = "http", images.RegistryStr(), ""
					res, err := http.DefaultTransport.RoundTrip(r)
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadGateway)
						return
					}
					defer res.Body.Close()
					for k, v := range res.Header {
						w.Header()[k] = v
					}
					w.WriteHeader(res.StatusCode)
					io.Copy(w, res.Body)
				}))
				c.registry = server.Listener.Addr().String()
				var out bytes.Buffer
				env := fakeEnvFor(c, home, &out)
				env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
					return failingAt{c.orchestrator(host), func() error { return op("a call to the orchestrator") }}
				}
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
					tt := &typist{out: &out, lines: []string{"acme/main"}}
					return tt, tt
				}
				err = New(env).Run(t.Context(), []string{"mooctl", "cluster", "environment", "remove", "acme/main"})
				server.Close()
				c.registry = direct
				mu.Lock()
				reached := done >= at
				mu.Unlock()
				if !reached {
					if err != nil {
						t.Fatalf("the removal with nothing failed: %v\n%s", err, out.String())
					}
					if want := 4 + 2*len(apps); at <= want {
						t.Errorf("the removal made %d calls and requests, want at least %d", at-1, want)
					}
					mainIsGoneAndStagingLeft(t, c, "after a removal with nothing failed")
					return
				}
				when := fmt.Sprintf("after operation %d, %s, failed", at, failed)
				if err == nil || strings.Contains(out.String(), "Removed acme/main") {
					t.Errorf("%s the removal succeeded:\n%s", when, out.String())
				}
				if c.locked || !strings.Contains(appsOn(t, c), "acme/staging/web") || len(tagsOf(t, c, "acme/staging/web")) != 1 {
					t.Errorf("%s the lock is held: %t, the apps are %q and staging's images %q", when, c.locked, appsOn(t, c), tagsOf(t, c, "acme/staging/web"))
				}
				if out, err := typing(t, c, home, []string{"acme/main"}, "cluster", "environment", "remove", "acme/main"); err != nil || !strings.HasSuffix(out, "Removed acme/main from prod\n") {
					t.Fatalf("%s the removal run again: %v\n%s", when, err, out)
				}
				mainIsGoneAndStagingLeft(t, c, when+" and the removal was run again")
			}
		})
	}
}

func TestARemovalOfAnEnvironmentCutWhileItAsksOrRemovesEndsWithTheCauseAndRemovesNothingMore(t *testing.T) {
	t.Parallel()
	for cause, cut := range map[string]func(c *fakeCluster, interrupt context.CancelCauseFunc){
		"interrupted": func(_ *fakeCluster, interrupt context.CancelCauseFunc) { interrupt(errors.New("interrupted")) },
		"the connection that holds the operation lock dropped": func(c *fakeCluster, _ context.CancelCauseFunc) {
			c.dropLock()
			time.Sleep(100 * time.Millisecond)
		},
	} {
		t.Run(cause+", while it asks", func(t *testing.T) {
			c, home := withEnvironment(t, "web")
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			var out bytes.Buffer
			w := &waiting{out: &out, asked: make(chan struct{}), typed: make(chan struct{})}
			defer close(w.typed)
			env := fakeEnvFor(c, home, &bytes.Buffer{})
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return w, w }
			done := make(chan error, 1)
			go func() { done <- New(env).Run(ctx, []string{"mooctl", "cluster", "environment", "remove", "acme/main"}) }()
			<-w.asked
			cut(c, interrupt)
			select {
			case err := <-done:
				if err == nil || err.Error() != cause {
					t.Errorf("cluster environment remove: %v, want %q alone", err, cause)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("five seconds after it was cut at its question, cluster environment remove still waits")
			}
			w.mu.Lock()
			asked := out.String()
			w.mu.Unlock()
			if !strings.HasSuffix(asked, "to remove it: \n") {
				t.Errorf("the terminal got\n%q\nwant the question's line ended", asked)
			}
			if calls := c.orch.made("Remove"); len(calls) != 0 || appsOn(t, c) != "acme/main/web acme/staging/web other/main/web" || c.locked {
				t.Errorf("after the cut the removal made the calls %q, the apps are %q, the lock is held: %t", calls, appsOn(t, c), c.locked)
			}
		})
		for _, at := range []string{"an environment with an app is removed", "one without is removed"} {
			t.Run(cause+", while "+at, func(t *testing.T) {
				c, home := withEnvironment(t)
				if at == "an environment with an app is removed" {
					place(t, c, "main", "web")
				}
				ctx, interrupt := context.WithCancelCause(t.Context())
				defer interrupt(nil)
				var out bytes.Buffer
				env := fakeEnvFor(c, home, &out)
				env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
					return failingAt{c.orchestrator(host), func() error {
						if len(c.orch.made("Environment")) > 1 {
							cut(c, interrupt)
						}
						return nil
					}}
				}
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
					tt := &typist{out: &bytes.Buffer{}, lines: []string{"acme/main"}}
					return tt, tt
				}
				c.orch.calls = nil
				err := New(env).Run(ctx, []string{"mooctl", "cluster", "environment", "remove", "acme/main"})
				if err == nil || err.Error() != cause || strings.Contains(out.String(), "Removed") {
					t.Errorf("cluster environment remove: %v, printed %q; want %q alone and no result", err, out.String(), cause)
				}
				if err := removeEnvironmentOf(c.orch.Fake, t.Context(), "acme", "main", func(orchestrator.Progress) {}); errors.Is(err, orchestrator.ErrNoEnvironment) || c.locked {
					t.Errorf("the removal cut while %s removed the environment, or holds the lock: %t", at, c.locked)
				}
			})
		}
	}
}

type closing struct {
	typist
	closed *int
}

func (c *closing) Close() error {
	*c.closed++
	return nil
}

func TestRemovingAnEnvironmentClosesTheTerminalOnceOnEveryWayOut(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		arrange func(c *fakeCluster)
		types   []string
		want    string
	}{
		"removed":            {types: []string{"acme/main"}},
		"another name typed": {types: []string{"main"}, want: "that isn't acme/main; nothing was removed"},
		"nothing typed":      {want: "reading the environment's name: EOF"},
		"another operation":  {arrange: func(c *fakeCluster) { c.locked = true }, want: "taking the operation lock: another mooctl operation is running on this cluster; wait for it to finish"},
		"the environment unread": {arrange: func(c *fakeCluster) {
			c.orch.Fail("Environment", errors.New("looking for acme's environment main: the connection is lost"))
		}, want: "looking for acme's environment main: the connection is lost"},
		"the environment unread once its name is typed": {arrange: func(c *fakeCluster) {
			c.orch.onEnvironment = func() {
				if len(c.orch.made("Environment")) == 2 {
					c.orch.Fail("Environment", errors.New("looking for acme's environment main: the connection is lost"))
				}
			}
		}, types: []string{"acme/main"}, want: "looking for acme's environment main: the connection is lost"},
		"the environment gone once its name is typed": {arrange: func(c *fakeCluster) {
			c.orch.onEnvironment = func() {
				if len(c.orch.made("Environment")) == 2 {
					c.orch.Fake.Remove(context.Background(), model.AppRef{Project: "acme", Environment: "main", Name: "web"}, func(orchestrator.Progress) {})
					removeEnvironmentOf(c.orch.Fake, context.Background(), "acme", "main", func(orchestrator.Progress) {})
				}
			}
		}, types: []string{"acme/main"}, want: "there is no environment acme/main on prod"},
		"the environment made anew once its name is typed": {arrange: func(c *fakeCluster) {
			c.orch.onEnvironment = func() {
				if len(c.orch.made("Environment")) == 2 {
					web := model.App{Project: "acme", Environment: "main", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
					c.orch.Fake.Remove(context.Background(), web.Ref(), func(orchestrator.Progress) {})
					removeEnvironmentOf(c.orch.Fake, context.Background(), "acme", "main", func(orchestrator.Progress) {})
					c.orch.Fake.Deploy(context.Background(), web, func(orchestrator.Progress) {})
				}
			}
		}, types: []string{"acme/main"}, want: "acme/main on prod changed since the question; nothing was removed"},
		"an app removed from the environment once its name is typed": {arrange: func(c *fakeCluster) {
			place(t, c, "main", "api")
			c.orch.onEnvironment = func() {
				if len(c.orch.made("Environment")) == 2 {
					c.orch.Fake.Remove(context.Background(), model.AppRef{Project: "acme", Environment: "main", Name: "api"}, func(orchestrator.Progress) {})
				}
			}
		}, types: []string{"acme/main"}, want: "acme/main on prod changed since the question; nothing was removed"},
		"an app deployed to the environment once its name is typed": {arrange: func(c *fakeCluster) {
			c.orch.onEnvironment = func() {
				if len(c.orch.made("Environment")) == 2 {
					place(t, c, "main", "late")
				}
			}
		}, types: []string{"acme/main"}, want: "acme/main on prod changed since the question; nothing was removed"},
		"an app's removal failing": {arrange: func(c *fakeCluster) { c.orch.appStill = "web" }, types: []string{"acme/main"}, want: "removing web: it is still there"},
		"the registry not reached": {arrange: func(c *fakeCluster) { c.registry = "" }, types: []string{"acme/main"}, want: "no registry"},
		"the environment's removal fail": {arrange: func(c *fakeCluster) {
			c.orch.Fail("RemoveEnvironment", errors.New("removing acme's environment main: it is still there: a finalizer"))
		}, types: []string{"acme/main"}, want: "removing acme's environment main: it is still there: a finalizer"},
		"the environment gone meanwhile": {arrange: func(c *fakeCluster) { c.orch.Fail("RemoveEnvironment", orchestrator.ErrNoEnvironment) }, types: []string{"acme/main"}, want: "there is no environment acme/main on prod"},
	} {
		t.Run(name, func(t *testing.T) {
			c, home := withEnvironment(t, "web")
			if tc.arrange != nil {
				tc.arrange(c)
			}
			var out bytes.Buffer
			closed := 0
			env := fakeEnvFor(c, home, &out)
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
				tt := &closing{typist{out: &out, lines: tc.types}, &closed}
				return tt, tt
			}
			err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "environment", "remove", "acme/main"})
			if got := fmt.Sprint(err); tc.want == "" && err != nil || tc.want != "" && got != tc.want && !(name == "the registry not reached" && strings.HasSuffix(got, tc.want)) {
				t.Errorf("cluster environment remove: %v, want %q\n%s", err, tc.want, out.String())
			}
			if closed != 1 || c.locked && name != "another operation" {
				t.Errorf("the terminal was closed %d times, want once; the lock is held: %t", closed, c.locked)
			}
			if err != nil && strings.Contains(out.String(), "Removed acme/main") {
				t.Errorf("the removal that failed printed a result:\n%s", out.String())
			}
			if strings.HasSuffix(name, "once its name is typed") {
				if len(c.orch.made("Remove")) != 0 || len(tagsOf(t, c, "acme/main/web")) != 1 || len(tagsOf(t, c, "acme/main/ghost/web")) != 1 {
					t.Errorf("with %s the removal made the calls %q and left the images %q of main's web and %q of its ghost, want nothing removed", name, c.orch.made("Remove"), tagsOf(t, c, "acme/main/web"), tagsOf(t, c, "acme/main/ghost/web"))
				}
				if !strings.HasSuffix(out.String(), "to remove it: Checking acme/main...\n") {
					t.Errorf("with %s the removal printed\n%s\nwant the step that checks the environment after the question, and no other", name, out.String())
				}
			}
		})
	}
}

func TestTheHelpOfRemovingAnEnvironmentSaysWhatItRemovesAndWhatItsArgumentIs(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	var help strings.Builder
	for _, args := range [][]string{{"cluster", "environment", "--help"}, {"cluster", "environment", "remove", "--help"}} {
		out, err := mooctl(t, home, home, args...)
		if err != nil {
			t.Fatalf("mooctl %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		fmt.Fprintf(&help, "$ mooctl %s\n%s", strings.Join(args, " "), out)
	}
	golden(t, "environment-remove-help.golden", help.String())
	if out, err := mooctl(t, home, home, "cluster", "--help"); err != nil || !strings.Contains(out, "environment") {
		t.Errorf("mooctl cluster --help lists no environment command: %v\n%s", err, out)
	}
}

func FuzzTheEnvironmentNamedIsAProjectAndAnEnvironmentOrABoundedRefusalWithoutControlCharacters(f *testing.F) {
	for _, seed := range []string{"acme/main", "main", "acme/main/web", "/main", "acme/", "", "Acme/main", "acme/Main;rm", "a//b", " acme/main", "acme/main\n", "\x1b[2J/x", strings.Repeat("a", 63) + "/" + strings.Repeat("b", 63), strings.Repeat("a", 64) + "/b", strings.Repeat("a", 5000) + "/b", strings.Repeat("\U000e0001", 300), strings.Repeat("\u2028", 300) + "/b"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, named string) {
		project, environment, err := environmentNamed(named)
		if err != nil {
			if project != "" || environment != "" {
				t.Errorf("%q is refused, and still read as %q and %q", named, project, environment)
			}
			if len(err.Error()) > 3100 || strings.ContainsAny(err.Error(), "\x1b\n\r\u2028\U000e0001") {
				t.Errorf("the refusal of %q is %d bytes, or holds a control character: %q", named, len(err.Error()), err.Error())
			}
			return
		}
		if project+"/"+environment != named {
			t.Errorf("%q is read as %q and %q", named, project, environment)
		}
		for _, part := range []string{project, environment} {
			if part == "" || len(part) > 63 || strings.Trim(part, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" || part[0] < 'a' || part[0] > 'z' || part[len(part)-1] == '-' {
				t.Errorf("%q is taken, with the part %q that is no name", named, part)
			}
		}
	})
}

func BenchmarkRemovingAnEnvironmentOf100Apps(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		c, home := fakeProd(b)
		mustRun(b, c, home, "cluster", "node-add", "root@h1")
		for i := range 100 {
			app := model.App{Project: "acme", Environment: "main", Name: fmt.Sprintf("app-%d", i), Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
			if err := c.orch.Fake.Deploy(b.Context(), app, func(orchestrator.Progress) {}); err != nil {
				b.Fatal(err)
			}
		}
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			tt := &typist{out: &out, lines: []string{"acme/main"}}
			return tt, tt
		}
		b.StartTimer()
		if err := New(env).Run(b.Context(), []string{"mooctl", "cluster", "environment", "remove", "acme/main"}); err != nil {
			b.Fatalf("%v\n%s", err, out.String())
		}
	}
}

func TestARemovalOfAnEnvironmentCutWhileItsImagesAreRemovedEndsWithTheCauseAndKeepsTheEnvironment(t *testing.T) {
	t.Parallel()
	for cause, cut := range map[string]func(c *fakeCluster, interrupt context.CancelCauseFunc){
		"the connection that holds the operation lock dropped": func(c *fakeCluster, _ context.CancelCauseFunc) { c.dropLock() },
		"interrupted": func(_ *fakeCluster, interrupt context.CancelCauseFunc) { interrupt(errors.New("interrupted")) },
	} {
		t.Run(cause, func(t *testing.T) {
			for _, when := range []string{"before the question", "once the name is typed"} {
				t.Run(when, func(t *testing.T) {
					c, home := withEnvironment(t)
					ctx, interrupt := context.WithCancelCause(t.Context())
					defer interrupt(nil)
					images := c.registry
					direct := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: images})
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if (len(c.orch.made("Environment")) > 1) == (when == "once the name is typed") {
							cut(c, interrupt)
							time.Sleep(200 * time.Millisecond)
						}
						direct.ServeHTTP(w, r)
					}))
					t.Cleanup(server.Close)
					c.registry = server.Listener.Addr().String()
					var out, errs, asked bytes.Buffer
					env := fakeEnvFor(c, home, nil)
					env.Stdout, env.Stderr = &out, &errs
					env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
						tt := &typist{out: &asked, lines: []string{"acme/main"}}
						return tt, tt
					}
					err := New(env).Run(ctx, []string{"mooctl", "cluster", "environment", "remove", "acme/main"})
					c.registry = images
					if err == nil || err.Error() != cause {
						t.Errorf("cluster environment remove: %v, want %q alone", err, cause)
					}
					steps := "Connecting to prod...\n"
					if when == "once the name is typed" {
						steps += "Checking acme/main...\nRemoving the images of acme/main from prod...\n"
					}
					if has, _ := hasEnvironment(c.orch.Fake, t.Context(), "acme", "main"); !has || len(c.orch.made("RemoveEnvironment")) != 0 || out.String() != "" || errs.String() != steps || (asked.Len() > 0) != (when == "once the name is typed") || c.locked {
						t.Errorf("the removal cut at the registry %s left the environment: %t, made the calls %q, printed %q and %q, asked %q, and holds the lock: %t", when, has, c.orch.made("RemoveEnvironment"), out.String(), errs.String(), asked.String(), c.locked)
					}
				})
			}
		})
	}
}

func TestARemovalOfAnEnvironmentThroughAPipeTellsWhatIsLeftUnderItsStepAndThenFailsWithIt(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t)
	c.orch.environmentLeft = "configmaps. has 1 resource instances"
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		tt := &typist{out: &bytes.Buffer{}, lines: []string{"acme/main"}}
		return tt, tt
	}
	err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "environment", "remove", "acme/main"})
	if want := "removing acme's environment main: it is still there: configmaps. has 1 resource instances"; err == nil || err.Error() != want {
		t.Errorf("cluster environment remove: %v, want %q", err, want)
	}
	if want := "Connecting to prod...\nChecking acme/main...\nRemoving the images of acme/main from prod...\nRemoving acme/main from prod...\n  configmaps. has 1 resource instances\n"; stderr.String() != want || stdout.String() != "" {
		t.Errorf("standard error:\n%s\nwant:\n%s\nand standard output %q, want none", stderr.String(), want, stdout.String())
	}
}

func TestARemovalCutWhileItLooksForWhatToRemoveEndsWithTheCauseAlone(t *testing.T) {
	for _, call := range []string{"its first look", "its second look"} {
		for cause, cut := range map[string]func(c *fakeCluster, interrupt context.CancelCauseFunc){
			"the connection that holds the operation lock dropped": func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.dropLock()
				time.Sleep(100 * time.Millisecond)
			},
			"interrupted": func(_ *fakeCluster, interrupt context.CancelCauseFunc) { interrupt(errors.New("interrupted")) },
		} {
			for _, args := range [][]string{{"cluster", "environment", "remove", "acme/main"}, {"deploy", "--remove", "-y"}} {
				if args[0] == "deploy" && call == "its first look" && cause != "interrupted" {
					continue
				}
				t.Run(call+", "+cause+", "+args[0], func(t *testing.T) {
					c, home := withEnvironment(t, "web")
					appIn(t, "name: web\n")
					ctx, interrupt := context.WithCancelCause(t.Context())
					defer interrupt(nil)
					at := 0
					var out bytes.Buffer
					env := fakeEnvFor(c, home, &out)
					env.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
						return failingAt{c.orchestrator(host), func() error {
							if at++; call == "its first look" && at == 1 || call == "its second look" && at == 2 {
								cut(c, interrupt)
							}
							return nil
						}}
					}
					env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
						tt := &typist{out: &out, lines: []string{"acme/main"}}
						return tt, tt
					}
					err := New(env).Run(ctx, append([]string{"mooctl", "-c", "prod"}, args...))
					if err == nil || err.Error() != cause {
						t.Errorf("mooctl %s cut at %s: %v, want %q alone", strings.Join(args, " "), call, err, cause)
					}
					asked := strings.Contains(out.String(), "to remove it: ") || strings.Contains(out.String(), "Plan for cluster prod:")
					if !strings.HasPrefix(out.String(), "Connecting to prod...\n") || asked != (call == "its second look") || strings.Contains(out.String(), "Remov"+"ing web") || len(c.orch.made("Remove")) != 0 || c.locked {
						t.Errorf("the command cut as it looked printed %q, made the calls %q, and holds the lock: %t", out.String(), c.orch.made("Remove"), c.locked)
					}
				})
			}
		}
	}
}

func hasEnvironment(o orchestrator.Orchestrator, ctx context.Context, project, environment string) (bool, error) {
	_, err := o.Environment(ctx, project, environment)
	if errors.Is(err, orchestrator.ErrNoEnvironment) {
		return false, nil
	}
	return err == nil, err
}

func removeEnvironmentOf(o orchestrator.Orchestrator, ctx context.Context, project, environment string, tell func(orchestrator.Progress)) error {
	e, err := o.Environment(ctx, project, environment)
	if err != nil {
		return err
	}
	return o.RemoveEnvironment(ctx, e, tell)
}

func TestRemovingAnEnvironmentLeavesTheImagesPushedSinceItAskedAndAnAppDeployedMeanwhile(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t, "web")
	c.orch.onRemove = func() { place(t, c, "main", "late") }
	out, err := typing(t, c, home, []string{"acme/main"}, "cluster", "environment", "remove", "acme/main")
	if want := "acme/main on prod changed while it was removed; run mooctl -c prod cluster environment remove acme/main again"; err == nil || err.Error() != want {
		t.Errorf("cluster environment remove with an app deployed while another was removed: %v, want %q\n%s", err, want, out)
	}
	if apps, late, ghost := appsOn(t, c), tagsOf(t, c, "acme/main/late"), tagsOf(t, c, "acme/main/ghost/web"); apps != "acme/main/late acme/staging/web other/main/web" || len(late) != 1 || len(ghost) != 0 {
		t.Errorf("after it the cluster has the apps %q, the app deployed meanwhile the images %q and the repository there before the question %q; want that app left with its image, and the earlier images gone", apps, late, ghost)
	}
}

func TestRemovingAnEnvironmentLeavesAnImagePushedSinceItAskedUnderANameItListedOrBelowOne(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t, "web")
	before := tagsOf(t, c, "acme/main/ghost/web")
	c.orch.onEnvironment = func() {
		if len(c.orch.made("Environment")) == 2 {
			push(t, c, "acme/main/ghost/web")
			push(t, c, "acme/main/web/later")
		}
	}
	out, err := typing(t, c, home, []string{"acme/main"}, "cluster", "environment", "remove", "acme/main")
	if err != nil || !strings.HasSuffix(out, "Removed acme/main from prod\n") {
		t.Fatalf("cluster environment remove: %v\n%s", err, out)
	}
	repo, _ := name.NewRepository(c.registry+"/acme/main/ghost/web", name.Insecure)
	if _, err := ggcrremote.Head(repo.Tag("1")); err != nil || len(before) != 1 {
		t.Errorf("the image pushed since the question under a name listed before it, of %q: %v, want it left", before, err)
	}
	if below, own := tagsOf(t, c, "acme/main/web/later"), tagsOf(t, c, "acme/main/web"); len(below) != 1 || len(own) != 0 {
		t.Errorf("after the removal the repository pushed since below a listed one has the images %q, and the listed one %q; want one and none", below, own)
	}
}

func TestARemovalOfAnEnvironmentCutAtItsSecondAppLeavesThatAppAndRunAgainFinishes(t *testing.T) {
	t.Parallel()
	c, home := withEnvironment(t, "web", "api")
	ctx, interrupt := context.WithCancelCause(t.Context())
	defer interrupt(nil)
	apps := 0
	c.orch.onRemove = func() {
		if apps++; apps == 2 {
			interrupt(errors.New("interrupted"))
		}
	}
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		tt := &typist{out: &out, lines: []string{"acme/main"}}
		return tt, tt
	}
	err := New(env).Run(ctx, []string{"mooctl", "cluster", "environment", "remove", "acme/main"})
	if err == nil || err.Error() != "interrupted" || strings.Contains(out.String(), "Removed acme/main") {
		t.Errorf("cluster environment remove cut at its second app: %v, want the interrupt and no result\n%s", err, out.String())
	}
	if got := appsOn(t, c); got != "acme/main/web acme/staging/web other/main/web" || len(tagsOf(t, c, "acme/main/web")) != 0 || c.locked {
		t.Errorf("after the cut the cluster has the apps %q, main's web the images %q, and the lock is held: %t; want api gone, web left without its images, and the lock free", got, tagsOf(t, c, "acme/main/web"), c.locked)
	}
	c.orch.onRemove = nil
	if out, err := typing(t, c, home, []string{"acme/main"}, "cluster", "environment", "remove", "acme/main"); err != nil || !strings.HasSuffix(out, "Removed acme/main from prod\n") {
		t.Fatalf("the removal run again: %v\n%s", err, out)
	}
	mainIsGoneAndStagingLeft(t, c, "after the cut at the second app and the removal run again")
}
