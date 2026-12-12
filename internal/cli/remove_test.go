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
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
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
	wantStderr := "Connecting to prod...\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: web\n  Cron jobs deleted: none\n  Volumes deleted: none\n  Registry images removed: none\nChecking prod...\nRemoving web from prod...\n"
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
			wantErrs := "Connecting to prod...\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: web\n  Cron jobs deleted: none\n  Volumes deleted: none\n  Registry images removed: none\nChecking prod...\n"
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
	if want := "Connecting to prod...\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: api, web\n  Cron jobs deleted: none\n  Volumes deleted: none\n  Registry images removed: none\nChecking prod...\nRemoving web from prod...\n  api: 1 replica stopping\n  web: 1 replica stopping\n"; errs.String() != want {
		t.Errorf("the interrupted removal said\n%s\nwant\n%s", errs.String(), want)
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

func (o failingAt) Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error {
	if err := o.op(); err != nil {
		return err
	}
	return o.Orchestrator.Remove(ctx, app, tell)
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
			if call == "its first look" && cause != "interrupted" {
				continue
			}
			t.Run(call+", "+cause, func(t *testing.T) {
				c, home := deployingProd(t)
				t.Chdir(webApp(t))
				mustRun(t, c, home, "deploy")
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
				err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y"})
				if err == nil || err.Error() != cause {
					t.Errorf("mooctl deploy --remove -y cut at %s: %v, want %q alone", call, err, cause)
				}
				asked := strings.Contains(out.String(), "Plan for cluster prod:")
				if !strings.HasPrefix(out.String(), "Connecting to prod...\n") || asked != (call == "its second look") || strings.Contains(out.String(), "Remov"+"ing web") || len(c.orch.made("Remove")) != 0 || c.locked {
					t.Errorf("the command cut as it looked printed %q, made the calls %q, and holds the lock: %t", out.String(), c.orch.made("Remove"), c.locked)
				}
			})
		}
	}
}

func TestClusterEnvironmentSubcommandIsRemoved(t *testing.T) {
	t.Parallel()
	var help bytes.Buffer
	env := Env{Stdout: &help, Stderr: &help}
	root := New(env)
	cluster := root.Command("cluster")
	if cluster == nil {
		t.Fatal("missing cluster command")
	}
	if sub := cluster.Command("environment"); sub != nil {
		t.Fatalf("cluster command still registers removed subcommand %q", sub.Name)
	}
	if err := root.Run(t.Context(), []string{"mooctl", "cluster", "--help"}); err != nil {
		t.Fatalf("cluster --help: %v", err)
	}
	if strings.Contains(help.String(), "environment") {
		t.Errorf("cluster --help still mentions removed environment subcommand:\n%s", help.String())
	}
}

func TestDeployRemoveStatusLifecycleWithTwoSameContainerAppsAndLastAppDrop(t *testing.T) {
	c, home := deployingProd(t)
	front := t.TempDir()
	writeApp(t, front, "name: front\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n    volumes:\n      data: /data\n")
	admin := t.TempDir()
	writeApp(t, admin, "name: admin\ncontainers:\n  web:\n    image: nginx:2\n    port: 80\n    volumes:\n      data: /data\n")

	t.Chdir(front)
	mustRun(t, c, home, "deploy")
	t.Chdir(admin)
	mustRun(t, c, home, "deploy")

	out := mustRun(t, c, home, "cluster", "status")
	for _, want := range []string{"1 project  1 environment  2 apps", "front", "admin"} {
		if !strings.Contains(out, want) {
			t.Errorf("status with both apps lacks %q:\n%s", want, out)
		}
	}

	t.Chdir(front)
	if _, _, err := removing(t, c, home); err != nil {
		t.Fatalf("deploy --remove front: %v", err)
	}
	out = mustRun(t, c, home, "cluster", "status")
	if !strings.Contains(out, "1 project  1 environment  1 app") || !strings.Contains(out, "admin") || strings.Contains(out, "front") {
		t.Errorf("status after removing front:\n%s", out)
	}

	t.Chdir(admin)
	if _, _, err := removing(t, c, home); err != nil {
		t.Fatalf("deploy --remove admin: %v", err)
	}
	out = mustRun(t, c, home, "cluster", "status")
	if !strings.Contains(out, "0 projects  0 environments  0 apps") || !strings.Contains(out, "No projects.") {
		t.Errorf("status after removing last app:\n%s", out)
	}
}
