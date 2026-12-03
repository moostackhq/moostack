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

	"github.com/moostackhq/moostack/internal/orchestrator"
)

// removing runs mooctl deploy --remove with args on prod, and returns
// what it printed on each stream.
func removing(t *testing.T, c *fakeCluster, home string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errs bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &out, &errs
	err = New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod", "deploy", "--remove"}, args...))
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
	if calls, want := c.orch.made("")[before:], []string{"Apps", "Remove web"}; !slices.Equal(calls, want) {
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

func TestDeployRemoveRemovesFromTheClusterOfTheEnvironmentNamed(t *testing.T) {
	c, home := deployingProd(t)
	appIn(t, twoHosts)
	os.WriteFile("deploy.staging.yaml", []byte("cluster: nowhere\n"), 0o644)
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
		return out.String(), err
	}
	if out, err := run("deploy"); err != nil {
		t.Fatalf("deploy: %v\n%s", err, out)
	}
	if out, err := run("deploy", "--remove", "staging"); err == nil || !strings.Contains(err.Error(), "there is no cluster directory at") || !strings.Contains(err.Error(), "nowhere") {
		t.Errorf("deploy --remove staging: %v, want it to look for staging's cluster\n%s", err, out)
	}
	if _, found := c.apps["web"]; !found {
		t.Fatal("a removal from staging removed the app from prod's cluster")
	}
	if out, err := run("deploy", "--remove"); err != nil || !strings.HasSuffix(out, "Removed web from prod\n") {
		t.Errorf("deploy --remove: %v\n%s", err, out)
	}
	if _, found := c.apps["web"]; found {
		t.Error("web is still there after its removal")
	}
}

func TestDeployRemoveRefusesWhatIsNoAppBeforeItRemovesAnything(t *testing.T) {
	c, home := deployingProd(t)
	web := manifestsApp(t, webDeployment)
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
	web := manifestsApp(t, webDeployment)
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
	t.Chdir(manifestsApp(t, webDeployment))
	mustRun(t, c, home, "deploy")
	c.orch.onApps = func() {
		c.lock.Close()
		time.Sleep(100 * time.Millisecond)
	}
	stdout, stderr, err := removing(t, c, home, "prod")
	if err == nil || stdout != "" || stderr != "Connecting to prod...\n" {
		t.Errorf("deploy --remove: %v, printed %q and %q, want a failure and the one step", err, stdout, stderr)
	}
	if calls := c.orch.made("Remove"); len(calls) != 0 || c.apps["web"] == nil {
		t.Errorf("the removal went on without its lock, by the calls %q", calls)
	}
}

func TestARemoveThatCantReachTheRegistryRemovesNothing(t *testing.T) {
	c, home := deployingProd(t)
	t.Chdir(manifestsApp(t, webDeployment))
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
	t.Chdir(manifestsApp(t, webDeployment))
	mustRun(t, c, home, "deploy")
	c.orch.Fail("Remove", errors.New("removing web: it is still there"))
	stdout, stderr, err := removing(t, c, home, "prod")
	if err == nil || err.Error() != "removing web: it is still there" {
		t.Errorf("deploy --remove: %v, want the orchestrator's error", err)
	}
	if stdout != "" || stderr != "Connecting to prod...\nRemoving web from prod...\n" || c.locked {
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
	t.Chdir(manifestsApp(t, webDeployment))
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
	t.Chdir(manifestsApp(t, webDeployment))
	mustRun(t, c, home, "deploy")
	ctx, interrupt := context.WithCancelCause(t.Context())
	c.orch.onRemove = func() { interrupt(errors.New("interrupted")) }
	var out bytes.Buffer
	err := New(fakeEnvFor(c, home, &out)).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "--remove", "prod"})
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
			t.Chdir(manifestsApp(t, webDeployment))
			mustRun(t, c, home, "deploy")
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			images := ggcrregistry.New(ggcrregistry.Logger(log.New(io.Discard, "", 0)))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				cut(c, interrupt)
				time.Sleep(200 * time.Millisecond)
				images.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			c.registry = server.Listener.Addr().String()
			var out, errs bytes.Buffer
			env := fakeEnvFor(c, home, nil)
			env.Stdout, env.Stderr = &out, &errs
			err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "--remove", "prod"})
			if err == nil || err.Error() != name {
				t.Errorf("deploy --remove: %v, want %q alone", err, name)
			}
			if c.apps["web"] == nil || len(c.orch.made("Remove")) != 0 || out.String() != "" || errs.String() != "Connecting to prod...\nRemoving web from prod...\n" {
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
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "--remove", "prod"})
	if err == nil || err.Error() != "interrupted" || out.String() != "" {
		t.Errorf("deploy --remove: %v, printed %q, want the interrupt and no result", err, out.String())
	}
	if want := "Connecting to prod...\nRemoving web from prod...\n  api: 1 replica stopping\n  web: 1 replica stopping\n"; errs.String() != want {
		t.Errorf("the interrupted removal said\n%s\nwant\n%s", errs.String(), want)
	}
}
