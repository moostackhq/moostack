package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func logsOn(ctx context.Context, c *fakeCluster, home string, args ...string) (stdout, stderr string, err error) {
	var out, errs bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &out, &errs
	err = New(env).Run(ctx, append([]string{"mooctl", "-c", "prod", "logs"}, args...))
	return out.String(), errs.String(), err
}

func logging(t *testing.T) (*fakeCluster, string) {
	t.Helper()
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	mustRun(t, c, home, "deploy")
	c.orch.Logged = map[model.AppRef]string{{Project: "acme", Environment: "main", Name: "web"}: "[pod/web-1/web] a log line\n[pod/web-2/web] another\n"}
	return c, home
}

func TestLogsPrintsTheAppsLogsAsAskedFor(t *testing.T) {
	c, home := logging(t)
	const lines = "[pod/web-1/web] a log line\n[pod/web-2/web] another\n"
	for _, tc := range []struct {
		args         []string
		call, stderr string
	}{
		{nil, "Logs web, tail 100, follow false", ""},
		{[]string{"prod"}, "Logs web, tail 100, follow false", ""},
		{[]string{"--tail", "5"}, "Logs web, tail 5, follow false", ""},
		{[]string{"--tail", "0"}, "Logs web, tail 0, follow false", ""},
		{[]string{"--tail", "-1", "prod"}, "Logs web, tail -1, follow false", ""},
		{[]string{"-f", "prod"}, "Logs web, tail 100, follow true", "Stopped: the pods followed have ended.\n"},
		{[]string{"--follow", "--tail", "1"}, "Logs web, tail 1, follow true", "Stopped: the pods followed have ended.\n"},
	} {
		before := len(c.orch.made(""))
		stdout, stderr, err := logsOn(t.Context(), c, home, tc.args...)
		if err != nil || stdout != lines || stderr != tc.stderr {
			t.Errorf("logs %q: %v, printed %q on stdout and %q on stderr, want the lines and %q", tc.args, err, stdout, stderr, tc.stderr)
		}
		if len(tc.args) == 2 && tc.args[0] == "-f" {
			golden(t, "logs-follow.stdout.golden", stdout)
			golden(t, "logs-follow.stderr.golden", stderr)
		}
		if calls := c.orch.made("")[before:]; !slices.Equal(calls, []string{tc.call}) {
			t.Errorf("logs %q made the calls %q, want %q", tc.args, calls, tc.call)
		}
	}
	if c.locked {
		t.Error("logs took the operation lock")
	}
}

func TestLogsUsesTheActiveClusterOrCFlagAndRefusesClusterInDeployFile(t *testing.T) {
	c, home := logging(t)
	os.WriteFile("deploy.staging.yaml", []byte("cluster: nowhere\n"), 0o644)
	os.WriteFile("deploy.dev.yaml", nil, 0o644)
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		env := fakeEnvFor(c, home, nil)
		env.Stdout = &out
		err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
		return out.String(), err
	}
	const lines = "[pod/web-1/web] a log line\n[pod/web-2/web] another\n"
	for _, args := range [][]string{{"logs"}, {"logs", "prod"}, {"logs", "dev"}} {
		if out, err := run(args...); err != nil || out != lines {
			t.Errorf("%q: %v, printed %q", args, err, out)
		}
	}
	if out, err := run("logs", "staging"); err == nil || !strings.Contains(err.Error(), "deploy.staging.yaml: cluster:") || out != "" {
		t.Errorf("logs staging with cluster key: %v, printed %q, want cluster refusal", err, out)
	}
	if out, err := run("-c", "nowhere", "logs"); err == nil || !strings.Contains(err.Error(), "there is no cluster directory at") || !strings.Contains(err.Error(), "nowhere") || out != "" {
		t.Errorf("-c nowhere logs: %v, printed %q, want missing cluster dir", err, out)
	}
}

func TestLogsRefusals(t *testing.T) {
	c, home := logging(t)
	web, _ := os.Getwd()
	other := t.TempDir()
	writeApp(t, other, "name: other\n")
	unnamed := t.TempDir()
	writeApp(t, unnamed, "name: Web;rm\n")
	var transcript strings.Builder
	for _, tc := range []struct {
		name  string
		in    string
		args  []string
		want  string
		calls int
	}{
		{"an app that isn't there", other, nil, "there is no app other on prod", 1},
		{"an app that isn't there, with its environment", other, []string{"prod"}, "there is no app other on prod", 1},
		{"an environment without a file", web, []string{"staging"}, "there is no deploy.staging.yaml here", 0},
		{"the app's name", web, []string{"web"}, "there is no deploy.web.yaml here", 0},
		{"a name that isn't an environment's", web, []string{"Web;rm"}, `environment: "Web;rm" may hold only lowercase letters, digits and hyphens`, 0},
		{"an environment that is a path", web, []string{"../prod"}, `environment: "../prod" may hold only lowercase letters, digits and hyphens`, 0},
		{"an app whose name isn't one", unnamed, nil, `deploy.yaml: name: "Web;rm" may hold only lowercase letters, digits and hyphens`, 0},
		{"no app here", home, nil, "there is no deploy.yaml here; run mooctl logs in the app's directory", 0},
		{"no app here, with an environment", home, []string{"prod"}, "there is no deploy.yaml here; run mooctl logs in the app's directory", 0},
		{"an empty environment", web, []string{""}, "the environment named is empty", 0},
		{"two environments", web, []string{"prod", "staging"}, "mooctl logs takes 1 argument, not 2; see --help", 0},
		{"a tail below -1", web, []string{"--tail", "-2"}, "--tail -2: it is a number of lines, or -1 for all", 0},
	} {
		t.Chdir(tc.in)
		before := len(c.orch.made(""))
		stdout, _, err := logsOn(t.Context(), c, home, tc.args...)
		if err == nil || err.Error() != tc.want {
			t.Errorf("logs of %s: %v, want %q", tc.name, err, tc.want)
		}
		fmt.Fprintf(&transcript, "# %s\n$ mooctl logs %s\nError: %v\n", tc.name, typed(tc.args), err)
		if calls := c.orch.made("")[before:]; stdout != "" || len(calls) != tc.calls {
			t.Errorf("logs of %s printed %q and made the calls %q, want %d", tc.name, stdout, calls, tc.calls)
		}
	}
	t.Chdir(web)
	golden(t, "logs-refusals.golden", transcript.String())

	c.orch.Fail("Logs", orchestrator.ErrNoReplicas)
	for _, args := range [][]string{nil, {"-f", "prod"}} {
		if stdout, stderr, err := logsOn(t.Context(), c, home, args...); err == nil || err.Error() != "web on prod has no pods" || stdout != "" || stderr != "" {
			t.Errorf("logs %q of an app without replicas: %v, printed %q and %q", args, err, stdout, stderr)
		}
	}

	c.orch.Fail("Logs", errors.New("listing web's pods: the connection is lost"))
	if _, stderr, err := logsOn(t.Context(), c, home, "-f", "prod"); err == nil || err.Error() != "listing web's pods: the connection is lost" || stderr != "" {
		t.Errorf("logs that fail: %v, printed %q on stderr", err, stderr)
	}
}

func TestLogsInterruptedExitsWithoutAnError(t *testing.T) {
	c, home := logging(t)
	for _, follow := range [][]string{{"-f"}, nil} {
		ctx, interrupt := context.WithCancel(t.Context())
		c.orch.onLogs = interrupt
		stdout, stderr, err := logsOn(ctx, c, home, follow...)
		if err != nil || stdout != "" || stderr != "" {
			t.Errorf("logs %q interrupted: %v, printed %q on stdout and %q on stderr, want nothing", follow, err, stdout, stderr)
		}
	}
}

func TestLogsDialFailureNamesCluster(t *testing.T) {
	c, home := logging(t)
	c.hosts["root@h1"].unreachable = true
	if _, _, err := logsOn(t.Context(), c, home); err == nil || !strings.Contains(err.Error(), "connecting to prod:") {
		t.Errorf("logs dial failure = %v, want error naming prod", err)
	}
}

func TestLogsOnDeployedCronOnlyAppReportsNoPods(t *testing.T) {
	c, home := deployingProd(t)
	appDir := t.TempDir()
	writeApp(t, appDir, "name: nightly\ncron:\n  backup: {image: alpine:3, schedule: '0 2 * * *'}\n")
	t.Chdir(appDir)
	mustRun(t, c, home, "deploy")
	stdout, stderr, err := logsOn(t.Context(), c, home)
	if err == nil || err.Error() != "nightly on prod has no pods" || stdout != "" || stderr != "" {
		t.Errorf("logs on cron-only app = (%q, %q, %v), want error \"nightly on prod has no pods\"", stdout, stderr, err)
	}
}
