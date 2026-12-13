package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func execOn(ctx context.Context, c *fakeCluster, home string, stdin io.Reader, args ...string) (stdout, stderr string, err error) {
	var out, errs bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdin = stdin
	env.Stdout, env.Stderr = &out, &errs
	err = New(env).Run(ctx, append([]string{"mooctl", "-c", "prod", "exec"}, args...))
	return out.String(), errs.String(), err
}

func execing(t *testing.T) (*fakeCluster, string) {
	t.Helper()
	c, home := deployingProd(t)
	t.Chdir(webApp(t))
	mustRun(t, c, home, "deploy")
	return c, home
}

func TestExecPipedStreamsFlagsAndArgvPassthrough(t *testing.T) {
	c, home := execing(t)

	var gotTarget orchestrator.ExecReplica
	var gotOpts orchestrator.ExecOptions
	var gotStdin string
	c.orch.OnExec = func(_ context.Context, target orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
		gotTarget = target
		gotOpts = o
		if o.Stdin != nil {
			b, err := io.ReadAll(o.Stdin)
			if err != nil {
				return err
			}
			gotStdin = string(b)
		} else {
			gotStdin = "<nil>"
		}
		_, _ = io.WriteString(o.Stdout, "out:"+strings.Join(o.Command, "|"))
		_, _ = io.WriteString(o.Stderr, "err:warn")
		return nil
	}

	stdout, stderr, err := execOn(t.Context(), c, home, strings.NewReader("hello stdin"), "--", "sh", "-c", "echo hi", "--help", "-T")
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if stdout != "out:sh|-c|echo hi|--help|-T" || stderr != "err:warn" {
		t.Errorf("stdout=%q stderr=%q", stdout, stderr)
	}
	if gotStdin != "hello stdin" {
		t.Errorf("stdin = %q, want hello stdin", gotStdin)
	}
	if gotTarget.Container != "web" || gotOpts.TTY {
		t.Errorf("target=%+v tty=%v", gotTarget, gotOpts.TTY)
	}
	if c.locked {
		t.Error("exec took the operation lock")
	}

	stdout, stderr, err = execOn(t.Context(), c, home, strings.NewReader("ignored"), "--no-stdin", "-T", "--", "true")
	if err != nil {
		t.Fatalf("exec --no-stdin: %v", err)
	}
	if gotStdin != "<nil>" || gotOpts.TTY {
		t.Errorf("--no-stdin got stdin=%q tty=%v", gotStdin, gotOpts.TTY)
	}
	if stdout != "out:true" || stderr != "err:warn" {
		t.Errorf("stdout=%q stderr=%q", stdout, stderr)
	}

	os.WriteFile("deploy.staging.yaml", []byte("environment: staging\n"), 0o644)
	appStaging := model.App{
		Project: "acme", Environment: "staging", Name: "web",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}},
	}
	if err := c.orch.Deploy(t.Context(), appStaging, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	_, _, err = execOn(t.Context(), c, home, nil, "--container", "web", "staging", "--", "id")
	if err != nil {
		t.Fatalf("exec staging: %v", err)
	}
	if !slices.Equal(gotOpts.Command, []string{"id"}) {
		t.Errorf("staging cmd = %v", gotOpts.Command)
	}

	os.WriteFile("deploy.yaml", []byte("project: acme\nenvironment: main\nname: web\ncontainers:\n  renamed-local:\n    image: busybox\n"), 0o644)
	_, _, err = execOn(t.Context(), c, home, nil, "--", "env")
	if err != nil {
		t.Fatalf("exec with uncommitted container edit in deploy.yaml: %v", err)
	}
	if gotTarget.Container != "web" {
		t.Errorf("expected live container web despite local deploy.yaml edit, got %q", gotTarget.Container)
	}
}

func TestExecReadOnlyClusterDirectory(t *testing.T) {
	c, home := execing(t)
	clusterDir := filepath.Join(home, "clusters", "default", "prod")
	if err := filepath.WalkDir(clusterDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.Chmod(path, 0o555)
		}
		return os.Chmod(path, 0o444)
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = filepath.WalkDir(clusterDir, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if d.IsDir() {
				return os.Chmod(path, 0o755)
			}
			return os.Chmod(path, 0o644)
		})
	})

	c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
		_, _ = io.WriteString(o.Stdout, "ro-ok")
		return nil
	}
	out, _, err := execOn(t.Context(), c, home, nil, "--", "true")
	if err != nil || out != "ro-ok" {
		t.Fatalf("exec on read-only cluster dir: out=%q err=%v", out, err)
	}
	if c.locked {
		t.Error("exec took the operation lock")
	}
}

func TestExecExitCodePropagationAndWriteErrors(t *testing.T) {
	c, home := execing(t)

	t.Run("remote non-zero exit returns silent ExitError", func(t *testing.T) {
		c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
			return &orchestrator.ExitError{Code: 42}
		}
		_, stderr, err := execOn(t.Context(), c, home, nil, "--", "sh", "-c", "exit 42")
		var exitErr *ExitError
		if !errors.As(err, &exitErr) || exitErr.Code != 42 || stderr != "" {
			t.Fatalf("err=%v stderr=%q, want ExitError{42} with empty stderr", err, stderr)
		}
	})

	t.Run("EPIPE returns silent ExitError 141", func(t *testing.T) {
		c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
			return syscall.EPIPE
		}
		_, stderr, err := execOn(t.Context(), c, home, nil, "--", "yes")
		var exitErr *ExitError
		if !errors.As(err, &exitErr) || exitErr.Code != 141 || stderr != "" {
			t.Fatalf("err=%v stderr=%q, want ExitError{141} with empty stderr", err, stderr)
		}
	})

	t.Run("non-EPIPE write error returns plain error without CRLF", func(t *testing.T) {
		c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
			return syscall.ENOSPC
		}
		_, stderr, err := execOn(t.Context(), c, home, nil, "--", "yes")
		var exitErr *ExitError
		if errors.As(err, &exitErr) || !errors.Is(err, syscall.ENOSPC) || stderr != "" {
			t.Fatalf("err=%v stderr=%q, want non-ExitError ENOSPC and empty stderr", err, stderr)
		}
	})
}

func TestExecUsageDeployFileAndTargetingErrors(t *testing.T) {
	c, home := execing(t)
	webDir, _ := os.Getwd()
	emptyDir := t.TempDir()

	multi := model.App{
		Project: "acme", Environment: "main", Name: "multi",
		Containers: []model.Container{
			{Name: "worker", Image: "example.test/worker:1", Replicas: 1},
			{Name: "web", Image: "example.test/web:1", Replicas: 1},
		},
	}
	if err := c.orch.Deploy(t.Context(), multi, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	cronOnly := model.App{
		Project: "acme", Environment: "main", Name: "crononly",
		Cron: []model.Cron{{Name: "cleanup", Image: "example.test/c:1", Schedule: "0 3 * * *"}},
	}
	if err := c.orch.Deploy(t.Context(), cronOnly, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	multiDir := t.TempDir()
	writeApp(t, multiDir, "name: multi\n")
	cronDir := t.TempDir()
	writeApp(t, cronDir, "name: crononly\n")
	missingDir := t.TempDir()
	writeApp(t, missingDir, "name: ghost\n")

	cases := []struct {
		name  string
		dir   string
		setup func()
		args  []string
		want  string
	}{
		{"empty container flag", webDir, nil, []string{"--container", "", "--", "true"}, "--container is empty; give a container name"},
		{"empty instance flag", webDir, nil, []string{"--instance", "", "--", "true"}, "--instance is empty; give an instance name"},
		{"tty and no-tty conflict", webDir, nil, []string{"--tty", "-T", "--", "true"}, "--tty and --no-tty cannot be used together"},
		{"trailing separator", webDir, nil, []string{"--"}, "give a command after --"},
		{"too many args before separator", webDir, nil, []string{"echo", "hi"}, "too many arguments before --; place -- before the command"},
		{"empty environment", webDir, nil, []string{"", "--", "true"}, "the environment named is empty"},
		{"missing command without separator", webDir, nil, nil, "give a command after --"},
		{"missing deploy.yaml", emptyDir, nil, []string{"--", "true"}, "there is no deploy.yaml here; run mooctl exec in the app's directory"},
		{"missing deploy.env.yaml", webDir, nil, []string{"sh", "--", "true"}, "there is no deploy.sh.yaml here (commands in the default environment go after --)"},
		{"missing app", missingDir, nil, []string{"--", "true"}, "there is no app ghost on prod"},
		{"cron-only app", cronDir, nil, []string{"--", "true"}, "crononly on prod has no containers"},
		{"ambiguous container", multiDir, nil, []string{"--", "true"}, "multi on prod has containers web, worker; pass --container <name>"},
		{"unknown container", multiDir, nil, []string{"--container", "db", "--", "true"}, "multi on prod has no container db (it has web, worker)"},
		{"no running replicas", webDir, func() {
			c.orch.NoReplicas = map[model.AppRef]bool{{Project: "acme", Environment: "main", Name: "web"}: true}
		}, []string{"--", "true"}, "web in web on prod has no running replicas"},
		{"instance not found", webDir, nil, []string{"--instance", "web-99", "--", "true"}, "web on prod has no instance web-99"},
		{"instance cron", webDir, func() {
			c.orch.ExecReplicas = map[model.AppRef][]orchestrator.ExecReplica{
				{Project: "acme", Environment: "main", Name: "web"}: {{Instance: "cron-1", Container: "cleanup", Running: true, Cron: true}},
			}
		}, []string{"--instance", "cron-1", "--", "true"}, "instance cron-1 belongs to a cron job; mooctl exec only targets app containers"},
		{"instance stopping", webDir, func() {
			c.orch.ExecReplicas = map[model.AppRef][]orchestrator.ExecReplica{
				{Project: "acme", Environment: "main", Name: "web"}: {{Instance: "web-term", Container: "web", Running: true, Terminating: true}},
			}
		}, []string{"--instance", "web-term", "--", "true"}, "instance web-term is stopping"},
		{"instance not running", webDir, func() {
			c.orch.ExecReplicas = map[model.AppRef][]orchestrator.ExecReplica{
				{Project: "acme", Environment: "main", Name: "web"}: {{Instance: "web-wait", Container: "web", Running: false}},
			}
		}, []string{"--instance", "web-wait", "--", "true"}, "instance web-wait is not running"},
		{"instance mismatch", multiDir, nil, []string{"--container", "worker", "--instance", "web-1", "--", "true"}, "instance web-1 runs container web, not worker"},
		{"pre-upgrade race without instance", webDir, func() {
			c.orch.Fail("Exec", orchestrator.ErrNoContainer)
		}, []string{"--", "true"}, "target replica stopped before the session started; try again"},
		{"pre-upgrade race with instance", webDir, func() {
			c.orch.Fail("Exec", orchestrator.ErrNoContainer)
		}, []string{"--instance", "web-1", "--", "true"}, "instance web-1 stopped before the session started"},
	}

	var transcript strings.Builder
	for _, tc := range cases {
		c.orch.NoReplicas = nil
		c.orch.ExecReplicas = nil
		c.orch.Fail("Exec", nil)
		c.orch.OnExec = nil
		if tc.setup != nil {
			tc.setup()
		}
		t.Chdir(tc.dir)
		stdout, stderr, err := execOn(t.Context(), c, home, nil, tc.args...)
		if err == nil || err.Error() != tc.want || stdout != "" || stderr != "" {
			t.Errorf("%s: stdout=%q stderr=%q err=%v, want %q", tc.name, stdout, stderr, err, tc.want)
		}
		fmt.Fprintf(&transcript, "# %s\n$ mooctl exec %s\nError: %v\n", tc.name, typed(tc.args), err)
	}
	t.Chdir(webDir)
	golden(t, "exec-refusals.golden", transcript.String())
}

func TestExecDialFailureAndEmptyCluster(t *testing.T) {
	c, home := execing(t)
	c.hosts["root@h1"].unreachable = true
	if _, _, err := execOn(t.Context(), c, home, nil, "--", "true"); err == nil || !strings.Contains(err.Error(), "connecting to prod:") {
		t.Errorf("exec dial failure = %v, want connecting to prod:", err)
	}

	emptyCluster, emptyHome := fakeProd(t)
	t.Chdir(webApp(t))
	_, _, err := execOn(t.Context(), emptyCluster, emptyHome, nil, "--", "true")
	if err == nil || err.Error() != "cluster prod has no nodes yet; add one with mooctl -c prod cluster node-add" {
		t.Errorf("exec on empty cluster = %v", err)
	}
}

func TestSplitExecArgsHandlesFlagValueDashDash(t *testing.T) {
	t.Parallel()
	vf := map[string]bool{
		"-c": true, "--cluster": true, "-C": true, "--dir": true, "--ssh-key": true,
		"-container": true, "--container": true, "-instance": true, "--instance": true,
	}
	pos, cmd, has := splitExecArgs([]string{"--container", "--"}, vf)
	if has || len(pos) != 0 || len(cmd) != 0 {
		t.Errorf("got pos=%v cmd=%v has=%v", pos, cmd, has)
	}
	pos, cmd, has = splitExecArgs([]string{"--container", "--", "--", "echo", "--"}, vf)
	if !has || len(pos) != 0 || !slices.Equal(cmd, []string{"echo", "--"}) {
		t.Errorf("got pos=%v cmd=%v has=%v", pos, cmd, has)
	}
	pos, cmd, has = splitExecArgs([]string{"--container=web", "staging", "--", "sh", "-c", "echo hi"}, vf)
	if !has || !slices.Equal(pos, []string{"staging"}) || !slices.Equal(cmd, []string{"sh", "-c", "echo hi"}) {
		t.Errorf("got pos=%v cmd=%v has=%v", pos, cmd, has)
	}
	pos, cmd, has = splitExecArgs([]string{"-c", "prod", "staging", "-T", "--container", "web", "--", "--help"}, vf)
	if !has || !slices.Equal(pos, []string{"staging"}) || !slices.Equal(cmd, []string{"--help"}) {
		t.Errorf("flags after env / global flags: pos=%v cmd=%v has=%v", pos, cmd, has)
	}
	pos, cmd, has = splitExecArgs([]string{"-1", "--", "echo"}, vf)
	if !has || !slices.Equal(pos, []string{"-1"}) || !slices.Equal(cmd, []string{"echo"}) {
		t.Errorf("non-letter dash token: pos=%v cmd=%v has=%v", pos, cmd, has)
	}
}

func TestExecGlobalFlagsAfterSubcommandFlagsAfterEnvAndInstanceInfer(t *testing.T) {
	c, home := execing(t)
	os.WriteFile("deploy.staging.yaml", []byte("environment: staging\n"), 0o644)
	appStaging := model.App{
		Project: "acme", Environment: "staging", Name: "web",
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Replicas: 1},
			{Name: "worker", Image: "example.test/worker:1", Replicas: 1},
		},
	}
	if err := c.orch.Deploy(t.Context(), appStaging, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	var gotTarget orchestrator.ExecReplica
	var gotCmd []string
	c.orch.OnExec = func(_ context.Context, target orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
		gotTarget = target
		gotCmd = o.Command
		return nil
	}

	runRaw := func(args ...string) error {
		var out, errs bytes.Buffer
		env := fakeEnvFor(c, home, nil)
		env.Stdout, env.Stderr = &out, &errs
		return New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
	}

	if err := runRaw("exec", "-c", "prod", "--", "echo", "hi"); err != nil {
		t.Fatalf("exec -c prod -- echo hi: %v", err)
	}
	if !slices.Equal(gotCmd, []string{"echo", "hi"}) {
		t.Errorf("cmd = %v", gotCmd)
	}

	if err := runRaw("exec", "-c", "prod", "staging", "-T", "--container", "worker", "--", "--help"); err != nil {
		t.Fatalf("exec with flags after env: %v", err)
	}
	if gotTarget.Container != "worker" || !slices.Equal(gotCmd, []string{"--help"}) {
		t.Errorf("target=%+v cmd=%v", gotTarget, gotCmd)
	}

	if err := runRaw("exec", "-c", "prod", "staging", "--instance", "worker-1", "--", "id"); err != nil {
		t.Fatalf("exec --instance inferring container: %v", err)
	}
	if gotTarget.Instance != "worker-1" || gotTarget.Container != "worker" {
		t.Errorf("inferred target = %+v", gotTarget)
	}

	if err := runRaw("exec", "-c", "prod", "-1", "--", "echo"); err == nil {
		t.Errorf("expected error for -1 before --")
	}
	if err := runRaw("exec", "-c", "prod", "--bogus", "--", "echo"); err == nil {
		t.Errorf("expected error for unknown flag --bogus before --")
	}

	badDir := t.TempDir()
	os.WriteFile(filepath.Join(badDir, "deploy.yaml"), []byte(":::bad yaml\n"), 0o644)
	t.Chdir(badDir)
	if err := runRaw("exec", "-c", "prod", "--", "true"); err == nil || !strings.Contains(err.Error(), "deploy.yaml") {
		t.Errorf("corrupt deploy.yaml err = %v", err)
	}
}

func TestExecNonTTYSignalReturnsSilentExitCode(t *testing.T) {
	c, home := execing(t)
	started := make(chan struct{})
	c.orch.OnExec = func(ctx context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
		close(started)
		<-ctx.Done()
		return context.Cause(ctx)
	}

	var out, errs bytes.Buffer
	env := fakeEnvFor(c, home, nil)
	env.Stdout, env.Stderr = &out, &errs
	done := make(chan error, 1)
	go func() {
		done <- New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sleep", "60"})
	}()
	<-started
	p, _ := os.FindProcess(os.Getpid())
	_ = p.Signal(syscall.SIGTERM)

	err := <-done
	var exitErr *ExitError
	if !errors.As(err, &exitErr) || exitErr.Code != 128+int(syscall.SIGTERM) || errs.Len() != 0 {
		t.Fatalf("err=%v stderr=%q, want silent ExitError{%d}", err, errs.String(), 128+int(syscall.SIGTERM))
	}
}

func FuzzSplitExecArgs(f *testing.F) {
	f.Add("--container web staging -- sh -c hi")
	f.Add("-c -- -- echo --")
	f.Add("-1 -- echo")
	f.Add("--")
	f.Add("")
	vf := map[string]bool{
		"-c": true, "--cluster": true, "-C": true, "--dir": true, "--ssh-key": true,
		"-container": true, "--container": true, "-instance": true, "--instance": true,
	}
	f.Fuzz(func(t *testing.T, line string) {
		raw := strings.Fields(line)
		pos, cmd, has := splitExecArgs(raw, vf)
		if !has && cmd != nil {
			t.Fatalf("hasDashDash=false but cmd=%v", cmd)
		}
		if len(pos)+len(cmd) > len(raw) {
			t.Fatalf("pos(%d)+cmd(%d) > raw(%d)", len(pos), len(cmd), len(raw))
		}
		if has {
			if idx := len(raw) - len(cmd) - 1; idx < 0 || raw[idx] != "--" {
				t.Fatalf("hasDashDash=true but raw[%d] != -- in %v", idx, raw)
			}
		}
	})
}
