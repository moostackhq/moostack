package cli

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

func TestDeployGitStreamsBuildLogsAndDeploysApp(t *testing.T) {
	ts, svc, orch, _, tok, pin := newDirectTestServer(t)

	digestHex := strings.Repeat("d", 64)
	imgRef := registry.Name + "/acme/prod/shop/web@sha256:" + digestHex

	var seenSpec model.BuildJobSpec
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
		seenSpec = spec
		onLog("[git-clone] checked out main")
		onLog("[buildkit] step 1/2 FROM alpine")
		parsed := model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "shop",
			Containers:  []model.ContainerSpec{{Name: "web", Port: 8080, Replicas: 1}},
			Routes:      []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		if err := svc.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
			Spec:         &parsed,
			BuiltImages:  map[string]string{"web": imgRef},
			Architecture: spec.Architecture,
		}); err != nil {
			return model.BuildJobResult{}, err
		}
		return model.BuildJobResult{ExitCode: 0}, nil
	}

	home := t.TempDir()
	t.Setenv("MOOCTL_TOKEN", tok)
	t.Setenv("MOOCTL_CERT_PIN", pin)
	t.Setenv("MOOCTL_GIT_TOKEN", "ghp_cli_secret_999")

	var stdout, stderr bytes.Buffer
	env := Env{
		Home:      home,
		ConfigDir: filepath.Join(home, ".config"),
		CacheDir:  filepath.Join(home, ".cache"),
		Dir:       t.TempDir(),
		LocalUser: "op",
		Stdout:    &stdout,
		Stderr:    &stderr,
		Root:      filepath.Join(home, "clusters"),
		Exit:      func(int) {},
	}

	err := New(env).Run(t.Context(), []string{
		"mooctl", "--server", ts.URL, "deploy",
		"--git", "https://github.com/acme/shop.git",
		"--ref", "main",
		"-y",
	})
	if err != nil {
		t.Fatalf("mooctl deploy --git failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout.String(), stderr.String())
	}

	if seenSpec.Git.URL != "https://github.com/acme/shop.git" || seenSpec.Git.Ref != "main" {
		t.Fatalf("unexpected build spec git: %+v", seenSpec.Git)
	}
	if seenSpec.Credentials == nil || seenSpec.Credentials.Token != "ghp_cli_secret_999" {
		t.Fatalf("expected MOOCTL_GIT_TOKEN to reach build spec, got %+v", seenSpec.Credentials)
	}
	if !strings.Contains(stderr.String(), "[buildkit] step 1/2 FROM alpine") {
		t.Errorf("stderr missing streamed build log:\n%s", stderr.String())
	}
	if strings.Contains(stdout.String(), "ghp_cli_secret_999") || strings.Contains(stderr.String(), "ghp_cli_secret_999") {
		t.Error("CLI output leaked MOOCTL_GIT_TOKEN!")
	}
	if !strings.Contains(stdout.String(), "Deployed shop") || !strings.Contains(stdout.String(), imgRef) {
		t.Errorf("stdout missing deploy summary:\n%s", stdout.String())
	}
}

func TestDeployGitRejectsInvalidCombinations(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	env := Env{Dir: t.TempDir(), Stdout: &stdout, Stderr: &stderr, Exit: func(int) {}}

	if err := New(env).Run(t.Context(), []string{"mooctl", "deploy", "--git", "https://github.com/a/b.git", "--remove"}); err == nil {
		t.Error("expected --git + --remove to fail")
	}

	missingKey := filepath.Join(t.TempDir(), "nonexistent.pem")
	_ = os.Remove(missingKey)
	if err := New(env).Run(t.Context(), []string{"mooctl", "deploy", "--git", "git@github.com:a/b.git", "--git-ssh-key", missingKey}); err == nil {
		t.Error("expected missing --git-ssh-key file to fail")
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "deploy", "--git", ""}); err == nil {
		t.Error("expected empty --git to fail rather than fall through")
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "deploy", "--ref", "main"}); err == nil {
		t.Error("expected --ref without --git to fail")
	}
}

func TestDeployGitRequiresConfirmationAndShowsOverwriteTarget(t *testing.T) {
	ts, svc, orch, _, tok, pin := newDirectTestServer(t)

	digestHex := strings.Repeat("e", 64)
	imgRef := registry.Name + "/acme/prod/shop/web@sha256:" + digestHex
	var buildJobs atomic.Int32
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
		if !spec.PlanOnly {
			buildJobs.Add(1)
		}
		parsed := model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "shop",
			Containers:  []model.ContainerSpec{{Name: "web", Port: 8080, Replicas: 1}},
		}
		rep := builder.BuildResultReport{
			Spec:         &parsed,
			Architecture: spec.Architecture,
			CommitSHA:    strings.Repeat("f", 40),
		}
		if !spec.PlanOnly {
			rep.BuiltImages = map[string]string{"web": imgRef}
		}
		_ = svc.BuilderTokens().RecordResult(spec.BuildID, rep)
		return model.BuildJobResult{}, nil
	}

	home := t.TempDir()
	t.Setenv("MOOCTL_TOKEN", tok)
	t.Setenv("MOOCTL_CERT_PIN", pin)

	makeEnv := func(stdout, stderr *bytes.Buffer, term terminal.Terminal) Env {
		e := Env{
			Home:      home,
			ConfigDir: filepath.Join(home, ".config"),
			CacheDir:  filepath.Join(home, ".cache"),
			Dir:       t.TempDir(),
			LocalUser: "op",
			Stdout:    stdout,
			Stderr:    stderr,
			Root:      filepath.Join(home, "clusters"),
			Exit:      func(int) {},
		}
		if term != nil {
			e.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
				if c, ok := term.(io.Closer); ok {
					return term, c
				}
				return term, nil
			}
		}
		return e
	}

	var out1, err1 bytes.Buffer
	err := New(makeEnv(&out1, &err1, nil)).Run(t.Context(), []string{
		"mooctl", "--server", ts.URL, "deploy", "--git", "https://github.com/acme/repo-one.git",
	})
	if err == nil || !strings.Contains(err.Error(), "-y") {
		t.Fatalf("non-interactive git deploy without -y = %v, want confirmation error", err)
	}
	if buildJobs.Load() != 0 {
		t.Fatalf("non-interactive refusal started %d build jobs, want 0", buildJobs.Load())
	}

	var out2, err2 bytes.Buffer
	ptNo := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "n", nil }}
	err = New(makeEnv(&out2, &err2, ptNo)).Run(t.Context(), []string{
		"mooctl", "--server", ts.URL, "deploy", "--git", "https://github.com/acme/repo-one.git",
	})
	if err == nil || !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("declined git deploy = %v, want aborted", err)
	}
	if buildJobs.Load() != 0 {
		t.Fatalf("declined git deploy started %d build jobs, want 0", buildJobs.Load())
	}
	if !strings.Contains(err2.String(), "Action: create app acme/prod/shop") {
		t.Fatalf("preview missing create action:\n%s", err2.String())
	}

	var out3, err3 bytes.Buffer
	ptYes := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "y", nil }}
	if err := New(makeEnv(&out3, &err3, ptYes)).Run(t.Context(), []string{
		"mooctl", "--server", ts.URL, "deploy", "--git", "https://github.com/acme/repo-one.git",
	}); err != nil {
		t.Fatalf("interactive git deploy accept failed: %v", err)
	}

	var out4, err4 bytes.Buffer
	ptNo2 := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "n", nil }}
	err = New(makeEnv(&out4, &err4, ptNo2)).Run(t.Context(), []string{
		"mooctl", "--server", ts.URL, "deploy", "--git", "https://github.com/acme/repo-two.git",
	})
	if err == nil || !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("second repo declined = %v, want aborted", err)
	}
	if !strings.Contains(err4.String(), "Action: update app acme/prod/shop") ||
		!strings.Contains(err4.String(), "Replacing Git repository: https://github.com/acme/repo-one.git -> https://github.com/acme/repo-two.git") {
		t.Fatalf("overwrite preview missing update/repo-replacement lines:\n%s", err4.String())
	}

	emptyKH := filepath.Join(t.TempDir(), "empty_known_hosts")
	if err := os.WriteFile(emptyKH, []byte("  \r\n\t "), 0o600); err != nil {
		t.Fatal(err)
	}
	var out5, err5 bytes.Buffer
	err = New(makeEnv(&out5, &err5, nil)).Run(t.Context(), []string{
		"mooctl", "--server", ts.URL, "deploy", "--git", "https://github.com/acme/repo-one.git",
		"--git-known-hosts", emptyKH, "-y",
	})
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("empty --git-known-hosts = %v, want empty error", err)
	}
}

func TestDeployGitSupportsClusterSecretStoreAndPreviewsOverwrites(t *testing.T) {
	ts, svc, orch, _, tok, pin := newDirectTestServer(t)

	digestHex := strings.Repeat("c", 64)
	commitA := strings.Repeat("a", 40)
	imgRef := registry.Name + "/acme/prod/shop/web@sha256:" + digestHex

	var seenBuildRef string
	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
		parsed := model.AppSpec{
			Project:     "acme",
			Environment: "prod",
			Name:        "shop",
			Containers: []model.ContainerSpec{{
				Name: "web", Port: 8080, Replicas: 1,
				Env: map[string]string{"DB_PASS": "${secrets.DB_PASS}"},
			}},
		}
		rep := builder.BuildResultReport{
			Spec:         &parsed,
			Architecture: spec.Architecture,
			CommitSHA:    commitA,
		}
		if !spec.PlanOnly {
			seenBuildRef = spec.Git.Ref
			rep.BuiltImages = map[string]string{"web": imgRef}
		}
		if err := svc.BuilderTokens().RecordResult(spec.BuildID, rep); err != nil {
			return model.BuildJobResult{}, err
		}
		return model.BuildJobResult{}, nil
	}

	if err := orch.Deploy(t.Context(), model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.PutAppSecrets(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}, map[string]string{
		"DB_PASS": "console-managed-pass",
	}); err != nil {
		t.Fatal(err)
	}

	fc, home := fakeProd(t)
	mustRun(t, fc, home, "cluster", "node-add", "root@h1")
	prodRef, err := clusterdir.ParseRef("prod")
	if err != nil {
		t.Fatal(err)
	}
	clusterPath := prodRef.Dir(filepath.Join(home, "clusters"))

	recip, err := secretstore.GenerateAgeKey("test-op")
	if err != nil {
		t.Fatal(err)
	}
	clusterSecretPath := filepath.Join(clusterPath, "secrets", "acme", "prod", "shop.enc.yaml")
	if err := os.MkdirAll(filepath.Dir(clusterSecretPath), 0o755); err != nil {
		t.Fatal(err)
	}
	secStore, err := secretstore.Init(clusterSecretPath, recip.Recipient)
	if err != nil {
		t.Fatal(err)
	}
	secStore.SetCacheDir(filepath.Join(home, ".cache"))
	if err := secStore.Put("DB_PASS", secretstore.Secret{Value: "cluster-store-pass"}); err != nil {
		t.Fatal(err)
	}
	if err := secStore.Save(); err != nil {
		t.Fatal(err)
	}

	t.Setenv("MOOCTL_KEY", recip.Identity.String())

	var out, errBuf bytes.Buffer
	ptYes := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "y", nil }}
	env := fakeEnvFor(fc, home, nil)
	env.Dir = t.TempDir()
	env.Stdout = &out
	env.Stderr = &errBuf
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return ptYes, io.NopCloser(nil) }
	env.APIClient = func(_ context.Context, _ remote, _ clusterdir.Cluster, _ orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
		cl, err := apiclient.NewDirect(ts.URL, tok, pin)
		return cl, func() {}, err
	}

	if err := New(env).Run(t.Context(), []string{
		"mooctl", "-c", "prod", "deploy",
		"--git", "https://github.com/acme/shop.git", "--ref", "main",
		"--secrets", "cluster:acme/prod/shop",
	}); err != nil {
		t.Fatalf("deploy --git --secrets cluster:acme/prod/shop failed: %v\nstderr:\n%s", err, errBuf.String())
	}

	if !strings.Contains(errBuf.String(), "DB_PASS: value differs from cluster (will overwrite)") {
		t.Fatalf("confirmation preview missing DB_PASS overwrite line:\n%s", errBuf.String())
	}
	if seenBuildRef != commitA {
		t.Fatalf("build fetched ref %q, want confirmed commit %q", seenBuildRef, commitA)
	}
	liveSecs, err := orch.AppSecrets(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	if liveSecs["DB_PASS"] != "cluster-store-pass" {
		t.Fatalf("live DB_PASS = %q, want cluster-store-pass", liveSecs["DB_PASS"])
	}
}
