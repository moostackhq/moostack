package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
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
