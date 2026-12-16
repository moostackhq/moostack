package main

import (
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestConsoleBuildsForEveryPlatform(t *testing.T) {
	if testing.Short() {
		t.Skip("builds console twice")
	}
	t.Parallel()
	for _, arch := range []string{"arm64", "amd64"} {
		t.Run("linux/"+arch, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command("go", "build", "-o", filepath.Join(t.TempDir(), "console"), ".")
			cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("%v\n%s", err, out)
			}
		})
	}
}

func readWorkflowBuildStep(t *testing.T, root string) (env map[string]string, run string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "release.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var wf struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string            `yaml:"name"`
				Env  map[string]string `yaml:"env"`
				Run  string            `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &wf); err != nil {
		t.Fatal(err)
	}
	for _, job := range wf.Jobs {
		for _, step := range job.Steps {
			if step.Name == "Build" {
				return step.Env, step.Run
			}
		}
	}
	t.Fatal("release.yml has no Build step")
	return nil, ""
}

func copyRepoWithCleanGitCommit(t *testing.T, src, dst, commitTime string) string {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == ".git" || rel == "dist" || d.Name() == "node_modules" {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm())
	})
	if err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = dst
		cmd.Env = append(os.Environ(),
			"GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_GLOBAL=/dev/null",
			"GIT_AUTHOR_NAME=Builder",
			"GIT_AUTHOR_EMAIL=builder@example.com",
			"GIT_COMMITTER_NAME=Builder",
			"GIT_COMMITTER_EMAIL=builder@example.com",
			"GIT_AUTHOR_DATE="+commitTime,
			"GIT_COMMITTER_DATE="+commitTime,
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-q", "-b", "main")
	runGit("add", ".")
	runGit("commit", "-q", "-m", "snapshot")
	return runGit("rev-parse", "HEAD")
}

func TestTheReleaseBuildSetsConsoleMetadataAndIsReproducible(t *testing.T) {
	if testing.Short() {
		t.Skip("builds console")
	}
	t.Parallel()
	root := filepath.Join("..", "..")
	stepEnv, stepRun := readWorkflowBuildStep(t, root)
	if stepEnv["CGO_ENABLED"] != "0" {
		t.Fatalf("release.yml Build step env CGO_ENABLED = %q, want \"0\"", stepEnv["CGO_ENABLED"])
	}
	build := regexp.MustCompile(`(?m)^.*go build.*\./cmd/console$`).FindString(stepRun)
	if build == "" {
		t.Fatal("the release workflow has no line that builds ./cmd/console")
	}
	for _, want := range []string{
		"-trimpath",
		"-tags release",
		"-s -w -buildid=",
		"-X github.com/moostackhq/moostack/internal/buildinfo.version=edge",
		"-X github.com/moostackhq/moostack/internal/buildinfo.commit=$GITHUB_SHA",
		"-X github.com/moostackhq/moostack/internal/buildinfo.channel=edge",
	} {
		if !strings.Contains(build, want) {
			t.Fatalf("the release workflow builds console without %s:\n%s", want, build)
		}
	}

	const commitTime = "2026-12-16T10:00:00Z"
	repo1 := filepath.Join(t.TempDir(), "console-alpha")
	repo2 := filepath.Join(t.TempDir(), "console-beta-longer-path")
	commit := copyRepoWithCleanGitCommit(t, root, repo1, commitTime)
	commit2 := copyRepoWithCleanGitCommit(t, root, repo2, commitTime)
	if commit != commit2 {
		t.Fatalf("clean git snapshots diverged: %s != %s", commit, commit2)
	}
	short := commit[:7]

	arch := "amd64"
	if runtime.GOOS == "linux" {
		arch = runtime.GOARCH
	}
	buildOnce := func(repoDir, outDir string) []byte {
		cmd := exec.Command("bash", "-euc", build)
		cmd.Dir = repoDir
		env := append(os.Environ(), "GITHUB_SHA="+commit, "arch="+arch, "dir="+outDir)
		for k, v := range stepEnv {
			env = append(env, k+"="+v)
		}
		cmd.Env = env
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		built, err := os.ReadFile(filepath.Join(outDir, "console-"+arch))
		if err != nil {
			t.Fatal(err)
		}
		return built
	}

	out1 := t.TempDir()
	built1 := buildOnce(repo1, out1)
	built2 := buildOnce(repo2, t.TempDir())
	if !bytes.Equal(built1, built2) {
		t.Errorf("console built from two distinct checkout paths is not byte-for-byte reproducible")
	}
	if bytes.Contains(built1, []byte(repo1)) || bytes.Contains(built2, []byte(repo2)) {
		t.Errorf("release console binary embeds host checkout path")
	}

	if runtime.GOOS == "linux" {
		var stdout, stderr bytes.Buffer
		cmd := exec.Command(filepath.Join(out1, "console-"+arch), "--version")
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("console --version: %v\nstderr: %s", err, stderr.String())
		}
		if got, want := stdout.String(), "console edge ("+short+")\n"; got != want || stderr.Len() != 0 {
			t.Errorf("console --version = (%q, %q), want (%q, \"\")", got, stderr.String(), want)
		}

		localBin := filepath.Join(t.TempDir(), "console-dev")
		bcmd := exec.Command("go", "build", "-o", localBin, "./cmd/console")
		bcmd.Dir = repo1
		bcmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := bcmd.CombinedOutput(); err != nil {
			t.Fatalf("local console build: %v\n%s", err, out)
		}
		stdout.Reset()
		stderr.Reset()
		cmd = exec.Command(localBin, "--version")
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("local console --version: %v\nstderr: %s", err, stderr.String())
		}
		if got, want := stdout.String(), "console dev ("+short+")\n"; got != want || stderr.Len() != 0 {
			t.Errorf("local console --version = (%q, %q), want (%q, \"\")", got, stderr.String(), want)
		}
	}
}
