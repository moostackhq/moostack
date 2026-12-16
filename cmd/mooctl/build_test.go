package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/release"
)

func TestMooctlBuildsForEveryPlatform(t *testing.T) {
	if testing.Short() {
		t.Skip("builds mooctl four times")
	}
	t.Parallel()
	for _, platform := range [][2]string{{"darwin", "arm64"}, {"darwin", "amd64"}, {"linux", "arm64"}, {"linux", "amd64"}} {
		t.Run(platform[0]+"/"+platform[1], func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command("go", "build", "-o", filepath.Join(t.TempDir(), "mooctl"), ".")
			cmd.Env = append(os.Environ(), "GOOS="+platform[0], "GOARCH="+platform[1], "CGO_ENABLED=0")
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("%v\n%s", err, out)
			}
		})
	}
}

func TestAReleaseBuildHasNoDevCommands(t *testing.T) {
	if testing.Short() {
		t.Skip("builds mooctl twice")
	}
	t.Parallel()
	for tags, has := range map[string]bool{"": true, "release": false} {
		t.Run("tags="+tags, func(t *testing.T) {
			t.Parallel()
			mooctl := filepath.Join(t.TempDir(), "mooctl")
			if out, err := exec.Command("go", "build", "-tags", tags, "-o", mooctl, ".").CombinedOutput(); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			out, err := exec.Command(mooctl, "dev", "console", "deploy", "--help").CombinedOutput()
			if got := err == nil && strings.Contains(string(out), "mooctl dev console deploy"); got != has {
				t.Errorf("built with the tags %q, mooctl dev console deploy --help: %v\n%s", tags, err, out)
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

func TestTheReleaseBuildSetsTheCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("builds mooctl")
	}
	t.Parallel()
	root := filepath.Join("..", "..")
	stepEnv, stepRun := readWorkflowBuildStep(t, root)
	if stepEnv["CGO_ENABLED"] != "0" {
		t.Fatalf("release.yml Build step env CGO_ENABLED = %q, want \"0\"", stepEnv["CGO_ENABLED"])
	}
	build := regexp.MustCompile(`(?m)^.*go build.*\./cmd/mooctl$`).FindString(stepRun)
	if build == "" {
		t.Fatal("the release workflow has no line that builds ./cmd/mooctl")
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
			t.Fatalf("the release workflow builds mooctl without %s:\n%s", want, build)
		}
	}

	const commitTime = "2026-12-16T10:00:00Z"
	repo1 := filepath.Join(t.TempDir(), "checkout-alpha")
	repo2 := filepath.Join(t.TempDir(), "checkout-beta-longer-path")
	commit := copyRepoWithCleanGitCommit(t, root, repo1, commitTime)
	commit2 := copyRepoWithCleanGitCommit(t, root, repo2, commitTime)
	if commit != commit2 {
		t.Fatalf("clean git snapshots diverged: %s != %s", commit, commit2)
	}
	short := commit[:7]

	buildOnce := func(repoDir, outDir string) []byte {
		cmd := exec.Command("bash", "-euc", build)
		cmd.Dir = repoDir
		env := append(os.Environ(), "GITHUB_SHA="+commit, "os="+runtime.GOOS, "arch="+runtime.GOARCH, "dir="+outDir)
		for k, v := range stepEnv {
			env = append(env, k+"="+v)
		}
		cmd.Env = env
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		built, err := os.ReadFile(filepath.Join(outDir, "mooctl"))
		if err != nil {
			t.Fatal(err)
		}
		return built
	}

	out1 := t.TempDir()
	built1 := buildOnce(repo1, out1)
	built2 := buildOnce(repo2, t.TempDir())
	if !bytes.Equal(built1, built2) {
		t.Errorf("mooctl built from two distinct checkout paths is not byte-for-byte reproducible")
	}
	if bytes.Contains(built1, []byte(repo1)) || bytes.Contains(built2, []byte(repo2)) {
		t.Errorf("release mooctl binary embeds host checkout path")
	}

	bin := filepath.Join(out1, "mooctl")
	runBin := func(extraEnv []string, args ...string) (stdout, stderr string, exitCode int) {
		var outBuf, errBuf bytes.Buffer
		cmd := exec.Command(bin, args...)
		if extraEnv != nil {
			cmd.Env = extraEnv
		}
		cmd.Stdout, cmd.Stderr = &outBuf, &errBuf
		err := cmd.Run()
		if err != nil {
			var ee *exec.ExitError
			if !errors.As(err, &ee) {
				t.Fatalf("exec %v: %v", args, err)
			}
			exitCode = ee.ExitCode()
		}
		return outBuf.String(), errBuf.String(), exitCode
	}

	if stdout, stderr, code := runBin(nil, "--version"); code != 0 || stdout != "mooctl edge ("+short+")\n" || stderr != "" {
		t.Errorf("mooctl --version = (code=%d, %q, %q), want (0, %q, \"\")", code, stdout, stderr, "mooctl edge ("+short+")\n")
	}

	if stdout, stderr, code := runBin(nil, "version", "--short"); code != 0 || stdout != "edge-"+short+"\n" || stderr != "" {
		t.Errorf("mooctl version --short = (code=%d, %q, %q), want (0, %q, \"\")", code, stdout, stderr, "edge-"+short+"\n")
	}

	if stdout, stderr, code := runBin(nil, "version"); code != 0 || stderr != "" ||
		!strings.Contains(stdout, "version:  edge\n") ||
		!strings.Contains(stdout, "channel:  edge\n") ||
		!strings.Contains(stdout, "commit:   "+commit+"\n") ||
		!strings.Contains(stdout, "date:     "+commitTime+"\n") {
		t.Errorf("mooctl version = (code=%d, %q, %q)", code, stdout, stderr)
	}

	stdout, stderr, code := runBin(nil, "version", "--json")
	if code != 0 || stderr != "" {
		t.Fatalf("mooctl version --json = (code=%d, stderr=%q)", code, stderr)
	}
	var gotInfo buildinfo.Info
	if err := json.Unmarshal([]byte(stdout), &gotInfo); err != nil {
		t.Fatalf("unmarshal version --json: %v\n%s", err, stdout)
	}
	if gotInfo.Version != "edge" || gotInfo.Channel != buildinfo.ChannelEdge || gotInfo.Commit != commit || gotInfo.CommitTime != commitTime || gotInfo.Dirty {
		t.Errorf("version --json = %+v, want edge/edge/%s/%s/dirty=false", gotInfo, commit, commitTime)
	}

	minimalEnv := []string{"PATH=" + os.Getenv("PATH")}
	if stdout, stderr, code := runBin(minimalEnv, "--version"); code != 0 || stdout != "mooctl edge ("+short+")\n" || stderr != "" {
		t.Errorf("mooctl --version without HOME = (code=%d, %q, %q)", code, stdout, stderr)
	}
	if stdout, stderr, code := runBin(minimalEnv, "version", "--json"); code != 0 || stderr != "" || !strings.Contains(stdout, `"channel": "edge"`) {
		t.Errorf("mooctl version --json without HOME = (code=%d, %q, %q)", code, stdout, stderr)
	}

	if stdout, stderr, code := runBin(nil, "-v"); code != 1 || stdout != "" || stderr != "mooctl: flag provided but not defined: -v\n" {
		t.Errorf("mooctl -v = (code=%d, stdout=%q, stderr=%q), want exit 1, empty stdout, single-line stderr", code, stdout, stderr)
	}
	if stdout, stderr, code := runBin(nil, "version", "--short", "--json"); code != 1 || stdout != "" || stderr != "mooctl: --short and --json cannot be used together; pick one\n" {
		t.Errorf("mooctl version --short --json = (code=%d, stdout=%q, stderr=%q)", code, stdout, stderr)
	}
}

func TestLocalGitAndTaggedReleaseBuildsReportExpectedMetadata(t *testing.T) {
	if testing.Short() {
		t.Skip("builds mooctl")
	}
	t.Parallel()
	root := filepath.Join("..", "..")
	const commitTime = "2026-12-16T10:00:00Z"
	repo := filepath.Join(t.TempDir(), "local-dev")
	commit := copyRepoWithCleanGitCommit(t, root, repo, commitTime)
	short := commit[:7]

	buildAndRun := func(buildArgs []string, runArgs ...string) (string, string) {
		bin := filepath.Join(t.TempDir(), "mooctl")
		args := append([]string{"build"}, buildArgs...)
		args = append(args, "-o", bin, "./cmd/mooctl")
		bcmd := exec.Command("go", args...)
		bcmd.Dir = repo
		bcmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := bcmd.CombinedOutput(); err != nil {
			t.Fatalf("go %v: %v\n%s", args, err, out)
		}
		var stdout, stderr bytes.Buffer
		rcmd := exec.Command(bin, runArgs...)
		rcmd.Stdout, rcmd.Stderr = &stdout, &stderr
		if err := rcmd.Run(); err != nil {
			t.Fatalf("mooctl %v: %v\n%s", runArgs, err, stderr.String())
		}
		return stdout.String(), stderr.String()
	}

	if out, errOut := buildAndRun(nil, "--version"); out != "mooctl dev ("+short+")\n" || errOut != "" {
		t.Errorf("clean local git --version = (%q, %q), want %q", out, errOut, "mooctl dev ("+short+")\n")
	}
	if out, errOut := buildAndRun(nil, "version", "--short"); out != "dev\n" || errOut != "" {
		t.Errorf("clean local git version --short = (%q, %q), want \"dev\\n\"", out, errOut)
	}

	taggedFlags := `-ldflags=-s -w -buildid= -X github.com/moostackhq/moostack/internal/buildinfo.version=v0.1.0 -X github.com/moostackhq/moostack/internal/buildinfo.commit=` + commit + ` -X github.com/moostackhq/moostack/internal/buildinfo.channel=release`
	if out, errOut := buildAndRun([]string{"-trimpath", "-tags", "release", taggedFlags}, "--version"); out != "mooctl v0.1.0 ("+short+")\n" || errOut != "" {
		t.Errorf("tagged release --version = (%q, %q), want %q", out, errOut, "mooctl v0.1.0 ("+short+")\n")
	}
	if out, errOut := buildAndRun([]string{"-trimpath", "-tags", "release", taggedFlags}, "version", "--short"); out != "v0.1.0\n" || errOut != "" {
		t.Errorf("tagged release version --short = (%q, %q), want \"v0.1.0\\n\"", out, errOut)
	}
	jsonOut, jsonErr := buildAndRun([]string{"-trimpath", "-tags", "release", taggedFlags}, "version", "--json")
	if jsonErr != "" {
		t.Fatalf("tagged release version --json stderr = %q", jsonErr)
	}
	var taggedInfo buildinfo.Info
	if err := json.Unmarshal([]byte(jsonOut), &taggedInfo); err != nil {
		t.Fatal(err)
	}
	if taggedInfo.Version != "v0.1.0" || taggedInfo.Channel != buildinfo.ChannelRelease || taggedInfo.Commit != commit || taggedInfo.CommitTime != commitTime || taggedInfo.Dirty {
		t.Errorf("tagged release --json = %+v", taggedInfo)
	}

	if out, errOut := buildAndRun([]string{"-buildvcs=false"}, "--version"); out != "mooctl dev\n" || errOut != "" {
		t.Errorf("local -buildvcs=false --version = (%q, %q), want \"mooctl dev\\n\"", out, errOut)
	}

	if err := os.WriteFile(filepath.Join(repo, "untracked.txt"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, errOut := buildAndRun(nil, "--version"); out != "mooctl dev ("+short+", dirty)\n" || errOut != "" {
		t.Errorf("dirty local git --version = (%q, %q), want %q", out, errOut, "mooctl dev ("+short+", dirty)\n")
	}
	if out, errOut := buildAndRun(nil, "version", "--short"); out != "dev+dirty\n" || errOut != "" {
		t.Errorf("dirty local git version --short = (%q, %q), want \"dev+dirty\\n\"", out, errOut)
	}
}

func TestTheReleaseWorkflowPublishesTheReleaseMooctlDownloadsFrom(t *testing.T) {
	workflow, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "release.yml"))
	if err != nil {
		t.Fatal(err)
	}
	const commit = "861df463416c35c9042a9df97e5ba73b942469bb"
	publish := strings.ReplaceAll(string(workflow), "$GITHUB_SHA", commit)
	asked := release.URL(commit)
	of := `gh release create "` + asked[strings.LastIndex(asked, "/")+1:] + `" dist/* `
	created := strings.Index(publish, of)
	if created < 0 {
		t.Fatalf("the release workflow doesn't run %s, the release mooctl built from %s downloads from", of, commit)
	}
	for _, edge := range []string{"gh release upload edge ", "gh release create edge "} {
		if moved := strings.Index(publish, edge); moved < created {
			t.Errorf("the release workflow runs %q before it creates the commit's release, or not at all", edge)
		}
	}
}
