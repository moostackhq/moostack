package release_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/buildinfo"
)

type workflowDoc struct {
	Name        string            `yaml:"name"`
	On          workflowOn        `yaml:"on"`
	Permissions map[string]string `yaml:"permissions"`
	Concurrency struct {
		Group            string `yaml:"group"`
		CancelInProgress bool   `yaml:"cancel-in-progress"`
	} `yaml:"concurrency"`
	Jobs map[string]struct {
		Uses        string            `yaml:"uses"`
		Permissions map[string]string `yaml:"permissions"`
		Steps       []workflowStep    `yaml:"steps"`
	} `yaml:"jobs"`
}

type workflowOn struct {
	Push struct {
		Branches []string `yaml:"branches"`
		Tags     []string `yaml:"tags"`
	} `yaml:"push"`
}

type workflowStep struct {
	Name string            `yaml:"name"`
	Uses string            `yaml:"uses"`
	With map[string]string `yaml:"with"`
	Env  map[string]string `yaml:"env"`
	Run  string            `yaml:"run"`
}

func loadWorkflow(t *testing.T, name string) (string, workflowDoc) {
	t.Helper()
	path := filepath.Join("..", "..", ".github", "workflows", name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading workflow %s: %v", name, err)
	}
	var doc workflowDoc
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parsing workflow %s: %v", name, err)
	}
	return string(raw), doc
}

func findStep(t *testing.T, doc workflowDoc, name string) workflowStep {
	t.Helper()
	step, _ := findStepIndex(t, doc, name)
	return step
}

func findStepIndex(t *testing.T, doc workflowDoc, name string) (workflowStep, int) {
	t.Helper()
	for _, job := range doc.Jobs {
		for idx, s := range job.Steps {
			if s.Name == name {
				return s, idx
			}
		}
	}
	t.Fatalf("workflow %q has no step named %q", doc.Name, name)
	return workflowStep{}, -1
}

func TestWorkflowsAreSHAPinnedAndLeastPrivilege(t *testing.T) {
	wfDir := filepath.Join("..", "..", ".github", "workflows")
	entries, err := os.ReadDir(wfDir)
	if err != nil {
		t.Fatalf("reading workflows dir: %v", err)
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && (strings.HasSuffix(e.Name(), ".yml") || strings.HasSuffix(e.Name(), ".yaml")) {
			files = append(files, e.Name())
		}
	}
	if len(files) < 3 {
		t.Fatalf("found %d workflow files %v, want at least 3", len(files), files)
	}

	shaRefRe := regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)?@[0-9a-f]{40}$`)
	usesLineRe := regexp.MustCompile(`uses:\s*([^\s#]+)(.*)$`)
	binfmtTokenRe := regexp.MustCompile(`tonistiigi/binfmt[^\s"']*`)
	binfmtDigestRe := regexp.MustCompile(`^tonistiigi/binfmt:[^\s@]+@sha256:[0-9a-f]{64}$`)
	versionCommentRe := regexp.MustCompile(`#\s*v[0-9]+`)

	for _, name := range files {
		t.Run(name, func(t *testing.T) {
			raw, doc := loadWorkflow(t, name)
			if len(doc.Permissions) == 0 {
				t.Errorf("%s must declare explicit top-level permissions", name)
			}

			usesCount := 0
			for jobName, job := range doc.Jobs {
				if len(job.Permissions) != 0 {
					t.Errorf("%s job %q overrides top-level permissions: %v", name, jobName, job.Permissions)
				}
				if job.Uses != "" {
					usesCount++
					if !shaRefRe.MatchString(job.Uses) {
						t.Errorf("%s job %q uses unpinned reusable workflow %q", name, jobName, job.Uses)
					}
				}
				for _, step := range job.Steps {
					if step.Uses == "" {
						continue
					}
					usesCount++
					if !shaRefRe.MatchString(step.Uses) {
						t.Errorf("%s step %q uses unpinned action %q", name, step.Name, step.Uses)
					}
				}
			}
			if usesCount == 0 {
				t.Errorf("%s has no uses: steps", name)
			}

			commentedUses := 0
			for i, line := range strings.Split(raw, "\n") {
				m := usesLineRe.FindStringSubmatch(line)
				if m == nil {
					continue
				}
				commentedUses++
				if !versionCommentRe.MatchString(m[2]) {
					t.Errorf("%s:%d missing # vN version comment on %q", name, i+1, strings.TrimSpace(line))
				}
			}
			if commentedUses != usesCount {
				t.Errorf("%s has %d uses: entries in YAML but %d matched uses: lines", name, usesCount, commentedUses)
			}

			for _, tok := range binfmtTokenRe.FindAllString(raw, -1) {
				if name == "release-server.yml" {
					t.Errorf("%s must not run tonistiigi/binfmt (%q)", name, tok)
				}
				if !binfmtDigestRe.MatchString(tok) {
					t.Errorf("%s references unpinned tonistiigi/binfmt %q", name, tok)
				}
			}
		})
	}
}

func TestWorkflowPermissionsTriggersAndContracts(t *testing.T) {
	t.Run("release.yml", func(t *testing.T) {
		_, doc := loadWorkflow(t, "release.yml")
		if strings.Join(doc.On.Push.Branches, ",") != "main" || len(doc.On.Push.Tags) != 0 {
			t.Errorf("release.yml triggers = branches:%v tags:%v, want branches:[main] tags:[]", doc.On.Push.Branches, doc.On.Push.Tags)
		}
		if len(doc.Permissions) != 1 || doc.Permissions["contents"] != "write" {
			t.Errorf("release.yml permissions = %v, want {contents: write}", doc.Permissions)
		}
		build := findStep(t, doc, "Build")
		for _, want := range []string{
			`server-$arch`,
			`--file cmd/server/Dockerfile`,
			`--provenance=false`,
			`--sbom=false`,
			`SOURCE_DATE_EPOCH=0`,
			`rewrite-timestamp=true`,
			`channel=edge`,
			`version=edge`,
		} {
			if !strings.Contains(build.Run, want) {
				t.Errorf("release.yml Build step missing %q", want)
			}
		}
		publish := findStep(t, doc, "Publish")
		createCount := 0
		for _, line := range strings.Split(publish.Run, "\n") {
			if strings.Contains(line, "gh release create ") {
				createCount++
				if !strings.Contains(line, "--prerelease") {
					t.Errorf("release.yml gh release create line missing --prerelease: %s", strings.TrimSpace(line))
				}
			}
		}
		if createCount != 2 {
			t.Errorf("release.yml Publish has %d gh release create lines, want 2 (edge-$GITHUB_SHA and edge)", createCount)
		}
	})

	t.Run("release-mooctl.yml", func(t *testing.T) {
		raw, doc := loadWorkflow(t, "release-mooctl.yml")
		if len(doc.On.Push.Branches) != 0 || strings.Join(doc.On.Push.Tags, ",") != "v[0-9]+.[0-9]+.[0-9]+*" {
			t.Errorf("release-mooctl.yml triggers = branches:%v tags:%v", doc.On.Push.Branches, doc.On.Push.Tags)
		}
		if doc.Concurrency.Group != "release-mooctl" || doc.Concurrency.CancelInProgress {
			t.Errorf("release-mooctl.yml concurrency = %+v, want group=release-mooctl cancel-in-progress=false", doc.Concurrency)
		}
		wantPerms := map[string]string{"contents": "write", "id-token": "write", "attestations": "write"}
		if len(doc.Permissions) != len(wantPerms) {
			t.Errorf("release-mooctl.yml permissions = %v, want %v", doc.Permissions, wantPerms)
		}
		for k, v := range wantPerms {
			if doc.Permissions[k] != v {
				t.Errorf("release-mooctl.yml permission %s = %q, want %q", k, doc.Permissions[k], v)
			}
		}
		checkout := doc.Jobs["release"].Steps[0]
		if !strings.HasPrefix(checkout.Uses, "actions/checkout@") || checkout.With["fetch-depth"] != "0" || checkout.With["fetch-tags"] != "true" {
			t.Errorf("release-mooctl.yml checkout must set fetch-depth: 0 and fetch-tags: true, got %+v", checkout)
		}
		_, checkIdx := findStepIndex(t, doc, "Check release state")
		attest, attestIdx := findStepIndex(t, doc, "Attest")
		if checkIdx >= attestIdx {
			t.Errorf("Check release state (step %d) must run before Attest (step %d)", checkIdx, attestIdx)
		}
		build := findStep(t, doc, "Build")
		if build.Env["CGO_ENABLED"] != "0" {
			t.Errorf("release-mooctl.yml Build CGO_ENABLED = %q, want 0", build.Env["CGO_ENABLED"])
		}
		for _, want := range []string{
			`-trimpath`,
			`-tags release`,
			`-s -w -buildid=`,
			`buildinfo.version=$GITHUB_REF_NAME`,
			`buildinfo.commit=$GITHUB_SHA`,
			`buildinfo.channel=release`,
			`sha256sum mooctl-*.tar.gz > sha256sums.txt`,
		} {
			if !strings.Contains(build.Run, want) {
				t.Errorf("release-mooctl.yml Build step missing %q", want)
			}
		}
		if strings.Contains(build.Run, "console-") || strings.Contains(raw, "console-linux-") ||
			strings.Contains(build.Run, "server-linux-") || strings.Contains(raw, "server-linux-") {
			t.Errorf("release-mooctl.yml must not build or ship server image tarballs")
		}
		if !strings.HasPrefix(attest.Uses, "actions/attest@") || attest.With["subject-path"] != "dist/mooctl-*.tar.gz" {
			t.Errorf("release-mooctl.yml Attest step = uses:%q with:%v", attest.Uses, attest.With)
		}
	})

	t.Run("release-server.yml", func(t *testing.T) {
		raw, doc := loadWorkflow(t, "release-server.yml")
		if strings.Contains(strings.ToLower(raw), "catalog") {
			t.Errorf("release-server.yml still references catalog")
		}
		if len(doc.On.Push.Branches) != 0 || strings.Join(doc.On.Push.Tags, ",") != "server/v[0-9]+.[0-9]+.[0-9]+*" {
			t.Errorf("release-server.yml triggers = branches:%v tags:%v", doc.On.Push.Branches, doc.On.Push.Tags)
		}
		wantPerms := map[string]string{"contents": "read", "packages": "write", "id-token": "write", "attestations": "write"}
		if len(doc.Permissions) != len(wantPerms) {
			t.Errorf("release-server.yml permissions = %v, want %v", doc.Permissions, wantPerms)
		}
		for k, v := range wantPerms {
			if doc.Permissions[k] != v {
				t.Errorf("release-server.yml permission %s = %q, want %q", k, doc.Permissions[k], v)
			}
		}
		if strings.Contains(raw, "gh release") {
			t.Errorf("release-server.yml must not create or touch GitHub Releases")
		}
		if strings.Contains(raw, ":latest") {
			t.Errorf("release-server.yml must not push a :latest OCI tag")
		}
		buildBins := findStep(t, doc, "Build binaries")
		if buildBins.Env["CGO_ENABLED"] != "0" {
			t.Errorf("release-server.yml Build binaries CGO_ENABLED = %q, want 0", buildBins.Env["CGO_ENABLED"])
		}
		for _, want := range []string{
			`-trimpath`,
			`-tags release`,
			`-s -w -buildid=`,
			`buildinfo.version=$VERSION`,
			`buildinfo.commit=$GITHUB_SHA`,
			`buildinfo.channel=release`,
			`dist/context/server-$arch`,
		} {
			if !strings.Contains(buildBins.Run, want) {
				t.Errorf("release-server.yml Build binaries step missing %q", want)
			}
		}
		setupBuildx := findStep(t, doc, "Set up Docker Buildx")
		if !strings.HasPrefix(setupBuildx.Uses, "docker/setup-buildx-action@") || setupBuildx.With["driver"] != "docker-container" {
			t.Errorf("release-server.yml Buildx step = uses:%q with:%v", setupBuildx.Uses, setupBuildx.With)
		}
		login := findStep(t, doc, "Log in to GHCR")
		if !strings.HasPrefix(login.Uses, "docker/login-action@") || login.With["registry"] != "ghcr.io" {
			t.Errorf("release-server.yml Log in to GHCR step = uses:%q with:%v", login.Uses, login.With)
		}
		push := findStep(t, doc, "Build and push image")
		for _, want := range []string{
			`--file cmd/server/Dockerfile`,
			`--platform linux/amd64,linux/arm64`,
			`--provenance=false`,
			`--sbom=false`,
			`SOURCE_DATE_EPOCH=0`,
			`oci-mediatypes=true`,
			`rewrite-timestamp=true`,
			`--label "org.opencontainers.image.source=https://github.com/moostackhq/moostack"`,
			`--annotation "index,manifest:org.opencontainers.image.source=https://github.com/moostackhq/moostack"`,
			`org.opencontainers.image.revision=$GITHUB_SHA`,
			`org.opencontainers.image.version=$VERSION`,
			`ghcr.io/moostackhq/server:$VERSION`,
		} {
			if !strings.Contains(push.Run, want) {
				t.Errorf("release-server.yml Build and push image step missing %q", want)
			}
		}
		attest := findStep(t, doc, "Attest")
		if !strings.HasPrefix(attest.Uses, "actions/attest@") ||
			attest.With["subject-name"] != "ghcr.io/moostackhq/server" ||
			attest.With["push-to-registry"] != "true" ||
			attest.With["create-storage-record"] != "false" ||
			!strings.Contains(attest.With["subject-digest"], "steps.push.outputs.digest") {
			t.Errorf("release-server.yml Attest step = uses:%q with:%v", attest.Uses, attest.With)
		}
	})
}

func TestReleaseMooctlPublishDraftPrereleaseAndBackportLogic(t *testing.T) {
	_, doc := loadWorkflow(t, "release-mooctl.yml")
	validate := findStep(t, doc, "Validate tag")
	if validate.Env["LC_ALL"] != "C" {
		t.Fatalf("release-mooctl.yml Validate tag env LC_ALL = %q, want C", validate.Env["LC_ALL"])
	}
	checkState := findStep(t, doc, "Check release state")
	publish := findStep(t, doc, "Publish")

	longTag := "v0.1.0-" + strings.Repeat("a", 130)
	for _, tc := range []struct {
		tag     string
		wantErr bool
	}{
		{tag: "v0.1.0"},
		{tag: "v1.12.3"},
		{tag: "v0.1.0-rc.1"},
		{tag: "v0.1.0-beta.0"},
		{tag: "v0.1.0-0a.1"},
		{tag: "v0.1", wantErr: true},
		{tag: "v01.0.0", wantErr: true},
		{tag: "v0.1.0+meta", wantErr: true},
		{tag: "v0.1.0-..", wantErr: true},
		{tag: "v0.1.0-rc..1", wantErr: true},
		{tag: "v0.1.0-01", wantErr: true},
		{tag: "v0.1.0-.", wantErr: true},
		{tag: "v0.1.0-rc.", wantErr: true},
		{tag: "v0.1.0-é", wantErr: true},
		{tag: longTag, wantErr: true},
		{tag: "console/v0.1.0", wantErr: true},
		{tag: "v0.1.0/bad", wantErr: true},
		{tag: "edge", wantErr: true},
	} {
		t.Run("validate/"+tc.tag, func(t *testing.T) {
			cmd := exec.Command("bash", "-euo", "pipefail", "-c", validate.Run)
			env := append(os.Environ(), "GITHUB_REF_NAME="+tc.tag)
			for k, v := range validate.Env {
				env = append(env, k+"="+v)
			}
			cmd.Env = env
			out, err := cmd.CombinedOutput()
			if tc.wantErr && err == nil {
				t.Errorf("Validate tag accepted %q:\n%s", tc.tag, out)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("Validate tag rejected %q: %v\n%s", tc.tag, err, out)
			}
		})
	}

	makeFakeGH := func(t *testing.T, viewStdout, viewStderr string, viewExit int, failUpload bool) (string, string) {
		t.Helper()
		binDir := t.TempDir()
		logFile := filepath.Join(binDir, "gh.log")
		uploadFail := ""
		if failUpload {
			uploadFail = `if [ "$1" = "release" ] && [ "$2" = "upload" ]; then echo "upload failed" >&2; exit 1; fi`
		}
		ghScript := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %q
if [ "$1" = "release" ] && [ "$2" = "view" ]; then
	if [ -n %q ]; then
		echo %q >&2
	fi
	if [ %d -ne 0 ]; then
		exit %d
	fi
	echo %q
	exit 0
fi
%s
exit 0
`, logFile, viewStderr, viewStderr, viewExit, viewExit, viewStdout, uploadFail)
		if err := os.WriteFile(filepath.Join(binDir, "gh"), []byte(ghScript), 0o755); err != nil {
			t.Fatal(err)
		}
		return binDir, logFile
	}

	t.Run("Check release state allows absent/draft and fails closed on published, unexpected stdout, or API error", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			stdout  string
			stderr  string
			exit    int
			wantErr bool
		}{
			{"not found", "", "release not found", 1, false},
			{"draft", "true", "", 0, false},
			{"draft with stderr warning", "true", "warning: upgrade gh", 0, false},
			{"already published", "false", "", 0, true},
			{"already published with stderr warning", "false", "warning: upgrade gh", 0, true},
			{"unexpected null stdout", "null", "", 0, true},
			{"unexpected empty stdout", "", "", 0, true},
			{"transient 502 error", "", "HTTP 502: Bad Gateway", 1, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				binDir, _ := makeFakeGH(t, tc.stdout, tc.stderr, tc.exit, false)
				cmd := exec.Command("bash", "-euo", "pipefail", "-c", checkState.Run)
				cmd.Env = append(os.Environ(), "PATH="+binDir+":"+os.Getenv("PATH"), "GITHUB_REF_NAME=v0.1.0", "GH_TOKEN=fake")
				out, err := cmd.CombinedOutput()
				if tc.wantErr && err == nil {
					t.Errorf("Check release state (%s) succeeded unexpectedly:\n%s", tc.name, out)
				}
				if !tc.wantErr && err != nil {
					t.Errorf("Check release state (%s) failed: %v\n%s", tc.name, err, out)
				}
			})
		}
	})

	runPublish := func(t *testing.T, tag string, existingTags, lateOriginTags []string, viewStdout, viewStderr string, viewExit int, failUpload bool) ([]string, string, error) {
		t.Helper()
		origin := t.TempDir()
		repo := t.TempDir()
		gitEnv := append(os.Environ(),
			"GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_GLOBAL=/dev/null",
			"GIT_AUTHOR_NAME=Tester",
			"GIT_AUTHOR_EMAIL=tester@example.com",
			"GIT_COMMITTER_NAME=Tester",
			"GIT_COMMITTER_EMAIL=tester@example.com",
		)
		runGit := func(dir string, args ...string) {
			cmd := exec.Command("git", args...)
			cmd.Dir = dir
			cmd.Env = gitEnv
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("git -C %s %v: %v\n%s", dir, args, err, out)
			}
		}
		runGit(origin, "init", "--bare", "-q", "-b", "main")
		runGit(repo, "init", "-q", "-b", "main")
		if err := os.WriteFile(filepath.Join(repo, "f"), []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runGit(repo, "add", "f")
		runGit(repo, "commit", "-q", "-m", "init")
		runGit(repo, "remote", "add", "origin", origin)
		runGit(repo, "push", "-q", "origin", "main")
		for _, tg := range existingTags {
			runGit(repo, "tag", tg)
		}
		if len(lateOriginTags) > 0 {
			other := t.TempDir()
			runGit(other, "clone", "-q", origin, ".")
			for _, tg := range lateOriginTags {
				runGit(other, "tag", tg)
				runGit(other, "push", "-q", "origin", tg)
			}
		}
		if err := os.MkdirAll(filepath.Join(repo, "dist"), 0o755); err != nil {
			t.Fatal(err)
		}
		for _, f := range []string{"mooctl-linux-amd64.tar.gz", "sha256sums.txt"} {
			if err := os.WriteFile(filepath.Join(repo, "dist", f), []byte("data"), 0o644); err != nil {
				t.Fatal(err)
			}
		}

		binDir, logFile := makeFakeGH(t, viewStdout, viewStderr, viewExit, failUpload)
		cmd := exec.Command("bash", "-euo", "pipefail", "-c", publish.Run)
		cmd.Dir = repo
		cmd.Env = append(gitEnv,
			"PATH="+binDir+":"+os.Getenv("PATH"),
			"GITHUB_REF_NAME="+tag,
			"GH_TOKEN=fake",
		)
		out, err := cmd.CombinedOutput()
		logged, _ := os.ReadFile(logFile)
		var calls []string
		for _, line := range strings.Split(strings.TrimSpace(string(logged)), "\n") {
			if line != "" {
				calls = append(calls, line)
			}
		}
		return calls, string(out), err
	}

	t.Run("first stable release promotes to latest via draft-upload-publish", func(t *testing.T) {
		calls, out, err := runPublish(t, "v0.1.0", []string{"v0.1.0", "edge"}, nil, "", "release not found", 1, false)
		if err != nil {
			t.Fatalf("publish failed: %v\n%s", err, out)
		}
		wantOrder := []string{
			"release create v0.1.0 --draft",
			"release upload v0.1.0 dist/mooctl-linux-amd64.tar.gz dist/sha256sums.txt --clobber",
			"release edit v0.1.0 --draft=false --prerelease=false --latest",
		}
		idx := 0
		for _, want := range wantOrder {
			found := false
			for i := idx; i < len(calls); i++ {
				if strings.Contains(calls[i], want) {
					idx = i + 1
					found = true
					break
				}
			}
			if !found {
				t.Errorf("calls missing %q in order:\n%s", want, strings.Join(calls, "\n"))
			}
		}
	})

	t.Run("higher prerelease tag does not block stable promotion to latest", func(t *testing.T) {
		calls, out, err := runPublish(t, "v0.1.0", []string{"v0.1.0", "v0.2.0-rc.1", "console/v9.9.9"}, nil, "", "release not found", 1, false)
		if err != nil {
			t.Fatalf("publish failed: %v\n%s", err, out)
		}
		joined := strings.Join(calls, "\n")
		if !strings.Contains(joined, "release edit v0.1.0 --draft=false --prerelease=false --latest") ||
			strings.Contains(joined, "--latest=false") {
			t.Errorf("expected promotion to latest:\n%s", joined)
		}
	})

	t.Run("backports across major, minor, patch, and late-pushed origin tags set --latest=false", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			tag  string
			tags []string
			late []string
		}{
			{"major", "v0.9.9", []string{"v0.9.9", "v1.0.0"}, nil},
			{"numeric major", "v2.0.0", []string{"v2.0.0", "v10.0.0"}, nil},
			{"minor", "v0.1.2", []string{"v0.1.0", "v0.1.2", "v0.2.0"}, nil},
			{"numeric minor", "v0.2.1", []string{"v0.2.1", "v0.10.0"}, nil},
			{"patch", "v0.1.1", []string{"v0.1.1", "v0.1.2"}, nil},
			{"numeric patch", "v0.1.2", []string{"v0.1.2", "v0.1.10"}, nil},
			{"late origin tag after checkout", "v0.1.2", []string{"v0.1.0", "v0.1.2"}, []string{"v0.2.0"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				calls, out, err := runPublish(t, tc.tag, tc.tags, tc.late, "", "release not found", 1, false)
				if err != nil {
					t.Fatalf("publish %s failed: %v\n%s", tc.tag, err, out)
				}
				joined := strings.Join(calls, "\n")
				want := "release edit " + tc.tag + " --draft=false --prerelease=false --latest=false"
				if !strings.Contains(joined, want) {
					t.Errorf("publish %s calls =\n%s\nwant %q", tc.tag, joined, want)
				}
			})
		}
	})

	t.Run("prerelease tag publishes with --prerelease --latest=false", func(t *testing.T) {
		calls, out, err := runPublish(t, "v0.2.0-rc.1", []string{"v0.1.0", "v0.2.0-rc.1"}, nil, "", "release not found", 1, false)
		if err != nil {
			t.Fatalf("publish prerelease failed: %v\n%s", err, out)
		}
		joined := strings.Join(calls, "\n")
		want := "release edit v0.2.0-rc.1 --draft=false --prerelease --latest=false"
		if !strings.Contains(joined, want) {
			t.Errorf("prerelease calls =\n%s\nwant %q", joined, want)
		}
	})

	t.Run("stale draft deleted, published fails closed, transient API error fails closed, upload failure leaves draft", func(t *testing.T) {
		calls, out, err := runPublish(t, "v0.1.0", []string{"v0.1.0"}, nil, "true", "warning: upgrade gh", 0, false)
		if err != nil {
			t.Fatalf("draft rerun failed: %v\n%s", err, out)
		}
		if !strings.Contains(strings.Join(calls, "\n"), "release delete v0.1.0 --yes") {
			t.Errorf("stale draft not deleted:\n%s", strings.Join(calls, "\n"))
		}

		calls, _, err = runPublish(t, "v0.1.0", []string{"v0.1.0"}, nil, "false", "warning: upgrade gh", 0, false)
		if err == nil || strings.Contains(strings.Join(calls, "\n"), "release create") {
			t.Errorf("already-published release was not refused cleanly: err=%v calls=%v", err, calls)
		}

		calls, _, err = runPublish(t, "v0.1.0", []string{"v0.1.0"}, nil, "null", "", 0, false)
		if err == nil || strings.Contains(strings.Join(calls, "\n"), "release create") {
			t.Errorf("unexpected null release state was not refused cleanly: err=%v calls=%v", err, calls)
		}

		calls, _, err = runPublish(t, "v0.1.0", []string{"v0.1.0"}, nil, "", "HTTP 502: Bad Gateway", 1, false)
		if err == nil || strings.Contains(strings.Join(calls, "\n"), "release create") {
			t.Errorf("transient API error was not refused cleanly: err=%v calls=%v", err, calls)
		}

		calls, _, err = runPublish(t, "v0.1.0", []string{"v0.1.0"}, nil, "", "release not found", 1, true)
		if err == nil || strings.Contains(strings.Join(calls, "\n"), "release edit") {
			t.Errorf("failed upload still published draft: err=%v calls=%v", err, calls)
		}
	})
}

func TestReleaseServerTagValidation(t *testing.T) {
	_, doc := loadWorkflow(t, "release-server.yml")
	validate := findStep(t, doc, "Validate tag")
	if validate.Env["LC_ALL"] != "C" {
		t.Fatalf("release-server.yml Validate tag env LC_ALL = %q, want C", validate.Env["LC_ALL"])
	}

	longTag := "server/v0.1.0-" + strings.Repeat("a", 130)
	for _, tc := range []struct {
		tag     string
		wantVer string
		wantErr bool
	}{
		{tag: "server/v0.1.0", wantVer: "v0.1.0"},
		{tag: "server/v1.2.3-rc.1", wantVer: "v1.2.3-rc.1"},
		{tag: "server/v1.2.3-beta.0", wantVer: "v1.2.3-beta.0"},
		{tag: "v0.1.0", wantErr: true},
		{tag: "server/latest", wantErr: true},
		{tag: "server/v0.1.0/extra", wantErr: true},
		{tag: "server/v01.0.0", wantErr: true},
		{tag: "server/v0.1.0+meta", wantErr: true},
		{tag: "server/v0.1.0-..", wantErr: true},
		{tag: "server/v0.1.0-rc..1", wantErr: true},
		{tag: "server/v0.1.0-01", wantErr: true},
		{tag: "server/v0.1.0-.", wantErr: true},
		{tag: "server/v0.1.0-rc.", wantErr: true},
		{tag: "server/v0.1.0-é", wantErr: true},
		{tag: longTag, wantErr: true},
	} {
		t.Run("validate/"+tc.tag, func(t *testing.T) {
			outFile := filepath.Join(t.TempDir(), "gh-output")
			cmd := exec.Command("bash", "-euo", "pipefail", "-c", validate.Run)
			env := append(os.Environ(), "GITHUB_REF_NAME="+tc.tag, "GITHUB_OUTPUT="+outFile)
			for k, v := range validate.Env {
				env = append(env, k+"="+v)
			}
			cmd.Env = env
			out, err := cmd.CombinedOutput()
			if tc.wantErr {
				if err == nil {
					t.Errorf("accepted invalid tag %q:\n%s", tc.tag, out)
				}
				return
			}
			if err != nil {
				t.Fatalf("rejected valid tag %q: %v\n%s", tc.tag, err, out)
			}
			got, err := os.ReadFile(outFile)
			if err != nil {
				t.Fatal(err)
			}
			if strings.TrimSpace(string(got)) != "version="+tc.wantVer {
				t.Errorf("GITHUB_OUTPUT = %q, want %q", strings.TrimSpace(string(got)), "version="+tc.wantVer)
			}
		})
	}
}

func TestReleaseWorkflowsBuildStepsProduceValidReleaseBinaries(t *testing.T) {
	if testing.Short() {
		t.Skip("executes release-mooctl.yml and release-console.yml build commands")
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	const commit = "0123456789abcdef0123456789abcdef01234567"

	t.Run("release-mooctl.yml Build -> install.sh -> mooctl version --json", func(t *testing.T) {
		_, doc := loadWorkflow(t, "release-mooctl.yml")
		build := findStep(t, doc, "Build")
		goBuildLine := regexp.MustCompile(`(?m)^.*go build.*\./cmd/mooctl$`).FindString(build.Run)
		if goBuildLine == "" {
			t.Fatal("release-mooctl.yml Build has no go build ./cmd/mooctl line")
		}
		outDir := t.TempDir()
		cmd := exec.Command("bash", "-euo", "pipefail", "-c", goBuildLine)
		cmd.Dir = root
		cmd.Env = append(os.Environ(),
			"CGO_ENABLED="+build.Env["CGO_ENABLED"],
			"GITHUB_REF_NAME=v0.1.0",
			"GITHUB_SHA="+commit,
			"os="+runtime.GOOS,
			"arch="+runtime.GOARCH,
			"dir="+outDir,
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("release-mooctl build failed: %v\n%s", err, out)
		}
		binBytes, err := os.ReadFile(filepath.Join(outDir, "mooctl"))
		if err != nil {
			t.Fatal(err)
		}
		arcName := "mooctl-" + runtime.GOOS + "-" + runtime.GOARCH + ".tar.gz"
		arc := archiveOf(t, string(binBytes))
		installDir := t.TempDir()
		stdout, stderr, err := runInstallSh(t, true, []string{
			"MOOCTL_RELEASE_URL=" + serve(t, map[string]string{arcName: arc, "sha256sums.txt": sums(map[string]string{arcName: arc})}),
			"MOOCTL_INSTALL_DIR=" + installDir,
		})
		if err != nil || stderr != "" {
			t.Fatalf("install.sh of built mooctl failed: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}
		verOut, err := exec.Command(filepath.Join(installDir, "mooctl"), "version", "--json").Output()
		if err != nil {
			t.Fatalf("installed mooctl version --json: %v", err)
		}
		var info buildinfo.Info
		if err := json.Unmarshal(verOut, &info); err != nil {
			t.Fatalf("parse version --json: %v\n%s", err, verOut)
		}
		if info.Version != "v0.1.0" || info.Channel != buildinfo.ChannelRelease || info.Commit != commit {
			t.Errorf("installed mooctl version info = %+v, want v0.1.0/release/%s", info, commit)
		}
	})

	t.Run("release-server.yml Build binaries", func(t *testing.T) {
		_, doc := loadWorkflow(t, "release-server.yml")
		build := findStep(t, doc, "Build binaries")
		goBuildLine := regexp.MustCompile(`(?m)^.*go build.*\./cmd/server$`).FindString(build.Run)
		if goBuildLine == "" {
			t.Fatal("release-server.yml Build binaries has no go build ./cmd/server line")
		}
		arch := "amd64"
		if runtime.GOOS == "linux" {
			arch = runtime.GOARCH
		}
		workDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(workDir, "dist", "context"), 0o755); err != nil {
			t.Fatal(err)
		}
		script := strings.ReplaceAll(goBuildLine, "dist/context/server-$arch", filepath.Join(workDir, "dist", "context", "server-$arch"))
		cmd := exec.Command("bash", "-euo", "pipefail", "-c", script)
		cmd.Dir = root
		cmd.Env = append(os.Environ(),
			"CGO_ENABLED="+build.Env["CGO_ENABLED"],
			"VERSION=v0.1.0",
			"GITHUB_SHA="+commit,
			"arch="+arch,
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("release-server build failed: %v\n%s", err, out)
		}
		if runtime.GOOS == "linux" {
			binPath := filepath.Join(workDir, "dist", "context", "server-"+arch)
			out, err := exec.Command(binPath, "--version").CombinedOutput()
			want := "server v0.1.0 (" + commit[:7] + ")\n"
			if err != nil || string(out) != want {
				t.Errorf("server --version = (%q, %v), want %q", string(out), err, want)
			}
		}
	})
}

func TestSharedConsoleDockerfileBuildsReproducibleMultiArchOCIIndex(t *testing.T) {
	if testing.Short() {
		t.Skip("builds multi-arch console OCI index with docker buildx")
	}
	if out, err := exec.Command("docker", "buildx", "version").CombinedOutput(); err != nil {
		t.Skipf("docker buildx unavailable: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	dockerCfg := t.TempDir()
	builderName := "moostack-repro-" + strconv.Itoa(os.Getpid())
	dockerEnv := append(os.Environ(), "DOCKER_CONFIG="+dockerCfg)

	createCmd := exec.Command("docker", "buildx", "create", "--name", builderName, "--driver", "docker-container")
	createCmd.Env = dockerEnv
	if createOut, err := createCmd.CombinedOutput(); err != nil {
		t.Skipf("cannot create docker-container builder: %v (%s)", err, strings.TrimSpace(string(createOut)))
	}
	t.Cleanup(func() {
		rmCmd := exec.Command("docker", "buildx", "rm", builderName)
		rmCmd.Env = dockerEnv
		_ = rmCmd.Run()
	})

	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	licenseBytes, err := os.ReadFile(filepath.Join(root, "LICENSE"))
	if err != nil {
		t.Fatal(err)
	}
	const revision = "0123456789abcdef0123456789abcdef01234567"

	buildIndex := func(t *testing.T, ctxDir, outTar string) (string, []byte) {
		t.Helper()
		for _, arch := range []string{"amd64", "arm64"} {
			if err := os.WriteFile(filepath.Join(ctxDir, "server-"+arch), []byte("stub-binary-"+arch+"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(ctxDir, "LICENSE"), licenseBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		metaFile := filepath.Join(t.TempDir(), "meta.json")
		cmd := exec.Command("docker", "buildx", "build",
			"--builder", builderName,
			"--file", filepath.Join(root, "cmd", "server", "Dockerfile"),
			"--platform", "linux/amd64,linux/arm64",
			"--provenance=false",
			"--sbom=false",
			"--build-arg", "SOURCE_DATE_EPOCH=0",
			"--label", "org.opencontainers.image.source=https://github.com/moostackhq/moostack",
			"--label", "org.opencontainers.image.revision="+revision,
			"--label", "org.opencontainers.image.version=v0.1.0",
			"--annotation", "index,manifest:org.opencontainers.image.source=https://github.com/moostackhq/moostack",
			"--annotation", "index,manifest:org.opencontainers.image.revision="+revision,
			"--annotation", "index,manifest:org.opencontainers.image.version=v0.1.0",
			"--output", "type=oci,dest="+outTar+",rewrite-timestamp=true",
			"--metadata-file", metaFile,
			ctxDir,
		)
		cmd.Env = dockerEnv
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("docker buildx build: %v\n%s", err, out)
		}
		metaRaw, err := os.ReadFile(metaFile)
		if err != nil {
			t.Fatal(err)
		}
		var meta map[string]any
		if err := json.Unmarshal(metaRaw, &meta); err != nil {
			t.Fatal(err)
		}
		digest, _ := meta["containerimage.digest"].(string)
		if !strings.HasPrefix(digest, "sha256:") || len(digest) != len("sha256:")+64 {
			t.Fatalf("unexpected containerimage.digest: %q (%s)", digest, metaRaw)
		}
		tarBytes, err := os.ReadFile(outTar)
		if err != nil {
			t.Fatal(err)
		}
		return digest, tarBytes
	}

	d1, tar1 := buildIndex(t, t.TempDir(), filepath.Join(t.TempDir(), "out1.tar"))
	d2, tar2 := buildIndex(t, t.TempDir(), filepath.Join(t.TempDir(), "out2.tar"))
	if d1 != d2 {
		t.Errorf("multi-arch OCI index digest not reproducible: %s != %s", d1, d2)
	}
	if !bytes.Equal(tar1, tar2) {
		t.Errorf("multi-arch OCI tarballs differ between identical builds")
	}

	inspectMultiArchOCITar(t, tar1, revision, "v0.1.0")
}

func inspectMultiArchOCITar(t *testing.T, tarBytes []byte, wantRevision, wantVersion string) {
	t.Helper()
	blobs := map[string][]byte{}
	var indexRaw []byte
	tr := tar.NewReader(bytes.NewReader(tarBytes))
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		name := strings.TrimPrefix(hdr.Name, "./")
		if name == "index.json" {
			indexRaw = data
		} else if hexPart, ok := strings.CutPrefix(name, "blobs/sha256/"); ok {
			blobs["sha256:"+hexPart] = data
		}
	}
	var rootIdx struct {
		Manifests []struct {
			Digest string `json:"digest"`
		} `json:"manifests"`
	}
	if err := json.Unmarshal(indexRaw, &rootIdx); err != nil || len(rootIdx.Manifests) != 1 {
		t.Fatalf("unexpected root index.json: %s (%v)", indexRaw, err)
	}
	var imgIdx struct {
		Annotations map[string]string `json:"annotations"`
		Manifests   []struct {
			Digest   string `json:"digest"`
			Platform struct {
				OS           string `json:"os"`
				Architecture string `json:"architecture"`
			} `json:"platform"`
		} `json:"manifests"`
	}
	if err := json.Unmarshal(blobs[rootIdx.Manifests[0].Digest], &imgIdx); err != nil {
		t.Fatalf("parse image index: %v", err)
	}
	if imgIdx.Annotations["org.opencontainers.image.source"] != "https://github.com/moostackhq/moostack" ||
		imgIdx.Annotations["org.opencontainers.image.revision"] != wantRevision ||
		imgIdx.Annotations["org.opencontainers.image.version"] != wantVersion {
		t.Errorf("index annotations = %v", imgIdx.Annotations)
	}
	if len(imgIdx.Manifests) != 2 {
		t.Fatalf("image index has %d manifests, want 2 (no inline provenance): %+v", len(imgIdx.Manifests), imgIdx.Manifests)
	}

	seenArch := map[string]bool{}
	for _, desc := range imgIdx.Manifests {
		arch := desc.Platform.Architecture
		if desc.Platform.OS != "linux" || (arch != "amd64" && arch != "arm64") {
			t.Fatalf("unexpected platform in index: %+v", desc.Platform)
		}
		seenArch[arch] = true

		var mf struct {
			Annotations map[string]string `json:"annotations"`
			Config      struct {
				Digest string `json:"digest"`
			} `json:"config"`
			Layers []struct {
				Digest string `json:"digest"`
			} `json:"layers"`
		}
		if err := json.Unmarshal(blobs[desc.Digest], &mf); err != nil {
			t.Fatalf("parse manifest for %s: %v", arch, err)
		}
		if mf.Annotations["org.opencontainers.image.version"] != wantVersion {
			t.Errorf("manifest(%s) annotations = %v", arch, mf.Annotations)
		}
		var cfg struct {
			Config struct {
				User       string            `json:"User"`
				Entrypoint []string          `json:"Entrypoint"`
				Labels     map[string]string `json:"Labels"`
			} `json:"config"`
		}
		if err := json.Unmarshal(blobs[mf.Config.Digest], &cfg); err != nil {
			t.Fatalf("parse config for %s: %v", arch, err)
		}
		if cfg.Config.User != "65532:65532" {
			t.Errorf("config(%s) User = %q, want 65532:65532", arch, cfg.Config.User)
		}
		if len(cfg.Config.Entrypoint) != 1 || cfg.Config.Entrypoint[0] != "/usr/local/bin/server" {
			t.Errorf("config(%s) Entrypoint = %v, want [/usr/local/bin/server]", arch, cfg.Config.Entrypoint)
		}
		if cfg.Config.Labels["org.opencontainers.image.source"] != "https://github.com/moostackhq/moostack" ||
			cfg.Config.Labels["org.opencontainers.image.revision"] != wantRevision ||
			cfg.Config.Labels["org.opencontainers.image.version"] != wantVersion {
			t.Errorf("config(%s) Labels = %v", arch, cfg.Config.Labels)
		}

		var gotBin string
		var gotCACerts []byte
		var binMode, licMode, caMode int64
		for _, layer := range mf.Layers {
			zr, err := gzip.NewReader(bytes.NewReader(blobs[layer.Digest]))
			if err != nil {
				t.Fatalf("gunzip layer %s: %v", layer.Digest, err)
			}
			ltr := tar.NewReader(zr)
			for {
				hdr, err := ltr.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				p := strings.TrimPrefix(hdr.Name, "/")
				switch p {
				case "usr/local/bin/server":
					b, _ := io.ReadAll(ltr)
					gotBin = string(b)
					binMode = hdr.Mode & 0o777
				case "LICENSE":
					licMode = hdr.Mode & 0o777
				case "etc/ssl/certs/ca-certificates.crt":
					b, _ := io.ReadAll(ltr)
					gotCACerts = b
					caMode = hdr.Mode & 0o777
				case "etc", "etc/", "etc/ssl", "etc/ssl/", "etc/ssl/certs", "etc/ssl/certs/":
					if hdr.Mode&0o005 != 0o005 {
						t.Errorf("linux/%s parent directory %q mode %04o is not world-traversable for uid 65532", arch, p, hdr.Mode&0o777)
					}
				}
			}
			_ = zr.Close()
		}
		if want := "stub-binary-" + arch + "\n"; gotBin != want || binMode != 0o755 {
			t.Errorf("linux/%s console binary = (%q, mode %04o), want (%q, 0755)", arch, gotBin, binMode, want)
		}
		if licMode != 0o644 {
			t.Errorf("linux/%s LICENSE mode = %04o, want 0644", arch, licMode)
		}
		if len(gotCACerts) == 0 || caMode&0o004 == 0 || caMode&0o022 != 0 {
			t.Errorf("linux/%s /etc/ssl/certs/ca-certificates.crt = (%d bytes, mode %04o), want non-empty world-readable non-group/world-writable", arch, len(gotCACerts), caMode)
		} else {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(gotCACerts) {
				t.Errorf("linux/%s /etc/ssl/certs/ca-certificates.crt contains no valid PEM certificates", arch)
			}
			certCount := 0
			for rest := gotCACerts; len(rest) > 0; {
				var blk *pem.Block
				blk, rest = pem.Decode(rest)
				if blk == nil {
					break
				}
				if blk.Type == "CERTIFICATE" {
					certCount++
				}
			}
			if certCount < 50 {
				t.Errorf("linux/%s /etc/ssl/certs/ca-certificates.crt has %d certificates, want >= 50 public roots", arch, certCount)
			}
		}
	}
	if !seenArch["amd64"] || !seenArch["arm64"] {
		t.Errorf("seen architectures = %v, want amd64 and arm64", seenArch)
	}
}

func TestServerDockerfilePinsCertStageAndCopiesCABundle(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "cmd", "server", "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	trustedCertStageRe := regexp.MustCompile(`^FROM\s+--platform=\$BUILDPLATFORM\s+gcr\.io/distroless/static-debian12:nonroot@sha256:[0-9a-f]{64}\s+AS\s+certs$`)
	copyCARe := regexp.MustCompile(`^COPY\s+--from=certs\s+/etc/ssl/certs/ca-certificates\.crt\s+/etc/ssl/certs/ca-certificates\.crt$`)
	var (
		stages       []string
		inFinalStage bool
		hasCopyCA    bool
	)
	for i, rawLine := range strings.Split(text, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		upper := strings.ToUpper(line)
		if strings.HasPrefix(upper, "RUN ") {
			t.Errorf("cmd/server/Dockerfile:%d must not contain RUN instructions (breaks non-QEMU multi-arch build): %s", i+1, line)
		}
		if strings.HasPrefix(upper, "FROM ") {
			if strings.EqualFold(line, "FROM scratch") {
				stages = append(stages, "scratch")
				inFinalStage = true
				continue
			}
			if !trustedCertStageRe.MatchString(line) {
				t.Errorf("cmd/server/Dockerfile:%d non-scratch FROM must be a trusted digest-pinned distroless certs stage: %s", i+1, line)
			}
			stages = append(stages, "certs")
			inFinalStage = false
			continue
		}
		if inFinalStage && copyCARe.MatchString(line) {
			hasCopyCA = true
		}
	}
	if len(stages) != 2 || stages[0] != "certs" || stages[1] != "scratch" {
		t.Errorf("cmd/server/Dockerfile stage order = %v, want [certs scratch]", stages)
	}
	if !hasCopyCA {
		t.Error("cmd/server/Dockerfile final scratch stage missing COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt")
	}
}
