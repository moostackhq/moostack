package gitrepo_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/gitrepo"
)

func isolate(t *testing.T) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_AUTHOR_NAME", "Op")
	t.Setenv("GIT_AUTHOR_EMAIL", "op@example.com")
	t.Setenv("GIT_COMMITTER_NAME", "Op")
	t.Setenv("GIT_COMMITTER_EMAIL", "op@example.com")
	for _, kv := range [][2]string{{"user.name", "Op"}, {"user.email", "op@example.com"}} {
		if out, err := exec.Command("git", "config", "--global", kv[0], kv[1]).CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
	}
}

func write(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// setup is a repo pushed to a bare remote, and a clone of it.
func setup(t *testing.T) (a, b gitrepo.Repo) {
	t.Helper()
	isolate(t)
	ctx := t.Context()
	base := t.TempDir()
	remote := filepath.Join(base, "remote.git")
	if out, err := exec.Command("git", "init", "--bare", "--quiet", "--initial-branch=main", remote).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	a, err := gitrepo.Init(ctx, filepath.Join(base, "a"))
	if err == nil {
		write(t, a.Dir, "cluster.yml", "ref: c\n")
		_, err = a.Commit(ctx, "cluster init c")
	}
	if err == nil {
		err = a.SetRemote(ctx, remote)
	}
	if err == nil {
		err = a.Push(ctx)
	}
	if err == nil {
		b, err = gitrepo.Clone(ctx, remote, filepath.Join(base, "b"))
	}
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

func TestUpdateFastForwards(t *testing.T) {
	a, b := setup(t)
	ctx := t.Context()
	write(t, a.Dir, "node1.yml", "x\n")
	first, err := a.Commit(ctx, "node-add node1")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Push(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, _ := b.IsAncestor(ctx, first); ok {
		t.Fatal("b has a's commit before it fetched")
	}
	if err := b.Update(ctx); err != nil {
		t.Fatal(err)
	}
	if head, _ := b.Head(ctx); head != first {
		t.Errorf("b is at %s, want %s", head, first)
	}
	write(t, b.Dir, "node2.yml", "y\n")
	if _, err := b.Commit(ctx, "node-add node2"); err != nil {
		t.Fatal(err)
	}
	if err := b.Update(ctx); err != nil {
		t.Errorf("ahead: %v", err)
	}
}

func TestUpdateRefusesDivergedHistory(t *testing.T) {
	a, b := setup(t)
	ctx := t.Context()
	write(t, a.Dir, "node1.yml", "a\n")
	a.Commit(ctx, "node-add node1")
	if err := a.Push(ctx); err != nil {
		t.Fatal(err)
	}
	write(t, b.Dir, "node1.yml", "b\n")
	before, _ := b.Commit(ctx, "node-add node1")
	if err := b.Update(ctx); !errors.Is(err, gitrepo.ErrDiverged) {
		t.Errorf("Update = %v, want ErrDiverged", err)
	}
	if head, _ := b.Head(ctx); head != before {
		t.Error("a refused update moved HEAD")
	}
}

func TestCommitWithNothingToCommitKeepsHead(t *testing.T) {
	a, _ := setup(t)
	ctx := t.Context()
	head, _ := a.Head(ctx)
	got, err := a.Commit(ctx, "nothing")
	if err != nil || got != head {
		t.Errorf("Commit = %s, %v, want %s", got, err, head)
	}
}

func TestIsAncestorOfAnUnknownCommitIsFalse(t *testing.T) {
	a, _ := setup(t)
	if ok, err := a.IsAncestor(t.Context(), "0123456789abcdef0123456789abcdef01234567"); ok || err != nil {
		t.Errorf("IsAncestor = %v, %v", ok, err)
	}
}

func TestOpenRefusesADirectoryInsideAnotherRepo(t *testing.T) {
	a, _ := setup(t)
	inner := filepath.Join(a.Dir, "inner")
	os.MkdirAll(inner, 0o755)
	if _, err := gitrepo.Open(t.Context(), inner); err == nil || !strings.Contains(err.Error(), "no git repository of its own") {
		t.Errorf("Open = %v", err)
	}
	if _, err := gitrepo.Open(t.Context(), t.TempDir()); err == nil {
		t.Error("a directory outside any repo was taken")
	}
	if _, err := gitrepo.Open(t.Context(), a.Dir); err != nil {
		t.Error(err)
	}
	t.Setenv("GIT_DIR", filepath.Join(t.TempDir(), "elsewhere"))
	if _, err := gitrepo.Open(t.Context(), a.Dir); err != nil {
		t.Errorf("GIT_DIR in the environment: %v", err)
	}
}

func TestUpdateSaysWhatStopsIt(t *testing.T) {
	a, b := setup(t)
	ctx := t.Context()
	write(t, a.Dir, "cluster.yml", "ref: changed\n")
	a.Commit(ctx, "change")
	a.Push(ctx)
	write(t, b.Dir, "cluster.yml", "ref: local edit\n")
	err := b.Update(ctx)
	if err == nil || errors.Is(err, gitrepo.ErrDiverged) || !strings.Contains(err.Error(), "commit or discard them") {
		t.Errorf("an uncommitted local change: %v", err)
	}
	exec.Command("git", "-C", b.Dir, "checkout", "--quiet", "--", "cluster.yml").Run()
	exec.Command("git", "-C", b.Dir, "checkout", "--quiet", "--detach").Run()
	if err := b.Update(ctx); err == nil || !strings.Contains(err.Error(), "isn't on a branch") {
		t.Errorf("a detached HEAD: %v", err)
	}
}

func TestCommitIgnoresTheOperatorsHooksSigningAndExcludes(t *testing.T) {
	a, _ := setup(t)
	ctx := t.Context()
	hooks := t.TempDir()
	os.WriteFile(filepath.Join(hooks, "pre-commit"), []byte("#!/bin/sh\nexit 1\n"), 0o755)
	excludes := filepath.Join(t.TempDir(), "excludes")
	os.WriteFile(excludes, []byte("secrets*\n"), 0o644)
	for _, kv := range [][2]string{{"core.hooksPath", hooks}, {"commit.gpgsign", "true"}, {"gpg.program", "false"}, {"core.excludesFile", excludes}} {
		exec.Command("git", "config", "--global", kv[0], kv[1]).Run()
	}
	write(t, a.Dir, "secrets.enc.yml", "x\n")
	if _, err := a.Commit(ctx, "secret edit"); err != nil {
		t.Fatal(err)
	}
	out, _ := exec.Command("git", "-C", a.Dir, "ls-files").Output()
	if !strings.Contains(string(out), "secrets.enc.yml") {
		t.Errorf("the store isn't committed: %s", out)
	}
}

func TestSetRemoteSetsNothingWhenThePushFails(t *testing.T) {
	isolate(t)
	ctx := t.Context()
	r, err := gitrepo.Init(ctx, filepath.Join(t.TempDir(), "c"))
	if err != nil {
		t.Fatal(err)
	}
	write(t, r.Dir, "cluster.yml", "ref: c\n")
	r.Commit(ctx, "init")
	if err := r.SetRemote(ctx, filepath.Join(t.TempDir(), "missing.git")); err == nil {
		t.Fatal("a push to nowhere passed")
	}
	if has, _ := r.HasRemote(ctx); has {
		t.Error("the remote was set though the push failed")
	}
}

func TestRedactHidesAURLsPassword(t *testing.T) {
	for in, want := range map[string]string{
		"https://op:s3cret@git.example.com/c.git":                       "https://xxxxx@git.example.com/c.git",
		"https://ghp_t0ken@github.com/acme/c.git":                       "https://xxxxx@github.com/acme/c.git",
		"git@github.com:acme/c.git":                                     "git@github.com:acme/c.git",
		"ssh://git@git.example.com/c.git":                               "ssh://git@git.example.com/c.git",
		"ssh://op:s3cret@git.example.com/c.git":                         "ssh://op:xxxxx@git.example.com/c.git",
		"https://git.example.com/c.git":                                 "https://git.example.com/c.git",
		"https://op:a%zz@git.example.com/c.git":                         "https://xxxxx@git.example.com/c.git",
		"https://op:p@ss@git.example.com:x/c.git":                       "https://xxxxx@git.example.com:x/c.git",
		"fatal: unable to access 'https://op:s3cret@h/c.git/': refused": "fatal: unable to access 'https://xxxxx@h/c.git/': refused",
	} {
		if got := gitrepo.Redact(in); got != want {
			t.Errorf("Redact(%q) = %q", in, got)
		}
	}
	isolate(t)
	_, err := gitrepo.Clone(t.Context(), "https://op:s3cret@127.0.0.1:1/c.git", filepath.Join(t.TempDir(), "c"))
	if err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("a clone's error shows the password: %v", err)
	}
}

func TestAFetchFromARemoteThatNeverAnswersEnds(t *testing.T) {
	a, _ := setup(t)
	ctx := t.Context()
	defer gitrepo.SetFetchTimeout(2 * time.Second)()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	exec.Command("git", "-C", a.Dir, "remote", "set-url", "origin", "http://"+l.Addr().String()+"/c.git").Run()
	start := time.Now()
	err = a.Update(ctx)
	if err == nil || !strings.Contains(err.Error(), "no answer") {
		t.Errorf("Update = %v", err)
	}
	if took := time.Since(start); took > 15*time.Second {
		t.Errorf("it took %v", took)
	}
}

func TestAFetchFromARemoteThatAsksForALoginFailsWithoutAsking(t *testing.T) {
	a, _ := setup(t)
	asks := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer asks.Close()
	exec.Command("git", "-C", a.Dir, "remote", "set-url", "origin", asks.URL+"/c.git").Run()
	defer gitrepo.SetFetchTimeout(10 * time.Second)()
	waits := filepath.Join(t.TempDir(), "askpass")
	if err := os.WriteFile(waits, []byte("#!/bin/sh\nsleep 30\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"GIT_ASKPASS", "SSH_ASKPASS"} {
		t.Setenv(name, waits)
	}
	exec.Command("git", "config", "--global", "core.askPass", waits).Run()
	t.Setenv("GIT_TERMINAL_PROMPT", "1")
	start := time.Now()
	err := a.Update(t.Context())
	if err == nil || !strings.Contains(err.Error(), "terminal prompts disabled") {
		t.Errorf("Update = %v, want git's refusal to ask on the terminal", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("it took %v", took)
	}
}

func TestDirtyFilesReportsTrackedUntrackedRenamedAndSkipsIgnored(t *testing.T) {
	a, _ := setup(t)
	ctx := t.Context()

	write(t, a.Dir, ".gitignore", "*.tmp\n")
	write(t, a.Dir, "cluster.yaml", "ref: c\n")
	write(t, a.Dir, "old.txt", "old\n")
	if _, err := a.Commit(ctx, "add files"); err != nil {
		t.Fatal(err)
	}

	dirty, err := a.DirtyFiles(ctx)
	if err != nil {
		t.Fatalf("DirtyFiles clean: %v", err)
	}
	if len(dirty) != 0 {
		t.Fatalf("DirtyFiles clean = %v, want empty", dirty)
	}

	write(t, a.Dir, "ignored.tmp", "tmp\n")
	if dirty, err := a.DirtyFiles(ctx); err != nil || len(dirty) != 0 {
		t.Fatalf("DirtyFiles with ignored file = %v, %v, want empty", dirty, err)
	}

	write(t, a.Dir, "cluster.yaml", "ref: c\ndomain: example.com\n")
	if err := os.MkdirAll(filepath.Join(a.Dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	write(t, a.Dir, "sub/my notes.txt", "note\n")
	if out, err := exec.Command("git", "-C", a.Dir, "mv", "old.txt", "new name.txt").CombinedOutput(); err != nil {
		t.Fatalf("git mv: %v\n%s", err, out)
	}

	dirty, err = a.DirtyFiles(ctx)
	if err != nil {
		t.Fatalf("DirtyFiles dirty: %v", err)
	}
	want := []string{"cluster.yaml", "new name.txt", "old.txt", "sub/my notes.txt"}
	if !slices.Equal(dirty, want) {
		t.Errorf("DirtyFiles = %q, want %q", dirty, want)
	}
}

func TestCommitFilesStagesOnlyNamedPathsAndHandlesAdditionsDeletionsAndNoOp(t *testing.T) {
	a, _ := setup(t)
	ctx := t.Context()

	write(t, a.Dir, "cluster.yaml", "ref: c\n")
	write(t, a.Dir, "other.txt", "v1\n")
	base, err := a.Commit(ctx, "base")
	if err != nil {
		t.Fatal(err)
	}

	write(t, a.Dir, "other.txt", "v2\n")
	write(t, a.Dir, "stray.txt", "untracked\n")
	got, err := a.CommitFiles(ctx, "should skip", "cluster.yaml", "cluster.state.yaml")
	if err != nil {
		t.Fatalf("CommitFiles no-op: %v", err)
	}
	if got != base {
		t.Errorf("CommitFiles no-op moved HEAD to %s, want %s", got, base)
	}

	write(t, a.Dir, "cluster.yaml", "ref: c\ndomain: example.com\n")
	write(t, a.Dir, "cluster.state.yaml", "version: \"1.0\"\n")
	c1, err := a.CommitFiles(ctx, "apply add", "cluster.yaml", "cluster.yml", "cluster.state.yaml", "cluster.state.yml")
	if err != nil {
		t.Fatalf("CommitFiles add: %v", err)
	}
	if c1 == base {
		t.Fatal("CommitFiles add did not create a commit")
	}
	show, err := exec.Command("git", "-C", a.Dir, "show", "--name-only", "--format=", c1).Output()
	if err != nil {
		t.Fatal(err)
	}
	files := strings.Fields(string(show))
	slices.Sort(files)
	if !slices.Equal(files, []string{"cluster.state.yaml", "cluster.yaml"}) {
		t.Errorf("committed files = %q, want cluster.state.yaml and cluster.yaml only", files)
	}

	if err := os.Remove(filepath.Join(a.Dir, "cluster.state.yaml")); err != nil {
		t.Fatal(err)
	}
	c2, err := a.CommitFiles(ctx, "apply delete", "cluster.yaml", "cluster.state.yaml")
	if err != nil {
		t.Fatalf("CommitFiles delete: %v", err)
	}
	if c2 == c1 {
		t.Fatal("CommitFiles delete did not create a commit")
	}
	dirty, err := a.DirtyFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(dirty, []string{"other.txt", "stray.txt"}) {
		t.Errorf("remaining dirty files = %q, want other.txt and stray.txt", dirty)
	}
}

func TestCommitFilesPreStagedDeletionGitMvUnbornAndCanceled(t *testing.T) {
	a, _ := setup(t)
	ctx := t.Context()

	if out, err := exec.Command("git", "-C", a.Dir, "rm", "--quiet", "cluster.yml").CombinedOutput(); err != nil {
		t.Fatalf("git rm cluster.yml: %v\n%s", err, out)
	}
	if _, err := a.Commit(ctx, "remove initial cluster.yml"); err != nil {
		t.Fatal(err)
	}
	write(t, a.Dir, "cluster.yaml", "ref: c\n")
	write(t, a.Dir, "cluster.state.yaml", "version: \"1.0\"\n")
	c0, err := a.Commit(ctx, "with state")
	if err != nil {
		t.Fatal(err)
	}

	if out, err := exec.Command("git", "-C", a.Dir, "rm", "--quiet", "cluster.state.yaml").CombinedOutput(); err != nil {
		t.Fatalf("git rm: %v\n%s", err, out)
	}
	c1, err := a.CommitFiles(ctx, "commit pre-staged rm", "cluster.yaml", "cluster.state.yaml")
	if err != nil {
		t.Fatalf("CommitFiles pre-staged rm: %v", err)
	}
	if c1 == c0 {
		t.Fatal("CommitFiles dropped pre-staged deletion of cluster.state.yaml")
	}
	if _, ok, err := a.ShowFile(ctx, "HEAD", "cluster.state.yaml"); err != nil || ok {
		t.Fatalf("cluster.state.yaml still in HEAD after pre-staged rm: ok=%t err=%v", ok, err)
	}

	if out, err := exec.Command("git", "-C", a.Dir, "mv", "cluster.yaml", "cluster.yml").CombinedOutput(); err != nil {
		t.Fatalf("git mv: %v\n%s", err, out)
	}
	c2, err := a.CommitFiles(ctx, "commit git mv", "cluster.yaml", "cluster.yml")
	if err != nil {
		t.Fatalf("CommitFiles git mv: %v", err)
	}
	if c2 == c1 {
		t.Fatal("CommitFiles did not commit git mv")
	}
	if _, ok, _ := a.ShowFile(ctx, "HEAD", "cluster.yaml"); ok {
		t.Error("HEAD still holds cluster.yaml after git mv to cluster.yml")
	}
	if _, ok, _ := a.ShowFile(ctx, "HEAD", "cluster.yml"); !ok {
		t.Error("HEAD missing cluster.yml after git mv")
	}

	if got, err := a.CommitFiles(ctx, "empty paths"); err != nil || got != c2 {
		t.Fatalf("CommitFiles empty paths = (%q, %v), want (%q, nil)", got, err, c2)
	}

	canceled, cancel := context.WithCancelCause(ctx)
	cancel(errors.New("stop"))
	if _, err := a.CommitFiles(canceled, "canceled", "cluster.state.yaml"); err == nil {
		t.Fatal("CommitFiles on canceled context succeeded")
	}

	unbornDir := filepath.Join(t.TempDir(), "unborn")
	unborn, err := gitrepo.Init(ctx, unbornDir)
	if err != nil {
		t.Fatal(err)
	}
	write(t, unbornDir, "cluster.yaml", "ref: c\n")
	write(t, unbornDir, "unrelated.txt", "staged\n")
	if out, err := exec.Command("git", "-C", unbornDir, "add", "unrelated.txt").CombinedOutput(); err != nil {
		t.Fatalf("git add: %v\n%s", err, out)
	}
	cUnborn, err := unborn.CommitFiles(ctx, "initial cluster", "cluster.yaml")
	if err != nil || cUnborn == "" {
		t.Fatalf("CommitFiles on unborn HEAD = (%q, %v)", cUnborn, err)
	}
	dirty, err := unborn.DirtyFiles(ctx)
	if err != nil || !slices.Equal(dirty, []string{"unrelated.txt"}) {
		t.Fatalf("unborn dirty after selective commit = %q (%v), want [unrelated.txt]", dirty, err)
	}
}

func TestDirtyFilesCopiesAndEdgeFilenames(t *testing.T) {
	a, _ := setup(t)
	ctx := t.Context()

	write(t, a.Dir, "README.md", strings.Repeat("copied content line\n", 10))
	if _, err := a.Commit(ctx, "add readme"); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("git", "-C", a.Dir, "config", "status.renames", "copies").CombinedOutput(); err != nil {
		t.Fatalf("git config: %v\n%s", err, out)
	}
	write(t, a.Dir, "cluster.yaml", strings.Repeat("copied content line\n", 10))
	if out, err := exec.Command("git", "-C", a.Dir, "add", "cluster.yaml").CombinedOutput(); err != nil {
		t.Fatalf("git add: %v\n%s", err, out)
	}
	dirty, err := a.DirtyFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(dirty, "README.md") || !slices.Contains(dirty, "cluster.yaml") {
		t.Errorf("DirtyFiles with copy detection = %q, must include cluster.yaml and not unmodified README.md", dirty)
	}
}

func TestShowFileReadsCommittedContentAndReportsMissing(t *testing.T) {
	a, _ := setup(t)
	ctx := t.Context()

	data, ok, err := a.ShowFile(ctx, "HEAD", "cluster.yml")
	if err != nil || !ok || string(data) != "ref: c\n" {
		t.Fatalf("ShowFile(cluster.yml) = (%q, %t, %v)", data, ok, err)
	}
	data, ok, err = a.ShowFile(ctx, "HEAD", "missing.yaml")
	if err != nil || ok || len(data) != 0 {
		t.Fatalf("ShowFile(missing.yaml) = (%q, %t, %v), want empty/false/nil", data, ok, err)
	}

	if err := os.MkdirAll(filepath.Join(a.Dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	write(t, a.Dir, "sub/file.txt", "nested\n")
	if _, err := a.Commit(ctx, "nested"); err != nil {
		t.Fatal(err)
	}
	if data, ok, err := a.ShowFile(ctx, "HEAD", "sub"); err != nil || ok || len(data) != 0 {
		t.Fatalf("ShowFile(directory) = (%q, %t, %v), want empty/false/nil", data, ok, err)
	}
	if data, ok, err := a.ShowFile(ctx, "", "cluster.yml"); err != nil || ok || len(data) != 0 {
		t.Fatalf("ShowFile(empty rev) = (%q, %t, %v), want empty/false/nil", data, ok, err)
	}
	if data, ok, err := a.ShowFile(ctx, "HEAD", ""); err != nil || ok || len(data) != 0 {
		t.Fatalf("ShowFile(empty path) = (%q, %t, %v), want empty/false/nil", data, ok, err)
	}
	if _, _, err := (gitrepo.Repo{Dir: t.TempDir()}).ShowFile(ctx, "HEAD", "cluster.yml"); err == nil {
		t.Fatal("ShowFile on non-git directory returned nil error")
	}
	canceled, cancel := context.WithCancelCause(ctx)
	cancel(errors.New("stop"))
	if _, _, err := a.ShowFile(canceled, "HEAD", "cluster.yml"); err == nil {
		t.Fatal("ShowFile on canceled context returned nil error")
	}
}
