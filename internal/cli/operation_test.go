package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/gitrepo"
)

type fakeHost struct {
	lockErr error
	held    *fakeHeld
}

type fakeHeld struct {
	done   chan struct{}
	closed bool
}

func (h *fakeHeld) Done() <-chan struct{} { return h.done }
func (h *fakeHeld) Close() error {
	if !h.closed {
		h.closed = true
		close(h.done)
	}
	return nil
}

func (f *fakeHost) Lock(context.Context) (held, error) {
	if f.lockErr != nil {
		return nil, f.lockErr
	}
	f.held = &fakeHeld{done: make(chan struct{})}
	return f.held, nil
}

func clusterRepos(t *testing.T) (dir, other, remote string) {
	t.Helper()
	base := t.TempDir()
	remote = filepath.Join(base, "remote.git")
	git(t, base, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	dir = filepath.Join(base, "dir")
	git(t, base, "init", "--quiet", "--initial-branch=main", dir)
	os.WriteFile(filepath.Join(dir, "cluster.yml"), []byte("ref: c\n"), 0o644)
	git(t, dir, "add", "-A")
	git(t, dir, "commit", "--quiet", "-m", "cluster init c")
	git(t, dir, "remote", "add", "origin", remote)
	git(t, dir, "push", "--quiet", "-u", "origin", "HEAD")
	other = filepath.Join(base, "other")
	git(t, base, "clone", "--quiet", remote, other)
	return dir, other, remote
}

func testEnv() (Env, *bytes.Buffer) {
	var stderr bytes.Buffer
	return Env{Stdout: &bytes.Buffer{}, Stderr: &stderr}, &stderr
}

func TestAnOperationCommitsAndPushes(t *testing.T) {
	t.Parallel()
	dir, other, _ := clusterRepos(t)
	env, _ := testEnv()
	host := &fakeHost{}
	ctx := t.Context()

	op, opCtx, err := begin(ctx, env, dir, host)
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: c\n"), 0o644)
	if _, _, err := op.finishFilesResult(opCtx, "node-add node1", "cluster.yaml"); err != nil {
		t.Fatal(err)
	}
	op.release()
	head := git(t, dir, "rev-parse", "HEAD")
	if !host.held.closed {
		t.Error("the lock is still held")
	}
	if msg := git(t, dir, "log", "-1", "--format=%s"); msg != "node-add node1" {
		t.Errorf("commit message %q", msg)
	}
	git(t, other, "fetch", "--quiet")
	if got := git(t, other, "rev-parse", "origin/main"); got != head {
		t.Errorf("the remote is at %s, want %s", got, head)
	}

	op, _, err = begin(ctx, env, other, host)
	if err != nil {
		t.Fatalf("the other machine: %v", err)
	}
	op.release()
	if got := git(t, other, "rev-parse", "HEAD"); got != head {
		t.Errorf("the other machine is at %s, want %s", got, head)
	}
}

func TestABusyLockRefusesBeforeAnythingChanges(t *testing.T) {
	t.Parallel()
	dir, other, _ := clusterRepos(t)
	env, _ := testEnv()
	os.WriteFile(filepath.Join(other, "node1.yml"), []byte("x\n"), 0o644)
	git(t, other, "add", "-A")
	git(t, other, "commit", "--quiet", "-m", "node-add node1")
	git(t, other, "push", "--quiet")
	before := git(t, dir, "rev-parse", "HEAD")

	busy := errors.New("another mooctl operation is running on this cluster")
	if _, _, err := begin(t.Context(), env, dir, &fakeHost{lockErr: busy}); !errors.Is(err, busy) {
		t.Fatalf("begin = %v", err)
	}
	if got := git(t, dir, "rev-parse", "HEAD"); got != before {
		t.Error("a refused operation fetched and moved the cluster directory")
	}
}

func TestDivergedHistoryRefusesAndReleasesTheLock(t *testing.T) {
	t.Parallel()
	dir, other, _ := clusterRepos(t)
	env, _ := testEnv()
	os.WriteFile(filepath.Join(other, "node1.yml"), []byte("other\n"), 0o644)
	git(t, other, "add", "-A")
	git(t, other, "commit", "--quiet", "-m", "node-add node1")
	git(t, other, "push", "--quiet")
	os.WriteFile(filepath.Join(dir, "node1.yml"), []byte("here\n"), 0o644)
	git(t, dir, "add", "-A")
	git(t, dir, "commit", "--quiet", "-m", "node-add node1")
	before := git(t, dir, "rev-parse", "HEAD")

	host := &fakeHost{}
	_, _, err := begin(t.Context(), env, dir, host)
	if !errors.Is(err, gitrepo.ErrDiverged) || !strings.Contains(err.Error(), "git pull --no-rebase") {
		t.Fatalf("begin = %v", err)
	}
	if !host.held.closed {
		t.Error("the lock is still held")
	}
	if git(t, dir, "rev-parse", "HEAD") != before {
		t.Error("HEAD moved")
	}
}

func TestAFailedPushWarnsButTheOperationCounts(t *testing.T) {
	t.Parallel()
	dir, _, remote := clusterRepos(t)
	env, stderr := testEnv()
	host := &fakeHost{}
	op, opCtx, err := begin(t.Context(), env, dir, host)
	if err != nil {
		t.Fatal(err)
	}
	defer op.release()
	os.RemoveAll(remote)
	os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: c\n"), 0o644)
	if _, _, err := op.finishFilesResult(opCtx, "node-add node1", "cluster.yaml"); err != nil {
		t.Fatalf("finish = %v", err)
	}
	if !strings.Contains(stderr.String(), "pushing the cluster directory failed") {
		t.Errorf("stderr = %q", stderr)
	}
}

func TestLosingTheLockEndsTheOperation(t *testing.T) {
	t.Parallel()
	dir, _, _ := clusterRepos(t)
	env, _ := testEnv()
	host := &fakeHost{}
	op, opCtx, err := begin(t.Context(), env, dir, host)
	if err != nil {
		t.Fatal(err)
	}
	defer op.release()
	host.held.Close()
	select {
	case <-opCtx.Done():
		if !errors.Is(context.Cause(opCtx), errLockLost) {
			t.Errorf("cause = %v", context.Cause(opCtx))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the operation goes on without its lock")
	}
}

func TestAnInterruptedOperationStillCommitsItsChange(t *testing.T) {
	t.Parallel()
	dir, other, _ := clusterRepos(t)
	env, _ := testEnv()
	host := &fakeHost{}
	ctx, cancel := context.WithCancel(t.Context())
	op, opCtx, err := begin(ctx, env, dir, host)
	if err != nil {
		t.Fatal(err)
	}
	defer op.release()
	os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: c\n"), 0o644)
	cancel()
	if _, _, err := op.finishFilesResult(opCtx, "node-add node1", "cluster.yaml"); err != nil {
		t.Fatalf("finish = %v", err)
	}
	head := git(t, dir, "rev-parse", "HEAD")
	git(t, other, "fetch", "--quiet")
	if git(t, other, "rev-parse", "origin/main") != head {
		t.Error("the interrupted operation's commit wasn't pushed")
	}
}

func TestAnOperationWithoutTheControlPlaneTakesNoLock(t *testing.T) {
	t.Parallel()
	dir, _, _ := clusterRepos(t)
	env, _ := testEnv()
	op, opCtx, err := begin(t.Context(), env, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer op.release()
	if opCtx.Err() != nil {
		t.Error("the operation ended at once")
	}
}

func TestTheOperationsScriptsParse(t *testing.T) {
	t.Parallel()
	for _, sh := range []string{"sh", "bash", "dash"} {
		if _, err := exec.LookPath(sh); err != nil {
			continue
		}
		if out, err := exec.Command(sh, "-n", "-c", LockScript).CombinedOutput(); err != nil {
			t.Errorf("%s: lock script doesn't parse: %v\n%s", sh, err, out)
		}
	}
}

func TestTheLockAndTheSentinelAreWhereEveryMooctlLooks(t *testing.T) {
	t.Parallel()
	if AppliedCommitFile != "/var/lib/moostack/applied-commit" || LockReady != "operation-lock-held" {
		t.Errorf("the applied commit file is at %s, and the lock's ready line is %s", AppliedCommitFile, LockReady)
	}
	if ServerManagedSentinel != "managed-by-moostack-server" {
		t.Errorf("ServerManagedSentinel = %q", ServerManagedSentinel)
	}
	if !strings.Contains(LockScript, "exec 9>>/run/moostack/operation.lock\nflock -n 9 ") {
		t.Errorf("the lock isn't on /run/moostack/operation.lock:\n%s", LockScript)
	}
}

func TestFinishFilesSelectiveCommit(t *testing.T) {
	t.Parallel()
	dir, other, _ := clusterRepos(t)
	env, _ := testEnv()
	host := &fakeHost{}
	op, opCtx, err := begin(t.Context(), env, dir, host)
	if err != nil {
		t.Fatal(err)
	}
	defer op.release()

	os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: prod\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "unrelated.txt"), []byte("keep-dirty\n"), 0o644)
	commitID, _, err := op.finishFilesResult(opCtx, "cluster apply", "cluster.yaml", "cluster.yml")
	if err != nil {
		t.Fatalf("finishFilesResult: %v", err)
	}
	head := git(t, dir, "rev-parse", "HEAD")
	if commitID != head {
		t.Errorf("commitID = %q, want %q", commitID, head)
	}
	git(t, other, "fetch", "--quiet")
	if git(t, other, "rev-parse", "origin/main") != head {
		t.Error("finishFilesResult did not push to remote")
	}
	if status := git(t, dir, "status", "--porcelain"); !strings.Contains(status, "unrelated.txt") {
		t.Errorf("finishFilesResult committed unrelated.txt: %q", status)
	}
}
