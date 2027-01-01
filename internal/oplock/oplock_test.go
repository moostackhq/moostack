package oplock

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/orchestrator"
)

type fakeHeld struct {
	done      chan struct{}
	closeOnce sync.Once
	closed    bool
	mu        sync.Mutex
}

func newFakeHeld() *fakeHeld {
	return &fakeHeld{done: make(chan struct{})}
}

func (h *fakeHeld) Done() <-chan struct{} { return h.done }

func (h *fakeHeld) Close() error {
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	h.closeOnce.Do(func() { close(h.done) })
	return nil
}

func (h *fakeHeld) Drop() {
	h.closeOnce.Do(func() { close(h.done) })
}

func (h *fakeHeld) IsClosed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

type fakeLocker struct {
	lockErr error
	nilHeld bool
	held    *fakeHeld
	locks   int
}

func (f *fakeLocker) Lock(ctx context.Context) (Held, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	f.locks++
	if f.lockErr != nil {
		return nil, f.lockErr
	}
	if f.nilHeld {
		return nil, nil
	}
	if f.held == nil {
		f.held = newFakeHeld()
	}
	return f.held, nil
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Tester",
		"GIT_AUTHOR_EMAIL=tester@example.com",
		"GIT_COMMITTER_NAME=Tester",
		"GIT_COMMITTER_EMAIL=tester@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s: %v\n%s", args, dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func initTestRepo(t *testing.T, withRemote bool) (dir, remote string) {
	t.Helper()
	dir = filepath.Join(t.TempDir(), "cluster")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "init", "-b", "main")
	runGit(t, dir, "config", "user.name", "Tester")
	runGit(t, dir, "config", "user.email", "tester@example.com")
	if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("version: \"1.0\"\nref: prod\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", "cluster.yaml")
	runGit(t, dir, "commit", "-m", "init")
	if withRemote {
		remote = filepath.Join(t.TempDir(), "remote.git")
		if err := os.MkdirAll(remote, 0o755); err != nil {
			t.Fatal(err)
		}
		runGit(t, remote, "init", "--bare", "-b", "main")
		runGit(t, dir, "remote", "add", "origin", remote)
		runGit(t, dir, "push", "-u", "origin", "main")
	}
	return dir, remote
}

func TestAcquireAndLeaseLoss(t *testing.T) {
	t.Parallel()
	locker := &fakeLocker{}
	lease, err := Acquire(t.Context(), locker)
	if err != nil {
		t.Fatalf("Acquire = %v", err)
	}
	if locker.locks != 1 {
		t.Fatalf("locks = %d, want 1", locker.locks)
	}
	locker.held.Drop()
	select {
	case <-lease.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatal("lease context was not canceled after lock drop")
	}
	if !orchestrator.IsLockLost(lease.Context(), nil) {
		t.Fatalf("cause = %v, want ErrLockLost", context.Cause(lease.Context()))
	}
	lease.Release()
	if !locker.held.IsClosed() {
		t.Fatal("Release did not close held lock")
	}

	if _, err := Acquire(t.Context(), &fakeLocker{nilHeld: true}); err == nil {
		t.Fatal("Acquire(nil held) = nil, want error")
	}
	if _, err := Acquire(t.Context(), &fakeLocker{lockErr: errors.New("busy")}); err == nil || !strings.Contains(err.Error(), "busy") {
		t.Fatalf("Acquire(lockErr) = %v, want busy", err)
	}
	nilLease, err := Acquire(t.Context(), nil)
	if err != nil {
		t.Fatalf("Acquire(nil) = %v", err)
	}
	nilLease.Release()
}

func TestBeginSyncCommitAndPushWithoutHostLock(t *testing.T) {
	t.Parallel()
	dir, remote := initTestRepo(t, true)
	other := filepath.Join(t.TempDir(), "other")
	runGit(t, filepath.Dir(other), "clone", remote, other)
	runGit(t, other, "config", "user.name", "Other")
	runGit(t, other, "config", "user.email", "other@example.com")
	if err := os.WriteFile(filepath.Join(other, "note.txt"), []byte("from other\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, other, "add", "note.txt")
	runGit(t, other, "commit", "-m", "other change")
	runGit(t, other, "push", "origin", "main")

	if err := Sync(t.Context(), dir); err != nil {
		t.Fatalf("Sync = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "note.txt")); err != nil {
		t.Fatalf("Sync did not pull note.txt: %v", err)
	}

	op, err := Begin(t.Context(), dir, Options{Locker: nil, CheckIdentity: true})
	if err != nil {
		t.Fatalf("Begin(nil locker) = %v", err)
	}
	defer op.Release()
	if !op.HasRemote() {
		t.Fatal("HasRemote = false, want true")
	}
	if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("version: \"1.0\"\nref: prod\ndomain: example.com\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := op.CommitFiles(t.Context(), "cluster apply", "cluster.yaml")
	if err != nil || res.PushErr != nil || res.CommitID == "" {
		t.Fatalf("CommitFiles = (%+v, %v)", res, err)
	}
	if got := runGit(t, remote, "rev-parse", "main"); got != res.CommitID {
		t.Fatalf("remote HEAD = %s, want %s", got, res.CommitID)
	}
}

func TestConstantsAndLegacySentinelRejectedByLegacyCommitPattern(t *testing.T) {
	t.Parallel()
	if AppliedCommitFile != "/var/lib/moostack/applied-commit" || LockReady != "operation-lock-held" {
		t.Fatalf("constants drifted: %q %q", AppliedCommitFile, LockReady)
	}
	if !strings.Contains(LockScript, "exec 9>>/run/moostack/operation.lock\nflock -n 9 ") {
		t.Fatalf("LockScript missing flock: %q", LockScript)
	}
	legacyCommitPattern := regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)
	if ServerManagedSentinel == "" || strings.TrimSpace(ServerManagedSentinel) != ServerManagedSentinel {
		t.Fatalf("ServerManagedSentinel = %q, want non-empty trimmed token", ServerManagedSentinel)
	}
	if legacyCommitPattern.MatchString(ServerManagedSentinel) {
		t.Fatalf("ServerManagedSentinel %q matches legacy commit hash pattern; older mooctl would not fail closed", ServerManagedSentinel)
	}
}

func TestOplockBoundariesDivergenceRefuseFirstAndDetachedCommit(t *testing.T) {
	t.Run("CheckIdentity refuses before acquiring lock", func(t *testing.T) {
		dir, _ := initTestRepo(t, false)
		runGit(t, dir, "config", "--unset", "user.name")
		runGit(t, dir, "config", "--unset", "user.email")
		t.Setenv("GIT_CONFIG_GLOBAL", filepath.Join(t.TempDir(), "empty-gitconfig"))
		t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
		locker := &fakeLocker{}
		if _, err := Begin(t.Context(), dir, Options{Locker: locker, CheckIdentity: true}); err == nil {
			t.Fatal("Begin without git identity = nil, want error")
		}
		if locker.locks != 0 {
			t.Fatalf("CheckIdentity acquired lock %d times before refusing, want 0", locker.locks)
		}
	})

	t.Run("diverged remote releases lock and includes guidance", func(t *testing.T) {
		dir, remote := initTestRepo(t, true)
		other := filepath.Join(t.TempDir(), "other")
		runGit(t, filepath.Dir(other), "clone", remote, other)
		runGit(t, other, "config", "user.name", "Other")
		runGit(t, other, "config", "user.email", "other@example.com")
		if err := os.WriteFile(filepath.Join(other, "remote.txt"), []byte("remote\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runGit(t, other, "add", "remote.txt")
		runGit(t, other, "commit", "-m", "remote commit")
		runGit(t, other, "push", "origin", "main")

		if err := os.WriteFile(filepath.Join(dir, "local.txt"), []byte("local\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runGit(t, dir, "add", "local.txt")
		runGit(t, dir, "commit", "-m", "local commit")

		locker := &fakeLocker{}
		_, err := Begin(t.Context(), dir, Options{Locker: locker})
		if err == nil || !strings.Contains(err.Error(), "git pull --no-rebase") {
			t.Fatalf("Begin(diverged) = %v, want diverged guidance", err)
		}
		if locker.held == nil || !locker.held.IsClosed() {
			t.Fatal("Begin(diverged) did not release acquired lock")
		}
	})

	t.Run("detached CommitWith finishes on canceled ctx and returns non-fatal PushErr", func(t *testing.T) {
		dir, remote := initTestRepo(t, true)
		op, err := Begin(t.Context(), dir, Options{})
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		defer op.Release()
		if err := os.RemoveAll(remote); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("version: \"1.0\"\nref: prod\ndomain: pushed.test\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		res, err := op.CommitFiles(canceled, "detached commit", "cluster.yaml")
		if err != nil {
			t.Fatalf("CommitFiles on canceled ctx = %v, want detached commit success", err)
		}
		if res.CommitID == "" || res.PushErr == nil {
			t.Fatalf("CommitFiles result = %+v, want CommitID and non-nil PushErr", res)
		}
	})
}
