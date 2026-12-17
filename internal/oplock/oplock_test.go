package oplock

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type fakeHeld struct {
	mu     sync.Mutex
	done   chan struct{}
	closed bool
	closes int
}

func newFakeHeld() *fakeHeld {
	return &fakeHeld{done: make(chan struct{})}
}

func (h *fakeHeld) Done() <-chan struct{} { return h.done }

func (h *fakeHeld) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closes++
	if !h.closed {
		h.closed = true
		close(h.done)
	}
	return nil
}

func (h *fakeHeld) isClosed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

func (h *fakeHeld) closeCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closes
}

type fakeHost struct {
	mu              sync.Mutex
	lockErr         error
	nilHeld         bool
	preClosed       bool
	ignoreCtxOnLock bool
	readErr         error
	recordErr       error
	applied         string
	recorded        []string
	recordCtxs      []context.Context
	held            *fakeHeld
	onRead          func()
}

func (f *fakeHost) Lock(ctx context.Context) (Held, error) {
	f.mu.Lock()
	ignoreCtx := f.ignoreCtxOnLock
	lockErr := f.lockErr
	nilHeld := f.nilHeld
	preClosed := f.preClosed
	f.mu.Unlock()
	if !ignoreCtx && ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if lockErr != nil {
		return nil, lockErr
	}
	if nilHeld {
		return nil, nil
	}
	h := newFakeHeld()
	if preClosed {
		_ = h.Close()
	}
	f.mu.Lock()
	f.held = h
	f.mu.Unlock()
	return h, nil
}

func (f *fakeHost) AppliedCommit(ctx context.Context) (string, error) {
	f.mu.Lock()
	onRead := f.onRead
	readErr := f.readErr
	applied := f.applied
	f.mu.Unlock()
	if onRead != nil {
		onRead()
	}
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	if readErr != nil {
		return "", readErr
	}
	return applied, nil
}

func (f *fakeHost) RecordCommit(ctx context.Context, commit string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordCtxs = append(f.recordCtxs, ctx)
	if f.recordErr != nil {
		return f.recordErr
	}
	f.recorded = append(f.recorded, commit)
	f.applied = commit
	return nil
}

func (f *fakeHost) lastHeld() *fakeHeld {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.held
}

func (f *fakeHost) recordedCommits() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.recorded))
	copy(out, f.recorded)
	return out
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_SYSTEM=/dev/null",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func initRepos(t *testing.T) (dir, other, remote string) {
	t.Helper()
	base := t.TempDir()
	remote = filepath.Join(base, "remote.git")
	runGit(t, base, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	dir = filepath.Join(base, "dir")
	runGit(t, base, "init", "--quiet", "--initial-branch=main", dir)
	runGit(t, dir, "config", "user.name", "Test")
	runGit(t, dir, "config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: c\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", "-A")
	runGit(t, dir, "commit", "--quiet", "-m", "cluster init c")
	runGit(t, dir, "remote", "add", "origin", remote)
	runGit(t, dir, "push", "--quiet", "-u", "origin", "HEAD")
	other = filepath.Join(base, "other")
	runGit(t, base, "clone", "--quiet", remote, other)
	runGit(t, other, "config", "user.name", "Test")
	runGit(t, other, "config", "user.email", "test@example.com")
	return dir, other, remote
}

func TestAcquireLifecycleAndLockLoss(t *testing.T) {
	t.Parallel()

	t.Run("nil locker creates unlocked lease with no lock channel", func(t *testing.T) {
		lease, err := Acquire(t.Context(), nil)
		if err != nil {
			t.Fatalf("Acquire(nil) = %v", err)
		}
		if orchestrator.LockLost(lease.Context()) != nil {
			t.Fatal("expected nil LockLost channel for nil locker")
		}
		if lease.Context().Err() != nil {
			t.Fatalf("expected active context, got %v", lease.Context().Err())
		}
		lease.Release()
		lease.Release()
		if !errors.Is(lease.Context().Err(), context.Canceled) {
			t.Fatalf("expected canceled context after Release, got %v", lease.Context().Err())
		}
	})

	t.Run("lock loss cancels context with ErrLockLost and survives WithoutCancel", func(t *testing.T) {
		host := &fakeHost{}
		lease, err := Acquire(t.Context(), host)
		if err != nil {
			t.Fatalf("Acquire = %v", err)
		}
		defer lease.Release()
		detached := context.WithoutCancel(lease.Context())
		if orchestrator.IsLockLost(detached, nil) {
			t.Fatal("IsLockLost true before lock dropped")
		}
		_ = host.lastHeld().Close()
		select {
		case <-lease.Context().Done():
			if !errors.Is(context.Cause(lease.Context()), orchestrator.ErrLockLost) {
				t.Fatalf("cause = %v, want ErrLockLost", context.Cause(lease.Context()))
			}
		case <-time.After(5 * time.Second):
			t.Fatal("context did not cancel on lock loss")
		}
		if !orchestrator.IsLockLost(detached, nil) {
			t.Fatal("IsLockLost false on WithoutCancel context after lock dropped")
		}
	})

	t.Run("pre-closed lock cancels synchronously before Acquire returns", func(t *testing.T) {
		host := &fakeHost{preClosed: true}
		lease, err := Acquire(t.Context(), host)
		if err != nil {
			t.Fatalf("Acquire = %v", err)
		}
		defer lease.Release()
		if !errors.Is(context.Cause(lease.Context()), orchestrator.ErrLockLost) {
			t.Fatalf("cause = %v, want synchronous ErrLockLost", context.Cause(lease.Context()))
		}
	})

	t.Run("release is idempotent and closes lock once", func(t *testing.T) {
		host := &fakeHost{}
		lease, err := Acquire(t.Context(), host)
		if err != nil {
			t.Fatalf("Acquire = %v", err)
		}
		lease.Release()
		lease.Release()
		if got := host.lastHeld().closeCount(); got != 1 {
			t.Fatalf("Close called %d times, want 1", got)
		}
	})

	t.Run("lock error preserves parent cancel cause, closes leaked held on cancel, and rejects nil lock", func(t *testing.T) {
		busy := errors.New("busy")
		if _, err := Acquire(t.Context(), &fakeHost{lockErr: busy}); !errors.Is(err, busy) || !strings.Contains(err.Error(), "taking the operation lock") {
			t.Fatalf("Acquire(busy) = %v", err)
		}

		cause := errors.New("interrupted")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		if _, err := Acquire(ctx, &fakeHost{lockErr: errors.New("ssh closed")}); !errors.Is(err, cause) {
			t.Fatalf("Acquire(canceled) = %v, want %v", err, cause)
		}

		ctx2, cancel2 := context.WithCancelCause(t.Context())
		cancel2(cause)
		leakHost := &fakeHost{ignoreCtxOnLock: true}
		if _, err := Acquire(ctx2, leakHost); !errors.Is(err, cause) {
			t.Fatalf("Acquire(canceled, ignoreCtx) = %v, want %v", err, cause)
		}
		if leakHost.lastHeld() != nil && !leakHost.lastHeld().isClosed() {
			t.Fatal("Acquire leaked an open Held lock on canceled context")
		}

		if _, err := Acquire(t.Context(), &fakeHost{nilHeld: true}); err == nil || !strings.Contains(err.Error(), "nil lock") {
			t.Fatalf("Acquire(nilHeld) = %v, want nil lock error", err)
		}
	})
}

func TestBeginCommitAndChecks(t *testing.T) {
	t.Parallel()

	t.Run("commits, records, pushes, and syncs other machine", func(t *testing.T) {
		dir, other, _ := initRepos(t)
		host := &fakeHost{}
		op, err := Begin(t.Context(), dir, Options{Host: host, CheckApplied: true, CheckIdentity: true})
		if err != nil {
			t.Fatalf("Begin = %v", err)
		}
		if !op.HasRemote() {
			t.Fatal("HasRemote = false, want true")
		}
		if err := os.WriteFile(filepath.Join(dir, "node1.yaml"), []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := op.Commit(op.Context(), "node-add node1", host)
		if err != nil || res.PushErr != nil {
			t.Fatalf("Commit = %+v, %v", res, err)
		}
		op.Release()
		head := runGit(t, dir, "rev-parse", "HEAD")
		if got := host.recordedCommits(); res.CommitID != head || len(got) != 1 || got[0] != head {
			t.Fatalf("commit=%q recorded=%v want %q", res.CommitID, got, head)
		}
		if !host.lastHeld().isClosed() {
			t.Fatal("lock not released")
		}
		if len(host.recordCtxs) != 1 {
			t.Fatalf("recordCtxs len = %d, want 1", len(host.recordCtxs))
		}
		if _, hasDeadline := host.recordCtxs[0].Deadline(); !hasDeadline {
			t.Fatal("RecordCommit context has no deadline")
		}

		op2, err := Begin(t.Context(), other, Options{Host: host, CheckApplied: true, CheckIdentity: true})
		if err != nil {
			t.Fatalf("Begin(other) = %v", err)
		}
		op2.Release()
		if got := runGit(t, other, "rev-parse", "HEAD"); got != head {
			t.Fatalf("other HEAD = %s, want %s", got, head)
		}
	})

	t.Run("diverged history refuses and releases lock", func(t *testing.T) {
		dir, other, _ := initRepos(t)
		_ = os.WriteFile(filepath.Join(other, "a.txt"), []byte("1\n"), 0o644)
		runGit(t, other, "add", "-A")
		runGit(t, other, "commit", "--quiet", "-m", "other")
		runGit(t, other, "push", "--quiet")

		_ = os.WriteFile(filepath.Join(dir, "a.txt"), []byte("2\n"), 0o644)
		runGit(t, dir, "add", "-A")
		runGit(t, dir, "commit", "--quiet", "-m", "local")

		host := &fakeHost{}
		_, err := Begin(t.Context(), dir, Options{Host: host, CheckApplied: true, CheckIdentity: true})
		if !errors.Is(err, gitrepo.ErrDiverged) || !strings.Contains(err.Error(), "git pull --no-rebase") {
			t.Fatalf("Begin = %v", err)
		}
		if !host.lastHeld().isClosed() {
			t.Fatal("lock not released on diverged error")
		}
	})

	t.Run("unknown, malformed, or unreadable applied commit refuses and releases lock", func(t *testing.T) {
		dir, _, _ := initRepos(t)
		for _, bad := range []string{"0123456789abcdef0123456789abcdef01234567", "--help", "HEAD", "empty"} {
			host := &fakeHost{applied: bad}
			_, err := Begin(t.Context(), dir, Options{Host: host, CheckApplied: true, CheckIdentity: true})
			if err == nil {
				t.Errorf("Begin(applied=%q) succeeded, want error", bad)
			}
			if host.lastHeld() == nil || !host.lastHeld().isClosed() {
				t.Errorf("Begin(applied=%q) left lock held", bad)
			}
		}

		readBoom := errors.New("cat: i/o error")
		hostErr := &fakeHost{readErr: readBoom}
		if _, err := Begin(t.Context(), dir, Options{Host: hostErr, CheckApplied: true, CheckIdentity: true}); !errors.Is(err, readBoom) {
			t.Fatalf("Begin(readErr) = %v, want %v", err, readBoom)
		}
		if hostErr.lastHeld() == nil || !hostErr.lastHeld().isClosed() {
			t.Fatal("Begin(readErr) left lock held")
		}
	})

	t.Run("CheckApplied false skips applied-commit verification", func(t *testing.T) {
		dir, _, _ := initRepos(t)
		host := &fakeHost{applied: "0123456789abcdef0123456789abcdef01234567"}
		op, err := Begin(t.Context(), dir, Options{Host: host, CheckApplied: false, CheckIdentity: true})
		if err != nil {
			t.Fatalf("Begin(CheckApplied=false) = %v", err)
		}
		op.Release()
	})

	t.Run("failed push returns PushErr without failing operation; failed record still pushes", func(t *testing.T) {
		dir, _, remote := initRepos(t)
		host := &fakeHost{}
		op, err := Begin(t.Context(), dir, Options{Host: host, CheckApplied: true, CheckIdentity: true})
		if err != nil {
			t.Fatal(err)
		}
		defer op.Release()
		_ = os.RemoveAll(remote)
		_ = os.WriteFile(filepath.Join(dir, "x.yaml"), []byte("x\n"), 0o644)
		res, err := op.Commit(op.Context(), "add x", host)
		if err != nil {
			t.Fatalf("Commit err = %v, want nil", err)
		}
		if res.PushErr == nil {
			t.Fatal("PushErr = nil, want error")
		}

		dir2, other2, _ := initRepos(t)
		host2 := &fakeHost{recordErr: errors.New("disk full")}
		op2, err := Begin(t.Context(), dir2, Options{Host: host2, CheckApplied: true, CheckIdentity: true})
		if err != nil {
			t.Fatal(err)
		}
		defer op2.Release()
		_ = os.WriteFile(filepath.Join(dir2, "y.yaml"), []byte("y\n"), 0o644)
		res2, err := op2.Commit(op2.Context(), "add y", host2)
		if err == nil || !strings.Contains(err.Error(), "disk full") {
			t.Fatalf("Commit err = %v, want disk full", err)
		}
		if res2.PushErr != nil {
			t.Fatalf("PushErr = %v, want nil", res2.PushErr)
		}
		runGit(t, other2, "fetch", "--quiet")
		if got, want := runGit(t, other2, "rev-parse", "origin/main"), runGit(t, dir2, "rev-parse", "HEAD"); got != want {
			t.Fatalf("origin/main = %s, want %s", got, want)
		}
	})

	t.Run("interrupted context still finishes CommitWith and records commit", func(t *testing.T) {
		dir, other, _ := initRepos(t)
		host := &fakeHost{}
		ctx, cancel := context.WithCancel(t.Context())
		op, err := Begin(ctx, dir, Options{Host: host, CheckApplied: true, CheckIdentity: true})
		if err != nil {
			t.Fatal(err)
		}
		defer op.Release()
		_ = os.WriteFile(filepath.Join(dir, "z.yaml"), []byte("z\n"), 0o644)
		cancel()
		res, err := op.CommitFiles(op.Context(), "add z", host, "z.yaml")
		if err != nil || res.PushErr != nil {
			t.Fatalf("CommitFiles after cancel = %+v, %v", res, err)
		}
		if len(host.recordedCommits()) != 1 {
			t.Fatalf("recorded = %v, want 1 commit on ordinary interrupt", host.recordedCommits())
		}
		runGit(t, other, "fetch", "--quiet")
		if got, want := runGit(t, other, "rev-parse", "origin/main"), runGit(t, dir, "rev-parse", "HEAD"); got != want {
			t.Fatalf("origin/main = %s, want %s", got, want)
		}
	})

	t.Run("Sync and CheckAppliedCommit work read-only without lock", func(t *testing.T) {
		dir, other, _ := initRepos(t)
		_ = os.WriteFile(filepath.Join(other, "remote.yaml"), []byte("r\n"), 0o644)
		runGit(t, other, "add", "-A")
		runGit(t, other, "commit", "--quiet", "-m", "remote change")
		runGit(t, other, "push", "--quiet")
		remoteHead := runGit(t, other, "rev-parse", "HEAD")

		host := &fakeHost{applied: remoteHead}
		if err := CheckAppliedCommit(t.Context(), dir, nil); err != nil {
			t.Fatalf("CheckAppliedCommit(nil reader) = %v, want nil", err)
		}
		if err := CheckAppliedCommit(t.Context(), dir, host); err == nil || !strings.Contains(err.Error(), "another machine changed the cluster") {
			t.Fatalf("CheckAppliedCommit before Sync = %v, want ancestor refusal", err)
		}
		if err := Sync(t.Context(), dir); err != nil {
			t.Fatalf("Sync = %v", err)
		}
		if err := CheckAppliedCommit(t.Context(), dir, host); err != nil {
			t.Fatalf("CheckAppliedCommit after Sync = %v", err)
		}
		if host.lastHeld() != nil {
			t.Fatal("Sync/CheckAppliedCommit took a lock")
		}
	})
}

func TestOplockEdgeCasesAndLockLossRecordGuard(t *testing.T) {
	t.Parallel()

	t.Run("CommitWith after lock loss skips RecordCommit and returns ErrLockLost while committing and pushing", func(t *testing.T) {
		dir, other, _ := initRepos(t)
		host := &fakeHost{}
		op, err := Begin(t.Context(), dir, Options{Host: host, CheckApplied: true, CheckIdentity: true})
		if err != nil {
			t.Fatal(err)
		}
		defer op.Release()
		_ = os.WriteFile(filepath.Join(dir, "lost.yaml"), []byte("x\n"), 0o644)
		_ = host.lastHeld().Close()
		<-op.Context().Done()

		res, err := op.CommitFiles(op.Context(), "change before drop", host, "lost.yaml")
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("CommitFiles after lock loss err = %v, want ErrLockLost", err)
		}
		if len(host.recordedCommits()) != 0 {
			t.Fatalf("RecordCommit called after lock loss: %v", host.recordedCommits())
		}
		if res.CommitID == "" || res.PushErr != nil {
			t.Fatalf("CommitResult = %+v, want local commit and push completed", res)
		}
		runGit(t, other, "fetch", "--quiet")
		if got, want := runGit(t, other, "rev-parse", "origin/main"), res.CommitID; got != want {
			t.Fatalf("origin/main = %s, want %s", got, want)
		}
	})

	t.Run("canceled context or lock loss before IsAncestor returns cause instead of another machine", func(t *testing.T) {
		dir, _, _ := initRepos(t)
		head := runGit(t, dir, "rev-parse", "HEAD")

		ctx, cancel := context.WithCancelCause(t.Context())
		wantCause := errors.New("interrupted")
		err := CheckAppliedCommit(ctx, dir, &cancelAfterReadHost{applied: head, after: func() { cancel(wantCause) }})
		if !errors.Is(err, wantCause) {
			t.Fatalf("CheckAppliedCommit canceled before IsAncestor = %v, want %v", err, wantCause)
		}

		host2 := &fakeHost{applied: head}
		_, err = Begin(t.Context(), dir, Options{
			Host: &dropLockAfterReadHost{fakeHost: host2},
			CheckApplied: true,
			CheckIdentity: true,
		})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Begin lock lost before IsAncestor = %v, want ErrLockLost", err)
		}
	})

	t.Run("already-canceled context returns bare cause across Sync, CheckAppliedCommit, and Begin", func(t *testing.T) {
		dir, _, _ := initRepos(t)
		want := errors.New("interrupted")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(want)

		if err := Sync(ctx, dir); !errors.Is(err, want) {
			t.Fatalf("Sync(canceled) = %v, want %v", err, want)
		}
		if err := CheckAppliedCommit(ctx, dir, &fakeHost{}); !errors.Is(err, want) {
			t.Fatalf("CheckAppliedCommit(canceled) = %v, want %v", err, want)
		}
		if _, err := Begin(ctx, dir, Options{Host: &fakeHost{}, CheckApplied: true}); !errors.Is(err, want) {
			t.Fatalf("Begin(canceled) = %v, want %v", err, want)
		}
	})

	t.Run("Begin with pre-closed lock and no remote or applied check fails with ErrLockLost", func(t *testing.T) {
		dir := t.TempDir()
		runGit(t, dir, "init", "--quiet", "--initial-branch=main")
		runGit(t, dir, "config", "user.name", "Test")
		runGit(t, dir, "config", "user.email", "test@example.com")
		_ = os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: c\n"), 0o644)
		runGit(t, dir, "add", "-A")
		runGit(t, dir, "commit", "--quiet", "-m", "init")

		host := &fakeHost{preClosed: true}
		_, err := Begin(t.Context(), dir, Options{Host: host, CheckApplied: false, CheckIdentity: false})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Begin(preClosed, no remote) = %v, want ErrLockLost", err)
		}
		if host.lastHeld() == nil || !host.lastHeld().isClosed() {
			t.Fatal("Begin(preClosed) did not close lock")
		}
	})

	t.Run("nil and zero-value safety", func(t *testing.T) {
		var nilLease *Lease
		nilLease.Release()
		if nilLease.Context() == nil {
			t.Fatal("nil Lease.Context() returned nil")
		}
		(&Lease{}).Release()
		if (&Lease{}).Context() == nil {
			t.Fatal("zero Lease.Context() returned nil")
		}

		var nilOp *Operation
		nilOp.Release()
		if nilOp.HasRemote() || nilOp.Context() == nil {
			t.Fatal("nil Operation invalid accessors")
		}
		if _, err := nilOp.Commit(t.Context(), "msg", nil); err == nil {
			t.Fatal("nil Operation.Commit succeeded")
		}
		if _, err := (&Operation{}).CommitFiles(t.Context(), "msg", nil, "a"); err == nil {
			t.Fatal("zero Operation.CommitFiles succeeded")
		}

		dir, _, _ := initRepos(t)
		op, err := Begin(nil, dir, Options{})
		if err != nil {
			t.Fatalf("Begin(nil ctx) = %v", err)
		}
		defer op.Release()
		if _, err := op.CommitWith(nil, nil, nil); err == nil {
			t.Fatal("CommitWith(nil fn) succeeded")
		}
		if err := Sync(nil, dir); err != nil {
			t.Fatalf("Sync(nil ctx) = %v", err)
		}
		if err := CheckAppliedCommit(nil, dir, nil); err != nil {
			t.Fatalf("CheckAppliedCommit(nil ctx) = %v", err)
		}
	})
}

type cancelAfterReadHost struct {
	applied string
	after   func()
}

func (h *cancelAfterReadHost) AppliedCommit(context.Context) (string, error) {
	if h.after != nil {
		h.after()
	}
	return h.applied, nil
}

type dropLockAfterReadHost struct {
	*fakeHost
}

func (h *dropLockAfterReadHost) AppliedCommit(ctx context.Context) (string, error) {
	applied, err := h.fakeHost.AppliedCommit(ctx)
	if err != nil {
		return "", err
	}
	if held := h.lastHeld(); held != nil {
		_ = held.Close()
	}
	<-ctx.Done()
	return applied, nil
}

func TestCheckIdentityToggle(t *testing.T) {
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")
	t.Setenv("GIT_CONFIG_SYSTEM", "/dev/null")
	t.Setenv("GIT_AUTHOR_NAME", "")
	t.Setenv("GIT_AUTHOR_EMAIL", "")
	t.Setenv("GIT_COMMITTER_NAME", "")
	t.Setenv("GIT_COMMITTER_EMAIL", "")
	t.Setenv("HOME", t.TempDir())

	dir := t.TempDir()
	runGit(t, dir, "init", "--quiet", "--initial-branch=main")
	_ = os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: c\n"), 0o644)
	runGit(t, dir, "add", "-A")
	runGit(t, dir, "commit", "--quiet", "-m", "init")

	if _, err := Begin(t.Context(), dir, Options{CheckIdentity: true}); err == nil {
		t.Fatal("Begin(CheckIdentity=true) succeeded without git identity")
	}
	op, err := Begin(t.Context(), dir, Options{CheckIdentity: false})
	if err != nil {
		t.Fatalf("Begin(CheckIdentity=false) failed without git identity: %v", err)
	}
	op.Release()
}

func TestAcquireConcurrencyStateMachineAndNoGoroutineLeaks(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	baseline := runtime.NumGoroutine()

	for i := range 200 {
		parent, parentCancel := context.WithCancelCause(t.Context())
		host := &fakeHost{preClosed: i%10 == 0}
		lease, err := Acquire(parent, host)
		if err != nil {
			parentCancel(nil)
			t.Fatalf("iter %d Acquire = %v", i, err)
		}
		var wg sync.WaitGroup
		actions := []func(){
			func() { lease.Release() },
			func() { lease.Release() },
			func() { _ = host.lastHeld().Close() },
			func() { parentCancel(errors.New("parent")) },
		}
		rng.Shuffle(len(actions), func(a, b int) { actions[a], actions[b] = actions[b], actions[a] })
		for _, fn := range actions {
			wg.Add(1)
			go func(f func()) {
				defer wg.Done()
				f()
			}(fn)
		}
		wg.Wait()
		if lease.Context().Err() == nil {
			t.Fatalf("iter %d: lease context still active after all actions", i)
		}
		if !host.lastHeld().isClosed() {
			t.Fatalf("iter %d: held lock not closed", i)
		}
		parentCancel(nil)
	}

	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseline+8 && time.Now().Before(deadline) {
		runtime.Gosched()
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseline+8 {
		t.Fatalf("goroutine leak: baseline=%d after=%d", baseline, got)
	}
}

func TestScriptsAndValidCommitPartitionsAndProperties(t *testing.T) {
	t.Parallel()
	if AppliedCommitFile != "/var/lib/moostack/applied-commit" || LockReady != "operation-lock-held" {
		t.Fatalf("constants drifted: %q %q", AppliedCommitFile, LockReady)
	}
	if !strings.Contains(LockScript, "exec 9>>/run/moostack/operation.lock\nflock -n 9 ") {
		t.Fatalf("unexpected LockScript:\n%s", LockScript)
	}
	scripts := map[string]string{"lock": LockScript, "applied": AppliedCommitScript}
	for _, sh := range []string{"sh", "bash", "dash"} {
		if _, err := exec.LookPath(sh); err != nil {
			continue
		}
		for name, script := range scripts {
			if out, err := exec.Command(sh, "-n", "-c", script).CombinedOutput(); err != nil {
				t.Errorf("%s: %s doesn't parse: %v\n%s", sh, name, err, out)
			}
		}
	}

	dir := t.TempDir()
	file := filepath.Join(dir, "applied-commit")
	script := strings.ReplaceAll(AppliedCommitScript, AppliedCommitFile, file)
	runScript := func() (string, error) {
		out, err := exec.Command("sh", "-c", script).CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	if got, err := runScript(); err != nil || got != "" {
		t.Fatalf("absent file: got=%q err=%v", got, err)
	}
	_ = os.WriteFile(file, nil, 0o644)
	if got, err := runScript(); err != nil || got != "empty" {
		t.Fatalf("empty file: got=%q err=%v", got, err)
	}
	_ = os.WriteFile(file, []byte("   \t \n\n"), 0o644)
	if got, err := runScript(); err != nil || got != "empty" {
		t.Fatalf("whitespace-only file: got=%q err=%v, want empty", got, err)
	}
	validHex := strings.Repeat("a", 40)
	_ = os.WriteFile(file, []byte(validHex+"\n"), 0o644)
	if got, err := runScript(); err != nil || got != validHex {
		t.Fatalf("valid file: got=%q err=%v", got, err)
	}
	_ = os.WriteFile(file, []byte("abc 123\n"), 0o644)
	if got, err := runScript(); err != nil || got != "abc 123" || ValidCommit(got) {
		t.Fatalf("space-containing invalid file: got=%q err=%v", got, err)
	}
	_ = os.Remove(file)
	_ = os.Symlink(filepath.Join(dir, "missing-target"), file)
	if _, err := runScript(); err == nil {
		t.Fatal("dangling symlink succeeded, want non-zero exit")
	}

	valid := []string{
		strings.Repeat("0", 40),
		"0123456789abcdef0123456789abcdef01234567",
		strings.Repeat("f", 64),
	}
	for _, s := range valid {
		if !ValidCommit(s) {
			t.Errorf("ValidCommit(%q) = false, want true", s)
		}
	}
	invalid := []string{
		"",
		"HEAD",
		"--help",
		"empty",
		strings.Repeat("a", 39),
		strings.Repeat("a", 41),
		strings.Repeat("a", 63),
		strings.Repeat("a", 65),
		strings.Repeat("A", 40),
		strings.Repeat("g", 40),
		strings.Repeat("a", 40) + "\n",
		" " + strings.Repeat("a", 40),
		strings.Repeat("a", 39) + "\x00",
		strings.Repeat("é", 40),
	}
	for _, s := range invalid {
		if ValidCommit(s) {
			t.Errorf("ValidCommit(%q) = true, want false", s)
		}
	}

	rng := rand.New(rand.NewPCG(7, 13))
	const hexChars = "0123456789abcdef"
	for range 200 {
		n := rng.IntN(80)
		var b strings.Builder
		allHex := true
		for range n {
			if rng.IntN(8) == 0 {
				ch := byte('g' + rng.IntN(20))
				b.WriteByte(ch)
				allHex = false
			} else {
				b.WriteByte(hexChars[rng.IntN(len(hexChars))])
			}
		}
		s := b.String()
		want := allHex && (n == 40 || n == 64)
		if got := ValidCommit(s); got != want {
			t.Fatalf("ValidCommit(%q) = %v, want %v", s, got, want)
		}
	}
}

func FuzzValidCommit(f *testing.F) {
	f.Add("")
	f.Add(strings.Repeat("a", 40))
	f.Add(strings.Repeat("0", 64))
	f.Add(strings.Repeat("A", 40))
	f.Add(strings.Repeat("a", 40) + "\n")
	f.Add("--help")
	f.Fuzz(func(t *testing.T, s string) {
		got := ValidCommit(s)
		want := len(s) == 40 || len(s) == 64
		for i := 0; want && i < len(s); i++ {
			c := s[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				want = false
			}
		}
		if got != want {
			t.Fatalf("ValidCommit(%q) = %v, want %v", s, got, want)
		}
	})
}

func TestOplockPackageIsProductFree(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	forbidden := []string{"k3s", "kubernetes", "traefik", "hetzner", "hcloud", "urfave", "zot"}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		raw, err := os.ReadFile(e.Name())
		if err != nil {
			t.Fatal(err)
		}
		lower := strings.ToLower(string(raw))
		for _, term := range forbidden {
			if strings.Contains(lower, term) {
				t.Errorf("%s mentions forbidden product/CLI term %q", e.Name(), term)
			}
		}
		f, err := parser.ParseFile(fset, e.Name(), raw, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(p, "github.com/moostackhq/moostack/") &&
				p != "github.com/moostackhq/moostack/internal/gitrepo" &&
				p != "github.com/moostackhq/moostack/internal/orchestrator" {
				t.Errorf("%s has disallowed internal import %q", e.Name(), p)
			}
		}
	}
}

func TestOplockFakeHostKeepsContract(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(t.Context())
	want := errors.New("canceled")
	cancel(want)

	h := &fakeHost{applied: strings.Repeat("a", 40)}
	if _, err := h.Lock(ctx); !errors.Is(err, want) {
		t.Fatalf("fakeHost.Lock(canceled) = %v, want %v", err, want)
	}
	if _, err := h.AppliedCommit(ctx); !errors.Is(err, want) {
		t.Fatalf("fakeHost.AppliedCommit(canceled) = %v, want %v", err, want)
	}
	if err := h.RecordCommit(ctx, strings.Repeat("a", 40)); !errors.Is(err, want) {
		t.Fatalf("fakeHost.RecordCommit(canceled) = %v, want %v", err, want)
	}
}
