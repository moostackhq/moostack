package filelock_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/filelock"
)

func TestLockIsExclusive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock")
	var holders, most atomic.Int32
	done := make(chan error)
	for range 10 {
		go func() {
			unlock, err := filelock.Lock(path)
			if err != nil {
				done <- err
				return
			}
			n := holders.Add(1)
			for {
				m := most.Load()
				if n <= m || most.CompareAndSwap(m, n) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			holders.Add(-1)
			unlock()
			done <- nil
		}()
	}
	for range 10 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if most.Load() != 1 {
		t.Errorf("%d held the lock at once, want 1", most.Load())
	}
}

func TestLockCreatesTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock")

	unlock, err := filelock.Lock(path)

	if err != nil {
		t.Fatal(err)
	}
	unlock()
	unlock, err = filelock.Lock(path)
	if err != nil {
		t.Fatalf("relocking: %v", err)
	}
	unlock()
}

func TestLockModeSetsPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix file mode bits are not enforced on Windows")
	}
	path := filepath.Join(t.TempDir(), "private.lock")
	unlock, err := filelock.LockMode(path, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("mode = %04o, want 0600", got)
	}
}

func TestLockModeErrorPathUnlocksProcessMutex(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	path := filepath.Join(dir, "private.lock")
	if _, err := filelock.LockMode(path, 0o600); err == nil {
		t.Fatal("LockMode succeeded with missing parent directory")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	unlock, err := filelock.LockMode(path, 0o600)
	if err != nil {
		t.Fatalf("LockMode after creating parent dir: %v", err)
	}
	unlock()
}

func TestLockModeMultiProcessExclusionAndCrashRecovery(t *testing.T) {
	if os.Getenv("FILELOCK_HELPER") == "1" {
		lockPath := os.Getenv("FILELOCK_PATH")
		readyPath := os.Getenv("FILELOCK_READY")
		releasePath := os.Getenv("FILELOCK_RELEASE")
		unlock, err := filelock.LockMode(lockPath, 0o600)
		if err != nil {
			os.Exit(2)
		}
		if err := os.WriteFile(readyPath, []byte("locked"), 0o600); err != nil {
			os.Exit(3)
		}
		for {
			if _, err := os.Stat(releasePath); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		unlock()
		os.Exit(0)
	}

	dir := t.TempDir()
	lockPath := filepath.Join(dir, "shared.lock")
	ready1 := filepath.Join(dir, "ready1")
	release1 := filepath.Join(dir, "release1")

	startHelper := func(ready, release string) *exec.Cmd {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestLockModeMultiProcessExclusionAndCrashRecovery$")
		cmd.Env = append(os.Environ(),
			"FILELOCK_HELPER=1",
			"FILELOCK_PATH="+lockPath,
			"FILELOCK_READY="+ready,
			"FILELOCK_RELEASE="+release,
		)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	waitFile := func(path string, timeout time.Duration) bool {
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(path); err == nil {
				return true
			}
			time.Sleep(10 * time.Millisecond)
		}
		return false
	}

	// Process 1 acquires the lock.
	p1 := startHelper(ready1, release1)
	defer func() {
		_ = p1.Process.Kill()
		_ = p1.Wait()
	}()
	if !waitFile(ready1, 5*time.Second) {
		t.Fatal("process 1 did not acquire lock in time")
	}

	// Process 2 must block while process 1 holds the lock.
	ready2 := filepath.Join(dir, "ready2")
	release2 := filepath.Join(dir, "release2")
	p2 := startHelper(ready2, release2)
	defer func() {
		_ = p2.Process.Kill()
		_ = p2.Wait()
	}()
	if waitFile(ready2, 250*time.Millisecond) {
		t.Fatal("process 2 acquired lock while process 1 still held it")
	}

	// Crash process 1 with SIGKILL; OS must release the lock so process 2 acquires it.
	if err := p1.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = p1.Wait()
	if !waitFile(ready2, 5*time.Second) {
		t.Fatal("process 2 did not acquire lock after process 1 was SIGKILLed")
	}
	if err := os.WriteFile(release2, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p2.Wait(); err != nil {
		t.Fatalf("process 2 exit: %v", err)
	}
}

func TestLockModeContextCancellationAndSymlinkRefusal(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "ctx.lock")

	unlock, err := filelock.LockModeContext(t.Context(), lockPath, 0o600)
	if err != nil {
		t.Fatalf("LockModeContext: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if _, err := filelock.LockModeContext(ctx, lockPath, 0o600); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("contended LockModeContext = %v, want DeadlineExceeded", err)
	}
	unlock()

	outside := filepath.Join(t.TempDir(), "outside.lock")
	symPath := filepath.Join(dir, "sym.lock")
	if err := os.Symlink(outside, symPath); err != nil {
		t.Fatal(err)
	}
	if _, err := filelock.LockModeContext(t.Context(), symPath, 0o600); err == nil {
		t.Fatal("LockModeContext followed symlink")
	}
	if _, err := os.Stat(outside); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("symlink target was created: %v", err)
	}
}
