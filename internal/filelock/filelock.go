// Package filelock takes exclusive locks on files, across processes and
// within one, on every system that has file locks.
package filelock

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var errLockBusy = errors.New("lock busy")

// processLocks serialise locks within this process. There is one per
// lock file this process has used.
var processLocks sync.Map

// Lock takes an exclusive lock on the file at path with mode 0666, creating it
// if it doesn't exist, and returns the function that releases it.
func Lock(path string) (unlock func(), err error) {
	return LockMode(path, 0o666)
}

// LockMode takes an exclusive lock on the file at path, creating it with perm
// if it doesn't exist, and returns the function that releases it. It waits
// while another holder has the lock, in this process or another. The system
// releases the lock if the process dies.
func LockMode(path string, perm os.FileMode) (unlock func(), err error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	mu, _ := processLocks.LoadOrStore(abs, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
	f, err := os.OpenFile(abs, os.O_RDWR|os.O_CREATE, perm)
	if err == nil {
		if err = lockExclusive(f); err != nil {
			f.Close()
		}
	}
	if err != nil {
		mu.(*sync.Mutex).Unlock()
		return nil, fmt.Errorf("locking %s: %w", path, err)
	}
	return func() {
		f.Close()
		mu.(*sync.Mutex).Unlock()
	}, nil
}

func LockModeContext(ctx context.Context, path string, perm os.FileMode) (unlock func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, context.Cause(ctx)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	muAny, _ := processLocks.LoadOrStore(abs, &sync.Mutex{})
	mu := muAny.(*sync.Mutex)
	for !mu.TryLock() {
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-time.After(10 * time.Millisecond):
		}
	}
	f, err := openLockNoSymlink(abs, perm)
	if err != nil {
		mu.Unlock()
		return nil, fmt.Errorf("locking %s: %w", path, err)
	}
	for {
		err = tryLockExclusive(f)
		if err == nil {
			return func() {
				f.Close()
				mu.Unlock()
			}, nil
		}
		if !errors.Is(err, errLockBusy) {
			f.Close()
			mu.Unlock()
			return nil, fmt.Errorf("locking %s: %w", path, err)
		}
		select {
		case <-ctx.Done():
			f.Close()
			mu.Unlock()
			return nil, context.Cause(ctx)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func openLockNoSymlink(abs string, perm os.FileMode) (*os.File, error) {
	dir := filepath.Dir(abs)
	base := filepath.Base(abs)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if li, err := root.Lstat(base); err == nil {
		if li.Mode()&fs.ModeSymlink != 0 {
			return nil, fmt.Errorf("%s is a symbolic link", abs)
		}
		if !li.Mode().IsRegular() {
			return nil, fmt.Errorf("%s is not a regular file", abs)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	return root.OpenFile(base, os.O_RDWR|os.O_CREATE, perm)
}
