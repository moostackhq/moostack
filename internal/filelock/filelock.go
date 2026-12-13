// Package filelock takes exclusive locks on files, across processes and
// within one, on every system that has file locks.
package filelock

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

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
