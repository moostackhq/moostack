//go:build unix

package secretstore_test

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func TestLoadKeyFileWorksOnUnixFIFOForSSHKey(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "id_ed25519")
	writeKey(t, keyPath, newEd25519(t), "fifo@test")
	rawKey, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	r, err := secretstore.ReadRecipient(keyPath + ".pub")
	if err != nil {
		t.Fatal(err)
	}
	store := storeFor(t, r)

	fifoPath := filepath.Join(dir, "key.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatal(err)
	}
	go func() {
		f, err := os.OpenFile(fifoPath, os.O_WRONLY, 0)
		if err != nil {
			return
		}
		_, _ = f.Write(rawKey)
		f.Close()
	}()

	s, err := secretstore.Unlock(store, secretstore.KeyOptions{KeyFile: fifoPath, KeyFileSet: true})
	if err != nil {
		t.Fatalf("Unlock SSH key from FIFO failed: %v", err)
	}
	if got := value(t, s, "a"); got != "1" {
		t.Errorf("a = %q, want 1", got)
	}
}
