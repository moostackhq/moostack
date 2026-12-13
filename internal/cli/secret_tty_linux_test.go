package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSecretGetAppendsSingleNewlineOnTTYOnly(t *testing.T) {
	home := t.TempDir()
	wd := t.TempDir()
	keyPath := sshKey(t, t.TempDir())
	store := "secrets.enc.yaml"

	if _, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "init", store); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlIO(t, home, wd, strings.NewReader("no-newline"), nil, "--key", keyPath, "secret", "set", store, "PLAIN", "--raw"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlIO(t, home, wd, strings.NewReader("has-newline\n"), nil, "--key", keyPath, "secret", "set", store, "WITH_NL", "--raw"); err != nil {
		t.Fatal(err)
	}

	runTTY := func(name string) string {
		t.Helper()
		return onTerminal(t, func(tty *os.File, _ func() string) {
			var errOut bytes.Buffer
			env := Env{
				Home:      home,
				ConfigDir: filepath.Join(home, ".config"),
				CacheDir:  filepath.Join(home, ".cache"),
				Dir:       wd,
				Stdin:     strings.NewReader(""),
				Stdout:    tty,
				Stderr:    &errOut,
				Exit:      func(int) {},
			}
			if err := New(env).Run(t.Context(), []string{"mooctl", "--key", keyPath, "secret", "get", store, name}); err != nil {
				t.Fatalf("get %s: %v", name, err)
			}
			if errOut.Len() != 0 {
				t.Errorf("get %s wrote to stderr: %q", name, errOut.String())
			}
		})
	}

	if got := strings.ReplaceAll(runTTY("PLAIN"), "\r\n", "\n"); got != "no-newline\n" {
		t.Errorf("TTY get PLAIN = %q, want %q", got, "no-newline\n")
	}
	if got := strings.ReplaceAll(runTTY("WITH_NL"), "\r\n", "\n"); got != "has-newline\n" {
		t.Errorf("TTY get WITH_NL = %q, want %q", got, "has-newline\n")
	}
}
