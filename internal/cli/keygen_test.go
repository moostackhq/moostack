package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"filippo.io/age"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func runMooctlSplit(t *testing.T, home, wd string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := Env{
		Home:      home,
		ConfigDir: filepath.Join(home, ".config"),
		CacheDir:  filepath.Join(home, ".cache"),
		Dir:       wd,
		LocalUser: "op",
		Stdout:    &out,
		Stderr:    &errOut,
		Root:      filepath.Join(home, "clusters"),
	}
	err = New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
	return out.String(), errOut.String(), err
}

func TestSecretKeygenModesAndRefusals(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir()

	// Default prints full age-keygen block to stdout and writes nothing.
	stdout, stderr, err := runMooctlSplit(t, home, wd, "secret", "keygen", "--comment", "ci-prod")
	if err != nil {
		t.Fatalf("keygen default: %v\nstderr=%s", err, stderr)
	}
	if stderr != "" {
		t.Errorf("unexpected stderr: %q", stderr)
	}
	if !strings.Contains(stdout, "# created: ") || !strings.Contains(stdout, "# public key: age1") || !strings.Contains(stdout, " ci-prod\n") || !strings.Contains(stdout, "AGE-SECRET-KEY-1") {
		t.Fatalf("unexpected keygen stdout:\n%s", stdout)
	}
	if _, err := age.ParseIdentities(strings.NewReader(stdout)); err != nil {
		t.Fatalf("age.ParseIdentities on keygen stdout: %v", err)
	}

	// --save appends to keys.txt (0700/0600) and prints only public key line.
	stdout, stderr, err = runMooctlSplit(t, home, wd, "secret", "keygen", "--save", "--comment", "laptop")
	if err != nil {
		t.Fatalf("keygen --save: %v\nstderr=%s", err, stderr)
	}
	if !strings.HasPrefix(stdout, "age1") || !strings.HasSuffix(stdout, " laptop\n") || strings.Contains(stdout, "AGE-SECRET-KEY-1") {
		t.Fatalf("keygen --save stdout = %q", stdout)
	}
	keysPath := filepath.Join(home, ".config", "moostack", "keys.txt")
	if _, err := os.Stat(keysPath); err != nil {
		t.Fatalf("keys.txt not created: %v", err)
	}

	// -o writes 0600 atomically (O_CREATE|O_EXCL) and prints only public key line.
	outPath := filepath.Join(wd, "ci.key")
	stdout, _, err = runMooctlSplit(t, home, wd, "secret", "keygen", "-o", "ci.key", "--comment", "ci")
	if err != nil {
		t.Fatalf("keygen -o: %v", err)
	}
	if !strings.HasPrefix(stdout, "age1") || !strings.HasSuffix(stdout, " ci\n") || strings.Contains(stdout, "AGE-SECRET-KEY-1") {
		t.Fatalf("keygen -o stdout = %q", stdout)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "-o", outPath); err == nil {
		t.Error("keygen -o overwrote existing file")
	}

	// Refusals: --save + -o, -c, -C, extra positional arg.
	for _, bad := range [][]string{
		{"secret", "keygen", "--save", "-o", "other.key"},
		{"-c", "prod", "secret", "keygen"},
		{"-C", wd, "secret", "keygen"},
		{"secret", "keygen", "extra"},
	} {
		if _, _, err := runMooctlSplit(t, home, wd, bad...); err == nil {
			t.Errorf("expected error for %v", bad)
		}
	}

	// Ambient MOOCTL_DIR does not break keygen.
	t.Setenv("MOOCTL_DIR", wd)
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "keygen"); err != nil {
		t.Errorf("keygen with ambient MOOCTL_DIR failed: %v", err)
	}

	// Permissive keys.txt is refused on --save.
	if runtime.GOOS != "windows" {
		if err := os.Chmod(keysPath, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "--save"); err == nil || !strings.Contains(err.Error(), "chmod 600") {
			t.Errorf("keygen --save on 0644 keys.txt err = %v", err)
		}
	}
}

func TestCLIKeySelectionPrecedenceConflictAndEnvVars(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir()
	keyPath := filepath.Join(wd, "age.key")
	pubLine, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "-o", keyPath, "--comment", "ci")
	if err != nil {
		t.Fatal(err)
	}
	_ = pubLine
	keyContent, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}

	// Init cluster and a cluster secret store with --key pointing to native age key.
	if out, err := mooctl(t, home, wd, "cluster", "init", "prod"); err != nil {
		t.Fatalf("cluster init: %v\n%s", err, out)
	}
	if out, err := mooctl(t, home, wd, "--key", keyPath, "secret", "init", "cluster"); err != nil {
		t.Fatalf("secret init cluster with age --key: %v\n%s", err, out)
	}

	// Removed --ssh-key flag fails cleanly.
	if _, _, err := runMooctlSplit(t, home, wd, "--ssh-key", keyPath, "secret", "view", "cluster"); err == nil {
		t.Error("--ssh-key should be removed")
	}

	// MOOCTL_KEY unlocks the store without --key.
	t.Setenv("MOOCTL_KEY", string(keyContent))
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "view", "cluster"); err != nil {
		t.Fatalf("MOOCTL_KEY view failed: %v", err)
	}

	// MOOCTL_KEY + MOOCTL_KEY_FILE conflict without --key.
	t.Setenv("MOOCTL_KEY_FILE", keyPath)
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "view", "cluster"); err == nil || !strings.Contains(err.Error(), "MOOCTL_KEY_FILE") {
		t.Errorf("expected conflict error, got %v", err)
	}

	// Explicit --key overrides both MOOCTL_KEY_FILE and MOOCTL_KEY.
	if _, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "view", "cluster"); err != nil {
		t.Fatalf("--key override failed: %v", err)
	}

	// Empty --key / MOOCTL_KEY_FILE / MOOCTL_KEY fail closed with no fallback.
	if _, _, err := runMooctlSplit(t, home, wd, "--key", " ", "secret", "view", "cluster"); err == nil {
		t.Error("empty --key succeeded")
	}
	t.Setenv("MOOCTL_KEY", "")
	os.Unsetenv("MOOCTL_KEY_FILE")
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "view", "cluster"); err == nil {
		t.Error("empty MOOCTL_KEY succeeded")
	}
	os.Unsetenv("MOOCTL_KEY")
	t.Setenv("MOOCTL_KEY_FILE", "  ")
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "view", "cluster"); err == nil {
		t.Error("empty MOOCTL_KEY_FILE succeeded")
	}

	// Ensure secretstore.LossWarning says "keys" (not "SSH keys").
	if strings.Contains(secretstore.LossWarning, "SSH keys") {
		t.Errorf("LossWarning still says SSH keys: %q", secretstore.LossWarning)
	}
}
