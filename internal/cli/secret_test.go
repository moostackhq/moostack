package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/ssh"
)

func editorWriting(t *testing.T, text string) {
	t.Helper()
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "text"), []byte(text), 0o600)
	script := filepath.Join(dir, "editor")
	os.WriteFile(script, []byte("#!/bin/sh\nfor f; do :; done\ncat '"+filepath.Join(dir, "text")+"' > \"$f\"\n"), 0o700)
	t.Setenv("VISUAL", "")
	t.Setenv("EDITOR", script)
}

func TestSecretCommandsCommitAndPushTheirChanges(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "default", "prod")
	remote := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	if out, err := mooctl(t, home, home, "cluster", "remote", remote); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	secret := func(args ...string) string {
		t.Helper()
		out, err := mooctl(t, home, home, append([]string{"--key", key, "secret"}, args...)...)
		if err != nil {
			t.Fatalf("secret %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return out
	}
	pushed := func(msg string) {
		t.Helper()
		if got := git(t, dir, "log", "-1", "--format=%s"); got != msg {
			t.Errorf("last commit %q, want %q", got, msg)
		}
		if local, remote := git(t, dir, "rev-parse", "HEAD"), git(t, remote, "rev-parse", "main"); local != remote {
			t.Errorf("%q isn't pushed", msg)
		}
		if status := git(t, dir, "status", "--porcelain"); status != "" {
			t.Errorf("uncommitted after %q: %s", msg, status)
		}
	}

	target := "cluster:shop/prod/api"
	out := secret("init", target)
	pushed("secret init")
	if !strings.Contains(out, "Committed and pushed to prod.") {
		t.Errorf("init output missing push confirmation:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(dir, "secrets", "shop", "prod", "api.enc.yaml")); err != nil {
		t.Fatalf("cluster app store missing: %v", err)
	}

	editorWriting(t, "db:\n  value: hunter2\nsession:\n  generate: {type: hex}\n")
	out = secret("edit", target)
	pushed("secret edit")
	if !strings.Contains(out, "Saved cluster prod: secrets/shop/prod/api.enc.yaml") || !strings.Contains(out, "Committed and pushed to prod.") {
		t.Errorf("edit output:\n%s", out)
	}
	if out := secret("view", target); !strings.Contains(out, "hunter2") {
		t.Errorf("view:\n%s", out)
	}
	head := git(t, dir, "rev-parse", "HEAD")
	secret("view", target)
	if git(t, dir, "rev-parse", "HEAD") != head {
		t.Error("view committed")
	}

	secret("rotate", target, "session")
	pushed("secret rotate")

	other := t.TempDir()
	teammate := sshKey(t, other)
	secret("recipients", "add", target, teammate+".pub")
	pushed("secret recipients add")
	data, _ := os.ReadFile(teammate + ".pub")
	pub, _, _, _, err := ssh.ParseAuthorizedKey(data)
	if err != nil {
		t.Fatal(err)
	}
	out = secret("recipients", "rm", target, ssh.FingerprintSHA256(pub))
	pushed("secret recipients rm")
	if strings.Contains(out, "Run mooctl secret rotate") {
		t.Errorf("rm gives a tip:\n%s", out)
	}
}

func TestSecretEditStartsFromTheRemote(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "--key", key, "secret", "init", "cluster"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "default", "prod")
	remote := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	if out, err := mooctl(t, home, home, "cluster", "remote", remote); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	elsewhere := filepath.Join(t.TempDir(), "prod")
	git(t, home, "clone", "--quiet", remote, elsewhere)
	os.WriteFile(filepath.Join(elsewhere, "note"), []byte("x\n"), 0o644)
	git(t, elsewhere, "add", "note")
	git(t, elsewhere, "commit", "--quiet", "-m", "elsewhere")
	git(t, elsewhere, "push", "--quiet")

	editorWriting(t, "db:\n  value: x\n")
	if out, err := mooctl(t, home, home, "--key", key, "secret", "edit", "cluster"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(dir, "note")); err != nil {
		t.Error("edit didn't bring the directory up to its remote first")
	}
	if git(t, dir, "rev-parse", "HEAD") != git(t, remote, "rev-parse", "main") {
		t.Error("the edit isn't pushed")
	}
}

func TestASecretCommandChecksGitsIdentityFirst(t *testing.T) {
	home := newHome(t)
	gitconfig := filepath.Join(home, ".gitconfig")
	if err := os.WriteFile(gitconfig, []byte("[user]\n\tname = Op\n\temail = op@example.com\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_GLOBAL", gitconfig)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "--key", key, "secret", "init", "cluster"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "default", "prod")
	git(t, home, "config", "--global", "--unset", "user.name")
	editorWriting(t, "db:\n  value: hunter2\n")
	out, err := mooctl(t, home, home, "--key", key, "secret", "edit", "cluster")
	if err == nil {
		t.Fatalf("committed without an identity:\n%s", out)
	}
	if st := git(t, dir, "status", "--porcelain"); st != "" {
		t.Errorf("refused (%v) after the store changed: %s", err, st)
	}
	git(t, home, "config", "--global", "user.name", "Op")
	out, _ = mooctl(t, home, home, "--key", key, "secret", "edit", "cluster")
	if st := git(t, dir, "status", "--porcelain"); st != "" {
		t.Errorf("the rerun left the change uncommitted (%s): %s", strings.TrimSpace(out), st)
	}
}

func TestSecretViewWorksWithoutTheRemote(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "--key", key, "secret", "init", "cluster"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	remote := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	if out, err := mooctl(t, home, home, "cluster", "remote", remote); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	editorWriting(t, "db:\n  value: hunter2\n")
	if out, err := mooctl(t, home, home, "--key", key, "secret", "edit", "cluster"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	os.RemoveAll(remote)
	out, err := mooctl(t, home, home, "--key", key, "secret", "view", "cluster")
	if err != nil || !strings.Contains(out, "hunter2") {
		t.Errorf("view with the remote unreachable: %v\n%s", err, out)
	}
}

func TestCLISecretAndClusterCommandsRefuseBadYAMLBeforeActing(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "--key", key, "secret", "init", "cluster"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "default", "prod")
	secretsPath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
	validSecrets, err := os.ReadFile(secretsPath)
	if err != nil {
		t.Fatal(err)
	}

	headBefore := git(t, dir, "rev-parse", "HEAD")
	editorWriting(t, "foo:\n  ? [a]: x\n  <<: {}\n")
	if _, err := mooctl(t, home, home, "--key", key, "secret", "edit", "cluster"); err == nil {
		t.Error("secret edit accepted unhashable nested key beside merge key")
	}
	if head := git(t, dir, "rev-parse", "HEAD"); head != headBefore {
		t.Errorf("HEAD moved from %s to %s after refused edit", headBefore, head)
	}

	marker := filepath.Join(t.TempDir(), "editor-ran")
	editorScript := filepath.Join(t.TempDir(), "editor")
	os.WriteFile(editorScript, []byte("#!/bin/sh\ntouch '"+marker+"'\n"), 0o700)
	t.Setenv("VISUAL", "")
	t.Setenv("EDITOR", editorScript)

	for name, content := range map[string]string{
		"unhashable": "? [a]: x\n<<: {}\n",
		"multi-doc":  string(validSecrets) + "\n---\nversion: 1\n",
		"empty":      "",
	} {
		t.Run("secrets/"+name, func(t *testing.T) {
			if err := os.WriteFile(secretsPath, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, args := range [][]string{
				{"secret", "view", "cluster"},
				{"secret", "edit", "cluster"},
				{"secret", "rotate", "cluster"},
				{"secret", "recipients", "ls", "cluster"},
			} {
				if _, err := mooctl(t, home, home, append([]string{"--key", key}, args...)...); err == nil {
					t.Errorf("%v accepted %s store", args, name)
				}
			}
			if _, err := os.Stat(marker); err == nil {
				t.Errorf("$EDITOR ran despite invalid %s store", name)
			}
		})
	}

	if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("? [a]: x\n<<: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"cluster", "storage"},
		{"secret", "view", "cluster"},
	} {
		if _, err := mooctl(t, home, home, append([]string{"--key", key}, args...)...); err == nil {
			t.Errorf("%v accepted unhashable cluster.yaml", args)
		}
	}
}

func TestSecretStoreErrorHintsNameStore(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := mooctl(t, home, home, "--key", key, "secret", "view", "cluster"); err == nil || !strings.Contains(err.Error(), "mooctl -c prod secret init cluster") {
		t.Errorf("secret view without store: %v, want hint naming prod init cluster", err)
	}
	if out, err := mooctl(t, home, home, "--key", key, "secret", "init", "cluster"); err != nil {
		t.Fatalf("secret init: %v\n%s", err, out)
	}
	editorWriting(t, "BROKEN:\n  value: hello\n")
	if out, err := mooctl(t, home, home, "--key", key, "secret", "edit", "cluster"); err != nil {
		t.Fatalf("secret edit: %v\n%s", err, out)
	}
	secretsPath := filepath.Join(home, "clusters", "default", "prod", "secrets", "cluster.enc.yaml")
	raw, err := os.ReadFile(secretsPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupted := strings.Replace(string(raw), "value: ", "value: broken", 1)
	if corrupted == string(raw) {
		t.Fatalf("did not find secret value field in:\n%s", raw)
	}
	if err := os.WriteFile(secretsPath, []byte(corrupted), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mooctl(t, home, home, "--key", key, "secret", "view", "cluster"); err == nil || !strings.Contains(err.Error(), "mooctl -c prod secret edit cluster") {
		t.Errorf("secret view of unreadable store: %v, want hint naming prod edit cluster", err)
	}
}
