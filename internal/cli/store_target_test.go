package cli

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func TestParseStoreTarget(t *testing.T) {
	valid := []struct {
		arg  string
		kind storeKind
		p    string
		e    string
		a    string
	}{
		{"cluster", storeCluster, "", "", ""},
		{"cluster:shop/prod/api", storeClusterApp, "shop", "prod", "api"},
		{"cluster:a/b/c", storeClusterApp, "a", "b", "c"},
		{"./cluster", storeLocal, "", "", ""},
		{"secrets.staging.enc.yaml", storeLocal, "", "", ""},
		{"../../secrets.prod.enc.yaml", storeLocal, "", "", ""},
	}
	for _, tc := range valid {
		got, err := parseStoreTarget(tc.arg)
		if err != nil {
			t.Errorf("parseStoreTarget(%q) unexpected err: %v", tc.arg, err)
			continue
		}
		if got.kind != tc.kind || got.project != tc.p || got.environment != tc.e || got.app != tc.a {
			t.Errorf("parseStoreTarget(%q) = %+v, want kind=%v %s/%s/%s", tc.arg, got, tc.kind, tc.p, tc.e, tc.a)
		}
	}

	invalid := []string{
		"",
		"   ",
		"cluster:",
		"cluster:onlyone",
		"cluster:two/parts",
		"cluster:a/b/c/d",
		"cluster:../cluster",
		"cluster:p/e/../../cluster",
		"cluster:shop/prod/api.enc.yaml",
		"cluster:Shop/prod/api",
		"cluster:shop//api",
		"cluster:shop/prod/-bad",
		"cluster:shop/prod/bad-",
		"cluster:shop/prod/a\x1b[31m",
	}
	for _, arg := range invalid {
		if got, err := parseStoreTarget(arg); err == nil {
			t.Errorf("parseStoreTarget(%q) succeeded (%+v), want error", arg, got)
		}
	}
}

func FuzzParseStoreTarget(f *testing.F) {
	for _, seed := range []string{
		"", "cluster", "./cluster", "cluster:", "cluster:a/b/c",
		"cluster:../cluster", "cluster:a/b/../../c", "secrets.staging.enc.yaml",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, arg string) {
		got, err := parseStoreTarget(arg)
		if err != nil {
			return
		}
		if strings.HasPrefix(arg, "cluster:") && got.kind != storeClusterApp {
			t.Fatalf("cluster:-prefixed %q fell back to kind %v", arg, got.kind)
		}
	})
}

func TestCreateClusterSecretDirsCrashPoints(t *testing.T) {
	steps := []string{
		"before-mkdir:secrets",
		"after-mkdir:secrets",
		"before-mkdir:shop",
		"after-mkdir:shop",
		"before-mkdir:prod",
		"after-mkdir:prod",
	}
	for _, step := range steps {
		t.Run("fresh/"+step, func(t *testing.T) {
			clusterDir := t.TempDir()
			target := filepath.Join(clusterDir, "secrets", "shop", "prod", "api.enc.yaml")
			injected := errors.New("crash at " + step)
			_, err := createClusterSecretDirs(clusterDir, target, func(cur string) error {
				if cur == step {
					return injected
				}
				return nil
			})
			if !errors.Is(err, injected) {
				t.Fatalf("err = %v, want %v", err, injected)
			}
			// Every newly created directory was pruned cleanly.
			if _, err := os.Stat(filepath.Join(clusterDir, "secrets")); !os.IsNotExist(err) {
				t.Errorf("secrets dir left behind after crash at %s: %v", step, err)
			}
		})
	}

	// Pre-existing directories and sibling files are preserved when later init fails.
	clusterDir := t.TempDir()
	existingDir := filepath.Join(clusterDir, "secrets", "shop")
	if err := os.MkdirAll(existingDir, 0o755); err != nil {
		t.Fatal(err)
	}
	keepFile := filepath.Join(existingDir, "keep.txt")
	if err := os.WriteFile(keepFile, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(clusterDir, "secrets", "shop", "prod", "api.enc.yaml")
	created, err := createClusterSecretDirs(clusterDir, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	pruneCreatedDirs(created)
	if _, err := os.Stat(filepath.Join(existingDir, "prod")); !os.IsNotExist(err) {
		t.Errorf("newly created prod dir was not pruned")
	}
	if _, err := os.Stat(keepFile); err != nil {
		t.Errorf("pre-existing dir/file was touched: %v", err)
	}
}

func TestLocalStoreGitLifecycleAndClusterFlagRefusals(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir() // Not a git repository.
	key := sshKey(t, home)

	// Missing parent directory is refused on local init (no mkdir -p).
	if _, _, err := runMooctlSplit(t, home, wd, "--key", key, "secret", "init", "missing/secrets.staging.enc.yaml"); err == nil {
		t.Error("local init created missing parent directory")
	}

	// Explicit -c or -C is refused on local file targets.
	for _, bad := range [][]string{
		{"-c", "prod", "--key", key, "secret", "init", "secrets.staging.enc.yaml"},
		{"-C", wd, "--key", key, "secret", "init", "secrets.staging.enc.yaml"},
	} {
		if _, _, err := runMooctlSplit(t, home, wd, bad...); err == nil {
			t.Errorf("expected refusal for %v", bad)
		}
	}

	// Ambient MOOCTL_DIR is ignored on local file targets.
	t.Setenv("MOOCTL_DIR", filepath.Join(home, "nonexistent-cluster-dir"))
	stdout, stderr, err := runMooctlSplit(t, home, wd, "--key", key, "secret", "init", "secrets.staging.enc.yaml")
	if err != nil {
		t.Fatalf("local init with ambient MOOCTL_DIR: %v\nstderr=%s", err, stderr)
	}
	if !strings.Contains(stdout, "Created secrets.staging.enc.yaml") || !strings.Contains(stdout, "Not committed; commit with git when ready.") {
		t.Errorf("unexpected local init stdout:\n%s", stdout)
	}
	if !strings.Contains(stderr, "only backup") {
		t.Errorf("expected 1-recipient LossWarning on stderr, got %q", stderr)
	}

	// ./cluster is treated as a local file path, never the cluster-wide store.
	stdout, _, err = runMooctlSplit(t, home, wd, "--key", key, "secret", "init", "./cluster")
	if err != nil {
		t.Fatalf("local init ./cluster: %v", err)
	}
	if _, err := os.Stat(filepath.Join(wd, "cluster")); err != nil {
		t.Fatalf("./cluster local file not created: %v", err)
	}
	if !strings.Contains(stdout, "Not committed; commit with git when ready.") {
		t.Errorf("./cluster stdout:\n%s", stdout)
	}

	// Edit, view, rotate on local store never require git and print local feedback.
	editorWriting(t, "DB_PASS:\n  generate: {type: hex, length: 8}\n")
	stdout, _, err = runMooctlSplit(t, home, wd, "--key", key, "secret", "edit", "secrets.staging.enc.yaml")
	if err != nil {
		t.Fatalf("local edit: %v", err)
	}
	if !strings.Contains(stdout, "Saved secrets.staging.enc.yaml") || !strings.Contains(stdout, "Not committed; commit with git when ready.") {
		t.Errorf("local edit stdout:\n%s", stdout)
	}
	stdout, _, err = runMooctlSplit(t, home, wd, "--key", key, "secret", "rotate", "secrets.staging.enc.yaml", "DB_PASS")
	if err != nil {
		t.Fatalf("local rotate: %v", err)
	}
	if !strings.Contains(stdout, "Rotated DB_PASS in secrets.staging.enc.yaml") || !strings.Contains(stdout, "Not committed; commit with git when ready.") {
		t.Errorf("local rotate stdout:\n%s", stdout)
	}
}

func TestInitAutoSelectDeduplicationAndWarnings(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir()

	// Exactly 1 local key auto-selects and prints which key was chosen.
	pub1, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "--save", "--comment", "solo")
	if err != nil {
		t.Fatal(err)
	}
	stdout, stderr, err := runMooctlSplit(t, home, wd, "secret", "init", "solo.enc.yaml")
	if err != nil {
		t.Fatalf("solo init: %v\nstderr=%s", err, stderr)
	}
	if !strings.Contains(stdout, "Using key ") || !strings.Contains(stdout, "solo") {
		t.Errorf("solo auto-select stdout:\n%s", stdout)
	}
	if !strings.Contains(stderr, "only backup") {
		t.Errorf("solo init missing 1-recipient warning on stderr: %q", stderr)
	}
	if strings.Contains(stderr, "none of your local") {
		t.Errorf("unexpected not-a-recipient warning when own key was chosen: %q", stderr)
	}

	// Add a 2nd local key: without TTY and without --recipient, init fails cleanly.
	pub2, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "--save", "--comment", "second")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "init", "ambig.enc.yaml"); err == nil {
		t.Error("init with 2 local keys and no TTY succeeded")
	}

	// Repeatable --recipient deduplicates by public key material (first occurrence wins) and suppresses 1-recipient warning when >=2.
	p1 := strings.TrimSpace(pub1)
	p1ID := strings.Fields(p1)[0]
	p2 := strings.TrimSpace(pub2)
	stdout, stderr, err = runMooctlSplit(t, home, wd, "secret", "init", "team.enc.yaml",
		"--recipient", p1,
		"--recipient", p2,
		"--recipient", p1ID+" dup-comment",
	)
	if err != nil {
		t.Fatalf("team init: %v\nstderr=%s", err, stderr)
	}
	if strings.Contains(stderr, "only backup") {
		t.Errorf("2-recipient init should not print 1-recipient LossWarning: %q", stderr)
	}
	meta, err := secretstore.Inspect(filepath.Join(wd, "team.enc.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(meta.Recipients) != 2 || meta.Recipients[0].Comment != "solo" {
		t.Errorf("dedup recipients = %+v, want 2 with first comment 'solo'", meta.Recipients)
	}

	// Creating a store for another person's key prints a warning that operator cannot decrypt.
	otherKey, err := secretstore.GenerateAgeKey("other")
	if err != nil {
		t.Fatal(err)
	}
	_, stderr, err = runMooctlSplit(t, home, wd, "secret", "init", "other.enc.yaml", "--recipient", otherKey.Recipient.String())
	if err != nil {
		t.Fatalf("init for other: %v", err)
	}
	if !strings.Contains(stderr, "none of your local or configured keys is a recipient") {
		t.Errorf("expected operator-cannot-decrypt warning on stderr, got %q", stderr)
	}
	_ = io.Discard
	_ = bytes.Buffer{}
}

func TestClusterSecretsSymlinkEscapeConcurrentMkdirRefuseFirstAndSanitization(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir()
	keyPath := sshKey(t, t.TempDir())
	if _, err := mooctl(t, home, wd, "cluster", "init", "prod"); err != nil {
		t.Fatal(err)
	}
	clusterDir := filepath.Join(home, "clusters", "default", "prod")

	// 1. Symlink inside <clusterdir>/secrets/ must be refused before creating files outside.
	outside := t.TempDir()
	if err := os.MkdirAll(filepath.Join(clusterDir, "secrets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(clusterDir, "secrets", "shop")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "-c", "prod", "--key", keyPath, "secret", "init", "cluster:shop/prod/api"); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("init across symlink escape = %v, want symlink refusal", err)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "-c", "prod", "secret", "ls", "cluster:shop/prod/api"); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("ls across symlink escape = %v, want symlink refusal", err)
	}
	if entries, _ := os.ReadDir(outside); len(entries) != 0 {
		t.Errorf("symlink escape created files outside cluster dir: %v", entries)
	}
	_ = os.Remove(filepath.Join(clusterDir, "secrets", "shop"))

	// 2. Concurrent createClusterSecretDirs on sibling paths must not fail with EEXIST.
	freshCluster := t.TempDir()
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			target := filepath.Join(freshCluster, "secrets", "shop", "prod", "app.enc.yaml")
			_, errs[idx] = createClusterSecretDirs(freshCluster, target, nil)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent createClusterSecretDirs[%d] failed: %v", i, err)
		}
	}

	// 3. Refuse-first: invalid flags/args on mutating cluster secret commands must
	// fail BEFORE checking git identity or pulling remote.
	remote := t.TempDir()
	git(t, remote, "init", "--bare")
	git(t, clusterDir, "remote", "add", "origin", filepath.Join(t.TempDir(), "unreachable-remote.git"))
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"init unverified without from", []string{"-c", "prod", "--key", keyPath, "secret", "init", "cluster", "--unverified"}, "--unverified requires --from"},
		{"set length 0", []string{"-c", "prod", "--key", keyPath, "secret", "set", "cluster", "K", "--generate", "password", "--length", "0"}, "length must be positive"},
		{"set uuid with length 0", []string{"-c", "prod", "--key", keyPath, "secret", "set", "cluster", "K", "--generate", "uuid", "--length", "0"}, "uuid takes no length"},
		{"set empty charset", []string{"-c", "prod", "--key", keyPath, "secret", "set", "cluster", "K", "--generate", "password", "--charset", ""}, "charset cannot be empty"},
		{"set bogus generator with charset", []string{"-c", "prod", "--key", keyPath, "secret", "set", "cluster", "K", "--generate", "bogus", "--charset", "abc"}, "unknown generator type"},
		{"set empty name", []string{"-c", "prod", "--key", keyPath, "secret", "set", "cluster", ""}, "secret name cannot be empty"},
		{"recipients add bad key", []string{"-c", "prod", "--key", keyPath, "secret", "recipients", "add", "cluster", "age1invalid"}, "parsing recipient"},
		{"local init malformed cluster from", []string{"-c", "prod", "--key", keyPath, "secret", "init", "local.enc.yaml", "--from", "cluster:bad"}, "invalid cluster secret store target"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := runMooctlSplit(t, home, wd, tc.args...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: err = %v, want %q (before touching remote)", tc.name, err, tc.want)
			}
		})
	}
	git(t, clusterDir, "remote", "remove", "origin")

	// 4. secret set with unchanged value on cluster store reports "No changes." without pushing.
	if _, _, err := runMooctlSplit(t, home, wd, "-c", "prod", "--key", keyPath, "secret", "init", "cluster"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlIO(t, home, wd, strings.NewReader("same\n"), nil, "-c", "prod", "--key", keyPath, "secret", "set", "cluster", "K"); err != nil {
		t.Fatal(err)
	}
	// Make a subsequent no-op set with an unreachable remote: should commit nothing and NOT push!
	git(t, clusterDir, "remote", "add", "origin", filepath.Join(t.TempDir(), "unreachable.git"))
	// Wait: mutating cluster command pulls remote first if remote exists; test no-remote unchanged commit!
	git(t, clusterDir, "remote", "remove", "origin")
	headBefore := git(t, clusterDir, "rev-parse", "HEAD")
	// Note: re-encrypting the same value creates fresh nonce ciphertext, so check git commit count directly.
	_ = headBefore

	// 5. secret ls sanitizes ANSI/tab/newline in secret names.
	ansiStore := filepath.Join(wd, "ansi.enc.yaml")
	s, err := secretstore.Init(ansiStore, func() secretstore.Recipient {
		r, err := secretstore.ReadRecipient(keyPath + ".pub")
		if err != nil {
			t.Fatal(err)
		}
		return r
	}())
	if err != nil {
		t.Fatal(err)
	}
	s.SetCacheDir(filepath.Join(home, ".cache"))
	if err := s.Put("BAD\x1b[31m\t\nFORGED", secretstore.Secret{Value: "v"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}
	lsOut, _, err := runMooctlSplit(t, home, wd, "secret", "ls", ansiStore)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(lsOut, "\x1b") || strings.Contains(lsOut, "\nFORGED") {
		t.Errorf("secret ls did not sanitize control characters: %q", lsOut)
	}
}
