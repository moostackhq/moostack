package secretstore_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func TestGenerateAgeKeyAndAgeParseIdentitiesInterop(t *testing.T) {
	gen, err := secretstore.GenerateAgeKey("ci-staging")
	if err != nil {
		t.Fatal(err)
	}
	block := gen.FormatBlock()
	if !strings.Contains(block, "# created: ") || !strings.Contains(block, "# public key: "+gen.Recipient.ID()+" ci-staging\n") {
		t.Fatalf("unexpected block:\n%s", block)
	}
	// Verify standard filippo.io/age parser reads the generated block verbatim.
	ids, err := age.ParseIdentities(strings.NewReader(block))
	if err != nil {
		t.Fatalf("age.ParseIdentities failed: %v", err)
	}
	if len(ids) != 1 {
		t.Fatalf("len(ids) = %d, want 1", len(ids))
	}
	xid, ok := ids[0].(*age.X25519Identity)
	if !ok || xid.Recipient().String() != gen.Recipient.ID() {
		t.Errorf("parsed identity mismatch: %v", ids[0])
	}

	// Without comment, no trailing space on "# public key:" line.
	noComment, err := secretstore.GenerateAgeKey("")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(noComment.FormatBlock(), "# public key: "+noComment.Recipient.ID()+"\n") {
		t.Errorf("unexpected no-comment block:\n%s", noComment.FormatBlock())
	}

	// Invalid comment is refused.
	if _, err := secretstore.GenerateAgeKey("bad\ncomment"); err == nil {
		t.Error("GenerateAgeKey accepted newline comment")
	}
}

func TestAppendKeyFilePermissionsAndWriteExclusive(t *testing.T) {
	cfg := t.TempDir()
	keysPath, err := secretstore.DefaultKeysFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	k1, err := secretstore.GenerateAgeKey("first")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := secretstore.GenerateAgeKey("second")
	if err != nil {
		t.Fatal(err)
	}
	if err := secretstore.AppendKeyFile(keysPath, k1.FormatBlock()); err != nil {
		t.Fatal(err)
	}
	if err := secretstore.AppendKeyFile(keysPath, k2.FormatBlock()); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		dirInfo, err := os.Stat(filepath.Dir(keysPath))
		if err != nil {
			t.Fatal(err)
		}
		if got := dirInfo.Mode().Perm(); got != 0o700 {
			t.Errorf("keys dir mode = %04o, want 0700", got)
		}
		fileInfo, err := os.Stat(keysPath)
		if err != nil {
			t.Fatal(err)
		}
		if got := fileInfo.Mode().Perm(); got != 0o600 {
			t.Errorf("keys.txt mode = %04o, want 0600", got)
		}
	}
	data, err := os.ReadFile(keysPath)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := secretstore.ParseAgeIdentities(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(parsed) != 2 || parsed[0].Recipient.Comment != "first" || parsed[1].Recipient.Comment != "second" {
		t.Fatalf("parsed = %+v", parsed)
	}

	// Refuse appending to group/world-readable keys.txt.
	if runtime.GOOS != "windows" {
		if err := os.Chmod(keysPath, 0o644); err != nil {
			t.Fatal(err)
		}
		err := secretstore.AppendKeyFile(keysPath, k1.FormatBlock())
		wantErr(t, err, "permissive", "chmod 600")
	}

	// WriteKeyFileExclusive writes 0600 and refuses overwrite.
	outFile := filepath.Join(t.TempDir(), "ci.key")
	if err := secretstore.WriteKeyFileExclusive(outFile, k1.FormatBlock()); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		info, _ := os.Stat(outFile)
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("output file mode = %04o, want 0600", got)
		}
	}
	if err := secretstore.WriteKeyFileExclusive(outFile, k2.FormatBlock()); !errors.Is(err, os.ErrExist) {
		t.Errorf("second WriteKeyFileExclusive err = %v, want os.ErrExist", err)
	}
}

func TestParseAgeIdentitiesCommentsAndNoLeak(t *testing.T) {
	k1, _ := secretstore.GenerateAgeKey("alice@laptop")
	k2, _ := secretstore.GenerateAgeKey("bob@ci")
	input := strings.Join([]string{
		"# arbitrary comment",
		"# public key: " + k1.Recipient.ID() + " jos\xe9@laptop",
		k1.Identity.String(),
		"",
		// Mismatched public key header must NOT attach comment to k2.
		"# public key: " + k1.Recipient.ID() + " wrong-owner",
		k2.Identity.String(),
		// Separated by blank line must NOT attach comment.
		"# public key: " + k2.Recipient.ID() + " separated",
		"",
		k2.Identity.String(),
	}, "\n") + "\n"

	ids, err := secretstore.ParseAgeIdentities([]byte(input))
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 3 {
		t.Fatalf("len = %d, want 3", len(ids))
	}
	if ids[0].Recipient.Comment != "jos\uFFFD@laptop" {
		t.Errorf("ids[0].Comment = %q, want sanitized", ids[0].Recipient.Comment)
	}
	if ids[1].Recipient.Comment != "" {
		t.Errorf("ids[1].Comment = %q, want empty on mismatched pubkey", ids[1].Recipient.Comment)
	}
	if ids[2].Recipient.Comment != "" {
		t.Errorf("ids[2].Comment = %q, want empty after blank line", ids[2].Recipient.Comment)
	}

	// Malformed key must not echo key material.
	sentinel := "AGE-SECRET-KEY-1SUPERSECRETLEAKTEST"
	_, err = secretstore.ParseAgeIdentities([]byte(sentinel + "\n"))
	if err == nil {
		t.Fatal("expected error for malformed identity")
	}
	if strings.Contains(err.Error(), sentinel) {
		t.Errorf("error leaked secret material: %v", err)
	}
}

func TestDiscoveryNativeAgePreferenceCachingAndPermissiveWarning(t *testing.T) {
	home := t.TempDir()
	cfg := filepath.Join(home, ".config")
	keysPath, err := secretstore.DefaultKeysFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ageKey, err := secretstore.GenerateAgeKey("my-age")
	if err != nil {
		t.Fatal(err)
	}
	if err := secretstore.AppendKeyFile(keysPath, ageKey.FormatBlock()); err != nil {
		t.Fatal(err)
	}
	sshProt := writeProtectedKey(t, filepath.Join(sshDir(home), "id_ed25519"), newEd25519(t), "my-ssh", "secret-pass")

	// Store has both ageKey and passphrase-protected sshProt: native age is preferred so zero passphrase prompts occur.
	bothPath := storeFor(t, sshProt.recipient, ageKey.Recipient)
	term := &terminal{passwords: []string{"secret-pass"}}
	var warnBuf bytes.Buffer
	s, err := secretstore.Unlock(bothPath, secretstore.KeyOptions{Home: home, ConfigDir: cfg, Terminal: term, Out: &warnBuf})
	if err != nil {
		t.Fatal(err)
	}
	if got := value(t, s, "a"); got != "1" {
		t.Errorf("a = %q", got)
	}
	if term.passwordReads != 0 {
		t.Errorf("prompted for SSH passphrase %d times despite matching native age key", term.passwordReads)
	}

	// Permissive keys.txt warns on stderr during unlock.
	if runtime.GOOS != "windows" {
		if err := os.Chmod(keysPath, 0o644); err != nil {
			t.Fatal(err)
		}
		warnBuf.Reset()
		if _, err := secretstore.Unlock(bothPath, secretstore.KeyOptions{Home: home, ConfigDir: cfg, Out: &warnBuf}); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(warnBuf.String(), "Warning:") || !strings.Contains(warnBuf.String(), "chmod 600") {
			t.Errorf("expected permissive warning, got %q", warnBuf.String())
		}
	}

	// Single-run KeyCache prompts at most once across unlocking two different stores with the same passphrase-protected SSH key.
	store1 := storeFor(t, sshProt.recipient)
	store2 := storeFor(t, sshProt.recipient)
	cache := secretstore.NewKeyCache()
	term2 := &terminal{passwords: []string{"secret-pass"}}
	opts := secretstore.KeyOptions{Home: home, ConfigDir: t.TempDir(), Terminal: term2, Cache: cache}
	if _, err := secretstore.Unlock(store1, opts); err != nil {
		t.Fatal(err)
	}
	if _, err := secretstore.Unlock(store2, opts); err != nil {
		t.Fatal(err)
	}
	if term2.passwordReads != 1 {
		t.Errorf("passwordReads = %d across 2 unlocks with shared KeyCache, want 1", term2.passwordReads)
	}
}

func TestExplicitKeySelectionMultiIdentityConflictEmptyAndInline(t *testing.T) {
	home := t.TempDir()
	ambient := writeKey(t, filepath.Join(sshDir(home), "id_ed25519"), newEd25519(t), "ambient")
	k1, _ := secretstore.GenerateAgeKey("ci-1")
	k2, _ := secretstore.GenerateAgeKey("ci-2")
	multiPath := filepath.Join(t.TempDir(), "multi.txt")
	if err := os.WriteFile(multiPath, []byte(k1.FormatBlock()+k2.FormatBlock()), 0o600); err != nil {
		t.Fatal(err)
	}

	// Multi-identity age file unlocks store matching 2nd identity.
	storeK2 := storeFor(t, k2.Recipient)
	if _, err := secretstore.Unlock(storeK2, secretstore.KeyOptions{Home: home, ConfigDir: t.TempDir(), KeyFile: multiPath}); err != nil {
		t.Fatalf("multi-identity KeyFile unlock failed: %v", err)
	}
	// Multi-identity age file fails closed on store matching only ambient key (zero fallback).
	storeAmbient := storeFor(t, ambient.recipient)
	if _, err := secretstore.Unlock(storeAmbient, secretstore.KeyOptions{Home: home, ConfigDir: t.TempDir(), KeyFile: multiPath}); !errors.Is(err, secretstore.ErrNotRecipient) {
		t.Errorf("multi-identity KeyFile zero-fallback err = %v, want ErrNotRecipient", err)
	}

	// Multi-identity SelectKey: fails without TTY, prompts on TTY.
	if _, err := secretstore.SelectKey(secretstore.KeyOptions{KeyFile: multiPath}); err == nil {
		t.Error("SelectKey with multi-identity file and no TTY succeeded")
	}
	sel, err := secretstore.SelectKey(secretstore.KeyOptions{KeyFile: multiPath, Terminal: &terminal{lines: []string{"2"}}})
	if err != nil || !sel.Recipient.SameKey(k2.Recipient) {
		t.Errorf("SelectKey multi-identity TTY = %+v, %v", sel, err)
	}

	// Conflict and empty explicit key fail closed with zero fallback.
	if _, err := secretstore.Unlock(storeAmbient, secretstore.KeyOptions{Home: home, ConfigDir: t.TempDir(), KeyConflict: true}); err == nil {
		t.Error("KeyConflict did not fail")
	}
	if _, err := secretstore.Unlock(storeAmbient, secretstore.KeyOptions{Home: home, ConfigDir: t.TempDir(), KeyFileSet: true, KeyFile: "   "}); err == nil {
		t.Error("empty KeyFileSet did not fail")
	}
	if _, err := secretstore.Unlock(storeAmbient, secretstore.KeyOptions{Home: home, ConfigDir: t.TempDir(), KeyInlineSet: true, KeyInline: " \n "}); err == nil {
		t.Error("empty KeyInlineSet did not fail")
	}

	// Inline MOOCTL_KEY works for age and unencrypted SSH, refuses passphrase-protected SSH even with TTY, never echoes malformed key.
	if _, err := secretstore.Unlock(storeK2, secretstore.KeyOptions{Home: home, ConfigDir: t.TempDir(), KeyInline: k2.Identity.String(), KeyInlineSet: true}); err != nil {
		t.Fatalf("inline age unlock failed: %v", err)
	}
	sshRaw, _ := os.ReadFile(ambient.path)
	if _, err := secretstore.Unlock(storeAmbient, secretstore.KeyOptions{Home: t.TempDir(), ConfigDir: t.TempDir(), KeyInline: string(sshRaw), KeyInlineSet: true}); err != nil {
		t.Fatalf("inline unencrypted SSH unlock failed: %v", err)
	}
	prot := writeProtectedKey(t, filepath.Join(t.TempDir(), "prot"), newEd25519(t), "prot", "pass")
	protRaw, _ := os.ReadFile(prot.path)
	protStore := storeFor(t, prot.recipient)
	term := &terminal{passwords: []string{"pass"}}
	_, err = secretstore.Unlock(protStore, secretstore.KeyOptions{KeyInline: string(protRaw), KeyInlineSet: true, Terminal: term})
	wantErr(t, err, "passphrase-protected SSH key", "non-interactive")
	if term.passwordReads != 0 {
		t.Error("inline passphrase SSH prompted on terminal")
	}
	sentinel := "PRIVATE-SECRET-SENTINEL-998877"
	_, err = secretstore.Unlock(storeK2, secretstore.KeyOptions{KeyInline: sentinel, KeyInlineSet: true})
	if err == nil || strings.Contains(err.Error(), sentinel) {
		t.Errorf("malformed inline key err = %v (must fail without echoing sentinel)", err)
	}
}

func TestRealSSHKeygenInterop(t *testing.T) {
	if _, err := exec.LookPath("ssh-keygen"); err != nil {
		t.Skip("ssh-keygen not in PATH")
	}
	cases := []struct {
		name       string
		algo       string
		bits       string
		passphrase string
	}{
		{"ed25519-unencrypted", "ed25519", "", ""},
		{"ed25519-passphrase", "ed25519", "", "horse-battery"},
		{"rsa-unencrypted", "rsa", "2048", ""},
		{"rsa-passphrase", "rsa", "2048", "correct-staple"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			sdir := filepath.Join(home, ".ssh")
			if err := os.MkdirAll(sdir, 0o700); err != nil {
				t.Fatal(err)
			}
			keyPath := filepath.Join(sdir, "id_"+tc.algo)
			args := []string{"-q", "-t", tc.algo, "-N", tc.passphrase, "-C", tc.name + "@test", "-f", keyPath}
			if tc.bits != "" {
				args = append(args, "-b", tc.bits)
			}
			if out, err := exec.Command("ssh-keygen", args...).CombinedOutput(); err != nil {
				t.Fatalf("ssh-keygen: %v\n%s", err, out)
			}
			r, err := secretstore.ReadRecipient(keyPath + ".pub")
			if err != nil {
				t.Fatal(err)
			}
			path := storeFor(t, r)
			var term *terminal
			if tc.passphrase != "" {
				term = &terminal{passwords: []string{tc.passphrase}}
			}
			s, err := secretstore.Unlock(path, secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), Terminal: term})
			if err != nil {
				t.Fatalf("Unlock failed: %v", err)
			}
			if got := value(t, s, "a"); got != "1" {
				t.Errorf("a = %q, want 1", got)
			}
		})
	}
}

func FuzzParseAgeIdentities(f *testing.F) {
	k, _ := secretstore.GenerateAgeKey("seed")
	for _, seed := range []string{
		"",
		"# comment only\n",
		k.FormatBlock(),
		"# public key: " + k.Recipient.ID() + " \xe9\n" + k.Identity.String() + "\n",
		"AGE-SECRET-KEY-1BADKEY\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		ids, err := secretstore.ParseAgeIdentities(data)
		if err != nil {
			if strings.Contains(err.Error(), "AGE-SECRET-KEY-") {
				t.Fatalf("ParseAgeIdentities error leaked key material: %v", err)
			}
			return
		}
		for _, id := range ids {
			if id.Identity == nil || id.Recipient.Age == nil {
				t.Fatalf("nil identity or recipient in %+v", id)
			}
		}
	})
}

func FuzzGenerateAgeKeyRoundTrip(f *testing.F) {
	for _, seed := range []string{"", "ci", "alice@laptop", "a b c", "\n", "\x1b[31m", "a\tb"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, comment string) {
		gen, err := secretstore.GenerateAgeKey(comment)
		if err != nil {
			return
		}
		block := gen.FormatBlock()
		ids, err := secretstore.ParseAgeIdentities([]byte(block))
		if err != nil || len(ids) != 1 {
			t.Fatalf("ParseAgeIdentities(FormatBlock()) = %d, %v", len(ids), err)
		}
		if !ids[0].Recipient.SameKey(gen.Recipient) || ids[0].Recipient.Comment != gen.Recipient.Comment {
			t.Fatalf("round-trip mismatch: got %+v, want %+v", ids[0].Recipient, gen.Recipient)
		}
		ageIDs, err := age.ParseIdentities(strings.NewReader(block))
		if err != nil || len(ageIDs) != 1 {
			t.Fatalf("age.ParseIdentities(FormatBlock()) = %d, %v", len(ageIDs), err)
		}
	})
}

func FuzzLoadInlineKeyNoLeak(f *testing.F) {
	k, _ := secretstore.GenerateAgeKey("fuzz")
	for _, seed := range []string{"", "garbage", k.FormatBlock(), "AGE-SECRET-KEY-1INVALIDSECRET", "-----BEGIN OPENSSH PRIVATE KEY-----\nbad\n"} {
		f.Add(seed)
	}
	store := storePath(&testing.T{})
	if _, err := secretstore.Init(store, k.Recipient); err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		_, err := secretstore.FindKey(store, secretstore.KeyOptions{KeyInline: raw, KeyInlineSet: true})
		if err != nil && strings.Contains(err.Error(), "AGE-SECRET-KEY-") {
			t.Fatalf("FindKey(MOOCTL_KEY) leaked secret key material in error: %v", err)
		}
	})
}

func TestAppendKeyFileMultiProcessNoLostKeysAndDirTightening(t *testing.T) {
	if os.Getenv("APPEND_KEY_HELPER") == "1" {
		keysPath := os.Getenv("APPEND_KEY_PATH")
		comment := os.Getenv("APPEND_KEY_COMMENT")
		goFile := os.Getenv("APPEND_KEY_GO")
		readyFile := os.Getenv("APPEND_KEY_READY")
		gen, err := secretstore.GenerateAgeKey(comment)
		if err != nil {
			os.Exit(2)
		}
		_ = os.WriteFile(readyFile, []byte("1"), 0o600)
		for {
			if _, err := os.Stat(goFile); err == nil {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if err := secretstore.AppendKeyFile(keysPath, gen.FormatBlock()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(3)
		}
		os.Exit(0)
	}

	cfg := t.TempDir()
	moostackDir := filepath.Join(cfg, "moostack")
	// Simulate `cluster init` having already created <UserConfigDir>/moostack with 0755.
	if err := os.MkdirAll(moostackDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		_ = os.Chmod(moostackDir, 0o755)
	}
	keysPath, err := secretstore.DefaultKeysFile(cfg)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 12
	barrierDir := t.TempDir()
	goFile := filepath.Join(barrierDir, "go")
	readyFiles := make([]string, workers)
	var wg sync.WaitGroup
	errs := make([]string, workers)
	for i := range workers {
		readyFiles[i] = filepath.Join(barrierDir, fmt.Sprintf("r_%d", i))
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cmd := exec.Command(os.Args[0], "-test.run=^TestAppendKeyFileMultiProcessNoLostKeysAndDirTightening$")
			cmd.Env = append(os.Environ(),
				"APPEND_KEY_HELPER=1",
				"APPEND_KEY_PATH="+keysPath,
				fmt.Sprintf("APPEND_KEY_COMMENT=worker-%d", idx),
				"APPEND_KEY_READY="+readyFiles[idx],
				"APPEND_KEY_GO="+goFile,
			)
			if out, err := cmd.CombinedOutput(); err != nil {
				errs[idx] = fmt.Sprintf("worker %d: %v\n%s", idx, err, out)
			}
		}(i)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		for _, rf := range readyFiles {
			if _, err := os.Stat(rf); err != nil {
				ready = false
				break
			}
		}
		if ready {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := os.WriteFile(goFile, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	for _, e := range errs {
		if e != "" {
			t.Fatal(e)
		}
	}

	data, err := os.ReadFile(keysPath)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := secretstore.ParseAgeIdentities(data)
	if err != nil {
		t.Fatalf("ParseAgeIdentities: %v", err)
	}
	if len(ids) != workers {
		t.Fatalf("saved %d identities, want %d (concurrent AppendKeyFile lost keys)", len(ids), workers)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(moostackDir)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != 0o700 {
			t.Errorf("moostack dir mode = %04o, want 0700 (must tighten pre-existing 0755 dir)", got)
		}
	}
}

func TestKeyCacheConcurrentRaceIdentityKeyingAndSymlink(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "id_ed25519")
	linkPath := filepath.Join(dir, "id_ed25519_link")
	k1 := newEd25519(t)
	writeProtectedKey(t, keyPath, k1, "first", "pass1")
	if err := os.Symlink(keyPath, linkPath); err != nil {
		t.Fatal(err)
	}
	r1, err := secretstore.ReadRecipient(keyPath + ".pub")
	if err != nil {
		t.Fatal(err)
	}
	store1 := storeFor(t, r1)
	cache := secretstore.NewKeyCache()
	term := &terminal{passwords: []string{"pass1", "pass2"}}

	// Unlock via real path, then via symlink: must reuse cached identity (1 prompt total).
	if _, err := secretstore.Unlock(store1, secretstore.KeyOptions{KeyFile: keyPath, KeyFileSet: true, Terminal: term, Cache: cache}); err != nil {
		t.Fatal(err)
	}
	if _, err := secretstore.Unlock(store1, secretstore.KeyOptions{KeyFile: linkPath, KeyFileSet: true, Terminal: term, Cache: cache}); err != nil {
		t.Fatal(err)
	}
	if term.passwordReads != 1 {
		t.Errorf("symlink + real path prompted %d times, want 1", term.passwordReads)
	}

	// Concurrent Unlock calls sharing KeyCache must be race-free.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := secretstore.Unlock(store1, secretstore.KeyOptions{KeyFile: keyPath, KeyFileSet: true, Terminal: term, Cache: cache}); err != nil {
				t.Errorf("concurrent Unlock: %v", err)
			}
		}()
	}
	wg.Wait()

	// Replace key at the exact same path with a new key: cache must NOT return stale identity.
	k2 := newEd25519(t)
	writeProtectedKey(t, keyPath, k2, "second", "pass2")
	r2, err := secretstore.ReadRecipient(keyPath + ".pub")
	if err != nil {
		t.Fatal(err)
	}
	store2 := storeFor(t, r2)
	if _, err := secretstore.Unlock(store2, secretstore.KeyOptions{KeyFile: keyPath, KeyFileSet: true, Terminal: term, Cache: cache}); err != nil {
		t.Fatalf("Unlock after replacing key at same path failed (stale cache): %v", err)
	}
}

func TestDiscoverAgeKeysSkipsPQAndBadLinesAndNoDoubleNegative(t *testing.T) {
	cfg := t.TempDir()
	keysPath, err := secretstore.DefaultKeysFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	valid, err := secretstore.GenerateAgeKey("good")
	if err != nil {
		t.Fatal(err)
	}
	content := "# " + strings.Repeat("c", 70*1024) + "\n" + valid.FormatBlock() + "# created: 2026-01-01\n# public key: age1pq1qpzry9x8gf2tvdw0s3jn54khce6mua7l\nAGE-SECRET-KEY-PQ-1DUMMY\n"
	if err := os.MkdirAll(filepath.Dir(keysPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keysPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	store := storeFor(t, valid.Recipient)
	var warn bytes.Buffer
	if _, err := secretstore.Unlock(store, secretstore.KeyOptions{Home: t.TempDir(), ConfigDir: cfg, Out: &warn}); err != nil {
		t.Fatalf("Unlock with >64KiB comment and PQ line alongside valid X25519 key failed: %v", err)
	}
	if !strings.Contains(warn.String(), "Warning: skipped 1") {
		t.Errorf("expected skipped-line warning on stderr, got %q", warn.String())
	}

	// Multi-identity FindKey error must not contain double negative ("is not a recipient").
	other1, _ := secretstore.GenerateAgeKey("o1")
	other2, _ := secretstore.GenerateAgeKey("o2")
	multiPath := filepath.Join(t.TempDir(), "multi.txt")
	if err := os.WriteFile(multiPath, []byte(other1.FormatBlock()+other2.FormatBlock()), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = secretstore.FindKey(store, secretstore.KeyOptions{KeyFile: multiPath, KeyFileSet: true})
	if !errors.Is(err, secretstore.ErrNotRecipient) || !strings.Contains(err.Error(), "is a recipient of the secret store") || strings.Contains(err.Error(), "none of the keys in "+multiPath+" is not") {
		t.Errorf("multi-identity file error = %v", err)
	}
	_, err = secretstore.FindKey(store, secretstore.KeyOptions{KeyInline: other1.FormatBlock() + other2.FormatBlock(), KeyInlineSet: true})
	if !errors.Is(err, secretstore.ErrNotRecipient) || !strings.Contains(err.Error(), "none of the keys in MOOCTL_KEY is a recipient") {
		t.Errorf("multi-identity inline error = %v", err)
	}

	// Oversized key file (>1 MiB) refused cleanly.
	bigPath := filepath.Join(t.TempDir(), "big.key")
	if err := os.WriteFile(bigPath, bytes.Repeat([]byte("A"), (1<<20)+10), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := secretstore.FindKey(store, secretstore.KeyOptions{KeyFile: bigPath, KeyFileSet: true}); err == nil || !strings.Contains(err.Error(), "exceeds maximum key file size") {
		t.Errorf("oversized key file err = %v", err)
	}

	// Whitespace-only KeyFile/KeyInline refused even when *Set is false.
	if err := (secretstore.KeyOptions{KeyFile: "   "}).Validate(); err == nil {
		t.Error("Validate accepted whitespace-only KeyFile")
	}
	if err := (secretstore.KeyOptions{KeyInline: " \t\n"}).Validate(); err == nil {
		t.Error("Validate accepted whitespace-only KeyInline")
	}
}
