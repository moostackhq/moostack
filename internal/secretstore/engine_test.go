package secretstore_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"filippo.io/age"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func newAgeOperator(t *testing.T, comment string) operator {
	t.Helper()
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	return operator{
		recipient: secretstore.Recipient{Age: id.Recipient(), Comment: comment},
		identity:  id,
	}
}

func TestNativeAgeAndMixedRecipientsRoundTrip(t *testing.T) {
	sshOp := newOperator(t, "alice@laptop")
	rsaOp := newKeyOperator(t, newRSA(t), "bob@work")
	ageOp := newAgeOperator(t, "ci-staging")
	outsider := newAgeOperator(t, "mallory")

	path := storePath(t)
	s, err := secretstore.Init(path, sshOp.recipient, rsaOp.recipient, ageOp.recipient)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put("DB_URL", secretstore.Secret{Value: "postgres://secret"}); err != nil {
		t.Fatal(err)
	}
	save(t, s)

	for _, op := range []operator{sshOp, rsaOp, ageOp} {
		reopened := open(t, path, op)
		if got := value(t, reopened, "DB_URL"); got != "postgres://secret" {
			t.Errorf("%s read %q, want postgres://secret", op.recipient.Comment, got)
		}
	}
	if _, err := secretstore.Open(path, outsider.identity); !errors.Is(err, secretstore.ErrNotRecipient) {
		t.Errorf("outsider Open err = %v, want ErrNotRecipient", err)
	}

	recs := open(t, path, ageOp).Recipients()
	wantTypes := []string{"ssh-ed25519", "ssh-rsa", "age"}
	var gotTypes []string
	for _, r := range recs {
		gotTypes = append(gotTypes, r.Type())
	}
	if !slices.Equal(gotTypes, wantTypes) {
		t.Errorf("types = %v, want %v", gotTypes, wantTypes)
	}
	if !strings.HasPrefix(recs[0].ID(), "SHA256:") || !strings.HasPrefix(recs[2].ID(), "age1") {
		t.Errorf("unexpected IDs: %q, %q", recs[0].ID(), recs[2].ID())
	}

	opened := open(t, path, sshOp)
	if r, err := opened.FindRecipient(ageOp.recipient.ID()); err != nil || !r.SameKey(ageOp.recipient) {
		t.Errorf("FindRecipient(age pubkey) = %v, %v", r, err)
	}
	if r, err := opened.FindRecipient("ci-staging"); err != nil || !r.SameKey(ageOp.recipient) {
		t.Errorf("FindRecipient(age comment) = %v, %v", r, err)
	}
}

func TestParseAndReadAgeRecipientsAndUnsupportedTypes(t *testing.T) {
	ageOp := newAgeOperator(t, "ci runner")
	r, err := secretstore.ParseRecipient(ageOp.recipient.String())
	if err != nil {
		t.Fatalf("ParseRecipient(%q): %v", ageOp.recipient.String(), err)
	}
	if r.Type() != "age" || r.ID() != ageOp.recipient.ID() || r.Comment != "ci runner" {
		t.Errorf("parsed = %+v, want %+v", r, ageOp.recipient)
	}

	pubFile := filepath.Join(t.TempDir(), "ci.pub")
	// File with invalid UTF-8 comment is normalized by ReadRecipient via ownComment.
	if err := os.WriteFile(pubFile, []byte(ageOp.recipient.ID()+" jos\xe9@ci\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fromFile, err := secretstore.ReadRecipient(pubFile)
	if err != nil {
		t.Fatalf("ReadRecipient(file): %v", err)
	}
	if !fromFile.SameKey(ageOp.recipient) || fromFile.Comment != "jos\uFFFD@ci" {
		t.Errorf("fromFile = %q (comment %q)", fromFile, fromFile.Comment)
	}

	// Inline ReadRecipient works for age1... keys.
	inline, err := secretstore.ReadRecipient(ageOp.recipient.String())
	if err != nil || !inline.SameKey(ageOp.recipient) {
		t.Errorf("ReadRecipient(inline) = %v, %v", inline, err)
	}

	// Multi-key age file and inline string are refused.
	age2 := newAgeOperator(t, "second")
	multiFile := filepath.Join(t.TempDir(), "multi.pub")
	if err := os.WriteFile(multiFile, []byte(ageOp.recipient.String()+"\n"+age2.recipient.String()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wantErr(t, func() error { _, err := secretstore.ReadRecipient(multiFile); return err }(), "more than one key")
	wantErr(t, func() error {
		_, err := secretstore.ParseRecipient(ageOp.recipient.String() + "\n" + age2.recipient.String())
		return err
	}(), "more than one key")

	// Missing paths starting with age1 still return os.ErrNotExist.
	for _, missing := range []string{"age1.pub", "keys/age1foo"} {
		if _, err := secretstore.ReadRecipient(missing); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("ReadRecipient(%q) = %v, want os.ErrNotExist", missing, err)
		}
	}

	// Unsupported and malformed key types are refused.
	ecdsaPub, _ := ssh.NewPublicKey(newECDSA(t).Public())
	ecdsaLine := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(ecdsaPub)))
	cert := &ssh.Certificate{Key: newOperator(t, "").recipient.Key, CertType: ssh.UserCert, SignatureKey: newOperator(t, "").recipient.Key}
	_ = cert.SignCert(bytes.NewReader(make([]byte, 64)), func() ssh.Signer {
		s, err := ssh.NewSignerFromKey(newEd25519(t))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}())
	certLine := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(cert)))

	badLines := []struct {
		name string
		line string
	}{
		{"post-quantum age", "age1pq1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq"},
		{"malformed age", "age1notavalidbech32key"},
		{"age trailing space", ageOp.recipient.ID() + " "},
		{"age leading comment space", ageOp.recipient.ID() + "  ci"},
		{"age trailing comment space", ageOp.recipient.ID() + " ci "},
		{"age cr in comment", ageOp.recipient.ID() + " ci\r"},
		{"age invalid utf8", ageOp.recipient.ID() + " jos\xe9"},
		{"ecdsa ssh", ecdsaLine},
		{"ssh cert", certLine},
		{"sk-ssh-ed25519", "sk-ssh-ed25519@openssh.com AAAAGnNrLXNzaC1lZDI1NTE5QG9wZW5zc2guY29tAAAAIA=="},
		{"ssh-dss", "ssh-dss AAAAB3NzaC1kc3M="},
		{"empty", ""},
	}
	for _, tc := range badLines {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := secretstore.ParseRecipient(tc.line); err == nil {
				t.Errorf("ParseRecipient(%q) succeeded, want error", tc.line)
			}
		})
	}

	// Empty and dual-key Recipient structs are refused.
	if _, err := secretstore.Init(storePath(t), secretstore.Recipient{}); err == nil {
		t.Error("Init accepted empty Recipient")
	}
	if _, err := secretstore.Init(storePath(t), secretstore.Recipient{Key: newOperator(t, "").recipient.Key, Age: ageOp.recipient.Age}); err == nil {
		t.Error("Init accepted dual-key Recipient")
	}
}

func TestInitMultiRecipientDeduplicatesAndRefusesZero(t *testing.T) {
	if _, err := secretstore.Init(storePath(t)); err == nil {
		t.Fatal("Init with 0 recipients succeeded, want error")
	}

	alice := newOperator(t, "alice-first")
	aliceDup := secretstore.Recipient{Key: alice.recipient.Key, Comment: "alice-second"}
	ci := newAgeOperator(t, "ci-first")
	ciDup := secretstore.Recipient{Age: ci.recipient.Age, Comment: "ci-second"}

	path := storePath(t)
	s, err := secretstore.Init(path, alice.recipient, ci.recipient, aliceDup, ciDup)
	if err != nil {
		t.Fatal(err)
	}
	recs := s.Recipients()
	if len(recs) != 2 {
		t.Fatalf("len(recipients) = %d, want 2", len(recs))
	}
	if recs[0].Comment != "alice-first" || recs[1].Comment != "ci-first" {
		t.Errorf("dedup comments = [%q, %q], want first occurrences", recs[0].Comment, recs[1].Comment)
	}
}

func TestReplaceRecipientAtomicOneRecipientAndMarkRotate(t *testing.T) {
	t.Run("one-recipient swap SSH to age without markRotate", func(t *testing.T) {
		alice := newOperator(t, "alice-old")
		ageNew := newAgeOperator(t, "alice-age")
		gen := &secretstore.Generate{Type: "password", Length: 24}
		path := initStore(t, alice, map[string]secretstore.Secret{
			"gen":     {Value: "g1", Generate: gen},
			"already": {Value: "g2", Generate: gen, Rotate: true},
			"manual":  {Value: "m1"},
		})
		before := readStoreFile(t, path)

		s := open(t, path, alice)
		marked, err := s.ReplaceRecipient(alice.recipient, ageNew.recipient, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(marked) != 0 {
			t.Errorf("marked = %v, want empty when markRotate=false", marked)
		}
		save(t, s)

		// Old key is locked out immediately.
		if _, err := secretstore.Open(path, alice.identity); !errors.Is(err, secretstore.ErrNotRecipient) {
			t.Errorf("old key Open = %v, want ErrNotRecipient", err)
		}
		// New key opens and sees preserved values and untouched rotate flags.
		reopened := open(t, path, ageNew)
		gotGen, err := reopened.Get("gen")
		if err != nil || gotGen.Value != "g1" || gotGen.Rotate {
			t.Errorf("gen = %+v, %v; want value g1, Rotate=false", gotGen, err)
		}
		gotAlready, err := reopened.Get("already")
		if err != nil || gotAlready.Value != "g2" || !gotAlready.Rotate {
			t.Errorf("already = %+v, %v; want value g2, Rotate=true", gotAlready, err)
		}
		// Every ciphertext changed because data_key rotated.
		after := readStoreFile(t, path)
		for _, name := range []string{"gen", "already", "manual"} {
			if after.Secrets[secretIndex(t, after, name)].Value == before.Secrets[secretIndex(t, before, name)].Value {
				t.Errorf("%s ciphertext was not re-encrypted under new data_key", name)
			}
		}
	})

	t.Run("one-recipient swap with markRotate true", func(t *testing.T) {
		ageOld := newAgeOperator(t, "ci-old")
		sshNew := newOperator(t, "ops-new")
		gen := &secretstore.Generate{Type: "hex", Length: 16}
		path := storePath(t)
		s, err := secretstore.Init(path, ageOld.recipient)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Put("gen", secretstore.Secret{Value: "v1", Generate: gen}); err != nil {
			t.Fatal(err)
		}
		if err := s.Put("manual", secretstore.Secret{Value: "v2"}); err != nil {
			t.Fatal(err)
		}
		save(t, s)

		s = open(t, path, ageOld)
		marked, err := s.ReplaceRecipient(ageOld.recipient, sshNew.recipient, true)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(marked, []string{"gen"}) {
			t.Errorf("marked = %v, want [gen]", marked)
		}
		save(t, s)

		reopened := open(t, path, sshNew)
		gotGen, _ := reopened.Get("gen")
		gotMan, _ := reopened.Get("manual")
		if !gotGen.Rotate || gotMan.Rotate {
			t.Errorf("rotate flags: gen=%v manual=%v, want true/false", gotGen.Rotate, gotMan.Rotate)
		}
	})

	t.Run("error partitions leave store unchanged", func(t *testing.T) {
		alice, bob, carol := newOperator(t, "alice"), newOperator(t, "bob"), newOperator(t, "carol")
		path := initStore(t, alice, map[string]secretstore.Secret{"a": {Value: "1"}})
		s := open(t, path, alice)
		if err := s.AddRecipient(bob.recipient); err != nil {
			t.Fatal(err)
		}
		save(t, s)

		s = open(t, path, alice)
		// Absent old recipient.
		if _, err := s.ReplaceRecipient(carol.recipient, newAgeOperator(t, "x").recipient, false); !errors.Is(err, secretstore.ErrNotRecipient) {
			t.Errorf("absent old err = %v, want ErrNotRecipient", err)
		}
		// New == old.
		wantErr(t, func() error { _, err := s.ReplaceRecipient(alice.recipient, alice.recipient, false); return err }(), "already a recipient")
		// New already another recipient.
		wantErr(t, func() error { _, err := s.ReplaceRecipient(alice.recipient, bob.recipient, false); return err }(), "already a recipient")
		// Invalid replacement.
		if _, err := s.ReplaceRecipient(alice.recipient, secretstore.Recipient{}, false); err == nil {
			t.Error("ReplaceRecipient accepted invalid replacement")
		}

		// Undecryptable secret refuses replacement and leaves store unchanged.
		f := readStoreFile(t, path)
		f.Secrets[0].Rotate = true // invalidates AAD
		writeStoreFile(t, path, f)
		s = open(t, path, alice)
		_, err := s.ReplaceRecipient(bob.recipient, carol.recipient, false)
		wantErr(t, err, `"a"`)
		if len(s.Recipients()) != 2 || !s.Recipients()[1].SameKey(bob.recipient) {
			t.Errorf("store recipients mutated after failed ReplaceRecipient: %v", s.Recipients())
		}
	})
}

func TestInspectReadsMetadataWithoutDecrypting(t *testing.T) {
	alice := newOperator(t, "alice")
	ci := newAgeOperator(t, "ci")
	path := storePath(t)
	s, err := secretstore.Init(path, alice.recipient, ci.recipient)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put("DB_PASS", secretstore.Secret{Value: "super-secret", Generate: &secretstore.Generate{Type: "password", Length: 32}, Rotate: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put("API_KEY", secretstore.Secret{Value: "manual-key"}); err != nil {
		t.Fatal(err)
	}
	save(t, s)

	// Corrupt data_key ciphertext so decryption is impossible, proving Inspect never decrypts.
	f := readStoreFile(t, path)
	f.DataKey = "-----BEGIN AGE ENCRYPTED FILE-----\nnot-decryptable\n-----END AGE ENCRYPTED FILE-----\n"
	writeStoreFile(t, path, f)

	meta, err := secretstore.Inspect(path)
	if err != nil {
		t.Fatalf("Inspect failed on undecryptable data_key: %v", err)
	}
	if len(meta.Recipients) != 2 || meta.Recipients[0].Type() != "ssh-ed25519" || meta.Recipients[1].Type() != "age" {
		t.Errorf("unexpected recipients: %+v", meta.Recipients)
	}
	if len(meta.Secrets) != 2 {
		t.Fatalf("len(secrets) = %d, want 2", len(meta.Secrets))
	}
	if meta.Secrets[0].Name != "DB_PASS" || !meta.Secrets[0].Rotate || meta.Secrets[0].Generate == nil || meta.Secrets[0].Generate.Length != 32 {
		t.Errorf("secret[0] = %+v", meta.Secrets[0])
	}
	if meta.Secrets[1].Name != "API_KEY" || meta.Secrets[1].Rotate || meta.Secrets[1].Generate != nil {
		t.Errorf("secret[1] = %+v", meta.Secrets[1])
	}
}

func TestConflictMarkersDetectedBeforeYAML(t *testing.T) {
	alice := newOperator(t, "alice")
	cases := []struct {
		name    string
		content string
		want    bool
	}{
		{"standard git conflict", "version: 1\n<<<<<<< HEAD\nrecipients:\n=======\nrecipients:\n>>>>>>> origin/main\n", true},
		{"minimal conflict", "<<<<<<<\nfoo\n>>>>>>>\n", true},
		{"diff3 conflict with crlf", "<<<<<<< ours\r\n||||||| base\r\n=======\r\n>>>>>>> theirs\r\n", true},
		{"custom marker size", "<<<<<<<<< HEAD\nfoo\n>>>>>>>>> branch\n", true},
		{"indented not column 0", "  <<<<<<< HEAD\n  >>>>>>> branch\n", false},
		{"only start marker", "<<<<<<< HEAD\nversion: 1\n", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := storePath(t)
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			_, openErr := secretstore.Open(path, alice.identity)
			_, inspectErr := secretstore.Inspect(path)
			if tc.want {
				if !errors.Is(openErr, secretstore.ErrConflict) {
					t.Errorf("Open err = %v, want ErrConflict", openErr)
				}
				if !errors.Is(inspectErr, secretstore.ErrConflict) {
					t.Errorf("Inspect err = %v, want ErrConflict", inspectErr)
				}
				wantErr(t, inspectErr, "cannot be line-merged", "git checkout --ours", "git checkout --theirs", "mooctl secret")
			} else {
				if errors.Is(openErr, secretstore.ErrConflict) || errors.Is(inspectErr, secretstore.ErrConflict) {
					t.Errorf("unexpected ErrConflict: open=%v inspect=%v", openErr, inspectErr)
				}
			}
		})
	}
}

func TestStrictFormatRefusals(t *testing.T) {
	alice := newOperator(t, "alice")
	validPath := initStore(t, alice, map[string]secretstore.Secret{"A": {Value: "1"}})
	validRaw, _ := os.ReadFile(validPath)
	validFile := readStoreFile(t, validPath)

	cases := []struct {
		name    string
		content string
		want    string
	}{
		{"unknown field", string(validRaw) + "extra_field: true\n", "not found"},
		{"unsupported version 2", strings.Replace(string(validRaw), "version: 1", "version: 2", 1), "unsupported format version 2"},
		{"missing version", strings.Replace(string(validRaw), "version: 1\n", "", 1), "unsupported format version 0"},
		{"missing data_key", "version: 1\nrecipients:\n  - " + alice.recipient.String() + "\nsecrets: []\n", "missing data_key"},
		{"empty recipients", "version: 1\nrecipients: []\ndata_key: |\n  abc\nsecrets: []\n", "no recipients"},
		{"duplicate recipients", "version: 1\nrecipients:\n  - " + alice.recipient.String() + "\n  - " + alice.recipient.String() + "\ndata_key: |\n  abc\nsecrets: []\n", "appears more than once"},
		{"empty secret name", "version: 1\nrecipients:\n  - " + alice.recipient.String() + "\ndata_key: |\n  abc\nsecrets:\n  - name: \"\"\n    value: x\n", "no name"},
		{"missing secret value", "version: 1\nrecipients:\n  - " + alice.recipient.String() + "\ndata_key: |\n  abc\nsecrets:\n  - name: A\n", "no value"},
		{"duplicate secret name", "version: 1\nrecipients:\n  - " + alice.recipient.String() + "\ndata_key: |\n  abc\nsecrets:\n  - name: A\n    value: " + validFile.Secrets[0].Value + "\n  - name: A\n    value: " + validFile.Secrets[0].Value + "\n", "appears more than once"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := storePath(t)
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := secretstore.Inspect(path)
			wantErr(t, err, tc.want)
			_, err = secretstore.Open(path, alice.identity)
			wantErr(t, err, tc.want)
		})
	}
}

func TestCacheDirLockingPermissionsSymlinkAndFailClosed(t *testing.T) {
	alice := newOperator(t, "alice")
	realDir := t.TempDir()
	cacheDir := filepath.Join(t.TempDir(), "cache")
	storeFile := filepath.Join(realDir, "secrets.staging.enc.yaml")

	s, err := secretstore.Init(storeFile, alice.recipient)
	if err != nil {
		t.Fatal(err)
	}
	s.SetCacheDir(cacheDir)
	if err := s.Put("K", secretstore.Secret{Value: "v1"}); err != nil {
		t.Fatal(err)
	}
	save(t, s)

	// No lock file next to the store.
	entries, err := os.ReadDir(realDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "secrets.staging.enc.yaml" {
		t.Fatalf("store dir entries = %v, want only store file", entries)
	}

	// Lock file exists at <cacheDir>/moostack/locks/<sha256(canonical)>.lock with 0700 dir and 0600 file.
	canonicalParent, err := filepath.EvalSymlinks(realDir)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(filepath.Join(canonicalParent, "secrets.staging.enc.yaml")))
	locksDir := filepath.Join(cacheDir, "moostack", "locks")
	lockFile := filepath.Join(locksDir, hex.EncodeToString(sum[:])+".lock")

	dirInfo, err := os.Stat(locksDir)
	if err != nil {
		t.Fatal(err)
	}
	fileInfo, err := os.Stat(lockFile)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if got := dirInfo.Mode().Perm(); got != 0o700 {
			t.Errorf("locks dir mode = %04o, want 0700", got)
		}
		if got := fileInfo.Mode().Perm(); got != 0o600 {
			t.Errorf("lock file mode = %04o, want 0600", got)
		}
	}

	// Saving through a symlinked parent directory uses the exact same lock file.
	linkDir := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	sViaLink := open(t, filepath.Join(linkDir, "secrets.staging.enc.yaml"), alice)
	sViaLink.SetCacheDir(cacheDir)
	if err := sViaLink.Put("K", secretstore.Secret{Value: "v2"}); err != nil {
		t.Fatal(err)
	}
	save(t, sViaLink)
	lockEntries, err := os.ReadDir(locksDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(lockEntries) != 1 {
		t.Errorf("locks dir has %d files after symlink save, want 1", len(lockEntries))
	}

	// Fail closed when no user cache dir is available (never falls back to /tmp).
	if runtime.GOOS == "linux" {
		t.Setenv("XDG_CACHE_HOME", "")
		t.Setenv("HOME", "")
		sNoCache := open(t, storeFile, alice)
		if err := sNoCache.Put("K", secretstore.Secret{Value: "v3"}); err != nil {
			t.Fatal(err)
		}
		err := sNoCache.Save()
		wantErr(t, err, "cache directory")
	}
}

func FuzzParseRecipient(f *testing.F) {
	ageOp := newAgeOperator(&testing.T{}, "ci")
	sshOp := newOperator(&testing.T{}, "alice@laptop")
	for _, seed := range []string{
		"", " ", "age1", "age1pq1abc", ageOp.recipient.String(), ageOp.recipient.ID(),
		ageOp.recipient.ID() + " ", ageOp.recipient.ID() + " a\nb",
		sshOp.recipient.String(), "ssh-ed25519 invalid", "ssh-dss AAAA",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, line string) {
		r, err := secretstore.ParseRecipient(line)
		if err != nil {
			return
		}
		r2, err := secretstore.ParseRecipient(r.String())
		if err != nil {
			t.Fatalf("round-trip ParseRecipient(%q) failed: %v", r.String(), err)
		}
		if !r2.SameKey(r) || r2.String() != r.String() {
			t.Fatalf("round-trip mismatch: %q vs %q", r.String(), r2.String())
		}
	})
}

func FuzzConflictScanner(f *testing.F) {
	for _, seed := range []string{
		"", "<<<<<<< HEAD\n=======\n>>>>>>> main\n", "<<<<<<<\n>>>>>>>\n",
		"  <<<<<<<\n  >>>>>>>\n", "version: 1\n", "<<<<<<<\r\n>>>>>>>\r\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "s.enc.yaml")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		_, _ = secretstore.Inspect(path)
		// Property: column-0 7-char conflict pair always triggers ErrConflict.
		s := string(data)
		hasStart := strings.HasPrefix(s, "<<<<<<< ") || strings.HasPrefix(s, "<<<<<<<\n") || strings.Contains(s, "\n<<<<<<< ") || strings.Contains(s, "\n<<<<<<<\n")
		hasEnd := strings.HasPrefix(s, ">>>>>>> ") || strings.HasPrefix(s, ">>>>>>>\n") || strings.Contains(s, "\n>>>>>>> ") || strings.Contains(s, "\n>>>>>>>\n")
		if hasStart && hasEnd {
			if _, err := secretstore.Inspect(path); !errors.Is(err, secretstore.ErrConflict) {
				t.Fatalf("Inspect(%q) = %v, want ErrConflict", s, err)
			}
		}
	})
}

func TestFindRecipientEmptyDualKeyControlCharsAndLeadingSpace(t *testing.T) {
	ageNoComment := newAgeOperator(t, "")
	sshOp := newOperator(t, "alice@laptop")
	path := storePath(t)
	s, err := secretstore.Init(path, ageNoComment.recipient, sshOp.recipient)
	if err != nil {
		t.Fatal(err)
	}

	// Empty and whitespace queries must never match uncommented recipients.
	for _, q := range []string{"", " ", "\t"} {
		if got, err := s.FindRecipient(q); !errors.Is(err, secretstore.ErrNotFound) {
			t.Errorf("FindRecipient(%q) = %v, %v; want ErrNotFound", q, got, err)
		}
	}

	// Dual-key Recipient{Key, Age} must never match SameKey or succeed in RemoveRecipient/ReplaceRecipient.
	dual := secretstore.Recipient{Key: sshOp.recipient.Key, Age: ageNoComment.recipient.Age, Comment: "dual"}
	if dual.SameKey(sshOp.recipient) || sshOp.recipient.SameKey(dual) || dual.SameKey(ageNoComment.recipient) {
		t.Error("SameKey returned true for dual-key Recipient")
	}
	if _, err := s.RemoveRecipient(dual); err == nil {
		t.Error("RemoveRecipient accepted dual-key Recipient")
	}
	carol := newAgeOperator(t, "carol")
	if _, err := s.ReplaceRecipient(dual, carol.recipient, false); err == nil {
		t.Error("ReplaceRecipient accepted dual-key old Recipient")
	}
	if _, err := s.ReplaceRecipient(ageNoComment.recipient, dual, false); err == nil {
		t.Error("ReplaceRecipient accepted dual-key replacement Recipient")
	}

	// Control characters and Unicode line breaks in comments must be refused for both SSH and age.
	for _, badComment := range []string{
		"\x1b[31mred\x1b[0m",
		"a\tb",
		"a\x00b",
		"a\x07b",
		"a\x08b",
		"a\x0bb",
		"a\x0cb",
		"a\x7fb",
		"a\u0085b",
		"a\u009b31mb",
		"a\u009db",
		"a\u2028b",
		"a\u2029b",
	} {
		if _, err := secretstore.ParseRecipient(ageNoComment.recipient.ID() + " " + badComment); err == nil {
			t.Errorf("ParseRecipient(age) accepted control/linebreak comment %q", badComment)
		}
		if _, err := secretstore.ParseRecipient(strings.TrimSuffix(sshOp.recipient.String(), " alice@laptop") + " " + badComment); err == nil {
			t.Errorf("ParseRecipient(ssh) accepted control/linebreak comment %q", badComment)
		}
	}

	// Leading space/tab on age recipient lines matches SSH behavior and preserves PQ refusal.
	for _, line := range []string{" " + ageNoComment.recipient.ID() + " ci", "\t" + ageNoComment.recipient.ID() + " ci"} {
		r, err := secretstore.ParseRecipient(line)
		if err != nil {
			t.Errorf("ParseRecipient(%q) failed: %v", line, err)
		} else if !r.SameKey(ageNoComment.recipient) || r.Comment != "ci" {
			t.Errorf("ParseRecipient(%q) = %+v", line, r)
		}
	}
	_, pqErr := secretstore.ParseRecipient(" age1pq1qpzry9x8gf2tvdw0s3jn54khce6mua7l")
	wantErr(t, pqErr, "post-quantum")
}
