package cli

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

type fakeSecretTerm struct {
	out       bytes.Buffer
	passwords []string
}

func (t *fakeSecretTerm) Write(p []byte) (int, error) { return t.out.Write(p) }
func (t *fakeSecretTerm) ReadLine() (string, error)   { return "", io.EOF }
func (t *fakeSecretTerm) ReadPassword() ([]byte, error) {
	if len(t.passwords) == 0 {
		return nil, io.EOF
	}
	p := t.passwords[0]
	t.passwords = t.passwords[1:]
	return []byte(p), nil
}
func (t *fakeSecretTerm) Close() error { return nil }

func runMooctlIO(t *testing.T, home, wd string, stdin io.Reader, term terminal.Terminal, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := Env{
		Home:      home,
		ConfigDir: filepath.Join(home, ".config"),
		CacheDir:  filepath.Join(home, ".cache"),
		Dir:       wd,
		LocalUser: "op",
		Stdin:     stdin,
		Stdout:    &out,
		Stderr:    &errOut,
		Root:      filepath.Join(home, "clusters"),
	}
	if term != nil {
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			return term, io.NopCloser(nil)
		}
	}
	err = New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
	return out.String(), errOut.String(), err
}

func TestSecretLsEmptyAndFormattedWithoutDecryption(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir()
	keyPath := filepath.Join(wd, "k.key")
	pub, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "-o", keyPath, "--comment", "alice")
	if err != nil {
		t.Fatal(err)
	}
	pub = strings.TrimSpace(pub)

	store := "secrets.staging.enc.yaml"
	if _, stderr, err := runMooctlSplit(t, home, wd, "secret", "init", store, "--recipient", pub); err != nil {
		t.Fatalf("init: %v\n%s", err, stderr)
	}

	// Empty store prints nothing on stdout and exits 0, with no keys configured.
	emptyHome := newHome(t)
	stdout, stderr, err := runMooctlSplit(t, emptyHome, wd, "secret", "ls", store)
	if err != nil {
		t.Fatalf("ls empty: %v\n%s", err, stderr)
	}
	if stdout != "" || stderr != "" {
		t.Errorf("empty ls stdout=%q stderr=%q, want both empty", stdout, stderr)
	}

	// Populate manual, generated (default & explicit length, uuid), and rotate=true secrets.
	if _, stderr, err := runMooctlIO(t, home, wd, strings.NewReader("manual-val\n"), nil, "--key", keyPath, "secret", "set", store, "API_KEY"); err != nil {
		t.Fatalf("set API_KEY: %v\n%s", err, stderr)
	}
	if _, stderr, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "set", store, "DB_PASS", "--generate", "password"); err != nil {
		t.Fatalf("set DB_PASS: %v\n%s", err, stderr)
	}
	if _, stderr, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "set", store, "HEX_TOK", "--generate", "hex", "--length", "16"); err != nil {
		t.Fatalf("set HEX_TOK: %v\n%s", err, stderr)
	}
	if _, stderr, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "set", store, "B64_TOK", "--generate", "base64"); err != nil {
		t.Fatalf("set B64_TOK: %v\n%s", err, stderr)
	}
	if _, stderr, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "set", store, "REQ_ID", "--generate", "uuid"); err != nil {
		t.Fatalf("set REQ_ID: %v\n%s", err, stderr)
	}
	// Mark generated secrets for rotation by adding and removing a 2nd recipient.
	other, _ := secretstore.GenerateAgeKey("other")
	if _, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "recipients", "add", store, other.Recipient.String()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "recipients", "rm", store, "other"); err != nil {
		t.Fatal(err)
	}

	// ls succeeds with ZERO private keys (emptyHome has neither keys.txt nor ~/.ssh).
	stdout, stderr, err = runMooctlSplit(t, emptyHome, wd, "secret", "ls", store)
	if err != nil {
		t.Fatalf("ls without keys: %v\n%s", err, stderr)
	}
	if stderr != "" {
		t.Errorf("unexpected stderr: %q", stderr)
	}
	want := strings.Join([]string{
		"API_KEY  -",
		"DB_PASS  password(32)  rotate",
		"HEX_TOK  hex(16)       rotate",
		"B64_TOK  base64(32)    rotate",
		"REQ_ID   uuid          rotate",
	}, "\n") + "\n"
	if stdout != want {
		t.Errorf("ls stdout:\n%s\nwant:\n%s", stdout, want)
	}
}

func TestSecretGetSetUnsetAllModesAndGuardrails(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir()
	keyPath := filepath.Join(wd, "k.key")
	pub, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "-o", keyPath, "--comment", "alice")
	if err != nil {
		t.Fatal(err)
	}
	pub = strings.TrimSpace(pub)
	store := "app.enc.yaml"
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "init", store, "--recipient", pub); err != nil {
		t.Fatal(err)
	}

	// 1. 3rd positional arg refused with explicit argv policy message.
	_, _, err = runMooctlIO(t, home, wd, nil, nil, "--key", keyPath, "secret", "set", store, "K", "leaked-on-argv")
	if err == nil || !strings.Contains(err.Error(), "never passed on the command line") {
		t.Fatalf("3rd arg set err = %v, want argv refusal", err)
	}

	// 2. Piped stdin strips single trailing \r\n or \n by default; --raw preserves verbatim.
	if _, stderr, err := runMooctlIO(t, home, wd, strings.NewReader("line1\nline2\r\n"), nil, "--key", keyPath, "secret", "set", store, "STRIPPED"); err != nil {
		t.Fatalf("set STRIPPED: %v\n%s", err, stderr)
	}
	got, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "get", store, "STRIPPED")
	if err != nil || got != "line1\nline2" {
		t.Errorf("get STRIPPED = %q, %v; want %q", got, err, "line1\nline2")
	}

	if _, stderr, err := runMooctlIO(t, home, wd, strings.NewReader("verbatim\r\n\n"), nil, "--key", keyPath, "secret", "set", store, "RAW_VAL", "--raw"); err != nil {
		t.Fatalf("set RAW_VAL: %v\n%s", err, stderr)
	}
	got, _, err = runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "get", store, "RAW_VAL")
	if err != nil || got != "verbatim\r\n\n" {
		t.Errorf("get RAW_VAL = %q, %v; want %q", got, err, "verbatim\r\n\n")
	}

	// 3. Empty value refused on both piped and interactive TTY input.
	if _, _, err := runMooctlIO(t, home, wd, strings.NewReader("\n"), nil, "--key", keyPath, "secret", "set", store, "EMPTY"); err == nil {
		t.Error("piped empty value succeeded")
	}
	emptyTerm := &fakeSecretTerm{passwords: []string{""}}
	if _, _, err := runMooctlIO(t, home, wd, nil, emptyTerm, "--key", keyPath, "secret", "set", store, "EMPTY"); err == nil {
		t.Error("interactive empty value succeeded")
	}

	// 4. Interactive TTY prompts with hidden input and stores value.
	term := &fakeSecretTerm{passwords: []string{"tty-secret-%$1"}}
	if _, stderr, err := runMooctlIO(t, home, wd, nil, term, "--key", keyPath, "secret", "set", store, "TTY_KEY"); err != nil {
		t.Fatalf("interactive set: %v\n%s", err, stderr)
	}
	if !strings.Contains(term.out.String(), "Value for TTY_KEY: ") {
		t.Errorf("prompt = %q, want 'Value for TTY_KEY: '", term.out.String())
	}
	got, _, err = runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "get", store, "TTY_KEY")
	if err != nil || got != "tty-secret-%$1" {
		t.Errorf("get TTY_KEY = %q, %v", got, err)
	}

	// 5. 1 MiB ceiling: exact 1 MiB accepted, 1 MiB + 1 byte refused without echoing value.
	exact1MiB := strings.Repeat("A", 1<<20)
	if _, stderr, err := runMooctlIO(t, home, wd, strings.NewReader(exact1MiB), nil, "--key", keyPath, "secret", "set", store, "MAX_OK", "--raw"); err != nil {
		t.Fatalf("1 MiB set failed: %v\n%s", err, stderr)
	}
	over1MiB := "SECRET_SENTINEL_" + strings.Repeat("B", 1<<20)
	_, _, err = runMooctlIO(t, home, wd, strings.NewReader(over1MiB), nil, "--key", keyPath, "secret", "set", store, "TOO_BIG", "--raw")
	if err == nil || !strings.Contains(err.Error(), "1 MiB") || strings.Contains(err.Error(), "SECRET_SENTINEL_") {
		t.Errorf("over 1 MiB err = %v", err)
	}

	// 6. Invalid --generate / --length / --charset / --raw flag combinations refused.
	for _, bad := range [][]string{
		{"--key", keyPath, "secret", "set", store, "X", "--length", "16"},
		{"--key", keyPath, "secret", "set", store, "X", "--charset", "abc"},
		{"--key", keyPath, "secret", "set", store, "X", "--generate", "hex", "--raw"},
		{"--key", keyPath, "secret", "set", store, "X", "--generate", "bogus"},
	} {
		if _, _, err := runMooctlIO(t, home, wd, strings.NewReader("v"), nil, bad...); err == nil {
			t.Errorf("expected error for %v", bad)
		}
	}

	// 7. --generate ignores stdin; manual set over generated secret clears generate+rotate and prints note.
	if _, stderr, err := runMooctlIO(t, home, wd, strings.NewReader("ignored-stdin"), nil, "--key", keyPath, "secret", "set", store, "GEN", "--generate", "password", "--length", "12", "--charset", "abcdef"); err != nil {
		t.Fatalf("set --generate: %v\n%s", err, stderr)
	}
	genVal, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "get", store, "GEN")
	if err != nil || len(genVal) != 12 || genVal == "ignored-stdin" {
		t.Errorf("generated value = %q, %v", genVal, err)
	}
	_, stderr, err := runMooctlIO(t, home, wd, strings.NewReader("manual-override\n"), nil, "--key", keyPath, "secret", "set", store, "GEN")
	if err != nil {
		t.Fatalf("manual overwrite of generated: %v\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "cleared generate settings") {
		t.Errorf("expected note about clearing generate settings, stderr = %q", stderr)
	}
	meta, err := secretstore.Inspect(filepath.Join(wd, store))
	if err != nil {
		t.Fatal(err)
	}
	for _, sec := range meta.Secrets {
		if sec.Name == "GEN" && (sec.Generate != nil || sec.Rotate) {
			t.Errorf("GEN still has generate=%v rotate=%v", sec.Generate, sec.Rotate)
		}
	}

	// 8. get missing secret returns ErrNotFound.
	if _, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "get", store, "NO_SUCH"); !errors.Is(err, secretstore.ErrNotFound) {
		t.Errorf("get missing err = %v, want ErrNotFound", err)
	}

	// 9. unset missing returns ErrNotFound; unset CAN remove every secret including the last one!
	if _, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "unset", store, "NO_SUCH"); !errors.Is(err, secretstore.ErrNotFound) {
		t.Errorf("unset missing err = %v, want ErrNotFound", err)
	}
	for _, name := range []string{"STRIPPED", "RAW_VAL", "TTY_KEY", "MAX_OK", "GEN"} {
		stdout, stderr, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "unset", store, name)
		if err != nil {
			t.Fatalf("unset %s: %v\n%s", name, err, stderr)
		}
		if !strings.Contains(stdout, "Removed "+name+" from "+store) {
			t.Errorf("unset stdout = %q", stdout)
		}
	}
	lsOut, _, err := runMooctlSplit(t, home, wd, "secret", "ls", store)
	if err != nil || lsOut != "" {
		t.Errorf("after unsetting all secrets, ls = %q, %v", lsOut, err)
	}
}

func TestSecretGetAndSetDevNullNotTreatedAsTTY(t *testing.T) {
	home := t.TempDir()
	wd := t.TempDir()
	keyPath := sshKey(t, t.TempDir())
	store := "secrets.enc.yaml"

	if _, _, err := runMooctlSplit(t, home, wd, "--key", keyPath, "secret", "init", store); err != nil {
		t.Fatal(err)
	}

	// Opening /dev/null as stdin must NOT enter interactive TTY mode; it reads
	// empty stdin and refuses empty values.
	devNullIn, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer devNullIn.Close()

	var stdout, stderr bytes.Buffer
	env := Env{
		Home:      home,
		ConfigDir: filepath.Join(home, ".config"),
		CacheDir:  filepath.Join(home, ".cache"),
		Dir:       wd,
		Stdin:     devNullIn,
		Stdout:    &stdout,
		Stderr:    &stderr,
		Terminal: func(func(int)) (terminal.Terminal, io.Closer) {
			return &fakeSecretTerm{passwords: []string{"should-not-prompt"}}, io.NopCloser(nil)
		},
		Exit: func(int) {},
	}
	err = New(env).Run(t.Context(), []string{"mooctl", "--key", keyPath, "secret", "set", store, "EMPTY_DEVNULL"})
	if err == nil || !strings.Contains(err.Error(), "cannot be empty") {
		t.Fatalf("set with /dev/null stdin = %v, want empty-value refusal without TTY prompt", err)
	}

	// Set a secret without trailing newline, then verify get with /dev/null
	// stdout does not treat /dev/null as a TTY.
	if _, _, err := runMooctlIO(t, home, wd, strings.NewReader("raw-no-nl"), nil, "--key", keyPath, "secret", "set", store, "NO_NL"); err != nil {
		t.Fatal(err)
	}
	devNullOut, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer devNullOut.Close()
	env.Stdin = strings.NewReader("")
	env.Stdout = devNullOut
	env.Stderr = &bytes.Buffer{}
	if err := New(env).Run(t.Context(), []string{"mooctl", "--key", keyPath, "secret", "get", store, "NO_NL"}); err != nil {
		t.Fatalf("get to /dev/null: %v", err)
	}
	if isTerminal(devNullIn) || isTerminal(devNullOut) {
		t.Error("isTerminal returned true for /dev/null")
	}
}

func TestSecretOutputsGolden(t *testing.T) {
	home := t.TempDir()
	wd := t.TempDir()
	aliceKey := sshKey(t, t.TempDir())
	bobKey := filepath.Join(t.TempDir(), "bob.key")
	bobPubOut, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "-o", bobKey, "--comment", "bob-ci")
	if err != nil {
		t.Fatal(err)
	}
	bobPub := strings.TrimSpace(bobPubOut)
	bobID := strings.Fields(bobPub)[0]

	aliceRec, err := secretstore.ReadRecipient(aliceKey + ".pub")
	if err != nil {
		t.Fatal(err)
	}
	norm := func(s string) string {
		s = strings.ReplaceAll(s, aliceRec.ID(), "SHA256:<alice-fp-padded-to-43-characters-00000000>")
		s = strings.ReplaceAll(s, bobID, "age1<bob-age-public-key-padded-to-62-characters-00000000000000>")
		s = strings.ReplaceAll(s, wd, "<dir>")
		return s
	}

	store := "secrets.prod.enc.yaml"
	if _, _, err := runMooctlSplit(t, home, wd, "secret", "init", store, "--recipient", aliceKey+".pub", "--recipient", bobPub); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlIO(t, home, wd, strings.NewReader("manual-val\n"), nil, "--key", aliceKey, "secret", "set", store, "API_KEY"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "--key", aliceKey, "secret", "set", store, "DB_PASS", "--generate", "password", "--length", "32"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "--key", aliceKey, "secret", "set", store, "SESSION_ID", "--generate", "uuid"); err != nil {
		t.Fatal(err)
	}
	// Removing bob marks generated secrets with rotate: true.
	if _, _, err := runMooctlSplit(t, home, wd, "--key", aliceKey, "secret", "recipients", "rm", store, "bob-ci"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "--key", aliceKey, "secret", "recipients", "add", store, bobPub); err != nil {
		t.Fatal(err)
	}

	lsOut, lsErr, err := runMooctlSplit(t, home, wd, "secret", "ls", store)
	if err != nil || lsErr != "" {
		t.Fatalf("ls: err=%v stderr=%q", err, lsErr)
	}
	golden(t, "secret-ls.golden", lsOut)

	recOut, recErr, err := runMooctlSplit(t, home, wd, "--key", aliceKey, "secret", "recipients", "ls", store)
	if err != nil || recErr != "" {
		t.Fatalf("recipients ls: err=%v stderr=%q", err, recErr)
	}
	golden(t, "secret-recipients-ls.golden", norm(recOut))

	unvOut, unvErr, err := runMooctlSplit(t, home, wd, "secret", "recipients", "ls", "--unverified", store)
	if err != nil {
		t.Fatalf("recipients ls --unverified: %v", err)
	}
	golden(t, "secret-recipients-ls-unverified.golden", "stdout:\n"+norm(unvOut)+"stderr:\n"+norm(unvErr))

	// Refusals: git conflict markers and MOOCTL_KEY + MOOCTL_KEY_FILE conflict.
	conflictPath := filepath.Join(wd, "conflict.enc.yaml")
	if err := os.WriteFile(conflictPath, []byte("<<<<<<< HEAD\nversion: 1\n=======\nversion: 1\n>>>>>>> main\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var refusals strings.Builder
	_, _, conflictErr := runMooctlSplit(t, home, wd, "secret", "ls", "conflict.enc.yaml")
	refusals.WriteString("$ mooctl secret ls conflict.enc.yaml\n")
	refusals.WriteString(norm(conflictErr.Error()) + "\n\n")

	t.Setenv("MOOCTL_KEY_FILE", aliceKey)
	t.Setenv("MOOCTL_KEY", "AGE-SECRET-KEY-TEST")
	_, _, keyConflictErr := runMooctlSplit(t, home, wd, "secret", "view", store)
	refusals.WriteString("$ MOOCTL_KEY_FILE=... MOOCTL_KEY=... mooctl secret view secrets.prod.enc.yaml\n")
	refusals.WriteString(norm(keyConflictErr.Error()) + "\n")

	golden(t, "secret-refusals.golden", refusals.String())
}

func FuzzReadSecretValue(f *testing.F) {
	for _, seed := range []string{"", "\n", "\r\n", "abc\n", "abc\r\n", "a\nb\n", "raw\r\n\n"} {
		f.Add(seed, false)
		f.Add(seed, true)
	}
	f.Fuzz(func(t *testing.T, in string, raw bool) {
		got, err := readSecretValue(Env{Stdin: strings.NewReader(in)}, nil, "K", raw)
		if len(in) > maxSecretStdinBytes {
			if err == nil {
				t.Fatalf("accepted %d bytes (> %d)", len(in), maxSecretStdinBytes)
			}
			return
		}
		if err != nil {
			t.Fatalf("unexpected error for %d bytes: %v", len(in), err)
		}
		if raw {
			if got != in {
				t.Fatalf("raw mode modified bytes: got %q, want %q", got, in)
			}
			return
		}
		want := in
		if strings.HasSuffix(want, "\r\n") {
			want = strings.TrimSuffix(want, "\r\n")
		} else {
			want = strings.TrimSuffix(want, "\n")
		}
		if got != want {
			t.Fatalf("default mode mismatch: got %q, want %q", got, want)
		}
	})
}
