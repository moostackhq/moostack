//go:build unix

package secretedit_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"filippo.io/age/agessh"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/secretedit"
	"github.com/moostackhq/moostack/internal/secretstore"
)

func newStore(t *testing.T, secrets map[string]secretstore.Secret) *secretstore.Store {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := ssh.NewPublicKey(private.Public())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "secrets.enc.yaml")
	s, err := secretstore.Init(path, secretstore.Recipient{Key: pub, Comment: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range slices.Sorted(maps.Keys(secrets)) {
		if err := s.Put(name, secrets[name]); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}
	id, err := agessh.NewEd25519Identity(private)
	if err != nil {
		t.Fatal(err)
	}
	if secrets != nil {
		breakValues(t, path, secrets)
	}
	s, err = secretstore.Open(path, id)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// breakValues makes the value of every secret whose value is "broken"
// impossible to decrypt.
func breakValues(t *testing.T, path string, secrets map[string]secretstore.Secret) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for name, secret := range secrets {
		if secret.Value != "broken" {
			continue
		}
		re := regexp.MustCompile(`(?m)(^  - name: ` + regexp.QuoteMeta(name) + `\n(?:    .*\n)*?    value: ).*$`)
		data = re.ReplaceAll(data, []byte("${1}enc:v1:0000000000000000:AAAA"))
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// edit runs Edit on s, with an editor that replaces the file with text.
// There is no terminal, so an edit that isn't valid fails.
func edit(t *testing.T, s *secretstore.Store, text string) (secretedit.Result, error) {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join(dir, "text")
	if err := os.WriteFile(src, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "editor")
	if err := os.WriteFile(script, []byte("#!/bin/sh\ncat '"+src+"' > \"$1\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VISUAL", "")
	t.Setenv("EDITOR", script)
	return secretedit.Edit(s, secretedit.Options{Errors: &strings.Builder{}, Exit: func(int) { t.Error("Edit exited") }})
}

// wantRefused fails unless err is an error containing want and s is
// unchanged, holding only names.
func wantRefused(t *testing.T, err error, want string, s *secretstore.Store, names ...string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("got %v, want an error containing %q", err, want)
	}
	if got := s.Names(); strings.Join(got, ",") != strings.Join(names, ",") {
		t.Errorf("secrets are %v, want %v", got, names)
	}
}

func TestEditRefusesASecondDocument(t *testing.T) {
	for name, text := range map[string]string{
		"after a mapping":        "a:\n  value: x\n---\nb:\n  value: y\n",
		"after an empty one":     "---\n---\nb:\n  value: y\n",
		"after an explicit null": "~\n---\nb:\n  value: y\n",
	} {
		t.Run(name, func(t *testing.T) {
			s := newStore(t, nil)

			_, err := edit(t, s, text)

			wantRefused(t, err, "one YAML document", s)
		})
	}
}

func TestEditRefusesNamesThatArentPlainStrings(t *testing.T) {
	for name, text := range map[string]string{
		"merge key": "<<: {b: {value: x}}\n",
		"null":      "~: {value: x}\n",
		"number":    "123: {value: x}\n",
		"list":      "? [x]\n: {value: y}\n",
	} {
		t.Run(name, func(t *testing.T) {
			s := newStore(t, nil)

			_, err := edit(t, s, text)

			wantRefused(t, err, "plain name", s)
		})
	}
}

func TestEditTakesAQuotedName(t *testing.T) {
	s := newStore(t, nil)

	if _, err := edit(t, s, "\"123\": {value: x}\n\"<<\": {value: y}\n"); err != nil {
		t.Fatal(err)
	}

	if got := s.Names(); strings.Join(got, ",") != "123,<<" {
		t.Errorf("secrets are %v", got)
	}
}

func TestEditRefusesRemovingEveryReadableSecret(t *testing.T) {
	s := newStore(t, map[string]secretstore.Secret{"a": {Value: "one"}, "b": {Value: "broken"}})

	_, err := edit(t, s, "# nothing\n")

	wantRefused(t, err, "leaves no secret that can be read", s, "a", "b")
}

func TestEditRefusesRemovingTheLastReadableSecretBesideABrokenOne(t *testing.T) {
	s := newStore(t, map[string]secretstore.Secret{"ca": {Value: "key"}, "b": {Value: "broken"}})

	_, err := edit(t, s, "b:\n  value: \"\"\n")

	wantRefused(t, err, "leaves no secret that can be read", s, "b", "ca")
}

func TestEditAcceptsATrailingEmptyDocument(t *testing.T) {
	s := newStore(t, nil)

	if _, err := edit(t, s, "a:\n  value: x\n---\n"); err != nil {
		t.Fatal(err)
	}

	if got := s.Names(); len(got) != 1 || got[0] != "a" {
		t.Errorf("secrets are %v", got)
	}
}

func TestEditRemovesTheLastUnreadableSecret(t *testing.T) {
	s := newStore(t, map[string]secretstore.Secret{"b": {Value: "broken"}})

	result, err := edit(t, s, "# nothing\n")

	if err != nil || !result.Changed {
		t.Fatalf("got %+v, %v; want b removed", result, err)
	}
	if got := s.Names(); len(got) != 0 {
		t.Errorf("secrets are %v, want none", got)
	}
}

func TestViewFailsOnAnUnreadableValue(t *testing.T) {
	s := newStore(t, map[string]secretstore.Secret{"a": {Value: "one"}, "b": {Value: "broken"}})

	_, err := secretedit.View(s)

	if !errors.Is(err, secretedit.ErrUnreadable) || !strings.Contains(err.Error(), `secret "b"`) {
		t.Errorf("got %v, want ErrUnreadable naming b", err)
	}
}

func TestEditRefusesUnhashableKeyBesideMergeKey(t *testing.T) {
	for name, text := range map[string]string{
		"top-level list key":      "? [a]: x\n<<: {}\n",
		"top-level map key":       "? {a: b}: x\n<<: {}\n",
		"nested list key":         "foo:\n  ? [a]: x\n  <<: {}\n",
		"nested map key":          "foo:\n  ? {a: b}: x\n  <<: {}\n",
		"nested under generate":   "foo:\n  generate:\n    ? [a]: x\n    <<: {}\n",
	} {
		t.Run(name, func(t *testing.T) {
			s := newStore(t, nil)

			_, err := edit(t, s, text)

			if err == nil {
				t.Errorf("Edit accepted %q", text)
			}
			if got := s.Names(); len(got) != 0 {
				t.Errorf("secrets are %v, want none", got)
			}
		})
	}
}

func TestViewAndEditRoundTripLeadingNewlineValues(t *testing.T) {
	for name, val := range map[string]string{
		"leading newline":  "\nhello\n",
		"double newline":   "\n\nhello\n\n",
		"only newline":     "\n",
		"leading indented": "\n  indented\nline2",
	} {
		t.Run(name, func(t *testing.T) {
			s := newStore(t, map[string]secretstore.Secret{"k": {Value: val}})
			view, err := secretedit.View(s)
			if err != nil {
				t.Fatalf("View: %v", err)
			}
			res, err := edit(t, s, string(view))
			if err != nil {
				t.Fatalf("Edit: %v\nyaml:\n%s", err, view)
			}
			if res.Changed {
				t.Errorf("round-tripping unchanged view marked store changed\nyaml:\n%s", view)
			}
			got, err := s.Get("k")
			if err != nil {
				t.Fatal(err)
			}
			if got.Value != val {
				t.Errorf("value = %q, want %q", got.Value, val)
			}
		})
	}
}

func TestViewAndEditRoundTripBinarySettingsAndRotate(t *testing.T) {
	s := newStore(t, map[string]secretstore.Secret{
		"bin": {Value: "\xff\xfe"},
		"pw": {
			Value:    "secret",
			Generate: &secretstore.Generate{Type: "password", Length: 24, Charset: "a,b:{}[]\t\n"},
			Rotate:   true,
		},
		"<<": {Value: "merge-key-name"},
	})
	view, err := secretedit.View(s)
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	res, err := edit(t, s, string(view))
	if err != nil {
		t.Fatalf("Edit: %v\nyaml:\n%s", err, view)
	}
	if res.Changed {
		t.Errorf("round-tripping unchanged view marked store changed\nyaml:\n%s", view)
	}
	for name, want := range map[string]secretstore.Secret{
		"bin": {Value: "\xff\xfe"},
		"pw":  {Value: "secret", Generate: &secretstore.Generate{Type: "password", Length: 24, Charset: "a,b:{}[]\t\n"}, Rotate: true},
		"<<":  {Value: "merge-key-name"},
	} {
		got, err := s.Get(name)
		if err != nil {
			t.Fatalf("Get(%q): %v", name, err)
		}
		if !got.Equal(want) {
			t.Errorf("%q = %+v (gen %+v), want %+v", name, got, got.Generate, want)
		}
	}
}

func TestEditUsesSecretsYAMLTempFileWithRestrictedPermissions(t *testing.T) {
	s := newStore(t, map[string]secretstore.Secret{"API_KEY": {Value: "top-secret"}})
	dir := t.TempDir()
	capture := filepath.Join(dir, "path.txt")
	script := filepath.Join(dir, "editor")
	body := "#!/bin/sh\nprintf '%s\\n' \"$1\" > '" + capture + "'\nls -ld \"$1\" >> '" + capture + "'\nls -ld \"$(dirname \"$1\")\" >> '" + capture + "'\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VISUAL", "")
	t.Setenv("EDITOR", script)
	if _, err := secretedit.Edit(s, secretedit.Options{Errors: &strings.Builder{}, Exit: func(int) { t.Error("Edit exited") }}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(capture)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 3 {
		t.Fatalf("captured %q, want 3 lines", string(raw))
	}
	if filepath.Base(lines[0]) != "secrets.yaml" {
		t.Errorf("temp file basename = %q, want secrets.yaml", filepath.Base(lines[0]))
	}
	if !strings.HasPrefix(lines[1], "-rw-------") {
		t.Errorf("temp file listing = %q, want mode -rw-------", lines[1])
	}
	if !strings.HasPrefix(lines[2], "drwx------") {
		t.Errorf("temp dir listing = %q, want mode drwx------", lines[2])
	}
	if _, err := os.Stat(filepath.Dir(lines[0])); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("temp dir %s still exists after Edit: %v", filepath.Dir(lines[0]), err)
	}
}
