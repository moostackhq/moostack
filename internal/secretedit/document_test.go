package secretedit

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func FuzzParse(f *testing.F) {
	for _, seed := range []string{
		"", "# nothing\n", "a:\n  value: x\n", "a:\n  value: x\n---\n",
		"a:\n  value: x\n---\nb:\n  value: y\n",
		"? [a]: x\n<<: {}\n", "? {a: b}: x\n<<: {}\n",
		"foo:\n  ? [a]: x\n  <<: {}\n", "foo:\n  generate:\n    ? [a]: x\n    <<: {}\n",
		"foo:\n  <<: { ? [a]: x }\n", "foo: &a\n  <<: *a\n",
		"\"123\": {value: x}\n\"<<\": {value: y}\n",
		"a:\n  value: |\n\n    hello\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		parsed, err := parse(data)
		if err != nil {
			return
		}
		var stored []storedSecret
		for _, ns := range parsed {
			stored = append(stored, storedSecret{namedSecret: ns})
		}
		rendered, err := render(stored)
		if err != nil {
			t.Fatalf("render failed after parse succeeded on %q: %v", data, err)
		}
		again, err := parse(rendered)
		if err != nil {
			t.Fatalf("parse failed on rendered YAML:\n%s\nerr: %v", rendered, err)
		}
		if len(again) != len(parsed) {
			t.Fatalf("round-trip count %d != %d", len(again), len(parsed))
		}
		for i := range parsed {
			if again[i].name != parsed[i].name || !again[i].secret.Equal(parsed[i].secret) {
				t.Fatalf("round-trip mismatch at %d: got %+v, want %+v", i, again[i], parsed[i])
			}
		}
	})
}

func TestRenderUnreadableSecretCommentRoundTrips(t *testing.T) {
	rendered, err := render([]storedSecret{
		{
			namedSecret: namedSecret{
				name:   "broken",
				secret: secretstore.Secret{Generate: &secretstore.Generate{Type: "password", Length: 24}, Rotate: true},
			},
			err: errors.New("can't decrypt"),
		},
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	if !strings.Contains(string(rendered), "can't decrypt") {
		t.Errorf("missing error comment in:\n%s", rendered)
	}
	got, err := parse(rendered)
	if err != nil {
		t.Fatalf("parse: %v\nyaml:\n%s", err, rendered)
	}
	if len(got) != 1 || got[0].name != "broken" || !got[0].secret.Rotate || got[0].secret.Generate == nil || got[0].secret.Generate.Length != 24 {
		t.Fatalf("got %+v", got)
	}
}

func FuzzRenderParseRoundTrip(f *testing.F) {
	for _, seed := range []struct {
		name, val, charset string
		length             int
		rotate             bool
	}{
		{"db_password", "hunter2", "", 0, false},
		{"leading_nl", "\nhello\n", "abc", 16, true},
		{"only_nl", "\n", "", 0, false},
		{"indented", "  line1\nline2", "a,b:{}[]", 24, true},
		{"123", "yes", "", 0, false},
		{"<<", "null", "", 0, false},
		{"\t\n", "\t\n", "\t\n", 16, true},
		{"bin", "\xff\xfe", "", 0, false},
	} {
		f.Add(seed.name, seed.val, seed.charset, seed.length, seed.rotate)
	}
	f.Fuzz(func(t *testing.T, name, val, charset string, length int, rotate bool) {
		if name == "" || !utf8.ValidString(name) {
			return
		}
		want := secretstore.Secret{Value: val, Rotate: rotate}
		if g := (&secretstore.Generate{Type: "password", Length: length, Charset: charset}); utf8.ValidString(charset) && g.Check() == nil {
			want.Generate = g
		}
		rendered, err := render([]storedSecret{{namedSecret: namedSecret{name: name, secret: want}}})
		if err != nil {
			t.Fatalf("render(%q, %q): %v", name, val, err)
		}
		got, err := parse(rendered)
		if err != nil {
			t.Fatalf("parse(render(%q, %q)): %v\nyaml:\n%s", name, val, err, rendered)
		}
		if len(got) != 1 || got[0].name != name || !got[0].secret.Equal(want) {
			t.Fatalf("round-trip mismatch: got %+v, want name=%q secret=%+v\nyaml:\n%s", got, name, want, rendered)
		}
	})
}
