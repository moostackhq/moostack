package tui

import (
	"bytes"
	"os"
	"testing"
)

func TestStyleAppliesANSIAndUTF8ByOptions(t *testing.T) {
	t.Parallel()
	plain := NewStyle(Options{})
	if got := plain.Bold("x") + plain.Dim("y") + plain.Green("g") + plain.Red("r") + plain.Yellow("w"); got != "xygrw" {
		t.Errorf("plain colors = %q, want %q", got, "xygrw")
	}
	if got := plain.OK() + plain.Bad() + plain.Idle(); got != "+!-" {
		t.Errorf("plain marks = %q, want %q", got, "+!-")
	}
	if want := (TreeChars{Tee: "|- ", End: "`- ", Bar: "|  ", Space: "   "}); plain.Tree() != want {
		t.Errorf("plain tree = %+v, want %+v", plain.Tree(), want)
	}

	noColor := NewStyle(Options{Terminal: true, Color: false})
	if got := noColor.Bold("x") + noColor.Dim("y") + noColor.Green("g") + noColor.Red("r") + noColor.Yellow("w"); got != "xygrw" {
		t.Errorf("noColor colors = %q, want %q", got, "xygrw")
	}
	if got := noColor.OK() + noColor.Bad() + noColor.Idle(); got != "✓✗-" {
		t.Errorf("noColor marks = %q, want %q", got, "✓✗-")
	}
	if want := (TreeChars{Tee: "├─ ", End: "└─ ", Bar: "│  ", Space: "   "}); noColor.Tree() != want {
		t.Errorf("noColor tree = %+v, want %+v", noColor.Tree(), want)
	}

	full := NewStyle(Options{Terminal: true, Color: true})
	for name, tc := range map[string]struct{ got, want string }{
		"Bold":   {full.Bold("prod"), "\x1b[1mprod\x1b[0m"},
		"Dim":    {full.Dim("meta"), "\x1b[2mmeta\x1b[0m"},
		"Green":  {full.Green("2/2"), "\x1b[32m2/2\x1b[0m"},
		"Red":    {full.Red("0/2"), "\x1b[31m0/2\x1b[0m"},
		"Yellow": {full.Yellow("Drift:"), "\x1b[33mDrift:\x1b[0m"},
		"empty":  {full.Bold(""), ""},
		"OK":     {full.OK(), "\x1b[32m✓\x1b[0m"},
		"Bad":    {full.Bad(), "\x1b[31m✗\x1b[0m"},
		"Idle":   {full.Idle(), "\x1b[2m-\x1b[0m"},
	} {
		if tc.got != tc.want {
			t.Errorf("full.%s = %q, want %q", name, tc.got, tc.want)
		}
	}
}

func TestStyleForReturnsPlainForNonTerminalWriters(t *testing.T) {
	t.Parallel()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	for name, out := range map[string]any{
		"nil":           nil,
		"typed nil":     (*os.File)(nil),
		"bytes.Buffer":  &bytes.Buffer{},
		"piped os.File": w,
	} {
		var s Style
		if out == nil {
			s = StyleFor(nil)
		} else if wr, ok := out.(*bytes.Buffer); ok {
			s = StyleFor(wr)
		} else {
			s = StyleFor(out.(*os.File))
		}
		if s.OK() != "+" || s.Bold("x") != "x" {
			t.Errorf("StyleFor(%s) = %+v, want plain style", name, s)
		}
	}
}
