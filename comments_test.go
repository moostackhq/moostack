package moostack_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var commentFree = []string{
	"internal/cli",
	"internal/console",
	"internal/deployfile",
	"internal/model",
	"internal/orchestrator",
	"internal/orchestrator/k3s",
	"internal/orchestrator/orchestratortest",
	"internal/registry",
	"internal/tui",
}

func TestCommentFreePackagesHaveNoComments(t *testing.T) {
	for _, dir := range commentFree {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 0 {
			t.Errorf("%s has no Go files", dir)
		}
		for _, file := range files {
			for _, c := range comments(t, file) {
				t.Errorf("%s: comment in a comment-free package: %s", c.pos, c.text)
			}
		}
	}
}

func TestCommentsAreFound(t *testing.T) {
	file := filepath.Join(t.TempDir(), "a.go")
	src := "//go:build !windows\n\n// Package a.\npackage a\n\n//go:generate true\nvar x = 1 // one\n\n/* two */\n"
	if err := os.WriteFile(file, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range comments(t, file) {
		got = append(got, c.text)
	}
	want := []string{"// Package a.", "// one", "/* two */"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("comments found: %q, want %q", got, want)
	}
}

type comment struct {
	pos  token.Position
	text string
}

func comments(t *testing.T, file string) []comment {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, file, nil, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	var found []comment
	for _, group := range f.Comments {
		for _, c := range group.List {
			if strings.HasPrefix(c.Text, "//go:") {
				continue
			}
			found = append(found, comment{fset.Position(c.Pos()), c.Text})
		}
	}
	return found
}
