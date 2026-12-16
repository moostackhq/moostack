package k3s

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

var (
	yamlForbiddenKeyLine   = regexp.MustCompile(`(?m)^\s*(?:-\s*)?["']?(?:app|k8s-app)["']?\s*:`)
	yamlForbiddenFlowKey   = regexp.MustCompile(`[{,]\s*["']?(?:app|k8s-app)["']?\s*:`)
	selectorForbiddenCluse = regexp.MustCompile(`(?:^|[,(\s])(?:app|k8s-app)\s*(?:=|!=|\bin\s*\(|\bnotin\s*\()`)
)

func forbiddenLabelViolation(val string) string {
	switch {
	case strings.Contains(val, "moostack.dev/"):
		return "raw moostack.dev/ literal"
	case strings.Contains(val, "app.kubernetes.io/"):
		return "raw app.kubernetes.io/ literal"
	case val == "app":
		return "raw ad-hoc app label literal"
	case val == "k8s-app":
		return "raw k8s-app literal"
	case selectorForbiddenCluse.MatchString(val):
		return "raw app/k8s-app selector literal"
	case yamlForbiddenKeyLine.MatchString(val) || yamlForbiddenFlowKey.MatchString(val):
		return "raw YAML app:/k8s-app: key literal"
	default:
		return ""
	}
}

func foldStringExpr(expr ast.Expr) (string, bool) {
	switch e := expr.(type) {
	case *ast.BasicLit:
		if e.Kind != token.STRING {
			return "", false
		}
		v, err := strconv.Unquote(e.Value)
		if err != nil {
			return "", false
		}
		return v, true
	case *ast.ParenExpr:
		return foldStringExpr(e.X)
	case *ast.BinaryExpr:
		if e.Op != token.ADD {
			return "", false
		}
		l, lok := foldStringExpr(e.X)
		r, rok := foldStringExpr(e.Y)
		if !lok || !rok {
			return "", false
		}
		return l + r, true
	default:
		return "", false
	}
}

func scanFileForForbiddenLiterals(t *testing.T, fset *token.FileSet, name string, file *ast.File) []string {
	t.Helper()
	var violations []string
	var visit func(ast.Node) bool
	visit = func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.BinaryExpr:
			if val, ok := foldStringExpr(node); ok {
				if reason := forbiddenLabelViolation(val); reason != "" {
					pos := fset.Position(node.Pos())
					violations = append(violations, name+":"+strconv.Itoa(pos.Line)+": "+reason+" "+strconv.Quote(val))
				}
				return false
			}
		case *ast.BasicLit:
			if node.Kind == token.STRING {
				if val, err := strconv.Unquote(node.Value); err == nil {
					if reason := forbiddenLabelViolation(val); reason != "" {
						pos := fset.Position(node.Pos())
						violations = append(violations, name+":"+strconv.Itoa(pos.Line)+": "+reason+" "+strconv.Quote(val))
					}
				}
			}
		}
		return true
	}
	ast.Inspect(file, visit)
	return violations
}

func TestNoRawKubernetesLabelLiteralsOutsideMeta(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("reading package directory: %v", err)
	}
	fset := token.NewFileSet()
	scanned := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "meta.go" {
			continue
		}
		scanned++
		file, err := parser.ParseFile(fset, filepath.Join(".", name), nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		for _, v := range scanFileForForbiddenLiterals(t, fset, name, file) {
			t.Errorf("%s outside meta.go", v)
		}
	}
	if scanned == 0 {
		t.Fatal("AST enforcement test scanned zero files")
	}
}

func TestForbiddenLabelLiteralDetectorCatchesAllSpellings(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		src  string
	}{
		{"moostack.dev concat", `package p; var x = "moostack.dev" + "/app"`},
		{"app.kubernetes.io concat", `package p; var x = "app.kubernetes.io" + "/name"`},
		{"multi-clause app selector", `package p; var x = "tier=web,app=console"`},
		{"negated app selector", `package p; var x = "app!=console"`},
		{"set-based app selector", `package p; var x = "app in (console)"`},
		{"multi-clause k8s-app selector", `package p; var x = "tier=web,k8s-app=metrics-server"`},
		{"inline YAML flow map", "package p; var x = `labels: {app: console}`"},
		{"inline YAML flow map k8s-app", "package p; var x = `labels: {tier: web, k8s-app: metrics-server}`"},
		{"quoted YAML key", "package p; var x = \"  \\\"app\\\": console\\n\""},
		{"single-quoted YAML key", "package p; var x = \"  'k8s-app': metrics-server\\n\""},
		{"YAML sequence item key", "package p; var x = \"- app: console\\n\""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, "probe.go", tc.src, 0)
			if err != nil {
				t.Fatalf("parsing probe %s: %v", tc.name, err)
			}
			if got := scanFileForForbiddenLiterals(t, fset, "probe.go", file); len(got) == 0 {
				t.Errorf("detector missed %s: %s", tc.name, tc.src)
			}
		})
	}
}

func TestAllAutoDeployFileCallsUseRegisteredManifestConstants(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	metaFile, err := parser.ParseFile(fset, "meta.go", nil, 0)
	if err != nil {
		t.Fatalf("parsing meta.go: %v", err)
	}
	manifestConsts := map[string]string{}
	for _, decl := range metaFile.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, ident := range vs.Names {
				if strings.HasPrefix(ident.Name, "manifest") && i < len(vs.Values) {
					if v, ok := foldStringExpr(vs.Values[i]); ok {
						manifestConsts[ident.Name] = v
					}
				}
			}
		}
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("reading package directory: %v", err)
	}
	calls := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "meta.go" {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(".", name), nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			ident, ok := call.Fun.(*ast.Ident)
			if !ok || ident.Name != "autoDeployFile" || len(call.Args) != 1 {
				return true
			}
			calls++
			pos := fset.Position(call.Pos())
			argIdent, ok := call.Args[0].(*ast.Ident)
			if !ok {
				t.Errorf("%s:%d: autoDeployFile must take a manifest* constant from meta.go", name, pos.Line)
				return true
			}
			val, ok := manifestConsts[argIdent.Name]
			if !ok || !slices.Contains(autoDeployManifests, val) {
				t.Errorf("%s:%d: autoDeployFile(%s) is not registered in autoDeployManifests", name, pos.Line, argIdent.Name)
			}
			return true
		})
	}
	if calls == 0 {
		t.Fatal("expected at least one autoDeployFile call outside meta.go")
	}
}
