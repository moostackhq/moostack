package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	urfave "github.com/urfave/cli/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/release"
)

func runVersion(t *testing.T, info buildinfo.Info, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := Env{
		Home:      filepath.Join(t.TempDir(), "nonexistent-home"),
		ConfigDir: filepath.Join(t.TempDir(), "nonexistent-config"),
		CacheDir:  filepath.Join(t.TempDir(), "nonexistent-cache"),
		Dir:       filepath.Join(t.TempDir(), "nonexistent-dir"),
		LocalUser: "op",
		Stdout:    &out,
		Stderr:    &errOut,
		Root:      filepath.Join(t.TempDir(), "nonexistent-clusters"),
		BuildInfo: &info,
		Connect: func(context.Context, string, ssh.PublicKey) (remote, ssh.PublicKey, error) {
			t.Fatal("version command must not dial SSH")
			return nil, nil, nil
		},
		Lookup: func(context.Context, string) ([]netip.Addr, error) {
			t.Fatal("version command must not perform DNS lookups")
			return nil, nil
		},
		Orchestrator: func(orchestrator.Host) orchestrator.Orchestrator {
			t.Fatal("version command must not construct an orchestrator")
			return nil
		},
	}
	err = New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
	return out.String(), errOut.String(), err
}

func TestVersionCommandsGolden(t *testing.T) {
	t.Parallel()

	const sha = "abc1234567890abcdef1234567890abcdef12345"
	const commitTime = "2026-12-16T10:00:00Z"

	builds := []struct {
		label string
		info  buildinfo.Info
	}{
		{
			label: "release",
			info: buildinfo.Info{
				Version:    "v0.1.0",
				Channel:    buildinfo.ChannelRelease,
				Commit:     sha,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			},
		},
		{
			label: "edge",
			info: buildinfo.Info{
				Version:    "edge",
				Channel:    buildinfo.ChannelEdge,
				Commit:     sha,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			},
		},
		{
			label: "dev-clean",
			info: buildinfo.Info{
				Version:    "dev",
				Channel:    buildinfo.ChannelDev,
				Commit:     sha,
				CommitTime: commitTime,
				Dirty:      false,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
		},
		{
			label: "dev-dirty",
			info: buildinfo.Info{
				Version:    "dev",
				Channel:    buildinfo.ChannelDev,
				Commit:     sha,
				CommitTime: commitTime,
				Dirty:      true,
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    false,
			},
		},
		{
			label: "dev-no-vcs",
			info: buildinfo.Info{
				Version:   "dev",
				Channel:   buildinfo.ChannelDev,
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   false,
			},
		},
		{
			label: "dev-dirty-no-vcs",
			info: buildinfo.Info{
				Version:   "dev",
				Channel:   buildinfo.ChannelDev,
				Dirty:     true,
				GoVersion: "go1.27.0",
				Platform:  "linux/amd64",
				Release:   false,
			},
		},
	}

	invocations := [][]string{
		{"--version"},
		{"version"},
		{"version", "--short"},
		{"version", "--json"},
	}

	var transcript strings.Builder
	for _, b := range builds {
		fmt.Fprintf(&transcript, "== %s ==\n", b.label)
		for _, args := range invocations {
			stdout, stderr, err := runVersion(t, b.info, args...)
			if err != nil {
				t.Fatalf("%s mooctl %s: %v (stderr: %q)", b.label, strings.Join(args, " "), err, stderr)
			}
			if stderr != "" {
				t.Errorf("%s mooctl %s wrote to stderr: %q", b.label, strings.Join(args, " "), stderr)
			}
			if len(args) == 2 && args[1] == "--json" {
				var parsed buildinfo.Info
				if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
					t.Fatalf("%s --json invalid JSON: %v\n%s", b.label, err, stdout)
				}
				want := b.info
				want.Release = false
				if parsed != want {
					t.Errorf("%s --json decoded %+v, want %+v", b.label, parsed, want)
				}
			}
			fmt.Fprintf(&transcript, "$ mooctl %s\n%s", strings.Join(args, " "), stdout)
		}
	}
	golden(t, "version.golden", transcript.String())
}

func TestVersionHelpAndRefusalsGolden(t *testing.T) {
	t.Parallel()

	info := buildinfo.Info{
		Version:    "v0.1.0",
		Channel:    buildinfo.ChannelRelease,
		Commit:     "abc1234567890abcdef1234567890abcdef12345",
		CommitTime: "2026-12-16T10:00:00Z",
		GoVersion:  "go1.27.0",
		Platform:   "linux/amd64",
		Release:    true,
	}

	helpOut, helpErr, err := runVersion(t, info, "version", "--help")
	if err != nil {
		t.Fatalf("version --help: %v (stderr: %q)", err, helpErr)
	}
	if helpErr != "" {
		t.Errorf("version --help wrote to stderr: %q", helpErr)
	}
	golden(t, "version-help.golden", helpOut)

	refusals := [][]string{
		{"-v"},
		{"deploy", "--version"},
		{"version", "--version"},
		{"version", "-v"},
		{"cluster", "--version"},
		{"--version", "deploy"},
		{"--version", "deploy", "--help"},
		{"--version", "deploy", "--unknown"},
		{"--version", "version"},
		{"--version", "version", "--help"},
		{"--version", "extra"},
		{"--version", "--", "extra"},
		{"version", "--short", "--json"},
		{"version", "extra"},
		{"version", "--", "extra"},
	}

	var transcript strings.Builder
	for _, args := range refusals {
		stdout, stderr, err := runVersion(t, info, args...)
		if err == nil {
			t.Fatalf("mooctl %s succeeded (stdout: %q), want error", strings.Join(args, " "), stdout)
		}
		if stdout != "" {
			t.Errorf("mooctl %s wrote to stdout on error: %q", strings.Join(args, " "), stdout)
		}
		if stderr != "" {
			t.Errorf("mooctl %s wrote directly to stderr on error: %q", strings.Join(args, " "), stderr)
		}
		fmt.Fprintf(&transcript, "$ mooctl %s\nError: %v\n", strings.Join(args, " "), err)
	}
	golden(t, "version-refusals.golden", transcript.String())
}

func TestVersionStrictlyLocalWithClusterFlagsAndCorruptAmbientState(t *testing.T) {
	home := t.TempDir()
	clustersRoot := filepath.Join(home, "clusters")
	if err := os.WriteFile(filepath.Join(home, "active-cluster"), []byte("invalid/ref/extra\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MOOCTL_DIR", "")
	t.Setenv("MOOCTL_KEY", "inline-key")
	t.Setenv("MOOCTL_KEY_FILE", filepath.Join(home, "missing-key"))

	info := buildinfo.Info{
		Version:    "v0.1.0",
		Channel:    buildinfo.ChannelRelease,
		Commit:     "abc1234567890abcdef1234567890abcdef12345",
		CommitTime: "2026-12-16T10:00:00Z",
		GoVersion:  "go1.27.0",
		Platform:   "linux/amd64",
		Release:    true,
	}

	for _, args := range [][]string{
		{"--version"},
		{"-c", "nonexistent", "--version"},
		{"-c", "", "--version"},
		{"-C", filepath.Join(home, "missing"), "--version"},
		{"-C", "", "--version"},
		{"--key", "", "--version"},
		{"-c", "nonexistent", "version"},
		{"version", "-c", "nonexistent"},
		{"-C", filepath.Join(home, "missing"), "version", "--short"},
		{"-c", "nonexistent", "version", "--json"},
	} {
		var out, errOut bytes.Buffer
		env := Env{
			Home:      home,
			Root:      clustersRoot,
			Stdout:    &out,
			Stderr:    &errOut,
			BuildInfo: &info,
			envErr:    errors.New("$HOME is not defined"),
			Connect: func(context.Context, string, ssh.PublicKey) (remote, ssh.PublicKey, error) {
				t.Fatal("version command must not dial SSH")
				return nil, nil, nil
			},
			Lookup: func(context.Context, string) ([]netip.Addr, error) {
				t.Fatal("version command must not perform DNS lookups")
				return nil, nil
			},
			Orchestrator: func(orchestrator.Host) orchestrator.Orchestrator {
				t.Fatal("version command must not construct an orchestrator")
				return nil
			},
		}
		err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
		if err != nil {
			t.Errorf("mooctl %s: %v (stderr: %q)", strings.Join(args, " "), err, errOut.String())
		}
		if errOut.Len() != 0 {
			t.Errorf("mooctl %s wrote to stderr: %q", strings.Join(args, " "), errOut.String())
		}
		if out.Len() == 0 {
			t.Errorf("mooctl %s produced empty stdout", strings.Join(args, " "))
		}
	}

	var out, errOut bytes.Buffer
	env := Env{
		Stdout:    &out,
		Stderr:    &errOut,
		BuildInfo: &info,
		envErr:    errors.New("$HOME is not defined"),
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "list"}); err == nil || !strings.Contains(err.Error(), "$HOME is not defined") {
		t.Errorf("non-version command with envErr = %v, want $HOME is not defined", err)
	}
}

func TestVersionZeroInfoUnescapedJSONAndWriteErrorPropagation(t *testing.T) {
	t.Parallel()

	var zero buildinfo.Info
	stdout, stderr, err := runVersion(t, zero, "version")
	if err != nil || stderr != "" {
		t.Fatalf("zero version: err=%v stderr=%q", err, stderr)
	}
	wantZero := "version:  dev\nchannel:  dev\ncommit:   unknown\ndate:     unknown\ngo:       unknown\nplatform: unknown\n"
	if stdout != wantZero {
		t.Errorf("zero version =\n%s\nwant:\n%s", stdout, wantZero)
	}

	htmlInfo := buildinfo.Info{Version: "v1.0.0+<tag>&ok", Channel: buildinfo.ChannelRelease, GoVersion: "go1.27.0", Platform: "linux/amd64"}
	jsonOut, jsonErr, err := runVersion(t, htmlInfo, "version", "--json")
	if err != nil || jsonErr != "" {
		t.Fatalf("json with <>&: err=%v stderr=%q", err, jsonErr)
	}
	if !strings.Contains(jsonOut, `"v1.0.0+<tag>&ok"`) {
		t.Errorf("version --json escaped HTML characters:\n%s", jsonOut)
	}

	broken := errors.New("broken pipe")
	for _, args := range [][]string{
		{"--version"},
		{"version"},
		{"version", "--short"},
		{"version", "--json"},
	} {
		var errOut bytes.Buffer
		env := Env{
			Stdout:    failingWriter{err: broken},
			Stderr:    &errOut,
			BuildInfo: &htmlInfo,
		}
		err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
		if !errors.Is(err, broken) {
			t.Errorf("mooctl %s with failing stdout = %v, want %v", strings.Join(args, " "), err, broken)
		}
	}
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

func TestRootActionHelpAndUnknownCommandStillWork(t *testing.T) {
	t.Parallel()
	info := buildinfo.Info{Version: "dev", Channel: buildinfo.ChannelDev, GoVersion: "go1.27.0", Platform: "linux/amd64"}

	for _, args := range [][]string{nil, {"--version=false"}} {
		stdout, stderr, err := runVersion(t, info, args...)
		if err != nil || stderr != "" {
			t.Fatalf("mooctl %v: err=%v stderr=%q", args, err, stderr)
		}
		if !strings.Contains(stdout, "USAGE:") || !strings.Contains(stdout, "--version") {
			t.Errorf("mooctl %v did not print root help:\n%s", args, stdout)
		}
	}

	stdout, stderr, err := runVersion(t, info, "no-such-subcommand")
	if err == nil || err.Error() != `unknown command "no-such-subcommand"; see --help` || stdout != "" || stderr != "" {
		t.Errorf("mooctl no-such-subcommand = (stdout=%q, stderr=%q, err=%v)", stdout, stderr, err)
	}
}

func TestVersionParallelSafeAndLeavesUrfaveGlobalsUntouched(t *testing.T) {
	t.Parallel()

	origPrinter := reflect.ValueOf(urfave.VersionPrinter).Pointer()
	origFlag, ok := urfave.VersionFlag.(*urfave.BoolFlag)
	if !ok {
		t.Fatalf("unexpected default VersionFlag type %T", urfave.VersionFlag)
	}
	origAliases := append([]string(nil), origFlag.Aliases...)

	for i := range 20 {
		t.Run(fmt.Sprintf("worker-%02d", i), func(t *testing.T) {
			t.Parallel()
			info := buildinfo.Info{
				Version:    fmt.Sprintf("v0.%d.0", i),
				Channel:    buildinfo.ChannelRelease,
				Commit:     fmt.Sprintf("%07x000000000000000000000000000000000", i),
				CommitTime: "2026-12-16T10:00:00Z",
				GoVersion:  "go1.27.0",
				Platform:   "linux/amd64",
				Release:    true,
			}
			lineOut, lineErr, err := runVersion(t, info, "--version")
			if err != nil || lineErr != "" {
				t.Fatalf("--version failed: err=%v stderr=%q", err, lineErr)
			}
			if want := info.Line("mooctl") + "\n"; lineOut != want {
				t.Errorf("--version = %q, want %q", lineOut, want)
			}
			jsonOut, jsonErr, err := runVersion(t, info, "version", "--json")
			if err != nil || jsonErr != "" {
				t.Fatalf("version --json failed: err=%v stderr=%q", err, jsonErr)
			}
			var got buildinfo.Info
			if err := json.Unmarshal([]byte(jsonOut), &got); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if got.Version != info.Version || got.Commit != info.Commit {
				t.Errorf("version --json got %+v, want version=%q commit=%q", got, info.Version, info.Commit)
			}
		})
	}

	t.Cleanup(func() {
		if reflect.ValueOf(urfave.VersionPrinter).Pointer() != origPrinter {
			t.Error("urfave/cli VersionPrinter global was mutated")
		}
		flagNow, ok := urfave.VersionFlag.(*urfave.BoolFlag)
		if !ok || !reflect.DeepEqual(flagNow.Aliases, origAliases) {
			t.Error("urfave/cli VersionFlag global was mutated")
		}
	})
}

func TestRootHelpListsVersionWithoutShortV(t *testing.T) {
	t.Parallel()
	info := buildinfo.Info{Version: "dev", Channel: buildinfo.ChannelDev, GoVersion: "go1.27.0", Platform: "linux/amd64"}
	stdout, stderr, err := runVersion(t, info, "--help")
	if err != nil || stderr != "" {
		t.Fatalf("--help: err=%v stderr=%q", err, stderr)
	}
	if !strings.Contains(stdout, "--version") {
		t.Errorf("mooctl --help does not list --version:\n%s", stdout)
	}
	if strings.Contains(stdout, "--version, -v") || strings.Contains(stdout, "-v ") {
		t.Errorf("mooctl --help binds -v:\n%s", stdout)
	}
	if !strings.Contains(stdout, "version") {
		t.Errorf("mooctl --help does not list version command:\n%s", stdout)
	}
}

func TestEnvBuildInfoNilFallsBackToCurrentAndOnlyTestsSetBuildInfo(t *testing.T) {
	t.Parallel()

	got := (Env{}).buildInfo()
	want := buildinfo.Current()
	if got != want {
		t.Errorf("Env{}.buildInfo() = %+v, want %+v", got, want)
	}

	fset := token.NewFileSet()
	err := filepath.WalkDir(filepath.Join("..", ".."), func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.CompositeLit:
				isEnv := false
				switch t := node.Type.(type) {
				case *ast.Ident:
					isEnv = t.Name == "Env"
				case *ast.SelectorExpr:
					isEnv = t.Sel.Name == "Env"
				}
				if !isEnv {
					return true
				}
				for _, elt := range node.Elts {
					if kv, ok := elt.(*ast.KeyValueExpr); ok {
						if id, ok := kv.Key.(*ast.Ident); ok && id.Name == "BuildInfo" {
							t.Errorf("%s sets Env.BuildInfo in non-test code", path)
						}
					}
				}
			case *ast.AssignStmt:
				for _, lhs := range node.Lhs {
					if sel, ok := lhs.(*ast.SelectorExpr); ok && sel.Sel.Name == "BuildInfo" {
						t.Errorf("%s assigns .BuildInfo in non-test code", path)
					}
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestConsoleReleaseURLSeparatesDiagnosticCommitFromEdgeRelease(t *testing.T) {
	t.Parallel()

	const sha = "abc1234567890abcdef1234567890abcdef12345"

	cases := []struct {
		name    string
		env     Env
		want    string
		wantErr string
	}{
		{
			name: "ci_edge_uses_pinned_edge_commit",
			env: Env{
				BuildInfo: &buildinfo.Info{
					Version: "edge",
					Channel: buildinfo.ChannelEdge,
					Commit:  sha,
					Release: true,
				},
			},
			want: release.URL(sha),
		},
		{
			name: "dirty_ci_edge_never_fabricates_edge_sha",
			env: Env{
				BuildInfo: &buildinfo.Info{
					Version: "edge",
					Channel: buildinfo.ChannelEdge,
					Commit:  sha,
					Dirty:   true,
					Release: true,
				},
			},
			want: release.URL(""),
		},
		{
			name: "non_release_edge_struct_never_fabricates_edge_sha",
			env: Env{
				BuildInfo: &buildinfo.Info{
					Version: "edge",
					Channel: buildinfo.ChannelEdge,
					Commit:  sha,
					Release: false,
				},
			},
			want: release.URL(""),
		},
		{
			name: "local_dev_with_commit_never_fabricates_edge_sha",
			env: Env{
				BuildInfo: &buildinfo.Info{
					Version: "dev",
					Channel: buildinfo.ChannelDev,
					Commit:  sha,
					Release: false,
				},
			},
			want: release.URL(""),
		},
		{
			name: "tagged_release_never_fabricates_edge_sha",
			env: Env{
				BuildInfo: &buildinfo.Info{
					Version: "v0.1.0",
					Channel: buildinfo.ChannelRelease,
					Commit:  sha,
					Release: true,
				},
			},
			want: release.URL(""),
		},
		{
			name: "explicit_release_url_override_wins",
			env: Env{
				Release:    "https://mirror.example.com/moostack",
				ReleaseSet: true,
				BuildInfo: &buildinfo.Info{
					Version: "edge",
					Channel: buildinfo.ChannelEdge,
					Commit:  sha,
					Release: true,
				},
			},
			want: "https://mirror.example.com/moostack",
		},
		{
			name: "set_but_empty_release_url_refused",
			env: Env{
				Release:    "",
				ReleaseSet: true,
				BuildInfo: &buildinfo.Info{
					Version: "edge",
					Channel: buildinfo.ChannelEdge,
					Commit:  sha,
					Release: true,
				},
			},
			wantErr: "MOOCTL_RELEASE_URL is set to nothing",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := cluster.ConsoleReleaseURL(cluster.BuildConfig{
				Info:          tc.env.buildInfo(),
				ReleaseURL:    tc.env.Release,
				ReleaseURLSet: tc.env.ReleaseSet,
			})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("consoleReleaseURL() err = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("consoleReleaseURL() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("consoleReleaseURL() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestOSEnvTracksEmptyReleaseURL(t *testing.T) {
	t.Setenv("MOOCTL_RELEASE_URL", "")
	env, err := OSEnv()
	if err != nil {
		t.Fatalf("OSEnv(): %v", err)
	}
	if !env.ReleaseSet || env.Release != "" {
		t.Fatalf("OSEnv() ReleaseSet=%v Release=%q, want true/empty", env.ReleaseSet, env.Release)
	}
	if _, err := cluster.ConsoleReleaseURL(cluster.BuildConfig{
		Info:          env.buildInfo(),
		ReleaseURL:    env.Release,
		ReleaseURLSet: env.ReleaseSet,
	}); err == nil || !strings.Contains(err.Error(), "MOOCTL_RELEASE_URL is set to nothing") {
		t.Errorf("consoleReleaseURL(OSEnv with empty MOOCTL_RELEASE_URL) = %v, want refusal", err)
	}
}
