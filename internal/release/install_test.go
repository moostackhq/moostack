package release_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func archiveOf(t *testing.T, content string) string {
	t.Helper()
	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	tw := tar.NewWriter(zw)
	if err := tw.WriteHeader(&tar.Header{Name: "mooctl", Mode: 0o755, Size: int64(len(content))}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func installScriptPath(t *testing.T) string {
	t.Helper()
	script, err := filepath.Abs(filepath.Join("..", "..", "install.sh"))
	if err != nil {
		t.Fatal(err)
	}
	return script
}

func filteredBaseEnv(skip ...string) []string {
	drop := map[string]bool{
		"MOOCTL_RELEASE_URL": true,
		"MOOCTL_GITHUB_URL":  true,
		"MOOCTL_VERSION":     true,
		"MOOCTL_INSTALL_DIR": true,
	}
	for _, k := range skip {
		drop[k] = true
	}
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if !drop[name] {
			env = append(env, kv)
		}
	}
	return env
}

func runInstallSh(t *testing.T, stdinPipe bool, extraEnv []string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	return runInstallShWithBase(t, stdinPipe, filteredBaseEnv(), extraEnv, args...)
}

func runInstallShWithBase(t *testing.T, stdinPipe bool, baseEnv, extraEnv []string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	script := installScriptPath(t)
	var cmd *exec.Cmd
	if stdinPipe {
		raw, rerr := os.ReadFile(script)
		if rerr != nil {
			t.Fatal(rerr)
		}
		shArgs := []string{"-s"}
		if len(args) > 0 {
			shArgs = append(shArgs, "--")
			shArgs = append(shArgs, args...)
		}
		cmd = exec.Command("/bin/sh", shArgs...)
		cmd.Stdin = bytes.NewReader(raw)
	} else {
		cmd = exec.Command("/bin/sh", append([]string{script}, args...)...)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &outBuf, &errBuf
	cmd.Env = append(baseEnv, extraEnv...)
	err = cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

func TestInstallShInstallsTheReleasesMooctlAndKeepsTheOldOneWhenItRefuses(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("install.sh has no build for " + runtime.GOOS)
	}
	name := "mooctl-" + runtime.GOOS + "-" + runtime.GOARCH + ".tar.gz"
	built := archiveOf(t, "the release's mooctl")
	regexLookalike := strings.ReplaceAll(name, ".", "X")
	validSumLine := strings.TrimSpace(sums(map[string]string{name: built}))
	for what, c := range map[string]struct {
		files   map[string]string
		refusal string
	}{
		"the release's archive": {files: map[string]string{name: built, "sha256sums.txt": sums(map[string]string{name: built})}},
		"an archive that doesn't match its checksum": {
			files:   map[string]string{name: archiveOf(t, "another mooctl"), "sha256sums.txt": sums(map[string]string{name: built})},
			refusal: "install.sh: " + name + " doesn't match its checksum",
		},
		"an archive sha256sums.txt doesn't list": {
			files:   map[string]string{name: built, "sha256sums.txt": sums(map[string]string{"another.tar.gz": built})},
			refusal: "install.sh: sha256sums.txt has no checksum of " + name,
		},
		"a regex dot-wildcard lookalike in sha256sums.txt": {
			files:   map[string]string{name: built, "sha256sums.txt": sums(map[string]string{regexLookalike: built})},
			refusal: "install.sh: sha256sums.txt has no checksum of " + name,
		},
		"a prefix lookalike in sha256sums.txt": {
			files:   map[string]string{name: built, "sha256sums.txt": sums(map[string]string{"prefix-" + name: built})},
			refusal: "install.sh: sha256sums.txt has no checksum of " + name,
		},
		"a suffix lookalike in sha256sums.txt": {
			files:   map[string]string{name: built, "sha256sums.txt": sums(map[string]string{name + ".sig": built})},
			refusal: "install.sh: sha256sums.txt has no checksum of " + name,
		},
		"an extra-field line in sha256sums.txt": {
			files:   map[string]string{name: built, "sha256sums.txt": validSumLine + " extra\n"},
			refusal: "install.sh: sha256sums.txt has no checksum of " + name,
		},
		"a release without the archive": {
			files:   map[string]string{"sha256sums.txt": sums(map[string]string{name: built})},
			refusal: "/" + name + " failed",
		},
		"a release without sha256sums.txt": {
			files:   map[string]string{name: built},
			refusal: "/sha256sums.txt failed",
		},
		"a corrupt tar archive with matching checksum": {
			files:   map[string]string{name: "not-a-gzip-tar", "sha256sums.txt": sums(map[string]string{name: "not-a-gzip-tar"})},
			refusal: "",
		},
	} {
		t.Run(what, func(t *testing.T) {
			dir := t.TempDir()
			tmpRoot := t.TempDir()
			installed := filepath.Join(dir, "mooctl")
			if err := os.WriteFile(installed, []byte("the mooctl installed before"), 0o755); err != nil {
				t.Fatal(err)
			}
			stdout, stderr, err := runInstallSh(t, false, []string{
				"MOOCTL_RELEASE_URL=" + serve(t, c.files),
				"MOOCTL_INSTALL_DIR=" + dir,
				"TMPDIR=" + tmpRoot,
			})
			got, rerr := os.ReadFile(installed)
			if rerr != nil {
				t.Fatal(rerr)
			}
			if left, _ := os.ReadDir(tmpRoot); len(left) != 0 {
				t.Errorf("leftover entries in TMPDIR after install.sh: %v", left)
			}
			if dirEntries, _ := os.ReadDir(dir); len(dirEntries) != 1 || dirEntries[0].Name() != "mooctl" {
				t.Errorf("unexpected files left in install dir %s: %v", dir, dirEntries)
			}
			if what == "the release's archive" {
				if err != nil || stderr != "" || !strings.Contains(stdout, "Installed mooctl in "+dir) || string(got) != "the release's mooctl" {
					t.Errorf("install.sh: err=%v stdout=%q stderr=%q installed=%q", err, stdout, stderr, got)
				}
				if info, err := os.Stat(installed); err != nil || info.Mode().Perm()&0o111 == 0 {
					t.Errorf("the mooctl installed can't be run: %v", err)
				}
				return
			}
			if err == nil {
				t.Errorf("install.sh unexpectedly succeeded: stdout=%q stderr=%q", stdout, stderr)
			}
			if stdout != "" {
				t.Errorf("failed install.sh wrote to stdout: %q (stderr=%q)", stdout, stderr)
			}
			if c.refusal != "" && !strings.Contains(stderr, c.refusal) {
				t.Errorf("install.sh stderr = %q, want %q", stderr, c.refusal)
			}
			if string(got) != "the mooctl installed before" {
				t.Errorf("%s holds %q after a refused install, want the mooctl installed before", installed, got)
			}
		})
	}
}

func TestInstallShStableDefaultFlagsEnvAndSecurity(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("install.sh has no build for " + runtime.GOOS)
	}
	archiveName := "mooctl-" + runtime.GOOS + "-" + runtime.GOARCH + ".tar.gz"
	stableBin := "mooctl-v0.1.0"
	newerBin := "mooctl-v0.2.0"
	edgeBin := "mooctl-edge"
	pinnedBin := "mooctl-v0.2.3-rc.1"

	makeTagFiles := func(content string) map[string]string {
		arc := archiveOf(t, content)
		return map[string]string{
			archiveName:      arc,
			"sha256sums.txt": sums(map[string]string{archiveName: arc}),
		}
	}
	releases := map[string]map[string]string{
		"v0.1.0":      makeTagFiles(stableBin),
		"v0.2.0":      makeTagFiles(newerBin),
		"edge":        makeTagFiles(edgeBin),
		"v0.2.3-rc.1": makeTagFiles(pinnedBin),
	}

	var mu sync.Mutex
	latestMode := "redirect"
	latestHits := 0
	var methods []string
	var paths []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		mode := latestMode
		methods = append(methods, r.Method)
		paths = append(paths, r.URL.Path)
		if r.URL.Path == "/releases/latest" {
			latestHits++
		}
		hit := latestHits
		mu.Unlock()

		switch {
		case r.URL.Path == "/releases/latest":
			switch mode {
			case "redirect":
				if hit == 1 {
					http.Redirect(w, r, "/releases/tag/v0.1.0", http.StatusFound)
				} else {
					http.Redirect(w, r, "/releases/tag/v0.2.0", http.StatusFound)
				}
			case "redirect-slash-query":
				http.Redirect(w, r, "/releases/tag/v0.1.0/?ref=test", http.StatusFound)
			case "404":
				http.NotFound(w, r)
			case "releases-page":
				http.Redirect(w, r, "/releases", http.StatusFound)
			case "bad-tag":
				http.Redirect(w, r, "/releases/tag/..%2Fevil", http.StatusFound)
			}
		case r.URL.Path == "/releases/tag/..%2Fevil" || r.URL.Path == "/releases/tag/../evil" || r.URL.Path == "/releases/evil":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<html>evil</html>"))
		case r.URL.Path == "/releases/tag/v0.1.0" || r.URL.Path == "/releases/tag/v0.1.0/":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<html>v0.1.0</html>"))
		case r.URL.Path == "/releases":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<html>no stable releases</html>"))
		case strings.HasPrefix(r.URL.Path, "/releases/download/"):
			rest := strings.TrimPrefix(r.URL.Path, "/releases/download/")
			tag, file, ok := strings.Cut(rest, "/")
			if !ok {
				http.NotFound(w, r)
				return
			}
			body, ok := releases[tag][file]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(body))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	resetLog := func(mode string) {
		mu.Lock()
		latestMode = mode
		latestHits = 0
		methods = nil
		paths = nil
		mu.Unlock()
	}

	mustInstall := func(t *testing.T, label string, piped bool, extraEnv []string, want string, args ...string) string {
		t.Helper()
		dir := t.TempDir()
		env := append([]string{"MOOCTL_GITHUB_URL=" + srv.URL, "MOOCTL_INSTALL_DIR=" + dir}, extraEnv...)
		stdout, stderr, err := runInstallSh(t, piped, env, args...)
		if err != nil || stderr != "" {
			t.Fatalf("%s failed: err=%v stdout=%q stderr=%q", label, err, stdout, stderr)
		}
		got, err := os.ReadFile(filepath.Join(dir, "mooctl"))
		if err != nil || string(got) != want {
			t.Fatalf("%s installed = %q (err=%v), want %q", label, got, err, want)
		}
		return stdout
	}

	t.Run("stable default resolves /releases/latest once via GET and pins both fetches to /releases/download/<tag>", func(t *testing.T) {
		for _, piped := range []bool{false, true} {
			resetLog("redirect")
			mustInstall(t, "stable", piped, nil, stableBin)
			mu.Lock()
			gotMethods := append([]string(nil), methods...)
			gotPaths := append([]string(nil), paths...)
			gotHits := latestHits
			mu.Unlock()
			if gotHits != 1 {
				t.Errorf("piped=%t resolved /releases/latest %d times, want 1", piped, gotHits)
			}
			for _, m := range gotMethods {
				if m != http.MethodGet {
					t.Errorf("used HTTP method %s, want GET only (no HEAD)", m)
				}
			}
			wantPaths := []string{
				"/releases/latest",
				"/releases/tag/v0.1.0",
				"/releases/download/v0.1.0/" + archiveName,
				"/releases/download/v0.1.0/sha256sums.txt",
			}
			if strings.Join(gotPaths, ",") != strings.Join(wantPaths, ",") {
				t.Errorf("piped=%t request paths = %v, want %v", piped, gotPaths, wantPaths)
			}
		}
	})

	t.Run("redirect with trailing slash before query resolves cleanly", func(t *testing.T) {
		resetLog("redirect-slash-query")
		mustInstall(t, "redirect-slash-query", true, nil, stableBin)
	})

	t.Run("missing stable release fails on stderr with --edge hint (404 and non-tag redirect)", func(t *testing.T) {
		for _, mode := range []string{"404", "releases-page"} {
			resetLog(mode)
			dir := t.TempDir()
			stdout, stderr, err := runInstallSh(t, true, []string{"MOOCTL_GITHUB_URL=" + srv.URL, "MOOCTL_INSTALL_DIR=" + dir})
			if err == nil || stdout != "" || !strings.Contains(stderr, "--edge") {
				t.Errorf("mode=%s: err=%v stdout=%q stderr=%q, want stderr hinting --edge", mode, err, stdout, stderr)
			}
		}
	})

	t.Run("malicious /releases/latest redirect tag is rejected before download", func(t *testing.T) {
		resetLog("bad-tag")
		dir := t.TempDir()
		stdout, stderr, err := runInstallSh(t, true, []string{"MOOCTL_GITHUB_URL=" + srv.URL, "MOOCTL_INSTALL_DIR=" + dir})
		if err == nil || stdout != "" || !strings.Contains(stderr, "invalid version") {
			t.Errorf("bad-tag redirect: err=%v stdout=%q stderr=%q, want invalid version on stderr", err, stdout, stderr)
		}
		mu.Lock()
		gotPaths := append([]string(nil), paths...)
		mu.Unlock()
		for _, p := range gotPaths {
			if strings.HasPrefix(p, "/releases/download/") {
				t.Errorf("malicious redirect still attempted download: %v", gotPaths)
			}
		}
	})

	t.Run("--edge via sh -s -- installs edge release", func(t *testing.T) {
		resetLog("404")
		mustInstall(t, "--edge", true, nil, edgeBin, "--edge")
	})

	t.Run("--version <tag> and --version=<tag> via sh -s --", func(t *testing.T) {
		for _, args := range [][]string{{"--version", "v0.2.3-rc.1"}, {"--version=v0.2.3-rc.1"}} {
			resetLog("404")
			mustInstall(t, strings.Join(args, " "), true, nil, pinnedBin, args...)
		}
	})

	t.Run("MOOCTL_VERSION env and CLI flag precedence", func(t *testing.T) {
		resetLog("404")
		mustInstall(t, "MOOCTL_VERSION=edge", true, []string{"MOOCTL_VERSION=edge"}, edgeBin)
		mustInstall(t, "--version over MOOCTL_VERSION=edge", true, []string{"MOOCTL_VERSION=edge"}, pinnedBin, "--version", "v0.2.3-rc.1")
		mustInstall(t, "--edge over MOOCTL_VERSION=v0.2.3-rc.1", true, []string{"MOOCTL_VERSION=v0.2.3-rc.1"}, edgeBin, "--edge")
		mustInstall(t, "--edge over empty MOOCTL_VERSION", true, []string{"MOOCTL_VERSION="}, edgeBin, "--edge")
	})

	t.Run("-h and --help print usage to stdout and exit 0 without network", func(t *testing.T) {
		for _, flag := range []string{"-h", "--help"} {
			resetLog("404")
			stdout, stderr, err := runInstallSh(t, true, []string{"MOOCTL_GITHUB_URL=http://127.0.0.1:1"}, flag)
			if err != nil || stderr != "" || !strings.Contains(stdout, "--edge") || !strings.Contains(stdout, "--version") {
				t.Errorf("%s: err=%v stdout=%q stderr=%q", flag, err, stdout, stderr)
			}
		}
	})

	t.Run("conflicts, empty env vars, option injection, and traversal fail fast without HTTP calls", func(t *testing.T) {
		longVer := "v0.1.0-" + strings.Repeat("a", 130)
		cases := []struct {
			name    string
			env     []string
			args    []string
			wantSub string
		}{
			{"--edge and --version", nil, []string{"--edge", "--version", "v0.1.0"}, "cannot be used together"},
			{"--version and --edge", nil, []string{"--version=v0.1.0", "--edge"}, "cannot be used together"},
			{"MOOCTL_RELEASE_URL with --edge", []string{"MOOCTL_RELEASE_URL=" + srv.URL + "/releases/download/edge"}, []string{"--edge"}, "MOOCTL_RELEASE_URL"},
			{"MOOCTL_RELEASE_URL with --version", []string{"MOOCTL_RELEASE_URL=" + srv.URL + "/releases/download/v0.1.0"}, []string{"--version", "v0.1.0"}, "MOOCTL_RELEASE_URL"},
			{"--version missing value", nil, []string{"--version"}, "requires a value"},
			{"--version empty string", nil, []string{"--version", ""}, "invalid version"},
			{"--version= empty", nil, []string{"--version="}, "invalid version"},
			{"--version slash", nil, []string{"--version", "foo/bar"}, "invalid version"},
			{"--version parent traversal", nil, []string{"--version", "../edge"}, "invalid version"},
			{"--version embedded ..", nil, []string{"--version", "v0.1..0"}, "invalid version"},
			{"--version leading dot", nil, []string{"--version", ".v0.1.0"}, "invalid version"},
			{"--version leading dash", nil, []string{"--version", "-v0.1.0"}, "invalid version"},
			{"--version >128 chars", nil, []string{"--version", longVer}, "invalid version"},
			{"repeated --version invalid then valid", nil, []string{"--version", "../evil", "--version", "v0.1.0"}, "invalid version"},
			{"MOOCTL_VERSION traversal", []string{"MOOCTL_VERSION=../edge"}, nil, "invalid version"},
			{"MOOCTL_VERSION set but empty", []string{"MOOCTL_VERSION="}, nil, "MOOCTL_VERSION is set but empty"},
			{"MOOCTL_RELEASE_URL set but empty", []string{"MOOCTL_RELEASE_URL="}, nil, "MOOCTL_RELEASE_URL is set but empty"},
			{"MOOCTL_GITHUB_URL set but empty", []string{"MOOCTL_GITHUB_URL="}, nil, "MOOCTL_GITHUB_URL is set but empty"},
			{"MOOCTL_INSTALL_DIR set but empty", []string{"MOOCTL_INSTALL_DIR="}, nil, "MOOCTL_INSTALL_DIR is set but empty"},
			{"MOOCTL_RELEASE_URL leading hyphen", []string{"MOOCTL_RELEASE_URL=--unknown-curl-opt"}, nil, "invalid MOOCTL_RELEASE_URL"},
			{"MOOCTL_GITHUB_URL leading hyphen", []string{"MOOCTL_GITHUB_URL=--unknown-curl-opt"}, nil, "invalid MOOCTL_GITHUB_URL"},
			{"unknown option", nil, []string{"--bogus"}, "unknown option"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				resetLog("redirect")
				env := append([]string{"MOOCTL_GITHUB_URL=" + srv.URL, "MOOCTL_INSTALL_DIR=" + t.TempDir()}, tc.env...)
				stdout, stderr, err := runInstallSh(t, true, env, tc.args...)
				if err == nil || stdout != "" || !strings.Contains(stderr, tc.wantSub) {
					t.Errorf("%s: err=%v stdout=%q stderr=%q, want stderr containing %q", tc.name, err, stdout, stderr, tc.wantSub)
				}
				mu.Lock()
				n := len(paths)
				mu.Unlock()
				if n != 0 {
					t.Errorf("%s made %d HTTP requests before failing: %v", tc.name, n, paths)
				}
			})
		}
	})

	t.Run("URL credentials are redacted from stderr error messages", func(t *testing.T) {
		resetLog("releases-page")
		hostPort := strings.TrimPrefix(srv.URL, "http://")
		secret := "TopSecretToken99"

		stdout, stderr, err := runInstallSh(t, true, []string{
			"MOOCTL_GITHUB_URL=http://alice:" + secret + "@" + hostPort,
			"MOOCTL_INSTALL_DIR=" + t.TempDir(),
		})
		if err == nil || stdout != "" || strings.Contains(stderr, secret) || !strings.Contains(stderr, hostPort) {
			t.Errorf("MOOCTL_GITHUB_URL leak check: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}

		stdout, stderr, err = runInstallSh(t, true, []string{
			"MOOCTL_RELEASE_URL=http://alice:" + secret + "@" + hostPort + "/releases/download/missing",
			"MOOCTL_INSTALL_DIR=" + t.TempDir(),
		})
		if err == nil || stdout != "" || strings.Contains(stderr, secret) || !strings.Contains(stderr, hostPort) {
			t.Errorf("MOOCTL_RELEASE_URL leak check: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}
	})

	t.Run("trailing slash on MOOCTL_INSTALL_DIR, leading-hyphen dir, unset PATH, and unset HOME", func(t *testing.T) {
		resetLog("redirect")
		dir := t.TempDir()
		stdout, stderr, err := runInstallSh(t, true, []string{
			"MOOCTL_GITHUB_URL=" + srv.URL + "/",
			"MOOCTL_INSTALL_DIR=" + dir + "/",
			"PATH=" + dir + ":" + os.Getenv("PATH"),
		})
		if err != nil || stderr != "" || strings.Contains(stdout, "isn't in PATH") {
			t.Errorf("trailing slash in MOOCTL_INSTALL_DIR: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}

		work := t.TempDir()
		resetLog("redirect")
		cmd := exec.Command("/bin/sh", installScriptPath(t))
		cmd.Dir = work
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout, cmd.Stderr = &outBuf, &errBuf
		cmd.Env = append(filteredBaseEnv(), "MOOCTL_GITHUB_URL="+srv.URL, "MOOCTL_INSTALL_DIR=-weird-bin")
		if err := cmd.Run(); err != nil || errBuf.Len() != 0 {
			t.Errorf("leading-hyphen relative dir failed: err=%v stdout=%q stderr=%q", err, outBuf.String(), errBuf.String())
		}
		if got, err := os.ReadFile(filepath.Join(work, "-weird-bin", "mooctl")); err != nil || string(got) != stableBin {
			t.Errorf("leading-hyphen relative dir installed = %q (err=%v), want %q", got, err, stableBin)
		}

		resetLog("redirect")
		unsetPathDir := t.TempDir()
		stdout, stderr, err = runInstallShWithBase(t, true, filteredBaseEnv("PATH"), []string{
			"MOOCTL_GITHUB_URL=" + srv.URL,
			"MOOCTL_INSTALL_DIR=" + unsetPathDir,
		})
		if err != nil || stderr != "" || !strings.Contains(stdout, unsetPathDir+" isn't in PATH") {
			t.Errorf("unset PATH failed: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}

		if err := os.WriteFile("/usr/local/bin/.moostack-probe-write", nil, 0o644); err != nil {
			resetLog("redirect")
			stdout, stderr, err := runInstallShWithBase(t, true, filteredBaseEnv("HOME"), []string{"MOOCTL_GITHUB_URL=" + srv.URL})
			if err == nil || stdout != "" || !strings.Contains(stderr, "HOME is not set") {
				t.Errorf("unset HOME: err=%v stdout=%q stderr=%q", err, stdout, stderr)
			}
			mu.Lock()
			n := len(paths)
			mu.Unlock()
			if n != 0 {
				t.Errorf("unset HOME made %d HTTP requests before failing", n)
			}
		} else {
			_ = os.Remove("/usr/local/bin/.moostack-probe-write")
		}
	})
}

func TestInstallShHardeningTrapsSymlinksConcurrencyAndChecksumTools(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("install.sh has no build for " + runtime.GOOS)
	}
	name := "mooctl-" + runtime.GOOS + "-" + runtime.GOARCH + ".tar.gz"
	built := archiveOf(t, "hardened-mooctl")
	releaseURL := serve(t, map[string]string{
		name:             built,
		"sha256sums.txt": sums(map[string]string{name: built}),
	})

	t.Run("strict BSD-style rm rejects empty args and succeeds cleanly on normal exit", func(t *testing.T) {
		shimDir := t.TempDir()
		realRM, err := exec.LookPath("rm")
		if err != nil {
			t.Fatal(err)
		}
		rmShim := "#!/bin/sh\nfor a in \"$@\"; do\n  if [ -z \"$a\" ]; then echo 'rm: empty arg' >&2; exit 1; fi\ndone\nexec " + realRM + " \"$@\"\n"
		if err := os.WriteFile(filepath.Join(shimDir, "rm"), []byte(rmShim), 0o755); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		stdout, stderr, err := runInstallSh(t, false, []string{
			"PATH=" + shimDir + ":" + os.Getenv("PATH"),
			"MOOCTL_RELEASE_URL=" + releaseURL,
			"MOOCTL_INSTALL_DIR=" + dir,
		})
		if err != nil || stderr != "" || !strings.Contains(stdout, "Installed mooctl in "+dir) {
			t.Errorf("strict rm shim failed: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}
	})

	t.Run("SIGTERM aborts immediately, cleans up temp files, and does not execute mkdir/cp", func(t *testing.T) {
		shimDir := t.TempDir()
		tmpRoot := t.TempDir()
		dir := filepath.Join(t.TempDir(), "should-not-be-created")
		realTar, err := exec.LookPath("tar")
		if err != nil {
			t.Fatal(err)
		}
		tarShim := "#!/bin/sh\nkill -TERM $PPID\nexec " + realTar + " \"$@\"\n"
		if err := os.WriteFile(filepath.Join(shimDir, "tar"), []byte(tarShim), 0o755); err != nil {
			t.Fatal(err)
		}
		stdout, stderr, err := runInstallSh(t, false, []string{
			"PATH=" + shimDir + ":" + os.Getenv("PATH"),
			"MOOCTL_RELEASE_URL=" + releaseURL,
			"MOOCTL_INSTALL_DIR=" + dir,
			"TMPDIR=" + tmpRoot,
		})
		if err == nil {
			t.Fatalf("install.sh unexpectedly exited 0 after SIGTERM (stdout=%q stderr=%q)", stdout, stderr)
		}
		if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
			t.Errorf("install.sh continued executing mkdir after SIGTERM: %s exists", dir)
		}
		if left, _ := os.ReadDir(tmpRoot); len(left) != 0 {
			t.Errorf("SIGTERM left temp entries in TMPDIR: %v", left)
		}
	})

	t.Run("pre-existing symlinks and read-only files in install dir are never overwritten or deleted", func(t *testing.T) {
		dir := t.TempDir()
		victim := filepath.Join(t.TempDir(), "victim.txt")
		if err := os.WriteFile(victim, []byte("precious"), 0o600); err != nil {
			t.Fatal(err)
		}
		decoy := filepath.Join(dir, ".mooctl.tmp.decoy")
		if err := os.Symlink(victim, decoy); err != nil {
			t.Fatal(err)
		}
		stdout, stderr, err := runInstallSh(t, false, []string{
			"MOOCTL_RELEASE_URL=" + releaseURL,
			"MOOCTL_INSTALL_DIR=" + dir,
		})
		if err != nil || stderr != "" {
			t.Fatalf("install failed: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}
		if got, _ := os.ReadFile(victim); string(got) != "precious" {
			t.Errorf("symlink victim modified: %q", got)
		}
		if info, err := os.Stat(victim); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("symlink victim mode changed: %v (%o)", err, info.Mode().Perm())
		}
		if _, err := os.Lstat(decoy); err != nil {
			t.Errorf("pre-existing file in install dir was deleted: %v", err)
		}
	})

	t.Run("missing both sha256sum and shasum reports actionable tool error", func(t *testing.T) {
		minBin := t.TempDir()
		for _, tool := range []string{"uname", "mktemp", "curl", "awk", "tar", "mkdir", "cp", "chmod", "mv", "rm", "cat"} {
			if p, err := exec.LookPath(tool); err == nil {
				_ = os.Symlink(p, filepath.Join(minBin, tool))
			}
		}
		stdout, stderr, err := runInstallSh(t, false, []string{
			"PATH=" + minBin,
			"MOOCTL_RELEASE_URL=" + releaseURL,
			"MOOCTL_INSTALL_DIR=" + t.TempDir(),
		})
		if err == nil || stdout != "" || !strings.Contains(stderr, "sha256sum or shasum is required") {
			t.Errorf("missing checksum tools: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}
	})

	t.Run("atomic swap replaces an actively executing binary without ETXTBSY", func(t *testing.T) {
		dir := t.TempDir()
		installed := filepath.Join(dir, "mooctl")
		sleepPath, err := exec.LookPath("sleep")
		if err != nil {
			t.Skip("sleep binary not found")
		}
		sleepBytes, err := os.ReadFile(sleepPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(installed, sleepBytes, 0o755); err != nil {
			t.Fatal(err)
		}
		running := exec.Command(installed, "30")
		if err := running.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = running.Process.Signal(syscall.SIGKILL)
			_ = running.Wait()
		})
		time.Sleep(50 * time.Millisecond)

		stdout, stderr, err := runInstallSh(t, false, []string{
			"MOOCTL_RELEASE_URL=" + releaseURL,
			"MOOCTL_INSTALL_DIR=" + dir,
		})
		if err != nil || stderr != "" {
			t.Fatalf("atomic swap while executing failed: err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}
		if got, _ := os.ReadFile(installed); string(got) != "hardened-mooctl" {
			t.Errorf("installed binary content = %q, want hardened-mooctl", got)
		}
	})

	t.Run("concurrent installs into same directory converge cleanly with zero temp leftovers", func(t *testing.T) {
		dir := t.TempDir()
		tmpRoot := t.TempDir()
		const workers = 6
		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for i := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				_, stderr, err := runInstallSh(t, true, []string{
					"MOOCTL_RELEASE_URL=" + releaseURL,
					"MOOCTL_INSTALL_DIR=" + dir,
					"TMPDIR=" + tmpRoot,
				})
				if err != nil || stderr != "" {
					errs <- &exec.Error{Name: "worker-" + strconv.Itoa(id), Err: err}
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Errorf("concurrent install error: %v", err)
		}
		if got, err := os.ReadFile(filepath.Join(dir, "mooctl")); err != nil || string(got) != "hardened-mooctl" {
			t.Errorf("installed binary = %q (err=%v)", got, err)
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != "mooctl" {
			t.Errorf("leftover files in %s: %v", dir, entries)
		}
		if left, _ := os.ReadDir(tmpRoot); len(left) != 0 {
			t.Errorf("leftover entries in TMPDIR: %v", left)
		}
	})
}

func TestInstallShContractAndPOSIXPortability(t *testing.T) {
	raw, err := os.ReadFile(installScriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	script := string(raw)
	if !strings.HasSuffix(strings.TrimSpace(script), `main "$@"`) {
		t.Errorf("install.sh must end with main \"$@\"")
	}
	for _, want := range []string{
		"https://github.com/moostackhq/moostack",
		"--connect-timeout",
		"--max-time",
		"--speed-limit",
		"--speed-time",
		"mktemp --",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("install.sh missing %q", want)
		}
	}
	if strings.Contains(script, "grep ") {
		t.Errorf("install.sh must use POSIX awk rather than regex grep for checksum matching")
	}
	for _, bashism := range []string{"[[", "local ", "function ", "pipefail"} {
		if strings.Contains(script, bashism) {
			t.Errorf("install.sh contains non-POSIX bashism %q", bashism)
		}
	}
	for _, sh := range []string{"/bin/sh", "dash"} {
		if _, err := exec.LookPath(sh); err != nil {
			continue
		}
		if out, err := exec.Command(sh, "-n", installScriptPath(t)).CombinedOutput(); err != nil {
			t.Errorf("%s -n install.sh failed: %v\n%s", sh, err, out)
		}
	}
}
