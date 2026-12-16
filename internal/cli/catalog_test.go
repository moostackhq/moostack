package cli

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/catalog"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func runCatalogCLI(t *testing.T, env Env, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env.Stdout = &out
	env.Stderr = &errOut
	if env.Exit == nil {
		env.Exit = func(int) {}
	}
	if env.Connect == nil {
		env.Connect = func(context.Context, string, ssh.PublicKey) (remote, ssh.PublicKey, error) {
			t.Fatal("catalog command must not dial SSH")
			return nil, nil, nil
		}
	}
	if env.Lookup == nil {
		env.Lookup = func(context.Context, string) ([]netip.Addr, error) {
			t.Fatal("catalog command must not perform DNS lookups")
			return nil, nil
		}
	}
	if env.Orchestrator == nil {
		env.Orchestrator = func(orchestrator.Host) orchestrator.Orchestrator {
			t.Fatal("catalog command must not construct an orchestrator")
			return nil
		}
	}
	err = New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
	return out.String(), errOut.String(), err
}

func makeCLITestCatalog(t *testing.T, serial int64, publishedAt string, keyID string, priv ed25519.PrivateKey, extra func(*catalog.Catalog)) ([]byte, []byte) {
	t.Helper()
	c, err := catalog.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	c.Serial = serial
	c.PublishedAt = publishedAt
	if extra != nil {
		extra(&c)
	}
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := catalog.Sign(raw, keyID, priv)
	if err != nil {
		t.Fatal(err)
	}
	return raw, sig
}

func TestCatalogCommandsGolden(t *testing.T) {
	t.Parallel()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"test-key-1": pub}

	hexC := strings.Repeat("c", 64)
	hexD := strings.Repeat("d", 64)
	cat2, sig2 := makeCLITestCatalog(t, 2, "2026-12-17T00:00:00Z", "test-key-1", priv, func(c *catalog.Catalog) {
		c.Components.Console.Default = "v0.1.1"
		c.Components.Console.Versions["v0.1.1"] = catalog.ImageVersion{
			Compat: catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			Image:  "ghcr.io/moostackhq/console:v0.1.1@sha256:" + hexC,
		}
		c.Components.Console.Versions["v0.2.0"] = catalog.ImageVersion{
			Compat: catalog.Compat{MinMooctl: "v0.2.0", ManifestSchema: 1},
			Image:  "ghcr.io/moostackhq/console:v0.2.0@sha256:" + hexD,
		}
		c.Components.MetricsServer.Versions["v1.0.0"] = catalog.ImageVersion{
			Compat: catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 2},
			Image:  "registry.k8s.io/metrics-server/metrics-server:v1.0.0@sha256:" + hexD,
		}
		c.Components.RailpackFrontend.Versions["0.44.0"] = catalog.ImageVersion{
			Compat: catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			Image:  "ghcr.io/railwayapp/railpack-frontend:v0.44.0@sha256:" + hexC,
		}
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/catalog.json":
			_, _ = w.Write(cat2)
		case "/catalog.json.sig":
			_, _ = w.Write(sig2)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	info := buildinfo.Info{
		Version: "v0.1.0",
		Channel: buildinfo.ChannelRelease,
		Release: true,
	}
	cacheDir := t.TempDir()
	env := Env{
		CacheDir:      cacheDir,
		BuildInfo:     &info,
		CatalogURL:    srv.URL,
		CatalogURLSet: true,
		CatalogKeys:   trusted,
	}

	var transcript strings.Builder

	for _, args := range [][]string{
		{"catalog"},
		{"catalog", "show"},
		{"catalog", "--json"},
		{"catalog", "show", "--json"},
	} {
		stdout, stderr, err := runCatalogCLI(t, env, args...)
		if err != nil {
			t.Fatalf("mooctl %s: %v (stderr: %q)", strings.Join(args, " "), err, stderr)
		}
		if stderr != "" {
			t.Errorf("mooctl %s wrote to stderr: %q", strings.Join(args, " "), stderr)
		}
		fmt.Fprintf(&transcript, "$ mooctl %s\n%s", strings.Join(args, " "), stdout)
	}

	stdout, stderr, err := runCatalogCLI(t, env, "catalog", "update")
	if err != nil {
		t.Fatalf("mooctl catalog update: %v (stderr: %q)", err, stderr)
	}
	fmt.Fprintf(&transcript, "$ mooctl catalog update\n[stderr]\n%s[stdout]\n%s", stderr, stdout)

	for _, args := range [][]string{
		{"catalog"},
		{"catalog", "show", "--json"},
	} {
		stdout, stderr, err := runCatalogCLI(t, env, args...)
		if err != nil {
			t.Fatalf("mooctl %s (cached): %v (stderr: %q)", strings.Join(args, " "), err, stderr)
		}
		if stderr != "" {
			t.Errorf("mooctl %s (cached) wrote to stderr: %q", strings.Join(args, " "), stderr)
		}
		fmt.Fprintf(&transcript, "$ mooctl %s (cached)\n%s", strings.Join(args, " "), stdout)
	}

	stdout, stderr, err = runCatalogCLI(t, env, "catalog", "update")
	if err != nil {
		t.Fatalf("mooctl catalog update (repeat): %v (stderr: %q)", err, stderr)
	}
	fmt.Fprintf(&transcript, "$ mooctl catalog update (repeat)\n[stderr]\n%s[stdout]\n%s", stderr, stdout)

	golden(t, "catalog.golden", transcript.String())
}

func TestCatalogRefusalsAndOfflineSafety(t *testing.T) {
	t.Parallel()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, roguePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"test-key-1": pub}

	info := buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}

	t.Run("show works offline with envErr and corrupt ambient state", func(t *testing.T) {
		t.Parallel()
		env := Env{
			CacheDir:  t.TempDir(),
			BuildInfo: &info,
			envErr:    errors.New("$HOME is not defined"),
		}
		stdout, stderr, err := runCatalogCLI(t, env, "catalog", "show")
		if err != nil {
			t.Fatalf("catalog show error = %v", err)
		}
		if stderr != "" || !strings.Contains(stdout, "source:     embedded") {
			t.Fatalf("stdout=%q stderr=%q", stdout, stderr)
		}
	})

	t.Run("empty MOOCTL_CATALOG_URL refused", func(t *testing.T) {
		t.Parallel()
		env := Env{
			CacheDir:      t.TempDir(),
			BuildInfo:     &info,
			CatalogURL:    "",
			CatalogURLSet: true,
			CatalogKeys:   trusted,
		}
		stdout, _, err := runCatalogCLI(t, env, "catalog", "update")
		if err == nil || !strings.Contains(err.Error(), "MOOCTL_CATALOG_URL") {
			t.Fatalf("catalog update with empty URL = %v, want MOOCTL_CATALOG_URL error", err)
		}
		if stdout != "" {
			t.Fatalf("unexpected stdout on error: %q", stdout)
		}
	})

	t.Run("tampered cache fails closed on show", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		dir := filepath.Join(cacheDir, "moostack")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		raw, sig := makeCLITestCatalog(t, 2, "2026-12-17T00:00:00Z", "test-key-1", priv, nil)
		if err := os.WriteFile(filepath.Join(dir, "catalog.json"), append(raw, ' '), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json.sig"), sig, 0o600); err != nil {
			t.Fatal(err)
		}
		env := Env{
			CacheDir:    cacheDir,
			BuildInfo:   &info,
			CatalogKeys: trusted,
		}
		_, _, err := runCatalogCLI(t, env, "catalog")
		if err == nil || !strings.Contains(err.Error(), "mooctl catalog update") {
			t.Fatalf("tampered catalog show = %v, want fail-closed error", err)
		}
	})

	t.Run("forged update rejected without touching existing cache", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		cat2, sig2 := makeCLITestCatalog(t, 2, "2026-12-17T00:00:00Z", "test-key-1", priv, nil)
		cat3, _ := makeCLITestCatalog(t, 3, "2026-12-18T00:00:00Z", "test-key-1", priv, nil)
		forgedSig, err := catalog.Sign(cat3, "test-key-1", roguePriv)
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		servedCat, servedSig := cat2, sig2
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			c, s := servedCat, servedSig
			mu.Unlock()
			switch r.URL.Path {
			case "/catalog.json":
				_, _ = w.Write(c)
			case "/catalog.json.sig":
				_, _ = w.Write(s)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		env := Env{
			CacheDir:      cacheDir,
			BuildInfo:     &info,
			CatalogURL:    srv.URL,
			CatalogURLSet: true,
			CatalogKeys:   trusted,
		}
		if _, _, err := runCatalogCLI(t, env, "catalog", "update"); err != nil {
			t.Fatalf("initial valid update = %v", err)
		}
		mu.Lock()
		servedCat, servedSig = cat3, forgedSig
		mu.Unlock()
		if _, _, err := runCatalogCLI(t, env, "catalog", "update"); err == nil {
			t.Fatal("forged update succeeded")
		}
		stdout, _, err := runCatalogCLI(t, env, "catalog", "show", "--json")
		if err != nil {
			t.Fatalf("catalog show after rejected update = %v", err)
		}
		if !strings.Contains(stdout, `"serial": 2`) {
			t.Fatalf("prior valid cache lost:\n%s", stdout)
		}
	})

	t.Run("extra arguments and unknown subcommands refused", func(t *testing.T) {
		t.Parallel()
		env := Env{CacheDir: t.TempDir(), BuildInfo: &info}
		for _, args := range [][]string{
			{"catalog", "bogus"},
			{"catalog", "show", "extra"},
			{"catalog", "update", "extra"},
		} {
			if _, _, err := runCatalogCLI(t, env, args...); err == nil {
				t.Errorf("mooctl %s succeeded, want error", strings.Join(args, " "))
			}
		}
	})
}

func TestOSEnvTracksCatalogURLAndOnlyTestsSetCatalogHooks(t *testing.T) {
	t.Setenv("MOOCTL_CATALOG_URL", "")
	env, err := OSEnv()
	if err != nil {
		t.Fatal(err)
	}
	if !env.CatalogURLSet || env.CatalogURL != "" {
		t.Fatalf("OSEnv empty MOOCTL_CATALOG_URL: set=%v url=%q", env.CatalogURLSet, env.CatalogURL)
	}

	t.Setenv("MOOCTL_CATALOG_URL", "https://example.test/catalog")
	env, err = OSEnv()
	if err != nil {
		t.Fatal(err)
	}
	if !env.CatalogURLSet || env.CatalogURL != "https://example.test/catalog" {
		t.Fatalf("OSEnv set MOOCTL_CATALOG_URL: set=%v url=%q", env.CatalogURLSet, env.CatalogURL)
	}

	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			kv, ok := n.(*ast.KeyValueExpr)
			if !ok {
				return true
			}
			id, ok := kv.Key.(*ast.Ident)
			if ok && id.Name == "CatalogKeys" {
				t.Errorf("non-test file %s sets Env.%s", name, id.Name)
			}
			return true
		})
	}
}

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestCatalogFlagInteractionsIncompatibleDefaultsAndRefuseFirst(t *testing.T) {
	t.Parallel()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"k1": pub}
	info := buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}

	t.Run("catalog --json show prints JSON and catalog --json update refuses before HTTP", func(t *testing.T) {
		t.Parallel()
		var hits int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits++
			http.NotFound(w, r)
		}))
		defer srv.Close()

		env := Env{
			CacheDir:      t.TempDir(),
			BuildInfo:     &info,
			CatalogURL:    srv.URL,
			CatalogURLSet: true,
			CatalogKeys:   trusted,
		}
		out1, errOut1, err := runCatalogCLI(t, env, "catalog", "--json", "show")
		if err != nil || errOut1 != "" || !strings.Contains(out1, `"source": "embedded"`) {
			t.Fatalf("catalog --json show: err=%v stdout=%q stderr=%q", err, out1, errOut1)
		}
		for _, args := range [][]string{
			{"catalog", "--json", "update"},
			{"catalog", "update", "--json"},
		} {
			out, errOut, err := runCatalogCLI(t, env, args...)
			if err == nil || !strings.Contains(err.Error(), "--json") {
				t.Fatalf("mooctl %s = %v, want --json refusal", strings.Join(args, " "), err)
			}
			if out != "" || errOut != "" {
				t.Fatalf("mooctl %s emitted output on refusal: stdout=%q stderr=%q", strings.Join(args, " "), out, errOut)
			}
		}
		if hits != 0 {
			t.Fatalf("refused catalog --json update made %d HTTP requests, want 0", hits)
		}
	})

	t.Run("invalid MOOCTL_CATALOG_URL refuses before starting progress step", func(t *testing.T) {
		t.Parallel()
		env := Env{
			CacheDir:      t.TempDir(),
			BuildInfo:     &info,
			CatalogURL:    "http://example.com/catalog",
			CatalogURLSet: true,
			CatalogKeys:   trusted,
		}
		stdout, stderr, err := runCatalogCLI(t, env, "catalog", "update")
		if err == nil || !strings.Contains(err.Error(), "https") {
			t.Fatalf("invalid URL update = %v, want https error", err)
		}
		if stdout != "" || stderr != "" {
			t.Fatalf("refuse-first violated: stdout=%q stderr=%q", stdout, stderr)
		}
	})

	t.Run("incompatible default renders upgrade hint and default_compatible false in JSON", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		dir := filepath.Join(cacheDir, "moostack")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		raw, sig := makeCLITestCatalog(t, 2, "2026-12-17T00:00:00Z", "k1", priv, func(c *catalog.Catalog) {
			v := c.Components.Console.Versions["v0.1.0"]
			v.MinMooctl = "v0.2.0"
			c.Components.Console.Versions["v0.1.0"] = v
		})
		if err := os.WriteFile(filepath.Join(dir, "catalog.json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json.sig"), sig, 0o600); err != nil {
			t.Fatal(err)
		}
		env := Env{CacheDir: cacheDir, BuildInfo: &info, CatalogKeys: trusted}

		stdout, stderr, err := runCatalogCLI(t, env, "catalog")
		if err != nil || stderr != "" {
			t.Fatalf("catalog: err=%v stderr=%q", err, stderr)
		}
		if !strings.Contains(stdout, "v0.1.0 (upgrade mooctl)") || !strings.Contains(stdout, "versions: none") {
			t.Fatalf("incompatible default human output missing hint:\n%s", stdout)
		}

		jsonOut, stderr, err := runCatalogCLI(t, env, "catalog", "show", "--json")
		if err != nil || stderr != "" {
			t.Fatalf("catalog show --json: err=%v stderr=%q", err, stderr)
		}
		if !strings.Contains(jsonOut, `"default_compatible": false`) {
			t.Fatalf("JSON missing default_compatible: false:\n%s", jsonOut)
		}
	})

	t.Run("serial bump with zero component changes prints No component version changes", func(t *testing.T) {
		t.Parallel()
		cat2, sig2 := makeCLITestCatalog(t, 2, "2026-12-17T00:00:00Z", "k1", priv, nil)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/catalog.json" {
				_, _ = w.Write(cat2)
				return
			}
			_, _ = w.Write(sig2)
		}))
		defer srv.Close()

		env := Env{
			CacheDir:      t.TempDir(),
			BuildInfo:     &info,
			CatalogURL:    srv.URL,
			CatalogURLSet: true,
			CatalogKeys:   trusted,
		}
		stdout, _, err := runCatalogCLI(t, env, "catalog", "update")
		if err != nil {
			t.Fatalf("catalog update: %v", err)
		}
		if !strings.Contains(stdout, "No component version changes.") {
			t.Fatalf("unexpected stdout:\n%s", stdout)
		}
	})

	t.Run("help outputs and stdout write error propagation", func(t *testing.T) {
		t.Parallel()
		env := Env{CacheDir: t.TempDir(), BuildInfo: &info}
		rootHelp, rootErr, err := runCatalogCLI(t, env, "--help")
		if err != nil || rootErr != "" {
			t.Fatalf("mooctl --help: err=%v stderr=%q", err, rootErr)
		}
		if strings.Contains(rootHelp, "catalog") {
			t.Fatalf("mooctl --help should hide plumbing command catalog:\n%s", rootHelp)
		}
		for _, args := range [][]string{
			{"catalog", "--help"},
			{"help", "catalog"},
			{"catalog", "show", "--help"},
			{"catalog", "update", "--help"},
		} {
			out, errOut, err := runCatalogCLI(t, env, args...)
			if err != nil || errOut != "" || out == "" {
				t.Errorf("mooctl %s: err=%v stderr=%q stdout=%q", strings.Join(args, " "), err, errOut, out)
			}
		}

		var errBuf bytes.Buffer
		failEnv := Env{
			CacheDir:  t.TempDir(),
			BuildInfo: &info,
			Stdout:    errWriter{},
			Stderr:    &errBuf,
		}
		if err := New(failEnv).Run(t.Context(), []string{"mooctl", "catalog", "show"}); err == nil || !strings.Contains(err.Error(), "write failed") {
			t.Fatalf("catalog show write error = %v, want write failed", err)
		}
	})
}
