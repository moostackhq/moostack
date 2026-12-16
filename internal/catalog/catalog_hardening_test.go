package catalog_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	mathrand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"

	"github.com/moostackhq/moostack/internal/catalog"
	"github.com/moostackhq/moostack/internal/filelock"
)

func TestCaseFoldedKeysAndOCIValidators(t *testing.T) {
	t.Parallel()

	base := mustMarshalJSON(t, sampleCatalogMap())

	t.Run("case-folded duplicate keys and uppercase struct keys refused", func(t *testing.T) {
		t.Parallel()
		cases := [][]byte{
			bytes.Replace(base, []byte(`"serial":1`), []byte(`"serial":1,"Serial":99`), 1),
			bytes.Replace(base, []byte(`"schema":1`), []byte(`"Schema":2,"schema":1`), 1),
			bytes.Replace(base, []byte(`"schema":1`), []byte(`"SCHEMA":1`), 1),
			bytes.Replace(base, []byte(`"serial":1`), []byte(`"SERIAL":1`), 1),
		}
		for i, raw := range cases {
			if _, err := catalog.Decode(raw); err == nil {
				t.Errorf("case %d: Decode accepted non-canonical/case-folded JSON", i)
			}
		}

		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		trusted := map[string]ed25519.PublicKey{"k1": pub}
		sigBytes := base64.StdEncoding.EncodeToString(ed25519.Sign(priv, base))
		badSigs := []string{
			fmt.Sprintf(`{"key_id":"rogue","KEY_ID":"k1","signature":%q}`, sigBytes),
			fmt.Sprintf(`{"KEY_ID":"k1","SIGNATURE":%q}`, sigBytes),
			fmt.Sprintf(`{"key_id":"k1","Signature":%q}`, sigBytes),
		}
		for _, s := range badSigs {
			if _, err := catalog.Verify(base, []byte(s), trusted); err == nil {
				t.Errorf("Verify accepted non-canonical signature %s", s)
			}
		}
	})

	t.Run("OCI host, repo segment, and version key strictness", func(t *testing.T) {
		t.Parallel()
		hexA := strings.Repeat("a", 64)
		badImages := []string{
			"example.com:+80/org/app:v1@sha256:" + hexA,
			"example.com:0080/org/app:v1@sha256:" + hexA,
			"example.com.:5000/org/app:v1@sha256:" + hexA,
			"example.com-:5000/org/app:v1@sha256:" + hexA,
			"ghcr.io/org/a..b:v1@sha256:" + hexA,
			"ghcr.io/org/a___b:v1@sha256:" + hexA,
			"ghcr.io/org/a._b:v1@sha256:" + hexA,
		}
		for _, img := range badImages {
			m := sampleCatalogMap()
			m["components"].(map[string]any)["console"].(map[string]any)["versions"].(map[string]any)["v0.1.0"].(map[string]any)["image"] = img
			if _, err := catalog.Decode(mustMarshalJSON(t, m)); err == nil {
				t.Errorf("Decode accepted invalid image ref %q", img)
			}
		}

		goodImages := []string{
			"ghcr.io/moostackhq/console:v0.1.0@sha256:" + hexA,
			"localhost:5000/org/app__one-two.three:v1.0@sha256:" + hexA,
		}
		for _, img := range goodImages {
			if _, err := name.ParseReference(img, name.StrictValidation); err != nil {
				t.Fatalf("go-containerregistry rejected test image %q: %v", img, err)
			}
			m := sampleCatalogMap()
			m["components"].(map[string]any)["console"].(map[string]any)["versions"].(map[string]any)["v0.1.0"].(map[string]any)["image"] = img
			if _, err := catalog.Decode(mustMarshalJSON(t, m)); err != nil {
				t.Errorf("Decode rejected valid image ref %q: %v", img, err)
			}
		}

		for _, badVer := range []string{".", "..", "-flag", "v1..2"} {
			m := sampleCatalogMap()
			rp := m["components"].(map[string]any)["railpack_frontend"].(map[string]any)["versions"].(map[string]any)
			rp[badVer] = map[string]any{
				"min_mooctl":      "v0.1.0",
				"manifest_schema": 1,
				"image":           "ghcr.io/railwayapp/railpack-frontend:v0.43.0@sha256:" + hexA,
			}
			if _, err := catalog.Decode(mustMarshalJSON(t, m)); err == nil {
				t.Errorf("Decode accepted invalid version key %q", badVer)
			}
		}
	})
}

func TestURLRedactionDowngradeAndANSISanitization(t *testing.T) {
	t.Parallel()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"k1": pub}
	embedded1, _ := makeSignedCatalog(t, 1, "k1", priv, nil)

	t.Run("credentials and query tokens never leak in URL errors", func(t *testing.T) {
		t.Parallel()
		for _, bad := range []struct {
			url    string
			secret string
		}{
			{"https://alice:TOPSECRET123@example.com/catalog", "TOPSECRET123"},
			{"https://example.com/catalog?token=SECRETQUERY456", "SECRETQUERY456"},
			{"https://example.com/catalog#FRAGSECRET789", "FRAGSECRET789"},
			{"https://example.com/catalog?", "catalog?"},
		} {
			_, err := catalog.ValidateBaseURL(bad.url)
			if err == nil {
				t.Errorf("ValidateBaseURL(%q) succeeded, want error", bad.url)
				continue
			}
			if strings.Contains(err.Error(), bad.secret) {
				t.Errorf("ValidateBaseURL leaked secret %q in error: %v", bad.secret, err)
			}
		}
	})

	t.Run("HTTPS to localhost HTTP downgrade redirect refused and redirect secrets redacted", func(t *testing.T) {
		t.Parallel()
		cat2, sig2 := makeSignedCatalog(t, 2, "k1", priv, nil)
		localHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/catalog.json" {
				_, _ = w.Write(cat2)
				return
			}
			_, _ = w.Write(sig2)
		}))
		defer localHTTP.Close()

		httpsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, localHTTP.URL+"/catalog.json?X-Amz-Signature=PRESIGNED999", http.StatusFound)
		}))
		defer httpsSrv.Close()

		_, err := catalog.Update(t.Context(), catalog.UpdateOptions{
			BaseURL:     httpsSrv.URL,
			CacheDir:    t.TempDir(),
			Client:      httpsSrv.Client(),
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if err == nil || !strings.Contains(err.Error(), "downgrade") {
			t.Fatalf("HTTPS->localhost HTTP redirect = %v, want downgrade refusal", err)
		}
		if strings.Contains(err.Error(), "PRESIGNED999") {
			t.Fatalf("redirect error leaked query secret: %v", err)
		}
	})

	t.Run("raw ANSI escape in HTTP status reason phrase is not echoed", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				http.Error(w, "no hijack", http.StatusInternalServerError)
				return
			}
			conn, rw, err := hj.Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = rw.WriteString("HTTP/1.1 503 \x1b[31mINJECTED_ANSI\x1b[0m\r\nContent-Length: 0\r\n\r\n")
			_ = rw.Flush()
		}))
		defer srv.Close()

		_, err := catalog.Update(t.Context(), catalog.UpdateOptions{
			BaseURL:     srv.URL,
			CacheDir:    t.TempDir(),
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if err == nil {
			t.Fatal("503 response succeeded")
		}
		if strings.Contains(err.Error(), "\x1b") || strings.Contains(err.Error(), "INJECTED_ANSI") {
			t.Fatalf("HTTP error echoed raw ANSI status phrase: %q", err.Error())
		}
		if !strings.Contains(err.Error(), "HTTP 503 Service Unavailable") {
			t.Fatalf("unexpected 503 error: %v", err)
		}
	})
}

func TestReadOnlyLoadNoMutationAndLockCancelAndNoOpUpdate(t *testing.T) {
	t.Parallel()

	pub1, priv1, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub2, priv2, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"k1": pub1, "k2": pub2}
	embedded1, _ := makeSignedCatalog(t, 1, "k1", priv1, nil)

	t.Run("read-only Load does not create locks in empty cache dir", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		moostackDir := filepath.Join(cacheDir, "moostack")
		if err := os.MkdirAll(moostackDir, 0o700); err != nil {
			t.Fatal(err)
		}
		loaded, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if err != nil || loaded.Source != catalog.SourceEmbedded {
			t.Fatalf("Load() = %+v, %v", loaded, err)
		}
		entries, err := os.ReadDir(moostackDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("Load mutated empty cache dir: %v", entries)
		}
	})

	t.Run("symlinked locks/catalog.lock fails closed", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		moostackDir := filepath.Join(cacheDir, "moostack")
		locksDir := filepath.Join(moostackDir, "locks")
		if err := os.MkdirAll(locksDir, 0o700); err != nil {
			t.Fatal(err)
		}
		cat2, sig2 := makeSignedCatalog(t, 2, "k1", priv1, nil)
		if err := os.WriteFile(filepath.Join(moostackDir, "catalog.json"), cat2, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(moostackDir, "catalog.json.sig"), sig2, 0o600); err != nil {
			t.Fatal(err)
		}
		outside := filepath.Join(t.TempDir(), "escape.lock")
		if err := os.Symlink(outside, filepath.Join(locksDir, "catalog.lock")); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		}); err == nil {
			t.Fatal("Load followed symlinked locks/catalog.lock")
		}
		if _, err := os.Stat(outside); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("symlinked lock target was created: %v", err)
		}
	})

	t.Run("Update respects ctx cancellation while waiting on lock", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		locksDir := filepath.Join(cacheDir, "moostack", "locks")
		if err := os.MkdirAll(locksDir, 0o700); err != nil {
			t.Fatal(err)
		}
		unlock, err := filelock.LockMode(filepath.Join(locksDir, "catalog.lock"), 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer unlock()

		cat2, sig2 := makeSignedCatalog(t, 2, "k1", priv1, nil)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/catalog.json" {
				_, _ = w.Write(cat2)
				return
			}
			_, _ = w.Write(sig2)
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err = catalog.Update(ctx, catalog.UpdateOptions{
			BaseURL:     srv.URL,
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Update while locked = %v, want DeadlineExceeded", err)
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("Update took %v to cancel on lock", time.Since(start))
		}
		if _, err := os.Stat(filepath.Join(cacheDir, "moostack", "catalog.json")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("cancelled Update still wrote catalog.json")
		}
	})

	t.Run("identical update is no-op and same-serial key rotation reports Updated=true", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		cat2, sig2k1 := makeSignedCatalog(t, 2, "k1", priv1, nil)
		sig2k2, err := catalog.Sign(cat2, "k2", priv2)
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		servedCat, servedSig := cat2, sig2k1
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			c, s := servedCat, servedSig
			mu.Unlock()
			if r.URL.Path == "/catalog.json" {
				_, _ = w.Write(c)
				return
			}
			_, _ = w.Write(s)
		}))
		defer srv.Close()

		res1, err := catalog.Update(t.Context(), catalog.UpdateOptions{
			BaseURL:     srv.URL,
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if err != nil || !res1.Updated {
			t.Fatalf("first update = %+v, %v", res1, err)
		}
		res2, err := catalog.Update(t.Context(), catalog.UpdateOptions{
			BaseURL:     srv.URL,
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if err != nil || res2.Updated {
			t.Fatalf("identical update = %+v, %v, want Updated=false", res2, err)
		}

		mu.Lock()
		servedSig = sig2k2
		mu.Unlock()
		res3, err := catalog.Update(t.Context(), catalog.UpdateOptions{
			BaseURL:     srv.URL,
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if err != nil || !res3.Updated || res3.KeyID != "k2" {
			t.Fatalf("same-serial key rotation = %+v, %v, want Updated=true KeyID=k2", res3, err)
		}
	})
}

func TestSemverCompatDiffAndSummaryHardening(t *testing.T) {
	t.Parallel()

	errZeroSchema := catalog.CheckCompat("console", "v0.1.0", catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 0}, "v0.1.0")
	if errZeroSchema == nil || !strings.Contains(errZeroSchema.Error(), "manifest schema 0") {
		t.Fatalf("ManifestSchema=0 error = %v", errZeroSchema)
	}

	if err := catalog.CheckCompat("console", "v0.1.0", catalog.Compat{MinMooctl: "bad", ManifestSchema: 1}, "dev"); err == nil {
		t.Fatal("CheckCompat accepted invalid min_mooctl on dev")
	}
	if err := catalog.CheckCompat("console", "v0.1.0", catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1}, "edge+dirty"); err != nil {
		t.Fatalf("CheckCompat rejected edge+dirty: %v", err)
	}
	if err := catalog.CheckCompat("console", "v0.1.0", catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1}, "v0.1.0+bad meta!"); err == nil {
		t.Fatal("CheckCompat accepted malformed build metadata")
	}
	if err := catalog.CheckCompat("console", "v0.1.0", catalog.Compat{MinMooctl: "v0.1.0-100000000000000000000", ManifestSchema: 1}, "v0.1.0-99999999999999999999"); err == nil {
		t.Fatal("CheckCompat misordered huge numeric prerelease")
	}

	m1 := sampleCatalogMap()
	c1, err := catalog.Decode(mustMarshalJSON(t, m1))
	if err != nil {
		t.Fatal(err)
	}
	m2 := sampleCatalogMap()
	rp := m2["components"].(map[string]any)["railpack_frontend"].(map[string]any)
	rp["default"] = "0.43.0"
	c2, err := catalog.Decode(mustMarshalJSON(t, m2))
	if err != nil {
		t.Fatal(err)
	}
	diffs := catalog.Diff(c1, c2)
	if len(diffs) != 1 || diffs[0].Detail != "default -> 0.43.0" {
		t.Fatalf("Diff empty->default = %+v, want 'default -> 0.43.0'", diffs)
	}
	diffsRev := catalog.Diff(c2, c1)
	if len(diffsRev) != 1 || diffsRev[0].Detail != "default 0.43.0 removed" {
		t.Fatalf("Diff default->empty = %+v, want 'default 0.43.0 removed'", diffsRev)
	}

	m3 := sampleCatalogMap()
	m3["components"].(map[string]any)["console"].(map[string]any)["versions"].(map[string]any)["v0.1.0"].(map[string]any)["min_mooctl"] = "v0.2.0"
	c3, err := catalog.Decode(mustMarshalJSON(t, m3))
	if err != nil {
		t.Fatal(err)
	}
	summaries := c3.ComponentSummaries("v0.1.0")
	for _, s := range summaries {
		if s.Name == "console" {
			if s.DefaultCompatible == nil || *s.DefaultCompatible {
				t.Fatalf("console DefaultCompatible = %v, want false", s.DefaultCompatible)
			}
			b, err := json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(b), `"default_compatible":false`) {
				t.Fatalf("JSON omitted default_compatible:false: %s", string(b))
			}
		}
	}
}

func TestUpdateHTTPFaultsAndContract(t *testing.T) {
	t.Parallel()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"k1": pub}
	embedded1, _ := makeSignedCatalog(t, 1, "k1", priv, nil)
	cat2, sig2 := makeSignedCatalog(t, 2, "k1", priv, nil)

	t.Run("HTTPS cross-host redirect with presigned query token succeeds", func(t *testing.T) {
		t.Parallel()
		cdn := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/blob/catalog.json" {
				_, _ = w.Write(cat2)
				return
			}
			_, _ = w.Write(sig2)
		}))
		defer cdn.Close()

		gh := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/catalog.json":
				http.Redirect(w, r, cdn.URL+"/blob/catalog.json?jwt=SIGNED_TOKEN", http.StatusFound)
			case "/catalog.json.sig":
				http.Redirect(w, r, cdn.URL+"/blob/catalog.json.sig?jwt=SIGNED_TOKEN", http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		}))
		defer gh.Close()

		pool := gh.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs.Clone()
		pool.AddCert(cdn.Certificate())
		tr := gh.Client().Transport.(*http.Transport).Clone()
		tr.TLSClientConfig.RootCAs = pool
		client := &http.Client{Transport: tr, Timeout: 5 * time.Second}

		res, err := catalog.Update(t.Context(), catalog.UpdateOptions{
			BaseURL:     gh.URL,
			CacheDir:    t.TempDir(),
			Client:      client,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if err != nil || res.Catalog.Serial != 2 {
			t.Fatalf("cross-host HTTPS redirect update = %+v, %v", res, err)
		}
	})

	t.Run("cut connection, timeout, 500 on sig, chunked oversize sig, redirect loop preserve cache", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/catalog.json" {
				_, _ = w.Write(cat2)
				return
			}
			_, _ = w.Write(sig2)
		}))
		defer goodSrv.Close()
		if _, err := catalog.Update(t.Context(), catalog.UpdateOptions{
			BaseURL:     goodSrv.URL,
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		}); err != nil {
			t.Fatal(err)
		}

		var bigcatSigHits int
		var hitMu sync.Mutex
		faultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/cut/catalog.json":
				hj, _ := w.(http.Hijacker)
				conn, rw, _ := hj.Hijack()
				_, _ = rw.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 500\r\n\r\n{\"schema\":1")
				_ = rw.Flush()
				conn.Close()
			case "/slow/catalog.json":
				time.Sleep(400 * time.Millisecond)
			case "/sig500/catalog.json":
				_, _ = w.Write(cat2)
			case "/sig500/catalog.json.sig":
				http.Error(w, "boom", http.StatusInternalServerError)
			case "/bigcat/catalog.json":
				fl, _ := w.(http.Flusher)
				chunk := bytes.Repeat([]byte(" "), 32*1024)
				for range 34 {
					if _, err := w.Write(chunk); err != nil {
						return
					}
					if fl != nil {
						fl.Flush()
					}
				}
			case "/bigcat/catalog.json.sig":
				hitMu.Lock()
				bigcatSigHits++
				hitMu.Unlock()
				_, _ = w.Write(sig2)
			case "/bigsig/catalog.json":
				_, _ = w.Write(cat2)
			case "/bigsig/catalog.json.sig":
				fl, _ := w.(http.Flusher)
				for range 6 {
					_, _ = w.Write(bytes.Repeat([]byte("a"), 1024))
					if fl != nil {
						fl.Flush()
					}
				}
			case "/loop/catalog.json":
				http.Redirect(w, r, "/loop/catalog.json", http.StatusFound)
			}
		}))
		defer faultSrv.Close()

		for _, tc := range []struct {
			path    string
			wantSub string
		}{
			{"/cut", "fetching catalog.json:"},
			{"/slow", "fetching catalog.json:"},
			{"/sig500", "fetching catalog.json.sig: HTTP 500 Internal Server Error"},
			{"/bigcat", "fetching catalog.json: response exceeds maximum size"},
			{"/bigsig", "fetching catalog.json.sig: response exceeds maximum size"},
			{"/loop", "stopped after 10 redirects"},
		} {
			_, err := catalog.Update(t.Context(), catalog.UpdateOptions{
				BaseURL:     faultSrv.URL + tc.path,
				CacheDir:    cacheDir,
				Client:      &http.Client{Timeout: 120 * time.Millisecond},
				TrustedKeys: trusted,
				Embedded:    embedded1,
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("fault %s = %v, want substring %q", tc.path, err, tc.wantSub)
			}
		}
		hitMu.Lock()
		gotBigcatSigHits := bigcatSigHits
		hitMu.Unlock()
		if gotBigcatSigHits != 0 {
			t.Fatalf("oversized chunked catalog.json still fetched catalog.json.sig (%d hits)", gotBigcatSigHits)
		}

		loaded, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embedded1,
		})
		if err != nil || loaded.Source != catalog.SourceCached || loaded.Catalog.Serial != 2 {
			t.Fatalf("cache corrupted after HTTP faults: %+v, %v", loaded, err)
		}
	})
}

func TestMultiProcessCatalogContention(t *testing.T) {
	if os.Getenv("CATALOG_MP_HELPER") == "1" {
		pubRaw, err := base64.StdEncoding.DecodeString(os.Getenv("CATALOG_MP_PUB"))
		if err != nil {
			os.Exit(2)
		}
		trusted := map[string]ed25519.PublicKey{"k1": ed25519.PublicKey(pubRaw)}
		cacheDir := os.Getenv("CATALOG_MP_CACHE")
		baseURL := os.Getenv("CATALOG_MP_URL")
		for range 5 {
			_, _ = catalog.Update(context.Background(), catalog.UpdateOptions{
				BaseURL:     baseURL,
				CacheDir:    cacheDir,
				TrustedKeys: trusted,
			})
			if _, err := catalog.Load(catalog.LoadOptions{
				CacheDir:    cacheDir,
				TrustedKeys: trusted,
			}); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(3)
			}
		}
		os.Exit(0)
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cat2, sig2 := makeSignedCatalog(t, 2, "k1", priv, nil)
	cat3, sig3 := makeSignedCatalog(t, 3, "k1", priv, nil)

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/catalog.json" {
			_, _ = w.Write(cat2)
			return
		}
		_, _ = w.Write(sig2)
	}))
	defer srv2.Close()
	srv3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/catalog.json" {
			_, _ = w.Write(cat3)
			return
		}
		_, _ = w.Write(sig3)
	}))
	defer srv3.Close()

	cacheDir := t.TempDir()
	pubB64 := base64.StdEncoding.EncodeToString(pub)
	urls := []string{srv2.URL, srv3.URL, srv2.URL, srv3.URL}
	var wg sync.WaitGroup
	errs := make(chan error, len(urls))
	for _, u := range urls {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMultiProcessCatalogContention$")
			cmd.Env = append(os.Environ(),
				"CATALOG_MP_HELPER=1",
				"CATALOG_MP_PUB="+pubB64,
				"CATALOG_MP_CACHE="+cacheDir,
				"CATALOG_MP_URL="+target,
			)
			if out, err := cmd.CombinedOutput(); err != nil {
				errs <- fmt.Errorf("%s: %v\n%s", target, err, string(out))
			}
		}(u)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	loaded, err := catalog.Load(catalog.LoadOptions{
		CacheDir:    cacheDir,
		TrustedKeys: map[string]ed25519.PublicKey{"k1": pub},
	})
	if err != nil || loaded.Source != catalog.SourceCached || loaded.Catalog.Serial != 3 {
		t.Fatalf("final multi-process state = %+v, %v, want cached serial 3", loaded, err)
	}
	entries, err := os.ReadDir(filepath.Join(cacheDir, "moostack"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("leftover temp file after multi-process contention: %s", e.Name())
		}
	}
}

func TestCatalogPropertyInvariantsAndCacheStateMachine(t *testing.T) {
	t.Parallel()

	t.Run("Decode-Marshal round-trip and Sign-Verify single-bit flip property", func(t *testing.T) {
		t.Parallel()
		rng := mathrand.New(mathrand.NewPCG(15, 20261216))
		for i := range 25 {
			pub, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			m := sampleCatalogMap()
			m["serial"] = int64(rng.IntN(1000) + 1)
			raw := mustMarshalJSON(t, m)
			decoded, err := catalog.Decode(raw)
			if err != nil {
				t.Fatalf("iter %d Decode: %v", i, err)
			}
			reEncoded, err := json.Marshal(decoded)
			if err != nil {
				t.Fatal(err)
			}
			decoded2, err := catalog.Decode(reEncoded)
			if err != nil {
				t.Fatalf("iter %d re-Decode: %v", i, err)
			}
			if len(catalog.Diff(decoded, decoded2)) != 0 || decoded.Serial != decoded2.Serial {
				t.Fatalf("iter %d round-trip mismatch", i)
			}

			kid := fmt.Sprintf("key-%d", i)
			sig, err := catalog.Sign(raw, kid, priv)
			if err != nil {
				t.Fatal(err)
			}
			trusted := map[string]ed25519.PublicKey{kid: pub}
			if gotID, err := catalog.Verify(raw, sig, trusted); err != nil || gotID != kid {
				t.Fatalf("iter %d Verify: %q, %v", i, gotID, err)
			}
			flipped := append([]byte(nil), raw...)
			idx := rng.IntN(len(flipped))
			flipped[idx] ^= 1 << uint(rng.IntN(8))
			if _, err := catalog.Verify(flipped, sig, trusted); err == nil {
				t.Fatalf("iter %d Verify accepted bit-flipped payload at byte %d", i, idx)
			}
		}
	})

	t.Run("cache state machine model check", func(t *testing.T) {
		t.Parallel()
		rng := mathrand.New(mathrand.NewPCG(16, 20261216))
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		_, roguePriv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		trusted := map[string]ed25519.PublicKey{"k1": pub}
		embedded2, _ := makeSignedCatalog(t, 2, "k1", priv, nil)

		var mu sync.Mutex
		var servedCat, servedSig []byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			c, s := servedCat, servedSig
			mu.Unlock()
			if r.URL.Path == "/catalog.json" {
				_, _ = w.Write(c)
				return
			}
			_, _ = w.Write(s)
		}))
		defer srv.Close()

		cacheDir := t.TempDir()
		moostackDir := filepath.Join(cacheDir, "moostack")
		modelState := "absent"
		modelSerial := int64(2)

		for step := range 40 {
			op := rng.IntN(6)
			switch op {
			case 0:
				loaded, err := catalog.Load(catalog.LoadOptions{
					CacheDir:    cacheDir,
					TrustedKeys: trusted,
					Embedded:    embedded2,
				})
				if modelState == "tampered" {
					if err == nil {
						t.Fatalf("step %d: Load succeeded in tampered state", step)
					}
				} else {
					if err != nil {
						t.Fatalf("step %d: Load failed in state %s: %v", step, modelState, err)
					}
					if loaded.Catalog.Serial != modelSerial {
						t.Fatalf("step %d: Load serial = %d, want %d", step, loaded.Catalog.Serial, modelSerial)
					}
				}
			case 1:
				nextSerial := modelSerial + int64(rng.IntN(2))
				cat, sig := makeSignedCatalog(t, nextSerial, "k1", priv, nil)
				mu.Lock()
				servedCat, servedSig = cat, sig
				mu.Unlock()
				res, err := catalog.Update(t.Context(), catalog.UpdateOptions{
					BaseURL:     srv.URL,
					CacheDir:    cacheDir,
					TrustedKeys: trusted,
					Embedded:    embedded2,
				})
				if err != nil || res.Catalog.Serial != nextSerial {
					t.Fatalf("step %d: valid update to %d failed: %+v, %v", step, nextSerial, res, err)
				}
				modelState = "valid"
				modelSerial = nextSerial
			case 2:
				oldSerial := max(int64(1), modelSerial-1)
				if modelState == "tampered" && oldSerial >= 2 {
					continue
				}
				if oldSerial >= modelSerial {
					continue
				}
				cat, sig := makeSignedCatalog(t, oldSerial, "k1", priv, nil)
				mu.Lock()
				servedCat, servedSig = cat, sig
				mu.Unlock()
				if _, err := catalog.Update(t.Context(), catalog.UpdateOptions{
					BaseURL:     srv.URL,
					CacheDir:    cacheDir,
					TrustedKeys: trusted,
					Embedded:    embedded2,
				}); err == nil {
					t.Fatalf("step %d: rollback to %d succeeded (floor %d)", step, oldSerial, modelSerial)
				}
			case 3:
				cat, _ := makeSignedCatalog(t, modelSerial+1, "k1", priv, nil)
				forged, _ := catalog.Sign(cat, "k1", roguePriv)
				mu.Lock()
				servedCat, servedSig = cat, forged
				mu.Unlock()
				if _, err := catalog.Update(t.Context(), catalog.UpdateOptions{
					BaseURL:     srv.URL,
					CacheDir:    cacheDir,
					TrustedKeys: trusted,
					Embedded:    embedded2,
				}); err == nil {
					t.Fatalf("step %d: forged update succeeded", step)
				}
			case 4:
				if err := os.MkdirAll(moostackDir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(moostackDir, "catalog.json"), []byte("tampered"), 0o600); err != nil {
					t.Fatal(err)
				}
				modelState = "tampered"
				modelSerial = 2
			case 5:
				if err := os.MkdirAll(moostackDir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(moostackDir, "catalog.json.deadbeef.tmp"), []byte("orphan"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
	})
}

func TestCatalogTestSeamsStaticGuard(t *testing.T) {
	t.Parallel()

	repoRoot := filepath.Join("..", "..")
	fset := token.NewFileSet()
	err := filepath.WalkDir(repoRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".yml") || strings.HasSuffix(path, ".yaml") {
			if strings.Contains(filepath.ToSlash(path), ".github/workflows/") {
				data, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				if strings.Contains(string(data), "extraTrustedKey") {
					t.Errorf("workflow %s references extraTrustedKey", path)
				}
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.KeyValueExpr:
				if id, ok := node.Key.(*ast.Ident); ok && id.Name == "CatalogKeys" {
					t.Errorf("non-test file %s sets CatalogKeys in composite literal", path)
				}
			case *ast.AssignStmt:
				for _, lhs := range node.Lhs {
					switch l := lhs.(type) {
					case *ast.Ident:
						if l.Name == "extraTrustedKey" {
							t.Errorf("non-test file %s assigns extraTrustedKey", path)
						}
					case *ast.SelectorExpr:
						if l.Sel.Name == "CatalogKeys" || l.Sel.Name == "extraTrustedKey" {
							t.Errorf("non-test file %s assigns %s", path, l.Sel.Name)
						}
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
