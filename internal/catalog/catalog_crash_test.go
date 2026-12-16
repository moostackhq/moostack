package catalog

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func makeInternalSignedCatalog(t *testing.T, serial int64, keyID string, priv ed25519.PrivateKey) ([]byte, []byte) {
	t.Helper()
	c, err := Embedded()
	if err != nil {
		t.Fatal(err)
	}
	c.Serial = serial
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := Sign(raw, keyID, priv)
	if err != nil {
		t.Fatal(err)
	}
	return raw, sig
}

func TestWriteCachePairCrashPoints(t *testing.T) {
	t.Parallel()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"k1": pub}
	embedded1, _ := makeInternalSignedCatalog(t, 1, "k1", priv)
	cat2, sig2 := makeInternalSignedCatalog(t, 2, "k1", priv)
	cat3, sig3 := makeInternalSignedCatalog(t, 3, "k1", priv)
	cat4, sig4 := makeInternalSignedCatalog(t, 4, "k1", priv)
	cat5, sig5 := makeInternalSignedCatalog(t, 5, "k1", priv)

	crashErr := errors.New("simulated crash")

	for _, crashStep := range []int{1, 2, 3, 4} {
		t.Run(strings.Repeat("step-", 1)+string(rune('0'+crashStep)), func(t *testing.T) {
			t.Parallel()
			cacheDir := t.TempDir()
			dir := filepath.Join(cacheDir, "moostack")
			if err := ensureCacheDir(dir); err != nil {
				t.Fatal(err)
			}
			if err := writeCachePair(dir, cat3, sig3); err != nil {
				t.Fatal(err)
			}

			err := writeCachePairWithHook(dir, cat4, sig4, func(step int) error {
				if step == crashStep {
					return crashErr
				}
				return nil
			})
			if !errors.Is(err, crashErr) {
				t.Fatalf("crash step %d returned %v, want crashErr", crashStep, err)
			}

			loaded, err := Load(LoadOptions{
				CacheDir:    cacheDir,
				TrustedKeys: trusted,
				Embedded:    embedded1,
			})
			if err != nil {
				t.Fatalf("step %d: Load() after crash = %v, want old or new valid catalog", crashStep, err)
			}
			wantSerial := int64(3)
			if crashStep >= 3 {
				wantSerial = 4
			}
			if loaded.Source != SourceCached || loaded.Catalog.Serial != wantSerial {
				t.Fatalf("step %d: Load() = source %s serial %d, want cached serial %d", crashStep, loaded.Source, loaded.Catalog.Serial, wantSerial)
			}

			var servedCat, servedSig []byte
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/catalog.json":
					_, _ = w.Write(servedCat)
				case "/catalog.json.sig":
					_, _ = w.Write(servedSig)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			servedCat, servedSig = cat2, sig2
			if _, err := Update(t.Context(), UpdateOptions{
				BaseURL:     srv.URL,
				CacheDir:    cacheDir,
				TrustedKeys: trusted,
				Embedded:    embedded1,
			}); err == nil || !strings.Contains(err.Error(), "rollback") {
				t.Fatalf("step %d: rollback to serial 2 after crash = %v, want rollback refusal", crashStep, err)
			}

			servedCat, servedSig = cat5, sig5
			res, err := Update(t.Context(), UpdateOptions{
				BaseURL:     srv.URL,
				CacheDir:    cacheDir,
				TrustedKeys: trusted,
				Embedded:    embedded1,
			})
			if err != nil || res.Catalog.Serial != 5 {
				t.Fatalf("step %d: recovery update to serial 5 = %+v, %v", crashStep, res, err)
			}

			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".tmp") {
					t.Fatalf("step %d: leftover temp file %q after recovery update", crashStep, e.Name())
				}
			}
		})
	}
}

func TestExtraTrustedKeyParsingAndShadowRejection(t *testing.T) {
	pub1, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub2, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	orig := extraTrustedKey
	t.Cleanup(func() { extraTrustedKey = orig })

	extraTrustedKey = "test-1:" + base64.StdEncoding.EncodeToString(pub1) + ",test-2:" + base64.StdEncoding.EncodeToString(pub2)
	keys, err := DefaultTrustedKeys()
	if err != nil {
		t.Fatalf("valid multi extraTrustedKey: %v", err)
	}
	if len(keys["test-1"]) != ed25519.PublicKeySize || len(keys["test-2"]) != ed25519.PublicKeySize {
		t.Fatalf("missing parsed extra keys: %v", keys)
	}

	for _, bad := range []string{
		"missing-colon",
		"bad key:" + base64.StdEncoding.EncodeToString(pub1),
		"short:" + base64.StdEncoding.EncodeToString([]byte("short")),
		"bad-b64:!!!",
		"moostack-2026-01:" + base64.StdEncoding.EncodeToString(pub1),
	} {
		extraTrustedKey = bad
		if _, err := DefaultTrustedKeys(); err == nil {
			t.Errorf("DefaultTrustedKeys() with extraTrustedKey=%q succeeded, want error", bad)
		}
	}
}
