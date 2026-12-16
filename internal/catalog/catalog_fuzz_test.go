package catalog_test

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/catalog"
)

func FuzzDecodeCatalog(f *testing.F) {
	c, err := catalog.Embedded()
	if err != nil {
		f.Fatal(err)
	}
	validRaw, err := json.Marshal(c)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(validRaw)
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"schema":2,"serial":1}`))
	f.Add([]byte(`{"schema":1,"serial":1,"Serial":2}`))
	f.Add([]byte(`{"SCHEMA":1,"SERIAL":1}`))
	f.Add(append(append([]byte(nil), validRaw...), []byte(" {}")...))
	f.Add([]byte(`not json`))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := catalog.Decode(data)
		if err != nil {
			return
		}
		if got.Schema != catalog.SchemaVersion {
			t.Fatalf("Decode accepted schema %d", got.Schema)
		}
		if got.Serial < 1 {
			t.Fatalf("Decode accepted serial %d", got.Serial)
		}
		if !strings.HasSuffix(got.PublishedAt, "Z") {
			t.Fatalf("Decode accepted non-UTC published_at %q", got.PublishedAt)
		}
		if _, ok := got.Components.K3s.Versions[got.Components.K3s.Default]; !ok {
			t.Fatalf("Decode accepted k3s default %q missing from versions", got.Components.K3s.Default)
		}
		if len(got.Components.Zot.Versions[got.Components.Zot.Default].SHA256["amd64"]) != 64 {
			t.Fatalf("Decode accepted non-64-hex zot amd64 sha256")
		}
		if !strings.Contains(got.Components.Console.Versions[got.Components.Console.Default].Image, "@sha256:") {
			t.Fatalf("Decode accepted console image without @sha256:")
		}
		if !strings.HasPrefix(got.Components.CertManager.Versions[got.Components.CertManager.Default].Chart, "oci://") {
			t.Fatalf("Decode accepted non-oci cert_manager chart")
		}
		if summaries := got.ComponentSummaries("v0.1.0"); len(summaries) != 7 {
			t.Fatalf("ComponentSummaries len = %d, want 7", len(summaries))
		}
	})
}

func FuzzVerifyCatalog(f *testing.F) {
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x42}, ed25519.SeedSize))
	pub := priv.Public().(ed25519.PublicKey)
	trusted := map[string]ed25519.PublicKey{"fuzz-key": pub}

	payload := []byte(`{"schema":1,"serial":1}`)
	validSig, err := catalog.Sign(payload, "fuzz-key", priv)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(payload, validSig)
	f.Add(append(append([]byte(nil), payload...), ' '), validSig)
	f.Add(payload, []byte(`{"key_id":"unknown","signature":"AAAA"}`))
	f.Add(payload, []byte(`{"KEY_ID":"fuzz-key","SIGNATURE":"AAAA"}`))
	f.Add(payload, []byte(`{}`))
	f.Add([]byte{}, validSig)

	f.Fuzz(func(t *testing.T, rawPayload, rawSig []byte) {
		keyID, err := catalog.Verify(rawPayload, rawSig, trusted)
		if err != nil {
			return
		}
		if keyID != "fuzz-key" {
			t.Fatalf("Verify returned unexpected key_id %q", keyID)
		}
		expectedSig := base64.StdEncoding.EncodeToString(ed25519.Sign(priv, rawPayload))
		if !bytes.Contains(rawSig, []byte(`"key_id"`)) || !bytes.Contains(rawSig, []byte(`"signature"`)) {
			t.Fatalf("Verify accepted signature without exact lowercase JSON keys: %q", string(rawSig))
		}
		if !bytes.Contains(rawSig, []byte(expectedSig)) {
			t.Fatalf("Verify accepted signature not matching independent Ed25519 oracle")
		}
	})
}

func FuzzValidateBaseURL(f *testing.F) {
	f.Add("https://github.com/moostackhq/moostack/releases/download/catalog")
	f.Add("http://127.0.0.1:8080")
	f.Add("http://localhost:8080/catalog")
	f.Add("http://[::1]:8080")
	f.Add("http://example.com/catalog")
	f.Add("https://user:pass@example.com/catalog")
	f.Add("https://example.com/catalog?token=1")
	f.Add("https://example.com/catalog?")
	f.Add("file:///etc/passwd")
	f.Add("")

	f.Fuzz(func(t *testing.T, raw string) {
		clean, err := catalog.ValidateBaseURL(raw)
		if err != nil {
			return
		}
		u, err := url.Parse(clean)
		if err != nil {
			t.Fatalf("ValidateBaseURL returned unparseable URL %q: %v", clean, err)
		}
		if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			t.Fatalf("ValidateBaseURL accepted disallowed URL component in %q", clean)
		}
		if u.Scheme != "https" && u.Scheme != "http" {
			t.Fatalf("ValidateBaseURL accepted disallowed scheme %q", u.Scheme)
		}
		if strings.HasSuffix(clean, "/") {
			t.Fatalf("ValidateBaseURL kept trailing slash in %q", clean)
		}
	})
}
