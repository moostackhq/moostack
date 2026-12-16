package catalog_test

import (
	"bytes"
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
	"sync"
	"testing"

	"github.com/moostackhq/moostack/internal/catalog"
)

func TestEmbeddedCatalogIsValid(t *testing.T) {
	t.Parallel()

	c, err := catalog.Embedded()
	if err != nil {
		t.Fatalf("Embedded() error = %v", err)
	}
	if c.Schema != catalog.SchemaVersion {
		t.Fatalf("Schema = %d, want %d", c.Schema, catalog.SchemaVersion)
	}
	if c.Serial < 1 {
		t.Fatalf("Serial = %d, want >= 1", c.Serial)
	}
	if !strings.HasSuffix(c.PublishedAt, "Z") {
		t.Fatalf("PublishedAt = %q, want RFC 3339 UTC ending in Z", c.PublishedAt)
	}

	k3sVer, ok := c.Components.K3s.Versions[c.Components.K3s.Default]
	if !ok {
		t.Fatalf("k3s default %q not found in versions", c.Components.K3s.Default)
	}
	if k3sVer.InstallScriptSHA256 != "ed01f89fd977bf20ac1516bbebf8370bf3ddbaa55dac8aba610956a4c78cc00b" {
		t.Fatalf("k3s install_script_sha256 = %q", k3sVer.InstallScriptSHA256)
	}

	zotVer, ok := c.Components.Zot.Versions["v2.1.23"]
	if !ok {
		t.Fatalf("zot v2.1.23 missing")
	}
	if zotVer.SHA256["amd64"] != "8a6e77686bc0e7751766c49828cff6c66b115c854d350c9d936b855463f6c973" {
		t.Fatalf("zot amd64 sha256 = %q", zotVer.SHA256["amd64"])
	}
	if zotVer.SHA256["arm64"] != "931d687899cc4b1fcad4c026d2792df6132e6de1b2f329aa730dccee14ec0395" {
		t.Fatalf("zot arm64 sha256 = %q", zotVer.SHA256["arm64"])
	}

	cmVer, ok := c.Components.CertManager.Versions["v1.21.3"]
	if !ok {
		t.Fatalf("cert_manager v1.21.3 missing")
	}
	if cmVer.Chart != "oci://quay.io/jetstack/charts/cert-manager@sha256:e482675aec32862d323a9218293ff7de81192337998615e4378c56498473f240" {
		t.Fatalf("cert_manager chart = %q", cmVer.Chart)
	}
	if cmVer.Images.Controller != "sha256:9f4f96a33c7774cef24466fcd85031997531a03a8d117f151126baa8d1290dcc" {
		t.Fatalf("cert_manager controller digest = %q", cmVer.Images.Controller)
	}

	rpVer, ok := c.Components.RailpackFrontend.Versions["0.43.0"]
	if !ok {
		t.Fatalf("railpack_frontend 0.43.0 missing")
	}
	if rpVer.Image != "ghcr.io/railwayapp/railpack-frontend:v0.43.0@sha256:355ef61fae6f2551103cd8b10c710cb07167dd353d561f15c69b8d7ac1c676cc" {
		t.Fatalf("railpack_frontend 0.43.0 image = %q", rpVer.Image)
	}
}

func sampleCatalogMap() map[string]any {
	hexA := strings.Repeat("a", 64)
	hexB := strings.Repeat("b", 64)
	return map[string]any{
		"schema":       1,
		"serial":       1,
		"published_at": "2026-12-16T00:00:00Z",
		"components": map[string]any{
			"k3s": map[string]any{
				"default": "v1.37.2+k3s1",
				"versions": map[string]any{
					"v1.37.2+k3s1": map[string]any{
						"min_mooctl":            "v0.1.0",
						"manifest_schema":       1,
						"install_script_sha256": hexA,
						"sha256":                map[string]any{"amd64": hexA, "arm64": hexB},
					},
				},
			},
			"zot": map[string]any{
				"default": "v2.1.23",
				"versions": map[string]any{
					"v2.1.23": map[string]any{
						"min_mooctl":      "v0.1.0",
						"manifest_schema": 1,
						"sha256":          map[string]any{"amd64": hexA, "arm64": hexB},
					},
				},
			},
			"console": map[string]any{
				"default": "v0.1.0",
				"versions": map[string]any{
					"v0.1.0": map[string]any{
						"min_mooctl":      "v0.1.0",
						"manifest_schema": 1,
						"image":           "ghcr.io/moostackhq/console:v0.1.0@sha256:" + hexA,
					},
				},
			},
			"cert_manager": map[string]any{
				"default": "v1.21.3",
				"versions": map[string]any{
					"v1.21.3": map[string]any{
						"min_mooctl":      "v0.1.0",
						"manifest_schema": 1,
						"chart":           "oci://quay.io/jetstack/charts/cert-manager@sha256:" + hexA,
						"images": map[string]any{
							"controller":      "sha256:" + hexA,
							"webhook":         "sha256:" + hexA,
							"cainjector":      "sha256:" + hexA,
							"acmesolver":      "sha256:" + hexA,
							"startupapicheck": "sha256:" + hexA,
						},
					},
				},
			},
			"metrics_server": map[string]any{
				"default": "v0.9.0",
				"versions": map[string]any{
					"v0.9.0": map[string]any{
						"min_mooctl":      "v0.1.0",
						"manifest_schema": 1,
						"image":           "registry.k8s.io/metrics-server/metrics-server:v0.9.0@sha256:" + hexA,
					},
				},
			},
			"hetzner_csi": map[string]any{
				"default": "v2.25.0",
				"versions": map[string]any{
					"v2.25.0": map[string]any{
						"min_mooctl":      "v0.1.0",
						"manifest_schema": 1,
						"images": map[string]any{
							"driver":                "docker.io/hetznercloud/hcloud-csi-driver:v2.25.0@sha256:" + hexA,
							"attacher":              "registry.k8s.io/sig-storage/csi-attacher:v4.13.1@sha256:" + hexA,
							"provisioner":           "registry.k8s.io/sig-storage/csi-provisioner:v6.4.1@sha256:" + hexA,
							"resizer":               "registry.k8s.io/sig-storage/csi-resizer:v2.3.1@sha256:" + hexA,
							"node_driver_registrar": "registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.18.1@sha256:" + hexA,
							"livenessprobe":         "registry.k8s.io/sig-storage/livenessprobe:v2.20.1@sha256:" + hexA,
						},
					},
				},
			},
			"railpack_frontend": map[string]any{
				"versions": map[string]any{
					"0.43.0": map[string]any{
						"min_mooctl":      "v0.1.0",
						"manifest_schema": 1,
						"image":           "ghcr.io/railwayapp/railpack-frontend:v0.43.0@sha256:" + hexA,
					},
				},
			},
		},
	}
}

func mustMarshalJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return b
}

func TestDecodeCatalogValidation(t *testing.T) {
	t.Parallel()

	t.Run("valid catalog decodes cleanly", func(t *testing.T) {
		t.Parallel()
		c, err := catalog.Decode(mustMarshalJSON(t, sampleCatalogMap()))
		if err != nil {
			t.Fatalf("Decode() unexpected error = %v", err)
		}
		if c.Serial != 1 || c.Components.Console.Default != "v0.1.0" {
			t.Fatalf("unexpected decoded catalog: %+v", c)
		}
	})

	t.Run("valid RFC 3339 UTC fractional seconds accepted", func(t *testing.T) {
		t.Parallel()
		m := sampleCatalogMap()
		m["published_at"] = "2026-12-16T00:00:00.5Z"
		if _, err := catalog.Decode(mustMarshalJSON(t, m)); err != nil {
			t.Fatalf("Decode() rejected fractional UTC RFC 3339: %v", err)
		}
	})

	cases := []struct {
		name    string
		mutate  func(m map[string]any)
		raw     func(base []byte) []byte
		wantErr string
	}{
		{
			name:    "unsupported schema 2",
			mutate:  func(m map[string]any) { m["schema"] = 2 },
			wantErr: "unsupported catalog schema 2",
		},
		{
			name:    "schema 0",
			mutate:  func(m map[string]any) { m["schema"] = 0 },
			wantErr: "schema",
		},
		{
			name:    "unknown top-level field",
			mutate:  func(m map[string]any) { m["extra"] = true },
			wantErr: "unknown field",
		},
		{
			name: "unknown nested field",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				zot := comps["zot"].(map[string]any)
				zot["unexpected"] = "nope"
			},
			wantErr: "unknown field",
		},
		{
			name:    "serial 0 refused",
			mutate:  func(m map[string]any) { m["serial"] = 0 },
			wantErr: "serial",
		},
		{
			name:    "non-UTC published_at refused",
			mutate:  func(m map[string]any) { m["published_at"] = "2026-12-16T00:00:00+02:00" },
			wantErr: "published_at",
		},
		{
			name:    "malformed published_at refused",
			mutate:  func(m map[string]any) { m["published_at"] = "not-a-date" },
			wantErr: "published_at",
		},
		{
			name: "default missing from versions",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				comps["zot"].(map[string]any)["default"] = "v9.9.9"
			},
			wantErr: "default",
		},
		{
			name: "empty default for required component",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				comps["console"].(map[string]any)["default"] = ""
			},
			wantErr: "default",
		},
		{
			name: "uppercase hex sha256 refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["zot"].(map[string]any)["versions"].(map[string]any)
				vers["v2.1.23"].(map[string]any)["sha256"].(map[string]any)["amd64"] = strings.Repeat("A", 64)
			},
			wantErr: "sha256",
		},
		{
			name: "missing arm64 sha256 refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["k3s"].(map[string]any)["versions"].(map[string]any)
				delete(vers["v1.37.2+k3s1"].(map[string]any)["sha256"].(map[string]any), "arm64")
			},
			wantErr: "arm64",
		},
		{
			name: "tag-only image ref without digest refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["console"].(map[string]any)["versions"].(map[string]any)
				vers["v0.1.0"].(map[string]any)["image"] = "ghcr.io/moostackhq/console:v0.1.0"
			},
			wantErr: "image",
		},
		{
			name: "digest-only image ref without tag refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["metrics_server"].(map[string]any)["versions"].(map[string]any)
				vers["v0.9.0"].(map[string]any)["image"] = "registry.k8s.io/metrics-server/metrics-server@sha256:" + strings.Repeat("a", 64)
			},
			wantErr: "image",
		},
		{
			name: "non-oci cert_manager chart refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["cert_manager"].(map[string]any)["versions"].(map[string]any)
				vers["v1.21.3"].(map[string]any)["chart"] = "https://charts.jetstack.io/cert-manager@sha256:" + strings.Repeat("a", 64)
			},
			wantErr: "chart",
		},
		{
			name: "missing cert_manager image digest refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["cert_manager"].(map[string]any)["versions"].(map[string]any)
				delete(vers["v1.21.3"].(map[string]any)["images"].(map[string]any), "webhook")
			},
			wantErr: "webhook",
		},
		{
			name: "missing hetzner_csi sidecar image refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["hetzner_csi"].(map[string]any)["versions"].(map[string]any)
				delete(vers["v2.25.0"].(map[string]any)["images"].(map[string]any), "livenessprobe")
			},
			wantErr: "livenessprobe",
		},
		{
			name: "invalid min_mooctl refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["zot"].(map[string]any)["versions"].(map[string]any)
				vers["v2.1.23"].(map[string]any)["min_mooctl"] = "0.1.0"
			},
			wantErr: "min_mooctl",
		},
		{
			name: "zero manifest_schema refused",
			mutate: func(m map[string]any) {
				comps := m["components"].(map[string]any)
				vers := comps["zot"].(map[string]any)["versions"].(map[string]any)
				vers["v2.1.23"].(map[string]any)["manifest_schema"] = 0
			},
			wantErr: "manifest_schema",
		},
		{
			name: "trailing JSON token refused",
			raw: func(base []byte) []byte {
				return append(base, []byte(" {}")...)
			},
			wantErr: "trailing",
		},
		{
			name: "duplicate JSON key refused",
			raw: func(base []byte) []byte {
				return bytes.Replace(base, []byte(`"serial":1`), []byte(`"serial":1,"serial":2`), 1)
			},
			wantErr: "duplicate",
		},
		{
			name: "oversized catalog refused",
			raw: func(base []byte) []byte {
				return append(base, bytes.Repeat([]byte(" "), catalog.MaxCatalogBytes+1)...)
			},
			wantErr: "maximum size",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := sampleCatalogMap()
			if tc.mutate != nil {
				tc.mutate(m)
			}
			raw := mustMarshalJSON(t, m)
			if tc.raw != nil {
				raw = tc.raw(raw)
			}
			_, err := catalog.Decode(raw)
			if err == nil {
				t.Fatalf("Decode() succeeded, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Decode() error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestVerifyCatalog(t *testing.T) {
	t.Parallel()

	pub1, priv1, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub2, priv2, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, roguePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{
		"key-2026-01": pub1,
		"key-2026-02": pub2,
	}

	raw := mustMarshalJSON(t, sampleCatalogMap())
	sig1, err := catalog.Sign(raw, "key-2026-01", priv1)
	if err != nil {
		t.Fatalf("Sign(key1): %v", err)
	}
	sig2, err := catalog.Sign(raw, "key-2026-02", priv2)
	if err != nil {
		t.Fatalf("Sign(key2): %v", err)
	}

	t.Run("valid primary key", func(t *testing.T) {
		t.Parallel()
		kid, err := catalog.Verify(raw, sig1, trusted)
		if err != nil {
			t.Fatalf("Verify() error = %v", err)
		}
		if kid != "key-2026-01" {
			t.Fatalf("key_id = %q, want key-2026-01", kid)
		}
	})

	t.Run("valid rotated key", func(t *testing.T) {
		t.Parallel()
		kid, err := catalog.Verify(raw, sig2, trusted)
		if err != nil {
			t.Fatalf("Verify() error = %v", err)
		}
		if kid != "key-2026-02" {
			t.Fatalf("key_id = %q, want key-2026-02", kid)
		}
	})

	t.Run("unknown key_id refused", func(t *testing.T) {
		t.Parallel()
		rogueSig, err := catalog.Sign(raw, "rogue-key", roguePriv)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Verify(raw, rogueSig, trusted); err == nil || !strings.Contains(err.Error(), "unknown") {
			t.Fatalf("Verify() = %v, want unknown key error", err)
		}
	})

	t.Run("forged signature with known key_id refused", func(t *testing.T) {
		t.Parallel()
		forgedSig, err := catalog.Sign(raw, "key-2026-01", roguePriv)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Verify(raw, forgedSig, trusted); err == nil || !strings.Contains(err.Error(), "signature") {
			t.Fatalf("Verify() = %v, want invalid signature error", err)
		}
	})

	t.Run("tampered payload refused even for whitespace change", func(t *testing.T) {
		t.Parallel()
		tampered := append(append([]byte(nil), raw...), '\n')
		if _, err := catalog.Verify(tampered, sig1, trusted); err == nil {
			t.Fatal("Verify() succeeded on payload with appended newline")
		}
	})

	t.Run("tampered signature byte refused", func(t *testing.T) {
		t.Parallel()
		var parsed struct {
			KeyID     string `json:"key_id"`
			Signature string `json:"signature"`
		}
		if err := json.Unmarshal(sig1, &parsed); err != nil {
			t.Fatal(err)
		}
		sigBytes, err := base64.StdEncoding.DecodeString(parsed.Signature)
		if err != nil {
			t.Fatal(err)
		}
		sigBytes[0] ^= 0xff
		parsed.Signature = base64.StdEncoding.EncodeToString(sigBytes)
		badSig := mustMarshalJSON(t, parsed)
		if _, err := catalog.Verify(raw, badSig, trusted); err == nil {
			t.Fatal("Verify() succeeded with flipped signature bit")
		}
	})

	t.Run("truncated signature refused", func(t *testing.T) {
		t.Parallel()
		badSig := mustMarshalJSON(t, map[string]string{
			"key_id":    "key-2026-01",
			"signature": base64.StdEncoding.EncodeToString([]byte("short")),
		})
		if _, err := catalog.Verify(raw, badSig, trusted); err == nil {
			t.Fatal("Verify() succeeded on truncated signature")
		}
	})

	t.Run("unknown field in signature refused", func(t *testing.T) {
		t.Parallel()
		badSig := mustMarshalJSON(t, map[string]string{
			"key_id":    "key-2026-01",
			"signature": base64.StdEncoding.EncodeToString(ed25519.Sign(priv1, raw)),
			"extra":     "nope",
		})
		if _, err := catalog.Verify(raw, badSig, trusted); err == nil || !strings.Contains(err.Error(), "unknown field") {
			t.Fatalf("Verify() = %v, want unknown field error", err)
		}
	})

	t.Run("oversized signature refused", func(t *testing.T) {
		t.Parallel()
		big := append(append([]byte(nil), sig1...), bytes.Repeat([]byte(" "), catalog.MaxSignatureBytes+1)...)
		if _, err := catalog.Verify(raw, big, trusted); err == nil {
			t.Fatal("Verify() succeeded on oversized signature")
		}
	})

	t.Run("malformed trusted public key length refused", func(t *testing.T) {
		t.Parallel()
		badKeys := map[string]ed25519.PublicKey{"key-2026-01": ed25519.PublicKey("short")}
		if _, err := catalog.Verify(raw, sig1, badKeys); err == nil {
			t.Fatal("Verify() succeeded with short public key")
		}
	})
}

func TestDefaultTrustedKeysWellFormed(t *testing.T) {
	t.Parallel()

	keys, err := catalog.DefaultTrustedKeys()
	if err != nil {
		t.Fatalf("DefaultTrustedKeys() error = %v", err)
	}
	if len(keys) == 0 {
		t.Fatal("DefaultTrustedKeys() returned empty map")
	}
	for id, pub := range keys {
		if len(pub) != ed25519.PublicKeySize {
			t.Fatalf("trusted key %q has length %d, want %d", id, len(pub), ed25519.PublicKeySize)
		}
	}
	keys["mutated"] = make(ed25519.PublicKey, ed25519.PublicKeySize)
	again, err := catalog.DefaultTrustedKeys()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := again["mutated"]; ok {
		t.Fatal("mutating returned DefaultTrustedKeys() map mutated package state")
	}
}

func TestCompatCheck(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		mooctlVer string
		compat    catalog.Compat
		wantOK    bool
		wantSub   string
	}{
		{
			name:      "exact match",
			mooctlVer: "v0.1.0",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			wantOK:    true,
		},
		{
			name:      "newer mooctl",
			mooctlVer: "v0.2.0",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			wantOK:    true,
		},
		{
			name:      "older mooctl refused",
			mooctlVer: "v0.0.9",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			wantOK:    false,
			wantSub:   "upgrade mooctl",
		},
		{
			name:      "prerelease below release refused",
			mooctlVer: "v0.1.0-rc.1",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			wantOK:    false,
			wantSub:   "v0.1.0",
		},
		{
			name:      "numeric prerelease comparison",
			mooctlVer: "v0.1.0-rc.2",
			compat:    catalog.Compat{MinMooctl: "v0.1.0-rc.10", ManifestSchema: 1},
			wantOK:    false,
			wantSub:   "v0.1.0-rc.10",
		},
		{
			name:      "numeric prerelease passes when newer",
			mooctlVer: "v0.1.0-rc.10",
			compat:    catalog.Compat{MinMooctl: "v0.1.0-rc.2", ManifestSchema: 1},
			wantOK:    true,
		},
		{
			name:      "dev build passes min_mooctl with schema 1",
			mooctlVer: "dev",
			compat:    catalog.Compat{MinMooctl: "v9.9.9", ManifestSchema: 1},
			wantOK:    true,
		},
		{
			name:      "edge build passes min_mooctl with schema 1",
			mooctlVer: "edge",
			compat:    catalog.Compat{MinMooctl: "v9.9.9", ManifestSchema: 1},
			wantOK:    true,
		},
		{
			name:      "dev build refused on unsupported manifest_schema",
			mooctlVer: "dev",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 2},
			wantOK:    false,
			wantSub:   "manifest schema 2",
		},
		{
			name:      "release build refused on unsupported manifest_schema",
			mooctlVer: "v1.0.0",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 2},
			wantOK:    false,
			wantSub:   "upgrade mooctl",
		},
		{
			name:      "older build metadata suffixed version refused",
			mooctlVer: "v0.0.9+g1234",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			wantOK:    false,
			wantSub:   "upgrade mooctl",
		},
		{
			name:      "newer build metadata suffixed version accepted",
			mooctlVer: "v0.1.0+g1234",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			wantOK:    true,
		},
		{
			name:      "unparseable version fails closed",
			mooctlVer: "custom-build",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			wantOK:    false,
			wantSub:   "upgrade mooctl",
		},
		{
			name:      "empty version fails closed",
			mooctlVer: "",
			compat:    catalog.Compat{MinMooctl: "v0.1.0", ManifestSchema: 1},
			wantOK:    false,
			wantSub:   "upgrade mooctl",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := catalog.CheckCompat("console", "v0.2.0", tc.compat, tc.mooctlVer)
			if tc.wantOK {
				if err != nil {
					t.Fatalf("CheckCompat() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("CheckCompat() = nil, want error containing %q", tc.wantSub)
			}
			var incompat *catalog.IncompatibleError
			if !errors.As(err, &incompat) {
				t.Fatalf("error %T is not *catalog.IncompatibleError", err)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("CheckCompat() = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestCatalogDiffAndRailpackLookup(t *testing.T) {
	t.Parallel()

	m1 := sampleCatalogMap()
	c1, err := catalog.Decode(mustMarshalJSON(t, m1))
	if err != nil {
		t.Fatal(err)
	}
	if diffs := catalog.Diff(c1, c1); len(diffs) != 0 {
		t.Fatalf("Diff(c1, c1) = %v, want empty", diffs)
	}

	m2 := sampleCatalogMap()
	m2["serial"] = 2
	comps := m2["components"].(map[string]any)
	hexC := strings.Repeat("c", 64)
	rpVers := comps["railpack_frontend"].(map[string]any)["versions"].(map[string]any)
	rpVers["0.44.0"] = map[string]any{
		"min_mooctl":      "v0.2.0",
		"manifest_schema": 1,
		"image":           "ghcr.io/railwayapp/railpack-frontend:v0.44.0@sha256:" + hexC,
	}
	consoleComp := comps["console"].(map[string]any)
	consoleComp["default"] = "v0.1.1"
	consoleComp["versions"].(map[string]any)["v0.1.1"] = map[string]any{
		"min_mooctl":      "v0.1.0",
		"manifest_schema": 1,
		"image":           "ghcr.io/moostackhq/console:v0.1.1@sha256:" + hexC,
	}

	c2, err := catalog.Decode(mustMarshalJSON(t, m2))
	if err != nil {
		t.Fatal(err)
	}
	diffs := catalog.Diff(c1, c2)
	if len(diffs) != 3 {
		t.Fatalf("Diff(c1, c2) = %+v, want 3 changes", diffs)
	}

	img, err := c2.RailpackFrontend("0.43.0", "v0.1.0")
	if err != nil || !strings.Contains(img, "railpack-frontend:v0.43.0@sha256:") {
		t.Fatalf("RailpackFrontend(0.43.0) = %q, %v", img, err)
	}
	if _, err := c2.RailpackFrontend("0.45.0", "v0.1.0"); !errors.Is(err, catalog.ErrVersionNotFound) {
		t.Fatalf("RailpackFrontend(0.45.0) = %v, want ErrVersionNotFound", err)
	}
	var incompat *catalog.IncompatibleError
	if _, err := c2.RailpackFrontend("0.44.0", "v0.1.0"); !errors.As(err, &incompat) {
		t.Fatalf("RailpackFrontend(0.44.0, v0.1.0) = %v, want *IncompatibleError", err)
	}
	if img, err := c2.RailpackFrontend("0.44.0", "v0.2.0"); err != nil || !strings.Contains(img, "0.44.0@sha256:"+hexC) {
		t.Fatalf("RailpackFrontend(0.44.0, v0.2.0) = %q, %v", img, err)
	}
}

func makeSignedCatalog(t *testing.T, serial int64, keyID string, priv ed25519.PrivateKey, mutate func(map[string]any)) ([]byte, []byte) {
	t.Helper()
	m := sampleCatalogMap()
	m["serial"] = serial
	if mutate != nil {
		mutate(m)
	}
	raw := mustMarshalJSON(t, m)
	sig, err := catalog.Sign(raw, keyID, priv)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return raw, sig
}

func TestLoadEmbeddedAndCache(t *testing.T) {
	t.Parallel()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"k1": pub}
	embeddedSerial2, _ := makeSignedCatalog(t, 2, "k1", priv, nil)

	t.Run("no cache returns embedded", func(t *testing.T) {
		t.Parallel()
		loaded, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    t.TempDir(),
			TrustedKeys: trusted,
			Embedded:    embeddedSerial2,
		})
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if loaded.Source != catalog.SourceEmbedded || loaded.Catalog.Serial != 2 {
			t.Fatalf("loaded = %+v, want embedded serial 2", loaded)
		}
	})

	t.Run("valid cached catalog with newer serial is preferred", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		raw3, sig3 := makeSignedCatalog(t, 3, "k1", priv, nil)
		dir := filepath.Join(cacheDir, "moostack")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json"), raw3, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json.sig"), sig3, 0o600); err != nil {
			t.Fatal(err)
		}
		loaded, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embeddedSerial2,
		})
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if loaded.Source != catalog.SourceCached || loaded.Catalog.Serial != 3 || loaded.KeyID != "k1" {
			t.Fatalf("loaded = %+v, want cached serial 3 key k1", loaded)
		}
	})

	t.Run("valid older cache yields to newer embedded catalog", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		raw1, sig1 := makeSignedCatalog(t, 1, "k1", priv, nil)
		dir := filepath.Join(cacheDir, "moostack")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json"), raw1, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json.sig"), sig1, 0o600); err != nil {
			t.Fatal(err)
		}
		loaded, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embeddedSerial2,
		})
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if loaded.Source != catalog.SourceEmbedded || loaded.Catalog.Serial != 2 {
			t.Fatalf("loaded = %+v, want embedded serial 2", loaded)
		}
	})

	t.Run("tampered cached catalog fails closed", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		raw3, sig3 := makeSignedCatalog(t, 3, "k1", priv, nil)
		dir := filepath.Join(cacheDir, "moostack")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json"), append(raw3, ' '), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json.sig"), sig3, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embeddedSerial2,
		})
		if err == nil || !strings.Contains(err.Error(), "mooctl catalog update") {
			t.Fatalf("Load() = %v, want fail-closed error mentioning mooctl catalog update", err)
		}
	})

	t.Run("incomplete cache without signature fails closed", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		raw3, _ := makeSignedCatalog(t, 3, "k1", priv, nil)
		dir := filepath.Join(cacheDir, "moostack")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json"), raw3, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embeddedSerial2,
		}); err == nil {
			t.Fatal("Load() succeeded with missing catalog.json.sig")
		}
	})

	t.Run("symlinked cached file fails closed", func(t *testing.T) {
		t.Parallel()
		cacheDir := t.TempDir()
		outside := filepath.Join(t.TempDir(), "outside.json")
		raw3, sig3 := makeSignedCatalog(t, 3, "k1", priv, nil)
		if err := os.WriteFile(outside, raw3, 0o600); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(cacheDir, "moostack")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(dir, "catalog.json")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "catalog.json.sig"), sig3, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Load(catalog.LoadOptions{
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embeddedSerial2,
		}); err == nil {
			t.Fatal("Load() succeeded with symlinked catalog.json")
		}
	})
}

func TestUpdateFetchVerifyAndAntiRollback(t *testing.T) {
	t.Parallel()

	pub1, priv1, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub2, priv2, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, roguePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	trusted := map[string]ed25519.PublicKey{"k1": pub1, "k2": pub2}
	embeddedSerial1, _ := makeSignedCatalog(t, 1, "k1", priv1, nil)

	var servedCatalog, servedSig []byte
	var mu sync.Mutex
	setServed := func(cat, sig []byte) {
		mu.Lock()
		defer mu.Unlock()
		servedCatalog = cat
		servedSig = sig
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		cat, sig := servedCatalog, servedSig
		mu.Unlock()
		switch r.URL.Path {
		case "/catalog.json":
			if cat == nil {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(cat)
		case "/catalog.json.sig":
			if sig == nil {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(sig)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cacheDir := t.TempDir()
	hexC := strings.Repeat("c", 64)
	cat2, sig2 := makeSignedCatalog(t, 2, "k1", priv1, func(m map[string]any) {
		m["published_at"] = "2026-12-17T00:00:00Z"
		rp := m["components"].(map[string]any)["railpack_frontend"].(map[string]any)["versions"].(map[string]any)
		rp["0.44.0"] = map[string]any{
			"min_mooctl":      "v0.1.0",
			"manifest_schema": 1,
			"image":           "ghcr.io/railwayapp/railpack-frontend:v0.44.0@sha256:" + hexC,
		}
	})
	setServed(cat2, sig2)

	res, err := catalog.Update(t.Context(), catalog.UpdateOptions{
		BaseURL:     srv.URL,
		CacheDir:    cacheDir,
		TrustedKeys: trusted,
		Embedded:    embeddedSerial1,
	})
	if err != nil {
		t.Fatalf("Update(serial 2) error = %v", err)
	}
	if res.Catalog.Serial != 2 || res.KeyID != "k1" || len(res.Changes) != 1 {
		t.Fatalf("Update(serial 2) = %+v", res)
	}

	if info, err := os.Stat(filepath.Join(cacheDir, "moostack", "catalog.json")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("catalog.json stat = %v mode %04o, want 0600", err, info.Mode().Perm())
	}

	cat3, sig3 := makeSignedCatalog(t, 3, "k2", priv2, func(m map[string]any) {
		m["published_at"] = "2026-12-18T00:00:00Z"
	})
	setServed(cat3, sig3)
	res3, err := catalog.Update(t.Context(), catalog.UpdateOptions{
		BaseURL:     srv.URL,
		CacheDir:    cacheDir,
		TrustedKeys: trusted,
		Embedded:    embeddedSerial1,
	})
	if err != nil {
		t.Fatalf("Update(serial 3 rotated key) error = %v", err)
	}
	if res3.Catalog.Serial != 3 || res3.KeyID != "k2" {
		t.Fatalf("Update(serial 3) = %+v", res3)
	}

	assertCacheUnchanged := func(t *testing.T) {
		t.Helper()
		gotCat, err := os.ReadFile(filepath.Join(cacheDir, "moostack", "catalog.json"))
		if err != nil || !bytes.Equal(gotCat, cat3) {
			t.Fatalf("cached catalog.json changed after rejected update")
		}
		gotSig, err := os.ReadFile(filepath.Join(cacheDir, "moostack", "catalog.json.sig"))
		if err != nil || !bytes.Equal(gotSig, sig3) {
			t.Fatalf("cached catalog.json.sig changed after rejected update")
		}
	}

	setServed(cat2, sig2)
	if _, err := catalog.Update(t.Context(), catalog.UpdateOptions{
		BaseURL:     srv.URL,
		CacheDir:    cacheDir,
		TrustedKeys: trusted,
		Embedded:    embeddedSerial1,
	}); err == nil || !strings.Contains(err.Error(), "rollback") {
		t.Fatalf("rollback update = %v, want rollback error", err)
	}
	assertCacheUnchanged(t)

	forgedSig, _ := catalog.Sign(cat3, "k1", roguePriv)
	setServed(cat3, forgedSig)
	if _, err := catalog.Update(t.Context(), catalog.UpdateOptions{
		BaseURL:     srv.URL,
		CacheDir:    cacheDir,
		TrustedKeys: trusted,
		Embedded:    embeddedSerial1,
	}); err == nil {
		t.Fatal("forged signature update succeeded")
	}
	assertCacheUnchanged(t)

	setServed(bytes.Repeat([]byte("a"), catalog.MaxCatalogBytes+10), sig3)
	if _, err := catalog.Update(t.Context(), catalog.UpdateOptions{
		BaseURL:     srv.URL,
		CacheDir:    cacheDir,
		TrustedKeys: trusted,
		Embedded:    embeddedSerial1,
	}); err == nil || !strings.Contains(err.Error(), "maximum size") {
		t.Fatalf("oversized update = %v, want maximum size error", err)
	}
	assertCacheUnchanged(t)

	if err := os.WriteFile(filepath.Join(cacheDir, "moostack", "catalog.json"), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	setServed(cat2, sig2)
	if resRec, err := catalog.Update(t.Context(), catalog.UpdateOptions{
		BaseURL:     srv.URL,
		CacheDir:    cacheDir,
		TrustedKeys: trusted,
		Embedded:    embeddedSerial1,
	}); err != nil || resRec.Catalog.Serial != 2 {
		t.Fatalf("recovery update from tampered cache = %+v, %v", resRec, err)
	}

	for _, badURL := range []string{
		"http://example.com/catalog",
		"file:///etc/passwd",
		"https://user:pass@example.com/catalog",
		"https://example.com/catalog?x=1",
	} {
		if _, err := catalog.Update(t.Context(), catalog.UpdateOptions{
			BaseURL:     badURL,
			CacheDir:    cacheDir,
			TrustedKeys: trusted,
			Embedded:    embeddedSerial1,
		}); err == nil {
			t.Fatalf("Update(%q) succeeded, want URL refusal", badURL)
		}
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := catalog.Update(t.Context(), catalog.UpdateOptions{
				BaseURL:     srv.URL,
				CacheDir:    cacheDir,
				TrustedKeys: trusted,
				Embedded:    embeddedSerial1,
			}); err != nil {
				t.Errorf("concurrent Update error: %v", err)
			}
			if _, err := catalog.Load(catalog.LoadOptions{
				CacheDir:    cacheDir,
				TrustedKeys: trusted,
				Embedded:    embeddedSerial1,
			}); err != nil {
				t.Errorf("concurrent Load error: %v", err)
			}
		}()
	}
	wg.Wait()
}
