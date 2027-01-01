package clusterdir_test

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/clusterdir"
)

func TestClusterComponentsRoundTripAndValidation(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "prod")
	want := clusterdir.Cluster{
		Ref:      "prod",
		Engine:   clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		Features: clusterdir.Features{MetricsServer: true},
		Storage: clusterdir.Storage{
			Providers: map[string]clusterdir.StorageProviderConfig{
				"block": {
					Version: "v2.25.0",
					Values:  map[string]string{"token": "${secrets.BLOCK_TOKEN}"},
				},
			},
		},
		Components: clusterdir.Components{
			Server:        "v0.1.0",
			Zot:           "v2.1.23",
			CertManager:   "v1.21.3",
			MetricsServer: "v0.9.0",
		},
	}
	if _, err := clusterdir.Init(dir, want); err != nil {
		t.Fatalf("Init: %v", err)
	}
	opened, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !opened.Cluster.Equal(want) {
		t.Fatalf("opened = %+v, want %+v", opened.Cluster, want)
	}
	raw, err := os.ReadFile(filepath.Join(dir, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		"components:",
		"  server: v0.1.0",
		"  zot: v2.1.23",
		"  cert_manager: v1.21.3",
		"  metrics_server: v0.9.0",
		"      version: v2.25.0",
	} {
		if !strings.Contains(string(raw), line) {
			t.Errorf("cluster.yaml missing %q:\n%s", line, raw)
		}
	}
	for _, special := range []string{"1.0", "true", "null", "123", "0x10", "1e5", "2026-01-01"} {
		spDir := filepath.Join(t.TempDir(), "sp-"+special)
		c := clusterdir.Cluster{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: special},
			Components: clusterdir.Components{
				Server:      special,
				Zot:         special,
				CertManager: special,
			},
		}
		if _, err := clusterdir.Init(spDir, c); err != nil {
			t.Fatalf("Init(%s): %v", special, err)
		}
		got, err := clusterdir.Open(spDir)
		if err != nil {
			t.Fatalf("Open(%s): %v", special, err)
		}
		if !got.Cluster.Equal(c) {
			t.Errorf("special scalar %q round-trip mismatch: got %+v, want %+v", special, got.Cluster, c)
		}
	}
}

func TestClusterComponentsRejectsInvalidAndLegacyPins(t *testing.T) {
	t.Parallel()
	oversized := strings.Repeat("a", 5000)
	cases := []struct {
		name string
		yaml string
	}{
		{
			name: "metrics_server set while disabled",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  metrics_server: v0.9.0\n",
		},
		{
			name: "legacy hetzner_csi component key",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  hetzner_csi: v2.25.0\n",
		},
		{
			name: "legacy nested console mapping",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console:\n    version: v0.1.0\n    digest: sha256:0000\n",
		},
		{
			name: "legacy engine sha256 field",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n  install_script_sha256: deadbeef\n",
		},
		{
			name: "legacy unknown component key",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  images: {}\n",
		},
		{
			name: "empty component version",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  server: \"\"\n",
		},
		{
			name: "empty zot version",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  zot: \"\"\n",
		},
		{
			name: "empty cert_manager version",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  cert_manager: \"\"\n",
		},
		{
			name: "shell metachar in engine version",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: \"v1.37.2;rm -rf /\"\n",
		},
		{
			name: "plus in server oci tag",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  server: v0.1.0+build1\n",
		},
		{
			name: "plus in metrics_server oci tag",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nfeatures:\n  metrics_server: true\ncomponents:\n  metrics_server: v0.9.0+build1\n",
		},
		{
			name: "digest in server string",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  server: v0.1.0@sha256:0000\n",
		},
		{
			name: "traversal in zot version",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  zot: v2..1\n",
		},
		{
			name: "invalid cert_manager version",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  cert_manager: v1.21.3/bad\n",
		},
		{
			name: "oversized engine version truncated in error",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: " + oversized + "\n",
		},
		{
			name: "oversized component version truncated in error",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  server: " + oversized + "\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "prod")
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(tc.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := clusterdir.Open(dir)
			if err == nil {
				t.Fatalf("Open accepted invalid cluster.yaml:\n%s", tc.yaml)
			}
			if len(err.Error()) > 512 {
				t.Errorf("error length = %d, want <= 512: %q", len(err.Error()), err.Error()[:160])
			}
		})
	}
}

func TestClusterComponentsRoundTripProperties(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(5, 6))
	const head = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	const ociTail = head + "._-"
	const verTail = head + "._+-"
	genTag := func(tail string) string {
		for {
			n := 1 + rng.IntN(24)
			b := make([]byte, n)
			b[0] = head[rng.IntN(len(head))]
			for i := 1; i < n; i++ {
				b[i] = tail[rng.IntN(len(tail))]
			}
			s := string(b)
			if !strings.Contains(s, "..") {
				return s
			}
		}
	}
	opt := func(tail string) string {
		if rng.IntN(3) == 0 {
			return ""
		}
		return genTag(tail)
	}
	for range 60 {
		c := clusterdir.Cluster{
			Ref:      "prod",
			Engine:   clusterdir.Engine{Type: "k3s", Version: genTag(verTail)},
			Features: clusterdir.Features{MetricsServer: rng.IntN(2) == 1},
			Components: clusterdir.Components{
				Server:      opt(ociTail),
				Zot:         opt(verTail),
				CertManager: opt(verTail),
			},
		}
		if c.Features.MetricsServer {
			c.Components.MetricsServer = opt(ociTail)
		}
		if rng.IntN(2) == 1 {
			v := opt(verTail)
			c.Storage.Providers = map[string]clusterdir.StorageProviderConfig{
				"block": {
					Version: v,
					Values:  map[string]string{"token": "${secrets.T}"},
				},
			}
		}
		dir := filepath.Join(t.TempDir(), "p")
		if _, err := clusterdir.Init(dir, c); err != nil {
			t.Fatalf("Init: %v", err)
		}
		got, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if !got.Cluster.Equal(c) {
			t.Fatalf("cluster round-trip mismatch: got %+v, want %+v", got.Cluster, c)
		}
	}
}

func FuzzParseClusterComponents(f *testing.F) {
	f.Add("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  server: v0.1.0\n  zot: v2.1.23\n")
	f.Add("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console:\n    version: v0.1.0\n")
	f.Fuzz(func(t *testing.T, data string) {
		dir := filepath.Join(t.TempDir(), "f")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
		_, _ = clusterdir.Open(dir)
	})
}
