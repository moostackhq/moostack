package clusterdir_test

import (
	"math/rand/v2"
	"net/netip"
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
			Hetzner: &clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}"},
		},
		Components: clusterdir.Components{
			Console:       "v0.1.0",
			Zot:           "v2.1.23",
			CertManager:   "v1.21.3",
			MetricsServer: "v0.9.0",
			HetznerCSI:    "v2.25.0",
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
		"  console: v0.1.0",
		"  zot: v2.1.23",
		"  cert_manager: v1.21.3",
		"  metrics_server: v0.9.0",
		"  hetzner_csi: v2.25.0",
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
				Console:     special,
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
		name    string
		yaml    string
		wantErr string
	}{
		{
			name: "metrics_server set while disabled",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  metrics_server: v0.9.0\n",
		},
		{
			name: "hetzner_csi set while unset",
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
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: \"\"\n",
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
			name: "plus in console oci tag",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: v0.1.0+build1\n",
		},
		{
			name: "plus in metrics_server oci tag",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nfeatures:\n  metrics_server: true\ncomponents:\n  metrics_server: v0.9.0+build1\n",
		},
		{
			name: "plus in hetzner_csi oci tag",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  hetzner:\n    token: ${secrets.T}\ncomponents:\n  hetzner_csi: v2.25.0+build1\n",
		},
		{
			name: "digest in console string",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: v0.1.0@sha256:0000\n",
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
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: " + oversized + "\n",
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

func TestStateComponentsRoundTripAndRefusals(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(dir, clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := clusterdir.State{
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		Components: clusterdir.Components{
			Console:       "edge-abc1234",
			Zot:           "v2.1.23",
			CertManager:   "v1.21.3",
			MetricsServer: "v0.9.0",
			HetznerCSI:    "v2.25.0",
		},
		Nodes: []clusterdir.Node{{
			Name:           "node1",
			Target:         "root@h1",
			HostKey:        hostKey(t),
			ControlPlane:   true,
			PrivateAddress: netip.MustParseAddr("10.0.0.2"),
			Interface:      "ens10",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		}},
	}
	if err := d.WriteState(want); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	got, ok, err := d.State()
	if err != nil || !ok {
		t.Fatalf("State: ok=%v err=%v", ok, err)
	}
	if got.Engine != want.Engine || got.Components != want.Components {
		t.Fatalf("state = %+v, want %+v", got, want)
	}

	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Components.MetricsServer = ""
		s.Components.HetznerCSI = ""
		return nil
	}); err != nil {
		t.Fatalf("UpdateState clear optional: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "metrics_server:") || strings.Contains(string(raw), "hetzner_csi:") {
		t.Errorf("cleared optional components remained in cluster.state.yaml:\n%s", raw)
	}

	beforeBytes := raw
	for _, bad := range []clusterdir.Components{
		{Console: "v0.1.0+plus"},
		{MetricsServer: "v0.9.0+plus"},
		{HetznerCSI: "v2.25.0+plus"},
		{Zot: "../evil"},
		{CertManager: "v1.21.3;id"},
		{Console: strings.Repeat("a", 5000)},
	} {
		err := d.WriteState(clusterdir.State{
			Engine:     want.Engine,
			Components: bad,
			Nodes:      want.Nodes,
		})
		if err == nil {
			t.Errorf("WriteState(%+v) succeeded, want refusal", bad)
		} else if len(err.Error()) > 512 {
			t.Errorf("WriteState error too long: %d bytes", len(err.Error()))
		}
		err = d.UpdateState(func(s *clusterdir.State) error {
			s.Components = bad
			return nil
		})
		if err == nil {
			t.Errorf("UpdateState(%+v) succeeded, want refusal", bad)
		}
	}
	afterBytes, err := os.ReadFile(filepath.Join(dir, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	if string(afterBytes) != string(beforeBytes) {
		t.Errorf("refused WriteState/UpdateState mutated cluster.state.yaml")
	}

	for _, badYAML := range []string{
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: \"\"\nnodes: []\n",
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console:\n    version: v0.1.0\nnodes: []\n",
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n  install_script_sha256: abc\nnodes: []\n",
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  metrics_server: v0.9.0+plus\nnodes: []\n",
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  zot: v2..1\nnodes: []\n",
	} {
		badDir := filepath.Join(t.TempDir(), "badstate")
		bd, err := clusterdir.Init(badDir, clusterdir.Cluster{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(badDir, clusterdir.StateFileName), []byte(badYAML), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := bd.State(); err == nil {
			t.Errorf("State() accepted invalid cluster.state.yaml:\n%s", badYAML)
		}
	}
}

func TestRemoveStorageHetznerRemovesComponentAndPreservesLayout(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		yaml        string
		wantContain []string
		wantAbsent  []string
	}{
		{
			name: "sole hetzner_csi removes components block",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  hetzner:\n    token: ${secrets.T}\ncomponents:\n  hetzner_csi: v2.25.0\n",
			wantAbsent: []string{
				"hetzner_csi",
				"components:",
				"hetzner:",
			},
		},
		{
			name: "sibling components and comments preserved",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  hetzner:\n    token: ${secrets.T}\n# keep components header\ncomponents:\n  zot: v2.1.23 # keep zot\n  hetzner_csi: v2.25.0\n  cert_manager: v1.21.3\n",
			wantContain: []string{
				"# keep components header",
				"zot: v2.1.23 # keep zot",
				"cert_manager: v1.21.3",
			},
			wantAbsent: []string{
				"hetzner_csi",
				"hetzner:",
			},
		},
		{
			name: "components null preserved when hetzner_csi unset",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  hetzner:\n    token: ${secrets.T}\ncomponents: null # keep null\n",
			wantContain: []string{
				"components: null # keep null",
			},
			wantAbsent: []string{
				"hetzner:",
			},
		},
		{
			name: "flow-style components removes only hetzner_csi",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  hetzner:\n    token: ${secrets.T}\ncomponents: {zot: v2.1.23, hetzner_csi: v2.25.0}\n",
			wantContain: []string{
				"zot: v2.1.23",
			},
			wantAbsent: []string{
				"hetzner_csi",
				"hetzner:",
			},
		},
		{
			name: "merge key fallback removes hetzner_csi cleanly",
			yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  hetzner:\n    token: ${secrets.T}\ncomponents:\n  <<: &base {zot: v2.1.23, hetzner_csi: v2.25.0}\n",
			wantContain: []string{
				"zot: v2.1.23",
			},
			wantAbsent: []string{
				"hetzner:",
			},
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
			d, err := clusterdir.Open(dir)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if err := d.RemoveStorageHetzner(); err != nil {
				t.Fatalf("RemoveStorageHetzner: %v", err)
			}
			if d.Cluster.Storage.Hetzner != nil || d.Cluster.Components.HetznerCSI != "" {
				t.Fatalf("in-memory cluster still has hetzner: %+v", d.Cluster)
			}
			reopened, err := clusterdir.Open(dir)
			if err != nil {
				t.Fatalf("re-Open after RemoveStorageHetzner: %v", err)
			}
			if reopened.Cluster.Storage.Hetzner != nil || reopened.Cluster.Components.HetznerCSI != "" {
				t.Fatalf("reopened cluster still has hetzner: %+v", reopened.Cluster)
			}
			raw, err := os.ReadFile(filepath.Join(dir, clusterdir.FileName))
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range tc.wantContain {
				if !strings.Contains(string(raw), w) {
					t.Errorf("cluster.yaml missing %q:\n%s", w, raw)
				}
			}
			for _, f := range tc.wantAbsent {
				if strings.Contains(string(raw), f) {
					t.Errorf("cluster.yaml still contains %q:\n%s", f, raw)
				}
			}
		})
	}
}

func TestClusterAndStateComponentsRoundTripProperties(t *testing.T) {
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
				Console:     opt(ociTail),
				Zot:         opt(verTail),
				CertManager: opt(verTail),
			},
		}
		if c.Features.MetricsServer {
			c.Components.MetricsServer = opt(ociTail)
		}
		if rng.IntN(2) == 1 {
			c.Storage.Hetzner = &clusterdir.HetznerStorage{Token: "${secrets.T}"}
			c.Components.HetznerCSI = opt(ociTail)
		}
		dir := filepath.Join(t.TempDir(), "p")
		d, err := clusterdir.Init(dir, c)
		if err != nil {
			t.Fatalf("Init: %v", err)
		}
		got, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if !got.Cluster.Equal(c) {
			t.Fatalf("cluster round-trip mismatch: got %+v, want %+v", got.Cluster, c)
		}
		st := clusterdir.State{
			Engine:     c.Engine,
			Components: c.Components,
			Nodes: []clusterdir.Node{{
				Name:           "node1",
				Target:         "root@h1",
				HostKey:        hostKey(t),
				ControlPlane:   true,
				PrivateAddress: netip.MustParseAddr("10.0.0.2"),
				Interface:      "ens10",
				Architecture:   "amd64",
				MemoryMiB:      2048,
			}},
		}
		if err := d.WriteState(st); err != nil {
			t.Fatalf("WriteState: %v", err)
		}
		gotSt, ok, err := d.State()
		if err != nil || !ok {
			t.Fatalf("State: ok=%v err=%v", ok, err)
		}
		if gotSt.Engine != st.Engine || gotSt.Components != st.Components {
			t.Fatalf("state round-trip mismatch: got %+v, want %+v", gotSt, st)
		}
	}
}

func FuzzParseClusterAndStateComponents(f *testing.F) {
	f.Add("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: v0.1.0\n  zot: v2.1.23\n")
	f.Add("version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: edge-abc1234\nnodes: []\n")
	f.Add("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console:\n    version: v0.1.0\n")
	f.Fuzz(func(t *testing.T, data string) {
		dir := filepath.Join(t.TempDir(), "f")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err == nil {
			if err := os.WriteFile(filepath.Join(dir, clusterdir.StateFileName), []byte(data), 0o644); err != nil {
				t.Fatal(err)
			}
			_, _, _ = d.State()
		}
	})
}
