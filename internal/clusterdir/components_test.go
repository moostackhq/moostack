package clusterdir_test

import (
	"maps"
	"math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/ssh"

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
			Console:       "v0.1.0",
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
		"  console: v0.1.0",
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

func TestStateComponentsAndStorageRoundTripAndRefusals(t *testing.T) {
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
		},
		Storage: map[string]string{
			"alpha": "v2.25.0",
			"beta":  "v1.2.3+build1",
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
	if got.Engine != want.Engine || got.Components != want.Components || !maps.Equal(got.Storage, want.Storage) {
		t.Fatalf("state = %+v, want %+v", got, want)
	}

	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Components.MetricsServer = ""
		delete(s.Storage, "alpha")
		delete(s.Storage, "beta")
		return nil
	}); err != nil {
		t.Fatalf("UpdateState clear optional: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "metrics_server:") || strings.Contains(string(raw), "storage:") {
		t.Errorf("cleared optional fields remained in cluster.state.yaml:\n%s", raw)
	}

	beforeBytes := raw
	for _, bad := range []clusterdir.Components{
		{Console: "v0.1.0+plus"},
		{MetricsServer: "v0.9.0+plus"},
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
	for _, badStorage := range []map[string]string{
		{"local": "v1.0.0"},
		{"BadName": "v1.0.0"},
		{"alpha": ""},
		{"alpha": "../evil"},
		{"alpha": "v1.0.0;id"},
		{"alpha": strings.Repeat("a", 5000)},
	} {
		err := d.WriteState(clusterdir.State{
			Engine:  want.Engine,
			Storage: badStorage,
			Nodes:   want.Nodes,
		})
		if err == nil {
			t.Errorf("WriteState(Storage=%+v) succeeded, want refusal", badStorage)
		} else if len(err.Error()) > 512 {
			t.Errorf("WriteState(Storage) error too long: %d bytes", len(err.Error()))
		}
	}
	afterBytes, err := os.ReadFile(filepath.Join(dir, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	if string(afterBytes) != string(beforeBytes) {
		t.Errorf("refused WriteState/UpdateState mutated cluster.state.yaml")
	}

	hk := strings.TrimSpace(string(hostKeyText(t)))
	validNodeBlock := "nodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + hk + "\n    private_address: 10.0.0.2\n"
	for _, badYAML := range []string{
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: \"\"\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  hetzner_csi: v2.25.0\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console:\n    version: v0.1.0\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n  install_script_sha256: abc\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  metrics_server: v0.9.0+plus\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  zot: v2..1\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  local: v1.0.0\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  alpha: \"\"\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  alpha: null\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  alpha: 123\n" + validNodeBlock,
		"version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  alpha: v1..0\n" + validNodeBlock,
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

func hostKeyText(t *testing.T) []byte {
	t.Helper()
	return ssh.MarshalAuthorizedKey(hostKey(t))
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
		var stateStorage map[string]string
		if rng.IntN(2) == 1 {
			v := opt(verTail)
			c.Storage.Providers = map[string]clusterdir.StorageProviderConfig{
				"block": {
					Version: v,
					Values:  map[string]string{"token": "${secrets.T}"},
				},
			}
			if v != "" {
				stateStorage = map[string]string{"block": v}
			}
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
			Storage:    stateStorage,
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
		if gotSt.Engine != st.Engine || gotSt.Components != st.Components || !maps.Equal(gotSt.Storage, st.Storage) {
			t.Fatalf("state round-trip mismatch: got %+v, want %+v", gotSt, st)
		}
	}
}

func FuzzParseClusterAndStateComponents(f *testing.F) {
	f.Add("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console: v0.1.0\n  zot: v2.1.23\n")
	f.Add("version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  block: v2.25.0\nnodes: []\n")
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
