package clusterdir_test

import (
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/clusterdir"
)

func TestClusterFileComponentsParsingAndRoundTrip(t *testing.T) {
	t.Parallel()
	hex1 := strings.Repeat("1", 64)
	hex2 := strings.Repeat("2", 64)
	hex3 := strings.Repeat("3", 64)
	hex4 := strings.Repeat("4", 64)
	hex5 := strings.Repeat("5", 64)
	hex6 := strings.Repeat("6", 64)

	t.Run("version-only components round-trip", func(t *testing.T) {
		t.Parallel()
		want := clusterdir.Cluster{
			Ref:      "acme/prod",
			Engine:   clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Features: clusterdir.Features{MetricsServer: true},
			Storage: clusterdir.Storage{
				Hetzner: &clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}"},
			},
			Components: clusterdir.ClusterComponents{
				Console:       &clusterdir.ImageComponentPin{Version: "v0.1.0"},
				Zot:           &clusterdir.BinaryComponentPin{Version: "v2.1.23"},
				CertManager:   &clusterdir.CertManagerComponentPin{Version: "v1.21.3"},
				MetricsServer: &clusterdir.ImageComponentPin{Version: "v0.9.0"},
				HetznerCSI:    &clusterdir.HetznerCSIComponentPin{Version: "v2.25.0"},
			},
		}
		path := filepath.Join(t.TempDir(), "prod")
		if _, err := clusterdir.Init(path, want); err != nil {
			t.Fatalf("Init: %v", err)
		}
		got, err := clusterdir.Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if !got.Cluster.Equal(want) {
			t.Fatalf("round-trip mismatch:\n got: %+v\nwant: %+v", got.Cluster, want)
		}
	})

	t.Run("cryptographic escape-hatch pins round-trip", func(t *testing.T) {
		t.Parallel()
		want := clusterdir.Cluster{
			Ref: "acme/prod",
			Engine: clusterdir.Engine{
				Type:                "k3s",
				Version:             "v1.37.9+k3s1",
				InstallScriptSHA256: hex1,
				SHA256:              map[string]string{"amd64": hex2, "arm64": hex3},
			},
			Features: clusterdir.Features{MetricsServer: true},
			Storage: clusterdir.Storage{
				Hetzner: &clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}"},
			},
			Components: clusterdir.ClusterComponents{
				Console: &clusterdir.ImageComponentPin{
					Version: "v0.2.0",
					Digest:  "sha256:" + hex1,
				},
				Zot: &clusterdir.BinaryComponentPin{
					Version: "v2.2.0",
					SHA256:  map[string]string{"amd64": hex2, "arm64": hex3},
				},
				CertManager: &clusterdir.CertManagerComponentPin{
					Version: "v1.22.0",
					Chart:   "oci://quay.io/jetstack/charts/cert-manager@sha256:" + hex4,
					Images: &clusterdir.CertManagerImages{
						Controller:      "sha256:" + hex1,
						Webhook:         "sha256:" + hex2,
						CAInjector:      "sha256:" + hex3,
						ACMESolver:      "sha256:" + hex4,
						StartupAPICheck: "sha256:" + hex5,
					},
				},
				MetricsServer: &clusterdir.ImageComponentPin{
					Version: "v0.9.1",
					Image:   "registry.k8s.io/metrics-server/metrics-server:v0.9.1@sha256:" + hex5,
				},
				HetznerCSI: &clusterdir.HetznerCSIComponentPin{
					Version: "v2.26.0",
					Images: &clusterdir.HetznerCSIImages{
						Driver:              "docker.io/hetznercloud/hcloud-csi-driver:v2.26.0@sha256:" + hex1,
						Attacher:            "registry.k8s.io/sig-storage/csi-attacher:v4.13.1@sha256:" + hex2,
						Provisioner:         "registry.k8s.io/sig-storage/csi-provisioner:v6.4.1@sha256:" + hex3,
						Resizer:             "registry.k8s.io/sig-storage/csi-resizer:v2.3.1@sha256:" + hex4,
						NodeDriverRegistrar: "registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.18.1@sha256:" + hex5,
						LivenessProbe:       "registry.k8s.io/sig-storage/livenessprobe:v2.20.1@sha256:" + hex6,
					},
				},
			},
		}
		path := filepath.Join(t.TempDir(), "prod")
		if _, err := clusterdir.Init(path, want); err != nil {
			t.Fatalf("Init: %v", err)
		}
		got, err := clusterdir.Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if !got.Cluster.Equal(want) {
			t.Fatalf("escape-hatch round-trip mismatch:\n got: %+v\nwant: %+v", got.Cluster, want)
		}
	})
}

func TestClusterFileComponentsValidationRefusals(t *testing.T) {
	t.Parallel()
	hexA := strings.Repeat("a", 64)
	hexB := strings.Repeat("b", 64)
	base := "version: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"

	cases := map[string]struct {
		yaml string
		want string
	}{
		"metrics_server without feature": {
			yaml: base + "components:\n  metrics_server:\n    version: v0.9.0\n",
			want: "features.metrics_server",
		},
		"hetzner_csi without storage": {
			yaml: base + "components:\n  hetzner_csi:\n    version: v2.25.0\n",
			want: "storage.hetzner",
		},
		"console unverified mutable tag image": {
			yaml: base + "components:\n  console:\n    version: v0.1.0\n    image: ghcr.io/moostackhq/console:v0.1.0\n",
			want: "@sha256:",
		},
		"console invalid digest": {
			yaml: base + "components:\n  console:\n    version: v0.1.0\n    digest: sha256:nothex\n",
			want: "digest",
		},
		"console both digest and image": {
			yaml: base + "components:\n  console:\n    version: v0.1.0\n    digest: sha256:" + hexA + "\n    image: ghcr.io/moostackhq/console:v0.1.0@sha256:" + hexA + "\n",
			want: "mutually exclusive",
		},
		"console missing version": {
			yaml: base + "components:\n  console:\n    digest: sha256:" + hexA + "\n",
			want: "version",
		},
		"zot partial sha256 missing arm64": {
			yaml: base + "components:\n  zot:\n    version: v2.1.23\n    sha256:\n      amd64: " + hexA + "\n",
			want: "arm64",
		},
		"engine partial escape hatch script only": {
			yaml: "version: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n  install_script_sha256: " + hexA + "\n",
			want: "sha256",
		},
		"engine partial escape hatch sha256 only": {
			yaml: "version: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n  sha256:\n    amd64: " + hexA + "\n    arm64: " + hexB + "\n",
			want: "install_script_sha256",
		},
		"cert_manager chart without images": {
			yaml: base + "components:\n  cert_manager:\n    version: v1.21.3\n    chart: oci://quay.io/jetstack/charts/cert-manager@sha256:" + hexA + "\n",
			want: "images",
		},
		"cert_manager non-oci chart": {
			yaml: base + "components:\n  cert_manager:\n    version: v1.21.3\n    chart: https://charts.jetstack.io/cert-manager\n    images:\n      controller: sha256:" + hexA + "\n      webhook: sha256:" + hexA + "\n      cainjector: sha256:" + hexA + "\n      acmesolver: sha256:" + hexA + "\n      startupapicheck: sha256:" + hexA + "\n",
			want: "oci://",
		},
		"hetzner_csi mutable tag image": {
			yaml: base + "storage:\n  hetzner:\n    token: \"${secrets.HCLOUD_TOKEN}\"\ncomponents:\n  hetzner_csi:\n    version: v2.25.0\n    images:\n      driver: docker.io/hetznercloud/hcloud-csi-driver:v2.25.0\n      attacher: registry.k8s.io/sig-storage/csi-attacher:v4.13.1@sha256:" + hexA + "\n      provisioner: registry.k8s.io/sig-storage/csi-provisioner:v6.4.1@sha256:" + hexA + "\n      resizer: registry.k8s.io/sig-storage/csi-resizer:v2.3.1@sha256:" + hexA + "\n      node_driver_registrar: registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.18.1@sha256:" + hexA + "\n      livenessprobe: registry.k8s.io/sig-storage/livenessprobe:v2.20.1@sha256:" + hexA + "\n",
			want: "@sha256:",
		},
		"unknown component key": {
			yaml: base + "components:\n  traefik:\n    version: v3.0.0\n",
			want: "traefik",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := clusterdir.ParseCluster([]byte(tc.yaml))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ParseCluster(%s) = %v, want error containing %q", name, err, tc.want)
			}
		})
	}
}

func TestClusterStateComponentsRoundTripAndOnDemandLifecycle(t *testing.T) {
	t.Parallel()
	hex1 := strings.Repeat("1", 64)
	hex2 := strings.Repeat("2", 64)
	hex3 := strings.Repeat("3", 64)
	hex4 := strings.Repeat("4", 64)
	hex5 := strings.Repeat("5", 64)
	hex6 := strings.Repeat("6", 64)

	path := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(path, clusterdir.Cluster{
		Ref:    "acme/prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
	})
	if err != nil {
		t.Fatal(err)
	}

	st := clusterdir.State{
		Engine: clusterdir.Engine{
			Type:                "k3s",
			Version:             "v1.37.2+k3s1",
			InstallScriptSHA256: hex1,
			SHA256:              map[string]string{"amd64": hex2, "arm64": hex3},
		},
		Components: clusterdir.StateComponents{
			Console: &clusterdir.ConsoleState{
				Version: "edge-abc1234",
				Image:   "moostack.local/moostack-system/console@sha256:" + hex1,
				Channel: "edge",
			},
			Zot: &clusterdir.ZotState{
				Version: "v2.1.23",
				SHA256:  map[string]string{"amd64": hex2, "arm64": hex3},
			},
			CertManager: &clusterdir.CertManagerState{
				Version: "v1.21.3",
				Chart:   "oci://quay.io/jetstack/charts/cert-manager@sha256:" + hex4,
				Images: clusterdir.CertManagerImages{
					Controller:      "sha256:" + hex1,
					Webhook:         "sha256:" + hex2,
					CAInjector:      "sha256:" + hex3,
					ACMESolver:      "sha256:" + hex4,
					StartupAPICheck: "sha256:" + hex5,
				},
			},
		},
		Nodes: []clusterdir.Node{{
			Name:           "node1",
			Target:         "root@203.0.113.10",
			ControlPlane:   true,
			HostKey:        hostKey(t),
			PrivateAddress: netip.MustParseAddr("10.0.0.10"),
			Interface:      "eth0",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		}},
	}
	if err := d.WriteState(st); err != nil {
		t.Fatalf("WriteState: %v", err)
	}

	raw, err := os.ReadFile(filepath.Join(path, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, want := range []string{
		`install_script_sha256: "` + hex1 + `"`,
		"channel: edge",
		"moostack.local/moostack-system/console@sha256:" + hex1,
		"oci://quay.io/jetstack/charts/cert-manager@sha256:" + hex4,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("cluster.state.yaml missing %q:\n%s", want, text)
		}
	}
	for _, absent := range []string{"metrics_server:", "hetzner_csi:"} {
		if strings.Contains(text, absent) {
			t.Errorf("cluster.state.yaml unexpectedly contains %q before enabled:\n%s", absent, text)
		}
	}

	got, ok, err := d.State()
	if err != nil || !ok {
		t.Fatalf("State: ok=%t err=%v", ok, err)
	}
	if !got.Engine.Equal(st.Engine) || !got.Components.Equal(st.Components) {
		t.Fatalf("State mismatch:\n got: %+v\nwant: %+v", got, st)
	}

	err = d.UpdateState(func(s *clusterdir.State) error {
		s.Components.MetricsServer = &clusterdir.MetricsServerState{
			Version: "v0.9.0",
			Image:   "registry.k8s.io/metrics-server/metrics-server:v0.9.0@sha256:" + hex5,
		}
		s.Components.HetznerCSI = &clusterdir.HetznerCSIState{
			Version: "v2.25.0",
			Images: clusterdir.HetznerCSIImages{
				Driver:              "docker.io/hetznercloud/hcloud-csi-driver:v2.25.0@sha256:" + hex1,
				Attacher:            "registry.k8s.io/sig-storage/csi-attacher:v4.13.1@sha256:" + hex2,
				Provisioner:         "registry.k8s.io/sig-storage/csi-provisioner:v6.4.1@sha256:" + hex3,
				Resizer:             "registry.k8s.io/sig-storage/csi-resizer:v2.3.1@sha256:" + hex4,
				NodeDriverRegistrar: "registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.18.1@sha256:" + hex5,
				LivenessProbe:       "registry.k8s.io/sig-storage/livenessprobe:v2.20.1@sha256:" + hex6,
			},
		}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateState(enable): %v", err)
	}
	got, _, err = d.State()
	if err != nil {
		t.Fatal(err)
	}
	if got.Components.MetricsServer == nil || got.Components.MetricsServer.Version != "v0.9.0" {
		t.Fatalf("MetricsServer after enable = %+v", got.Components.MetricsServer)
	}
	if got.Components.HetznerCSI == nil || got.Components.HetznerCSI.Version != "v2.25.0" {
		t.Fatalf("HetznerCSI after enable = %+v", got.Components.HetznerCSI)
	}

	err = d.UpdateState(func(s *clusterdir.State) error {
		s.Components.MetricsServer = nil
		s.Components.HetznerCSI = nil
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateState(disable): %v", err)
	}
	raw, err = os.ReadFile(filepath.Join(path, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	for _, absent := range []string{"metrics_server:", "hetzner_csi:"} {
		if strings.Contains(string(raw), absent) {
			t.Errorf("cluster.state.yaml still contains %q after disable:\n%s", absent, raw)
		}
	}
}

func TestEmptyEscapeHatchMapsAndNonOCITagDigestAreRefused(t *testing.T) {
	t.Parallel()
	hex1 := strings.Repeat("a", 64)
	cases := map[string]string{
		"empty engine sha256 without install_script_sha256": `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
  sha256: {}
`,
		"empty engine sha256": `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
  install_script_sha256: ` + hex1 + `
  sha256: {}
`,
		"empty zot sha256": `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
components:
  zot:
    version: v2.1.23
    sha256: {}
`,
		"empty cert_manager images": `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
components:
  cert_manager:
    version: v1.21.3
    images: {}
`,
		"empty hetzner_csi images": `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  hetzner:
    token: ${secrets.HCLOUD_TOKEN}
components:
  hetzner_csi:
    version: v2.25.0
    images: {}
`,
		"non-OCI-tag version with digest": `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
components:
  console:
    version: v0.1.0+custom
    digest: sha256:` + hex1 + `
`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := clusterdir.Open(dir); err == nil {
				t.Fatalf("Open(%s) succeeded, want validation error", name)
			}
		})
	}
}

func TestRemoveStorageHetznerAlsoRemovesHetznerCSIComponentPin(t *testing.T) {
	t.Parallel()
	for name, extra := range map[string]struct {
		yaml           string
		wantConsolePin bool
	}{
		"sole component pin removes components block": {
			yaml: `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  hetzner:
    token: ${secrets.HCLOUD_TOKEN}
components:
  hetzner_csi:
    version: v2.25.0
`,
			wantConsolePin: false,
		},
		"sibling component pin preserved": {
			yaml: `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  hetzner:
    token: ${secrets.HCLOUD_TOKEN}
components:
  console:
    version: v0.1.0
  hetzner_csi:
    version: v2.25.0
`,
			wantConsolePin: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(extra.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			d, err := clusterdir.Open(dir)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if err := d.RemoveStorageHetzner(); err != nil {
				t.Fatalf("RemoveStorageHetzner: %v", err)
			}
			reopened, err := clusterdir.Open(dir)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			if reopened.Cluster.Storage.Hetzner != nil || reopened.Cluster.Components.HetznerCSI != nil {
				t.Fatalf("hetzner or hetzner_csi still present: %+v", reopened.Cluster)
			}
			if (reopened.Cluster.Components.Console != nil) != extra.wantConsolePin {
				t.Fatalf("console pin = %+v, want present=%t", reopened.Cluster.Components.Console, extra.wantConsolePin)
			}
			raw, err := os.ReadFile(filepath.Join(dir, "cluster.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			if !extra.wantConsolePin && strings.Contains(string(raw), "components:") {
				t.Errorf("empty components block left in cluster.yaml:\n%s", raw)
			}
		})
	}
}

func TestRemoveStorageHetznerPreservesUntouchedComponentsAndComments(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		yaml     string
		wantSub  string
	}{
		"null components with comment": {
			yaml: `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  hetzner:
    token: ${secrets.HCLOUD_TOKEN}
components: null # keep me
`,
			wantSub: "components: null # keep me",
		},
		"empty map components with comment": {
			yaml: `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  hetzner:
    token: ${secrets.HCLOUD_TOKEN}
components: {} # keep me
`,
			wantSub: "components: {} # keep me",
		},
		"flow style components without hetzner_csi": {
			yaml: `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  hetzner:
    token: ${secrets.HCLOUD_TOKEN}
components: {console: {version: v0.1.0}}
`,
			wantSub: "components: {console: {version: v0.1.0}}",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(tc.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			d, err := clusterdir.Open(dir)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if err := d.RemoveStorageHetzner(); err != nil {
				t.Fatalf("RemoveStorageHetzner: %v", err)
			}
			raw, err := os.ReadFile(filepath.Join(dir, "cluster.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(raw), tc.wantSub) {
				t.Errorf("RemoveStorageHetzner mutated untouched components:\ngot:\n%s\nwant substring: %q", raw, tc.wantSub)
			}
		})
	}
}

func TestStateComponentsRefusalsUpdateStateCloneAndEngineMatchesProvisioned(t *testing.T) {
	t.Parallel()
	hex1 := strings.Repeat("a", 64)
	baseState := func(extra string) string {
		return `version: "1.0"
engine:
  type: k3s
  version: v1.37.2+k3s1
` + extra + `nodes:
  node1:
    target: root@10.0.0.2
    control_plane: true
    host_key: ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIMockKeyForTestingOnly0000000000000000000001
    private_address: 10.0.0.2
    interface: ens10
    architecture: amd64
    memory_mib: 2048
`
	}
	badStates := map[string]string{
		"empty engine sha256": baseState("  sha256: {}\n"),
		"empty console channel": baseState(`components:
  console:
    version: v0.1.0
    image: ghcr.io/moostackhq/console:v0.1.0@sha256:` + hex1 + `
    channel: ""
`),
		"invalid console channel": baseState(`components:
  console:
    version: v0.1.0
    image: ghcr.io/moostackhq/console:v0.1.0@sha256:` + hex1 + `
    channel: nightly
`),
		"unpinned console image": baseState(`components:
  console:
    version: v0.1.0
    image: ghcr.io/moostackhq/console:v0.1.0
`),
		"invalid zot sha256": baseState(`components:
  zot:
    version: v2.1.23
    sha256:
      amd64: bad
      arm64: ` + hex1 + `
`),
	}
	for name, body := range badStates {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, clusterdir.StateFileName), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			d, err := clusterdir.Open(dir)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if _, _, err := d.State(); err == nil {
				t.Fatalf("State(%s) succeeded, want validation refusal", name)
			}
		})
	}

	dir := t.TempDir()
	clusterYAML := `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
  install_script_sha256: ` + hex1 + `
  sha256:
    amd64: ` + hex1 + `
    arm64: ` + hex1 + `
`
	if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(clusterYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	abortErr := errors.New("abort")
	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Engine.SHA256["amd64"] = "mutated"
		return abortErr
	}); !errors.Is(err, abortErr) {
		t.Fatalf("UpdateState = %v, want %v", err, abortErr)
	}
	if d.Cluster.Engine.SHA256["amd64"] != hex1 {
		t.Fatalf("aborted UpdateState mutated d.Cluster.Engine.SHA256 to %q", d.Cluster.Engine.SHA256["amd64"])
	}

	unpinnedProvisioned := clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}
	pinnedDesired := clusterdir.Engine{
		Type:                "k3s",
		Version:             "v1.37.2+k3s1",
		InstallScriptSHA256: hex1,
		SHA256:              map[string]string{"amd64": hex1, "arm64": hex1},
	}
	if !pinnedDesired.MatchesProvisioned(unpinnedProvisioned) {
		t.Error("pinned desired Engine should match unpinned legacy provisioned Engine of same version")
	}
	pinnedProvisioned := pinnedDesired.Clone()
	pinnedDesiredOther := pinnedDesired.Clone()
	pinnedDesiredOther.SHA256["amd64"] = strings.Repeat("b", 64)
	if pinnedDesiredOther.MatchesProvisioned(pinnedProvisioned) {
		t.Error("pinned desired Engine with mismatched SHA256 should not match pinned provisioned Engine")
	}
}

func FuzzParseClusterAndStateComponents(f *testing.F) {
	hex1 := strings.Repeat("a", 64)
	f.Add("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ncomponents:\n  console:\n    version: v0.1.0\n    digest: sha256:"+hex1+"\n")
	f.Add("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n  sha256: {}\n")
	f.Fuzz(func(t *testing.T, raw string) {
		if c, err := clusterdir.ParseCluster([]byte(raw)); err == nil {
			dir := filepath.Join(t.TempDir(), "cluster")
			if _, err := clusterdir.Init(dir, c); err == nil {
				if d, err := clusterdir.Open(dir); err == nil {
					if !d.Cluster.Equal(c) {
						t.Fatalf("cluster round-trip mismatch:\n got: %+v\nwant: %+v", d.Cluster, c)
					}
				}
			}
		}
	})
}
