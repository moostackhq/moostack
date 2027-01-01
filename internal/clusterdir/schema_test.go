package clusterdir_test

import (
	"errors"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
)

func TestClusterFileVersioningAndCeiling(t *testing.T) {
	validBase := "ref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"

	t.Run("Init always writes quoted version 1.0", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		_, err := clusterdir.Init(path, clusterdir.Cluster{
			Ref:    "acme/prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(path, clusterdir.FileName))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(string(raw), "version: \"1.0\"\n") {
			t.Errorf("cluster.yaml does not start with quoted version \"1.0\":\n%s", raw)
		}
	})

	t.Run("version omitted defaults to 1.0 on read", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(validBase), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open without version: %v", err)
		}
		if d.Cluster.Ref != "acme/prod" || d.Cluster.Engine != (clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}) {
			t.Errorf("Cluster = %+v", d.Cluster)
		}
	})

	t.Run("higher 1.y minor refused before strict decode with upgrade hint", func(t *testing.T) {
		for _, ver := range []string{"1.1", "1.99", "1.9999999999999999999999"} {
			dir := t.TempDir()
			body := "version: \"" + ver + "\"\nfuture_unknown_key: true\n" + validBase
			if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := clusterdir.Open(dir)
			if err == nil || !strings.Contains(err.Error(), "requires a newer mooctl") || !strings.Contains(err.Error(), `"1.0"`) {
				t.Errorf("version %q: got %v, want upgrade hint before strict decode", ver, err)
			}
			if err != nil && strings.Contains(err.Error(), "future_unknown_key") {
				t.Errorf("version %q: strict decode ran before version ceiling check: %v", ver, err)
			}
		}
	})

	t.Run("invalid version forms refused", func(t *testing.T) {
		cases := map[string]struct {
			line string
			want string
		}{
			"unquoted int":      {"version: 1", `quoted "major.minor" string`},
			"unquoted float":    {"version: 1.0", `quoted "major.minor" string`},
			"null":              {"version: null", `quoted "major.minor" string`},
			"tilde null":        {"version: ~", `quoted "major.minor" string`},
			"empty null":        {"version:", `quoted "major.minor" string`},
			"empty string":      {`version: ""`, `quoted "major.minor" string`},
			"leading zero maj":  {`version: "01.0"`, `quoted "major.minor" string`},
			"leading zero min":  {`version: "1.00"`, `quoted "major.minor" string`},
			"semver 3 parts":    {`version: "1.0.0"`, `quoted "major.minor" string`},
			"major 2":           {`version: "2.0"`, `isn't a version this mooctl reads`},
			"major 0":           {`version: "0.9"`, `isn't a version this mooctl reads`},
			"sequence":          {"version: [1.0]", `quoted "major.minor" string`},
			"boolean":           {"version: true", `quoted "major.minor" string`},
			"duplicate version": {"version: \"1.0\"\nversion: \"1.0\"", "already defined"},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(tc.line+"\n"+validBase), 0o644); err != nil {
					t.Fatal(err)
				}
				_, err := clusterdir.Open(dir)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Open(%q) = %v, want error containing %q", tc.line, err, tc.want)
				}
			})
		}
	})
}

func TestClusterFileSchemaValidation(t *testing.T) {
	ca := authority(t)

	t.Run("full valid cluster.yaml round-trips", func(t *testing.T) {
		want := clusterdir.Cluster{
			Ref:    "acme/prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Domain: "prod.example.com",
			ACME: clusterdir.ACME{
				Email:  "ops@example.com",
				Server: "https://192.0.2.2:14000/dir",
				CA:     ca,
			},
			Nodes: map[string]clusterdir.DeclaredNode{
				"node1": {Target: "root@203.0.113.10", ControlPlane: true},
				"node2": {Target: "root@203.0.113.11", PrivateAddress: netip.MustParseAddr("10.0.0.11")},
			},
			Features: clusterdir.Features{MetricsServer: true},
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
			t.Errorf("Cluster = %+v, want %+v", got.Cluster, want)
		}
	})

	t.Run("empty or null optional sections accepted and omitted on Init", func(t *testing.T) {
		dir := t.TempDir()
		body := `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
domain: null
acme: {}
nodes: {}
features: {}
storage: {}
`
		if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open with empty optional sections: %v", err)
		}
		if d.Cluster.Domain != "" || !d.Cluster.ACME.IsZero() || len(d.Cluster.Nodes) != 0 || !d.Cluster.Features.IsZero() {
			t.Errorf("unexpected non-empty optional sections: %+v", d.Cluster)
		}

		bodyNull := `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
acme: null
nodes: null
features: null
storage: null
`
		if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(bodyNull), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := clusterdir.Open(dir); err != nil {
			t.Fatalf("Open with null optional sections: %v", err)
		}

		initDir := filepath.Join(t.TempDir(), "fresh")
		if _, err := clusterdir.Init(initDir, clusterdir.Cluster{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		}); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(initDir, "cluster.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		want := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"
		if string(raw) != want {
			t.Errorf("Init wrote:\n%s\nwant:\n%s", raw, want)
		}
	})

	t.Run("non-allowlisted fields keep template-like text raw", func(t *testing.T) {
		dir := t.TempDir()
		body := `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
acme:
  email: "${secrets.UNCLOSED"
nodes:
  node1:
    target: "root@host$$1-${secrets.RAW}"
    control_plane: true
`
		if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open refused raw literal in non-allowlisted field: %v", err)
		}
		if d.Cluster.ACME.Email != "${secrets.UNCLOSED" {
			t.Errorf("ACME.Email = %q, want raw literal", d.Cluster.ACME.Email)
		}
		if d.Cluster.Nodes["node1"].Target != "root@host$$1-${secrets.RAW}" {
			t.Errorf("node1.Target = %q, want raw literal", d.Cluster.Nodes["node1"].Target)
		}
	})

	t.Run("schema rejections and clean break from legacy keys", func(t *testing.T) {
		cases := map[string]struct {
			yaml string
			want string
		}{
			"legacy k3s key": {
				yaml: "ref: prod\nk3s: v1.37.2+k3s1\n",
				want: "k3s",
			},
			"legacy email key": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nemail: a@b.c\n",
				want: "email",
			},
			"legacy acme_server key": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nacme_server: https://acme.example.com\n",
				want: "acme_server",
			},
			"legacy acme_ca key": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nacme_ca: x\n",
				want: "acme_ca",
			},
			"missing engine": {
				yaml: "version: \"1.0\"\nref: prod\n",
				want: "engine: type: required",
			},
			"unsupported engine type": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: docker\n  version: \"27.0\"\n",
				want: "unsupported engine",
			},
			"missing engine version": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n",
				want: "engine: version: required",
			},
			"whitespace-only engine version": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: \"   \"\n",
				want: "engine: version: required",
			},
			"unknown engine subkey": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\n  k3s: {}\n",
				want: "k3s",
			},
			"duplicate top-level key": {
				yaml: "version: \"1.0\"\nref: prod\nref: prod\nengine:\n  type: k3s\n  version: v1\n",
				want: "already defined",
			},
			"duplicate node key": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n  node1:\n    target: root@h2\n    control_plane: true\n",
				want: "already defined",
			},
			"invalid node name": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  Bad_Name:\n    target: root@h1\n    control_plane: true\n",
				want: "nodes:",
			},
			"null node entry": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1: null\n",
				want: "nodes: node1:",
			},
			"empty node target": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: \"\"\n    control_plane: true\n",
				want: "target: must not be empty",
			},
			"duplicate node target": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@same\n    control_plane: true\n  node2:\n    target: root@same\n",
				want: "already used",
			},
			"zero control planes with nodes": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n",
				want: "exactly one node must set control_plane: true",
			},
			"two control planes": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n  node2:\n    target: root@h2\n    control_plane: true\n",
				want: "only one node may set control_plane: true",
			},
			"public IPv4 as private_address": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    private_address: 203.0.113.10\n",
				want: "private IPv4",
			},
			"IPv6 as private_address": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    private_address: fd00::1\n",
				want: "private IPv4",
			},
			"mapped IPv4 as private_address": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    private_address: \"::ffff:10.0.0.1\"\n",
				want: "private IPv4",
			},
			"unknown node field": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: ssh-ed25519 AAAA\n",
				want: "host_key",
			},
			"unknown feature": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nfeatures:\n  unknown_feature: true\n",
				want: "unknown_feature",
			},
			"non-bool feature": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nfeatures:\n  metrics_server: \"true\"\n",
				want: "boolean",
			},
			"unknown storage subkey": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\nstorage:\n  unknown: true\n",
				want: "unknown",
			},
			"non-string ref": {
				yaml: "version: \"1.0\"\nref: 123\nengine:\n  type: k3s\n  version: v1\n",
				want: "string",
			},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(tc.yaml), 0o644); err != nil {
					t.Fatal(err)
				}
				_, err := clusterdir.Open(dir)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Open(%s) = %v, want error containing %q", name, err, tc.want)
				}
			})
		}
	})

	t.Run("non-mapping root refuses without leaking anonymous Go struct", func(t *testing.T) {
		for _, body := range []string{"- a\n- b\n", "123\n", "\"scalar\"\n"} {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := clusterdir.Open(dir)
			if err == nil {
				t.Fatalf("Open(%q) succeeded", body)
			}
			if strings.Contains(err.Error(), "struct {") {
				t.Errorf("Open(%q) leaked anonymous struct in error: %v", body, err)
			}
		}
	})

	t.Run("Init rejects invalid UTF-8 ACME email before creating parent directories", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "nested-parent")
		path := filepath.Join(parent, "prod")
		_, err := clusterdir.Init(path, clusterdir.Cluster{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			ACME:   clusterdir.ACME{Email: "bad\xff@example.com"},
		})
		if err == nil || !strings.Contains(err.Error(), "UTF-8") {
			t.Fatalf("Init invalid UTF-8 email = %v", err)
		}
		if _, statErr := os.Lstat(parent); !errors.Is(statErr, fs.ErrNotExist) {
			t.Errorf("Init created parent directory before validation failed: %v", statErr)
		}
	})

	t.Run("special YAML scalar strings round-trip faithfully", func(t *testing.T) {
		for _, special := range []string{"<<", "\ta\nb", "\nleading", "a\r\nb", "true", "null", "123", "1.0"} {
			path := filepath.Join(t.TempDir(), "prod")
			want := clusterdir.Cluster{
				Ref:    "prod",
				Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
				ACME:   clusterdir.ACME{Email: special},
				Nodes: map[string]clusterdir.DeclaredNode{
					"node1": {Target: special, ControlPlane: true},
				},
			}
			if _, err := clusterdir.Init(path, want); err != nil {
				t.Fatalf("Init(%q): %v", special, err)
			}
			got, err := clusterdir.Open(path)
			if err != nil {
				t.Fatalf("Open(%q): %v", special, err)
			}
			if !got.Cluster.Equal(want) {
				t.Errorf("round-trip(%q): got %+v, want %+v", special, got.Cluster, want)
			}
		}
	})

	t.Run("Cluster.Equal distinguishes every field and treats nil and empty Nodes equally", func(t *testing.T) {
		base := clusterdir.Cluster{
			Ref:      "prod",
			Engine:   clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Domain:   "c1.example.com",
			ACME:     clusterdir.ACME{Email: "ops@example.com"},
			Features: clusterdir.Features{MetricsServer: true},
		}
		emptyMap := base
		emptyMap.Nodes = map[string]clusterdir.DeclaredNode{}
		if !base.Equal(emptyMap) {
			t.Errorf("nil Nodes and empty Nodes should be Equal")
		}
		diffRef := base
		diffRef.Ref = "other"
		diffEngine := base
		diffEngine.Engine.Version = "v2"
		diffDomain := base
		diffDomain.Domain = "c2.example.com"
		diffACME := base
		diffACME.ACME.Email = "other@example.com"
		diffFeat := base
		diffFeat.Features.MetricsServer = false
		diffNodes := base
		diffNodes.Nodes = map[string]clusterdir.DeclaredNode{"node1": {Target: "root@h1", ControlPlane: true}}
		for name, other := range map[string]clusterdir.Cluster{
			"ref":      diffRef,
			"engine":   diffEngine,
			"domain":   diffDomain,
			"acme":     diffACME,
			"features": diffFeat,
			"nodes":    diffNodes,
		} {
			if base.Equal(other) {
				t.Errorf("Cluster.Equal failed to detect %s difference", name)
			}
		}
	})
}

func FuzzClusterRoundTrip(f *testing.F) {
	f.Add("v1.37.2+k3s1", "ops@example.com", "root@10.0.0.1", true)
	f.Add("v1.37.2+k3s1", "\ta\nb", "root@<<", false)
	f.Add("v1.37.2+k3s1", "a\r\nb", "true", true)
	f.Fuzz(func(t *testing.T, engVer, email, target string, metrics bool) {
		if !defaults.IsValidVersion(engVer) || !utf8.ValidString(email) || strings.TrimSpace(target) == "" || !utf8.ValidString(target) {
			return
		}
		want := clusterdir.Cluster{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: engVer},
			ACME:   clusterdir.ACME{Email: email},
			Nodes: map[string]clusterdir.DeclaredNode{
				"node1": {Target: target, ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.1")},
			},
			Features: clusterdir.Features{MetricsServer: metrics},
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
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got.Cluster, want)
		}
	})
}

func TestClusterOptionalNodeTargetAndMarshalRoundTrip(t *testing.T) {
	t.Parallel()

	want := clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		Domain: "c1.example.com",
		ACME:   clusterdir.ACME{Email: "ops@example.com"},
		Nodes: map[string]clusterdir.DeclaredNode{
			"node1": {Target: "root@h1", ControlPlane: true},
			"node2": {},
			"node3": {PrivateAddress: netip.MustParseAddr("10.0.0.4")},
		},
		Features: clusterdir.Features{MetricsServer: true},
		Storage: clusterdir.Storage{
			Default: "block",
			Providers: map[string]clusterdir.StorageProviderConfig{
				"block": {
					Version: "v2.25.0",
					Values: map[string]string{
						"token": "${secrets.BLOCK_TOKEN}",
					},
				},
			},
		},
		Components: clusterdir.Components{
			Server:        "v0.2.0",
			Zot:           "v2.1.15",
			CertManager:   "v1.19.2",
			MetricsServer: "v0.8.1",
		},
	}

	raw, err := clusterdir.MarshalCluster(want)
	if err != nil {
		t.Fatalf("MarshalCluster: %v", err)
	}
	text := string(raw)
	if strings.Contains(text, "target: \"\"") {
		t.Fatalf("MarshalCluster emitted empty target:\n%s", text)
	}
	if !strings.Contains(text, "${secrets.BLOCK_TOKEN}") {
		t.Fatalf("MarshalCluster missing secret reference:\n%s", text)
	}
	got, err := clusterdir.ParseCluster(raw)
	if err != nil {
		t.Fatalf("ParseCluster(MarshalCluster): %v\n%s", err, text)
	}
	if !got.Equal(want) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}

	cpNoTarget := clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		Nodes: map[string]clusterdir.DeclaredNode{
			"node1": {ControlPlane: true},
			"node2": {},
		},
	}
	rawCP, err := clusterdir.MarshalCluster(cpNoTarget)
	if err != nil {
		t.Fatalf("MarshalCluster(cpNoTarget): %v", err)
	}
	gotCP, err := clusterdir.ParseCluster(rawCP)
	if err != nil {
		t.Fatalf("ParseCluster(cpNoTarget): %v\n%s", err, string(rawCP))
	}
	if !gotCP.Equal(cpNoTarget) {
		t.Fatalf("cpNoTarget mismatch:\ngot:  %+v\nwant: %+v", gotCP, cpNoTarget)
	}

	dir := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(dir, want)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{PrivateAddress: netip.MustParseAddr("10.0.0.9")}); err != nil {
		t.Fatalf("SetDeclaredNode with empty target: %v", err)
	}
	reopened, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatalf("Open after SetDeclaredNode: %v", err)
	}
	if reopened.Cluster.Nodes["node2"].Target != "" || reopened.Cluster.Nodes["node2"].PrivateAddress != netip.MustParseAddr("10.0.0.9") {
		t.Fatalf("reopened node2 = %+v", reopened.Cluster.Nodes["node2"])
	}

	if _, err := clusterdir.ParseCluster([]byte("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n  node2:\n    target: \"\"\n")); err == nil {
		t.Fatal("ParseCluster accepted explicit empty target on worker, want error")
	}
}

func FuzzClusterOptionalTargetMarshal(f *testing.F) {
	f.Add("node1", "root@h1", "node2", "")
	f.Add("cp", "", "worker", "")
	f.Fuzz(func(t *testing.T, n1, t1, n2, t2 string) {
		if clusterdir.CheckName(n1) != nil || clusterdir.CheckName(n2) != nil || n1 == n2 {
			return
		}
		if (t1 != "" && strings.TrimSpace(t1) == "") || (t2 != "" && strings.TrimSpace(t2) == "") {
			return
		}
		if t1 != "" && t1 == t2 {
			return
		}
		c := clusterdir.Cluster{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Nodes: map[string]clusterdir.DeclaredNode{
				n1: {Target: t1, ControlPlane: true},
				n2: {Target: t2},
			},
		}
		raw, err := clusterdir.MarshalCluster(c)
		if err != nil {
			return
		}
		got, err := clusterdir.ParseCluster(raw)
		if err != nil {
			t.Fatalf("ParseCluster(MarshalCluster) failed: %v\n%s", err, raw)
		}
		if !got.Equal(c) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, c)
		}
	})
}
