package clusterdir_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/clusterdir"
)

func TestDefaultVolumeSizePartitions(t *testing.T) {
	cases := map[string]string{
		"local":   "1Gi",
		"hetzner": "10Gi",
		"":        "",
		"unknown": "",
		"LOCAL":   "",
		"Hetzner": "",
	}
	for backend, want := range cases {
		if got := clusterdir.DefaultVolumeSize(backend); got != want {
			t.Errorf("DefaultVolumeSize(%q) = %q, want %q", backend, got, want)
		}
	}
}

func TestClusterStorageSchemaPartitions(t *testing.T) {
	ca := authority(t)
	base := "version: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"

	t.Run("valid forms", func(t *testing.T) {
		cases := []struct {
			name        string
			extra       string
			wantDefault string
			wantFS      string
			wantSecret  string
			wantEP      string
			wantCA      bool
		}{
			{
				name:        "omitted",
				extra:       "",
				wantDefault: "local",
			},
			{
				name:        "empty mapping",
				extra:       "storage: {}\n",
				wantDefault: "local",
			},
			{
				name:        "null storage",
				extra:       "storage: null\n",
				wantDefault: "local",
			},
			{
				name:        "explicit local empty",
				extra:       "storage:\n  default: local\n  local: {}\n",
				wantDefault: "local",
			},
			{
				name:        "hetzner minimal defaults fs to ext4 and default to local",
				extra:       "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n",
				wantDefault: "local",
				wantFS:      "ext4",
				wantSecret:  "HCLOUD_TOKEN",
			},
			{
				name:        "hetzner full with xfs default endpoint and ca",
				extra:       "storage:\n  default: hetzner\n  hetzner:\n    token: ${secrets.CUSTOM_HC_KEY}\n    fs: xfs\n    endpoint: https://10.0.2.2:8443/v1\n    ca: |\n      " + strings.ReplaceAll(strings.TrimSpace(ca), "\n", "\n      ") + "\n",
				wantDefault: "hetzner",
				wantFS:      "xfs",
				wantSecret:  "CUSTOM_HC_KEY",
				wantEP:      "https://10.0.2.2:8443/v1",
				wantCA:      true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				c, err := clusterdir.ParseCluster([]byte(base + tc.extra))
				if err != nil {
					t.Fatalf("ParseCluster: %v", err)
				}
				if got := c.Storage.EffectiveDefault(); got != tc.wantDefault {
					t.Errorf("EffectiveDefault = %q, want %q", got, tc.wantDefault)
				}
				if tc.wantSecret == "" {
					if c.Storage.Hetzner != nil {
						t.Errorf("Hetzner = %+v, want nil", c.Storage.Hetzner)
					}
					if c.Storage.HasSecrets() {
						t.Errorf("HasSecrets() = true, want false")
					}
					return
				}
				if c.Storage.Hetzner == nil {
					t.Fatal("Hetzner is nil, want non-nil")
				}
				if c.Storage.Hetzner.FS != tc.wantFS {
					t.Errorf("FS = %q, want %q", c.Storage.Hetzner.FS, tc.wantFS)
				}
				if c.Storage.Hetzner.Endpoint != tc.wantEP {
					t.Errorf("Endpoint = %q, want %q", c.Storage.Hetzner.Endpoint, tc.wantEP)
				}
				if (c.Storage.Hetzner.CA != "") != tc.wantCA {
					t.Errorf("CA set = %t, want %t", c.Storage.Hetzner.CA != "", tc.wantCA)
				}
				if name, ok := c.Storage.HetznerTokenSecret(); !ok || name != tc.wantSecret {
					t.Errorf("HetznerTokenSecret = (%q, %t), want (%q, true)", name, ok, tc.wantSecret)
				}
				if !c.Storage.HasSecrets() || !slices.Equal(c.Storage.SecretNames(), []string{tc.wantSecret}) {
					t.Errorf("SecretNames = %v, want [%s]", c.Storage.SecretNames(), tc.wantSecret)
				}
			})
		}
	})

	t.Run("invalid forms refused without leaking raw tokens", func(t *testing.T) {
		const leaked = "hc_super_secret_plaintext_987654"
		cases := []struct {
			name  string
			extra string
			want  string
		}{
			{"missing token", "storage:\n  hetzner: {}\n", "token"},
			{"empty token", "storage:\n  hetzner:\n    token: \"\"\n", "token"},
			{"raw plaintext token", "storage:\n  hetzner:\n    token: " + leaked + "\n", "${secrets."},
			{"mixed literal and secret ref", "storage:\n  hetzner:\n    token: " + leaked + "${secrets.HCLOUD_TOKEN}\n", "${secrets."},
			{"escaped dollar not secret ref", "storage:\n  hetzner:\n    token: $${secrets.HCLOUD_TOKEN}\n", "${secrets."},
			{"unknown namespace", "storage:\n  hetzner:\n    token: ${env.HCLOUD_TOKEN}\n", "${secrets."},
			{"unclosed brace", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN\n", "${secrets."},
			{"invalid secret name", "storage:\n  hetzner:\n    token: ${secrets.bad-name}\n", "${secrets."},
			{"raw token wrapped in braces not echoed", "storage:\n  hetzner:\n    token: ${" + leaked + "}\n", "${secrets."},
			{"raw token in invalid secret name not echoed", "storage:\n  hetzner:\n    token: ${secrets.9" + leaked + "}\n", "${secrets."},
			{"bad fs", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    fs: btrfs\n", "ext4 or xfs"},
			{"empty fs", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    fs: \"\"\n", "ext4 or xfs"},
			{"http endpoint refused", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    endpoint: http://10.0.2.2:8080/v1\n", "https://"},
			{"endpoint with @ refused", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    endpoint: https://user@api.hetzner.cloud/v1\n", "@"},
			{"endpoint with query refused", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    endpoint: https://10.0.2.2:8443/v1?foo=bar\n", "query"},
			{"endpoint with fragment refused", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    endpoint: https://10.0.2.2:8443/v1#frag\n", "fragment"},
			{"empty endpoint", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    endpoint: \"\"\n", "https://"},
			{"ca without endpoint", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    ca: |\n      " + strings.ReplaceAll(strings.TrimSpace(ca), "\n", "\n      ") + "\n", "without endpoint"},
			{"invalid ca PEM", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    endpoint: https://10.0.2.2:8443/v1\n    ca: not-a-cert\n", "PEM"},
			{"default hetzner without hetzner section", "storage:\n  default: hetzner\n", "hetzner"},
			{"default unknown backend", "storage:\n  default: s3\n", "default"},
			{"empty default", "storage:\n  default: \"\"\n", "default"},
			{"unknown storage provider", "storage:\n  aws: {}\n", "not found"},
			{"unknown field in local", "storage:\n  local:\n    path: /tmp\n", "not found"},
			{"unknown field in hetzner", "storage:\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    extra: true\n", "not found"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := clusterdir.ParseCluster([]byte(base + tc.extra))
				if err == nil {
					t.Fatalf("ParseCluster succeeded, want error containing %q", tc.want)
				}
				if !strings.Contains(err.Error(), tc.want) {
					t.Errorf("error = %q, want substring %q", err.Error(), tc.want)
				}
				if strings.Contains(err.Error(), leaked) {
					t.Errorf("error leaked raw plaintext token: %q", err.Error())
				}
			})
		}
	})
}

func TestClusterStorageRoundTripAndCommentPreservingEdits(t *testing.T) {
	ca := authority(t)
	dirPath := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(dirPath, clusterdir.Cluster{
		Ref:    "acme/prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw := `# top comment
version: "1.0"
ref: acme/prod

# engine comment
engine:
  type: k3s
  version: v1.37.2+k3s1

# features comment
features:
  metrics_server: true
`
	if err := os.WriteFile(filepath.Join(dirPath, clusterdir.FileName), []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err = clusterdir.Open(dirPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := d.SetStorageHetzner(clusterdir.HetznerStorage{
		Token:    "${secrets.HCLOUD_TOKEN}",
		FS:       "xfs",
		Endpoint: "https://10.0.2.2:8443/v1",
		CA:       ca,
	}, true); err != nil {
		t.Fatalf("SetStorageHetzner: %v", err)
	}
	afterSet, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"# top comment", "# engine comment", "# features comment", "default: hetzner", "token: ${secrets.HCLOUD_TOKEN}", "fs: xfs", "endpoint: https://10.0.2.2:8443/v1"} {
		if !strings.Contains(string(afterSet), want) {
			t.Errorf("cluster.yaml missing %q:\n%s", want, afterSet)
		}
	}
	reopened, err := clusterdir.Open(dirPath)
	if err != nil {
		t.Fatalf("reopen after SetStorageHetzner: %v", err)
	}
	if !reopened.Cluster.Equal(d.Cluster) {
		t.Errorf("reopened cluster != in-memory cluster:\n got: %+v\nwant: %+v", reopened.Cluster, d.Cluster)
	}

	if err := d.RemoveStorageHetzner(); err == nil {
		t.Fatal("RemoveStorageHetzner succeeded while default is hetzner")
	}

	if err := d.SetStorageDefault("local"); err != nil {
		t.Fatalf("SetStorageDefault(local): %v", err)
	}
	if d.Cluster.Storage.EffectiveDefault() != "local" {
		t.Errorf("EffectiveDefault = %q, want local", d.Cluster.Storage.EffectiveDefault())
	}

	if err := d.RemoveStorageHetzner(); err != nil {
		t.Fatalf("RemoveStorageHetzner: %v", err)
	}
	if d.Cluster.Storage.Hetzner != nil {
		t.Errorf("Hetzner = %+v, want nil", d.Cluster.Storage.Hetzner)
	}
	afterRm, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"# top comment", "# engine comment", "# features comment"} {
		if !strings.Contains(string(afterRm), want) {
			t.Errorf("cluster.yaml lost comment %q:\n%s", want, afterRm)
		}
	}
	if strings.Contains(string(afterRm), "hetzner:") {
		t.Errorf("cluster.yaml still contains hetzner:\n%s", afterRm)
	}
	if err := d.SetStorageDefault("hetzner"); err == nil {
		t.Error("SetStorageDefault(hetzner) succeeded when hetzner is not configured")
	}
}

func TestClusterStorageEditEdgeCasesAndEquality(t *testing.T) {
	a := &clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}", FS: ""}
	b := &clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}", FS: "ext4"}
	if !a.Equal(b) || !b.Equal(a) {
		t.Errorf("HetznerStorage.Equal did not normalize empty FS to ext4")
	}

	t.Run("merge keys handled on RemoveStorageHetzner and SetStorageDefault", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "merged")
		if err := os.MkdirAll(dirPath, 0o755); err != nil {
			t.Fatal(err)
		}
		raw := `version: "1.0"
ref: acme/prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  <<: &s
    default: hetzner
    hetzner:
      token: ${secrets.HCLOUD_TOKEN}
      fs: xfs
`
		if err := os.WriteFile(filepath.Join(dirPath, clusterdir.FileName), []byte(raw), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetStorageDefault("local"); err != nil {
			t.Fatalf("SetStorageDefault(local): %v", err)
		}
		if d.Cluster.Storage.EffectiveDefault() != "local" {
			t.Fatalf("EffectiveDefault = %q, want local", d.Cluster.Storage.EffectiveDefault())
		}
		if err := d.RemoveStorageHetzner(); err != nil {
			t.Fatalf("RemoveStorageHetzner on merged storage: %v", err)
		}
		reopened, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		if reopened.Cluster.Storage.Hetzner != nil {
			t.Fatalf("Hetzner after RemoveStorageHetzner on merged storage = %+v, want nil", reopened.Cluster.Storage.Hetzner)
		}
	})

	t.Run("SetStorageDefault and RemoveStorageHetzner validate against current disk contents", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "disk-sync")
		d, err := clusterdir.Init(dirPath, clusterdir.Cluster{
			Ref:    "acme/prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Storage: clusterdir.Storage{
				Default: "local",
				Hetzner: &clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		other, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := other.SetStorageDefault("hetzner"); err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveStorageHetzner(); err == nil {
			t.Fatal("RemoveStorageHetzner succeeded despite on-disk default=hetzner")
		}
		if err := other.SetStorageDefault("local"); err != nil {
			t.Fatal(err)
		}
		if err := other.RemoveStorageHetzner(); err != nil {
			t.Fatal(err)
		}
		if err := d.SetStorageDefault("hetzner"); err == nil {
			t.Fatal("SetStorageDefault(hetzner) succeeded despite hetzner removed on disk")
		}
	})

	t.Run("SetStorageDefault local preserves empty storage comment when default absent", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "empty-storage-comment")
		if err := os.MkdirAll(dirPath, 0o755); err != nil {
			t.Fatal(err)
		}
		raw := "version: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage: {} # keep me\n"
		if err := os.WriteFile(filepath.Join(dirPath, clusterdir.FileName), []byte(raw), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetStorageDefault("local"); err != nil {
			t.Fatalf("SetStorageDefault(local): %v", err)
		}
		after, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(after), "# keep me") {
			t.Errorf("lost storage comment:\n%s", after)
		}
	})

	t.Run("state machine over storage edit operations", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "sm")
		d, err := clusterdir.Init(dirPath, clusterdir.Cluster{
			Ref:    "acme/prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		ca := authority(t)
		hasHetzner := false
		def := "local"
		ops := []int{0, 1, 2, 3, 4, 2, 1, 4, 3, 4, 0, 3, 4}
		for i, op := range ops {
			switch op {
			case 0:
				err = d.SetStorageHetzner(clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}", FS: "xfs", Endpoint: "https://10.0.2.2:8443/v1", CA: ca}, false)
				if err != nil {
					t.Fatalf("step %d SetStorageHetzner: %v", i, err)
				}
				hasHetzner = true
			case 1:
				err = d.SetStorageHetzner(clusterdir.HetznerStorage{Token: "${secrets.ALT_TOKEN}", FS: "ext4"}, true)
				if err != nil {
					t.Fatalf("step %d SetStorageHetzner(default): %v", i, err)
				}
				hasHetzner = true
				def = "hetzner"
			case 2:
				err = d.SetStorageDefault("hetzner")
				if hasHetzner {
					if err != nil {
						t.Fatalf("step %d SetStorageDefault(hetzner): %v", i, err)
					}
					def = "hetzner"
				} else if err == nil {
					t.Fatalf("step %d SetStorageDefault(hetzner) succeeded without hetzner", i)
				}
			case 3:
				err = d.SetStorageDefault("local")
				if err != nil {
					t.Fatalf("step %d SetStorageDefault(local): %v", i, err)
				}
				def = "local"
			case 4:
				err = d.RemoveStorageHetzner()
				if hasHetzner && def != "hetzner" {
					if err != nil {
						t.Fatalf("step %d RemoveStorageHetzner: %v", i, err)
					}
					hasHetzner = false
				} else if err == nil {
					t.Fatalf("step %d RemoveStorageHetzner succeeded with hasHetzner=%t def=%s", i, hasHetzner, def)
				}
			}
			reopened, err := clusterdir.Open(dirPath)
			if err != nil {
				t.Fatalf("step %d Open: %v", i, err)
			}
			if (reopened.Cluster.Storage.Hetzner != nil) != hasHetzner {
				t.Fatalf("step %d hasHetzner mismatch: got %v want %v", i, reopened.Cluster.Storage.Hetzner != nil, hasHetzner)
			}
			if reopened.Cluster.Storage.EffectiveDefault() != def {
				t.Fatalf("step %d default mismatch: got %q want %q", i, reopened.Cluster.Storage.EffectiveDefault(), def)
			}
			if !reopened.Cluster.Equal(d.Cluster) {
				t.Fatalf("step %d reopened != in-memory", i)
			}
		}
	})
}

func TestClusterStorageRoundTripProperty(t *testing.T) {
	ca := authority(t)
	tokenKeys := []string{"HCLOUD_TOKEN", "HETZNER_API_TOKEN", "A_1"}
	fss := []string{"", "ext4", "xfs"}
	endpoints := []string{"", "https://api.hetzner.cloud/v1", "https://10.0.2.2:8443/v1"}
	defaults := []string{"", "local", "hetzner"}

	for _, key := range tokenKeys {
		for _, fsType := range fss {
			for _, ep := range endpoints {
				for _, withCA := range []bool{false, true} {
					if withCA && ep == "" {
						continue
					}
					for _, def := range defaults {
						h := &clusterdir.HetznerStorage{
							Token:    "${secrets." + key + "}",
							FS:       fsType,
							Endpoint: ep,
						}
						if withCA {
							h.CA = ca
						}
						origFS := h.FS
						in := clusterdir.Cluster{
							Ref:     "acme/prod",
							Engine:  clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
							Storage: clusterdir.Storage{Default: def, Hetzner: h},
						}
						dir := filepath.Join(t.TempDir(), "c")
						d, err := clusterdir.Init(dir, in)
						if err != nil {
							t.Fatalf("Init(%+v): %v", in.Storage, err)
						}
						if h.FS != origFS {
							t.Fatalf("Init mutated caller HetznerStorage.FS from %q to %q", origFS, h.FS)
						}
						reopened, err := clusterdir.Open(dir)
						if err != nil {
							t.Fatalf("Open: %v", err)
						}
						if !reopened.Cluster.Equal(d.Cluster) {
							t.Fatalf("round-trip mismatch:\n got: %+v\nwant: %+v", reopened.Cluster.Storage, d.Cluster.Storage)
						}
					}
				}
			}
		}
	}
}

func FuzzParseClusterStorage(f *testing.F) {
	f.Add("default: hetzner\n  hetzner:\n    token: ${secrets.HCLOUD_TOKEN}\n    fs: ext4\n")
	f.Add("hetzner:\n    token: raw_secret_value\n")
	f.Add("hetzner:\n    token: ${secrets.A}\n    endpoint: http://example.com\n")
	f.Add("default: local\n  local: {}\n")
	f.Fuzz(func(t *testing.T, storageBody string) {
		doc := "version: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  " + storageBody + "\n"
		c, err := clusterdir.ParseCluster([]byte(doc))
		if err != nil {
			return
		}
		if c.Storage.Hetzner != nil {
			if _, ok := c.Storage.HetznerTokenSecret(); !ok {
				t.Fatalf("accepted hetzner storage without valid single secret ref: %+v", c.Storage.Hetzner)
			}
			if c.Storage.Hetzner.FS != "ext4" && c.Storage.Hetzner.FS != "xfs" {
				t.Fatalf("accepted invalid fs %q", c.Storage.Hetzner.FS)
			}
			if c.Storage.Hetzner.CA != "" && c.Storage.Hetzner.Endpoint == "" {
				t.Fatalf("accepted ca without endpoint")
			}
		}
	})
}
