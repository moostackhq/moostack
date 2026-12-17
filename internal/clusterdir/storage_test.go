package clusterdir_test

import (
	"bytes"
	"maps"
	mathrand "math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
)

func syntheticSingleSecretSpec(name string) model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      name,
		BuiltIn:   false,
		Versioned: true,
		ProviderOptions: []model.StorageOptionSpec{
			{Name: "endpoint", Kind: model.StorageOptionURL, Description: "Custom API URL"},
			{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint", Description: "Custom CA"},
		},
		BackendOptions: []model.StorageOptionSpec{
			{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
		},
		Credentials: []model.StorageCredentialSpec{
			{Name: "token", DefaultSecretKey: "BLOCK_TOKEN", Required: true, Prompt: "API token"},
		},
	}
}

func syntheticMultiSecretMultiBackendSpec(name string) model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      name,
		BuiltIn:   false,
		Versioned: true,
		ProviderOptions: []model.StorageOptionSpec{
			{Name: "project_id", Kind: model.StorageOptionString, Required: true},
			{Name: "zone", Kind: model.StorageOptionString, Required: true},
		},
		BackendOptions: []model.StorageOptionSpec{
			{Name: "iops", Kind: model.StorageOptionEnum, Default: "5000", Allowed: []string{"5000", "15000"}},
			{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
			{Name: "profile_tag", Kind: model.StorageOptionString, RequiresOption: "iops"},
		},
		Credentials: []model.StorageCredentialSpec{
			{Name: "access_key", DefaultSecretKey: "STORE_ACCESS_KEY", Required: true, Prompt: "Access key"},
			{Name: "secret_key", DefaultSecretKey: "STORE_SECRET_KEY", Required: true, Prompt: "Secret key"},
		},
	}
}

func syntheticUnversionedSpec(name string) model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      name,
		BuiltIn:   false,
		Versioned: false,
		BackendOptions: []model.StorageOptionSpec{
			{Name: "tier", Kind: model.StorageOptionEnum, Required: true, Allowed: []string{"nvme", "hdd"}},
		},
		Credentials: []model.StorageCredentialSpec{
			{Name: "api_key", DefaultSecretKey: "UNVER_KEY", Required: true},
		},
	}
}

func TestClusterDirPackageIsProviderAndCSIProductFree(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"hetzner", "hcloud", "digitalocean", "linode", "vultr", "scaleway",
		"csi", "storageclass", "persistentvolume", "volumeattachment", "statefulset", "daemonset", "local-path",
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		lower := strings.ToLower(string(src))
		for _, word := range forbidden {
			if strings.Contains(lower, word) {
				t.Errorf("%s mentions forbidden term %q", name, word)
			}
		}
	}
}

func TestClusterStorageSchemaPartitions(t *testing.T) {
	ca := authority(t)
	base := "version: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"

	t.Run("valid forms", func(t *testing.T) {
		cases := []struct {
			name         string
			extra        string
			wantDefault  string
			wantBackends []string
			wantSecrets  []string
			wantOwner    map[string]string
		}{
			{
				name:         "omitted",
				extra:        "",
				wantDefault:  "local",
				wantBackends: []string{"local"},
			},
			{
				name:         "empty mapping",
				extra:        "storage: {}\n",
				wantDefault:  "local",
				wantBackends: []string{"local"},
			},
			{
				name:         "null storage",
				extra:        "storage: null\n",
				wantDefault:  "local",
				wantBackends: []string{"local"},
			},
			{
				name:         "explicit default local and empty providers",
				extra:        "storage:\n  default: local\n  providers: {}\n",
				wantDefault:  "local",
				wantBackends: []string{"local"},
			},
			{
				name:         "null providers",
				extra:        "storage:\n  providers: null\n",
				wantDefault:  "local",
				wantBackends: []string{"local"},
			},
			{
				name: "single-backend shorthand with version and options",
				extra: `storage:
  default: block-a
  providers:
    block-a:
      version: v2.25.0
      token: ${secrets.BLOCK_TOKEN}
      fs: xfs
      endpoint: https://10.0.2.2:8443/v1
      ca: |
        ` + strings.ReplaceAll(strings.TrimSpace(ca), "\n", "\n        ") + "\n",
				wantDefault:  "block-a",
				wantBackends: []string{"local", "block-a"},
				wantSecrets:  []string{"BLOCK_TOKEN"},
				wantOwner:    map[string]string{"local": "local", "block-a": "block-a"},
			},
			{
				name: "explicit multi-backend provider with empty backend map and null backend",
				extra: `storage:
  default: fast-nvme
  providers:
    cloud-b:
      access_key: ${secrets.STORE_ACCESS_KEY}
      secret_key: ${secrets.STORE_SECRET_KEY}
      project_id: 11111111-2222-3333-4444-555555555555
      zone: eu-west-1
      backends:
        fast-nvme:
          iops: "15000"
          fs: ext4
        std-hdd: {}
        bare-tier:
`,
				wantDefault:  "fast-nvme",
				wantBackends: []string{"local", "bare-tier", "fast-nvme", "std-hdd"},
				wantSecrets:  []string{"STORE_ACCESS_KEY", "STORE_SECRET_KEY"},
				wantOwner:    map[string]string{"local": "local", "fast-nvme": "cloud-b", "std-hdd": "cloud-b", "bare-tier": "cloud-b"},
			},
			{
				name: "multiple providers combined with deduplicated secrets",
				extra: `storage:
  default: beta-fast
  providers:
    alpha:
      token: ${secrets.SHARED_KEY}
    beta:
      access_key: ${secrets.SHARED_KEY}
      secret_key: ${secrets.BETA_SECRET}
      backends:
        beta: {}
        beta-fast:
          iops: "15000"
`,
				wantDefault:  "beta-fast",
				wantBackends: []string{"local", "alpha", "beta", "beta-fast"},
				wantSecrets:  []string{"BETA_SECRET", "SHARED_KEY"},
				wantOwner:    map[string]string{"alpha": "alpha", "beta": "beta", "beta-fast": "beta"},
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
				if got := c.Storage.EnabledBackends(); !slices.Equal(got, tc.wantBackends) {
					t.Errorf("EnabledBackends = %v, want %v", got, tc.wantBackends)
				}
				if got := c.Storage.SecretNames(); !slices.Equal(got, tc.wantSecrets) {
					t.Errorf("SecretNames = %v, want %v", got, tc.wantSecrets)
				}
				if got := c.Storage.HasSecrets(); got != (len(tc.wantSecrets) > 0) {
					t.Errorf("HasSecrets = %t, want %t", got, len(tc.wantSecrets) > 0)
				}
				for backend, wantProv := range tc.wantOwner {
					gotProv, ok := c.Storage.BackendProvider(backend)
					if !ok || gotProv != wantProv {
						t.Errorf("BackendProvider(%q) = (%q, %t), want (%q, true)", backend, gotProv, ok, wantProv)
					}
				}
				if _, ok := c.Storage.BackendProvider("nonexistent"); ok {
					t.Errorf("BackendProvider(nonexistent) = true, want false")
				}
			})
		}
	})

	t.Run("explicit backends does not create implicit provider backend", func(t *testing.T) {
		raw := base + `storage:
  providers:
    cloud-b:
      token: ${secrets.K}
      backends:
        tier-a: {}
`
		c, err := clusterdir.ParseCluster([]byte(raw))
		if err != nil {
			t.Fatalf("ParseCluster: %v", err)
		}
		if _, ok := c.Storage.BackendProvider("cloud-b"); ok {
			t.Fatalf("BackendProvider(cloud-b) = true when backends: does not list cloud-b")
		}
		if !slices.Equal(c.Storage.EnabledBackends(), []string{"local", "tier-a"}) {
			t.Fatalf("EnabledBackends = %v, want [local tier-a]", c.Storage.EnabledBackends())
		}
	})

	t.Run("structural invalid forms refused", func(t *testing.T) {
		cases := []struct {
			name  string
			extra string
			want  string
		}{
			{"legacy top-level provider key", "storage:\n  block:\n    token: ${secrets.T}\n", "not found"},
			{"legacy local key", "storage:\n  local: {}\n", "not found"},
			{"reserved local provider", "storage:\n  providers:\n    local: {}\n", "reserved"},
			{"reserved local backend", "storage:\n  providers:\n    alpha:\n      backends:\n        local: {}\n", "reserved"},
			{"invalid provider name uppercase", "storage:\n  providers:\n    BadName: {}\n", "lowercase"},
			{"invalid provider name underscore", "storage:\n  providers:\n    bad_name: {}\n", "lowercase"},
			{"invalid backend name uppercase", "storage:\n  providers:\n    alpha:\n      backends:\n        BadBackend: {}\n", "lowercase"},
			{"null provider mapping", "storage:\n  providers:\n    alpha: null\n", "mapping"},
			{"scalar provider value", "storage:\n  providers:\n    alpha: bad\n", "mapping"},
			{"empty explicit backends map", "storage:\n  providers:\n    alpha:\n      backends: {}\n", "empty"},
			{"null explicit backends map", "storage:\n  providers:\n    alpha:\n      backends: null\n", "mapping"},
			{"non-mapping backends", "storage:\n  providers:\n    alpha:\n      backends: [a]\n", "mapping"},
			{"non-mapping backend entry", "storage:\n  providers:\n    alpha:\n      backends:\n        fast: nvme\n", "mapping"},
			{"empty option value at provider root", "storage:\n  providers:\n    alpha:\n      fs: \"\"\n", "empty"},
			{"non-string option value at provider root", "storage:\n  providers:\n    alpha:\n      iops: 15000\n", "string"},
			{"empty option value inside backend", "storage:\n  providers:\n    alpha:\n      backends:\n        fast:\n          fs: \"\"\n", "empty"},
			{"non-string option value inside backend", "storage:\n  providers:\n    alpha:\n      backends:\n        fast:\n          iops: 15000\n", "string"},
			{"empty version", "storage:\n  providers:\n    alpha:\n      version: \"\"\n", "empty"},
			{"non-string version", "storage:\n  providers:\n    alpha:\n      version: 1.0\n", "string"},
			{"invalid version characters", "storage:\n  providers:\n    alpha:\n      version: v1..0\n", "version"},
			{"duplicate backend across two explicit providers", "storage:\n  providers:\n    alpha:\n      backends:\n        shared: {}\n    beta:\n      backends:\n        shared: {}\n", "declared by both"},
			{"duplicate backend between shorthand and explicit provider", "storage:\n  providers:\n    alpha:\n      backends:\n        beta: {}\n    beta: {}\n", "declared by both"},
			{"default references unconfigured backend", "storage:\n  default: missing\n", "default"},
			{"default references provider name when explicit backends omits it", "storage:\n  default: alpha\n  providers:\n    alpha:\n      backends:\n        alpha-fast: {}\n", "default"},
			{"empty default", "storage:\n  default: \"\"\n", "default"},
			{"duplicate key in provider", "storage:\n  providers:\n    alpha:\n      token: ${secrets.A}\n      token: ${secrets.B}\n", "already defined"},
			{"duplicate backend key", "storage:\n  providers:\n    alpha:\n      backends:\n        fast: {}\n        fast: {}\n", "already defined"},
			{"boolean provider key", "storage:\n  providers:\n    true: {}\n", "string"},
			{"boolean backend key", "storage:\n  providers:\n    alpha:\n      backends:\n        false: {}\n", "string"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := clusterdir.ParseCluster([]byte(base + tc.extra))
				if err == nil {
					t.Fatalf("ParseCluster succeeded, want error containing %q", tc.want)
				}
				if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.want)) {
					t.Errorf("error = %q, want substring %q", err.Error(), tc.want)
				}
			})
		}
	})
}

func TestValidateStorageAgainstSpecs(t *testing.T) {
	ca := authority(t)
	specs := []model.StorageProviderSpec{
		{Name: "local", BuiltIn: true},
		syntheticSingleSecretSpec("block-a"),
		syntheticMultiSecretMultiBackendSpec("cloud-b"),
		syntheticUnversionedSpec("plain-c"),
	}

	t.Run("valid single-secret shorthand and multi-secret multi-backend", func(t *testing.T) {
		s := clusterdir.Storage{
			Default: "b-fast",
			Providers: map[string]clusterdir.StorageProviderConfig{
				"block-a": {
					Version: "v2.25.0",
					Values: map[string]string{
						"token":    "${secrets.BLOCK_TOKEN}",
						"fs":       "xfs",
						"endpoint": "https://10.0.2.2:8443/v1",
						"ca":       ca,
					},
				},
				"cloud-b": {
					Version: "v1.0.0+build1",
					Values: map[string]string{
						"access_key": "${secrets.ACCESS_KEY}",
						"secret_key": "${secrets.SECRET_KEY}",
						"project_id": "proj-1",
						"zone":       "eu-1",
					},
					Backends: map[string]map[string]string{
						"b-fast": {"iops": "15000", "fs": "xfs"},
						"b-std":  {},
					},
				},
				"plain-c": {
					Values: map[string]string{
						"api_key": "${secrets.PLAIN_KEY}",
						"tier":    "nvme",
					},
				},
			},
		}
		if err := clusterdir.ValidateStorage(s, specs); err != nil {
			t.Fatalf("ValidateStorage: %v", err)
		}
	})

	t.Run("invalid semantic configs refused without leaking plaintext credentials", func(t *testing.T) {
		const leaked = "super_secret_plaintext_987654"
		cases := []struct {
			name    string
			storage clusterdir.Storage
			want    string
		}{
			{
				name: "unknown provider",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"ghost": {Values: map[string]string{"token": "${secrets.T}"}},
					},
				},
				want: "unknown storage provider",
			},
			{
				name: "unknown option key at root",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {Values: map[string]string{"token": "${secrets.T}", "bogus": "1"}},
					},
				},
				want: "unknown option",
			},
			{
				name: "unknown backend option key",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {
							Values: map[string]string{"token": "${secrets.T}"},
							Backends: map[string]map[string]string{
								"b1": {"bogus": "1"},
							},
						},
					},
				},
				want: "unknown backend option",
			},
			{
				name: "mixing root backend option with explicit backends",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {
							Values: map[string]string{"token": "${secrets.T}", "fs": "xfs"},
							Backends: map[string]map[string]string{
								"b1": {"fs": "ext4"},
							},
						},
					},
				},
				want: "provider root",
			},
			{
				name: "missing required credential",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"cloud-b": {
							Values: map[string]string{
								"access_key": "${secrets.ACCESS_KEY}",
								"project_id": "proj-1",
								"zone":       "eu-1",
							},
						},
					},
				},
				want: "secret_key",
			},
			{
				name: "plaintext credential refused without leaking",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {Values: map[string]string{"token": leaked}},
					},
				},
				want: "${secrets.",
			},
			{
				name: "partial interpolation in credential refused without leaking",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {Values: map[string]string{"token": leaked + "${secrets.BLOCK_TOKEN}"}},
					},
				},
				want: "${secrets.",
			},
			{
				name: "escaped dollar in credential refused",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {Values: map[string]string{"token": "$${secrets.BLOCK_TOKEN}"}},
					},
				},
				want: "${secrets.",
			},
			{
				name: "plaintext second credential in multi-secret spec refused without leaking",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"cloud-b": {
							Values: map[string]string{
								"access_key": "${secrets.ACCESS_KEY}",
								"secret_key": "${" + leaked + "}",
								"project_id": "proj-1",
								"zone":       "eu-1",
							},
						},
					},
				},
				want: "${secrets.",
			},
			{
				name: "invalid secret name in credential not echoed",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {Values: map[string]string{"token": "${secrets.9" + leaked + "}"}},
					},
				},
				want: "${secrets.",
			},
			{
				name: "secret template inside provider option refused",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"cloud-b": {
							Values: map[string]string{
								"access_key": "${secrets.ACCESS_KEY}",
								"secret_key": "${secrets.SECRET_KEY}",
								"project_id": "${secrets.PROJ_ID}",
								"zone":       "eu-1",
							},
						},
					},
				},
				want: "${secrets.",
			},
			{
				name: "secret template inside shorthand backend option refused",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {
							Values: map[string]string{
								"token": "${secrets.BLOCK_TOKEN}",
								"fs":    "${secrets.FS_TYPE}",
							},
						},
					},
				},
				want: "${secrets.",
			},
			{
				name: "secret template inside explicit backend option refused",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"cloud-b": {
							Values: map[string]string{
								"access_key": "${secrets.ACCESS_KEY}",
								"secret_key": "${secrets.SECRET_KEY}",
								"project_id": "proj-1",
								"zone":       "eu-1",
							},
							Backends: map[string]map[string]string{
								"b1": {"profile_tag": "prefix-${secrets.LEAK}"},
							},
						},
					},
				},
				want: "${secrets.",
			},
			{
				name: "missing required provider option",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"cloud-b": {
							Values: map[string]string{
								"access_key": "${secrets.ACCESS_KEY}",
								"secret_key": "${secrets.SECRET_KEY}",
								"project_id": "proj-1",
							},
						},
					},
				},
				want: "zone",
			},
			{
				name: "missing required backend option",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"plain-c": {
							Values: map[string]string{"api_key": "${secrets.PLAIN_KEY}"},
						},
					},
				},
				want: "tier",
			},
			{
				name: "invalid enum value",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {
							Values: map[string]string{"token": "${secrets.T}", "fs": "btrfs"},
						},
					},
				},
				want: "ext4, xfs",
			},
			{
				name: "http URL refused",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {
							Values: map[string]string{"token": "${secrets.T}", "endpoint": "http://10.0.2.2:8080/v1"},
						},
					},
				},
				want: "https://",
			},
			{
				name: "URL with userinfo refused without leaking",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {
							Values: map[string]string{"token": "${secrets.T}", "endpoint": "https://" + leaked + "@example.com/v1"},
						},
					},
				},
				want: "https://",
			},
			{
				name: "ca without endpoint refused",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {
							Values: map[string]string{"token": "${secrets.T}", "ca": ca},
						},
					},
				},
				want: "endpoint",
			},
			{
				name: "invalid PEM ca refused",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"block-a": {
							Values: map[string]string{
								"token":    "${secrets.T}",
								"endpoint": "https://10.0.2.2:8443/v1",
								"ca":       "not-a-cert",
							},
						},
					},
				},
				want: "PEM",
			},
			{
				name: "version refused when provider is unversioned",
				storage: clusterdir.Storage{
					Providers: map[string]clusterdir.StorageProviderConfig{
						"plain-c": {
							Version: "v1.0.0",
							Values:  map[string]string{"api_key": "${secrets.PLAIN_KEY}", "tier": "nvme"},
						},
					},
				},
				want: "version",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := clusterdir.ValidateStorage(tc.storage, specs)
				if err == nil {
					t.Fatalf("ValidateStorage succeeded, want error containing %q", tc.want)
				}
				if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.want)) {
					t.Errorf("error = %q, want substring %q", err.Error(), tc.want)
				}
				if strings.Contains(err.Error(), leaked) {
					t.Errorf("error leaked raw secret: %q", err.Error())
				}
			})
		}
	})
}

func TestClusterStorageRoundTripProperty(t *testing.T) {
	ca := authority(t)
	configs := []clusterdir.Storage{
		{},
		{Default: "local"},
		{
			Default: "block-a",
			Providers: map[string]clusterdir.StorageProviderConfig{
				"block-a": {
					Version: "v2.25.0",
					Values: map[string]string{
						"token":    "${secrets.BLOCK_TOKEN}",
						"fs":       "xfs",
						"endpoint": "https://10.0.2.2:8443/v1",
						"ca":       ca,
					},
				},
			},
		},
		{
			Default: "tier-fast",
			Providers: map[string]clusterdir.StorageProviderConfig{
				"cloud-b": {
					Values: map[string]string{
						"access_key": "${secrets.KEY_A}",
						"secret_key": "${secrets.KEY_B}",
						"zone":       "eu-1",
					},
					Backends: map[string]map[string]string{
						"tier-fast": {"iops": "15000", "fs": "ext4"},
						"tier-std":  {},
					},
				},
			},
		},
	}
	for i, st := range configs {
		in := clusterdir.Cluster{
			Ref:     "acme/prod",
			Engine:  clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Storage: st,
		}
		dir := filepath.Join(t.TempDir(), "c")
		d, err := clusterdir.Init(dir, in)
		if err != nil {
			t.Fatalf("case %d Init: %v", i, err)
		}
		reopened, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("case %d Open: %v", i, err)
		}
		if !reopened.Cluster.Equal(d.Cluster) {
			t.Fatalf("case %d round-trip mismatch:\n got: %+v\nwant: %+v", i, reopened.Cluster.Storage, d.Cluster.Storage)
		}
	}
}

func FuzzParseClusterStorage(f *testing.F) {
	f.Add("default: block\n  providers:\n    block:\n      token: ${secrets.T}\n      fs: ext4\n")
	f.Add("providers:\n    block:\n      backends:\n        fast:\n          iops: \"15000\"\n")
	f.Add("providers:\n    local: {}\n")
	f.Add("default: local\n  providers: {}\n")
	f.Add("providers:\n    block:\n      token: SUPER_SECRET_RAW_TOKEN_VALUE_999\n")
	specs := []model.StorageProviderSpec{
		syntheticSingleSecretSpec("block"),
		syntheticMultiSecretMultiBackendSpec("cloud"),
		syntheticUnversionedSpec("localish"),
	}
	f.Fuzz(func(t *testing.T, storageBody string) {
		doc := "version: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nstorage:\n  " + storageBody + "\n"
		c, err := clusterdir.ParseCluster([]byte(doc))
		if err != nil {
			return
		}
		if _, hasLocal := c.Storage.Providers["local"]; hasLocal {
			t.Fatalf("accepted reserved local provider")
		}
		if _, ok := c.Storage.BackendProvider(c.Storage.EffectiveDefault()); !ok {
			t.Fatalf("accepted default %q not in enabled backends %v", c.Storage.EffectiveDefault(), c.Storage.EnabledBackends())
		}
		if verr := clusterdir.ValidateStorage(c.Storage, specs); verr != nil {
			if strings.Contains(verr.Error(), "SUPER_SECRET_RAW_TOKEN_VALUE_999") {
				t.Fatalf("ValidateStorage leaked raw credential in error: %v", verr)
			}
		}
		dir := filepath.Join(t.TempDir(), "c")
		d, err := clusterdir.Init(dir, c)
		if err != nil {
			t.Fatalf("Init round-trip failed for parsed cluster: %v", err)
		}
		reopened, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open round-trip failed: %v", err)
		}
		if !reopened.Cluster.Equal(d.Cluster) {
			t.Fatalf("storageNode round-trip mismatch:\n got: %+v\nwant: %+v", reopened.Cluster.Storage, d.Cluster.Storage)
		}
	})
}

func TestClusterStorageASTMutatorsCommentPreservationAndExpansion(t *testing.T) {
	ca := authority(t)
	specA := syntheticSingleSecretSpec("block-a")
	specB := syntheticMultiSecretMultiBackendSpec("cloud-b")

	dirPath := filepath.Join(t.TempDir(), "prod")
	if _, err := clusterdir.Init(dirPath, clusterdir.Cluster{
		Ref:    "acme/prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
	}); err != nil {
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
	d, err := clusterdir.Open(dirPath)
	if err != nil {
		t.Fatal(err)
	}

	ver := "v2.25.0"
	if err := d.SetStorageProvider("block-a", clusterdir.StorageProviderEdit{
		Version: &ver,
		Credentials: map[string]string{
			"token": "${secrets.BLOCK_TOKEN}",
		},
		ProviderOptions: map[string]string{
			"endpoint": "https://10.0.2.2:8443/v1",
			"ca":       ca,
		},
		BackendOptions: map[string]string{
			"fs": "xfs",
		},
	}, specA, "block-a"); err != nil {
		t.Fatalf("SetStorageProvider(block-a): %v", err)
	}

	afterSetA, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"# top comment",
		"# engine comment",
		"# features comment",
		"default: block-a",
		"providers:",
		"block-a:",
		"version: v2.25.0",
		"token: ${secrets.BLOCK_TOKEN}",
		"fs: xfs",
		"endpoint: https://10.0.2.2:8443/v1",
	} {
		if !strings.Contains(string(afterSetA), want) {
			t.Errorf("cluster.yaml missing %q:\n%s", want, afterSetA)
		}
	}

	// Updating without Version preserves version pin, and setting fs to spec default ("ext4") omits fs.
	if err := d.SetStorageProvider("block-a", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{
			"token": "${secrets.BLOCK_TOKEN}",
		},
		ProviderOptions: map[string]string{
			"endpoint": "https://10.0.2.2:8443/v1",
		},
		BackendOptions: map[string]string{
			"fs": "ext4",
		},
	}, specA, ""); err != nil {
		t.Fatalf("SetStorageProvider update block-a: %v", err)
	}
	afterUpdateA, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(afterUpdateA), "version: v2.25.0") {
		t.Errorf("version pin was lost:\n%s", afterUpdateA)
	}
	if strings.Contains(string(afterUpdateA), "fs:") {
		t.Errorf("default fs value was not omitted:\n%s", afterUpdateA)
	}
	if strings.Contains(string(afterUpdateA), "ca:") {
		t.Errorf("cleared ca remained:\n%s", afterUpdateA)
	}

	// Update shorthand backend via SetStorageBackend with backend == provider stays in shorthand.
	if err := d.SetStorageBackend("block-a", "block-a", map[string]string{"fs": "xfs"}, specA, false); err != nil {
		t.Fatalf("SetStorageBackend(shorthand update): %v", err)
	}
	if d.Cluster.Storage.Providers["block-a"].Backends != nil {
		t.Fatalf("expected block-a to stay in shorthand, got Backends=%+v", d.Cluster.Storage.Providers["block-a"].Backends)
	}
	if got := d.Cluster.Storage.Providers["block-a"].Values["fs"]; got != "xfs" {
		t.Fatalf("shorthand fs = %q, want xfs", got)
	}

	// Adding a second backend expands shorthand into explicit backends:, preserving block-a (fs: xfs) and adding block-ext4 (omitting default ext4).
	if err := d.SetStorageBackend("block-a", "block-ext4", map[string]string{"fs": "ext4"}, specA, true); err != nil {
		t.Fatalf("SetStorageBackend(expand): %v", err)
	}
	if d.Cluster.Storage.EffectiveDefault() != "block-ext4" {
		t.Fatalf("EffectiveDefault = %q, want block-ext4", d.Cluster.Storage.EffectiveDefault())
	}
	if got := d.Cluster.Storage.EnabledBackends(); !slices.Equal(got, []string{"local", "block-a", "block-ext4"}) {
		t.Fatalf("EnabledBackends = %v, want [local block-a block-ext4]", got)
	}
	if _, hasRootFS := d.Cluster.Storage.Providers["block-a"].Values["fs"]; hasRootFS {
		t.Fatalf("root fs remained after shorthand expansion: %+v", d.Cluster.Storage.Providers["block-a"].Values)
	}
	if got := d.Cluster.Storage.Providers["block-a"].Backends["block-a"]["fs"]; got != "xfs" {
		t.Fatalf("expanded backends[block-a][fs] = %q, want xfs", got)
	}
	if got := d.Cluster.Storage.Providers["block-a"].Backends["block-ext4"]; len(got) != 0 {
		t.Fatalf("expanded backends[block-ext4] = %+v, want empty (default omitted)", got)
	}
	if err := clusterdir.ValidateStorage(d.Cluster.Storage, []model.StorageProviderSpec{{Name: "local", BuiltIn: true}, specA, specB}); err != nil {
		t.Fatalf("ValidateStorage after expansion: %v", err)
	}

	// Add a sibling multi-secret multi-backend provider; block-a must remain intact.
	if err := d.SetStorageProvider("cloud-b", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{
			"access_key": "${secrets.B_ACCESS}",
			"secret_key": "${secrets.B_SECRET}",
		},
		ProviderOptions: map[string]string{
			"project_id": "p1",
			"zone":       "eu-1",
		},
		Backends: map[string]map[string]string{
			"b-fast": {"iops": "15000", "fs": "ext4"},
			"b-std":  {"iops": "5000"},
		},
	}, specB, ""); err != nil {
		t.Fatalf("SetStorageProvider(cloud-b): %v", err)
	}
	if got := d.Cluster.Storage.Providers["cloud-b"].Backends["b-fast"]; len(got) != 1 || got["iops"] != "15000" {
		t.Fatalf("cloud-b b-fast = %+v, want only non-default iops=15000", got)
	}
	if got := d.Cluster.Storage.Providers["cloud-b"].Backends["b-std"]; len(got) != 0 {
		t.Fatalf("cloud-b b-std = %+v, want empty (default iops omitted)", got)
	}

	// Updating cloud-b provider options preserves its backends block.
	if err := d.SetStorageProvider("cloud-b", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{
			"access_key": "${secrets.B_ACCESS}",
			"secret_key": "${secrets.B_SECRET}",
		},
		ProviderOptions: map[string]string{
			"project_id": "p1",
			"zone":       "eu-2",
		},
	}, specB, ""); err != nil {
		t.Fatalf("SetStorageProvider update cloud-b root: %v", err)
	}
	if got := d.Cluster.Storage.Providers["cloud-b"].Values["zone"]; got != "eu-2" {
		t.Fatalf("cloud-b zone = %q, want eu-2", got)
	}
	if len(d.Cluster.Storage.Providers["cloud-b"].Backends) != 2 {
		t.Fatalf("cloud-b backends lost after provider update: %+v", d.Cluster.Storage.Providers["cloud-b"].Backends)
	}

	// Refuses removing default backend or provider owning default backend.
	if err := d.RemoveStorageBackend("block-a", "block-ext4"); err == nil {
		t.Fatal("RemoveStorageBackend succeeded while backend is default")
	}
	if err := d.RemoveStorageProvider("block-a"); err == nil {
		t.Fatal("RemoveStorageProvider succeeded while its backend is default")
	}

	// Remove non-default sibling backend block-a from provider block-a.
	if err := d.RemoveStorageBackend("block-a", "block-a"); err != nil {
		t.Fatalf("RemoveStorageBackend(block-a, block-a): %v", err)
	}
	if got := d.Cluster.Storage.EnabledBackends(); !slices.Equal(got, []string{"local", "b-fast", "b-std", "block-ext4"}) {
		t.Fatalf("EnabledBackends = %v", got)
	}

	// Switch default to local, then refusing to remove last remaining backend via RemoveStorageBackend.
	if err := d.SetStorageDefault("local"); err != nil {
		t.Fatalf("SetStorageDefault(local): %v", err)
	}
	if err := d.RemoveStorageBackend("block-a", "block-ext4"); err == nil {
		t.Fatal("RemoveStorageBackend succeeded on last remaining backend")
	}

	// Remove block-a provider: cloud-b remains intact.
	if err := d.RemoveStorageProvider("block-a"); err != nil {
		t.Fatalf("RemoveStorageProvider(block-a): %v", err)
	}
	if _, ok := d.Cluster.Storage.Providers["block-a"]; ok {
		t.Fatal("block-a still present after RemoveStorageProvider")
	}
	if _, ok := d.Cluster.Storage.Providers["cloud-b"]; !ok {
		t.Fatal("cloud-b lost when removing sibling block-a")
	}

	// Remove cloud-b provider: empty providers: and storage: blocks are cleaned up, comments preserved.
	if err := d.RemoveStorageProvider("cloud-b"); err != nil {
		t.Fatalf("RemoveStorageProvider(cloud-b): %v", err)
	}
	afterAllRm, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"# top comment", "# engine comment", "# features comment"} {
		if !strings.Contains(string(afterAllRm), want) {
			t.Errorf("lost comment %q:\n%s", want, afterAllRm)
		}
	}
	for _, gone := range []string{"storage:", "providers:", "block-a", "cloud-b"} {
		if strings.Contains(string(afterAllRm), gone) {
			t.Errorf("cluster.yaml still contains %q after removing all providers:\n%s", gone, afterAllRm)
		}
	}
	reopened, err := clusterdir.Open(dirPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if !reopened.Cluster.Equal(d.Cluster) {
		t.Fatalf("reopened != in-memory:\n got: %+v\nwant: %+v", reopened.Cluster, d.Cluster)
	}
}

func TestClusterStorageASTMutatorEdgeCases(t *testing.T) {
	specA := syntheticSingleSecretSpec("block-a")
	specU := syntheticUnversionedSpec("plain-c")

	t.Run("cleanup storage block when default local is explicitly set", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "explicit-local")
		if err := os.MkdirAll(dirPath, 0o755); err != nil {
			t.Fatal(err)
		}
		raw := `version: "1.0"
ref: acme/prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  default: local
  providers:
    block-a:
      token: ${secrets.T}
`
		if err := os.WriteFile(filepath.Join(dirPath, clusterdir.FileName), []byte(raw), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveStorageProvider("block-a"); err != nil {
			t.Fatalf("RemoveStorageProvider: %v", err)
		}
		after, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(after), "storage:") || strings.Contains(string(after), "providers:") {
			t.Errorf("empty storage/providers remained:\n%s", after)
		}
	})

	t.Run("merge keys handled on SetStorageDefault and RemoveStorageProvider", func(t *testing.T) {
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
    default: block-a
    providers:
      block-a:
        token: ${secrets.T}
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
		if err := d.RemoveStorageProvider("block-a"); err != nil {
			t.Fatalf("RemoveStorageProvider: %v", err)
		}
		reopened, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		if len(reopened.Cluster.Storage.Providers) != 0 {
			t.Fatalf("providers after remove = %+v, want empty", reopened.Cluster.Storage.Providers)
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

	t.Run("unversioned provider refuses version pin on SetStorageProvider", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "unver")
		d, err := clusterdir.Init(dirPath, clusterdir.Cluster{
			Ref:    "acme/prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		v := "v1.0.0"
		if err := d.SetStorageProvider("plain-c", clusterdir.StorageProviderEdit{
			Version:        &v,
			Credentials:    map[string]string{"api_key": "${secrets.K}"},
			BackendOptions: map[string]string{"tier": "nvme"},
		}, specU, ""); err == nil {
			t.Fatal("SetStorageProvider accepted version on unversioned spec")
		}
	})

	t.Run("SetStorageBackend refuses duplicate backend across providers", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "dup-backend")
		d, err := clusterdir.Init(dirPath, clusterdir.Cluster{
			Ref:    "acme/prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetStorageProvider("block-a", clusterdir.StorageProviderEdit{
			Credentials: map[string]string{"token": "${secrets.T}"},
		}, specA, ""); err != nil {
			t.Fatal(err)
		}
		if err := d.SetStorageProvider("plain-c", clusterdir.StorageProviderEdit{
			Credentials:    map[string]string{"api_key": "${secrets.K}"},
			BackendOptions: map[string]string{"tier": "nvme"},
		}, specU, ""); err != nil {
			t.Fatal(err)
		}
		if err := d.SetStorageBackend("block-a", "plain-c", map[string]string{"fs": "xfs"}, specA, false); err == nil {
			t.Fatal("SetStorageBackend accepted backend name already owned by another provider")
		}
	})

	t.Run("disk sync enforced across concurrent Dir handles", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "disk-sync")
		d, err := clusterdir.Init(dirPath, clusterdir.Cluster{
			Ref:    "acme/prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Storage: clusterdir.Storage{
				Default: "local",
				Providers: map[string]clusterdir.StorageProviderConfig{
					"block-a": {Values: map[string]string{"token": "${secrets.T}"}},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		other, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := other.SetStorageDefault("block-a"); err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveStorageProvider("block-a"); err == nil {
			t.Fatal("RemoveStorageProvider succeeded despite on-disk default=block-a")
		}
		if err := other.SetStorageDefault("local"); err != nil {
			t.Fatal(err)
		}
		if err := other.RemoveStorageProvider("block-a"); err != nil {
			t.Fatal(err)
		}
		if err := d.SetStorageDefault("block-a"); err == nil {
			t.Fatal("SetStorageDefault(block-a) succeeded despite block-a removed on disk")
		}
	})
}

func TestClusterStorageASTMutatorVersionClearBlankLinesAndStateMachine(t *testing.T) {
	specA := syntheticSingleSecretSpec("block-a")
	ca := authority(t)

	t.Run("clearing version pin removes version key and preserves blank lines", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "clear-ver")
		if err := os.MkdirAll(dirPath, 0o755); err != nil {
			t.Fatal(err)
		}
		raw := `version: "1.0"
ref: acme/prod

engine:
  type: k3s
  version: v1.37.2+k3s1

# storage header
storage:
  providers:
    block-a:
      version: v2.25.0
      token: ${secrets.T} # token note
`
		if err := os.WriteFile(filepath.Join(dirPath, clusterdir.FileName), []byte(raw), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		empty := ""
		if err := d.SetStorageProvider("block-a", clusterdir.StorageProviderEdit{
			Version:     &empty,
			Credentials: map[string]string{"token": "${secrets.T}"},
		}, specA, ""); err != nil {
			t.Fatalf("SetStorageProvider clear version: %v", err)
		}
		after, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(after), "v2.25.0") {
			t.Errorf("version pin remained:\n%s", after)
		}
		if !strings.Contains(string(after), "# storage header") || !strings.Contains(string(after), "# token note") {
			t.Errorf("comments lost:\n%s", after)
		}
		if !strings.Contains(string(after), "\n\nengine:") || !strings.Contains(string(after), "\n\n# storage header") {
			t.Errorf("blank lines lost:\n%s", after)
		}
	})

	t.Run("refuses setting root BackendOptions when explicit backends already exists", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "mix-root-backends")
		d, err := clusterdir.Init(dirPath, clusterdir.Cluster{
			Ref:    "acme/prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Storage: clusterdir.Storage{
				Providers: map[string]clusterdir.StorageProviderConfig{
					"block-a": {
						Values: map[string]string{"token": "${secrets.T}"},
						Backends: map[string]map[string]string{
							"b1": {"fs": "xfs"},
						},
					},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetStorageProvider("block-a", clusterdir.StorageProviderEdit{
			Credentials:    map[string]string{"token": "${secrets.T}"},
			BackendOptions: map[string]string{"fs": "ext4"},
		}, specA, ""); err == nil {
			t.Fatal("SetStorageProvider allowed root BackendOptions on existing explicit-backends provider")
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
		ops := []int{0, 1, 2, 3, 4, 5, 6, 3, 7, 2, 0, 5, 6, 3, 7}
		for i, op := range ops {
			switch op {
			case 0:
				err = d.SetStorageProvider("block-a", clusterdir.StorageProviderEdit{
					Credentials:     map[string]string{"token": "${secrets.T}"},
					ProviderOptions: map[string]string{"endpoint": "https://10.0.2.2:8443/v1", "ca": ca},
					BackendOptions:  map[string]string{"fs": "xfs"},
				}, specA, "")
				if err != nil {
					t.Fatalf("step %d SetStorageProvider: %v", i, err)
				}
			case 1:
				err = d.SetStorageBackend("block-a", "block-b", map[string]string{"fs": "ext4"}, specA, true)
				if err != nil {
					t.Fatalf("step %d SetStorageBackend expand: %v", i, err)
				}
			case 2:
				_ = d.SetStorageDefault("block-a")
			case 3:
				if err := d.SetStorageDefault("local"); err != nil {
					t.Fatalf("step %d SetStorageDefault(local): %v", i, err)
				}
			case 4:
				err = d.SetStorageBackend("block-a", "block-b", map[string]string{"fs": "xfs"}, specA, false)
				if err != nil {
					t.Fatalf("step %d SetStorageBackend update: %v", i, err)
				}
			case 5:
				_ = d.RemoveStorageBackend("block-a", "block-b")
			case 6:
				_ = d.SetStorageDefault("block-b")
			case 7:
				if _, ok := d.Cluster.Storage.Providers["block-a"]; ok {
					if err := d.RemoveStorageProvider("block-a"); err != nil {
						t.Fatalf("step %d RemoveStorageProvider: %v", i, err)
					}
				}
			}
			reopened, err := clusterdir.Open(dirPath)
			if err != nil {
				t.Fatalf("step %d Open: %v", i, err)
			}
			if !reopened.Cluster.Equal(d.Cluster) {
				t.Fatalf("step %d reopened != in-memory:\n got: %+v\nwant: %+v", i, reopened.Cluster.Storage, d.Cluster.Storage)
			}
		}
	})
}

func TestRemoveStorageProviderAndBackendUnderMergeKeys(t *testing.T) {
	t.Parallel()

	t.Run("RemoveStorageProvider does not resurrect overridden merge-key entry", func(t *testing.T) {
		dir := t.TempDir()
		raw := `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  providers:
    <<: &base
      alpha:
        token: ${secrets.ALPHA_TOKEN}
      beta:
        token: ${secrets.BETA_TOKEN}
    alpha:
      token: ${secrets.ALPHA_TOKEN}
      fs: xfs
`
		if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := d.RemoveStorageProvider("alpha"); err != nil {
			t.Fatalf("RemoveStorageProvider(alpha): %v", err)
		}
		if _, stillThere := d.Cluster.Storage.Providers["alpha"]; stillThere {
			data, _ := os.ReadFile(filepath.Join(dir, clusterdir.FileName))
			t.Fatalf("alpha resurrected from merge key:\n%s", data)
		}
		if _, hasBeta := d.Cluster.Storage.Providers["beta"]; !hasBeta {
			t.Fatalf("beta was lost on RemoveStorageProvider(alpha)")
		}
		reopened, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		if !reopened.Cluster.Equal(d.Cluster) {
			t.Fatalf("reopened mismatch: %+v vs %+v", reopened.Cluster.Storage, d.Cluster.Storage)
		}
	})

	t.Run("RemoveStorageBackend does not resurrect overridden merge-key entry", func(t *testing.T) {
		dir := t.TempDir()
		raw := `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  providers:
    alpha:
      token: ${secrets.ALPHA_TOKEN}
      backends:
        <<: &base
          fast:
            fs: ext4
          std:
            fs: ext4
        fast:
          fs: xfs
`
		if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := d.RemoveStorageBackend("alpha", "fast"); err != nil {
			t.Fatalf("RemoveStorageBackend(alpha, fast): %v", err)
		}
		if _, stillThere := d.Cluster.Storage.Providers["alpha"].Backends["fast"]; stillThere {
			data, _ := os.ReadFile(filepath.Join(dir, clusterdir.FileName))
			t.Fatalf("fast resurrected from merge key:\n%s", data)
		}
		if _, hasStd := d.Cluster.Storage.Providers["alpha"].Backends["std"]; !hasStd {
			t.Fatalf("std backend was lost")
		}
	})

	t.Run("nested merge keys preserve inherited siblings and precedence", func(t *testing.T) {
		dir := t.TempDir()
		raw := `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
storage:
  providers:
    <<: &lvl2
      <<: &lvl1
        gamma:
          token: ${secrets.GAMMA_TOKEN}
        alpha:
          token: ${secrets.LVL1_ALPHA}
      alpha:
        token: ${secrets.ALPHA_TOKEN}
    beta:
      token: ${secrets.BETA_TOKEN}
`
		if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := d.RemoveStorageProvider("alpha"); err != nil {
			t.Fatalf("RemoveStorageProvider(alpha): %v", err)
		}
		if _, hasGamma := d.Cluster.Storage.Providers["gamma"]; !hasGamma {
			data, _ := os.ReadFile(filepath.Join(dir, clusterdir.FileName))
			t.Fatalf("nested merge sibling gamma was dropped:\n%s", data)
		}
		if _, hasBeta := d.Cluster.Storage.Providers["beta"]; !hasBeta {
			t.Fatalf("beta was dropped")
		}
		if _, hasAlpha := d.Cluster.Storage.Providers["alpha"]; hasAlpha {
			t.Fatalf("alpha still present")
		}
	})

	t.Run("duplicate keys and quoted merge key literal refused", func(t *testing.T) {
		base := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"
		for name, y := range map[string]string{
			"dup provider": base + "storage:\n  providers:\n    alpha:\n      token: ${secrets.A}\n    alpha:\n      token: ${secrets.B}\n",
			"dup prov key": base + "storage:\n  providers:\n    alpha:\n      token: ${secrets.A}\n      token: ${secrets.B}\n",
			"dup backend":  base + "storage:\n  providers:\n    alpha:\n      token: ${secrets.A}\n      backends:\n        b1:\n          fs: ext4\n        b1:\n          fs: xfs\n",
			"dup back opt": base + "storage:\n  providers:\n    alpha:\n      token: ${secrets.A}\n      backends:\n        b1:\n          fs: ext4\n          fs: xfs\n",
		} {
			if _, err := clusterdir.ParseCluster([]byte(y)); err == nil {
				t.Errorf("ParseCluster(%s) succeeded, want duplicate key refusal", name)
			}
		}
		quoted := base + "storage:\n  providers:\n    alpha:\n      \"<<\": \"${secrets.A}\"\n      token: ${secrets.T}\n"
		c, err := clusterdir.ParseCluster([]byte(quoted))
		if err != nil {
			t.Fatalf("ParseCluster(quoted): %v", err)
		}
		spec := model.StorageProviderSpec{
			Name:        "alpha",
			Credentials: []model.StorageCredentialSpec{{Name: "token", DefaultSecretKey: "T", Required: true}},
		}
		if err := clusterdir.ValidateStorage(c.Storage, []model.StorageProviderSpec{spec}); err == nil || !strings.Contains(err.Error(), `unknown option "<<"`) {
			t.Fatalf("ValidateStorage(quoted <<) = %v, want unknown option refusal", err)
		}
	})
}

func TestStorageASTMutatorGeneratedPropertiesAndStateMachine(t *testing.T) {
	t.Parallel()
	specA := syntheticSingleSecretSpec("block-a")
	specB := syntheticMultiSecretMultiBackendSpec("cloud-b")
	specs := []model.StorageProviderSpec{specA, specB}

	for seed := range uint64(10) {
		rng := mathrand.New(mathrand.NewPCG(seed+1, 99))
		dirPath := filepath.Join(t.TempDir(), "sm")
		initial := "# keep-header-comment\nversion: \"1.0\"\nref: acme/prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"
		if err := os.MkdirAll(dirPath, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dirPath, clusterdir.FileName), []byte(initial), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		ref := clusterdir.Storage{}
		backendsA := []string{"block-a", "fast-a", "std-a"}
		backendsB := []string{"cloud-b", "fast-b", "std-b"}
		fsVals := []string{"ext4", "xfs"}

		for step := range 25 {
			switch rng.IntN(6) {
			case 0: // SetStorageProvider block-a
				fs := fsVals[rng.IntN(len(fsVals))]
				edit := clusterdir.StorageProviderEdit{
					Credentials: map[string]string{"token": "${secrets.T_A}"},
				}
				curP, exists := ref.Providers["block-a"]
				if !exists || len(curP.Backends) == 0 {
					edit.BackendOptions = map[string]string{"fs": fs}
				}
				if err := d.SetStorageProvider("block-a", edit, specA, ""); err != nil {
					t.Fatalf("seed %d step %d SetStorageProvider(block-a): %v", seed, step, err)
				}
				if ref.Providers == nil {
					ref.Providers = map[string]clusterdir.StorageProviderConfig{}
				}
				nextP := curP.Clone()
				if nextP.Values == nil {
					nextP.Values = map[string]string{}
				}
				nextP.Values["token"] = "${secrets.T_A}"
				if len(nextP.Backends) == 0 {
					if fs != "ext4" {
						nextP.Values["fs"] = fs
					} else {
						delete(nextP.Values, "fs")
					}
				}
				ref.Providers["block-a"] = nextP

			case 1: // SetStorageProvider cloud-b
				edit := clusterdir.StorageProviderEdit{
					Credentials: map[string]string{
						"access_key": "${secrets.AK}",
						"secret_key": "${secrets.SK}",
					},
					ProviderOptions: map[string]string{"project_id": "proj-1", "zone": "eu-1"},
				}
				curP, exists := ref.Providers["cloud-b"]
				if err := d.SetStorageProvider("cloud-b", edit, specB, ""); err != nil {
					t.Fatalf("seed %d step %d SetStorageProvider(cloud-b): %v", seed, step, err)
				}
				if ref.Providers == nil {
					ref.Providers = map[string]clusterdir.StorageProviderConfig{}
				}
				nextP := curP.Clone()
				if nextP.Values == nil {
					nextP.Values = map[string]string{}
				}
				nextP.Values["access_key"] = "${secrets.AK}"
				nextP.Values["secret_key"] = "${secrets.SK}"
				nextP.Values["project_id"] = "proj-1"
				nextP.Values["zone"] = "eu-1"
				if !exists {
					delete(nextP.Values, "iops")
				}
				ref.Providers["cloud-b"] = nextP

			case 2: // SetStorageBackend on block-a
				bn := backendsA[rng.IntN(len(backendsA))]
				fs := fsVals[rng.IntN(len(fsVals))]
				makeDef := rng.IntN(2) == 0
				curP, exists := ref.Providers["block-a"]
				err := d.SetStorageBackend("block-a", bn, map[string]string{"fs": fs}, specA, makeDef)
				if !exists {
					if err == nil {
						t.Fatalf("seed %d step %d SetStorageBackend on missing provider succeeded", seed, step)
					}
				} else {
					if err != nil {
						t.Fatalf("seed %d step %d SetStorageBackend(block-a, %s): %v", seed, step, bn, err)
					}
					nextP := curP.Clone()
					trimmed := map[string]string{}
					if fs != "ext4" {
						trimmed["fs"] = fs
					}
					switch {
					case len(curP.Backends) == 0 && bn == "block-a":
						if fs != "ext4" {
							nextP.Values["fs"] = fs
						} else {
							delete(nextP.Values, "fs")
						}
					case len(curP.Backends) == 0 && bn != "block-a":
						orig := map[string]string{}
						if v := nextP.Values["fs"]; v != "" && v != "ext4" {
							orig["fs"] = v
						}
						delete(nextP.Values, "fs")
						nextP.Backends = map[string]map[string]string{
							"block-a": orig,
							bn:        trimmed,
						}
					default:
						nextP.Backends[bn] = trimmed
					}
					ref.Providers["block-a"] = nextP
					if makeDef {
						ref.Default = bn
					}
				}

			case 3: // SetStorageDefault
				candidates := append([]string{"local", "unknown-b"}, append(backendsA, backendsB...)...)
				target := candidates[rng.IntN(len(candidates))]
				_, valid := ref.BackendProvider(target)
				err := d.SetStorageDefault(target)
				if valid {
					if err != nil {
						t.Fatalf("seed %d step %d SetStorageDefault(%s): %v", seed, step, target, err)
					}
					if target == "local" {
						ref.Default = ""
					} else {
						ref.Default = target
					}
				} else if err == nil {
					t.Fatalf("seed %d step %d SetStorageDefault(%s) succeeded on unconfigured backend", seed, step, target)
				}

			case 4: // RemoveStorageBackend on block-a
				bn := backendsA[rng.IntN(len(backendsA))]
				curP, exists := ref.Providers["block-a"]
				_, hasB := curP.Backends[bn]
				canRemove := exists && len(curP.Backends) > 1 && hasB && ref.EffectiveDefault() != bn
				err := d.RemoveStorageBackend("block-a", bn)
				if canRemove {
					if err != nil {
						t.Fatalf("seed %d step %d RemoveStorageBackend(block-a, %s): %v", seed, step, bn, err)
					}
					nextP := curP.Clone()
					delete(nextP.Backends, bn)
					ref.Providers["block-a"] = nextP
				} else if err == nil {
					t.Fatalf("seed %d step %d RemoveStorageBackend(block-a, %s) succeeded when disallowed", seed, step, bn)
				}

			case 5: // RemoveStorageProvider
				prov := "block-a"
				if rng.IntN(2) == 1 {
					prov = "cloud-b"
				}
				_, exists := ref.Providers[prov]
				defOwner, _ := ref.BackendProvider(ref.EffectiveDefault())
				canRemove := exists && defOwner != prov
				err := d.RemoveStorageProvider(prov)
				if canRemove {
					if err != nil {
						t.Fatalf("seed %d step %d RemoveStorageProvider(%s): %v", seed, step, prov, err)
					}
					delete(ref.Providers, prov)
					if len(ref.Providers) == 0 {
						ref.Providers = nil
					}
				} else if err == nil {
					t.Fatalf("seed %d step %d RemoveStorageProvider(%s) succeeded when disallowed", seed, step, prov)
				}
			}

			reopened, err := clusterdir.Open(dirPath)
			if err != nil {
				t.Fatalf("seed %d step %d Open: %v", seed, step, err)
			}
			if !reopened.Cluster.Equal(d.Cluster) {
				t.Fatalf("seed %d step %d reopened != in-memory:\n got: %+v\nwant: %+v", seed, step, reopened.Cluster.Storage, d.Cluster.Storage)
			}
			if !reopened.Cluster.Storage.Equal(ref) {
				t.Fatalf("seed %d step %d storage != reference model:\n got: %+v\nwant: %+v", seed, step, reopened.Cluster.Storage, ref)
			}
			if err := clusterdir.ValidateStorage(reopened.Cluster.Storage, specs); err != nil {
				t.Fatalf("seed %d step %d ValidateStorage failed: %v", seed, step, err)
			}
			raw, err := os.ReadFile(filepath.Join(dirPath, clusterdir.FileName))
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(raw), "# keep-header-comment") {
				t.Fatalf("seed %d step %d comment lost:\n%s", seed, step, raw)
			}
		}
	}
}

func TestStorageASTMutatorWriteFailurePreservesClusterYAML(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory write permissions")
	}
	specA := syntheticSingleSecretSpec("block-a")
	dirPath := filepath.Join(t.TempDir(), "readonly")
	d, err := clusterdir.Init(dirPath, clusterdir.Cluster{
		Ref:    "acme/prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		Storage: clusterdir.Storage{
			Providers: map[string]clusterdir.StorageProviderConfig{
				"block-a": {
					Values: map[string]string{"token": "${secrets.T}"},
					Backends: map[string]map[string]string{
						"b1": {"fs": "xfs"},
						"b2": {},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	clusterFile := filepath.Join(dirPath, clusterdir.FileName)
	beforeBytes, err := os.ReadFile(clusterFile)
	if err != nil {
		t.Fatal(err)
	}
	beforeCluster := d.Cluster
	beforeStorage := d.Cluster.Storage.Clone()

	if err := os.Chmod(dirPath, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dirPath, 0o700) })

	mutators := []struct {
		name string
		fn   func() error
	}{
		{"SetStorageProvider", func() error {
			return d.SetStorageProvider("block-a", clusterdir.StorageProviderEdit{
				Credentials: map[string]string{"token": "${secrets.T2}"},
			}, specA, "")
		}},
		{"SetStorageBackend", func() error {
			return d.SetStorageBackend("block-a", "b3", map[string]string{"fs": "xfs"}, specA, false)
		}},
		{"SetStorageDefault", func() error {
			return d.SetStorageDefault("b1")
		}},
		{"RemoveStorageBackend", func() error {
			return d.RemoveStorageBackend("block-a", "b2")
		}},
		{"RemoveStorageProvider", func() error {
			return d.RemoveStorageProvider("block-a")
		}},
	}
	for _, m := range mutators {
		if err := m.fn(); err == nil {
			t.Errorf("%s succeeded on read-only directory, want error", m.name)
		}
		afterBytes, err := os.ReadFile(clusterFile)
		if err != nil {
			t.Fatalf("%s: read cluster.yaml: %v", m.name, err)
		}
		if !bytes.Equal(beforeBytes, afterBytes) {
			t.Fatalf("%s mutated cluster.yaml on write failure", m.name)
		}
		if !d.Cluster.Storage.Equal(beforeStorage) || !maps.Equal(d.Cluster.Nodes, beforeCluster.Nodes) {
			t.Fatalf("%s mutated in-memory d.Cluster on write failure", m.name)
		}
		entries, err := os.ReadDir(dirPath)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != clusterdir.FileName {
			t.Fatalf("%s left stray files in directory: %v", m.name, entries)
		}
	}
}
