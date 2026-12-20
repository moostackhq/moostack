package cli

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"go/parser"
	"go/token"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

func findStorageState(storage []model.StorageProviderState, name string) (model.StorageProviderState, bool) {
	for _, s := range storage {
		if s.Name == name {
			return s, true
		}
	}
	return model.StorageProviderState{}, false
}

func findStorageBackendState(p model.StorageProviderState, backend string) (model.StorageBackendState, bool) {
	for _, b := range p.Backends {
		if b.Name == backend {
			return b, true
		}
	}
	return model.StorageBackendState{}, false
}

func runStorageCmd(t *testing.T, c *fakeCluster, home string, stdin io.Reader, term terminal.Terminal, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Dir = home
	env.Stdin = stdin
	env.Stderr = &errOut
	if term != nil {
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			if closer, ok := term.(io.Closer); ok {
				return term, closer
			}
			return term, io.NopCloser(nil)
		}
	}
	err = New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod"}, args...))
	return out.String(), errOut.String(), err
}

func enableHetznerStorage(t *testing.T, c *fakeCluster, home, key, token string) {
	t.Helper()
	dir := prodDir(t, home).Path
	storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
	if _, err := os.Stat(storePath); os.IsNotExist(err) {
		if err := os.MkdirAll(filepath.Dir(storePath), 0o700); err != nil {
			t.Fatal(err)
		}
		sel, err := secretstore.SelectKey(secretstore.KeyOptions{KeyFile: key})
		if err != nil {
			t.Fatal(err)
		}
		st, err := secretstore.Init(storePath, sel.Recipient)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Put("HCLOUD_TOKEN", secretstore.Secret{Value: token}); err != nil {
			t.Fatal(err)
		}
		if err := st.Save(); err != nil {
			t.Fatal(err)
		}
	} else {
		st, err := secretstore.Unlock(storePath, secretstore.KeyOptions{KeyFile: key})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Put("HCLOUD_TOKEN", secretstore.Secret{Value: token}); err != nil {
			t.Fatal(err)
		}
		if err := st.Save(); err != nil {
			t.Fatal(err)
		}
	}
	d := prodDir(t, home)
	spec := testCLIStorageProviders()[1]
	if err := d.SetStorageProvider("hetzner", clusterdir.StorageProviderEdit{
		Credentials:    map[string]string{"token": "${secrets.HCLOUD_TOKEN}"},
		BackendOptions: map[string]string{"fs": "ext4"},
	}, spec, ""); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "configure hetzner storage")
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("declarative hetzner storage apply: %v\n%s", err, stderr)
	}
}

func testStorageCAFile(t *testing.T) (path, pemText string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-hcloud-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	p := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(p, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return p, string(pemBytes)
}

func syntheticMultiSecretProviderSpec() model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      "cloudblk",
		Versioned: false,
		ProviderOptions: []model.StorageOptionSpec{
			{Name: "region", Kind: model.StorageOptionString, Required: true, Description: "Cloud region"},
			{Name: "endpoint", Kind: model.StorageOptionURL, Description: "Custom https:// API endpoint"},
			{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint", Description: "PEM CA certificate(s)"},
		},
		BackendOptions: []model.StorageOptionSpec{
			{Name: "tier", Kind: model.StorageOptionEnum, Default: "std", Allowed: []string{"std", "fast"}, Description: "Performance tier"},
			{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}, Description: "Filesystem type"},
		},
		Credentials: []model.StorageCredentialSpec{
			{Name: "access_key", DefaultSecretKey: "CLOUDBLK_ACCESS_KEY", Required: true, Prompt: "CloudBlk access key"},
			{Name: "secret_key", DefaultSecretKey: "CLOUDBLK_SECRET_KEY", Required: true, Prompt: "CloudBlk secret key"},
		},
		Volume: model.VolumeCapabilities{
			Movable: true,
			Resize:  model.ResizeOffline,
			Bounds: model.VolumeSizeBounds{
				DefaultSize: "10G",
				MinUnits:    10,
				MaxUnits:    10000,
				UnitRule:    model.SizeUnitGB,
			},
			OptionOverrides: []model.VolumeOptionOverride{
				{
					Option: "tier",
					Value:  "fast",
					Bounds: model.VolumeSizeBounds{
						DefaultSize: "40G",
						MinUnits:    40,
						MaxUnits:    40000,
						UnitRule:    model.SizeUnitGB,
					},
				},
			},
		},
	}
}

func TestClusterStorageStaticGuards(t *testing.T) {
	t.Parallel()
	root := New(Env{})
	var clusterCmd *cli.Command
	var storageCmd *cli.Command
	for _, c := range root.Commands {
		if c.Name == "cluster" {
			clusterCmd = c
			for _, sub := range c.Commands {
				if sub.Name == "storage" {
					storageCmd = sub
				}
				if sub.Name == "domain" {
					t.Errorf("retired command 'cluster domain' must not be registered")
				}
			}
		}
	}
	if clusterCmd == nil || storageCmd == nil {
		t.Fatal("cluster storage command not found")
	}
	subNames := map[string]bool{}
	for _, sub := range storageCmd.Commands {
		subNames[sub.Name] = true
	}
	for _, want := range []string{"list", "providers"} {
		if !subNames[want] {
			t.Errorf("cluster storage missing read-only subcommand %q", want)
		}
	}
	for _, retired := range []string{"set", "default", "remove"} {
		if subNames[retired] {
			t.Errorf("retired subcommand 'cluster storage %s' must not be registered", retired)
		}
	}

	src, err := os.ReadFile("storage.go")
	if err != nil {
		t.Fatal(err)
	}
	lower := strings.ToLower(string(src))
	for _, forbidden := range []string{"k3s", "kubectl", "kubernetes"} {
		if strings.Contains(lower, forbidden) {
			t.Errorf("internal/cli/storage.go mentions forbidden engine term %q", forbidden)
		}
	}
}

func TestCLIPackageIsProviderAndCSIProductFree(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"hetzner", "hcloud", "digitalocean", "linode", "vultr", "scaleway",
		"csi", "storageclass", "persistentvolume", "volumeattachment", "statefulset", "daemonset", "local-path",
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if name != "wire.go" {
			f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parse %s: %v", name, err)
			}
			for _, imp := range f.Imports {
				p := strings.Trim(imp.Path.Value, `"`)
				if strings.HasPrefix(p, "github.com/moostackhq/moostack/internal/orchestrator/") {
					t.Errorf("%s imports backend package %q outside wire.go", name, p)
				}
			}
		}
		lower := strings.ToLower(string(src))
		for _, word := range forbidden {
			if strings.Contains(lower, word) {
				t.Errorf("%s mentions forbidden term %q", name, word)
			}
		}
	}
}

func TestClusterStorageReadOnlyListAndProvidersAndRetiredSubcommands(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)

	stdout, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage")
	if err != nil {
		t.Fatalf("cluster storage: %v\n%s", err, stderr)
	}
	if strings.TrimSpace(stdout) != "local (default)" {
		t.Errorf("cluster storage = %q, want %q", stdout, "local (default)")
	}

	provOut, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "providers")
	if err != nil {
		t.Fatalf("cluster storage providers: %v\n%s", err, stderr)
	}
	if !strings.Contains(provOut, "hetzner") {
		t.Errorf("cluster storage providers missing hetzner:\n%s", provOut)
	}

	enableHetznerStorage(t, c, home, key, "hc_tok_list_1")
	listOut, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "list")
	if err != nil {
		t.Fatalf("cluster storage list: %v\n%s", err, stderr)
	}
	if !strings.Contains(listOut, "local (default)") || !strings.Contains(listOut, "hetzner") {
		t.Errorf("cluster storage list = %q, want local and hetzner", listOut)
	}

	for _, retired := range [][]string{
		{"cluster", "domain", "example.com"},
		{"cluster", "storage", "set", "hetzner"},
		{"cluster", "storage", "default", "hetzner"},
		{"cluster", "storage", "remove", "hetzner"},
	} {
		if _, _, err := runStorageCmd(t, c, home, nil, nil, retired...); err == nil {
			t.Errorf("retired command %v succeeded, want error", retired)
		}
	}
}

func TestDeclarativeStorageSecretRotationAndMultiBackendApply(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := prodDir(t, home).Path

	multiSpec := syntheticMultiSecretProviderSpec()
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), multiSpec),
	}

	storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
	if err := os.MkdirAll(filepath.Dir(storePath), 0o700); err != nil {
		t.Fatal(err)
	}
	sel, err := secretstore.SelectKey(secretstore.KeyOptions{KeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	st, err := secretstore.Init(storePath, sel.Recipient)
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Put("CLOUDBLK_ACCESS_KEY", secretstore.Secret{Value: "ak_1"})
	_ = st.Put("CLOUDBLK_SECRET_KEY", secretstore.Secret{Value: "sk_1"})
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}

	d := prodDir(t, home)
	if err := d.SetStorageProvider("cloudblk", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{
			"access_key": "${secrets.CLOUDBLK_ACCESS_KEY}",
			"secret_key": "${secrets.CLOUDBLK_SECRET_KEY}",
		},
		ProviderOptions: map[string]string{"region": "eu-1"},
	}, multiSpec, ""); err != nil {
		t.Fatal(err)
	}
	if err := d.SetStorageBackend("cloudblk", "blk-fast", map[string]string{"tier": "fast", "fs": "xfs"}, multiSpec, true); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "enable cloudblk")

	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("declarative cloudblk apply: %v\n%s", err, stderr)
	}
	live, err := c.orch.ClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ps, ok := findStorageState(live.Storage, "cloudblk")
	if !ok {
		t.Fatalf("cloudblk not active after apply: %+v", live.Storage)
	}
	if _, ok := findStorageBackendState(ps, "blk-fast"); !ok {
		t.Fatalf("blk-fast backend missing after apply: %+v", ps.Backends)
	}

	listOut, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "list")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(listOut, "blk-fast (default)") || !strings.Contains(listOut, "provider=cloudblk") {
		t.Errorf("cluster storage list missing multi-backend entry:\n%s", listOut)
	}

	// Rotate secret and verify cluster apply pushes the update.
	unlocked, err := secretstore.Unlock(storePath, secretstore.KeyOptions{KeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	_ = unlocked.Put("CLOUDBLK_SECRET_KEY", secretstore.Secret{Value: "sk_2_rotated"})
	if err := unlocked.Save(); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "rotate cloudblk secret")
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("secret rotation apply: %v\n%s", err, stderr)
	}
}
