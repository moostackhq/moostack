package cli

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"go/parser"
	"go/token"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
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

func TestClusterStorageStaticGuards(t *testing.T) {
	t.Parallel()
	root := New(Env{})
	var storageCmd *cli.Command
	for _, c := range root.Commands {
		if c.Name == "cluster" {
			for _, sub := range c.Commands {
				if sub.Name == "storage" {
					storageCmd = sub
				}
			}
		}
	}
	if storageCmd == nil {
		t.Fatal("cluster storage command not found")
	}
	var walk func(cmd *cli.Command)
	walk = func(cmd *cli.Command) {
		for _, f := range cmd.Flags {
			for _, name := range f.Names() {
				if name == "token" || name == "access-key" || name == "secret-key" {
					t.Errorf("command %q exposes forbidden raw credential flag --%s", cmd.Name, name)
				}
			}
		}
		for _, sub := range cmd.Commands {
			walk(sub)
		}
	}
	walk(storageCmd)
	walk(storageSetDispatchCommand(Env{}, nil))

	// Also verify dynamic generation for synthetic multi-secret provider exposes no raw credential flags.
	walk(storageSetDispatchCommand(Env{
		Orchestrator: func(orchestrator.Host) orchestrator.Orchestrator {
			return &fakeOrchestrator{Fake: &orchestratortest.Fake{
				Supported: &orchestrator.Capabilities{
					StorageProviders: append(testCLIStorageProviders(), syntheticMultiSecretProviderSpec()),
				},
			}}
		},
	}, nil))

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

func TestClusterStorageSetDefaultRemoveAndSecretStoreLifecycle(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")
	storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")

	remoteDir := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remoteDir)
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "remote", remoteDir); err != nil {
		t.Fatalf("cluster remote: %v\n%s", err, stderr)
	}

	clusterPath := filepath.Join(dir, clusterdir.FileName)
	origYAML, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterPath, append([]byte("# keep-my-storage-comment\n"), origYAML...), 0o644); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "add comment")
	git(t, dir, "push", "--quiet", "origin", "HEAD")

	stdout, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage")
	if err != nil {
		t.Fatalf("cluster storage: %v\n%s", err, stderr)
	}
	if strings.TrimSpace(stdout) != "local (default)" {
		t.Errorf("cluster storage = %q, want %q", stdout, "local (default)")
	}

	const tok1 = "hc_top_secret_alpha_123456"
	_, _, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token", tok1, "-y")
	if err == nil {
		t.Fatal("--token flag was accepted, must be refused")
	}

	headBefore := headOf(t, home)
	var termOut bytes.Buffer
	declineTerm := &probeTerminal{
		out:          &termOut,
		readPassword: func() ([]byte, error) { return []byte(tok1), nil },
		readLine:     func() (string, error) { return "n", nil },
	}
	stdout, stderr, err = runStorageCmd(t, c, home, nil, declineTerm, "--key", key, "cluster", "storage", "set", "hetzner", "--default")
	if err == nil {
		t.Fatalf("declined set hetzner succeeded\nstdout: %s\nstderr: %s", stdout, stderr)
	}
	for _, s := range []string{stdout, stderr, termOut.String(), err.Error()} {
		if strings.Contains(s, tok1) {
			t.Errorf("raw token leaked in output/error: %q", s)
		}
	}
	for _, want := range []string{
		"Storage:",
		"+ hetzner: enabled (fs=ext4)",
		"~ default: local -> hetzner",
		"Secret store: secrets/cluster.enc.yaml (HCLOUD_TOKEN, will create store)",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("plan missing %q:\n%s", want, stderr)
		}
	}
	if _, statErr := os.Stat(storePath); !os.IsNotExist(statErr) {
		t.Errorf("declined set hetzner created %s", storePath)
	}
	if headOf(t, home) != headBefore || len(c.orch.made("ReconcileStorage")) != 0 {
		t.Errorf("declined set hetzner mutated state: head=%s calls=%v", headOf(t, home), c.orch.calls)
	}

	caFile, caPEM := testStorageCAFile(t)
	termOut.Reset()
	acceptTerm := &probeTerminal{
		out:          &termOut,
		readPassword: func() ([]byte, error) { return []byte(tok1), nil },
		readLine:     func() (string, error) { return "y", nil },
	}
	stdout, stderr, err = runStorageCmd(t, c, home, nil, acceptTerm, "--key", key, "cluster", "storage", "set", "hetzner",
		"--fs", "xfs", "--default", "--endpoint", "https://10.0.2.2:8443/v1", "--ca", caFile)
	if err != nil {
		t.Fatalf("set hetzner accept: %v\nstderr:\n%s", err, stderr)
	}
	for _, s := range []string{stdout, stderr, termOut.String()} {
		if strings.Contains(s, tok1) {
			t.Errorf("raw token leaked in output: %q", s)
		}
	}
	if _, err := os.Stat(storePath); err != nil {
		t.Fatalf("secrets/cluster.enc.yaml not created: %v", err)
	}
	store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{KeyFile: key})
	if err != nil {
		t.Fatalf("Unlock cluster.enc.yaml: %v", err)
	}
	sec, err := store.Get("HCLOUD_TOKEN")
	if err != nil || sec.Value != tok1 {
		t.Fatalf("stored HCLOUD_TOKEN = %q (err=%v), want %q", sec.Value, err, tok1)
	}
	liveAfterSet, err := c.orch.ClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	hsAfterSet, ok := findStorageState(liveAfterSet.Storage, "hetzner")
	hbAfterSet, _ := findStorageBackendState(hsAfterSet, "hetzner")
	if !ok || hbAfterSet.Options["fs"] != "xfs" || hsAfterSet.Options["endpoint"] != "https://10.0.2.2:8443/v1" || hsAfterSet.Options["ca"] != caPEM {
		t.Errorf("live hetzner state = %+v, want fs=xfs endpoint=https://10.0.2.2:8443/v1 ca=...", hsAfterSet)
	}
	afterYAML, _ := os.ReadFile(clusterPath)
	if !strings.Contains(string(afterYAML), "# keep-my-storage-comment") {
		t.Errorf("cluster.yaml lost operator comment:\n%s", afterYAML)
	}
	if strings.Contains(string(afterYAML), tok1) {
		t.Errorf("cluster.yaml contains raw token:\n%s", afterYAML)
	}
	if status := git(t, dir, "status", "--porcelain"); status != "" {
		t.Errorf("working tree dirty after set hetzner: %s", status)
	}
	headAfter := headOf(t, home)
	if remoteHead := git(t, remoteDir, "rev-parse", "main"); remoteHead != headAfter {
		t.Errorf("remote main = %s, want %s", remoteHead, headAfter)
	}
	if gotGen := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); gotGen != headAfter {
		t.Errorf("Generation = %q, want %q", gotGen, headAfter)
	}

	stdout, _, err = runStorageCmd(t, c, home, nil, nil, "cluster", "storage")
	if err != nil {
		t.Fatalf("cluster storage after set: %v", err)
	}
	if !strings.Contains(stdout, "hetzner (default)") || !strings.Contains(stdout, "fs=xfs") || !strings.Contains(stdout, "${secrets.HCLOUD_TOKEN}") || !strings.Contains(stdout, "endpoint=https://10.0.2.2:8443/v1") || !strings.Contains(stdout, "ca=configured") {
		t.Errorf("cluster storage output:\n%s", stdout)
	}
	statusOut, _, err := runStorageCmd(t, c, home, nil, nil, "--key", filepath.Join(t.TempDir(), "nonexistent.key"), "cluster", "status")
	if err != nil {
		t.Fatalf("cluster status: %v", err)
	}
	if !strings.Contains(statusOut, "hetzner (default)") {
		t.Errorf("cluster status did not show hetzner (default):\n%s", statusOut)
	}

	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "set", "hetzner", "--fs", "ext4", "-y")
	if err != nil {
		t.Fatalf("set hetzner update fs: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "~ hetzner: fs xfs -> ext4") {
		t.Errorf("plan missing fs diff:\n%s", stderr)
	}
	store, _ = secretstore.Unlock(storePath, secretstore.KeyOptions{KeyFile: key})
	if sec, err := store.Get("HCLOUD_TOKEN"); err != nil || sec.Value != tok1 {
		t.Errorf("updating --fs overwrote existing token: got %q (err=%v)", sec.Value, err)
	}

	const tok2 = "abc"
	stdout, stderr, err = runStorageCmd(t, c, home, strings.NewReader(tok2+"\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y")
	if err != nil {
		t.Fatalf("set hetzner --token-stdin: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "~ hetzner: token updated") {
		t.Errorf("plan missing token updated:\n%s", stderr)
	}
	if strings.Contains(stdout, tok2) || strings.Contains(stderr, tok2) {
		t.Errorf("raw token leaked on --token-stdin")
	}

	if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "remove", "hetzner", "-y"); err == nil || !strings.Contains(err.Error(), "default") {
		t.Fatalf("remove while default = %v, want default error", err)
	}

	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "default", "local", "-y")
	if err != nil {
		t.Fatalf("cluster storage default local: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "~ default: hetzner -> local") {
		t.Errorf("default plan missing transition:\n%s", stderr)
	}

	c.orch.StorageInUse = map[string][]string{"hetzner": {"acme/prod/web/uploads"}}
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "remove", "hetzner", "-y"); err == nil || !strings.Contains(err.Error(), "acme/prod/web/uploads") {
		t.Fatalf("remove while PVC in use = %v, want acme/prod/web/uploads error", err)
	}

	c.orch.StorageInUse = nil
	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "remove", "hetzner", "-y")
	if err != nil {
		t.Fatalf("cluster storage remove hetzner: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "mooctl -c prod secret unset cluster HCLOUD_TOKEN") {
		t.Errorf("remove stdout missing secret unset hint:\n%s", stdout)
	}
	store, err = secretstore.Unlock(storePath, secretstore.KeyOptions{KeyFile: key})
	if err != nil {
		t.Fatalf("secret store unreadable after remove: %v", err)
	}
	if sec, err := store.Get("HCLOUD_TOKEN"); err != nil || sec.Value != tok2 {
		t.Errorf("HCLOUD_TOKEN was removed instead of left intact: %q (err=%v)", sec.Value, err)
	}
	afterRmYAML, _ := os.ReadFile(clusterPath)
	if !strings.Contains(string(afterRmYAML), "# keep-my-storage-comment") {
		t.Errorf("cluster.yaml lost comment on remove:\n%s", afterRmYAML)
	}
}

func TestClusterStorageCapabilitiesDriftAndApplySecretRotation(t *testing.T) {
	t.Parallel()

	t.Run("refuses unsupported backend via Capabilities", func(t *testing.T) {
		c, home := prodWithANode(t)
		key := sshKey(t, home)
		c.orch.Supported = &orchestrator.Capabilities{
			MetricsServer:    true,
			StorageProviders: testCLIStorageProviders()[:1],
		}
		_, _, err := runStorageCmd(t, c, home, strings.NewReader("tok\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y")
		if err == nil || !strings.Contains(err.Error(), "isn't supported") {
			t.Fatalf("set hetzner with local-only capabilities = %v, want unsupported error", err)
		}

		dir := filepath.Join(home, "clusters", "default", "prod")
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		testSetHetznerStorage(t, d, "", false)
		_, _, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "--dry-run")
		if err == nil || !strings.Contains(err.Error(), "isn't supported") {
			t.Fatalf("cluster apply with local-only capabilities = %v, want unsupported error", err)
		}
	})

	t.Run("mutating shortcuts refuse upfront on unapplied cluster.yaml drift", func(t *testing.T) {
		c, home := prodWithANode(t)
		key := sshKey(t, home)
		dir := filepath.Join(home, "clusters", "default", "prod")
		p := filepath.Join(dir, clusterdir.FileName)
		raw, _ := os.ReadFile(p)
		if err := os.WriteFile(p, append(raw, []byte("features:\n  metrics_server: true\n")...), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := runStorageCmd(t, c, home, strings.NewReader("tok\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
			t.Fatalf("set hetzner with uncommitted drift = %v, want cluster apply hint", err)
		}
		commitClusterDir(t, home, "enable metrics without applying")
		if _, _, err := runStorageCmd(t, c, home, strings.NewReader("tok\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err == nil || !strings.Contains(err.Error(), "drift") {
			t.Fatalf("set hetzner with live drift = %v, want drift refusal", err)
		}
	})

	t.Run("cluster apply lazy unlock, token rotation detection, and lock-time store re-verification", func(t *testing.T) {
		c, home := prodWithANode(t)
		key := sshKey(t, home)
		dir := filepath.Join(home, "clusters", "default", "prod")
		storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")

		stdout, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", filepath.Join(t.TempDir(), "missing.key"), "cluster", "apply", "-y")
		if err != nil {
			t.Fatalf("cluster apply without secrets failed: %v\nstderr:\n%s", err, stderr)
		}
		if !strings.Contains(stdout, "up to date") {
			t.Errorf("stdout = %q, want up to date", stdout)
		}

		const tok1 = "hc_rotate_old_token_aaaa"
		const tok2 = "hc_rotate_new_token_bbbb"
		if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader(tok1+"\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
			t.Fatalf("initial set hetzner: %v\n%s", err, stderr)
		}

		store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{KeyFile: key})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put("HCLOUD_TOKEN", secretstore.Secret{Value: tok2}); err != nil {
			t.Fatal(err)
		}
		if err := store.Save(); err != nil {
			t.Fatal(err)
		}
		commitClusterDir(t, home, "rotate HCLOUD_TOKEN")

		_, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "--dry-run")
		if err != nil {
			t.Fatalf("cluster apply --dry-run after rotation: %v\n%s", err, stderr)
		}
		if !strings.Contains(stderr, "~ hetzner: token updated") {
			t.Errorf("dry-run plan missing token updated:\n%s", stderr)
		}
		if strings.Contains(stderr, tok1) || strings.Contains(stderr, tok2) {
			t.Errorf("dry-run plan leaked raw token:\n%s", stderr)
		}

		remoteDir := filepath.Join(t.TempDir(), "prod.git")
		git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remoteDir)
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "remote", remoteDir); err != nil {
			t.Fatalf("cluster remote: %v\n%s", err, stderr)
		}
		c.orch.calls = nil
		var asked bytes.Buffer
		racingTerm := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				elsewhere := filepath.Join(t.TempDir(), "elsewhere")
				git(t, home, "clone", "--quiet", remoteDir, elsewhere)
				remoteStorePath := filepath.Join(elsewhere, "secrets", "cluster.enc.yaml")
				st, uerr := secretstore.Unlock(remoteStorePath, secretstore.KeyOptions{KeyFile: key})
				if uerr != nil {
					return "", uerr
				}
				if perr := st.Put("HCLOUD_TOKEN", secretstore.Secret{Value: "abc"}); perr != nil {
					return "", perr
				}
				if serr := st.Save(); serr != nil {
					return "", serr
				}
				git(t, elsewhere, "add", "secrets/cluster.enc.yaml")
				git(t, elsewhere, "commit", "--quiet", "-m", "remote rotate")
				git(t, elsewhere, "push", "--quiet", "origin", "HEAD")
				return "y", nil
			},
		}
		_, _, err = runStorageCmd(t, c, home, nil, racingTerm, "--key", key, "cluster", "apply")
		if err == nil || !strings.Contains(err.Error(), "secrets changed") {
			t.Fatalf("expected lock-time secrets changed refusal, got: %v", err)
		}
		if len(c.orch.made("ReconcileStorage")) != 0 {
			t.Errorf("ReconcileStorage called despite lock-time secret mutation: %v", c.orch.calls)
		}

		stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y")
		if err != nil {
			t.Fatalf("cluster apply -y after rotation: %v\n%s", err, stderr)
		}
		if !strings.Contains(stdout, "Applied cluster prod") {
			t.Errorf("stdout = %q, want Applied cluster prod", stdout)
		}
		live, err := c.orch.ClusterState(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		hs, ok := findStorageState(live.Storage, "hetzner")
		wantHash := model.StorageSecretHash(map[string]string{"token": "abc"})
		if !ok || hs.SecretHash != wantHash {
			t.Errorf("live hetzner SecretHash = %q (ok=%t), want %q", hs.SecretHash, ok, wantHash)
		}

		p := filepath.Join(dir, clusterdir.FileName)
		rawCluster, _ := os.ReadFile(p)
		if err := os.WriteFile(p, append(rawCluster, []byte("features:\n  metrics_server: true\n")...), 0o644); err != nil {
			t.Fatal(err)
		}
		unrelatedRace := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				elsewhere := filepath.Join(t.TempDir(), "elsewhere2")
				git(t, home, "clone", "--quiet", remoteDir, elsewhere)
				remoteStorePath := filepath.Join(elsewhere, "secrets", "cluster.enc.yaml")
				st, uerr := secretstore.Unlock(remoteStorePath, secretstore.KeyOptions{KeyFile: key})
				if uerr != nil {
					return "", uerr
				}
				if perr := st.Put("HCLOUD_TOKEN", secretstore.Secret{Value: "hc_unrelated_race_token"}); perr != nil {
					return "", perr
				}
				if serr := st.Save(); serr != nil {
					return "", serr
				}
				git(t, elsewhere, "add", "secrets/cluster.enc.yaml")
				git(t, elsewhere, "commit", "--quiet", "-m", "unrelated remote rotate")
				git(t, elsewhere, "push", "--quiet", "origin", "HEAD")
				return "y", nil
			},
		}
		_, _, err = runStorageCmd(t, c, home, nil, unrelatedRace, "--key", key, "cluster", "apply")
		if err == nil || !strings.Contains(err.Error(), "secrets changed") {
			t.Fatalf("unrelated cluster apply did not detect lock-time secret mutation: %v", err)
		}
	})
}

func TestClusterStorageDeadWorkerRepairDriftAndPartitions(t *testing.T) {
	t.Parallel()

	t.Run("storage shortcuts repair unready backend while sibling shortcuts refuse storage drift", func(t *testing.T) {
		c, home := prodWithANode(t)
		key := sshKey(t, home)
		if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("tok1\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--default", "--token-stdin", "-y"); err != nil {
			t.Fatalf("enable hetzner: %v\n%s", err, stderr)
		}
		c.orch.SetStorageState(testHetznerState("ext4", model.StorageSecretHash(map[string]string{"token": "tok1"}), "", false))

		if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "node-add", "-y", "root@h2"); err == nil || !strings.Contains(err.Error(), "storage drift") {
			t.Fatalf("node-add with unready storage = %v, want storage drift refusal", err)
		}

		statusOut, _, err := runStorageCmd(t, c, home, nil, nil, "--key", filepath.Join(t.TempDir(), "missing.key"), "cluster", "status")
		if err != nil {
			t.Fatalf("cluster status: %v", err)
		}
		if !strings.Contains(statusOut, "storage backend hetzner is not ready") {
			t.Errorf("cluster status missing not-ready drift:\n%s", statusOut)
		}

		if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("tok2\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
			t.Fatalf("repair hetzner via set: %v\n%s", err, stderr)
		}

		hcVer := defaults.Load().Storage["k3s"]["hetzner"]
		c.orch.SetStorageState(testHetznerState("xfs", "", hcVer, true))
		if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "default", "local", "-y"); err == nil || !strings.Contains(err.Error(), "storage drift") {
			t.Fatalf("default local with storage config drift = %v, want storage drift refusal", err)
		}

		c.orch.SetStorageState(testHetznerState("ext4", "", hcVer, false))
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "default", "local", "-y"); err != nil {
			t.Fatalf("default local on unready hetzner: %v\n%s", err, stderr)
		}
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "remove", "hetzner", "-y"); err != nil {
			t.Fatalf("remove unready hetzner: %v\n%s", err, stderr)
		}
	})

	t.Run("unreachable dead worker removal succeeds when storage is unready", func(t *testing.T) {
		c, home := prodWithANode(t)
		key := sshKey(t, home)
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "node-add", "-y", "root@h2"); err != nil {
			t.Fatalf("node-add h2: %v\n%s", err, stderr)
		}
		if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("tok1\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
			t.Fatalf("enable hetzner: %v\n%s", err, stderr)
		}

		c.hosts["root@h2"].unreachable = true
		hcVer := defaults.Load().Storage["k3s"]["hetzner"]
		tok1Hash := model.StorageSecretHash(map[string]string{"token": "tok1"})
		c.orch.SetStorageState(testHetznerState("ext4", tok1Hash, hcVer, false))

		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "node-remove", "--unreachable", "-y", "node2"); err != nil {
			t.Fatalf("node-remove --unreachable with unready storage: %v\n%s", err, stderr)
		}

		c.orch.SetStorageState(testHetznerState("ext4", tok1Hash, hcVer, true))
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "node-add", "-y", "root@h3"); err != nil {
			t.Fatalf("add node2 on h3: %v\n%s", err, stderr)
		}
		c.hosts["root@h3"].unreachable = true
		c.orch.SetStorageState(testHetznerState("ext4", tok1Hash, hcVer, false))
		dir := filepath.Join(home, "clusters", "default", "prod")
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveDeclaredNode("node2"); err != nil {
			t.Fatal(err)
		}
		c.orch.calls = nil
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "--unreachable", "-y"); err != nil {
			t.Fatalf("cluster apply --unreachable with dead worker + unready storage: %v\n%s", err, stderr)
		}
		rmIdx := slices.IndexFunc(c.orch.calls, func(s string) bool { return strings.HasPrefix(s, "RemoveNode") })
		stIdx := slices.IndexFunc(c.orch.calls, func(s string) bool { return strings.HasPrefix(s, "ReconcileStorage") })
		if rmIdx < 0 || stIdx < 0 || rmIdx > stIdx {
			t.Errorf("expected RemoveNode before ReconcileStorage under --unreachable, got calls: %v", c.orch.calls)
		}
	})

	t.Run("declarative cluster apply xfs enable, removal with PVC guard, and CLI refusal partitions", func(t *testing.T) {
		c, home := prodWithANode(t)
		key := sshKey(t, home)
		dir := filepath.Join(home, "clusters", "default", "prod")

		if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "set"); err == nil || !strings.Contains(err.Error(), "needs a storage provider") {
			t.Errorf("set 0 args = %v", err)
		}
		if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "set", "local"); err == nil || !strings.Contains(err.Error(), "always enabled") {
			t.Errorf("set local = %v", err)
		}
		if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "set", "s3"); err == nil || !strings.Contains(err.Error(), "isn't supported") {
			t.Errorf("set s3 = %v", err)
		}
		if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "remove", "local", "-y"); err == nil || !strings.Contains(err.Error(), "cannot be removed") {
			t.Errorf("remove local = %v", err)
		}
		if _, _, err := runStorageCmd(t, c, home, strings.NewReader("\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err == nil || !strings.Contains(err.Error(), "empty") {
			t.Errorf("empty --token-stdin = %v", err)
		}
		if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "set", "hetzner", "-y"); err == nil || !strings.Contains(err.Error(), "--token-stdin") {
			t.Errorf("non-TTY without --token-stdin = %v", err)
		}
		caFile, _ := testStorageCAFile(t)
		if _, _, err := runStorageCmd(t, c, home, strings.NewReader("tok\n"), nil, "--key", key, "cluster", "storage", "set", "hetzner", "--ca", caFile, "--token-stdin", "-y"); err == nil || !strings.Contains(err.Error(), "--endpoint") {
			t.Errorf("--ca without --endpoint = %v", err)
		}

		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		testSetHetznerStorage(t, d, "xfs", true)
		if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y"); err == nil || !strings.Contains(err.Error(), "secret init cluster") {
			t.Fatalf("declarative apply without secret store = %v, want secret init hint", err)
		}

		storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
		if err := os.MkdirAll(filepath.Dir(storePath), 0o755); err != nil {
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
		if err := st.Put("HCLOUD_TOKEN", secretstore.Secret{Value: "hc_decl_xfs_token"}); err != nil {
			t.Fatal(err)
		}
		if err := st.Save(); err != nil {
			t.Fatal(err)
		}
		git(t, dir, "add", "secrets/cluster.enc.yaml")
		git(t, dir, "commit", "--quiet", "-m", "add cluster secrets")
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("declarative apply hetzner xfs: %v\n%s", err, stderr)
		}
		live, _ := c.orch.ClusterState(t.Context())
		hs, ok := findStorageState(live.Storage, "hetzner")
		hb, _ := findStorageBackendState(hs, "hetzner")
		if !ok || hb.Options["fs"] != "xfs" || hs.SecretHash != model.StorageSecretHash(map[string]string{"token": "hc_decl_xfs_token"}) {
			t.Fatalf("declarative apply hetzner state = %+v", hs)
		}

		d, _ = clusterdir.Open(dir)
		if err := d.SetStorageDefault("local"); err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveStorageProvider("hetzner"); err != nil {
			t.Fatal(err)
		}
		c.orch.StorageInUse = map[string][]string{"hetzner": {"acme/prod/app/data"}}
		if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y"); err == nil || !strings.Contains(err.Error(), "acme/prod/app/data") {
			t.Fatalf("declarative remove with PVC in use = %v, want refusal", err)
		}
		c.orch.StorageInUse = nil
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("declarative remove hetzner: %v\n%s", err, stderr)
		}
	})
}

func TestClusterStorageGolden(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	var transcript bytes.Buffer
	record := func(args []string, stdin io.Reader) {
		t.Helper()
		transcript.WriteString("$ mooctl " + strings.Join(args, " ") + "\n")
		stdout, stderr, err := runStorageCmd(t, c, home, stdin, nil, args...)
		if stderr != "" {
			transcript.WriteString(stderr)
		}
		if stdout != "" {
			transcript.WriteString(stdout)
		}
		if err != nil {
			transcript.WriteString("error: " + err.Error() + "\n")
		}
	}

	record([]string{"cluster", "storage"}, nil)
	record([]string{"--key", key, "cluster", "storage", "set", "hetzner", "--fs", "xfs", "--default", "--token-stdin", "-y"}, strings.NewReader("hc_golden_tok_1\n"))
	record([]string{"cluster", "storage"}, nil)
	record([]string{"cluster", "storage", "remove", "hetzner", "-y"}, nil)
	record([]string{"cluster", "storage", "default", "local", "-y"}, nil)
	record([]string{"cluster", "storage", "remove", "hetzner", "-y"}, nil)

	norm := strings.ReplaceAll(transcript.String(), key, "<key>")
	golden(t, "cluster-storage.golden", norm)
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

func TestClusterStorageDynamicMultiSecretAndMultiBackend(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")
	storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")

	multiSpec := syntheticMultiSecretProviderSpec()
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), multiSpec),
	}

	// 1. cluster storage providers lists all non-built-in providers with options/defaults/credentials.
	stdout, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "providers")
	if err != nil {
		t.Fatalf("cluster storage providers: %v\n%s", err, stderr)
	}
	for _, want := range []string{"cloudblk", "hetzner", "region", "CLOUDBLK_ACCESS_KEY", "CLOUDBLK_SECRET_KEY", "std", "fast"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("providers output missing %q:\n%s", want, stdout)
		}
	}
	if strings.Contains(stdout, "\nlocal\n") || strings.HasPrefix(stdout, "local\n") {
		t.Errorf("providers output must not list built-in local:\n%s", stdout)
	}

	// 2. Dynamic flags must never expose raw credential flags, and must refuse >1 --*-stdin.
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "set", "cloudblk", "--access-key", "raw", "-y"); err == nil {
		t.Fatal("--access-key raw flag must be refused")
	}
	if _, _, err := runStorageCmd(t, c, home, strings.NewReader("a\n"), nil, "--key", key, "cluster", "storage", "set", "cloudblk",
		"--region", "eu-1", "--access-key-stdin", "--secret-key-stdin", "-y"); err == nil || !strings.Contains(err.Error(), "stdin") {
		t.Fatalf("multiple --*-stdin = %v, want single-stdin refusal", err)
	}

	// 3. Interactive masked prompting for multi-secret provider in order, with custom secret key and CA.
	caFile, _ := testStorageCAFile(t)
	const ak1 = "ak_secret_one_xyz"
	const sk1 = "sk_secret_two_xyz"
	passIdx := 0
	passwords := []string{ak1, sk1}
	var termOut bytes.Buffer
	promptTerm := &probeTerminal{
		out: &termOut,
		readPassword: func() ([]byte, error) {
			v := passwords[passIdx]
			passIdx++
			return []byte(v), nil
		},
		readLine: func() (string, error) { return "y", nil },
	}
	stdout, stderr, err = runStorageCmd(t, c, home, nil, promptTerm, "--key", key, "cluster", "storage", "set", "cloudblk",
		"--region", "eu-1", "--endpoint", "https://blk.example.test/v1", "--ca", caFile, "--access-key-secret", "CUSTOM_AK")
	if err != nil {
		t.Fatalf("interactive set cloudblk: %v\nstderr:\n%s", err, stderr)
	}
	for _, s := range []string{stdout, stderr, termOut.String()} {
		if strings.Contains(s, ak1) || strings.Contains(s, sk1) {
			t.Errorf("raw secret leaked in output: %q", s)
		}
	}
	if !strings.Contains(termOut.String(), "CloudBlk access key:") || !strings.Contains(termOut.String(), "CloudBlk secret key:") {
		t.Errorf("interactive prompts missing credential labels:\n%s", termOut.String())
	}

	// 4. Explicit empty string clears optional --ca (while preserving --endpoint and --region),
	//    and non-interactive reuses existing secrets in cluster.enc.yaml.
	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "set", "cloudblk", "--ca", "", "-y")
	if err != nil {
		t.Fatalf("clear --ca on cloudblk: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "- cloudblk: ca removed") {
		t.Errorf("plan missing ca removed:\n%s", stderr)
	}
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "set", "cloudblk", "--region", "", "-y"); err == nil {
		t.Fatal("clearing required --region must be refused")
	}

	// 5. Shorthand -> multi-backend transition via --backend blk-fast --tier fast --fs xfs --default.
	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "set", "cloudblk",
		"--backend", "blk-fast", "--tier", "fast", "--fs", "xfs", "--default", "-y")
	if err != nil {
		t.Fatalf("add second backend blk-fast: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "+ cloudblk/blk-fast:") || !strings.Contains(stderr, "~ default: local -> blk-fast") {
		t.Errorf("plan missing multi-backend addition:\n%s", stderr)
	}

	// 6. cluster storage list shows local first, then sorted backends, provider= when backend != provider, non-default opts, secret refs.
	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "cluster", "storage")
	if err != nil {
		t.Fatalf("cluster storage list: %v\n%s", err, stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 3 || lines[0] != "local" || !strings.HasPrefix(lines[1], "blk-fast (default)") || !strings.HasPrefix(lines[2], "cloudblk") {
		t.Fatalf("unexpected list order/lines:\n%s", stdout)
	}
	if !strings.Contains(lines[1], "provider=cloudblk") || !strings.Contains(lines[1], "tier=fast") || !strings.Contains(lines[1], "fs=xfs") || !strings.Contains(lines[1], "${secrets.CUSTOM_AK}") {
		t.Errorf("blk-fast line missing expected details: %s", lines[1])
	}
	if strings.Contains(lines[2], "provider=cloudblk") {
		t.Errorf("cloudblk line should not repeat provider=cloudblk when backend == provider: %s", lines[2])
	}

	// 7. Single-backend removal guards default and backend.InUseBy, then removes only blk-fast keeping cloudblk.
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "remove", "blk-fast", "-y"); err == nil || !strings.Contains(err.Error(), "default") {
		t.Fatalf("remove default blk-fast = %v, want default error", err)
	}
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "default", "cloudblk", "-y"); err != nil {
		t.Fatalf("default cloudblk: %v\n%s", err, stderr)
	}
	c.orch.StorageInUse = map[string][]string{"blk-fast": {"acme/prod/api/data"}}
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "remove", "blk-fast", "-y"); err == nil || !strings.Contains(err.Error(), "acme/prod/api/data") {
		t.Fatalf("remove in-use blk-fast = %v, want in-use error", err)
	}
	c.orch.StorageInUse = nil
	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "remove", "blk-fast", "-y")
	if err != nil {
		t.Fatalf("remove blk-fast: %v\n%s", err, stderr)
	}
	if strings.Contains(stdout, "secret unset") {
		t.Errorf("single-backend removal must not print secret unset hint while provider remains:\n%s", stdout)
	}

	// 8. Removing last backend (or with --provider) removes whole provider and prints unset hints for EVERY secret key.
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "default", "local", "-y"); err != nil {
		t.Fatalf("default local: %v\n%s", err, stderr)
	}
	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "remove", "cloudblk", "-y")
	if err != nil {
		t.Fatalf("remove last backend cloudblk: %v\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "mooctl -c prod secret unset cluster CUSTOM_AK") || !strings.Contains(stdout, "mooctl -c prod secret unset cluster CLOUDBLK_SECRET_KEY") {
		t.Errorf("remove whole provider missing multi-secret unset hints:\n%s", stdout)
	}

	// 9. Non-interactive automation: secrets already exist in cluster.enc.yaml -> set cloudblk succeeds with no TTY and no --*-stdin.
	if _, err := os.Stat(storePath); err != nil {
		t.Fatalf("expected existing cluster secret store: %v", err)
	}
	stdout, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "set", "cloudblk",
		"--region", "eu-1", "--access-key-secret", "CUSTOM_AK", "-y")
	if err != nil {
		t.Fatalf("non-interactive set cloudblk reusing existing secrets: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "Configured cloudblk storage backend on prod") {
		t.Errorf("unexpected stdout:\n%s", stdout)
	}
}

func TestClusterStorageMultiProviderApplyStatusDriftAndProviderRemove(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

	multiSpec := syntheticMultiSecretProviderSpec()
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), multiSpec),
	}

	// Enable hetzner + cloudblk (with two backends: blk-fast and cloudblk) on the same cluster.
	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok_multi\n"), nil, "--key", key,
		"cluster", "storage", "set", "hetzner", "--fs", "xfs", "--token-stdin", "-y"); err != nil {
		t.Fatalf("set hetzner: %v\n%s", err, stderr)
	}

	// Seed cloudblk secrets via secret store and enable cloudblk non-interactively.
	storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
	st, err := secretstore.Unlock(storePath, secretstore.KeyOptions{KeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put("CLOUDBLK_ACCESS_KEY", secretstore.Secret{Value: "ak_multi_1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.Put("CLOUDBLK_SECRET_KEY", secretstore.Secret{Value: "sk_multi_1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "add cloudblk secrets")

	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "set", "cloudblk", "--region", "eu-1", "-y"); err != nil {
		t.Fatalf("set cloudblk: %v\n%s", err, stderr)
	}
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "set", "cloudblk", "--backend", "blk-fast", "--tier", "fast", "--default", "-y"); err != nil {
		t.Fatalf("add blk-fast: %v\n%s", err, stderr)
	}

	// Updating provider-only option without --backend preserves all backends; backend option without --backend is refused.
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "set", "cloudblk", "--tier", "std", "-y"); err == nil || !strings.Contains(err.Error(), "--backend") {
		t.Fatalf("backend option without --backend on multi-backend provider = %v, want --backend hint", err)
	}
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "set", "cloudblk", "--default", "-y"); err == nil || !strings.Contains(err.Error(), "--backend") {
		t.Fatalf("--default without --backend on multi-backend provider = %v, want --backend hint", err)
	}
	// Interactive Enter keeps existing secrets without prompting errors.
	var keepTermOut bytes.Buffer
	keepTerm := &probeTerminal{
		out:          &keepTermOut,
		readPassword: func() ([]byte, error) { return nil, nil },
		readLine:     func() (string, error) { return "y", nil },
	}
	if _, stderr, err := runStorageCmd(t, c, home, nil, keepTerm, "--key", key,
		"cluster", "storage", "set", "cloudblk", "--region", "us-1"); err != nil {
		t.Fatalf("provider-only update on multi-backend: %v\n%s", err, stderr)
	} else if !strings.Contains(stderr, "~ cloudblk: region eu-1 -> us-1") {
		t.Errorf("plan missing region diff:\n%s", stderr)
	}
	if !strings.Contains(keepTermOut.String(), "(press Enter to keep existing)") {
		t.Errorf("interactive keep prompt missing hint:\n%s", keepTermOut.String())
	}

	// cluster status: Storage summary lists local first, then sorted (blk-fast (default), cloudblk, hetzner),
	// and Components shows storage/hetzner <version>.
	hcVer := defaults.Load().Storage["k3s"]["hetzner"]
	statusOut, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", filepath.Join(t.TempDir(), "missing.key"), "cluster", "status")
	if err != nil {
		t.Fatalf("cluster status: %v\n%s", err, stderr)
	}
	wantSummary := "Storage: local, blk-fast (default), cloudblk, hetzner"
	if !strings.Contains(statusOut, wantSummary) {
		t.Errorf("cluster status summary missing %q:\n%s", wantSummary, statusOut)
	}
	if !strings.Contains(statusOut, "storage/hetzner "+hcVer) {
		t.Errorf("cluster status missing storage/hetzner %s:\n%s", hcVer, statusOut)
	}
	if strings.Contains(statusOut, "Drift:") {
		t.Errorf("unexpected drift on synced multi-provider cluster:\n%s", statusOut)
	}

	// Simulate live drift: backend option diff + unready backend + extra live backend + version drift.
	liveBefore, _ := c.orch.ClusterState(t.Context())
	var liveCloudblk model.StorageProviderState
	for _, s := range liveBefore.Storage {
		if s.Name == "cloudblk" {
			liveCloudblk = s.Clone()
		}
	}
	driftedCloudblk := liveCloudblk.Clone()
	driftedCloudblk.Options["region"] = "ap-1"
	for i := range driftedCloudblk.Backends {
		if driftedCloudblk.Backends[i].Name == "blk-fast" {
			driftedCloudblk.Backends[i].Ready = false
			driftedCloudblk.Backends[i].Options["tier"] = "std"
		}
	}
	driftedCloudblk.Backends = append(driftedCloudblk.Backends, model.StorageBackendState{Name: "blk-extra", Ready: true})
	c.orch.SetStorageState(driftedCloudblk)

	statusOut, _, err = runStorageCmd(t, c, home, nil, nil, "cluster", "status")
	if err != nil {
		t.Fatalf("cluster status drifted: %v", err)
	}
	for _, want := range []string{
		"blk-fast (default) (not ready)",
		"storage provider cloudblk on prod differs from cluster.yaml",
		"storage backend blk-fast on prod differs from cluster.yaml",
		"storage backend blk-extra is active on prod but removed from cluster.yaml",
		"storage backend blk-fast is not ready on prod",
	} {
		if !strings.Contains(statusOut, want) {
			t.Errorf("drifted cluster status missing %q:\n%s", want, statusOut)
		}
	}

	// cluster apply reconciles all drifted backends & options in one pass.
	_, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("cluster apply repair multi-provider: %v\n%s", err, stderr)
	}
	for _, want := range []string{
		"~ cloudblk: region ap-1 -> us-1",
		"~ cloudblk/blk-fast: tier std -> fast",
		"- cloudblk/blk-extra: removed",
		"Applying storage...",
		"Waiting for storage to be ready...",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("cluster apply plan/TUI missing %q:\n%s", want, stderr)
		}
	}

	// Switch default to hetzner, then remove entire cloudblk provider with --provider.
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "default", "hetzner", "-y"); err != nil {
		t.Fatalf("default hetzner: %v\n%s", err, stderr)
	}
	stdout, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "storage", "remove", "cloudblk", "--provider", "-y")
	if err != nil {
		t.Fatalf("remove cloudblk --provider: %v\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "Removed cloudblk storage provider from prod") {
		t.Errorf("unexpected stdout:\n%s", stdout)
	}
	if !strings.Contains(stdout, "CLOUDBLK_ACCESS_KEY") || !strings.Contains(stdout, "CLOUDBLK_SECRET_KEY") {
		t.Errorf("missing cloudblk secret unset hints:\n%s", stdout)
	}
	if strings.Contains(stdout, "HCLOUD_TOKEN") {
		t.Errorf("must not hint unsetting HCLOUD_TOKEN which still belongs to hetzner:\n%s", stdout)
	}
	// hetzner must still be active and default!
	listOut, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "list")
	if err != nil {
		t.Fatalf("cluster storage list: %v", err)
	}
	if strings.Contains(listOut, "cloudblk") || strings.Contains(listOut, "blk-fast") || !strings.Contains(listOut, "hetzner (default)") {
		t.Errorf("unexpected storage list after --provider remove:\n%s", listOut)
	}
}

func TestClusterStorageRemoveAndSetRefuseSiblingStorageDrift(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

	multiSpec := syntheticMultiSecretProviderSpec()
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), multiSpec),
	}

	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok_1\n"), nil, "--key", key,
		"cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
		t.Fatalf("set hetzner: %v\n%s", err, stderr)
	}

	// Add cloudblk to cluster.yaml WITHOUT applying it live.
	storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
	st, err := secretstore.Unlock(storePath, secretstore.KeyOptions{KeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Put("CLOUDBLK_ACCESS_KEY", secretstore.Secret{Value: "ak_1"})
	_ = st.Put("CLOUDBLK_SECRET_KEY", secretstore.Secret{Value: "sk_1"})
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetStorageProvider("cloudblk", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{
			"access_key": "${secrets.CLOUDBLK_ACCESS_KEY}",
			"secret_key": "${secrets.CLOUDBLK_SECRET_KEY}",
		},
		ProviderOptions: map[string]string{"region": "eu-1"},
	}, multiSpec, ""); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "add unapplied cloudblk")

	// cluster storage remove hetzner must refuse unapplied sibling drift upfront and NOT enable cloudblk.
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "remove", "hetzner", "-y"); err == nil || !strings.Contains(err.Error(), "storage drift") {
		t.Fatalf("remove hetzner with unapplied cloudblk = %v, want storage drift refusal", err)
	}
	liveAfter, _ := c.orch.ClusterState(t.Context())
	if _, found := findStorageState(liveAfter.Storage, "cloudblk"); found {
		t.Fatalf("remove hetzner silently enabled unapplied sibling cloudblk")
	}

	// cluster storage set hetzner must also refuse unapplied sibling drift on cloudblk.
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "set", "hetzner", "--fs", "xfs", "-y"); err == nil || !strings.Contains(err.Error(), "storage drift") {
		t.Fatalf("set hetzner with unapplied cloudblk = %v, want storage drift refusal", err)
	}

	// Apply so both hetzner and cloudblk are live & synced.
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("apply both providers: %v\n%s", err, stderr)
	}

	// Drift target hetzner's live fs option -> remove hetzner must refuse unapplied drift upfront.
	liveSynced, _ := c.orch.ClusterState(t.Context())
	for _, s := range liveSynced.Storage {
		if s.Name == "hetzner" {
			drifted := s.Clone()
			drifted.Backends[0].Options["fs"] = "xfs"
			c.orch.SetStorageState(drifted)
		}
	}
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "remove", "hetzner", "-y"); err == nil || !strings.Contains(err.Error(), "storage drift") {
		t.Fatalf("remove hetzner with drifted live fs = %v, want storage drift refusal", err)
	}
	// Restore hetzner to synced live state.
	for _, s := range liveSynced.Storage {
		if s.Name == "hetzner" {
			c.orch.SetStorageState(s)
		}
	}

	// Post-lock secret store change during cluster storage remove (while cloudblk still uses secrets).
	remoteDir := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remoteDir)
	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "remote", remoteDir); err != nil {
		t.Fatalf("cluster remote: %v\n%s", err, stderr)
	}
	var asked bytes.Buffer
	racingTerm := &probeTerminal{
		out: &asked,
		readLine: func() (string, error) {
			elsewhere := filepath.Join(t.TempDir(), "elsewhere")
			git(t, home, "clone", "--quiet", remoteDir, elsewhere)
			remoteStorePath := filepath.Join(elsewhere, "secrets", "cluster.enc.yaml")
			st2, uerr := secretstore.Unlock(remoteStorePath, secretstore.KeyOptions{KeyFile: key})
			if uerr != nil {
				return "", uerr
			}
			if perr := st2.Put("CLOUDBLK_ACCESS_KEY", secretstore.Secret{Value: "ak_rotated_race"}); perr != nil {
				return "", perr
			}
			if serr := st2.Save(); serr != nil {
				return "", serr
			}
			git(t, elsewhere, "add", "secrets/cluster.enc.yaml")
			git(t, elsewhere, "commit", "--quiet", "-m", "remote rotate")
			git(t, elsewhere, "push", "--quiet", "origin", "HEAD")
			return "y", nil
		},
	}
	if _, _, err := runStorageCmd(t, c, home, nil, racingTerm, "--key", key, "cluster", "storage", "remove", "hetzner"); err == nil || !strings.Contains(err.Error(), "secrets changed in the remote meanwhile; run again") {
		t.Fatalf("remove hetzner with concurrent remote secret edit = %v, want secrets changed refusal", err)
	}
}

func TestClusterStorageSetCheckpointsStateOnCrashRecoveryWhenLiveMatches(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

	hcVer := defaults.Load().Storage["k3s"]["hetzner"]
	const tok = "hc_recovered_tok"
	c.orch.SetStorageState(model.StorageProviderState{
		Name:       "hetzner",
		Version:    hcVer,
		SecretHash: model.StorageSecretHash(map[string]string{"token": tok}),
		Ready:      true,
		Backends: []model.StorageBackendState{
			{Name: "hetzner", Options: map[string]string{"fs": "ext4"}, Ready: true},
		},
	})

	_, stderr, err := runStorageCmd(t, c, home, strings.NewReader(tok+"\n"), nil, "--key", key,
		"cluster", "storage", "set", "hetzner", "--token-stdin", "-y")
	if err != nil {
		t.Fatalf("set hetzner crash recovery: %v\n%s", err, stderr)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, _, err := d.State()
	if err != nil {
		t.Fatal(err)
	}
	if st.Storage["hetzner"] != hcVer {
		t.Fatalf("state.Storage[hetzner] = %q, want %q", st.Storage["hetzner"], hcVer)
	}
}

func TestStatusAndShortcutDriftAgreeWithApplyOnMissingLiveBackendOption(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)

	if _, stderr, err := runStorageCmd(t, c, home, strings.NewReader("hc_tok\n"), nil, "--key", key,
		"cluster", "storage", "set", "hetzner", "--token-stdin", "-y"); err != nil {
		t.Fatalf("set hetzner: %v\n%s", err, stderr)
	}
	liveBefore, _ := c.orch.ClusterState(t.Context())
	for _, s := range liveBefore.Storage {
		if s.Name == "hetzner" {
			drifted := s.Clone()
			drifted.Backends[0].Options = nil
			c.orch.SetStorageState(drifted)
		}
	}

	_, applyErrOut, err := runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "--dry-run")
	if err != nil {
		t.Fatalf("apply --dry-run: %v\n%s", err, applyErrOut)
	}
	if !strings.Contains(applyErrOut, "fs unknown -> ext4") {
		t.Fatalf("apply --dry-run missing expected fs diff:\n%s", applyErrOut)
	}
	statusOut, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "status")
	if err != nil {
		t.Fatalf("cluster status: %v", err)
	}
	if !strings.Contains(statusOut, "Drift:") || !strings.Contains(statusOut, "storage backend hetzner on prod differs from cluster.yaml") {
		t.Fatalf("cluster status missed missing live backend option drift:\n%s", statusOut)
	}
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "default", "hetzner", "-y"); err == nil || !strings.Contains(err.Error(), "storage drift") {
		t.Fatalf("storage default with missing live backend option = %v, want storage drift refusal", err)
	}
}

func TestClusterStorageSetOptionalCredentialExplicitMissingSecretRefused(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

	optSpec := model.StorageProviderSpec{
		Name:      "optprov",
		Versioned: false,
		Credentials: []model.StorageCredentialSpec{
			{Name: "token", DefaultSecretKey: "OPT_TOKEN", Required: true, Prompt: "Opt token"},
			{Name: "extra_key", DefaultSecretKey: "OPT_EXTRA", Required: false, Prompt: "Opt extra"},
		},
	}
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), optSpec),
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
	_ = st.Put("OPT_TOKEN", secretstore.Secret{Value: "tok_val"})
	_ = st.Put("OPT_EXTRA", secretstore.Secret{Value: "extra_val"})
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "init secrets")

	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "set", "optprov", "--extra-key-secret", "OPT_EXTRA", "-y"); err != nil {
		t.Fatalf("initial set optprov: %v\n%s", err, stderr)
	}

	// Non-interactive explicit missing --extra-key-secret must refuse and preserve existing OPT_EXTRA.
	if _, _, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "set", "optprov", "--extra-key-secret", "MISSING_KEY", "-y"); err == nil || !strings.Contains(err.Error(), "MISSING_KEY") {
		t.Fatalf("explicit missing --extra-key-secret = %v, want MISSING_KEY refusal", err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := d.Cluster.Storage.Providers["optprov"].Values["extra_key"]; got != "${secrets.OPT_EXTRA}" {
		t.Fatalf("extra_key in cluster.yaml = %q, want ${secrets.OPT_EXTRA} preserved", got)
	}

	// Interactive empty Enter on explicit missing --extra-key-secret must also refuse.
	var termOut bytes.Buffer
	emptyTerm := &probeTerminal{
		out:          &termOut,
		readPassword: func() ([]byte, error) { return nil, nil },
		readLine:     func() (string, error) { return "y", nil },
	}
	if _, _, err := runStorageCmd(t, c, home, nil, emptyTerm, "--key", key,
		"cluster", "storage", "set", "optprov", "--extra-key-secret", "MISSING_KEY"); err == nil || !strings.Contains(err.Error(), "MISSING_KEY") {
		t.Fatalf("interactive empty explicit missing secret = %v, want MISSING_KEY refusal", err)
	}
}

func TestClusterStorageSetNormalizesPreservedPEMCA(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

	_, caPEM := testStorageCAFile(t)
	nonCanonCA := "\n" + caPEM + "\n"

	storePath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
	_ = os.MkdirAll(filepath.Dir(storePath), 0o700)
	sel, _ := secretstore.SelectKey(secretstore.KeyOptions{KeyFile: key})
	st, _ := secretstore.Init(storePath, sel.Recipient)
	_ = st.Put("HCLOUD_TOKEN", secretstore.Secret{Value: "tok_ca"})
	_ = st.Save()

	rawYAML, err := os.ReadFile(filepath.Join(dir, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	indentedCA := strings.ReplaceAll(strings.TrimSuffix(nonCanonCA, "\n"), "\n", "\n        ")
	extra := "storage:\n  providers:\n    hetzner:\n      token: ${secrets.HCLOUD_TOKEN}\n      endpoint: https://api.example.test/v1\n      ca: |+\n        " + indentedCA + "\n"
	if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), append(rawYAML, []byte(extra)...), 0o600); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	hcVer := defaults.Load().Storage["k3s"]["hetzner"]
	_ = d.UpdateState(func(s *clusterdir.State) error {
		s.Storage = map[string]string{"hetzner": hcVer}
		return nil
	})
	commitClusterDir(t, home, "hand-edited ca")

	c.orch.SetStorageState(model.StorageProviderState{
		Name:       "hetzner",
		Version:    hcVer,
		Options:    map[string]string{"endpoint": "https://api.example.test/v1", "ca": d.Cluster.Storage.Providers["hetzner"].Values["ca"]},
		SecretHash: model.StorageSecretHash(map[string]string{"token": "tok_ca"}),
		Ready:      true,
		Backends:   []model.StorageBackendState{{Name: "hetzner", Options: map[string]string{"fs": "ext4"}, Ready: true}},
	})

	if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "--key", key,
		"cluster", "storage", "set", "hetzner", "--default", "-y"); err != nil {
		t.Fatalf("set hetzner --default: %v\n%s", err, stderr)
	}
	statusOut, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "status")
	if err != nil {
		t.Fatalf("cluster status: %v", err)
	}
	if strings.Contains(statusOut, "Drift:") {
		t.Fatalf("cluster status reported drift after PEM CA normalization:\n%s", statusOut)
	}
}

func TestClusterStorageSetHelpAndUnknownProviderUX(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)

	for _, args := range [][]string{
		{"cluster", "storage", "set", "--help"},
		{"cluster", "storage", "set", "-h"},
		{"cluster", "storage", "set", "hetzner", "--help"},
		{"cluster", "storage", "set", "help"},
	} {
		stdout, stderr, err := runStorageCmd(t, c, home, nil, nil, args...)
		if err != nil {
			t.Errorf("%v failed: %v\nstderr:\n%s", args, err, stderr)
		}
		if strings.Contains(stdout, "mooctl cluster storage set mooctl cluster storage set") {
			t.Errorf("%v duplicated command name in help output:\n%s", args, stdout)
		}
		if !strings.Contains(stdout, "mooctl cluster storage set") {
			t.Errorf("%v missing command name in help output:\n%s", args, stdout)
		}
		if args[len(args)-1] != "--help" || len(args) == 4 {
			if !strings.Contains(stdout, "hetzner") {
				t.Errorf("%v missing hetzner provider in help output:\n%s", args, stdout)
			}
		}
	}

	_, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "set", "unknownprov")
	if err == nil {
		t.Fatal("set unknownprov succeeded")
	}
	for _, want := range []string{"unknownprov", "hetzner", "mooctl cluster storage providers"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("unknown provider error = %q, want %q", err.Error(), want)
		}
	}
}

func TestClusterStorageSetAndApplyRefuseVersionedProviderWithoutVersionPreConfirm(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

	verSpec := model.StorageProviderSpec{
		Name:      "customver",
		Versioned: true,
		Credentials: []model.StorageCredentialSpec{
			{Name: "token", DefaultSecretKey: "CUSTOMVER_TOKEN", Required: true},
		},
	}
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), verSpec),
	}

	_, stderr, err := runStorageCmd(t, c, home, strings.NewReader("tok1\n"), nil, "--key", key,
		"cluster", "storage", "set", "customver", "--token-stdin", "-y")
	if err == nil || !strings.Contains(err.Error(), "requires a version") {
		t.Fatalf("set customver without version = %v, want requires a version error", err)
	}
	if strings.Contains(stderr, "Plan for cluster") {
		t.Fatalf("missing version failed post-plan instead of pre-confirm:\n%s", stderr)
	}

	// Also verify cluster apply refuses pre-confirm.
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetStorageProvider("customver", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{"token": "${secrets.CUSTOMVER_TOKEN}"},
	}, verSpec, ""); err != nil {
		t.Fatal(err)
	}
	_, stderr, err = runStorageCmd(t, c, home, nil, nil, "--key", key, "cluster", "apply", "--dry-run")
	if err == nil || !strings.Contains(err.Error(), "requires a version") {
		t.Fatalf("apply customver without version = %v, want requires a version error", err)
	}
	if strings.Contains(stderr, "Plan for cluster") {
		t.Fatalf("apply failed post-plan instead of pre-confirm:\n%s", stderr)
	}
}

func TestClusterStorageSetAllOptionalCredentialsSkipsKeySelection(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)

	optOnlySpec := model.StorageProviderSpec{
		Name:      "optonly",
		Versioned: false,
		Credentials: []model.StorageCredentialSpec{
			{Name: "api_key", DefaultSecretKey: "OPT_ONLY_KEY", Required: false, Prompt: "Optional API key"},
		},
	}
	c.orch.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: append(testCLIStorageProviders(), optOnlySpec),
	}

	stdout, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "set", "optonly", "-y")
	if err != nil {
		t.Fatalf("set optonly without key/store failed: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "Configured optonly storage backend on prod") {
		t.Errorf("stdout = %q, want Configured optonly", stdout)
	}
}

func TestReadStorageCredentialInputMergedSourcesAndCancellation(t *testing.T) {
	t.Parallel()
	credReq := model.StorageCredentialSpec{Name: "token", DefaultSecretKey: "TOK", Required: true, Prompt: "API token"}
	credOpt := model.StorageCredentialSpec{Name: "extra", DefaultSecretKey: "EXT", Required: false, Prompt: "Extra"}

	t.Run("non-TTY Stdin with non-nil Terminal must not prompt on Terminal", func(t *testing.T) {
		prompted := false
		var termOut bytes.Buffer
		term := &probeTerminal{
			out: &termOut,
			readPassword: func() ([]byte, error) {
				prompted = true
				return []byte("from-tty"), nil
			},
		}
		env := Env{Stdin: strings.NewReader("piped-not-used\n")}
		_, _, err := readStorageCredentialInput(t.Context(), env, term, credReq, "TOK", "prod", false, false, false, "secrets/cluster.enc.yaml")
		if err == nil || !strings.Contains(err.Error(), "no terminal to prompt") {
			t.Fatalf("non-TTY stdin + non-nil term = %v, want no terminal refusal", err)
		}
		if prompted {
			t.Fatal("readStorageCredentialInput prompted on Terminal despite non-TTY Stdin")
		}
		val, keep, err := readStorageCredentialInput(t.Context(), env, term, credOpt, "EXT", "prod", false, false, false, "secrets/cluster.enc.yaml")
		if err != nil || val != "" || keep || prompted {
			t.Fatalf("optional non-TTY stdin + non-nil term = (%q, %t, %v, prompted=%t), want skip without prompt", val, keep, err, prompted)
		}
	})

	t.Run("cancellation during interactive ReadPassword returns context cause under race", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		wantCause := errors.New("operator interrupted")
		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)

		var termOut bytes.Buffer
		term := &probeTerminal{
			out: &termOut,
			readPassword: func() ([]byte, error) {
				close(started)
				<-release
				return nil, errors.New("closed")
			},
		}
		errCh := make(chan error, 1)
		go func() {
			_, _, err := readStorageCredentialInput(ctx, Env{}, term, credReq, "TOK", "prod", false, false, false, "secrets/cluster.enc.yaml")
			errCh <- err
		}()
		<-started
		cancel(wantCause)
		if err := <-errCh; !errors.Is(err, wantCause) {
			t.Fatalf("cancelled ReadPassword = %v, want %v", err, wantCause)
		}
	})

	t.Run("cancellation during blocking stdin read returns context cause under race", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		wantCause := errors.New("stdin interrupted")
		pr, pw := io.Pipe()
		defer pw.Close()
		defer pr.Close()

		errCh := make(chan error, 1)
		go func() {
			_, _, err := readStorageCredentialInput(ctx, Env{Stdin: pr}, nil, credReq, "TOK", "prod", true, false, false, "secrets/cluster.enc.yaml")
			errCh <- err
		}()
		cancel(wantCause)
		if err := <-errCh; !errors.Is(err, wantCause) {
			t.Fatalf("cancelled stdin read = %v, want %v", err, wantCause)
		}
	})
}

func TestReadPEMOptionFilePartitions(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	if _, err := readPEMOptionFile("ca", filepath.Join(dir, "missing.pem")); err == nil || !strings.Contains(err.Error(), "--ca:") {
		t.Errorf("missing file = %v, want --ca error", err)
	}
	emptyPath := filepath.Join(dir, "empty.pem")
	_ = os.WriteFile(emptyPath, nil, 0o600)
	if _, err := readPEMOptionFile("ca", emptyPath); err == nil || !strings.Contains(err.Error(), "--ca:") {
		t.Errorf("empty file = %v, want --ca error", err)
	}
	badPath := filepath.Join(dir, "bad.pem")
	_ = os.WriteFile(badPath, []byte("not a certificate"), 0o600)
	if _, err := readPEMOptionFile("ca", badPath); err == nil || !strings.Contains(err.Error(), "--ca:") {
		t.Errorf("invalid PEM = %v, want --ca error", err)
	}
	hugePath := filepath.Join(dir, "huge.pem")
	_ = os.WriteFile(hugePath, bytes.Repeat([]byte("A"), 4*clusterdir.MaxACMECA+16), 0o600)
	if _, err := readPEMOptionFile("ca", hugePath); err == nil {
		t.Errorf("oversized PEM succeeded, want error")
	}
	_, caPEM := testStorageCAFile(t)
	paddedPath := filepath.Join(dir, "padded.pem")
	_ = os.WriteFile(paddedPath, []byte("\n  \n"+caPEM+"\n\n"), 0o600)
	got, err := readPEMOptionFile("ca", paddedPath)
	if err != nil {
		t.Fatalf("valid padded PEM failed: %v", err)
	}
	if got != caPEM {
		t.Errorf("normalized PEM mismatch:\n got: %q\nwant: %q", got, caPEM)
	}
}

func TestClusterStorageProvidersAndMultiBackendGolden(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)
	dir := filepath.Join(home, "clusters", "default", "prod")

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
	_ = st.Put("CLOUDBLK_ACCESS_KEY", secretstore.Secret{Value: "ak_gold_1"})
	_ = st.Put("CLOUDBLK_SECRET_KEY", secretstore.Secret{Value: "sk_gold_1"})
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "init cluster secrets")

	var transcript bytes.Buffer
	record := func(args []string) {
		t.Helper()
		transcript.WriteString("$ mooctl " + strings.Join(args, " ") + "\n")
		stdout, stderr, err := runStorageCmd(t, c, home, nil, nil, args...)
		if stderr != "" {
			transcript.WriteString(stderr)
		}
		if stdout != "" {
			transcript.WriteString(stdout)
		}
		if err != nil {
			transcript.WriteString("error: " + err.Error() + "\n")
		}
	}

	record([]string{"cluster", "storage", "providers"})
	record([]string{"--key", key, "cluster", "storage", "set", "cloudblk", "--region", "eu-1", "-y"})
	record([]string{"--key", key, "cluster", "storage", "set", "cloudblk", "--backend", "blk-fast", "--tier", "fast", "--fs", "xfs", "--default", "-y"})
	record([]string{"cluster", "storage", "list"})
	record([]string{"cluster", "storage", "default", "local", "-y"})
	record([]string{"--key", key, "cluster", "storage", "remove", "cloudblk", "--provider", "-y"})

	norm := strings.ReplaceAll(transcript.String(), key, "<key>")
	golden(t, "cluster-storage-multibackend.golden", norm)
}
