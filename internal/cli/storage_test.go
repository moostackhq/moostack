package cli

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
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
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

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
				if name == "token" {
					t.Errorf("command %q exposes forbidden --token flag", cmd.Name)
				}
			}
		}
		for _, sub := range cmd.Commands {
			walk(sub)
		}
	}
	walk(storageCmd)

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
	if !ok || hsAfterSet.FS != "xfs" || hsAfterSet.Endpoint != "https://10.0.2.2:8443/v1" || hsAfterSet.CA != caPEM {
		t.Errorf("live hetzner state = %+v, want FS=xfs Endpoint=https://10.0.2.2:8443/v1 CA=...", hsAfterSet)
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
			MetricsServer:   true,
			StorageBackends: []string{"local"},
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
		if err := d.SetStorageHetzner(clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}"}, false); err != nil {
			t.Fatal(err)
		}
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
		if !ok || hs.SecretHash != "ba7816bf8f01cfea" {
			t.Errorf("live hetzner SecretHash = %q (ok=%t), want ba7816bf8f01cfea", hs.SecretHash, ok)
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
		c.orch.SetStorageState(model.StorageState{
			Name:       "hetzner",
			FS:         "ext4",
			SecretHash: model.StorageSecretHash("tok1"),
			Ready:      false,
		})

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

		hcVer := defaults.Load().Components.HetznerCSI
		c.orch.SetStorageState(model.StorageState{Name: "hetzner", FS: "xfs", Version: hcVer, Ready: true})
		if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "default", "local", "-y"); err == nil || !strings.Contains(err.Error(), "storage drift") {
			t.Fatalf("default local with storage config drift = %v, want storage drift refusal", err)
		}

		c.orch.SetStorageState(model.StorageState{Name: "hetzner", FS: "ext4", Version: hcVer, Ready: false})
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
		hcVer := defaults.Load().Components.HetznerCSI
		c.orch.SetStorageState(model.StorageState{
			Name:       "hetzner",
			FS:         "ext4",
			SecretHash: model.StorageSecretHash("tok1"),
			Version:    hcVer,
			Ready:      false,
		})

		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "node-remove", "--unreachable", "-y", "node2"); err != nil {
			t.Fatalf("node-remove --unreachable with unready storage: %v\n%s", err, stderr)
		}

		c.orch.SetStorageState(model.StorageState{Name: "hetzner", FS: "ext4", SecretHash: model.StorageSecretHash("tok1"), Version: hcVer, Ready: true})
		if _, stderr, err := runStorageCmd(t, c, home, nil, nil, "cluster", "node-add", "-y", "root@h3"); err != nil {
			t.Fatalf("add node2 on h3: %v\n%s", err, stderr)
		}
		c.hosts["root@h3"].unreachable = true
		c.orch.SetStorageState(model.StorageState{Name: "hetzner", FS: "ext4", SecretHash: model.StorageSecretHash("tok1"), Version: hcVer, Ready: false})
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

		if _, _, err := runStorageCmd(t, c, home, nil, nil, "cluster", "storage", "set"); err == nil || !strings.Contains(err.Error(), "needs a storage backend") {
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
		if err := d.SetStorageHetzner(clusterdir.HetznerStorage{Token: "${secrets.HCLOUD_TOKEN}", FS: "xfs"}, true); err != nil {
			t.Fatal(err)
		}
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
		if !ok || hs.FS != "xfs" || hs.SecretHash != model.StorageSecretHash("hc_decl_xfs_token") {
			t.Fatalf("declarative apply hetzner state = %+v", hs)
		}

		d, _ = clusterdir.Open(dir)
		if err := d.SetStorageDefault("local"); err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveStorageHetzner(); err != nil {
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
