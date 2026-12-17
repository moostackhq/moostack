package cli

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"io/fs"
	"math/big"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/sshclient"
	"golang.org/x/crypto/ssh"
)

func runCLI(ctx context.Context, env Env, args ...string) error {
	return New(env).Run(ctx, append([]string{"mooctl"}, args...))
}

type interceptRemote struct {
	remote
	onRun    func(ctx context.Context, cmd string, stdin io.Reader) (sshclient.Result, error, bool)
	onUpload func(ctx context.Context, path string, r io.Reader, mode fs.FileMode, owner string) (error, bool)
}

func (r *interceptRemote) node() *fakeNode {
	return r.remote.(interface{ node() *fakeNode }).node()
}

func (r *interceptRemote) Run(ctx context.Context, cmd string, stdin io.Reader) (sshclient.Result, error) {
	if r.onRun != nil {
		if res, err, handled := r.onRun(ctx, cmd, stdin); handled {
			return res, err
		}
	}
	return r.remote.Run(ctx, cmd, stdin)
}

func (r *interceptRemote) Upload(ctx context.Context, path string, body io.Reader, mode fs.FileMode, owner string) error {
	if r.onUpload != nil {
		if err, handled := r.onUpload(ctx, path, body, mode, owner); handled {
			return err
		}
	}
	return r.remote.Upload(ctx, path, body, mode, owner)
}

func expiredClientCert(t *testing.T, pki registry.PKI, cn string) ([]byte, []byte) {
	t.Helper()
	caBlock, _ := pem.Decode(pki.CACert)
	ca, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	caKeyBlock, _ := pem.Decode(pki.CAKey)
	caKey, err := x509.ParseECPrivateKey(caKeyBlock.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber:          big.NewInt(777),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-2 * time.Hour),
		NotAfter:              time.Now().Add(-time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func TestReadRegistryTLSEnforcesRoleCAEKUAndExpiry(t *testing.T) {
	t.Parallel()
	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	otherPKI, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	expNodeCert, expNodeKey := expiredClientCert(t, pki, "node")
	expAdminCert, expAdminKey := expiredClientCert(t, pki, "admin")

	makeConn := func(files map[string]string) remote {
		c := newFakeCluster(t)
		h := c.host("root@h1", "10.0.0.2")
		for k, v := range files {
			h.files[k] = v
		}
		return &fakeConn{c: c, n: h}
	}

	validFiles := map[string]string{
		registry.ZotCACert:    string(pki.CACert),
		registry.ZotNodeCert:  string(pki.NodeCert),
		registry.ZotNodeKey:   string(pki.NodeKey),
		registry.ZotAdminCert: string(pki.AdminCert),
		registry.ZotAdminKey:  string(pki.AdminKey),
	}
	if _, err := readRegistryNodeTLS(t.Context(), makeConn(validFiles)); err != nil {
		t.Fatalf("readRegistryNodeTLS valid: %v", err)
	}
	if _, err := readRegistryAdminTLS(t.Context(), makeConn(validFiles)); err != nil {
		t.Fatalf("readRegistryAdminTLS valid: %v", err)
	}

	nodeBadCases := map[string]map[string]string{
		"admin cert in node path": {
			registry.ZotCACert:   string(pki.CACert),
			registry.ZotNodeCert: string(pki.AdminCert),
			registry.ZotNodeKey:  string(pki.AdminKey),
		},
		"wrong CA": {
			registry.ZotCACert:   string(otherPKI.CACert),
			registry.ZotNodeCert: string(pki.NodeCert),
			registry.ZotNodeKey:  string(pki.NodeKey),
		},
		"server cert in node path": {
			registry.ZotCACert:   string(pki.CACert),
			registry.ZotNodeCert: string(pki.ServerCert),
			registry.ZotNodeKey:  string(pki.ServerKey),
		},
		"expired node cert": {
			registry.ZotCACert:   string(pki.CACert),
			registry.ZotNodeCert: string(expNodeCert),
			registry.ZotNodeKey:  string(expNodeKey),
		},
	}
	for name, files := range nodeBadCases {
		t.Run("node/"+name, func(t *testing.T) {
			if _, err := readRegistryNodeTLS(t.Context(), makeConn(files)); err == nil {
				t.Errorf("readRegistryNodeTLS accepted %s", name)
			}
		})
	}

	adminBadCases := map[string]map[string]string{
		"node cert in admin path": {
			registry.ZotCACert:    string(pki.CACert),
			registry.ZotAdminCert: string(pki.NodeCert),
			registry.ZotAdminKey:  string(pki.NodeKey),
		},
		"wrong CA": {
			registry.ZotCACert:    string(otherPKI.CACert),
			registry.ZotAdminCert: string(pki.AdminCert),
			registry.ZotAdminKey:  string(pki.AdminKey),
		},
		"server cert in admin path": {
			registry.ZotCACert:    string(pki.CACert),
			registry.ZotAdminCert: string(pki.ServerCert),
			registry.ZotAdminKey:  string(pki.ServerKey),
		},
		"expired admin cert": {
			registry.ZotCACert:    string(pki.CACert),
			registry.ZotAdminCert: string(expAdminCert),
			registry.ZotAdminKey:  string(expAdminKey),
		},
	}
	for name, files := range adminBadCases {
		t.Run("admin/"+name, func(t *testing.T) {
			if _, err := readRegistryAdminTLS(t.Context(), makeConn(files)); err == nil {
				t.Errorf("readRegistryAdminTLS accepted %s", name)
			}
		})
	}
}

func TestReadRegistryTLSReturnsBareCauseOnLockLossAcrossCommands(t *testing.T) {
	t.Parallel()
	interrupted := errors.New("interrupted")
	for _, cmdCase := range []struct {
		name      string
		preLock   bool
		wantCause error
		run       func(t *testing.T, ctx context.Context, c *fakeCluster, env Env, appDir, checkoutDir string) error
	}{
		{
			name:      "cluster node-add worker",
			wantCause: errLockLost,
			run: func(t *testing.T, ctx context.Context, c *fakeCluster, env Env, _, _ string) error {
				c.host("root@h2", "10.0.0.3")
				return runCLI(ctx, env, "cluster", "node-add", "-y", "root@h2")
			},
		},
		{
			name:      "deploy with build",
			wantCause: errLockLost,
			run: func(t *testing.T, ctx context.Context, _ *fakeCluster, env Env, appDir, _ string) error {
				env.Dir = appDir
				return runCLI(ctx, env, "deploy", "-y")
			},
		},
		{
			name:      "deploy --remove",
			preLock:   true,
			wantCause: interrupted,
			run: func(t *testing.T, ctx context.Context, c *fakeCluster, env Env, appDir, _ string) error {
				hasApp(t, c)
				env.Dir = appDir
				return runCLI(ctx, env, "deploy", "--remove", "-y")
			},
		},
		{
			name:      "dev console deploy",
			wantCause: errLockLost,
			run: func(t *testing.T, ctx context.Context, _ *fakeCluster, env Env, _, checkoutDir string) error {
				return runCLI(ctx, env, "dev", "console", "deploy", checkoutDir)
			},
		},
	} {
		t.Run(cmdCase.name, func(t *testing.T) {
			t.Parallel()
			c, home := fakeProd(t)
			var out bytes.Buffer
			baseEnv := fakeEnvFor(c, home, &out)
			if err := runCLI(t.Context(), baseEnv, "cluster", "node-add", "-y", "root@h1"); err != nil {
				t.Fatalf("bootstrap cp: %v\n%s", err, out.String())
			}
			appDir := t.TempDir()
			if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte("version: \"1.0\"\nproject: acme\nenvironment: main\nname: web\ncontainers:\n  web:\n    build: .\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			checkoutDir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(checkoutDir, "cmd", "console"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(checkoutDir, "cmd", "console", "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(checkoutDir, "LICENSE"), []byte("Apache-2.0\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			out.Reset()
			env := fakeEnvFor(c, home, &out)
			env.Docker, _ = fakeDocker(t)
			env.Go, _ = fakeGo(t)
			env.Connect = func(ctx context.Context, target string, hostKey ssh.PublicKey) (remote, ssh.PublicKey, error) {
				r, key, err := c.connect(ctx, target, hostKey)
				if err != nil {
					return nil, nil, err
				}
				return &interceptRemote{
					remote: r,
					onRun: func(ctx context.Context, cmd string, _ io.Reader) (sshclient.Result, error, bool) {
						if cmd == "cat "+registry.ZotCACert {
							if cmdCase.preLock {
								cancel(interrupted)
							} else {
								c.dropLock()
							}
							<-ctx.Done()
							return sshclient.Result{}, ctx.Err(), true
						}
						return sshclient.Result{}, nil, false
					},
				}, key, nil
			}
			err := cmdCase.run(t, ctx, c, env, appDir, checkoutDir)
			if err == nil {
				t.Fatal("command succeeded after lock drop / cancel")
			}
			if err.Error() != cmdCase.wantCause.Error() {
				t.Errorf("error = %q, want bare %q", err.Error(), cmdCase.wantCause.Error())
			}
		})
	}
}

func TestUploadZotPKIFailureMidBootstrapCleansPartialPKI(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		failDir        bool
		failUploadPath string
	}{
		{name: "zotDirScript failure", failDir: true},
		{name: "mid-upload failure on server.key", failUploadPath: registry.ZotServerKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, home := fakeProd(t)
			var out bytes.Buffer
			env := fakeEnvFor(c, home, &out)
			env.Connect = func(ctx context.Context, target string, hostKey ssh.PublicKey) (remote, ssh.PublicKey, error) {
				r, key, err := c.connect(ctx, target, hostKey)
				if err != nil {
					return nil, nil, err
				}
				return &interceptRemote{
					remote: r,
					onRun: func(_ context.Context, cmd string, _ io.Reader) (sshclient.Result, error, bool) {
						if tc.failDir && cmd == zotDirScript {
							res, err := fail(1, "mkdir: permission denied")
							return res, err, true
						}
						return sshclient.Result{}, nil, false
					},
					onUpload: func(_ context.Context, path string, _ io.Reader, _ fs.FileMode, _ string) (error, bool) {
						if tc.failUploadPath != "" && path == tc.failUploadPath {
							return errors.New("upload disk full"), true
						}
						return nil, false
					},
				}, key, nil
			}
			err := runCLI(t.Context(), env, "cluster", "node-add", "-y", "root@h1")
			if err == nil {
				t.Fatal("control plane bootstrap succeeded despite PKI upload failure")
			}
			h1 := c.hosts["root@h1"]
			c.mu.Lock()
			defer c.mu.Unlock()
			for p := range h1.files {
				if strings.HasPrefix(p, registry.ZotDir+"/") {
					t.Errorf("partial PKI file %s remained after rollback", p)
				}
			}
		})
	}
}

func TestMissingOrCorruptZotPKIRefusesBeforeMutation(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) (*fakeCluster, string) {
		t.Helper()
		c, home := fakeProd(t)
		var out bytes.Buffer
		if err := runCLI(t.Context(), fakeEnvFor(c, home, &out), "cluster", "node-add", "-y", "root@h1"); err != nil {
			t.Fatalf("bootstrap: %v\n%s", err, out.String())
		}
		h1 := c.hosts["root@h1"]
		c.mu.Lock()
		for p := range h1.files {
			if strings.HasPrefix(p, registry.ZotDir+"/") {
				delete(h1.files, p)
			}
		}
		c.mu.Unlock()
		return c, home
	}

	t.Run("worker join refuses before touching worker", func(t *testing.T) {
		t.Parallel()
		c, home := setup(t)
		c.host("root@h2", "10.0.0.3")
		var out bytes.Buffer
		if err := runCLI(t.Context(), fakeEnvFor(c, home, &out), "cluster", "node-add", "-y", "root@h2"); err == nil {
			t.Fatal("worker node-add succeeded without CP Zot PKI")
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if _, added := c.orch.added["node2"]; added {
			t.Error("worker AddNode was called despite missing Zot PKI")
		}
	})

	t.Run("deploy with build refuses before Deploy", func(t *testing.T) {
		t.Parallel()
		c, home := setup(t)
		appDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte("version: \"1.0\"\nproject: acme\nenvironment: main\nname: web\ncontainers:\n  web:\n    build: .\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Dir = appDir
		if err := runCLI(t.Context(), env, "deploy", "-y"); err == nil {
			t.Fatal("deploy with build succeeded without CP Zot PKI")
		}
		if len(c.orch.made("Deploy ")) != 0 {
			t.Errorf("Deploy called despite missing Zot PKI: %v", c.orch.made("Deploy "))
		}
	})

	t.Run("image-only deploy succeeds without Zot PKI", func(t *testing.T) {
		t.Parallel()
		c, home := setup(t)
		appDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte("version: \"1.0\"\nproject: acme\nenvironment: main\nname: web\ncontainers:\n  web:\n    image: busybox:1.37\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Dir = appDir
		if err := runCLI(t.Context(), env, "deploy", "-y"); err != nil {
			t.Fatalf("image-only deploy failed without Zot PKI: %v\n%s", err, out.String())
		}
	})

	t.Run("deploy --remove refuses before Remove", func(t *testing.T) {
		t.Parallel()
		c, home := setup(t)
		hasApp(t, c)
		appDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte("version: \"1.0\"\nproject: acme\nenvironment: main\nname: web\ncontainers:\n  web:\n    image: busybox:1.37\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Dir = appDir
		if err := runCLI(t.Context(), env, "deploy", "--remove", "-y"); err == nil {
			t.Fatal("deploy --remove succeeded without CP Zot PKI")
		}
		if len(c.orch.made("Remove ")) != 0 {
			t.Errorf("Remove called despite missing Zot PKI: %v", c.orch.made("Remove "))
		}
	})

	t.Run("dev console deploy refuses before RunConsole", func(t *testing.T) {
		t.Parallel()
		c, home := setup(t)
		checkoutDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(checkoutDir, "cmd", "console"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(checkoutDir, "cmd", "console", "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		before := len(c.orch.made("RunConsole "))
		var out bytes.Buffer
		if err := runCLI(t.Context(), fakeEnvFor(c, home, &out), "dev", "console", "deploy", checkoutDir); err == nil {
			t.Fatal("dev console deploy succeeded without CP Zot PKI")
		}
		if len(c.orch.made("RunConsole ")) != before {
			t.Errorf("RunConsole called despite missing Zot PKI")
		}
	})
}

func TestClusterApplyPassesClonedNodeRegistryTLSToWorkers(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
	commitClusterDir(t, home, "bootstrap cp and worker")
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("single-shot cluster apply: %v\n%s", err, stderr)
	}
	h1 := c.hosts["root@h1"]
	for _, name := range []string{"node1", "node2"} {
		got := c.orch.added[name].RegistryTLS
		if !got.Valid() {
			t.Fatalf("%s: AddNode received invalid RegistryTLS", name)
		}
		if string(got.CACert) != h1.files[registry.ZotCACert] ||
			string(got.ClientCert) != h1.files[registry.ZotNodeCert] ||
			string(got.ClientKey) != h1.files[registry.ZotNodeKey] {
			t.Errorf("%s: AddNode RegistryTLS doesn't match CP ca.crt + node.{crt,key}", name)
		}
		if string(got.ClientKey) == h1.files[registry.ZotAdminKey] || string(got.ClientKey) == h1.files[registry.ZotCAKey] {
			t.Errorf("%s: AddNode received admin or CA private key", name)
		}
	}

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
  node3:
    target: root@h3
`)
	commitClusterDir(t, home, "scale out worker node3")
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("scale-out cluster apply: %v\n%s", err, stderr)
	}
	got3 := c.orch.added["node3"].RegistryTLS
	if !got3.Valid() || string(got3.ClientKey) != h1.files[registry.ZotNodeKey] {
		t.Errorf("node3: AddNode RegistryTLS didn't match CP node key")
	}
}

func TestStartMTLSRegistryTestHarnessEnforcesAdminMTLS(t *testing.T) {
	t.Parallel()
	c := newFakeCluster(t)
	h1 := c.host("root@h1", "127.0.0.1")
	h1.server = true
	pki, err := registry.GeneratePKI(netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range pki.Files() {
		h1.files[f.Path] = string(f.Content)
	}

	plainResp, err := http.Get("http://" + c.registry + "/v2/")
	if err == nil {
		plainResp.Body.Close()
		if plainResp.StatusCode == http.StatusOK {
			t.Error("harness accepted plain HTTP")
		}
	}

	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(pki.CACert)
	noCertClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}}}
	if resp, err := noCertClient.Get("https://" + c.registry + "/v2/"); err == nil {
		resp.Body.Close()
		t.Errorf("harness accepted missing client cert: status %d", resp.StatusCode)
	}

	nodePair, err := tls.X509KeyPair(pki.NodeCert, pki.NodeKey)
	if err != nil {
		t.Fatal(err)
	}
	nodeClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{nodePair}}}}
	resp, err := nodeClient.Get("https://" + c.registry + "/v2/")
	if err != nil {
		t.Fatalf("node mTLS request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("harness status for CN=node = %d, want 403", resp.StatusCode)
	}

	adminPair, err := tls.X509KeyPair(pki.AdminCert, pki.AdminKey)
	if err != nil {
		t.Fatal(err)
	}
	adminClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{adminPair}}}}
	resp, err = adminClient.Get("https://" + c.registry + "/v2/")
	if err != nil {
		t.Fatalf("admin mTLS request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("harness status for CN=admin = %d, want 200", resp.StatusCode)
	}
}
