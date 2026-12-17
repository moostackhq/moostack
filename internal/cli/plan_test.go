package cli

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/random"
	ggcrremote "github.com/google/go-containerregistry/pkg/v1/remote"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

type probeTerminal struct {
	out          *bytes.Buffer
	readLine     func() (string, error)
	readPassword func() ([]byte, error)
	closed       bool
}

func (p *probeTerminal) Write(b []byte) (int, error) { return p.out.Write(b) }
func (p *probeTerminal) ReadLine() (string, error)   { return p.readLine() }
func (p *probeTerminal) ReadPassword() ([]byte, error) {
	if p.readPassword != nil {
		return p.readPassword()
	}
	return nil, io.EOF
}
func (p *probeTerminal) Close() error {
	p.closed = true
	return nil
}

func runPlanCmd(t *testing.T, ctx context.Context, c *fakeCluster, home, dir string, term terminal.Terminal, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Dir = dir
	env.Stderr = &errOut
	if term != nil {
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			if closer, ok := term.(io.Closer); ok {
				return term, closer
			}
			return term, io.NopCloser(nil)
		}
	}
	err = New(env).Run(ctx, append([]string{"mooctl", "-c", "prod"}, args...))
	return out.String(), errOut.String(), err
}

func TestClusterDomainPlanAndConfirmationFlow(t *testing.T) {
	t.Parallel()

	t.Run("non-interactive without -y prints plan and refuses without locking or mutating", func(t *testing.T) {
		c, home := prodWithANode(t)
		c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("198.51.100.42")}
		head := headOf(t, home)
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain", "c1.example.com")
		if err == nil {
			t.Fatalf("expected error without terminal or -y\nstdout: %s\nstderr: %s", stdout, stderr)
		}
		if !strings.Contains(err.Error(), "-y") || !strings.Contains(err.Error(), "--yes") {
			t.Errorf("error %q should point to -y/--yes", err)
		}
		if stdout != "" {
			t.Errorf("stdout = %q, want empty", stdout)
		}
		for _, want := range []string{
			"prod",
			"c1.example.com",
			"https://console.c1.example.com",
			"198.51.100.42",
			"Warnings:",
			"default_host",
		} {
			if !strings.Contains(stderr, want) {
				t.Errorf("stderr missing %q:\n%s", want, stderr)
			}
		}
		unchanged(t, c, home, head)
	})

	t.Run("interactive answers: enter, n, maybe, EOF abort without locking; y/Y/yes/YES apply", func(t *testing.T) {
		for _, ans := range []struct {
			name string
			line string
			eof  bool
		}{
			{"enter", "", false},
			{"n", "n", false},
			{"no", "no", false},
			{"other", "sure", false},
			{"eof", "", true},
		} {
			t.Run("decline_"+ans.name, func(t *testing.T) {
				c, home := prodWithANode(t)
				head := headOf(t, home)
				var asked bytes.Buffer
				lockDuringPrompt := false
				pt := &probeTerminal{
					out: &asked,
					readLine: func() (string, error) {
						c.mu.Lock()
						lockDuringPrompt = c.locked
						c.mu.Unlock()
						if ans.eof {
							return "", io.EOF
						}
						return ans.line, nil
					},
				}
				stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "domain", "c1.example.com")
				if !errors.Is(err, errAborted) || stdout != "" {
					t.Fatalf("expected errAborted and empty stdout for %q, got %v\nstdout: %s\nstderr: %s", ans.line, err, stdout, stderr)
				}
				if lockDuringPrompt {
					t.Error("operation lock was held during confirmation prompt")
				}
				wantPrompt := "Apply? [y/N]: "
				if ans.eof {
					wantPrompt = "Apply? [y/N]: \n"
				}
				if asked.String() != wantPrompt {
					t.Errorf("prompt = %q, want %q", asked.String(), wantPrompt)
				}
				if !pt.closed {
					t.Error("terminal was not closed")
				}
				unchanged(t, c, home, head)
			})
		}

		for _, line := range []string{"y", "Y", "yes", "YES", "  YeS  "} {
			t.Run("accept_"+strings.TrimSpace(line), func(t *testing.T) {
				c, home := prodWithANode(t)
				c.hosts["root@h1"].public = netip.MustParseAddr("192.0.2.10")
				var asked bytes.Buffer
				lockDuringPrompt := false
				pt := &probeTerminal{
					out: &asked,
					readLine: func() (string, error) {
						c.mu.Lock()
						lockDuringPrompt = c.locked
						c.mu.Unlock()
						return line, nil
					},
				}
				stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "domain", "c1.example.com")
				if err != nil {
					t.Fatalf("cluster domain with %q: %v\nstderr:\n%s", line, err, stderr)
				}
				if lockDuringPrompt {
					t.Error("operation lock was held during confirmation prompt")
				}
				if asked.String() != "Apply? [y/N]: " {
					t.Errorf("prompt = %q, want %q", asked.String(), "Apply? [y/N]: ")
				}
				if stdout != "Cluster domain: c1.example.com\n" {
					t.Errorf("stdout = %q", stdout)
				}
				if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" {
					t.Errorf("domain = %q, want c1.example.com", d.Cluster.Domain)
				}
			})
		}
	})

	t.Run("Ctrl-C during prompt aborts without locking or mutating", func(t *testing.T) {
		c, home := prodWithANode(t)
		head := headOf(t, home)
		cause := errors.New("interrupted")
		ctx, cancel := context.WithCancelCause(t.Context())
		var asked bytes.Buffer
		pt := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				cancel(cause)
				<-ctx.Done()
				return "", io.EOF
			},
		}
		stdout, _, err := runPlanCmd(t, ctx, c, home, home, pt, "cluster", "domain", "c1.example.com")
		if !errors.Is(err, cause) || err.Error() != "interrupted" || stdout != "" {
			t.Fatalf("got err=%v stdout=%q, want bare cause %q", err, stdout, cause)
		}
		if asked.String() != "Apply? [y/N]: \n" {
			t.Errorf("prompt = %q, want trailing newline", asked.String())
		}
		unchanged(t, c, home, head)
	})

	t.Run("-y and --yes print plan and apply without opening terminal; matching IP omits mismatch warning", func(t *testing.T) {
		for _, flag := range []string{"-y", "--yes"} {
			t.Run(flag, func(t *testing.T) {
				c, home := prodWithANode(t)
				c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("10.0.0.2")}
				stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain", flag, "c1.example.com")
				if err != nil {
					t.Fatalf("cluster domain %s: %v\nstderr:\n%s", flag, err, stderr)
				}
				if stdout != "Cluster domain: c1.example.com\n" {
					t.Errorf("stdout = %q", stdout)
				}
				if !strings.Contains(stderr, "10.0.0.2") || !strings.Contains(stderr, "https://console.c1.example.com") {
					t.Errorf("stderr missing plan details:\n%s", stderr)
				}
				if strings.Contains(stderr, "Warning:") {
					t.Errorf("unexpected IP mismatch warning when IP matches node private address:\n%s", stderr)
				}
			})
		}
	})

	t.Run("change and remove confirm interactively without --yes", func(t *testing.T) {
		c, home := prodWithANode(t)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain", "-y", "c1.example.com"); err != nil {
			t.Fatalf("set c1: %v\n%s", err, stderr)
		}
		c.dns["console.c2.example.com"] = []netip.Addr{netip.MustParseAddr("10.0.0.2")}
		var asked bytes.Buffer
		pt := &probeTerminal{out: &asked, readLine: func() (string, error) { return "y", nil }}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "domain", "c2.example.com")
		if err != nil {
			t.Fatalf("change domain interactively without --yes: %v\n%s", err, stderr)
		}
		if stdout != "Cluster domain: c2.example.com\n" {
			t.Errorf("stdout = %q", stdout)
		}
		if !strings.Contains(stderr, "c1.example.com -> c2.example.com") {
			t.Errorf("stderr missing domain transition:\n%s", stderr)
		}
		asked.Reset()
		stdout, stderr, err = runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "domain", "--remove")
		if err != nil {
			t.Fatalf("remove domain interactively without --yes: %v\n%s", err, stderr)
		}
		if stdout != "Removed the cluster domain c2.example.com\n" {
			t.Errorf("stdout = %q", stdout)
		}
		if !strings.Contains(stderr, "c2.example.com -> none") {
			t.Errorf("stderr missing domain removal:\n%s", stderr)
		}
	})

	t.Run("read-only cluster domain prints immediately without plan or prompt", func(t *testing.T) {
		c, home := prodWithANode(t)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain", "-y", "c1.example.com"); err != nil {
			t.Fatalf("set: %v\n%s", err, stderr)
		}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain")
		if err != nil {
			t.Fatalf("read domain: %v", err)
		}
		if stdout != "c1.example.com\n" || stderr != "" {
			t.Errorf("stdout=%q stderr=%q", stdout, stderr)
		}
	})
}

func TestNodeAddPlanAndConfirmationFlow(t *testing.T) {
	t.Parallel()

	t.Run("non-interactive without -y prints control-plane plan and refuses without locking or installing", func(t *testing.T) {
		c, home := fakeProd(t)
		head := headOf(t, home)
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "root@h1")
		if err == nil {
			t.Fatalf("expected error without terminal or -y\nstdout: %s\nstderr: %s", stdout, stderr)
		}
		if !strings.Contains(err.Error(), "-y") || !strings.Contains(err.Error(), "--yes") {
			t.Errorf("error %q should point to -y/--yes", err)
		}
		if stdout != "" {
			t.Errorf("stdout = %q, want empty", stdout)
		}
		for _, want := range []string{
			"prod",
			"node1",
			"control plane",
			"root@h1",
			"amd64",
			"1974 MiB",
			"10.0.0.2",
			"192.0.2.10",
			defaultEngine().Version,
		} {
			if !strings.Contains(stderr, want) {
				t.Errorf("stderr missing %q:\n%s", want, stderr)
			}
		}
		if got := nodeNames(t, home); len(got) != 0 {
			t.Errorf("nodes written = %q, want none", got)
		}
		if got := headOf(t, home); got != head {
			t.Errorf("cluster dir committed on refusal")
		}
		if c.locked {
			t.Error("operation lock still held")
		}
	})

	t.Run("interactive confirm does not hold lock during prompt and supports decline and accept", func(t *testing.T) {
		c, home := fakeProd(t)
		var asked bytes.Buffer
		lockDuringPrompt := false
		decline := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				c.mu.Lock()
				lockDuringPrompt = c.locked
				c.mu.Unlock()
				return "", nil
			},
		}
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, decline, "cluster", "node-add", "root@h1")
		if err == nil {
			t.Fatal("expected abort on Enter")
		}
		if lockDuringPrompt {
			t.Error("lock was held during node-add confirmation prompt")
		}
		if len(nodeNames(t, home)) != 0 {
			t.Errorf("node added despite abort")
		}

		asked.Reset()
		accept := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				c.mu.Lock()
				lockDuringPrompt = c.locked
				c.mu.Unlock()
				return "yes", nil
			},
		}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, accept, "cluster", "node-add", "root@h1")
		if err != nil {
			t.Fatalf("node-add accept: %v\n%s", err, stderr)
		}
		if lockDuringPrompt {
			t.Error("lock was held during node-add confirmation prompt")
		}
		if stdout != "Added node1 to prod\n" {
			t.Errorf("stdout = %q", stdout)
		}

		c.hosts["root@h2"].public = netip.Addr{}
		asked.Reset()
		stdout, stderr, err = runPlanCmd(t, t.Context(), c, home, home, accept, "cluster", "node-add", "root@h2")
		if err != nil {
			t.Fatalf("node-add worker accept: %v\n%s", err, stderr)
		}
		if lockDuringPrompt {
			t.Error("lock was held during worker node-add confirmation prompt")
		}
		for _, want := range []string{"node2", "(node)", "root@h2", "10.0.0.3", "public none", defaultEngine().Version} {
			if !strings.Contains(stderr, want) {
				t.Errorf("worker plan missing %q:\n%s", want, stderr)
			}
		}
		if stdout != "Added node2 to prod\n" {
			t.Errorf("stdout = %q", stdout)
		}
	})

	t.Run("-y prints plan and adds node without terminal", func(t *testing.T) {
		c, home := fakeProd(t)
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h1")
		if err != nil {
			t.Fatalf("node-add -y: %v\n%s", err, stderr)
		}
		if stdout != "Added node1 to prod\n" {
			t.Errorf("stdout = %q", stdout)
		}
		if !strings.Contains(stderr, "Plan for cluster prod:") || !strings.Contains(stderr, defaultEngine().Version) {
			t.Errorf("stderr missing plan:\n%s", stderr)
		}
	})
}

func TestNodeRemovePlanAndConfirmationFlow(t *testing.T) {
	t.Parallel()

	t.Run("agent removal shows drain+uninstall, --lose-volumes, and --unreachable consequences without holding lock", func(t *testing.T) {
		c, home := fakeProd(t)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h1"); err != nil {
			t.Fatalf("add h1: %v\n%s", err, stderr)
		}
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h2"); err != nil {
			t.Fatalf("add h2: %v\n%s", err, stderr)
		}

		_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-remove", "--lose-volumes", "node2")
		if err == nil || !strings.Contains(err.Error(), "-y") {
			t.Fatalf("expected non-interactive error pointing to -y, got %v", err)
		}
		for _, want := range []string{"prod", "node2", "(node)", "root@h2", "drain", "uninstall k3s", "--lose-volumes"} {
			if !strings.Contains(stderr, want) {
				t.Errorf("stderr missing %q:\n%s", want, stderr)
			}
		}

		c.hosts["root@h2"].unreachable = true
		var asked bytes.Buffer
		lockDuringPrompt := false
		pt := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				c.mu.Lock()
				lockDuringPrompt = c.locked
				c.mu.Unlock()
				return "y", nil
			},
		}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "node-remove", "--unreachable", "node2")
		if err != nil {
			t.Fatalf("unreachable node-remove: %v\n%s", err, stderr)
		}
		if lockDuringPrompt {
			t.Error("lock was held during node-remove confirmation prompt")
		}
		if !strings.Contains(stderr, "--unreachable") || !strings.Contains(stderr, "leaves k3s on the host") {
			t.Errorf("unreachable plan missing consequence:\n%s", stderr)
		}
		if stdout != "Removed node2 from prod\n" {
			t.Errorf("stdout = %q", stdout)
		}
	})

	t.Run("last node removal warns and prompts interactively without --yes", func(t *testing.T) {
		c, home := fakeProd(t)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h1"); err != nil {
			t.Fatalf("add h1: %v\n%s", err, stderr)
		}
		var asked bytes.Buffer
		lockDuringPrompt := false
		decline := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				c.mu.Lock()
				lockDuringPrompt = c.locked
				c.mu.Unlock()
				return "n", nil
			},
		}
		_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, decline, "cluster", "node-remove", "node1")
		if err == nil {
			t.Fatal("expected abort on n")
		}
		if lockDuringPrompt {
			t.Error("lock was held during last-node prompt")
		}
		for _, want := range []string{"prod", "node1", "control plane", "root@h1", "Warnings:", "last node", "everything running on the cluster"} {
			if !strings.Contains(stderr, want) {
				t.Errorf("last-node plan missing %q:\n%s", want, stderr)
			}
		}
		if len(nodeNames(t, home)) != 1 {
			t.Error("last node was removed despite decline")
		}

		accept := &probeTerminal{out: &asked, readLine: func() (string, error) { return "y", nil }}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, accept, "cluster", "node-remove", "node1")
		if err != nil {
			t.Fatalf("last-node interactive accept without --yes: %v\n%s", err, stderr)
		}
		if stdout != "Removed node1 from prod\n" {
			t.Errorf("stdout = %q", stdout)
		}
		if len(nodeNames(t, home)) != 0 {
			t.Error("last node still in cluster dir")
		}
	})

	t.Run("without control plane (--unreachable) prints plan and confirms before mutating", func(t *testing.T) {
		c, home := fakeProd(t)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h1"); err != nil {
			t.Fatalf("add h1: %v\n%s", err, stderr)
		}
		c.hosts["root@h1"].unreachable = true
		var asked bytes.Buffer
		decline := &probeTerminal{out: &asked, readLine: func() (string, error) { return "", nil }}
		_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, decline, "cluster", "node-remove", "--unreachable", "node1")
		if err == nil {
			t.Fatal("expected abort on Enter")
		}
		for _, want := range []string{"prod", "node1", "control plane", "Warnings:", "last node", "--unreachable"} {
			if !strings.Contains(stderr, want) {
				t.Errorf("without-CP plan missing %q:\n%s", want, stderr)
			}
		}
		if len(nodeNames(t, home)) != 1 {
			t.Error("node1 was removed despite abort")
		}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-remove", "--unreachable", "-y", "node1")
		if err != nil {
			t.Fatalf("without-CP -y: %v\n%s", err, stderr)
		}
		if stdout != "Removed node1 from prod\n" {
			t.Errorf("stdout = %q", stdout)
		}
	})
}

func TestDeployPlanAndConfirmationFlow(t *testing.T) {
	t.Parallel()

	setupWithRegistry := func(t *testing.T) (*fakeCluster, string) {
		t.Helper()
		c, home := fakeProd(t)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h1"); err != nil {
			t.Fatalf("add h1: %v\n%s", err, stderr)
		}
		server := c.startMTLSRegistry(ggcrregistry.New())
		c.registry = server.Listener.Addr().String()
		return c, home
	}

	t.Run("plan shows cluster, app ref, create vs update, containers, recreate, hosts, volumes, cron, and secret names", func(t *testing.T) {
		c, home := setupWithRegistry(t)
		c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("10.0.0.2")}
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain", "-y", "c1.example.com"); err != nil {
			t.Fatalf("domain: %v\n%s", err, stderr)
		}

		keyPath := filepath.Join(home, "id_ed25519")
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", keyPath, "secret", "init", "cluster:acme/main/shop"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		storePath := filepath.Join(prodDir(t, home).Path, "secrets", "acme", "main", "shop.enc.yaml")
		store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: keyPath})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put("DB_URL", secretstore.Secret{Value: "postgres://super-secret-value"}); err != nil {
			t.Fatal(err)
		}
		if err := store.Save(); err != nil {
			t.Fatal(err)
		}

		appDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		writeApp(t, appDir, `name: shop
containers:
  web:
    image: nginx:1
    replicas: 2
    port: 8080
    env:
      DB_URL: "${secrets.DB_URL}"
  db:
    image: postgres:16
    volumes:
      data: /var/lib/postgresql/data
  cache:
    image: redis:7
    volumes:
      data: /data
    rolling: true
  worker:
    image: alpine:3
    rolling: true
  bot:
    image: alpine:3
    replicas: 2
    rolling: false
  store:
    image: alpine:3
    volumes:
      files: /files
    rolling: false
cron:
  cleanup:
    from: worker
    schedule: "0 * * * *"
    command: ["sh", "-c", "true"]
    volumes:
      files: /cron-files
proxy:
  site:
    host: shop.example.com
    to: web
  web:
    default_host: true
    to: web
`)

		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, appDir, nil, "--key", keyPath, "deploy")
		if err == nil || !strings.Contains(err.Error(), "-y") {
			t.Fatalf("expected non-interactive error pointing to -y, got %v\nstdout: %s\nstderr: %s", err, stdout, stderr)
		}
		for _, want := range []string{
			"Plan for cluster prod:",
			"create app acme/main/shop",
			"bot:",
			"cache:",
			"store:",
			"web:",
			"image nginx:1",
			"2 replicas",
			"port 8080",
			"shop.example.com",
			"shop-web.c1.example.com",
			"db:",
			"  Cron:\n    - cleanup: from worker, schedule \"0 * * * *\"\n",
			"  Volumes:\n    - data: local 1Gi (cache:/data, db:/var/lib/postgresql/data)\n    - files: local 1Gi (store:/files, cron/cleanup:/cron-files)\n",
			"  Routes:\n    - site: shop.example.com -> web\n    - web: shop-web.c1.example.com (default) -> web\n",
			"recreate",
			"worker:",
			"Secrets: DB_URL",
		} {
			if !strings.Contains(stderr, want) {
				t.Errorf("create plan missing %q:\n%s", want, stderr)
			}
		}
		if strings.Contains(stderr, "volumes:") {
			t.Errorf("create plan repeated mount paths inline under containers:\n%s", stderr)
		}
		if strings.Contains(stderr, "super-secret-value") {
			t.Errorf("plan leaked secret value:\n%s", stderr)
		}
		for _, line := range strings.Split(stderr, "\n") {
			if strings.Contains(line, "- web:") && strings.Contains(line, "recreate") {
				t.Errorf("rolling web container should not be flagged recreate: %s", line)
			}
			if strings.Contains(line, "- cache:") && strings.Contains(line, "recreate") {
				t.Errorf("rolling:true cache container should not be flagged recreate: %s", line)
			}
			if strings.Contains(line, "- worker:") && strings.Contains(line, "recreate") {
				t.Errorf("rolling:true worker container without volumes should not be flagged recreate: %s", line)
			}
			if strings.Contains(line, "- db:") && !strings.Contains(line, "recreate") {
				t.Errorf("db container with volume and default rolling should be flagged recreate: %s", line)
			}
			if strings.Contains(line, "- bot:") && (!strings.Contains(line, "2 replicas") || !strings.Contains(line, "recreate")) {
				t.Errorf("bot container without volumes and rolling:false should show 2 replicas and recreate: %s", line)
			}
			if strings.Contains(line, "- store:") && !strings.Contains(line, "recreate") {
				t.Errorf("store container with volume and rolling:false should be flagged recreate: %s", line)
			}
		}

		stdout, stderr, err = runPlanCmd(t, t.Context(), c, home, appDir, nil, "--key", keyPath, "deploy", "-y")
		if err != nil {
			t.Fatalf("deploy -y: %v\n%s", err, stderr)
		}
		if !strings.Contains(stdout, "Deployed shop to prod") {
			t.Errorf("stdout = %q", stdout)
		}
		if !strings.Contains(stderr, "create app acme/main/shop") {
			t.Errorf("first deploy -y missing create plan:\n%s", stderr)
		}
		wantStrategies := map[string]model.DeployStrategy{
			"bot":    model.StrategyRecreate,
			"cache":  model.StrategyRolling,
			"db":     model.StrategyDefault,
			"store":  model.StrategyRecreate,
			"web":    model.StrategyDefault,
			"worker": model.StrategyRolling,
		}
		deployed := c.orch.deployed["shop"]
		if len(deployed.Containers) != len(wantStrategies) {
			t.Fatalf("deployed containers = %d, want %d", len(deployed.Containers), len(wantStrategies))
		}
		for _, dc := range deployed.Containers {
			if want, ok := wantStrategies[dc.Name]; !ok || dc.Strategy != want {
				t.Errorf("deployed container %s strategy = %v, want %v", dc.Name, dc.Strategy, want)
			}
		}

		_, stderr, err = runPlanCmd(t, t.Context(), c, home, appDir, nil, "--key", keyPath, "deploy", "--yes")
		if err != nil {
			t.Fatalf("second deploy --yes: %v\n%s", err, stderr)
		}
		if !strings.Contains(stderr, "update app acme/main/shop") {
			t.Errorf("second deploy missing update plan:\n%s", stderr)
		}
	})

	t.Run("environment file rolling overrides update deploy plan and deployed strategy", func(t *testing.T) {
		c, home := setupWithRegistry(t)
		keyPath := filepath.Join(home, "id_ed25519")
		appDir := t.TempDir()
		writeApp(t, appDir, `name: shop
containers:
  web:
    image: nginx:1
    replicas: 2
  bot:
    image: alpine:3
    rolling: false
  store:
    image: alpine:3
    volumes:
      files: /files
    rolling: true
`)
		if err := os.WriteFile(filepath.Join(appDir, "app.prod.yaml"), []byte(`environment: prod
containers:
  web:
    rolling: false
  bot:
    rolling: true
  store:
    rolling: null
`), 0o644); err != nil {
			t.Fatal(err)
		}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, appDir, nil, "--key", keyPath, "deploy", "prod", "-y")
		if err != nil {
			t.Fatalf("deploy prod -y: %v\n%s", err, stderr)
		}
		if !strings.Contains(stdout, "Deployed shop to prod") {
			t.Errorf("stdout = %q", stdout)
		}
		plan := stderr
		if idx := strings.Index(plan, "\nDeploying "); idx >= 0 {
			plan = plan[:idx+1]
		}
		golden(t, "deploy-rolling.golden", plan)
		wantStrategies := map[string]model.DeployStrategy{
			"bot":   model.StrategyRolling,
			"store": model.StrategyDefault,
			"web":   model.StrategyRecreate,
		}
		deployed := c.orch.deployed["shop"]
		if len(deployed.Containers) != len(wantStrategies) {
			t.Fatalf("deployed containers = %d, want %d", len(deployed.Containers), len(wantStrategies))
		}
		for _, dc := range deployed.Containers {
			if want, ok := wantStrategies[dc.Name]; !ok || dc.Strategy != want {
				t.Errorf("deployed container %s strategy = %v, want %v", dc.Name, dc.Strategy, want)
			}
		}
	})

	t.Run("secret decryption and image builds run only after confirmation and without lock during prompt", func(t *testing.T) {
		c, home := setupWithRegistry(t)
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		pass := []byte("my-passphrase")
		block, err := ssh.MarshalPrivateKeyWithPassphrase(priv, "op@test", pass)
		if err != nil {
			t.Fatal(err)
		}
		encKey := filepath.Join(home, "id_ed25519_enc")
		if err := os.WriteFile(encKey, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
		sp, _ := ssh.NewPublicKey(pub)
		if err := os.WriteFile(encKey+".pub", append(bytes.TrimSpace(ssh.MarshalAuthorizedKey(sp)), " op@test\n"...), 0o644); err != nil {
			t.Fatal(err)
		}
		keyPath := filepath.Join(home, "id_ed25519")
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", keyPath, "secret", "init", "cluster:acme/main/shop"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		storePath := filepath.Join(prodDir(t, home).Path, "secrets", "acme", "main", "shop.enc.yaml")
		store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: keyPath})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := secretstore.ParseRecipient(string(ssh.MarshalAuthorizedKey(sp)))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AddRecipient(rec); err != nil {
			t.Fatal(err)
		}
		if err := store.Put("API_KEY", secretstore.Secret{Value: "secret-123"}); err != nil {
			t.Fatal(err)
		}
		if err := store.Save(); err != nil {
			t.Fatal(err)
		}

		appDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		writeApp(t, appDir, `name: shop
containers:
  web:
    build:
      dockerfile: .
    env:
      API_KEY: "${secrets.API_KEY}"
`)
		dockerRan := filepath.Join(t.TempDir(), "docker-ran")
		fakeDocker := filepath.Join(t.TempDir(), "fake-docker")
		script := "#!/bin/sh\necho ran > " + dockerRan + "\nexit 1\n"
		if err := os.WriteFile(fakeDocker, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}

		var events []string
		var asked bytes.Buffer
		lockDuringPrompt := false
		declineTerm := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				c.mu.Lock()
				lockDuringPrompt = c.locked
				c.mu.Unlock()
				events = append(events, "confirm")
				return "n", nil
			},
			readPassword: func() ([]byte, error) {
				events = append(events, "passphrase")
				return pass, nil
			},
		}
		var out, errOut bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Dir = appDir
		env.Stderr = &errOut
		env.Docker = fakeDocker
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return declineTerm, declineTerm }
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", encKey, "deploy"})
		if err == nil {
			t.Fatal("expected abort on decline")
		}
		if lockDuringPrompt {
			t.Error("lock was held during deploy confirmation prompt")
		}
		if len(events) != 1 || events[0] != "confirm" {
			t.Errorf("events on decline = %v, want [confirm] (passphrase must not run before confirm)", events)
		}
		if _, statErr := os.Stat(dockerRan); statErr == nil {
			t.Error("docker ran before confirmation was accepted")
		}
		if !strings.Contains(errOut.String(), "build dockerfile .") || !strings.Contains(errOut.String(), "Secrets: API_KEY") {
			t.Errorf("plan missing build source or secret names:\n%s", errOut.String())
		}

		events = nil
		asked.Reset()
		acceptTerm := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				events = append(events, "confirm")
				return "y", nil
			},
			readPassword: func() ([]byte, error) {
				events = append(events, "passphrase")
				return pass, nil
			},
		}
		out.Reset()
		errOut.Reset()
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return acceptTerm, acceptTerm }
		_ = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", encKey, "deploy"})
		if len(events) != 2 || events[0] != "confirm" || events[1] != "passphrase" {
			t.Errorf("events on accept = %v, want [confirm passphrase]", events)
		}
		if _, statErr := os.Stat(dockerRan); statErr != nil {
			t.Error("docker should have run after confirmation")
		}
	})
}

func TestDeployRemovePlanAndConfirmationFlow(t *testing.T) {
	t.Parallel()

	c, home := fakeProd(t)
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h1"); err != nil {
		t.Fatalf("add h1: %v\n%s", err, stderr)
	}
	server := c.startMTLSRegistry(ggcrregistry.New())
	c.registry = server.Listener.Addr().String()

	appDir := t.TempDir()
	writeApp(t, appDir, `name: shop
containers:
  web:
    image: nginx:1
  db:
    image: postgres:16
    volumes:
      data: /var/lib/postgresql/data
`)
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, appDir, nil, "deploy", "-y"); err != nil {
		t.Fatalf("deploy -y: %v\n%s", err, stderr)
	}
	img, err := random.Image(64, 1)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := name.NewTag(c.registryHost() + "/acme/main/shop/web:live")
	if err != nil {
		t.Fatal(err)
	}
	if err := ggcrremote.Write(tag, img, c.registryOpt()); err != nil {
		t.Fatal(err)
	}

	stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, appDir, nil, "deploy", "--remove")
	if err == nil || !strings.Contains(err.Error(), "-y") {
		t.Fatalf("expected non-interactive error pointing to -y, got %v\nstdout: %s\nstderr: %s", err, stdout, stderr)
	}
	for _, want := range []string{
		"Plan for cluster prod:",
		"remove app acme/main/shop",
		"Containers deleted: db, web",
		"Cron jobs deleted: none",
		"Volumes deleted: data",
		"acme/main/shop/web:live",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("remove plan missing %q:\n%s", want, stderr)
		}
	}
	if _, exists := c.apps["shop"]; !exists {
		t.Fatal("app was removed despite non-interactive refusal")
	}

	var asked bytes.Buffer
	lockDuringPrompt := false
	pt := &probeTerminal{
		out: &asked,
		readLine: func() (string, error) {
			c.mu.Lock()
			lockDuringPrompt = c.locked
			c.mu.Unlock()
			return "y", nil
		},
	}
	stdout, stderr, err = runPlanCmd(t, t.Context(), c, home, appDir, pt, "deploy", "--remove")
	if err != nil {
		t.Fatalf("deploy --remove interactive accept: %v\n%s", err, stderr)
	}
	if lockDuringPrompt {
		t.Error("lock was held during deploy --remove confirmation prompt")
	}
	if stdout != "Removed shop from prod\n" {
		t.Errorf("stdout = %q", stdout)
	}
	if _, exists := c.apps["shop"]; exists {
		t.Error("app still exists after confirmed removal")
	}

	t.Run("detects control plane change pushed to remote during prompt", func(t *testing.T) {
		c2, home2 := prodWithANode(t)
		remote := withRemote(t, c2, home2)
		appDir2 := t.TempDir()
		writeApp(t, appDir2, `name: shop
containers:
  web:
    image: nginx:1
    port: 80
`)
		if _, stderr, err := runPlanCmd(t, t.Context(), c2, home2, appDir2, nil, "deploy", "-y"); err != nil {
			t.Fatalf("deploy: %v\n%s", err, stderr)
		}
		var asked bytes.Buffer
		pt := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				other := filepath.Join(t.TempDir(), "other")
				git(t, home2, "clone", "--quiet", remote, other)
				git(t, other, "config", "user.name", "Other")
				git(t, other, "config", "user.email", "other@example.com")
				theirs, err := clusterdir.Open(other)
				if err != nil {
					t.Fatal(err)
				}
				if err := theirs.RemoveNode("node1"); err != nil {
					t.Fatal(err)
				}
				git(t, other, "commit", "--quiet", "-am", "remove control plane")
				git(t, other, "push", "--quiet")
				return "y", nil
			},
		}
		_, _, err := runPlanCmd(t, t.Context(), c2, home2, appDir2, pt, "deploy", "--remove")
		if err == nil || !strings.Contains(err.Error(), "control plane changed in the remote meanwhile") {
			t.Fatalf("expected control plane changed error, got %v", err)
		}
		if _, exists := c2.apps["shop"]; !exists {
			t.Error("app was removed despite control plane change in remote")
		}
	})
}

func TestDeployPullsUpdatedSecretFromRemoteAfterConfirmation(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	remote := withRemote(t, c, home)
	keyPath := filepath.Join(home, "id_ed25519")

	relStore := filepath.Join("secrets", "acme", "main", "shop.enc.yaml")
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", keyPath, "secret", "init", "cluster:acme/main/shop"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	storePath := filepath.Join(prodDir(t, home).Path, relStore)
	store, err := secretstore.Unlock(storePath, secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("API_KEY", secretstore.Secret{Value: "old-secret"}); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(); err != nil {
		t.Fatal(err)
	}
	git(t, prodDir(t, home).Path, "add", relStore)
	git(t, prodDir(t, home).Path, "commit", "--quiet", "-m", "add secret")
	git(t, prodDir(t, home).Path, "push", "--quiet")

	appDir := t.TempDir()
	writeApp(t, appDir, `name: shop
containers:
  web:
    image: nginx:1
    port: 80
    env:
      API_KEY: "${secrets.API_KEY}"
`)

	var asked bytes.Buffer
	pt := &probeTerminal{
		out: &asked,
		readLine: func() (string, error) {
			other := filepath.Join(t.TempDir(), "other")
			git(t, home, "clone", "--quiet", remote, other)
			git(t, other, "config", "user.name", "Other")
			git(t, other, "config", "user.email", "other@example.com")
			s, err := secretstore.Unlock(filepath.Join(other, relStore), secretstore.KeyOptions{Home: home, ConfigDir: filepath.Join(home, ".config"), CacheDir: filepath.Join(home, ".cache"), KeyFile: keyPath})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Put("API_KEY", secretstore.Secret{Value: "new-secret"}); err != nil {
				t.Fatal(err)
			}
			if err := s.Save(); err != nil {
				t.Fatal(err)
			}
			git(t, other, "commit", "--quiet", "-am", "rotate secret")
			git(t, other, "push", "--quiet")
			return "y", nil
		},
	}
	_, stderr, err := runPlanCmd(t, t.Context(), c, home, appDir, pt, "--key", keyPath, "deploy")
	if err == nil || !strings.Contains(err.Error(), "secrets changed in the remote meanwhile; run again") {
		t.Fatalf("expected secrets changed error, got %v\n%s", err, stderr)
	}
	if _, deployed := c.orch.deployed["shop"]; deployed {
		t.Error("app was deployed with stale secrets after remote secret rotation")
	}
}

type readyAfterReturnCtx struct {
	context.Context
	returned <-chan struct{}
}

func (c readyAfterReturnCtx) Done() <-chan struct{} {
	<-c.returned
	for range 8 {
		runtime.Gosched()
	}
	return c.Context.Done()
}

func TestReadTerminalLineConcurrentCancelReturnsCauseAndNewline(t *testing.T) {
	t.Parallel()
	cause := errors.New("interrupted")
	for range 200 {
		base, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		returned := make(chan struct{})
		var out bytes.Buffer
		pt := &probeTerminal{
			out: &out,
			readLine: func() (string, error) {
				defer close(returned)
				return "y", nil
			},
		}
		line, err := readConfirmLine(readyAfterReturnCtx{Context: base, returned: returned}, pt)
		if !errors.Is(err, cause) || line != "" {
			t.Fatalf("readConfirmLine = (%q, %v), want (\"\", %v)", line, err, cause)
		}
		if out.String() != "\n" {
			t.Fatalf("terminal output = %q, want newline", out.String())
		}
	}
}

func TestConfirmPlanPartitionsAndFlagBoundaries(t *testing.T) {
	t.Parallel()
	t.Run("pre-canceled context aborts before printing or prompting", func(t *testing.T) {
		c, home := prodWithANode(t)
		cause := errors.New("interrupted")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		var asked bytes.Buffer
		opened := false
		env := fakeEnvFor(c, home, &bytes.Buffer{})
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			opened = true
			pt := &probeTerminal{out: &asked, readLine: func() (string, error) { return "y", nil }}
			return pt, pt
		}
		var stderr bytes.Buffer
		env.Stderr = &stderr
		err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "c1.example.com"})
		if !errors.Is(err, cause) {
			t.Fatalf("err = %v, want %v", err, cause)
		}
		if opened {
			t.Error("opened terminal on pre-canceled context")
		}
	})

	t.Run("non-EOF ReadLine error is wrapped", func(t *testing.T) {
		c, home := prodWithANode(t)
		var asked bytes.Buffer
		pt := &probeTerminal{out: &asked, readLine: func() (string, error) { return "", errors.New("tty read failed") }}
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "domain", "c1.example.com")
		if err == nil || !strings.Contains(err.Error(), "reading confirmation: tty read failed") {
			t.Fatalf("err = %v, want wrapped confirmation read error", err)
		}
	})

	t.Run("-y skips terminal even when terminal is available and --yes=false still prompts", func(t *testing.T) {
		c, home := prodWithANode(t)
		opened := false
		env := fakeEnvFor(c, home, &bytes.Buffer{})
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			opened = true
			pt := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "n", nil }}
			return pt, pt
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"}); err != nil {
			t.Fatalf("domain -y: %v", err)
		}
		if opened {
			t.Error("-y opened terminal when it should skip prompting")
		}

		var asked bytes.Buffer
		pt := &probeTerminal{out: &asked, readLine: func() (string, error) { return "n", nil }}
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "domain", "--yes=false", "c1.example.com")
		if !errors.Is(err, errAborted) {
			t.Fatalf("--yes=false err = %v, want errAborted", err)
		}
	})

	t.Run("excluded commands and global -y reject -y flag", func(t *testing.T) {
		c, home := prodWithANode(t)
		for _, args := range [][]string{
			{"-y", "cluster", "status"},
			{"cluster", "remove", "-y", "prod"},
		} {
			_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, args...)
			if err == nil {
				t.Errorf("mooctl %v unexpectedly succeeded", args)
			}
		}
	})
}

func TestPlanSanitizationIPv4MappedIPv6AndFormatterBranches(t *testing.T) {
	t.Parallel()
	t.Run("ANSI and embedded newlines in untrusted fields cannot forge plan lines", func(t *testing.T) {
		preview := model.App{
			Project:     "acme",
			Environment: "main",
			Name:        "shop",
			Containers: []model.Container{
				{
					Name:     "web",
					Image:    "nginx:1\x1b[31m\n  Action: fake",
					Port:     80,
					Replicas: 1,
					Volumes:  []model.Volume{{Name: "data", Path: "/data\n  Warning: spoofed"}},
				},
				{
					Name:     "worker",
					Replicas: 1,
				},
			},
			Cron: []model.Cron{
				{
					Name:     "c1\x1b[31m\n  ForgedCron: 1",
					Image:    "alpine:3\x1b[32m\n  ForgedCronImg: 1",
					Schedule: "0 3 * * *\x1b[33m\n  ForgedSched: 1",
					Volumes:  []model.Volume{{Name: "data", Path: "/cron\x1b[34m\n  ForgedCronVol: 1"}},
				},
				{Name: "c2", Schedule: "0 4 * * *"},
				{Name: "c3", Schedule: "0 5 * * *"},
			},
		}
		spec := &appfile.File{
			Ref: preview.Ref(),
			Dir: "/work",
			ContainerBuilds: map[string]appfile.Build{
				"worker": {Railpack: "/work/app\n  Secrets: none"},
			},
			CronFrom: map[string]string{
				"c2": "web\x1b[35m\n  ForgedFrom: 1",
			},
			CronBuilds: map[string]appfile.Build{
				"c3": {Railpack: "/work/rp\x1b[36m\n  ForgedCronBuild: 1"},
			},
			Secrets: []appfile.SecretRef{
				{Name: "STRIPE", StoreKey: "PROD_KEY\x1b[31m\n  ForgedSecret: 1"},
			},
		}
		rawPlan := formatDeployPlan(&deploy.DeployPlan{
			ClusterRef:  "prod\x1b[32m\n  Forged: yes",
			Spec:        spec,
			App:         preview,
			SecretStore: deploy.SecretStoreInfo{PlanLabel: "secrets.main.enc.yaml\x1b[31m\n  Injected: yes"},
		})
		for label, p := range map[string]string{"raw": rawPlan, "cleaned": cleanPlan(rawPlan)} {
			if strings.Contains(p, "\x1b") {
				t.Errorf("%s plan contains ANSI escape:\n%q", label, p)
			}
			for _, forged := range []string{
				"\n  Action: fake", "\n  Warning: spoofed", "\n  Secrets: none", "\n  Forged: yes",
				"\n  ForgedCron: 1", "\n  ForgedCronImg: 1", "\n  ForgedSched: 1", "\n  ForgedCronVol: 1",
				"\n  ForgedFrom: 1", "\n  ForgedCronBuild: 1", "\n  ForgedSecret: 1", "\n  Injected: yes",
			} {
				if strings.Contains(p, forged) {
					t.Errorf("%s plan allowed newline injection %q:\n%s", label, forged, p)
				}
			}
		}
		if !strings.Contains(rawPlan, "build railpack app   Secrets: none") {
			t.Errorf("plan missing sanitized railpack build source:\n%s", rawPlan)
		}
		rawRmPlan := formatRemoveAppPlan(&deploy.RemovePlan{
			ClusterRef: "prod",
			App: model.AppState{
				Project: "acme", Environment: "main", Name: "shop",
				Cron: []string{"backup\x1b[31m\n  ForgedRmCron: 1"},
			},
		})
		for label, p := range map[string]string{"raw": rawRmPlan, "cleaned": cleanPlan(rawRmPlan)} {
			if strings.Contains(p, "\x1b") || strings.Contains(p, "\n  ForgedRmCron: 1") {
				t.Errorf("%s remove plan leaked ANSI or newline from state.Cron:\n%q", label, p)
			}
		}
	})

	t.Run("deploy plan consolidates volumes sorted, formats remapped secrets, and omits Volumes section when empty", func(t *testing.T) {
		noVolsApp := model.App{
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		}
		noVols := &appfile.File{Ref: noVolsApp.Ref()}
		if got := formatDeployPlan(&deploy.DeployPlan{ClusterRef: "prod", Spec: noVols, App: noVolsApp}); strings.Contains(got, "Volumes:") {
			t.Errorf("plan with no volumes unexpectedly included Volumes section:\n%s", got)
		}

		sharedApp := model.App{
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []model.Container{
				{Name: "api-worker", Image: "worker:1", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/work/uploads"}, {Name: "assets", Path: "/assets"}}},
				{Name: "api", Image: "api:1", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/srv/uploads"}}},
			},
		}
		shared := &appfile.File{
			Ref: sharedApp.Ref(),
			Secrets: []appfile.SecretRef{
				{Name: "DB_PASSWORD", StoreKey: "DB_PASSWORD"},
				{Name: "STRIPE_KEY", StoreKey: "SHOP_PROD_STRIPE_KEY"},
			},
		}
		got := formatDeployPlan(&deploy.DeployPlan{
			ClusterRef:  "prod",
			Spec:        shared,
			App:         sharedApp,
			Updating:    true,
			SecretStore: deploy.SecretStoreInfo{PlanLabel: "secrets.main.enc.yaml"},
		})
		want := "Plan for cluster prod:\n" +
			"  Action: update app acme/main/shop\n" +
			"  Containers:\n" +
			"    - api-worker: image worker:1, 1 replica, recreate\n" +
			"    - api: image api:1, 1 replica, recreate\n" +
			"  Volumes:\n" +
			"    - assets: local 1Gi (api-worker:/assets)\n" +
			"    - uploads: local 1Gi (api:/srv/uploads, api-worker:/work/uploads)\n" +
			"  Secret store: secrets.main.enc.yaml\n" +
			"  Secrets: DB_PASSWORD, STRIPE_KEY -> SHOP_PROD_STRIPE_KEY\n"
		if got != want {
			t.Errorf("formatDeployPlan:\n got:\n%s\nwant:\n%s", got, want)
		}
	})

	t.Run("IPv4-mapped IPv6, zero addr, plural IPs, and mismatch warning", func(t *testing.T) {
		nodes := []clusterdir.Node{{
			Name:           "node1",
			PrivateAddress: netip.MustParseAddr("10.0.0.2"),
			PublicAddress:  netip.MustParseAddr("192.0.2.10"),
		}}
		mapped := []netip.Addr{netip.MustParseAddr("::ffff:192.0.2.10")}
		if !matchesAnyNode(mapped, nodes) {
			t.Error("matchesAnyNode failed on IPv4-mapped IPv6 matching node public address")
		}
		if matchesAnyNode([]netip.Addr{{}}, []clusterdir.Node{{Name: "n"}}) {
			t.Error("matchesAnyNode falsely matched invalid zero netip.Addr")
		}
		plan := formatClusterPlan(&cluster.Plan{
			Ref:    "prod",
			Engine: defaultEngine(),
			Domain: &cluster.PlannedDomainChange{
				From: "",
				To:   "c1.example.com",
				Resolved: []netip.Addr{
					netip.MustParseAddr("198.51.100.1"),
					netip.MustParseAddr("198.51.100.2"),
				},
				Nodes: nodes,
			},
			Warnings: []string{"resolved IPs do not match any node's public or private address"},
		})
		for _, want := range []string{
			"Resolved IPs: 198.51.100.1, 198.51.100.2",
			"Warnings:\n    - resolved IPs do not match any node's public or private address",
		} {
			if !strings.Contains(plan, want) {
				t.Errorf("domain plan missing %q:\n%s", want, plan)
			}
		}
		mappedPlan := formatClusterPlan(&cluster.Plan{
			Ref:    "prod",
			Engine: defaultEngine(),
			Domain: &cluster.PlannedDomainChange{
				From:     "",
				To:       "c1.example.com",
				Resolved: mapped,
				Nodes:    nodes,
			},
		})
		if !strings.Contains(mappedPlan, "Resolved IP: 192.0.2.10\n") || strings.Contains(mappedPlan, "Warnings:") {
			t.Errorf("mapped IP domain plan:\n%s", mappedPlan)
		}
	})

	t.Run("node-add without interface, remove empty app, and removeWithoutCP control plane", func(t *testing.T) {
		addPlan := formatClusterPlan(&cluster.Plan{
			Ref:    "prod",
			Engine: defaultEngine(),
			AddCP: &cluster.PlannedNodeAdd{
				Node: clusterdir.Node{
					Name:           "node1",
					ControlPlane:   true,
					Target:         "root@h1",
					Architecture:   "amd64",
					MemoryMiB:      1024,
					PrivateAddress: netip.MustParseAddr("10.0.0.2"),
				},
			},
		})
		if !strings.Contains(addPlan, "10.0.0.2, public none\n") {
			t.Errorf("addPlan:\n%s", addPlan)
		}
		rmPlan := formatRemoveAppPlan(&deploy.RemovePlan{ClusterRef: "prod", App: model.AppState{Project: "acme", Environment: "main", Name: "empty"}})
		for _, want := range []string{"Containers deleted: none", "Cron jobs deleted: none", "Volumes deleted: none", "Registry images removed: none"} {
			if !strings.Contains(rmPlan, want) {
				t.Errorf("rmPlan missing %q:\n%s", want, rmPlan)
			}
		}
		cpPlan := formatClusterPlan(&cluster.Plan{
			Ref:    "prod",
			Engine: defaultEngine(),
			RemoveCP: &cluster.PlannedNodeRemove{
				Name:          "node1",
				ControlPlane:  true,
				Node:          clusterdir.Node{Name: "node1", Target: "root@h1", ControlPlane: true},
				InDir:         true,
				LastNode:      true,
				WithoutCP:     true,
				HostReachable: true,
			},
		})
		if !strings.Contains(cpPlan, "uninstall k3s and registry from root@h1\n") || strings.Contains(cpPlan, "control plane unreachable") {
			t.Errorf("cpPlan:\n%s", cpPlan)
		}
	})
}

func TestPostConfirmationDriftGuardsAcrossMutatingCommands(t *testing.T) {
	t.Parallel()
	t.Run("deploy refuses when app flips create to update during prompt", func(t *testing.T) {
		c, home := prodWithANode(t)
		appDir := t.TempDir()
		writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n")
		pt := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				if err := c.orch.Fake.Deploy(t.Context(), model.App{
					Project: "acme", Environment: "main", Name: "shop",
					Containers: []model.Container{{Name: "web", Image: "nginx:old", Port: 80, Replicas: 1}},
				}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				return "y", nil
			},
		}
		_, _, err := runPlanCmd(t, t.Context(), c, home, appDir, pt, "deploy")
		if err == nil || !strings.Contains(err.Error(), "app acme/main/shop on prod changed meanwhile; run again") {
			t.Fatalf("expected create->update drift error, got %v", err)
		}
	})

	t.Run("deploy --remove refuses when containers, volumes, or images change during prompt, and handles decline", func(t *testing.T) {
		c, home := prodWithANode(t)
		reg := c.startMTLSRegistry(ggcrregistry.New())
		c.registry = reg.Listener.Addr().String()
		appDir := t.TempDir()
		writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n")
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, appDir, nil, "deploy", "-y"); err != nil {
			t.Fatalf("deploy: %v\n%s", err, stderr)
		}
		decline := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "n", nil }}
		if _, _, err := runPlanCmd(t, t.Context(), c, home, appDir, decline, "deploy", "--remove"); !errors.Is(err, errAborted) {
			t.Fatalf("deploy --remove decline = %v, want errAborted", err)
		}
		if _, exists := c.apps["shop"]; !exists {
			t.Fatal("app removed despite decline")
		}

		mutateApp := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				if err := c.orch.Fake.Deploy(t.Context(), model.App{
					Project: "acme", Environment: "main", Name: "shop",
					Containers: []model.Container{
						{Name: "web", Image: "nginx:1", Port: 80, Replicas: 1},
						{Name: "db", Image: "postgres:17", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
					},
				}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				return "y", nil
			},
		}
		if _, _, err := runPlanCmd(t, t.Context(), c, home, appDir, mutateApp, "deploy", "--remove"); err == nil || !strings.Contains(err.Error(), "app acme/main/shop on prod changed meanwhile") {
			t.Fatalf("expected app drift error, got %v", err)
		}
		if _, exists := c.apps["shop"]; !exists {
			t.Fatal("app removed despite mid-prompt container/volume addition")
		}

		mutateImages := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				img, err := random.Image(64, 1)
				if err != nil {
					t.Fatal(err)
				}
				tag, err := name.NewTag(c.registryHost() + "/acme/main/shop/db:v2")
				if err != nil {
					t.Fatal(err)
				}
				if err := ggcrremote.Write(tag, img, c.registryOpt()); err != nil {
					t.Fatal(err)
				}
				return "y", nil
			},
		}
		if _, _, err := runPlanCmd(t, t.Context(), c, home, appDir, mutateImages, "deploy", "--remove"); err == nil || !strings.Contains(err.Error(), "images of acme/main/shop on prod changed meanwhile") {
			t.Fatalf("expected image drift error, got %v", err)
		}
		pushed, err := registry.PushedUnder(t.Context(), c.registryHost(), "acme/main/shop", func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", c.registry)
		}, c.registryTLS())
		if err != nil || len(pushed) != 1 {
			t.Fatalf("unplanned image was deleted despite drift: %v (%v)", pushed, err)
		}
	})

	t.Run("node-add re-runs preflight under lock and pulls remote before --name check", func(t *testing.T) {
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		pt := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				c.hosts["root@h2"].k3s = true
				return "y", nil
			},
		}
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "node-add", "root@h2")
		if err == nil || !strings.Contains(err.Error(), "k3s") {
			t.Fatalf("expected post-lock preflight refusal, got %v", err)
		}
		if len(nodeNames(t, home)) != 1 {
			t.Errorf("node2 added despite k3s appearing during prompt")
		}

		c2, home2 := fakeProd(t)
		mustRun(t, c2, home2, "cluster", "node-add", "root@h1")
		mustRun(t, c2, home2, "cluster", "node-add", "root@h2")
		remote := withRemote(t, c2, home2)
		other := filepath.Join(t.TempDir(), "other")
		git(t, home2, "clone", "--quiet", remote, other)
		git(t, other, "config", "user.name", "Other")
		git(t, other, "config", "user.email", "other@example.com")
		theirs, err := clusterdir.Open(other)
		if err != nil {
			t.Fatal(err)
		}
		if err := theirs.RemoveNode("node2"); err != nil {
			t.Fatal(err)
		}
		if err := theirs.RemoveDeclaredNode("node2"); err != nil {
			t.Fatal(err)
		}
		git(t, other, "commit", "--quiet", "-am", "remove node2")
		git(t, other, "push", "--quiet")
		delete(c2.nodes, "node2")
		c2.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"
		if _, stderr, err := runPlanCmd(t, t.Context(), c2, home2, home2, nil, "cluster", "node-add", "-y", "--name", "node2", "root@h3"); err != nil {
			t.Fatalf("node-add --name node2 after remote removed node2: %v\n%s", err, stderr)
		}
	})

	t.Run("node-remove detects dir-to-stray transition, HostKey rotation, last-node interrupt, and --lose-volumes hint", func(t *testing.T) {
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")
		remote := withRemote(t, c, home)
		pt := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				other := filepath.Join(t.TempDir(), "other")
				git(t, home, "clone", "--quiet", remote, other)
				git(t, other, "config", "user.name", "Other")
				git(t, other, "config", "user.email", "other@example.com")
				theirs, err := clusterdir.Open(other)
				if err != nil {
					return "", err
				}
				if err := theirs.RemoveNode("node2"); err != nil {
					return "", err
				}
				if err := theirs.RemoveDeclaredNode("node2"); err != nil {
					return "", err
				}
				git(t, other, "commit", "--quiet", "-am", "drop node2 from dir")
				git(t, other, "push", "--quiet")
				c.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"
				return "y", nil
			},
		}
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "node-remove", "node2")
		if err == nil || !strings.Contains(err.Error(), "node2 on prod changed in the remote meanwhile") {
			t.Fatalf("expected dir->stray drift error, got %v", err)
		}
		if !c.hosts["root@h2"].k3s {
			t.Error("k3s uninstalled despite dir->stray drift")
		}

		c2, home2 := fakeProd(t)
		mustRun(t, c2, home2, "cluster", "node-add", "root@h1")
		mustRun(t, c2, home2, "cluster", "node-add", "root@h2")
		remote2 := withRemote(t, c2, home2)
		ptKey := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				other := filepath.Join(t.TempDir(), "other")
				git(t, home2, "clone", "--quiet", remote2, other)
				git(t, other, "config", "user.name", "Other")
				git(t, other, "config", "user.email", "other@example.com")
				pub, _, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				newKey, err := ssh.NewPublicKey(pub)
				if err != nil {
					t.Fatal(err)
				}
				theirs, err := clusterdir.Open(other)
				if err != nil {
					t.Fatal(err)
				}
				n2, err := theirs.Node("node2")
				if err != nil {
					t.Fatal(err)
				}
				n2.HostKey = newKey
				if err := theirs.WriteNode(n2); err != nil {
					t.Fatal(err)
				}
				git(t, other, "commit", "--quiet", "-am", "rotate node2 key")
				git(t, other, "push", "--quiet")
				c2.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"
				return "y", nil
			},
		}
		_, _, err = runPlanCmd(t, t.Context(), c2, home2, home2, ptKey, "cluster", "node-remove", "node2")
		if err == nil || !strings.Contains(err.Error(), "node2 on prod changed in the remote meanwhile") {
			t.Fatalf("expected HostKey rotation drift error, got %v", err)
		}
		if !c2.hosts["root@h2"].k3s {
			t.Error("k3s uninstalled despite HostKey rotation")
		}

		c3, home3 := fakeProd(t)
		mustRun(t, c3, home3, "cluster", "node-add", "root@h1")
		mustRun(t, c3, home3, "cluster", "node-add", "root@h2")
		c3.orch.onUninstall = func(string) error { return errors.New("exit 1") }
		_, _, err = runPlanCmd(t, t.Context(), c3, home3, home3, nil, "cluster", "node-remove", "-y", "--lose-volumes", "node2")
		if err == nil || !strings.Contains(err.Error(), "cluster node-remove --lose-volumes node2 again") {
			t.Fatalf("expected --lose-volumes in uninstall retry hint, got %v", err)
		}

		c4, home4 := fakeProd(t)
		mustRun(t, c4, home4, "cluster", "node-add", "root@h1")
		mustRun(t, c4, home4, "cluster", "node-add", "root@h2")
		delete(c4.nodes, "node2")
		ptRejoin := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				c4.nodes["node2"] = fakeClusterNode{ip: "10.0.0.3", arch: "amd64"}
				return "y", nil
			},
		}
		_, _, err = runPlanCmd(t, t.Context(), c4, home4, home4, ptRejoin, "cluster", "node-remove", "node2")
		if err == nil || !strings.Contains(err.Error(), "node2 on prod changed in the remote meanwhile") {
			t.Fatalf("expected !onCluster -> onCluster drift error, got %v", err)
		}
		if !c4.hosts["root@h2"].k3s {
			t.Error("k3s uninstalled despite node2 re-registering during prompt")
		}

		c5, home5 := fakeProd(t)
		mustRun(t, c5, home5, "cluster", "node-add", "root@h1")
		ctx5, cancel5 := context.WithCancelCause(t.Context())
		cause5 := errors.New("interrupted")
		uninstalled := false
		c5.orch.onUninstall = func(string) error {
			uninstalled = true
			return nil
		}
		ptLast := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				cancel5(cause5)
				return "y", nil
			},
		}
		_, _, err = runPlanCmd(t, ctx5, c5, home5, home5, ptLast, "cluster", "node-remove", "node1")
		if !errors.Is(err, cause5) || uninstalled {
			t.Fatalf("last-node interrupt: err=%v uninstalled=%t, want %v and false", err, uninstalled, cause5)
		}

		c6, home6 := fakeProd(t)
		mustRun(t, c6, home6, "cluster", "node-add", "root@h1")
		ctx6, cancel6 := context.WithCancelCause(t.Context())
		defer cancel6(nil)
		cause6 := errors.New("interrupted")
		c6.orch.onUninstall = func(string) error {
			t.Error("uninstall called after interrupt during last-node clusterNodeNames")
			return nil
		}
		ptAfterConfirm := &probeTerminal{
			out:      &bytes.Buffer{},
			readLine: func() (string, error) { return "y", nil },
		}
		env6 := fakeEnvFor(c6, home6, &bytes.Buffer{})
		env6.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return ptAfterConfirm, ptAfterConfirm }
		origOrch := env6.Orchestrator
		calls6 := 0
		env6.Orchestrator = func(host orchestrator.Host) orchestrator.Orchestrator {
			return &cancelOnSecondNodes{Orchestrator: origOrch(host), cancel: func() { cancel6(cause6) }, calls: &calls6}
		}
		err = New(env6).Run(ctx6, []string{"mooctl", "-c", "prod", "cluster", "node-remove", "node1"})
		if !errors.Is(err, cause6) || err.Error() != "interrupted" {
			t.Fatalf("interrupt during post-lock last-node clusterNodeNames = %v, want bare %v", err, cause6)
		}
	})
}

type cancelOnSecondNodes struct {
	orchestrator.Orchestrator
	cancel func()
	calls  *int
}

func (o *cancelOnSecondNodes) Nodes(ctx context.Context) ([]model.NodeState, error) {
	*o.calls++
	if *o.calls == 2 {
		o.cancel()
		return nil, context.Canceled
	}
	return o.Orchestrator.Nodes(ctx)
}

func TestFormatDeployPlanRoutes(t *testing.T) {
	app := model.App{
		Project: "acme", Environment: "main", Name: "shop", Domain: "c1.example.com",
		Containers: []model.Container{
			{Name: "api", Image: "nginx", Port: 3000, Replicas: 1},
			{Name: "web", Image: "nginx", Port: 8080, Replicas: 1},
		},
		Routes: []model.Route{
			{Name: "site", Host: "shop.example.com", Paths: []model.RoutePath{{Path: "/api", Container: "api"}, {Path: "/", Container: "web"}}},
			{Name: "api", Host: "api.example.com", Paths: []model.RoutePath{{Path: "/v1", Container: "api"}}},
			{Name: "preview", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "split", DefaultHost: true, Paths: []model.RoutePath{{Path: "/api", Container: "api"}, {Path: "/", Container: "web"}}},
			{Name: "www", Host: "www.shop.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	spec := &appfile.File{Ref: app.Ref()}
	withDomain := formatDeployPlan(&deploy.DeployPlan{ClusterRef: "prod", Spec: spec, App: app})
	wantWithDomain := "Plan for cluster prod:\n" +
		"  Action: create app acme/main/shop\n" +
		"  Containers:\n" +
		"    - api: image nginx, 1 replica, port 3000\n" +
		"    - web: image nginx, 1 replica, port 8080\n" +
		"  Routes:\n" +
		"    - api: api.example.com (/v1 -> api)\n" +
		"    - preview: shop-preview.c1.example.com (default) -> web\n" +
		"    - site: shop.example.com (/ -> web, /api -> api)\n" +
		"    - split: shop-split.c1.example.com (default) (/ -> web, /api -> api)\n" +
		"    - www: www.shop.example.com -> web\n"
	if withDomain != wantWithDomain {
		t.Errorf("formatDeployPlan with domain =\n%s\nwant\n%s", withDomain, wantWithDomain)
	}

	app.Domain = ""
	withoutDomain := formatDeployPlan(&deploy.DeployPlan{ClusterRef: "prod", Spec: spec, App: app, Updating: true})
	wantWithoutDomain := "Plan for cluster prod:\n" +
		"  Action: update app acme/main/shop\n" +
		"  Containers:\n" +
		"    - api: image nginx, 1 replica, port 3000\n" +
		"    - web: image nginx, 1 replica, port 8080\n" +
		"  Routes:\n" +
		"    - api: api.example.com (/v1 -> api)\n" +
		"    - preview: default host (pending cluster domain) -> web\n" +
		"    - site: shop.example.com (/ -> web, /api -> api)\n" +
		"    - split: default host (pending cluster domain) (/ -> web, /api -> api)\n" +
		"    - www: www.shop.example.com -> web\n"
	if withoutDomain != wantWithoutDomain {
		t.Errorf("formatDeployPlan without domain =\n%s\nwant\n%s", withoutDomain, wantWithoutDomain)
	}

	noRoutesApp := model.App{
		Project: "acme", Environment: "main", Name: "worker", Domain: "c1.example.com",
		Containers: []model.Container{{Name: "worker", Image: "alpine", Replicas: 1}},
	}
	noRoutes := &appfile.File{Ref: noRoutesApp.Ref()}
	if got := formatDeployPlan(&deploy.DeployPlan{ClusterRef: "prod", Spec: noRoutes, App: noRoutesApp}); strings.Contains(got, "Routes:") {
		t.Errorf("formatDeployPlan without routes unexpectedly printed Routes:\n%s", got)
	}
}

func TestFormatDeployPlanCronSectionSharedVolumesAndCronOnlyApp(t *testing.T) {
	t.Parallel()
	app := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{
			{Name: "web", Image: "nginx:1", Port: 8080, Replicas: 2, Volumes: []model.Volume{{Name: "uploads", Path: "/var/www/uploads"}}},
		},
		Cron: []model.Cron{
			{Name: "report", Schedule: "0 4 * * *"},
			{Name: "cleanup", Image: "nginx:1", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "uploads", Path: "/uploads"}}},
			{Name: "ping", Image: "curlimages/curl:8.11.0", Schedule: "*/5 * * * *"},
			{Name: "sync", Schedule: "0 5 * * *"},
		},
	}
	spec := &appfile.File{
		Ref:      app.Ref(),
		Dir:      "/work",
		CronFrom: map[string]string{"cleanup": "web"},
		CronBuilds: map[string]appfile.Build{
			"report": {Dockerfile: "/work/report"},
			"sync":   {Railpack: "/work/sync"},
		},
	}
	got := formatDeployPlan(&deploy.DeployPlan{ClusterRef: "prod", Spec: spec, App: app})
	golden(t, "deploy-cron-plan.golden", got)

	rmPlan := formatRemoveAppPlan(&deploy.RemovePlan{
		ClusterRef: "prod",
		App: model.AppState{
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []string{"web"},
			Cron:       []string{"cleanup", "report"},
			Volumes:    []string{"uploads"},
		},
		Pushed: []registry.Pushed{
			{Repository: "acme/main/shop/web", Tag: "live"},
			{Repository: "acme/main/shop/cron/report", Tag: "live"},
		},
	})
	golden(t, "remove-cron-plan.golden", rmPlan)

	cronOnlyApp := model.App{
		Project: "acme", Environment: "main", Name: "nightly",
		Cron: []model.Cron{{Name: "backup", Image: "alpine:3", Schedule: "0 2 * * *"}},
	}
	cronOnly := &appfile.File{Ref: cronOnlyApp.Ref()}
	gotCronOnly := formatDeployPlan(&deploy.DeployPlan{ClusterRef: "prod", Spec: cronOnly, App: cronOnlyApp})
	if strings.Contains(gotCronOnly, "Containers:") || !strings.Contains(gotCronOnly, "  Cron:\n    - backup: image alpine:3, schedule \"0 2 * * *\"\n") {
		t.Errorf("cronOnly plan =\n%s", gotCronOnly)
	}
}

func TestFormatDeployPlanRemappedSecretsGolden(t *testing.T) {
	t.Parallel()
	app := model.App{
		Project: "acme", Environment: "main", Name: "shop", Domain: "c1.example.com",
		Containers: []model.Container{
			{Name: "web", Image: "nginx:1", Port: 8080, Replicas: 2},
		},
		Routes: []model.Route{
			{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	spec := &appfile.File{
		Ref: app.Ref(),
		Secrets: []appfile.SecretRef{
			{Name: "DB_PASSWORD", StoreKey: "DB_PASSWORD"},
			{Name: "STRIPE_KEY", StoreKey: "SHOP_PROD_STRIPE_KEY"},
		},
	}
	golden(t, "deploy-remapped-secrets-plan.golden", formatDeployPlan(&deploy.DeployPlan{
		ClusterRef:  "prod",
		Spec:        spec,
		App:         app,
		Updating:    true,
		SecretStore: deploy.SecretStoreInfo{PlanLabel: "cluster prod (secrets/acme/main/shop.enc.yaml)"},
	}))
}

func TestRemoveRefusesWhenCronJobsChangeBetweenConfirmAndLock(t *testing.T) {
	c, home := deployingProd(t)
	appDir := t.TempDir()
	writeApp(t, appDir, "name: nightly\ncron:\n  alpha: {image: alpine:3, schedule: '0 2 * * *'}\n")
	t.Chdir(appDir)
	mustRun(t, c, home, "deploy")

	var asked bytes.Buffer
	pt := &probeTerminal{
		out: &asked,
		readLine: func() (string, error) {
			err := c.orch.Fake.Deploy(t.Context(), model.App{
				Project: "acme", Environment: "main", Name: "nightly",
				Cron: []model.Cron{
					{Name: "alpha", Image: "alpine:3", Schedule: "0 2 * * *"},
					{Name: "beta", Image: "alpine:3", Schedule: "0 3 * * *"},
				},
			}, func(orchestrator.Progress) {})
			if err != nil {
				t.Errorf("concurrent Deploy: %v", err)
			}
			return "y\n", nil
		},
	}
	_, _, err := runPlanCmd(t, t.Context(), c, home, appDir, pt, "deploy", "--remove")
	if err == nil || !strings.Contains(err.Error(), "changed meanwhile; run again") {
		t.Fatalf("deploy --remove when cron jobs changed meanwhile = %v, want TOCTOU refusal", err)
	}
	apps, _ := c.orch.Fake.Apps(t.Context())
	if len(apps) != 1 || !slices.Equal(apps[0].Cron, []string{"alpha", "beta"}) {
		t.Errorf("app was mutated or removed despite TOCTOU refusal: %+v", apps)
	}
}
