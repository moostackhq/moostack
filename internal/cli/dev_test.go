//go:build !release

package cli

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	ggcrremote "github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/registry"
)

func thisCheckout(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	checkout := filepath.Dir(filepath.Dir(wd))
	if _, err := os.Stat(filepath.Join(checkout, "cmd", "console", "Dockerfile")); err != nil {
		t.Fatalf("%s is no checkout: %v", checkout, err)
	}
	return checkout
}

func keepTools(t *testing.T) {
	t.Helper()
	out, err := exec.Command("go", "env", "-json", "GOMODCACHE", "GOCACHE").Output()
	if err != nil {
		t.Fatal(err)
	}
	var caches struct{ GOMODCACHE, GOCACHE string }
	if err := json.Unmarshal(out, &caches); err != nil || caches.GOMODCACHE == "" || caches.GOCACHE == "" {
		t.Fatalf("go env says %q: %v", out, err)
	}
	t.Setenv("GOMODCACHE", caches.GOMODCACHE)
	t.Setenv("GOCACHE", caches.GOCACHE)
	config := os.Getenv("DOCKER_CONFIG")
	if config == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		config = filepath.Join(home, ".docker")
	}
	t.Setenv("DOCKER_CONFIG", config)
}

func TestDevConsoleDeployRunsTheCheckoutsConsoleOnTheCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles the console and builds its image")
	}
	checkout := thisCheckout(t)
	keepTools(t)
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	released, _ := consoleImage(t, c, "amd64")
	t.Setenv("TMPDIR", t.TempDir())
	defer syscall.Umask(syscall.Umask(0o077))

	hosts := c.orch.hosts
	out := mustRun(t, c, home, "dev", "console", "deploy", checkout)
	if got := c.orch.hosts - hosts; got < 1 {
		t.Errorf("dev console deploy built %d orchestrators through the control plane, want one at least", got)
	}
	for _, want := range []string{"Deploying the console of " + checkout + " to prod\n", "Compiling the console for linux/amd64...",
		"Pushing the console...\nWaiting for the console to be ready...\n  waiting for the cluster to start it\n  starting\n  waiting for its health check\nDeployed the console to prod\nImage: moostack.local/moostack-system/console@sha256:"} {
		if !strings.Contains(out, want) {
			t.Errorf("the output lacks %q:\n%s", want, out)
		}
	}
	_, digest, _ := strings.Cut(strings.TrimSpace(out[strings.LastIndex(out, "Image: "):]), "@sha256:")
	if slices.Contains(released, digest) {
		t.Fatalf("the image deployed, %s, is the release's", digest)
	}
	tags, _ := consoleImage(t, c, "amd64")
	if !slices.Contains(tags, digest) || !slices.Contains(tags, registry.LiveTag) {
		t.Errorf("the registry's tags are %q, want %s among them", tags, digest)
	}
	if want := registry.Image(consoleRepository, digest); c.consoleRuns != want || !slices.Equal(c.consoleAt, []string{"192.0.2.10", "10.0.0.2"}) {
		t.Errorf("the console runs from %s on %q, want %s on the node's addresses", c.consoleRuns, c.consoleAt, want)
	}
	if mode := consoleFileMode(t, c, digest); mode != 0o755 {
		t.Errorf("the console in the image has the mode %o, want 755, which the image's user can run", mode)
	}
	if left, _ := filepath.Glob(filepath.Join(os.Getenv("TMPDIR"), "mooctl-*")); len(left) != 0 {
		t.Errorf("the build was left in %v", left)
	}
}

func consoleFileMode(t *testing.T, c *fakeCluster, digest string) int64 {
	t.Helper()
	repo, err := name.NewRepository(c.registryHost() + "/" + consoleRepository)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := ggcrremote.Index(repo.Tag(digest), c.registryOpt())
	if err != nil {
		t.Fatal(err)
	}
	m, err := idx.IndexManifest()
	if err != nil || len(m.Manifests) == 0 {
		t.Fatalf("the index holds no image: %v", err)
	}
	img, err := idx.Image(m.Manifests[0].Digest)
	if err != nil {
		t.Fatal(err)
	}
	layers, err := img.Layers()
	if err != nil {
		t.Fatal(err)
	}
	for _, layer := range layers {
		content, err := layer.Uncompressed()
		if err != nil {
			t.Fatal(err)
		}
		files := tar.NewReader(content)
		for {
			header, err := files.Next()
			if err != nil {
				break
			}
			if strings.TrimPrefix(header.Name, "/") == "usr/local/bin/console" {
				content.Close()
				return header.Mode & 0o777
			}
		}
		content.Close()
	}
	t.Fatal("the image holds no usr/local/bin/console")
	return 0
}

func TestTheConsoleOfACheckoutWhoseDockerfileSetsNoModeCanBeRun(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles the console and builds its image")
	}
	this := thisCheckout(t)
	keepTools(t)
	older := t.TempDir()
	for _, dir := range []string{"cmd", "internal"} {
		if err := os.CopyFS(filepath.Join(older, dir), os.DirFS(filepath.Join(this, dir))); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range []string{"go.mod", "go.sum", "LICENSE"} {
		content, err := os.ReadFile(filepath.Join(this, file))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(older, file), content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	dockerfile := "FROM scratch\nARG TARGETARCH\nCOPY console-${TARGETARCH} /usr/local/bin/console\nCOPY LICENSE /LICENSE\nUSER 65532:65532\nENTRYPOINT [\"/usr/local/bin/console\"]\n"
	if err := os.WriteFile(filepath.Join(older, "cmd", "console", "Dockerfile"), []byte(dockerfile), 0o644); err != nil {
		t.Fatal(err)
	}
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	defer syscall.Umask(syscall.Umask(0o077))

	out := mustRun(t, c, home, "dev", "console", "deploy", older)
	_, digest, _ := strings.Cut(strings.TrimSpace(out[strings.LastIndex(out, "Image: "):]), "@sha256:")
	if mode := consoleFileMode(t, c, digest); mode != 0o755 {
		t.Errorf("the console in the image has the mode %o, want 755, which the image's user can run", mode)
	}
}

func TestADevConsoleThatDoesntGetReadyLeavesTheOneThatRunsMarked(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles the console and builds its image")
	}
	checkout := thisCheckout(t)
	keepTools(t)
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	released, _ := consoleImage(t, c, "amd64")
	c.consoleFails = true
	out, err := onFake(t, c, home, "dev", "console", "deploy", checkout)
	if err == nil || !strings.Contains(err.Error(), "the console isn't ready") {
		t.Fatalf("deploy of a console that doesn't get ready: %v\n%s", err, out)
	}
	repo, _ := name.NewRepository(c.registryHost() + "/" + consoleRepository)
	live, err := ggcrremote.Head(repo.Tag(registry.LiveTag), c.registryOpt())
	if err != nil {
		t.Fatal(err)
	}
	if live.Digest.Hex != released[0] {
		t.Errorf("%s marks %s, want the console that still runs, %s", registry.LiveTag, live.Digest.Hex, released[0])
	}
}

func TestDevConsoleDeployRefusesBeforeItBuilds(t *testing.T) {
	checkout := thisCheckout(t)
	c, home := fakeProd(t)
	notACheckout := t.TempDir()
	out, err := onFake(t, c, home, "dev", "console", "deploy", notACheckout)
	if err == nil || err.Error() != notACheckout+" is no Moostack checkout: it has no cmd/console/Dockerfile" {
		t.Errorf("deploy from a directory that is no checkout: %v\n%s", err, out)
	}
	out, err = onFake(t, c, home, "dev", "console", "deploy", checkout)
	if err == nil || !strings.Contains(err.Error(), "cluster prod has no nodes yet") {
		t.Errorf("deploy to a cluster without nodes: %v\n%s", err, out)
	}
	if out, err = onFake(t, c, home, "dev", "console", "deploy", checkout, "more"); err == nil || !strings.Contains(err.Error(), "takes at most 1 argument") {
		t.Errorf("deploy with two arguments: %v\n%s", err, out)
	}
}

func TestDevIsNotListedInHelp(t *testing.T) {
	c, home := fakeProd(t)
	out := mustRun(t, c, home, "--help")
	if strings.Contains(out, "dev") {
		t.Errorf("mooctl --help lists dev:\n%s", out)
	}
	if out := mustRun(t, c, home, "dev", "console", "--help"); !strings.Contains(out, "deploy") {
		t.Errorf("mooctl dev console --help doesn't list deploy:\n%s", out)
	}
}

func fakeGo(t *testing.T) (path, dir string) {
	t.Helper()
	dir = t.TempDir()
	script := `#!/bin/sh
fake='` + dir + `'
if [ -e "$fake/fails" ]; then
	for i in 1 2 3 4 5 6 7; do echo "#$i a line of the compiler" >&2; done
	exit 1
fi
echo "a line of the compiler"
if [ -e "$fake/hang" ]; then touch "$fake/started"; exec sleep 60; fi
while [ $# -gt 0 ]; do
	if [ "$1" = -o ]; then echo console > "$2"; fi
	shift
done
`
	path = filepath.Join(dir, "go")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return path, dir
}

func inFakeCheckout(t *testing.T) {
	t.Helper()
	checkout := t.TempDir()
	if err := os.MkdirAll(filepath.Join(checkout, "cmd", "console"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{"LICENSE", filepath.Join("cmd", "console", "Dockerfile")} {
		if err := os.WriteFile(filepath.Join(checkout, file), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(checkout)
}

func devDeployOn(t *testing.T, ctx context.Context, c *fakeCluster, home string, arrange func(goDir string)) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &errOut
	env.Docker, _ = fakeDocker(t)
	var goDir string
	env.Go, goDir = fakeGo(t)
	if arrange != nil {
		arrange(goDir)
	}
	err = New(env).Run(ctx, []string{"mooctl", "-c", "prod", "dev", "console", "deploy"})
	return out.String(), errOut.String(), err
}

func TestWhatDevConsoleDeployPrints(t *testing.T) {
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	inFakeCheckout(t)
	stdout, stderr, err := devDeployOn(t, t.Context(), c, home, nil)
	if err != nil {
		t.Fatalf("mooctl dev console deploy: %v\n%s", err, stderr)
	}
	golden(t, "dev-console-deploy.stderr.golden", stderr)
	golden(t, "dev-console-deploy.stdout.golden", regexp.MustCompile(`@sha256:[0-9a-f]{64}\n$`).ReplaceAllString(stdout, "@sha256:<digest>\n"))
}

func TestACompileThatFailsLeavesItsOutputUnderItsStepAndTheConsoleThatRuns(t *testing.T) {
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	runs := c.consoleRuns
	inFakeCheckout(t)
	stdout, stderr, err := devDeployOn(t, t.Context(), c, home, func(goDir string) {
		os.WriteFile(filepath.Join(goDir, "fails"), nil, 0o644)
	})
	if err == nil || err.Error() != "compiling the console: exit status 1" {
		t.Errorf("mooctl dev console deploy whose compile fails: %v, want the compiler's exit alone", err)
	}
	want := "Deploying the console of . to prod\nConnecting to prod...\nCompiling the console for linux/amd64...\n"
	for i := range 7 {
		want += "#" + strconv.Itoa(i+1) + " a line of the compiler\n"
	}
	if stdout != "" || stderr != want {
		t.Errorf("it printed %q and said %q, want %q", stdout, stderr, want)
	}
	if c.consoleRuns != runs || c.locked {
		t.Errorf("the console runs from %s, want it left at %s; the operation lock is held: %t", c.consoleRuns, runs, c.locked)
	}
}

func TestDevConsoleDeployInterruptedWhileItCompilesFailsWithTheInterruptAndLeavesTheConsoleThatRuns(t *testing.T) {
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	runs := c.consoleRuns
	inFakeCheckout(t)
	t.Setenv("TMPDIR", t.TempDir())
	ctx, interrupt := context.WithCancelCause(t.Context())
	defer interrupt(nil)
	var swept []string
	stdout, stderr, err := devDeployOn(t, ctx, c, home, func(goDir string) {
		compiling(goDir, func() {
			entries, _ := os.ReadDir(os.TempDir())
			for _, e := range entries {
				if m := buildDirName.FindStringSubmatch(e.Name()); m != nil && m[1] == strconv.Itoa(os.Getpid()) {
					swept = append(swept, e.Name())
				}
			}
			interrupt(errors.New("interrupted"))
		})
	})
	if len(swept) != 1 {
		t.Errorf("while it compiled, the temporary directory held %q of this process that a later build sweeps, want the one it compiles into", swept)
	}
	if left, _ := os.ReadDir(os.TempDir()); len(left) != 0 {
		t.Errorf("the interrupted deploy left %d entries in the temporary directory", len(left))
	}
	if err == nil || err.Error() != "interrupted" || stdout != "" {
		t.Errorf("mooctl dev console deploy interrupted while it compiles: %v, printed %q; want the interrupt alone\n%s", err, stdout, stderr)
	}
	if strings.Contains(stderr, "Building") || c.consoleRuns != runs || c.locked {
		t.Errorf("it said %q and the console runs from %s, want nothing built and it left at %s; the operation lock is held: %t", stderr, c.consoleRuns, runs, c.locked)
	}
}

func compiling(goDir string, do func()) {
	os.WriteFile(filepath.Join(goDir, "hang"), nil, 0o644)
	go func() {
		for range 300 {
			if _, err := os.Stat(filepath.Join(goDir, "started")); err == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		do()
	}()
}

func TestDevConsoleDeployBuildsUnlockedAndStopsIfLockLostWhileUpdatingConsole(t *testing.T) {
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	runs := c.consoleRuns
	inFakeCheckout(t)
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	docker, dockerDir := fakeDocker(t)
	env.Docker = docker
	env.Go, _ = fakeGo(t)
	var builtBeforeLock bool
	c.onLock = func() {
		_, err := os.Stat(filepath.Join(dockerDir, "builds"))
		builtBeforeLock = err == nil
		c.lock.once.Do(func() {
			c.locked = false
			close(c.lock.done)
		})
	}
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "dev", "console", "deploy"})
	if !builtBeforeLock {
		t.Error("operation lock was acquired before local compile and build finished")
	}
	if err == nil || err.Error() != errLockLost.Error() || stdout.Len() != 0 {
		t.Errorf("mooctl dev console deploy whose lock is lost when pushing: %v, printed %q; want %v\n%s", err, stdout.String(), errLockLost, stderr.String())
	}
	if c.consoleRuns != runs || c.locked {
		t.Errorf("console runs %s (want %s), lock held: %t", c.consoleRuns, runs, c.locked)
	}
}

func TestDevConsoleDeployRefusesRemoteControlPlaneDriftUnderLock(t *testing.T) {
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	remote := withRemote(t, c, home)
	runs := c.consoleRuns
	inFakeCheckout(t)
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	env.Docker, _ = fakeDocker(t)
	env.Go, _ = fakeGo(t)
	c.onLock = func() {
		other := filepath.Join(t.TempDir(), "other")
		git(t, home, "clone", "--quiet", remote, other)
		git(t, other, "config", "user.name", "Other")
		git(t, other, "config", "user.email", "other@example.com")
		d, err := clusterdir.Open(other)
		if err != nil {
			t.Error(err)
			return
		}
		if err := d.UpdateState(func(s *clusterdir.State) error {
			s.Nodes[0].Architecture = "arm64"
			return nil
		}); err != nil {
			t.Error(err)
			return
		}
		git(t, other, "add", ".")
		git(t, other, "commit", "--quiet", "-m", "replace cp arch")
		git(t, other, "push", "--quiet")
	}
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "dev", "console", "deploy"})
	if err == nil || !strings.Contains(err.Error(), "control plane changed") {
		t.Fatalf("dev console deploy with CP drift = %v, want control plane changed refusal\n%s", err, stderr.String())
	}
	if c.consoleRuns != runs || c.locked {
		t.Errorf("console runs %s (want %s), lock held: %t", c.consoleRuns, runs, c.locked)
	}
}

func TestDevConsoleDeployCutWhileItConnectsEndsWithTheCauseAlone(t *testing.T) {
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	inFakeCheckout(t)
	ctx, interrupt := context.WithCancelCause(t.Context())
	defer interrupt(nil)
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Connect = cutAt(c, "root@h1", func() { interrupt(errors.New("interrupted")) })
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "dev", "console", "deploy"})
	if err == nil || err.Error() != "interrupted" || c.locked {
		t.Errorf("mooctl dev console deploy cut while it connects: %v, want the interrupt alone; the operation lock is held: %t\n%s", err, c.locked, out.String())
	}
	if want := "Deploying the console of . to prod\nConnecting to prod...\n"; out.String() != want {
		t.Errorf("it said %q, want %q", out.String(), want)
	}
}

func TestDevConsoleDeployWritesArchSuffixedBinaryForSharedDockerfile(t *testing.T) {
	for _, tc := range []struct {
		goArch    string
		unameArch string
	}{
		{"amd64", "x86_64"},
		{"arm64", "aarch64"},
	} {
		t.Run("linux/"+tc.goArch, func(t *testing.T) {
			t.Setenv("TMPDIR", t.TempDir())
			c, home := fakeProd(t)
			c.hosts["root@h1"].arch = tc.unameArch
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			inFakeCheckout(t)

			dockerDir := t.TempDir()
			for _, arch := range []string{"amd64", "arm64"} {
				ociArchive(t, filepath.Join(dockerDir, arch+".tar"))
			}
			docker := filepath.Join(dockerDir, "docker")
			dockerScript := `#!/bin/sh
fake='` + dockerDir + `'
case "$1" in
info) echo '29.7.2|x86_64|io.containerd.snapshotter.v1' ;;
context) echo default ;;
buildx)
	if [ "$2" = version ]; then echo "github.com/docker/buildx v0.36.1"; exit 0; fi
	if [ "$2" = inspect ]; then echo "Driver: docker"; exit 0; fi
	ctx=""
	while [ $# -gt 0 ]; do
		case "$1" in
		--platform) arch=${2#linux/}; shift 2 ;;
		--output) dest=${2#type=oci,dest=}; dest=${dest%%,*}; shift 2 ;;
		*) ctx=$1; shift ;;
		esac
	done
	echo "$arch" > "$fake/platform"
	ls -1 "$ctx" | sort > "$fake/context-files"
	if [ -x "$ctx/console-$arch" ]; then echo ok > "$fake/exec-ok"; fi
	mkdir "$dest" && tar -xf "$fake/$arch.tar" -C "$dest"
	;;
esac
`
			if err := os.WriteFile(docker, []byte(dockerScript), 0o755); err != nil {
				t.Fatal(err)
			}

			var out, errOut bytes.Buffer
			env := fakeEnvFor(c, home, &out)
			env.Stderr = &errOut
			env.Docker = docker
			env.Go, _ = fakeGo(t)
			if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "dev", "console", "deploy"}); err != nil {
				t.Fatalf("dev console deploy: %v\n%s", err, errOut.String())
			}
			gotPlatform, err := os.ReadFile(filepath.Join(dockerDir, "platform"))
			if err != nil || strings.TrimSpace(string(gotPlatform)) != tc.goArch {
				t.Errorf("buildx platform arch = %q (err=%v), want %q", strings.TrimSpace(string(gotPlatform)), err, tc.goArch)
			}
			files, err := os.ReadFile(filepath.Join(dockerDir, "context-files"))
			if err != nil {
				t.Fatal(err)
			}
			wantFiles := "Dockerfile\nLICENSE\nconsole-" + tc.goArch
			if got := strings.TrimSpace(string(files)); got != wantFiles {
				t.Errorf("build context files = %q, want %q", got, wantFiles)
			}
			if _, err := os.Stat(filepath.Join(dockerDir, "exec-ok")); err != nil {
				t.Errorf("console-%s in build context is not executable: %v", tc.goArch, err)
			}
		})
	}

	t.Run("unsupported control-plane architecture refused before compiling", func(t *testing.T) {
		t.Setenv("TMPDIR", t.TempDir())
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		statePath := filepath.Join(prodDir(t, home).Path, "cluster.state.yaml")
		raw, err := os.ReadFile(statePath)
		if err != nil {
			t.Fatal(err)
		}
		updated := strings.Replace(string(raw), "architecture: amd64", "architecture: ../evil", 1)
		if updated == string(raw) {
			t.Fatalf("could not mutate architecture in cluster.state.yaml:\n%s", raw)
		}
		if err := os.WriteFile(statePath, []byte(updated), 0o644); err != nil {
			t.Fatal(err)
		}
		inFakeCheckout(t)
		var out, errOut bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Stderr = &errOut
		env.Go = filepath.Join(t.TempDir(), "should-not-run-go")
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "dev", "console", "deploy"})
		if err == nil || !strings.Contains(err.Error(), "unsupported architecture") {
			t.Fatalf("dev console deploy with invalid arch = %v, want unsupported architecture error", err)
		}
	})
}
