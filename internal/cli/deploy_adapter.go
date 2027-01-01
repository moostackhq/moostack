package cli

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	"github.com/moostackhq/moostack/internal/buildx"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/tui"
)

const buildDirPrefix = "mooctl-build-"

var buildDirName = regexp.MustCompile(`^` + buildDirPrefix + `([0-9]+)-`)

var railpackVersion = regexp.MustCompile(`v?([0-9]+\.[0-9]+\.[0-9]+[^\s]*)`)

type cliImageBuilder struct {
	env Env
}

func (b cliImageBuilder) Build(ctx context.Context, req deploy.BuildRequest, cb deploy.BuildCallbacks) (map[string]string, func(), error) {
	docker := buildx.Docker{Path: b.env.Docker}
	daemon, err := docker.Check(ctx)
	if err != nil {
		return nil, nil, err
	}
	docker.Builder = daemon.Builder
	sweepBuildDirs()
	tmp, err := os.MkdirTemp("", buildDirPrefix+strconv.Itoa(os.Getpid())+"-")
	if err != nil {
		return nil, nil, err
	}
	keepTmp := false
	defer func() {
		if !keepTmp {
			_ = os.RemoveAll(tmp)
		}
	}()

	buildDir, file := req.Build.Dockerfile, ""
	var args map[string]string
	if req.Build.Railpack != "" {
		buildDir = req.Build.Railpack
		if file, args, err = railpackPlan(ctx, b.env, buildDir, tmp); err != nil {
			return nil, nil, err
		}
	}
	tag := registry.Name + "/" + req.Repo + ":build"
	layouts := make(map[string]string, len(req.Arches))
	for _, arch := range req.Arches {
		if !isSafeBuildArch(arch) {
			return nil, nil, fmt.Errorf("invalid build architecture %q", tui.Clean(arch))
		}
		if cb.OnArchStart != nil {
			docker.Output = cb.OnArchStart(arch)
		} else {
			docker.Output = nil
		}
		dest := filepath.Join(tmp, arch)
		if err := docker.BuildFile(ctx, buildDir, file, args, tag, arch, dest); err != nil {
			if ctx.Err() != nil {
				if cb.OnArchInterrupt != nil {
					cb.OnArchInterrupt(arch)
				}
			} else if cb.OnArchFail != nil {
				cb.OnArchFail(arch)
			}
			return nil, nil, buildError(req.Label, arch, daemon.Arch, err)
		}
		if cb.OnArchDone != nil {
			cb.OnArchDone(arch)
		}
		layouts[arch] = dest
	}
	keepTmp = true
	return layouts, func() { _ = os.RemoveAll(tmp) }, nil
}

func isSafeBuildArch(arch string) bool {
	if arch == "" || len(arch) > 64 {
		return false
	}
	for i := 0; i < len(arch); i++ {
		c := arch[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isDigit && c != '_' && c != '-' {
			return false
		}
	}
	return arch[0] != '-'
}

func sweepBuildDirs() {
	entries, _ := os.ReadDir(os.TempDir())
	for _, e := range entries {
		m := buildDirName.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		pid, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		if p, err := os.FindProcess(pid); err == nil && p.Signal(syscall.Signal(0)) == nil {
			continue
		}
		os.RemoveAll(filepath.Join(os.TempDir(), e.Name()))
	}
}

func buildError(app, arch, dockerArch string, err error) error {
	var be *buildx.BuildError
	if errors.As(err, &be) && be.ExecFormat && arch != dockerArch {
		return fmt.Errorf("building %s for linux/%s: %w\nThis machine is linux/%s: install QEMU's binfmt handlers for linux/%s (docker run --privileged --rm tonistiigi/binfmt --install %s); Docker Desktop has them already", app, arch, err, dockerArch, arch, arch)
	}
	return fmt.Errorf("building %s for linux/%s: %w", app, arch, err)
}

func railpackPlan(ctx context.Context, env Env, dir, tmp string) (string, map[string]string, error) {
	railpack := cmp.Or(env.Railpack, "railpack")
	if _, err := exec.LookPath(railpack); err != nil {
		return "", nil, fmt.Errorf("there is no %s command, which builds apps whose app.yaml says railpack; install it from https://railpack.com", railpack)
	}
	out, err := exec.CommandContext(ctx, railpack, "--version").Output()
	if err != nil {
		if ctx.Err() != nil {
			return "", nil, context.Cause(ctx)
		}
		return "", nil, fmt.Errorf("%s --version: %w", railpack, err)
	}
	m := railpackVersion.FindStringSubmatch(string(out))
	if m == nil {
		return "", nil, fmt.Errorf("%s --version printed no version: %q", railpack, strings.TrimSpace(string(out)))
	}
	ver := strings.TrimPrefix(m[1], "v")
	if !defaults.IsOCITag("v" + ver) {
		return "", nil, fmt.Errorf("%s --version returned invalid version %q", railpack, m[1])
	}
	frontend := "ghcr.io/railwayapp/railpack-frontend:v" + ver
	plan := filepath.Join(tmp, "railpack-plan.json")
	prepare := exec.CommandContext(ctx, railpack, "prepare", dir, "--plan-out", plan, "--info-out", filepath.Join(tmp, "railpack-info.json"))
	var stderr bytes.Buffer
	prepare.Stdout, prepare.Stderr = env.Stderr, &stderr
	if err := prepare.Run(); err != nil {
		if ctx.Err() != nil {
			return "", nil, context.Cause(ctx)
		}
		return "", nil, fmt.Errorf("railpack prepare: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return plan, map[string]string{"BUILDKIT_SYNTAX": frontend}, nil
}

func registryAddr(cp cluster.Node) string {
	return net.JoinHostPort(cp.PrivateAddress.Unmap().WithZone("").String(), strconv.Itoa(registry.Port))
}

type noSecretStoreWrap struct {
	err *deploy.NoSecretStoreError
}

func (e noSecretStoreWrap) Error() string {
	return e.err.Error()
}

func (e noSecretStoreWrap) Unwrap() []error {
	return []error{secretstore.ErrNoStore, e.err}
}

func formatDeployError(err error, dir, command, environment string) error {
	if err == nil {
		return nil
	}
	err = notHere(err, dir, command, environment, "")
	var noStore *deploy.NoSecretStoreError
	if errors.As(err, &noStore) {
		return noSecretStoreWrap{err: noStore}
	}
	var missing *deploy.MissingSecretError
	if errors.As(err, &missing) {
		storeKey := missing.Ref.StoreKey
		if tui.Clean(storeKey) != storeKey || strings.ContainsAny(storeKey, " \t") {
			storeKey = fmt.Sprintf("%q", storeKey)
		}
		planLabel := tui.Clean(missing.Store.PlanLabel)
		cmdTarget := tui.Clean(missing.Store.CmdTarget)
		clusterRef := tui.Clean(missing.Store.ClusterRef)
		refName := tui.Clean(missing.Ref.Name)
		var addHint string
		if missing.Store.InCluster {
			addHint = fmt.Sprintf("mooctl -c %s secret set %s %s (or mooctl -c %s secret edit %s)", clusterRef, cmdTarget, storeKey, clusterRef, cmdTarget)
		} else {
			addHint = fmt.Sprintf("mooctl secret set %s %s (or mooctl secret edit %s)", cmdTarget, storeKey, cmdTarget)
		}
		if missing.Ref.Name != missing.Ref.StoreKey {
			return fmt.Errorf("secret store %s has no secret %s (mapped from %s); add it with %s", planLabel, storeKey, refName, addHint)
		}
		return fmt.Errorf("secret store %s has no secret %s; add it with %s", planLabel, storeKey, addHint)
	}
	return err
}

func printDeployedResult(w io.Writer, out deploy.DeployOutcome) {
	fmt.Fprintf(w, "Deployed %s to %s\n", out.App.Name, out.ClusterRef)
	for _, ref := range out.Images {
		fmt.Fprintf(w, "Image: %s\n", ref)
	}
	for _, host := range out.Hosts {
		fmt.Fprintf(w, "URL: https://%s\n", host)
	}
}
