package cli

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/urfave/cli/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/buildx"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/tui"
)

func newAppDeployer(env Env, cmd *cli.Command) (*deploy.Deployer, error) {
	return deploy.New(deploy.Deps{
		Orchestrator: deployOrchestratorFactory(env),
		Hosts:        cliDeployDialer{env: env},
		Sync:         cliDeploySync{},
		Secrets:      cliDeploySecretStore{env: env, cmd: cmd},
		Builder:      cliImageBuilder{env: env},
	})
}

type cliDeployHost struct {
	r remote
}

func (h cliDeployHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	return orchestratorHost{h.r}.Run(ctx, cmd, stdin)
}

func (h cliDeployHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return orchestratorHost{h.r}.RunStoppable(ctx, cmd)
}

func (h cliDeployHost) Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error {
	return orchestratorHost{h.r}.Upload(ctx, file, r, mode)
}

func (h cliDeployHost) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	return h.r.DialTCP(ctx, addr)
}

func (h cliDeployHost) Lock(ctx context.Context) (deploy.Lock, error) {
	return h.r.Lock(ctx)
}

func (h cliDeployHost) Close() error {
	return h.r.Close()
}

type cliDeployDialer struct {
	env Env
}

func (d cliDeployDialer) Dial(ctx context.Context, target string, pinnedKey ssh.PublicKey) (deploy.Host, error) {
	r, _, err := connect(ctx, d.env, target, pinnedKey)
	if err != nil {
		return nil, err
	}
	return cliDeployHost{r: r}, nil
}

type cliDeploySync struct{}

func (cliDeploySync) Sync(ctx context.Context, dir string) error {
	return updateFromRemote(ctx, dir)
}

type cliDeploySecretStore struct {
	env Env
	cmd *cli.Command
}

func (s cliDeploySecretStore) ValidateKeyOptions() error {
	return keyOptions(s.env, s.cmd, nil, nil).Validate()
}

func (s cliDeploySecretStore) Unlock(path string) (deploy.UnlockedSecretStore, error) {
	t, closeTerminal := openTerminal(s.env)
	defer closeTerminal()
	store, err := secretstore.Unlock(path, keyOptions(s.env, s.cmd, t, nil))
	if err != nil {
		return nil, err
	}
	return &cliUnlockedSecretStore{store: store}, nil
}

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

func buildAndPush(ctx context.Context, env Env, r *tui.Report, repo, label string, build appfile.Build, arches []string, cp clusterdir.Node, cpClient remote, adminTLS registry.TLS) (string, error) {
	var building *tui.Step
	layouts, cleanup, err := (cliImageBuilder{env: env}).Build(ctx, deploy.BuildRequest{
		Repo:   repo,
		Label:  label,
		Build:  build,
		Arches: arches,
	}, deploy.BuildCallbacks{
		OnArchStart: func(arch string) io.Writer {
			building = r.Step("Building " + label + " for linux/" + arch)
			return building.Output()
		},
		OnArchDone: func(string) {
			if building != nil {
				building.Done()
				building = nil
			}
		},
		OnArchFail: func(string) {
			if building != nil {
				building.Fail()
				building = nil
			}
		},
		OnArchInterrupt: func(string) {
			if building != nil {
				building.Interrupt()
				building = nil
			}
		},
	})
	if cleanup != nil {
		defer cleanup()
	}
	if err != nil {
		return "", err
	}
	pushing := r.Step("Pushing " + label)
	digest, err := registry.Push(ctx, layouts, registryAddr(cp), repo, cpClient.DialTCP, adminTLS, pushing.Progress)
	if err != nil {
		pushing.Fail()
		if ctx.Err() != nil {
			return "", context.Cause(ctx)
		}
		return "", err
	}
	pushing.Done()
	return registry.Image(repo, digest), nil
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

func hold(ctx context.Context, cp remote) (_ context.Context, release func(), err error) {
	lock, err := cp.Lock(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, context.Cause(ctx)
		}
		return nil, nil, fmt.Errorf("taking the operation lock: %w", err)
	}
	held, cancel := context.WithCancelCause(orchestrator.WithLock(ctx, lock.Done()))
	select {
	case <-lock.Done():
		cancel(errLockLost)
	default:
		go func() {
			select {
			case <-lock.Done():
				cancel(errLockLost)
			case <-held.Done():
			}
		}()
	}
	return held, func() {
		cancel(context.Canceled)
		lock.Close()
	}, nil
}

func registryAddr(cp clusterdir.Node) string {
	return net.JoinHostPort(cp.PrivateAddress.Unmap().WithZone("").String(), strconv.Itoa(registry.Port))
}

func deployEventAdapter(r *tui.Report) func(deploy.Event) {
	var mu sync.Mutex
	var currentStep *tui.Step
	var currentKind deploy.StepKind
	var directOn func(orchestrator.Progress)
	var orchTell func(orchestrator.Progress)
	var orchEnd func(error)
	var orchActive bool

	resetOrch := func() {
		orchTell = nil
		orchEnd = nil
		orchActive = false
	}

	stepTitleForOrch := func(kind deploy.StepKind, subject string) func(orchestrator.Step) string {
		switch kind {
		case deploy.StepDeploy:
			return func(step orchestrator.Step) string {
				switch step {
				case orchestrator.WaitingForCluster:
					return "Waiting for the cluster to be ready for apps"
				case orchestrator.Applying:
					return "Applying " + subject
				case orchestrator.RollingBack:
					return "Rolling back " + subject
				}
				return "Waiting for " + subject + " to be ready"
			}
		case deploy.StepCertificates:
			return func(orchestrator.Step) string {
				return "Waiting for certificates"
			}
		default:
			return func(orchestrator.Step) string { return "Working" }
		}
	}

	return func(e deploy.Event) {
		mu.Lock()
		defer mu.Unlock()

		switch e.Kind {
		case deploy.EventSay:
			r.Say("%s", e.Message)

		case deploy.EventWarn:
			if e.Message != "" {
				r.Warn("%s", e.Message)
			}

		case deploy.EventStepStart:
			if orchActive {
				orchEnd(nil)
				resetOrch()
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}
			currentStep = r.Step(e.Label)
			currentKind = e.Step
			if e.Step == deploy.StepRemove {
				directOn = tellingOn(currentStep)
			} else {
				directOn = nil
			}

		case deploy.EventStepState:
			if currentStep != nil {
				currentStep.State("%s", e.State)
			}

		case deploy.EventStepProgress:
			if currentStep != nil {
				currentStep.Progress(e.Complete, e.Total)
			}

		case deploy.EventStepOutput:
			if currentStep != nil && len(e.Output) > 0 {
				_, _ = currentStep.Output().Write(e.Output)
			}

		case deploy.EventOrchProgress:
			p := orchestrator.Progress{
				Step:    e.OrchStep,
				Item:    e.Item,
				State:   e.State,
				Outcome: e.Outcome,
			}
			if e.Step == deploy.StepRemove {
				if directOn != nil {
					directOn(p)
				}
				return
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}
			if orchActive && currentKind != e.Step {
				orchEnd(nil)
				resetOrch()
			}
			if !orchActive {
				orchTell, orchEnd = telling(r, stepTitleForOrch(e.Step, e.Subject))
				currentKind = e.Step
				orchActive = true
			}
			orchTell(p)

		case deploy.EventStepDone:
			if orchActive && currentKind == e.Step {
				orchEnd(nil)
				resetOrch()
				return
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}

		case deploy.EventStepFail:
			if orchActive && currentKind == e.Step {
				orchEnd(cmp.Or(e.Err, errors.New("failed")))
				resetOrch()
				return
			}
			if currentStep != nil {
				currentStep.Fail()
				currentStep = nil
				directOn = nil
			}

		case deploy.EventStepInterrupt:
			if orchActive && currentKind == e.Step {
				orchEnd(cmp.Or(e.Err, errors.New("interrupted")))
				resetOrch()
				return
			}
			if currentStep != nil {
				currentStep.Interrupt()
				currentStep = nil
				directOn = nil
			}
		}
	}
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
