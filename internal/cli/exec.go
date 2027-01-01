package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"unicode"
	"unicode/utf8"

	"github.com/urfave/cli/v3"
	"golang.org/x/term"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

var defaultShellCommand = []string{"/bin/sh", "-c", "if command -v bash >/dev/null 2>&1; then exec bash; fi; exec /bin/sh"}

type ExitError struct {
	Code int
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("exit status %d", e.Code)
}

func execCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:      "exec",
		Usage:     "run a command in a running replica of the app in the current directory, as its app.yaml names it; with an environment, app.<environment>.yaml is merged onto it first",
		ArgsUsage: "[environment] [-- command [args...]]",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "container", Usage: "container name to target"},
			&cli.StringFlag{Name: "instance", Usage: "instance name to target"},
			&cli.BoolFlag{Name: "tty", Usage: "allocate a remote pseudo-terminal"},
			&cli.BoolFlag{Name: "no-tty", Aliases: []string{"T"}, Usage: "disable allocating a remote pseudo-terminal"},
			&cli.BoolFlag{Name: "no-stdin", Usage: "do not attach local stdin to the remote command"},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error { return runExec(ctx, env, cmd) },
	}
}

type execInvocation struct {
	environment string
	container   string
	instance    string
	tty         bool
	noStdin     bool
	stdinFile   *os.File
	localRaw    bool
	command     []string
}

func isTerminalFile(v any) (*os.File, bool) {
	f, ok := v.(*os.File)
	if !ok || f == nil {
		return nil, false
	}
	return f, term.IsTerminal(int(f.Fd()))
}

func parseExecInvocation(env Env, cmd *cli.Command) (execInvocation, error) {
	if cmd.IsSet("container") && cmd.String("container") == "" {
		return execInvocation{}, errors.New("--container is empty; give a container name")
	}
	if cmd.IsSet("instance") && cmd.String("instance") == "" {
		return execInvocation{}, errors.New("--instance is empty; give an instance name")
	}
	if cmd.Bool("tty") && cmd.Bool("no-tty") {
		return execInvocation{}, errors.New("--tty and --no-tty cannot be used together")
	}

	raw := rawSubcommandArgs(cmd)
	posBefore, command, hasDashDash := splitExecArgs(raw, valueFlagsOf(cmd))
	if len(posBefore) > 1 {
		return execInvocation{}, errors.New("too many arguments before --; place -- before the command")
	}
	var environment string
	if len(posBefore) == 1 {
		if posBefore[0] == "" {
			return execInvocation{}, errors.New("the environment named is empty")
		}
		environment = posBefore[0]
	}
	if hasDashDash && len(command) == 0 {
		return execInvocation{}, errors.New("give a command after --")
	}

	stdinFile, stdinTTY := isTerminalFile(env.Stdin)
	_, stdoutTTY := isTerminalFile(env.Stdout)
	noStdin := cmd.Bool("no-stdin")
	tty := cmd.Bool("tty") || (!cmd.Bool("no-tty") && stdinTTY && stdoutTTY)

	if !hasDashDash {
		if tty && !noStdin {
			command = defaultShellCommand
		} else {
			return execInvocation{}, errors.New("give a command after --")
		}
	}

	return execInvocation{
		environment: environment,
		container:   cmd.String("container"),
		instance:    cmd.String("instance"),
		tty:         tty,
		noStdin:     noStdin,
		stdinFile:   stdinFile,
		localRaw:    tty && !noStdin && stdinTTY,
		command:     command,
	}, nil
}

func rawSubcommandArgs(cmd *cli.Command) []string {
	if root := cmd.Root(); root != nil && root != cmd {
		if rootArgs := root.Args().Slice(); len(rootArgs) > 0 {
			return rootArgs[1:]
		}
	}
	return cmd.Args().Slice()
}

func valueFlagsOf(cmd *cli.Command) map[string]bool {
	out := map[string]bool{}
	for _, c := range cmd.Lineage() {
		for _, f := range c.Flags {
			if _, ok := f.(*cli.BoolFlag); ok {
				continue
			}
			for _, name := range f.Names() {
				out["-"+name] = true
				out["--"+name] = true
			}
		}
	}
	return out
}

func splitExecArgs(raw []string, valueFlags map[string]bool) (posBefore, command []string, hasDashDash bool) {
	scanFlags := true
	for i := 0; i < len(raw); i++ {
		arg := raw[i]
		if arg == "--" {
			return posBefore, raw[i+1:], true
		}
		if scanFlags && strings.HasPrefix(arg, "-") && arg != "-" {
			if !startsWithFlagLetter(arg) {
				scanFlags = false
				posBefore = append(posBefore, arg)
				continue
			}
			if !strings.Contains(arg, "=") && valueFlags[arg] {
				i++
			}
			continue
		}
		posBefore = append(posBefore, arg)
	}
	return posBefore, nil, false
}

func startsWithFlagLetter(arg string) bool {
	trimmed := strings.TrimPrefix(arg, "--")
	if trimmed == arg {
		trimmed = strings.TrimPrefix(arg, "-")
	}
	if trimmed == "" {
		return false
	}
	r, _ := utf8.DecodeRuneInString(trimmed)
	return unicode.IsLetter(r)
}

type execTerminal struct {
	mu             sync.Mutex
	report         *tui.Report
	step           *tui.Step
	localRaw       bool
	stdinFile      *os.File
	resizeCh       chan orchestrator.TerminalSize
	interrupted    bool
	readyCalled    bool
	rawModeEntered bool
	restoreFn      func()
	stopResizeFn   func()
}

func newExecTerminal(inv execInvocation, stderr io.Writer, clusterRef string) *execTerminal {
	et := &execTerminal{
		localRaw:  inv.localRaw,
		stdinFile: inv.stdinFile,
	}
	if inv.localRaw {
		et.resizeCh = make(chan orchestrator.TerminalSize, 1)
	}
	if inv.tty {
		if f, ok := stderr.(*os.File); ok && f != nil {
			if opts := tui.Detect(f, os.Getenv); opts.Terminal {
				et.report = tui.New(f, opts)
				et.step = et.report.Step("Connecting to " + clusterRef)
			}
		}
	}
	return et
}

func (et *execTerminal) ready(ctx context.Context) error {
	et.mu.Lock()
	if et.interrupted || ctx.Err() != nil {
		et.mu.Unlock()
		return context.Cause(ctx)
	}
	et.readyCalled = true
	step := et.step
	et.mu.Unlock()

	if step != nil {
		step.Clear()
	}
	if !et.localRaw {
		return nil
	}

	et.mu.Lock()
	if et.interrupted || ctx.Err() != nil {
		et.mu.Unlock()
		return context.Cause(ctx)
	}
	restore, err := terminal.EnterRaw(et.stdinFile)
	if err != nil {
		et.mu.Unlock()
		return err
	}
	et.restoreFn = restore
	et.rawModeEntered = true
	et.mu.Unlock()

	sizes, stopWatch := terminal.WatchResize(et.stdinFile)
	forwardDone := make(chan struct{})
	select {
	case sz, ok := <-sizes:
		if ok {
			sendLatest(et.resizeCh, orchestrator.TerminalSize{Width: sz.Width, Height: sz.Height})
		}
	default:
	}
	go func() {
		defer close(forwardDone)
		for sz := range sizes {
			sendLatest(et.resizeCh, orchestrator.TerminalSize{Width: sz.Width, Height: sz.Height})
		}
	}()
	var stopOnce sync.Once
	et.mu.Lock()
	et.stopResizeFn = func() {
		stopOnce.Do(func() {
			stopWatch()
			<-forwardDone
		})
	}
	et.mu.Unlock()
	return nil
}

func (et *execTerminal) onFirstSignal() {
	et.mu.Lock()
	et.interrupted = true
	var step *tui.Step
	if !et.readyCalled {
		step = et.step
	}
	restore := et.restoreFn
	et.mu.Unlock()

	if step != nil {
		step.Interrupt()
	}
	if restore != nil {
		restore()
	}
}

func (et *execTerminal) onSecondSignal() {
	et.mu.Lock()
	report := et.report
	restore := et.restoreFn
	et.mu.Unlock()

	if report != nil {
		report.Close()
	}
	if restore != nil {
		restore()
	}
}

func (et *execTerminal) failBeforeReady(interrupted bool) {
	et.mu.Lock()
	var step *tui.Step
	if !et.readyCalled {
		step = et.step
	}
	et.mu.Unlock()
	if step == nil {
		return
	}
	if interrupted {
		step.Interrupt()
		return
	}
	step.Fail()
}

func (et *execTerminal) stopResize() {
	et.mu.Lock()
	fn := et.stopResizeFn
	et.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func (et *execTerminal) restore() {
	et.mu.Lock()
	fn := et.restoreFn
	et.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func (et *execTerminal) closeReport() {
	if et.report != nil {
		et.report.Close()
	}
}

func (et *execTerminal) enteredRaw() bool {
	et.mu.Lock()
	defer et.mu.Unlock()
	return et.rawModeEntered
}

func sendLatest[T any](ch chan T, v T) {
	select {
	case ch <- v:
	default:
		select {
		case <-ch:
		default:
		}
		select {
		case ch <- v:
		default:
		}
	}
}

func runExec(ctx context.Context, env Env, cmd *cli.Command) error {
	inv, err := parseExecInvocation(env, cmd)
	if err != nil {
		return err
	}

	ref, err := appfile.ReadRef(env.dir(), inv.environment)
	if err != nil {
		return notHere(err, env.dir(), "exec", inv.environment, "commands in the default environment go after --")
	}

	if directClient, targetURL, ok, err := resolveDirectAPIClient(env, cmd, false); err != nil {
		return err
	} else if ok {
		return runExecViaClient(ctx, env, inv, ref, targetURL, directClient)
	}

	d, err := openCluster(env, cmd)
	if err != nil {
		if errors.Is(err, errNoActiveCluster) {
			directClient, targetURL, ok, derr := resolveDirectAPIClient(env, cmd, true)
			if derr != nil {
				return derr
			}
			if ok {
				return runExecViaClient(ctx, env, inv, ref, targetURL, directClient)
			}
		}
		return err
	}
	exit := env.Exit
	if exit == nil {
		exit = func(int) {}
	}
	resolveCtx, stopResolve := interrupt.Context(ctx, func(code int) {
		exit(code)
	})
	cp, ok, err := resolveControlPlaneSSH(resolveCtx, env, d, true)
	stopResolve()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	et := newExecTerminal(inv, env.Stderr, d.Cluster.Ref)
	defer et.closeReport()
	defer et.restore()
	defer et.stopResize()

	ctx, stopSignals := interrupt.ContextWithCode(ctx, func(int) {
		et.onFirstSignal()
	}, func(code int) {
		et.onSecondSignal()
		exit(code)
	})
	defer stopSignals()

	c, err := dialNode(ctx, env, cp)
	if err != nil {
		if code, ok := interruptedCode(ctx); ok {
			et.failBeforeReady(true)
			return &ExitError{Code: code}
		}
		et.failBeforeReady(false)
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("connecting to %s: %w", d.Cluster.Ref, err)
	}
	defer c.Close()

	var stdin io.Reader
	if !inv.noStdin {
		stdin = env.Stdin
	}

	appRef := model.AppRef{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}
	orch, err := orchestratorThrough(env, d.Cluster, c)
	if err != nil {
		et.failBeforeReady(false)
		return err
	}
	apiClient, cleanupAPI, err := sshAPIClient(ctx, env, d.Cluster, cp, c, orch)
	if err != nil {
		if code, ok := interruptedCode(ctx); ok {
			et.failBeforeReady(true)
			return &ExitError{Code: code}
		}
		et.failBeforeReady(false)
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	defer cleanupAPI()
	err = apiClient.Exec(ctx, appRef, orchestrator.ExecOptions{
		Container: inv.container,
		Instance:  inv.instance,
		Command:   inv.command,
		Stdin:     stdin,
		Stdout:    env.Stdout,
		Stderr:    env.Stderr,
		TTY:       inv.tty,
		Resize:    et.resizeCh,
		Ready:     func() error { return et.ready(ctx) },
	})
	et.stopResize()
	et.restore()

	if err != nil {
		_, interrupted := interruptedCode(ctx)
		et.failBeforeReady(interrupted)
	}

	mapped := mapExecError(ctx, err, ref.Name, d.Cluster.Ref, inv.instance)
	if mapped != nil && et.enteredRaw() {
		var exitErr *ExitError
		if !errors.As(mapped, &exitErr) && env.Stderr != nil {
			_, _ = io.WriteString(env.Stderr, "\r\n")
		}
	}
	return mapped
}

func runExecViaClient(ctx context.Context, env Env, inv execInvocation, ref appfile.Ref, target string, client interface {
	Exec(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error
}) error {
	et := newExecTerminal(inv, env.Stderr, target)
	defer et.closeReport()
	defer et.restore()
	defer et.stopResize()

	exit := env.Exit
	if exit == nil {
		exit = func(int) {}
	}
	ctx, stopSignals := interrupt.ContextWithCode(ctx, func(int) {
		et.onFirstSignal()
	}, func(code int) {
		et.onSecondSignal()
		exit(code)
	})
	defer stopSignals()

	var stdin io.Reader
	if !inv.noStdin {
		stdin = env.Stdin
	}
	appRef := model.AppRef{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}
	err := client.Exec(ctx, appRef, orchestrator.ExecOptions{
		Container: inv.container,
		Instance:  inv.instance,
		Command:   inv.command,
		Stdin:     stdin,
		Stdout:    env.Stdout,
		Stderr:    env.Stderr,
		TTY:       inv.tty,
		Resize:    et.resizeCh,
		Ready:     func() error { return et.ready(ctx) },
	})
	et.stopResize()
	et.restore()

	if err != nil {
		_, interrupted := interruptedCode(ctx)
		et.failBeforeReady(interrupted)
	}
	err = directAuthError(target, err)
	mapped := mapExecError(ctx, err, ref.Name, target, inv.instance)
	if mapped != nil && et.enteredRaw() {
		var exitErr *ExitError
		if !errors.As(mapped, &exitErr) && env.Stderr != nil {
			_, _ = io.WriteString(env.Stderr, "\r\n")
		}
	}
	return mapped
}

func interruptedCode(ctx context.Context) (int, bool) {
	var sigErr *interrupt.SignalError
	if errors.As(context.Cause(ctx), &sigErr) {
		return sigErr.Code, true
	}
	return 0, false
}

func mapExecError(ctx context.Context, err error, app, cluster, wantInstance string) error {
	if code, ok := interruptedCode(ctx); ok {
		return &ExitError{Code: code}
	}
	if err == nil {
		return nil
	}
	var exitErr *orchestrator.ExitError
	if errors.As(err, &exitErr) {
		return &ExitError{Code: exitErr.Code}
	}
	if errors.Is(err, syscall.EPIPE) {
		return &ExitError{Code: 141}
	}
	if errors.Is(err, orchestrator.ErrNoApp) {
		return fmt.Errorf("there is no app %s on %s", app, cluster)
	}
	if errors.Is(err, orchestrator.ErrNoContainers) {
		return fmt.Errorf("%s on %s has no containers", app, cluster)
	}
	var noRep *orchestrator.NoRunningReplicasError
	if errors.As(err, &noRep) {
		return fmt.Errorf("%s in %s on %s has no running replicas", noRep.Container, app, cluster)
	}
	var amb *orchestrator.AmbiguousContainerError
	if errors.As(err, &amb) {
		return fmt.Errorf("%s on %s has containers %s; pass --container <name>", app, cluster, strings.Join(amb.Containers, ", "))
	}
	var unk *orchestrator.UnknownContainerError
	if errors.As(err, &unk) {
		return fmt.Errorf("%s on %s has no container %s (it has %s)", app, cluster, unk.Container, strings.Join(unk.Containers, ", "))
	}
	var ie *orchestrator.InstanceError
	if errors.As(err, &ie) {
		switch ie.Reason {
		case orchestrator.InstanceNotFound:
			return fmt.Errorf("%s on %s has no instance %s", app, cluster, ie.Instance)
		case orchestrator.InstanceIsCron:
			return fmt.Errorf("instance %s belongs to a cron job; mooctl exec only targets app containers", ie.Instance)
		case orchestrator.InstanceTerminating:
			return fmt.Errorf("instance %s is stopping", ie.Instance)
		case orchestrator.InstanceNotRunning:
			return fmt.Errorf("instance %s is not running", ie.Instance)
		case orchestrator.InstanceContainerMismatch:
			return fmt.Errorf("instance %s runs container %s, not %s", ie.Instance, ie.ActualContainer, ie.Container)
		}
	}
	if errors.Is(err, orchestrator.ErrNoContainer) {
		if wantInstance != "" {
			return fmt.Errorf("instance %s stopped before the session started", wantInstance)
		}
		return errors.New("target replica stopped before the session started; try again")
	}
	return err
}
