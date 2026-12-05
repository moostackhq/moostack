package cli

import (
	"maps"

	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/buildx"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deployfile"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/tui"
)

func deployCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:      "deploy",
		Usage:     "build the app in the current directory, as its deploy.yaml says, and deploy it; with an environment, deploy.<environment>.yaml is merged onto it first",
		ArgsUsage: "[environment]",
		Flags: []cli.Flag{
			&cli.BoolFlag{Name: "remove", Usage: "remove the app in the current directory from its cluster instead"},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error { return deploy(ctx, env, cmd) },
	}
}

func deploy(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.Bool("remove") {
		return removeApp(ctx, env, cmd)
	}
	if cmd.NArg() > 1 {
		return wantArgs(cmd, 1)
	}
	environment, err := environmentOf(cmd)
	if err != nil {
		return err
	}
	app, err := deployfile.Read(".", environment)
	if err != nil {
		return notHere(err, "deploy", environment)
	}
	if err := orchestratorThrough(env, nil).Check(unbuilt(app, "")); err != nil {
		return err
	}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()
	d, err := openClusterOf(env, cmd, app.Cluster)
	if err != nil {
		return err
	}
	if err := updateFromRemote(ctx, d.Path); err != nil {
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl cluster node-add", d.Cluster.Ref)
	}
	r.Say("Deploying %s to %s", app.Name, d.Cluster.Ref)
	secrets, err := readSecrets(env, cmd, d, app.Secrets)
	if err != nil {
		return err
	}
	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		connecting.Fail()
		return err
	}
	defer cpClient.Close()
	ctx, release, err := hold(ctx, cpClient)
	if err != nil {
		connecting.Fail()
		return err
	}
	defer release()
	if d, err = clusterdir.Open(d.Path); err != nil {
		connecting.Fail()
		return err
	}
	orch := orchestratorThrough(env, cpClient)
	if err := orch.CheckOnCluster(ctx, unbuilt(app, d.Cluster.Domain)); err != nil {
		connecting.Fail()
		return err
	}
	connecting.Done()

	images, err := buildAll(ctx, env, r, d, app, cp, cpClient, orch)
	if err != nil {
		return err
	}
	run := toRun(app, images, secrets, d.Cluster.Domain)
	tell, end := telling(r, func(step orchestrator.Step) string {
		switch step {
		case orchestrator.WaitingForCluster:
			return "Waiting for the cluster to be ready for apps"
		case orchestrator.Applying:
			return "Applying " + app.Name
		}
		return "Waiting for " + app.Name + " to be ready"
	})
	err = orch.Deploy(ctx, run, tell)
	end(err)
	if err != nil {
		return err
	}
	if err := keepRunning(ctx, cp, cpClient, images); err != nil {
		return err
	}
	deployed := func(hosts []string) {
		fmt.Fprintf(env.Stdout, "Deployed %s to %s\n", app.Name, d.Cluster.Ref)
		var printed []string
		for _, c := range app.Containers {
			if ref, ok := images[c.Name]; ok && !slices.Contains(printed, ref) {
				fmt.Fprintf(env.Stdout, "Image: %s\n", ref)
				printed = append(printed, ref)
			}
		}
		for _, host := range hosts {
			fmt.Fprintf(env.Stdout, "URL: https://%s\n", host)
		}
	}
	var hosts []string
	for _, c := range run.Containers {
		hosts = append(hosts, run.Hosts(c)...)
	}
	if len(hosts) == 0 {
		deployed(nil)
		return nil
	}
	tell, end = telling(r, func(orchestrator.Step) string { return "Waiting for certificates" })
	err = orch.Certificate(ctx, run.Ref(), hosts, tell)
	if err != nil && ctx.Err() != nil {
		end(err)
		deployed(nil)
		return context.Cause(ctx)
	}
	why := map[string]string{}
	var none *orchestrator.NoCertificateError
	if errors.As(err, &none) {
		why = none.Why
	} else if err != nil {
		for _, host := range hosts {
			why[host] = err.Error()
		}
	}
	for _, host := range hosts {
		if reason, without := why[host]; without {
			r.Warn("%s has no certificate yet: %s", host, reason)
		}
	}
	end(nil)
	deployed(hosts)
	return nil
}

func toRun(app *deployfile.App, images, secrets map[string]string, domain string) model.App {
	out := model.App{Project: app.Project, Environment: app.Environment, Name: app.Name, Manifests: app.Manifests, Chart: app.Chart, Domain: domain}
	if len(app.Secrets) > 0 {
		out.Secrets = map[string]string{}
		for _, name := range app.Secrets {
			out.Secrets[name] = secrets[name]
		}
	}
	if app.Manifests != "" || app.Chart != "" {
		if len(images) > 0 {
			out.Images = images
		}
		return out
	}
	for _, c := range app.Containers {
		run := model.Container{
			Name:        c.Name,
			Image:       cmp.Or(c.Image, images[c.Name]),
			Command:     c.Command,
			Port:        c.Port,
			Host:        c.Host,
			DefaultHost: c.DefaultHost,
			Replicas:    c.Replicas,
			Rolling:     c.Rolling,
			StopDelay:   c.StopDelay,
		}
		if len(c.Env) > 0 {
			run.Env = map[string]model.Value{}
			for variable, v := range c.Env {
				run.Env[variable] = model.Value{Value: v.Value, Secret: v.Secret}
			}
		}
		for _, v := range c.Volumes {
			run.Volumes = append(run.Volumes, model.Volume{Name: v.Name, Path: v.Path})
		}
		if c.PreStart != nil {
			run.PreStart = new(commandOf(*c.PreStart))
		}
		for _, cron := range c.Cron {
			run.Cron = append(run.Cron, model.Cron{Name: cron.Name, Schedule: cron.Schedule, Command: commandOf(cron.Command)})
		}
		if c.Healthcheck != nil {
			run.Healthcheck = &model.Healthcheck{Path: c.Healthcheck.Path, Command: c.Healthcheck.Command}
		}
		out.Containers = append(out.Containers, run)
	}
	return out
}

func commandOf(c deployfile.Command) model.Command {
	out := model.Command{Command: c.Command}
	if c.User == "" {
		return out
	}
	user, group, grouped := strings.Cut(c.User, ":")
	out.User = &model.User{}
	out.User.ID, _ = strconv.ParseInt(user, 10, 64)
	if grouped {
		id, _ := strconv.ParseInt(group, 10, 64)
		out.User.Group = &id
	}
	return out
}

func unbuilt(app *deployfile.App, domain string) model.App {
	images := map[string]string{}
	for _, c := range app.Containers {
		if c.Build != nil {
			images[c.Name] = registry.Name + "/" + repository(app.Project, app.Environment, app.Name) + "/" + c.Name
		}
	}
	return toRun(app, images, nil, domain)
}

func repository(project, environment, app string) string {
	return project + "/" + environment + "/" + app
}

func buildAll(ctx context.Context, env Env, r *tui.Report, d *clusterdir.Dir, app *deployfile.App, cp clusterdir.Node, cpClient remote, orch orchestrator.Orchestrator) (map[string]string, error) {
	type job struct {
		repo, label string
		build       deployfile.Build
	}
	var jobs []job
	for _, c := range app.Containers {
		if c.Build != nil && !slices.ContainsFunc(jobs, func(j job) bool { return j.build == *c.Build }) {
			jobs = append(jobs, job{repository(app.Project, app.Environment, app.Name) + "/" + c.Name, c.Name, *c.Build})
		}
	}
	if len(jobs) == 0 {
		return nil, nil
	}
	arches, err := architectures(ctx, d, orch)
	if err != nil {
		return nil, err
	}
	built := map[deployfile.Build]string{}
	for _, j := range jobs {
		ref, err := buildAndPush(ctx, env, r, j.repo, j.label, j.build, arches, cp, cpClient)
		if err != nil {
			return nil, err
		}
		built[j.build] = ref
	}
	images := map[string]string{}
	for _, c := range app.Containers {
		if c.Build != nil {
			images[c.Name] = built[*c.Build]
		}
	}
	return images, nil
}

func architectures(ctx context.Context, d *clusterdir.Dir, orch orchestrator.Orchestrator) ([]string, error) {
	onCluster, err := orch.Nodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing the nodes' architectures: %w", err)
	}
	var arches []string
	for _, n := range onCluster {
		if n.Architecture != "" {
			arches = append(arches, n.Architecture)
		}
	}
	nodes, err := d.Nodes()
	if err != nil {
		return nil, err
	}
	for _, n := range nodes {
		arches = append(arches, n.Architecture)
	}
	slices.Sort(arches)
	return slices.Compact(arches), nil
}

func readSecrets(env Env, cmd *cli.Command, d *clusterdir.Dir, names []string) (map[string]string, error) {
	if len(names) == 0 {
		return nil, nil
	}
	t, closeTerminal := openTerminal(env)
	defer closeTerminal()
	store, err := secretstore.Unlock(filepath.Join(d.Path, secretstore.FileName), keyOptions(env, cmd, t))
	if err != nil {
		return nil, err
	}
	values := map[string]string{}
	for _, name := range names {
		s, err := store.Get(name)
		if errors.Is(err, secretstore.ErrNotFound) {
			return nil, fmt.Errorf("the secret store has no secret %s; add it with mooctl secret edit", name)
		}
		if err != nil {
			return nil, fmt.Errorf("secret %s: %w", name, err)
		}
		values[name] = s.Value
	}
	return values, nil
}

const buildDirPrefix = "mooctl-build-"

func buildAndPush(ctx context.Context, env Env, r *tui.Report, repo, label string, build deployfile.Build, arches []string, cp clusterdir.Node, cpClient remote) (string, error) {
	docker := buildx.Docker{Path: env.Docker}
	daemon, err := docker.Check(ctx)
	if err != nil {
		return "", err
	}
	docker.Builder = daemon.Builder
	sweepBuildDirs()
	tmp, err := os.MkdirTemp("", buildDirPrefix+strconv.Itoa(os.Getpid())+"-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)

	buildDir, file := build.Dockerfile, ""
	var args map[string]string
	if build.Railpack != "" {
		buildDir = build.Railpack
		if file, args, err = railpackPlan(ctx, env, buildDir, tmp); err != nil {
			return "", err
		}
	}
	tag := registry.Name + "/" + repo + ":build"
	layouts := map[string]string{}
	for _, arch := range arches {
		building := r.Step("Building " + label + " for linux/" + arch)
		docker.Output = building.Output()
		dest := filepath.Join(tmp, arch)
		if err := docker.BuildFile(ctx, buildDir, file, args, tag, arch, dest); err != nil {
			if ctx.Err() != nil {
				building.Interrupt()
			} else {
				building.Fail()
			}
			return "", buildError(label, arch, daemon.Arch, err)
		}
		building.Done()
		layouts[arch] = dest
	}
	pushing := r.Step("Pushing " + label)
	digest, err := registry.Push(ctx, layouts, registryAddr(cp), repo, cpClient.DialTCP, pushing.Progress)
	if err != nil {
		pushing.Fail()
		return "", err
	}
	pushing.Done()
	return registry.Image(repo, digest), nil
}

func keepRunning(ctx context.Context, cp clusterdir.Node, cpClient remote, images map[string]string) error {
	var marked []string
	for _, name := range slices.Sorted(maps.Keys(images)) {
		ref := images[name]
		repo, digest, ok := strings.Cut(strings.TrimPrefix(ref, registry.Name+"/"), "@sha256:")
		if !ok || slices.Contains(marked, ref) {
			continue
		}
		if err := registry.Tag(ctx, registryAddr(cp), repo, digest, registry.LiveTag, cpClient.DialTCP); err != nil {
			return err
		}
		marked = append(marked, ref)
	}
	return nil
}

func hold(ctx context.Context, cp remote) (_ context.Context, release func(), err error) {
	lock, err := cp.Lock(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("taking the operation lock: %w", err)
	}
	held, cancel := context.WithCancelCause(ctx)
	go func() {
		select {
		case <-lock.Done():
			cancel(errLockLost)
		case <-held.Done():
		}
	}()
	return held, func() {
		cancel(context.Canceled)
		lock.Close()
	}, nil
}

func registryAddr(cp clusterdir.Node) string {
	return netip.AddrPortFrom(cp.PrivateAddress, registry.Port).String()
}

var buildDirName = regexp.MustCompile(`^` + buildDirPrefix + `([0-9]+)-`)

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

const railpackFrontend = "ghcr.io/railwayapp/railpack-frontend"

var railpackFrontendDigests = map[string]string{
	"0.43.0": "sha256:355ef61fae6f2551103cd8b10c710cb07167dd353d561f15c69b8d7ac1c676cc",
}

var railpackVersion = regexp.MustCompile(`v?([0-9]+\.[0-9]+\.[0-9]+)`)

func railpackPlan(ctx context.Context, env Env, dir, tmp string) (string, map[string]string, error) {
	railpack := cmp.Or(env.Railpack, "railpack")
	if _, err := exec.LookPath(railpack); err != nil {
		return "", nil, fmt.Errorf("there is no %s command, which builds apps whose deploy.yaml says railpack; install it from https://railpack.com", railpack)
	}
	out, err := exec.CommandContext(ctx, railpack, "--version").Output()
	if err != nil {
		return "", nil, fmt.Errorf("%s --version: %w", railpack, err)
	}
	m := railpackVersion.FindStringSubmatch(string(out))
	if m == nil {
		return "", nil, fmt.Errorf("%s --version printed no version: %q", railpack, strings.TrimSpace(string(out)))
	}
	digest, ok := railpackFrontendDigests[m[1]]
	if !ok {
		return "", nil, fmt.Errorf("railpack is %s; mooctl builds with Railpack %s", m[1], strings.Join(slices.Sorted(maps.Keys(railpackFrontendDigests)), ", "))
	}
	frontend := railpackFrontend + ":v" + m[1] + "@" + digest
	plan := filepath.Join(tmp, "railpack-plan.json")
	prepare := exec.CommandContext(ctx, railpack, "prepare", dir, "--plan-out", plan, "--info-out", filepath.Join(tmp, "railpack-info.json"))
	var stderr bytes.Buffer
	prepare.Stdout, prepare.Stderr = env.Stderr, &stderr
	if err := prepare.Run(); err != nil {
		return "", nil, fmt.Errorf("railpack prepare: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return plan, map[string]string{"BUILDKIT_SYNTAX": frontend}, nil
}
