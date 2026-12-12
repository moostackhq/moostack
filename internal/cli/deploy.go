package cli

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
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
			yesFlag(),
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
	spec, err := deployfile.Read(env.dir(), environment)
	if err != nil {
		return notHere(err, "deploy", environment)
	}
	placeholders := placeholderImages(spec)
	checkApp, err := spec.AppForCheck(placeholders.containers, placeholders.cron)
	if err != nil {
		return deployfile.FormatError(err)
	}
	if err := orchestratorThrough(env, nil).Check(checkApp); err != nil {
		return deployfile.FormatError(err)
	}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	if err := updateFromRemote(ctx, d.Path); err != nil {
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	plannedDomain := d.Cluster.Domain
	planned, err := spec.Resolve(deployfile.ResolveInput{
		Domain:          plannedDomain,
		ContainerImages: placeholders.containers,
		CronImages:      placeholders.cron,
	})
	if err != nil {
		return deployfile.FormatError(err)
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}
	r.Say("Deploying %s to %s", spec.Ref.Name, d.Cluster.Ref)
	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		connecting.Fail()
		return err
	}
	defer cpClient.Close()
	orch := orchestratorThrough(env, cpClient)
	if err := orch.CheckOnCluster(ctx, planned); err != nil {
		connecting.Fail()
		return deployfile.FormatError(err)
	}
	apps, err := orch.Apps(ctx)
	if err != nil {
		connecting.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("looking for %s: %w", spec.Ref.Name, err)
	}
	connecting.Done()

	updating := slices.ContainsFunc(apps, func(a model.AppState) bool { return a.Ref() == spec.Ref })
	if err := confirmPlan(ctx, env, cmd, formatDeployPlan(d.Cluster.Ref, spec, planned, updating)); err != nil {
		return err
	}

	var secretsBefore []byte
	if len(spec.Secrets) > 0 {
		secretsBefore, err = os.ReadFile(filepath.Join(d.Path, secretstore.FileName))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	secrets, err := readSecrets(env, cmd, d, spec.Secrets)
	if err != nil {
		return err
	}

	checking := r.Step("Checking " + d.Cluster.Ref)
	ctx, release, err := hold(ctx, cpClient)
	if err != nil {
		checking.Fail()
		return err
	}
	defer release()
	if err := updateFromRemote(ctx, d.Path); err != nil {
		checking.Fail()
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		checking.Fail()
		return err
	}
	if err := sameControlPlane(d, cp); err != nil {
		checking.Fail()
		return err
	}
	if d.Cluster.Domain != plannedDomain {
		checking.Fail()
		return fmt.Errorf("%s's domain changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
	if len(spec.Secrets) > 0 {
		secretsAfter, err := os.ReadFile(filepath.Join(d.Path, secretstore.FileName))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			checking.Fail()
			return err
		}
		if !bytes.Equal(secretsBefore, secretsAfter) {
			checking.Fail()
			return fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
		}
	}
	appsNow, err := orch.Apps(ctx)
	if err != nil {
		checking.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("looking for %s: %w", spec.Ref.Name, err)
	}
	if slices.ContainsFunc(appsNow, func(a model.AppState) bool { return a.Ref() == spec.Ref }) != updating {
		checking.Fail()
		return fmt.Errorf("app %s on %s changed meanwhile; run again", spec.Ref, d.Cluster.Ref)
	}
	if err := orch.CheckOnCluster(ctx, planned); err != nil {
		checking.Fail()
		return deployfile.FormatError(err)
	}
	checking.Done()

	images, err := buildAll(ctx, env, r, d, spec, cp, cpClient, orch)
	if err != nil {
		return err
	}
	run, err := spec.Resolve(deployfile.ResolveInput{
		Domain:          d.Cluster.Domain,
		ContainerImages: images.containers,
		CronImages:      images.cron,
		Secrets:         secrets,
	})
	if err != nil {
		return deployfile.FormatError(err)
	}
	tell, end := telling(r, func(step orchestrator.Step) string {
		switch step {
		case orchestrator.WaitingForCluster:
			return "Waiting for the cluster to be ready for apps"
		case orchestrator.Applying:
			return "Applying " + spec.Ref.Name
		}
		return "Waiting for " + spec.Ref.Name + " to be ready"
	})
	err = orch.Deploy(ctx, run, tell)
	end(err)
	if err != nil {
		return deployfile.FormatError(err)
	}
	if err := keepRunning(ctx, cp, cpClient, images); err != nil {
		return err
	}
	deployed := func(hosts []string) {
		fmt.Fprintf(env.Stdout, "Deployed %s to %s\n", spec.Ref.Name, d.Cluster.Ref)
		var printed []string
		printImage := func(ref string) {
			if ref != "" && !slices.Contains(printed, ref) {
				fmt.Fprintf(env.Stdout, "Image: %s\n", ref)
				printed = append(printed, ref)
			}
		}
		for _, c := range run.Containers {
			printImage(images.containers[c.Name])
		}
		for _, cr := range run.Cron {
			printImage(images.cron[cr.Name])
		}
		for _, host := range hosts {
			fmt.Fprintf(env.Stdout, "URL: https://%s\n", host)
		}
	}
	hosts := run.Hosts()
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

type builtImages struct {
	containers map[string]string
	cron       map[string]string
}

func placeholderImages(spec *deployfile.File) builtImages {
	var images builtImages
	repo := registry.Name + "/" + repository(spec.Ref.Project, spec.Ref.Environment, spec.Ref.Name)
	if len(spec.ContainerBuilds) > 0 {
		images.containers = make(map[string]string, len(spec.ContainerBuilds))
		for name := range spec.ContainerBuilds {
			images.containers[name] = repo + "/" + name
		}
	}
	if len(spec.CronBuilds) > 0 {
		images.cron = make(map[string]string, len(spec.CronBuilds))
		for name := range spec.CronBuilds {
			images.cron[name] = repo + "/cron/" + name
		}
	}
	return images
}

func repository(project, environment, app string) string {
	return project + "/" + environment + "/" + app
}

func buildAll(ctx context.Context, env Env, r *tui.Report, d *clusterdir.Dir, spec *deployfile.File, cp clusterdir.Node, cpClient remote, orch orchestrator.Orchestrator) (builtImages, error) {
	type job struct {
		repo, label string
		build       deployfile.Build
	}
	var jobs []job
	baseRepo := repository(spec.Ref.Project, spec.Ref.Environment, spec.Ref.Name)
	addJobs := func(builds map[string]deployfile.Build, prefix string) {
		for _, name := range slices.Sorted(maps.Keys(builds)) {
			b := builds[name]
			if !slices.ContainsFunc(jobs, func(j job) bool { return j.build == b }) {
				label := prefix + name
				jobs = append(jobs, job{baseRepo + "/" + label, label, b})
			}
		}
	}
	addJobs(spec.ContainerBuilds, "")
	addJobs(spec.CronBuilds, "cron/")
	if len(jobs) == 0 {
		return builtImages{}, nil
	}
	arches, err := architectures(ctx, d, orch)
	if err != nil {
		return builtImages{}, err
	}
	built := map[deployfile.Build]string{}
	for _, j := range jobs {
		ref, err := buildAndPush(ctx, env, r, j.repo, j.label, j.build, arches, cp, cpClient)
		if err != nil {
			return builtImages{}, err
		}
		built[j.build] = ref
	}
	resolve := func(builds map[string]deployfile.Build) map[string]string {
		if len(builds) == 0 {
			return nil
		}
		out := make(map[string]string, len(builds))
		for name, b := range builds {
			out[name] = built[b]
		}
		return out
	}
	return builtImages{
		containers: resolve(spec.ContainerBuilds),
		cron:       resolve(spec.CronBuilds),
	}, nil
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

func readSecrets(env Env, cmd *cli.Command, d *clusterdir.Dir, refs []deployfile.SecretRef) (map[string]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	t, closeTerminal := openTerminal(env)
	defer closeTerminal()
	store, err := secretstore.Unlock(filepath.Join(d.Path, secretstore.FileName), keyOptions(env, cmd, t))
	if errors.Is(err, secretstore.ErrNoStore) {
		return nil, fmt.Errorf("%w on %s; create one with mooctl -c %s secret init", err, d.Cluster.Ref, d.Cluster.Ref)
	}
	if err != nil {
		return nil, err
	}
	values := map[string]string{}
	for _, ref := range refs {
		s, err := store.Get(ref.StoreKey)
		if errors.Is(err, secretstore.ErrNotFound) {
			storeKey := ref.StoreKey
			if tui.Clean(storeKey) != storeKey {
				storeKey = fmt.Sprintf("%q", storeKey)
			}
			if ref.Name != ref.StoreKey {
				return nil, fmt.Errorf("the secret store of %s has no secret %s (mapped from %s); add it with mooctl -c %s secret edit", d.Cluster.Ref, storeKey, ref.Name, d.Cluster.Ref)
			}
			return nil, fmt.Errorf("the secret store of %s has no secret %s; add it with mooctl -c %s secret edit", d.Cluster.Ref, storeKey, d.Cluster.Ref)
		}
		if err != nil {
			return nil, err
		}
		values[ref.StoreKey] = s.Value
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

func keepRunning(ctx context.Context, cp clusterdir.Node, cpClient remote, images builtImages) error {
	var marked []string
	mark := func(byName map[string]string) error {
		for _, name := range slices.Sorted(maps.Keys(byName)) {
			ref := byName[name]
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
	if err := mark(images.containers); err != nil {
		return err
	}
	return mark(images.cron)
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
