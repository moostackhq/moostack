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

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/buildx"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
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
		Usage:     "build the app in the current directory, as its app.yaml says, and deploy it; with an environment, app.<environment>.yaml is merged onto it first",
		ArgsUsage: "[environment]",
		Flags: []cli.Flag{
			&cli.BoolFlag{Name: "remove", Usage: "remove the app in the current directory from its cluster instead"},
			&cli.StringFlag{Name: "secrets", Usage: "secret store for app secrets (<path> or cluster:<project>/<environment>/<app>) (env: MOOCTL_SECRETS)"},
			yesFlag(),
		},
		Action: func(ctx context.Context, cmd *cli.Command) error { return deploy(ctx, env, cmd) },
	}
}

func deploy(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.Bool("remove") {
		if cmd.IsSet("secrets") {
			return errors.New("--secrets cannot be combined with --remove")
		}
		return removeApp(ctx, env, cmd)
	}
	if cmd.NArg() > 1 {
		return wantArgs(cmd, 1)
	}
	overrideTarget, err := parseDeploySecretsOverride(cmd)
	if err != nil {
		return err
	}
	environment, err := environmentOf(cmd)
	if err != nil {
		return err
	}
	spec, err := appfile.Read(env.dir(), environment)
	if err != nil {
		return notHere(err, env.dir(), "deploy", environment, "")
	}
	placeholders := placeholderImages(spec)
	checkApp, err := spec.AppForCheck(placeholders.containers, placeholders.cron)
	if err != nil {
		return appfile.FormatError(err)
	}
	if err := orchestratorForCheck(env).Check(checkApp); err != nil {
		return appfile.FormatError(err)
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
	plannedStorage := d.Cluster.Storage.Clone()
	plannedDefaultStorage := plannedStorage.EffectiveDefault()
	storageSpecs := orchestratorForCheck(env).Capabilities().StorageProviders
	defaultVolSize := defaultVolumeSizeFunc(plannedStorage, storageSpecs)
	planned, err := spec.Resolve(appfile.ResolveInput{
		Domain:            plannedDomain,
		DefaultStorage:    plannedDefaultStorage,
		DefaultVolumeSize: defaultVolSize,
		ContainerImages:   placeholders.containers,
		CronImages:        placeholders.cron,
	})
	if err != nil {
		return appfile.FormatError(err)
	}
	if err := checkDeclaredVolumeBackends(d.Cluster.Storage, storageSpecs, planned.VolumeSpecs); err != nil {
		return err
	}
	var resolvedSecret deploySecretStore
	if len(spec.Secrets) > 0 {
		if err := keyOptions(env, cmd, nil, nil).Validate(); err != nil {
			return err
		}
		resolvedSecret, err = resolveDeploySecretStore(env, d, spec.Ref, overrideTarget)
		if err != nil {
			return err
		}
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
	orch, err := orchestratorThrough(env, d.Cluster, cpClient)
	if err != nil {
		connecting.Fail()
		return err
	}
	if err := orch.CheckOnCluster(ctx, planned); err != nil {
		connecting.Fail()
		return appfile.FormatError(err)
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

	updating, existingVolumes := existingAppState(apps, spec.Ref)
	resizeModeOf := volumeResizeModeFunc(d.Cluster.Storage, orch.Capabilities().StorageProviders)
	if err := confirmPlan(ctx, env, cmd, formatDeployPlanWithStorage(d.Cluster.Ref, spec, planned, updating, resolvedSecret.planLabel, existingVolumes, resizeModeOf)); err != nil {
		return err
	}

	var secretsBefore []byte
	if len(spec.Secrets) > 0 && resolvedSecret.inCluster {
		secretsBefore, err = os.ReadFile(resolvedSecret.path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	secrets, err := readSecrets(env, cmd, resolvedSecret, spec.Secrets)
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
	if len(planned.VolumeSpecs) > 0 && !d.Cluster.Storage.Equal(plannedStorage) {
		checking.Fail()
		return fmt.Errorf("%s's storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
	if len(spec.Secrets) > 0 {
		afterSecret, err := resolveDeploySecretStore(env, d, spec.Ref, overrideTarget)
		if err != nil {
			checking.Fail()
			if resolvedSecret.inCluster && errors.Is(err, secretstore.ErrNoStore) {
				return fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
			}
			return err
		}
		if afterSecret.path != resolvedSecret.path || afterSecret.inCluster != resolvedSecret.inCluster {
			checking.Fail()
			if !resolvedSecret.inCluster && !afterSecret.inCluster {
				return fmt.Errorf("%s's resolved secret store changed meanwhile; run again", d.Cluster.Ref)
			}
			return fmt.Errorf("%s's resolved secret store changed in the remote meanwhile; run again", d.Cluster.Ref)
		}
		if resolvedSecret.inCluster {
			secretsAfter, err := os.ReadFile(resolvedSecret.path)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				checking.Fail()
				return err
			}
			if !bytes.Equal(secretsBefore, secretsAfter) {
				checking.Fail()
				return fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
			}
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
	updatingNow, existingVolumesNow := existingAppState(appsNow, spec.Ref)
	if updatingNow != updating || !slices.Equal(existingVolumesNow, existingVolumes) {
		checking.Fail()
		return fmt.Errorf("app %s on %s changed meanwhile; run again", spec.Ref, d.Cluster.Ref)
	}
	checked := planned
	if len(spec.Secrets) > 0 {
		checked, err = spec.Resolve(appfile.ResolveInput{
			Domain:            d.Cluster.Domain,
			DefaultStorage:    d.Cluster.Storage.EffectiveDefault(),
			DefaultVolumeSize: defaultVolumeSizeFunc(d.Cluster.Storage, orch.Capabilities().StorageProviders),
			ContainerImages:   placeholders.containers,
			CronImages:        placeholders.cron,
			Secrets:           secrets,
		})
		if err != nil {
			checking.Fail()
			return appfile.FormatError(err)
		}
	}
	if err := checkDeclaredVolumeBackends(d.Cluster.Storage, orch.Capabilities().StorageProviders, checked.VolumeSpecs); err != nil {
		checking.Fail()
		return err
	}
	if err := orch.CheckOnCluster(ctx, checked); err != nil {
		checking.Fail()
		return appfile.FormatError(err)
	}
	var adminTLS registry.TLS
	if len(spec.ContainerBuilds) > 0 || len(spec.CronBuilds) > 0 {
		adminTLS, err = readRegistryAdminTLS(ctx, cpClient)
		if err != nil {
			checking.Fail()
			return err
		}
	}
	checking.Done()

	images, err := buildAll(ctx, env, r, d, spec, cp, cpClient, orch, adminTLS)
	if err != nil {
		return err
	}
	run, err := spec.Resolve(appfile.ResolveInput{
		Domain:            d.Cluster.Domain,
		DefaultStorage:    d.Cluster.Storage.EffectiveDefault(),
		DefaultVolumeSize: defaultVolumeSizeFunc(d.Cluster.Storage, orch.Capabilities().StorageProviders),
		ContainerImages:   images.containers,
		CronImages:        images.cron,
		Secrets:           secrets,
	})
	if err != nil {
		return appfile.FormatError(err)
	}
	tell, end := telling(r, func(step orchestrator.Step) string {
		switch step {
		case orchestrator.WaitingForCluster:
			return "Waiting for the cluster to be ready for apps"
		case orchestrator.Applying:
			return "Applying " + spec.Ref.Name
		case orchestrator.RollingBack:
			return "Rolling back " + spec.Ref.Name
		}
		return "Waiting for " + spec.Ref.Name + " to be ready"
	})
	err = orch.Deploy(ctx, run, tell)
	end(err)
	if err != nil {
		return appfile.FormatError(err)
	}
	if err := keepRunning(ctx, cp, cpClient, images, adminTLS); err != nil {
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

func placeholderImages(spec *appfile.File) builtImages {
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

func buildAll(ctx context.Context, env Env, r *tui.Report, d *clusterdir.Dir, spec *appfile.File, cp clusterdir.Node, cpClient remote, orch orchestrator.Orchestrator, adminTLS registry.TLS) (builtImages, error) {
	type job struct {
		repo, label string
		build       appfile.Build
	}
	var jobs []job
	baseRepo := repository(spec.Ref.Project, spec.Ref.Environment, spec.Ref.Name)
	addJobs := func(builds map[string]appfile.Build, prefix string) {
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
	built := map[appfile.Build]string{}
	for _, j := range jobs {
		ref, err := buildAndPush(ctx, env, r, j.repo, j.label, j.build, arches, cp, cpClient, adminTLS)
		if err != nil {
			return builtImages{}, err
		}
		built[j.build] = ref
	}
	resolve := func(builds map[string]appfile.Build) map[string]string {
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

type deploySecretStore struct {
	path       string
	inCluster  bool
	planLabel  string
	cmdTarget  string
	clusterRef string
}

func parseDeploySecretsOverride(cmd *cli.Command) (*storeTarget, error) {
	var raw string
	switch {
	case cmd.IsSet("secrets"):
		raw = cmd.String("secrets")
		if strings.TrimSpace(raw) == "" {
			return nil, errors.New("--secrets is empty; pass a secret store path or cluster:<project>/<environment>/<app>")
		}
	default:
		v, ok := os.LookupEnv("MOOCTL_SECRETS")
		if !ok {
			return nil, nil
		}
		if strings.TrimSpace(v) == "" {
			return nil, errors.New("MOOCTL_SECRETS is empty; set it to a secret store or unset it")
		}
		raw = v
	}
	t, err := parseStoreTarget(raw)
	if err != nil {
		return nil, err
	}
	if t.kind == storeCluster {
		return nil, errors.New("cluster secret store cannot be used with mooctl deploy; use an app secret store (secrets.<environment>.enc.yaml or cluster:<project>/<environment>/<app>)")
	}
	return &t, nil
}

func resolveDeploySecretStore(env Env, d *clusterdir.Dir, appRef model.AppRef, override *storeTarget) (deploySecretStore, error) {
	if override != nil {
		if override.kind == storeLocal {
			p := resolveLocalPath(env, override.raw)
			if err := checkLocalBrokenSymlink(p, override.raw); err != nil {
				return deploySecretStore{}, err
			}
			if _, err := os.Stat(p); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return deploySecretStore{}, fmt.Errorf("%w at %s; create one with mooctl secret init %s", secretstore.ErrNoStore, override.raw, override.raw)
				}
				return deploySecretStore{}, err
			}
			return deploySecretStore{
				path:      p,
				inCluster: false,
				planLabel: override.raw,
				cmdTarget: override.raw,
			}, nil
		}
		rel, exists, err := resolveClusterStoreRel(d.Path, *override, false)
		if err != nil {
			return deploySecretStore{}, err
		}
		if !exists {
			return deploySecretStore{}, fmt.Errorf("%w at cluster %s (%s); create one with mooctl -c %s secret init %s", secretstore.ErrNoStore, d.Cluster.Ref, filepath.ToSlash(rel), d.Cluster.Ref, override.raw)
		}
		p := filepath.Join(d.Path, rel)
		return deploySecretStore{
			path:       p,
			inCluster:  true,
			planLabel:  fmt.Sprintf("cluster %s (%s)", d.Cluster.Ref, filepath.ToSlash(rel)),
			cmdTarget:  override.raw,
			clusterRef: d.Cluster.Ref,
		}, nil
	}

	localYAMLName := fmt.Sprintf("secrets.%s.enc.yaml", appRef.Environment)
	localYMLName := fmt.Sprintf("secrets.%s.enc.yml", appRef.Environment)
	appTarget := storeTarget{
		kind:        storeClusterApp,
		raw:         fmt.Sprintf("cluster:%s/%s/%s", appRef.Project, appRef.Environment, appRef.Name),
		project:     appRef.Project,
		environment: appRef.Environment,
		app:         appRef.Name,
	}
	clusterYAMLRel, clusterYMLRel := clusterStoreRelPaths(appTarget)
	clusterYAMLPath := filepath.Join(d.Path, clusterYAMLRel)
	clusterYMLPath := filepath.Join(d.Path, clusterYMLRel)
	if err := checkNoSymlinkUnderClusterSecrets(d.Path, filepath.Dir(clusterYAMLPath)); err != nil {
		return deploySecretStore{}, err
	}

	type candidate struct {
		path      string
		inCluster bool
		planLabel string
		cmdTarget string
		info      os.FileInfo
	}
	candidates := []candidate{
		{
			path:      resolveLocalPath(env, localYAMLName),
			inCluster: false,
			planLabel: localYAMLName,
			cmdTarget: localYAMLName,
		},
		{
			path:      resolveLocalPath(env, localYMLName),
			inCluster: false,
			planLabel: localYMLName,
			cmdTarget: localYMLName,
		},
		{
			path:      clusterYAMLPath,
			inCluster: true,
			planLabel: fmt.Sprintf("cluster %s (%s)", d.Cluster.Ref, filepath.ToSlash(clusterYAMLRel)),
			cmdTarget: appTarget.raw,
		},
		{
			path:      clusterYMLPath,
			inCluster: true,
			planLabel: fmt.Sprintf("cluster %s (%s)", d.Cluster.Ref, filepath.ToSlash(clusterYMLRel)),
			cmdTarget: appTarget.raw,
		},
	}

	var found []candidate
	for _, c := range candidates {
		info, err := os.Lstat(c.path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return deploySecretStore{}, err
		}
		c.info = info
		found = append(found, c)
	}

	switch len(found) {
	case 0:
		return deploySecretStore{}, fmt.Errorf("%w for %s; create one with:\n  mooctl secret init %s\n  or: mooctl -c %s secret init %s", secretstore.ErrNoStore, appRef, localYAMLName, d.Cluster.Ref, appTarget.raw)
	case 1:
		chosen := found[0]
		if chosen.inCluster {
			if chosen.info.Mode()&os.ModeSymlink != 0 {
				return deploySecretStore{}, fmt.Errorf("refusing symlink %s inside cluster secrets directory", chosen.path)
			}
		} else if chosen.info.Mode()&os.ModeSymlink != 0 {
			if _, err := os.Stat(chosen.path); errors.Is(err, os.ErrNotExist) {
				return deploySecretStore{}, fmt.Errorf("%s: broken symbolic link", chosen.path)
			} else if err != nil {
				return deploySecretStore{}, err
			}
		}
		return deploySecretStore{
			path:       chosen.path,
			inCluster:  chosen.inCluster,
			planLabel:  chosen.planLabel,
			cmdTarget:  chosen.cmdTarget,
			clusterRef: d.Cluster.Ref,
		}, nil
	case 2:
		if found[0].inCluster && found[1].inCluster {
			return deploySecretStore{}, fmt.Errorf("ambiguous secret store: both %s and %s exist; remove one", found[0].planLabel, found[1].planLabel)
		}
		return deploySecretStore{}, fmt.Errorf("ambiguous secret store: both %s and %s exist; remove one or pass --secrets <store> (or MOOCTL_SECRETS)", found[0].planLabel, found[1].planLabel)
	default:
		labels := make([]string, len(found))
		for i, c := range found {
			labels[i] = c.planLabel
		}
		return deploySecretStore{}, fmt.Errorf("ambiguous secret store: multiple stores exist (%s); remove all but one or pass --secrets <store> (or MOOCTL_SECRETS)", strings.Join(labels, ", "))
	}
}

func readSecrets(env Env, cmd *cli.Command, resolved deploySecretStore, refs []appfile.SecretRef) (map[string]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	t, closeTerminal := openTerminal(env)
	defer closeTerminal()
	store, err := secretstore.Unlock(resolved.path, keyOptions(env, cmd, t, nil))
	if err != nil {
		return nil, err
	}
	values := map[string]string{}
	for _, ref := range refs {
		s, err := store.Get(ref.StoreKey)
		if errors.Is(err, secretstore.ErrNotFound) {
			storeKey := ref.StoreKey
			if tui.Clean(storeKey) != storeKey || strings.ContainsAny(storeKey, " \t") {
				storeKey = fmt.Sprintf("%q", storeKey)
			}
			planLabel := tui.Clean(resolved.planLabel)
			cmdTarget := tui.Clean(resolved.cmdTarget)
			var addHint string
			if resolved.inCluster {
				addHint = fmt.Sprintf("mooctl -c %s secret set %s %s (or mooctl -c %s secret edit %s)", resolved.clusterRef, cmdTarget, storeKey, resolved.clusterRef, cmdTarget)
			} else {
				addHint = fmt.Sprintf("mooctl secret set %s %s (or mooctl secret edit %s)", cmdTarget, storeKey, cmdTarget)
			}
			if ref.Name != ref.StoreKey {
				return nil, fmt.Errorf("secret store %s has no secret %s (mapped from %s); add it with %s", planLabel, storeKey, ref.Name, addHint)
			}
			return nil, fmt.Errorf("secret store %s has no secret %s; add it with %s", planLabel, storeKey, addHint)
		}
		if err != nil {
			return nil, err
		}
		values[ref.StoreKey] = s.Value
	}
	return values, nil
}

const buildDirPrefix = "mooctl-build-"

func buildAndPush(ctx context.Context, env Env, r *tui.Report, repo, label string, build appfile.Build, arches []string, cp clusterdir.Node, cpClient remote, adminTLS registry.TLS) (string, error) {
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
	digest, err := registry.Push(ctx, layouts, registryAddr(cp), repo, cpClient.DialTCP, adminTLS, pushing.Progress)
	if err != nil {
		pushing.Fail()
		return "", err
	}
	pushing.Done()
	return registry.Image(repo, digest), nil
}

func keepRunning(ctx context.Context, cp clusterdir.Node, cpClient remote, images builtImages, adminTLS registry.TLS) error {
	var marked []string
	mark := func(byName map[string]string) error {
		for _, name := range slices.Sorted(maps.Keys(byName)) {
			ref := byName[name]
			repo, digest, ok := strings.Cut(strings.TrimPrefix(ref, registry.Name+"/"), "@sha256:")
			if !ok || slices.Contains(marked, ref) {
				continue
			}
			if err := registry.Tag(ctx, registryAddr(cp), repo, digest, registry.LiveTag, cpClient.DialTCP, adminTLS); err != nil {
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
	held, cancel := context.WithCancelCause(orchestrator.WithLock(ctx, lock.Done()))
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

var railpackVersion = regexp.MustCompile(`v?([0-9]+\.[0-9]+\.[0-9]+[^\s]*)`)

func railpackPlan(ctx context.Context, env Env, dir, tmp string) (string, map[string]string, error) {
	railpack := cmp.Or(env.Railpack, "railpack")
	if _, err := exec.LookPath(railpack); err != nil {
		return "", nil, fmt.Errorf("there is no %s command, which builds apps whose app.yaml says railpack; install it from https://railpack.com", railpack)
	}
	out, err := exec.CommandContext(ctx, railpack, "--version").Output()
	if err != nil {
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
		return "", nil, fmt.Errorf("railpack prepare: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return plan, map[string]string{"BUILDKIT_SYNTAX": frontend}, nil
}

func existingAppState(apps []model.AppState, ref model.AppRef) (bool, []model.VolumeSpec) {
	for _, a := range apps {
		if a.Ref() == ref {
			return true, a.VolumeSpecs
		}
	}
	return false, nil
}
