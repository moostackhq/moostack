package cli

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/tui"
)

type appTarget struct {
	label        string
	direct       bool
	directClient *apiclient.Client
	clusterDir   *clusterdir.Dir
	cp           cluster.Node
}

func resolveAppTargetDir(env Env, cmd *cli.Command) (appTarget, error) {
	if directClient, targetURL, ok, err := resolveDirectAPIClient(env, cmd, false); err != nil {
		return appTarget{}, err
	} else if ok {
		return appTarget{
			label:        targetURL,
			direct:       true,
			directClient: directClient,
		}, nil
	}

	d, err := openCluster(env, cmd)
	if err != nil {
		if errors.Is(err, errNoActiveCluster) {
			directClient, targetURL, ok, derr := resolveDirectAPIClient(env, cmd, true)
			if derr != nil {
				return appTarget{}, derr
			}
			if ok {
				return appTarget{
					label:        targetURL,
					direct:       true,
					directClient: directClient,
				}, nil
			}
		}
		return appTarget{}, err
	}
	return appTarget{
		label:      d.Cluster.Ref,
		direct:     false,
		clusterDir: d,
	}, nil
}

func resolveAppTarget(ctx context.Context, env Env, cmd *cli.Command, noNodesHint bool) (appTarget, error) {
	target, err := resolveAppTargetDir(env, cmd)
	if err != nil || target.direct {
		return target, err
	}
	cp, ok, err := resolveControlPlaneSSH(ctx, env, target.clusterDir, true)
	if err != nil {
		return appTarget{}, err
	}
	if !ok {
		if noNodesHint {
			return appTarget{}, fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", target.clusterDir.Cluster.Ref, target.clusterDir.Cluster.Ref)
		}
		return appTarget{}, fmt.Errorf("cluster %s has no nodes", target.clusterDir.Cluster.Ref)
	}
	target.cp = cp
	return target, nil
}

func (t *appTarget) connect(ctx context.Context, env Env, syncRemote bool) (*apiclient.Client, func(), error) {
	if t.direct {
		return t.directClient, func() {}, nil
	}
	if syncRemote {
		if err := updateFromRemote(ctx, t.clusterDir.Path); err != nil {
			return nil, func() {}, err
		}
	}
	d, err := clusterdir.Open(t.clusterDir.Path)
	if err != nil {
		return nil, func() {}, err
	}
	pin, ok, err := lookupControlPlanePin(env, d.Cluster.Ref)
	if err != nil {
		return nil, func() {}, err
	}
	if !ok {
		return nil, func() {}, fmt.Errorf("cluster %s has no nodes", d.Cluster.Ref)
	}
	cp, err := cluster.NodeFromControlPlanePin(pin)
	if err != nil {
		return nil, func() {}, err
	}
	t.clusterDir = d
	t.cp = cp
	cpConn, err := dialNode(ctx, env, cp)
	if err != nil {
		if ctx.Err() != nil {
			return nil, func() {}, context.Cause(ctx)
		}
		return nil, func() {}, fmt.Errorf("connecting to %s: %w", d.Cluster.Ref, err)
	}
	orch, err := orchestratorThrough(env, d.Cluster, cpConn)
	if err != nil {
		_ = cpConn.Close()
		return nil, func() {}, err
	}
	apiClient, cleanupAPI, err := sshAPIClient(ctx, env, d.Cluster, cp, cpConn, orch)
	if err != nil {
		_ = cpConn.Close()
		return nil, func() {}, err
	}
	return apiClient, func() {
		cleanupAPI()
		_ = cpConn.Close()
	}, nil
}

func placeholderImagesForSpec(spec *appfile.File) (map[string]string, map[string]string) {
	repo := registry.Name + "/" + spec.Ref.Project + "/" + spec.Ref.Environment + "/" + spec.Ref.Name
	var containers, cron map[string]string
	if len(spec.ContainerBuilds) > 0 {
		containers = make(map[string]string, len(spec.ContainerBuilds))
		for name := range spec.ContainerBuilds {
			containers[name] = repo + "/" + name
		}
	}
	if len(spec.CronBuilds) > 0 {
		cron = make(map[string]string, len(spec.CronBuilds))
		for name := range spec.CronBuilds {
			cron[name] = repo + "/cron/" + name
		}
	}
	return containers, cron
}

func resolveLocalOnlySecretStore(appDir string, appRef model.AppRef, override *deploy.SecretStoreTarget) (deploy.SecretStoreInfo, error) {
	if override != nil {
		if override.Kind == deploy.SecretStoreClusterApp {
			return deploy.SecretStoreInfo{}, errors.New("cluster:<project>/<environment>/<app> secret store requires a cluster directory (-c or -C); pass a local secret store path or let Moostack server retain existing secrets")
		}
		p := override.Raw
		if !filepath.IsAbs(p) {
			p = filepath.Join(cmp.Or(appDir, "."), p)
		}
		if fi, err := os.Lstat(p); err == nil && fi.Mode()&os.ModeSymlink != 0 {
			if _, serr := os.Stat(p); errors.Is(serr, fs.ErrNotExist) {
				return deploy.SecretStoreInfo{}, fmt.Errorf("%s: broken symbolic link", override.Raw)
			} else if serr != nil {
				return deploy.SecretStoreInfo{}, serr
			}
		}
		if _, err := os.Stat(p); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return deploy.SecretStoreInfo{}, &deploy.NoSecretStoreError{
					AppRef:   appRef,
					Override: override,
				}
			}
			return deploy.SecretStoreInfo{}, err
		}
		return deploy.SecretStoreInfo{
			Path:      p,
			InCluster: false,
			PlanLabel: override.Raw,
			CmdTarget: override.Raw,
		}, nil
	}

	localYAML := fmt.Sprintf("secrets.%s.enc.yaml", appRef.Environment)
	localYML := fmt.Sprintf("secrets.%s.enc.yml", appRef.Environment)
	base := cmp.Or(appDir, ".")
	yamlPath := filepath.Join(base, localYAML)
	ymlPath := filepath.Join(base, localYML)
	_, yamlErr := os.Lstat(yamlPath)
	_, ymlErr := os.Lstat(ymlPath)
	hasYAML := yamlErr == nil
	hasYML := ymlErr == nil
	if yamlErr != nil && !errors.Is(yamlErr, fs.ErrNotExist) {
		return deploy.SecretStoreInfo{}, yamlErr
	}
	if ymlErr != nil && !errors.Is(ymlErr, fs.ErrNotExist) {
		return deploy.SecretStoreInfo{}, ymlErr
	}
	if hasYAML && hasYML {
		return deploy.SecretStoreInfo{}, fmt.Errorf("ambiguous secret store: both %s and %s exist; remove one or pass --secrets <store> (or MOOCTL_SECRETS)", localYAML, localYML)
	}
	if !hasYAML && !hasYML {
		return deploy.SecretStoreInfo{}, &deploy.NoSecretStoreError{
			AppRef:        appRef,
			LocalFileName: localYAML,
		}
	}
	chosenPath, chosenLabel := yamlPath, localYAML
	if hasYML {
		chosenPath, chosenLabel = ymlPath, localYML
	}
	if fi, err := os.Lstat(chosenPath); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		if _, serr := os.Stat(chosenPath); errors.Is(serr, fs.ErrNotExist) {
			return deploy.SecretStoreInfo{}, fmt.Errorf("%s: broken symbolic link", chosenPath)
		} else if serr != nil {
			return deploy.SecretStoreInfo{}, serr
		}
	}
	return deploy.SecretStoreInfo{
		Path:      chosenPath,
		InCluster: false,
		PlanLabel: chosenLabel,
		CmdTarget: chosenLabel,
	}, nil
}

func runServerDeploy(ctx context.Context, env Env, cmd *cli.Command) error {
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
		return formatDeployError(err, env.dir(), "deploy", environment)
	}
	planContainers, planCron := placeholderImagesForSpec(spec)
	checkApp, err := spec.AppForCheck(planContainers, planCron)
	if err != nil {
		return formatDeployError(appfile.FormatError(err), env.dir(), "deploy", environment)
	}
	if err := orchestratorForCheck(env).Check(checkApp); err != nil {
		return formatDeployError(appfile.FormatError(err), env.dir(), "deploy", environment)
	}

	target, err := resolveAppTargetDir(env, cmd)
	if err != nil {
		return err
	}

	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	var (
		storeInfo         deploy.SecretStoreInfo
		noStoreErr        error
		plainSecrets      map[string]string
		secretHashes      map[string]string
		plannedClusterDom string
		plannedStorage    clusterdir.Storage
	)
	if target.clusterDir != nil {
		if err := syncClusterDir(ctx, r, target.clusterDir.Path); err != nil {
			return err
		}
		refreshed, err := clusterdir.Open(target.clusterDir.Path)
		if err != nil {
			return err
		}
		target.clusterDir = refreshed
		if refreshedPin, ok, cpErr := lookupControlPlanePin(env, refreshed.Cluster.Ref); cpErr == nil && ok {
			if refreshedCP, perr := cluster.NodeFromControlPlanePin(refreshedPin); perr == nil {
				target.cp = refreshedCP
			}
		}
		plannedClusterDom = target.clusterDir.Cluster.Domain
		plannedStorage = target.clusterDir.Cluster.Storage.Clone()
		planSpecCheck := spec.ToAppSpec(planContainers, planCron)
		if _, _, rerr := appfile.ResolveSpec(planSpecCheck, appfile.ResolveInput{Domain: plannedClusterDom}); rerr != nil {
			return formatDeployError(rerr, env.dir(), "deploy", environment)
		}
	}
	keyCache := &secretstore.KeyCache{}
	if len(spec.Secrets) > 0 {
		if target.clusterDir != nil {
			storeInfo, err = deploy.ResolveSecretStore(env.dir(), target.clusterDir, spec.Ref, overrideTarget)
		} else {
			storeInfo, err = resolveLocalOnlySecretStore(env.dir(), spec.Ref, overrideTarget)
		}
		if err != nil {
			var nse *deploy.NoSecretStoreError
			if overrideTarget == nil && errors.As(err, &nse) {
				noStoreErr = err
			} else {
				return formatDeployError(err, env.dir(), "deploy", environment)
			}
		} else {
			if err := keyOptions(env, cmd, nil, keyCache).Validate(); err != nil {
				return err
			}
		}
	}

	if !target.direct {
		cp, ok, err := resolveControlPlaneSSH(ctx, env, target.clusterDir, true)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", target.clusterDir.Cluster.Ref, target.clusterDir.Cluster.Ref)
		}
		target.cp = cp
	}

	if len(spec.Secrets) > 0 && noStoreErr == nil {
		plainSecrets, secretHashes, err = readLocalSecretsForDeploy(ctx, env, cmd, keyCache, storeInfo, spec.Secrets)
		if err != nil {
			return formatDeployError(err, env.dir(), "deploy", environment)
		}
	}

	r.Say("Deploying %s to %s", spec.Ref.Name, target.label)
	connectStep := r.Step(fmt.Sprintf("Connecting to %s", target.label))
	apiClient, cleanupAPI, err := target.connect(ctx, env, false)
	if err != nil {
		failOrInterruptStep(ctx, connectStep)
		return err
	}
	defer cleanupAPI()

	planSpec := spec.ToAppSpec(planContainers, planCron)
	plan, err := apiClient.PlanApp(ctx, server.AppPlanRequest{
		Spec:         planSpec,
		SecretHashes: secretHashes,
		NeedsBuilds:  len(spec.ContainerBuilds) > 0 || len(spec.CronBuilds) > 0,
	})
	if err != nil {
		failOrInterruptStep(ctx, connectStep)
		if target.direct && isUnauthenticatedAPIError(err) {
			return directAuthError(target.label, err)
		}
		return err
	}
	if len(plan.MissingSecrets) > 0 {
		connectStep.Fail()
		if noStoreErr != nil {
			if target.direct {
				return fmt.Errorf("missing secrets on %s (%s) and no local secret store found; create one with: mooctl secret init", target.label, strings.Join(plan.MissingSecrets, ", "))
			}
			return formatDeployError(noStoreErr, env.dir(), "deploy", environment)
		}
		return fmt.Errorf("missing secrets on cluster: %s", strings.Join(plan.MissingSecrets, ", "))
	}
	connectStep.Done()

	if err := confirmPlan(ctx, env, cmd, formatServerDeployPlan(target.label, spec, plan, storeInfo)); err != nil {
		return err
	}

	if err := revalidateLocalDriftAfterConfirm(ctx, env, cmd, r, keyCache, target, spec, overrideTarget, plannedClusterDom, plannedStorage, len(plan.App.VolumeSpecs) > 0, storeInfo, secretHashes); err != nil {
		return formatDeployError(err, env.dir(), "deploy", environment)
	}

	builtContainers, builtCron, err := buildAndPushAppImages(ctx, env, r, target, apiClient, spec, plan.NodeArchitectures)
	if err != nil {
		return err
	}

	if len(builtContainers) > 0 || len(builtCron) > 0 {
		if err := revalidateLocalDriftAfterConfirm(ctx, env, cmd, r, keyCache, target, spec, overrideTarget, plannedClusterDom, plannedStorage, len(plan.App.VolumeSpecs) > 0, storeInfo, secretHashes); err != nil {
			return formatDeployError(err, env.dir(), "deploy", environment)
		}
	}

	applySpec := spec.ToAppSpec(builtContainers, builtCron)
	checkStep := r.Step(fmt.Sprintf("Checking %s", target.label))
	plannedDomain := plan.Domain
	op, _, err := apiClient.ApplyApp(ctx, server.AppApplyRequest{
		IdempotencyKey:            newIdempotencyKey(),
		Source:                    model.AppSourceCLI,
		Spec:                      applySpec,
		ExpectedClusterRevision:   plan.ClusterRevision,
		ExpectedAppRevision:       plan.AppRevision,
		Secrets:                   plainSecrets,
		PlannedDomain:             &plannedDomain,
		PlannedStorageBackends:    plan.StorageBackends,
		PlannedArches:             plan.NodeArchitectures,
		PlannedAction:             plan.Action,
		PlannedExistingVolumes:    plan.ExistingVolumes,
		HasPlannedExistingVolumes: true,
	})
	if err != nil {
		failOrInterruptStep(ctx, checkStep)
		return formatAppMutationError(target, "mooctl deploy", err)
	}

	var applyResult server.AppApplyResult
	deployed, err := streamDeployOperation(ctx, apiClient, op.ID, spec.Ref.Name, r, checkStep, &applyResult)
	if deployed {
		printDeployedResult(env.Stdout, deploy.DeployOutcome{
			Deployed:   true,
			App:        spec.Ref,
			ClusterRef: target.label,
			Images:     applyResult.Images,
			Hosts:      applyResult.Hosts,
		})
	}
	if err != nil {
		if target.direct && isUnauthenticatedAPIError(err) {
			return directAuthError(target.label, err)
		}
		return err
	}
	return nil
}

func runServerRemove(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.NArg() > 1 {
		return wantArgs(cmd, 1)
	}
	environment, err := environmentOf(cmd)
	if err != nil {
		return err
	}
	ref, err := appfile.ReadRef(env.dir(), environment)
	if err != nil {
		return formatDeployError(err, env.dir(), "deploy --remove", environment)
	}
	appRef := model.AppRef{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}

	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	target, err := resolveAppTarget(ctx, env, cmd, false)
	if err != nil {
		return err
	}

	connectStep := r.Step(fmt.Sprintf("Connecting to %s", target.label))
	apiClient, cleanupAPI, err := target.connect(ctx, env, true)
	if err != nil {
		failOrInterruptStep(ctx, connectStep)
		return err
	}
	defer cleanupAPI()

	rmPlan, err := apiClient.PlanRemoveApp(ctx, appRef)
	if err != nil {
		if errors.Is(err, orchestrator.ErrNoApp) {
			connectStep.Done()
			return fmt.Errorf("there is no app %s on %s", appRef.Name, target.label)
		}
		failOrInterruptStep(ctx, connectStep)
		if target.direct && isUnauthenticatedAPIError(err) {
			return directAuthError(target.label, err)
		}
		return err
	}
	connectStep.Done()

	if err := confirmPlan(ctx, env, cmd, formatServerRemovePlan(target.label, rmPlan)); err != nil {
		return err
	}

	if target.clusterDir != nil {
		if err := syncClusterDir(ctx, r, target.clusterDir.Path); err != nil {
			return err
		}
		afterDir, err := clusterdir.Open(target.clusterDir.Path)
		if err != nil {
			return err
		}
		if !sameDeclaredControlPlane(afterDir.Cluster, target.cp) {
			return &deploy.ConcurrentChangeError{
				ClusterRef: afterDir.Cluster.Ref,
				Message:    fmt.Sprintf("cluster %s control plane changed in the remote meanwhile; run again", afterDir.Cluster.Ref),
			}
		}
	}

	checkStep := r.Step(fmt.Sprintf("Checking %s", target.label))
	plannedApp := rmPlan.App
	op, _, err := apiClient.RemoveApp(ctx, appRef, server.AppRemoveRequest{
		IdempotencyKey:          newIdempotencyKey(),
		ExpectedClusterRevision: rmPlan.ClusterRevision,
		ExpectedAppRevision:     rmPlan.AppRevision,
		PlannedApp:              &plannedApp,
		PlannedPushed:           rmPlan.Pushed,
		HasPlannedPushed:        true,
	})
	if err != nil {
		failOrInterruptStep(ctx, checkStep)
		return formatAppMutationError(target, "mooctl deploy --remove", err)
	}

	if err := streamRemoveOperation(ctx, apiClient, op.ID, appRef.Name, target.label, r, checkStep); err != nil {
		if errors.Is(err, orchestrator.ErrNoApp) {
			return fmt.Errorf("there is no app %s on %s", appRef.Name, target.label)
		}
		if target.direct && isUnauthenticatedAPIError(err) {
			return directAuthError(target.label, err)
		}
		return err
	}
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", appRef.Name, target.label)
	return nil
}

func buildAndPushAppImages(
	ctx context.Context,
	env Env,
	r *tui.Report,
	target appTarget,
	apiClient *apiclient.Client,
	spec *appfile.File,
	arches []string,
) (map[string]string, map[string]string, error) {
	if len(spec.ContainerBuilds) == 0 && len(spec.CronBuilds) == 0 {
		return nil, nil, nil
	}
	if len(arches) == 0 {
		return nil, nil, errors.New("cluster returned no node architectures for image build")
	}
	type buildJob struct {
		repo, label string
		build       appfile.Build
	}
	type builtJob struct {
		job     buildJob
		layouts map[string]string
		cleanup func()
	}
	var jobs []buildJob
	baseRepo := spec.Ref.Project + "/" + spec.Ref.Environment + "/" + spec.Ref.Name
	addJobs := func(builds map[string]appfile.Build, prefix string) {
		for _, name := range slices.Sorted(maps.Keys(builds)) {
			b := builds[name]
			if !slices.ContainsFunc(jobs, func(j buildJob) bool { return j.build == b }) {
				label := prefix + name
				jobs = append(jobs, buildJob{repo: baseRepo + "/" + label, label: label, build: b})
			}
		}
	}
	addJobs(spec.ContainerBuilds, "")
	addJobs(spec.CronBuilds, "cron/")

	builder := cliImageBuilder{env: env}
	built := make([]builtJob, 0, len(jobs))
	cleanupAll := func() {
		for _, bj := range built {
			if bj.cleanup != nil {
				bj.cleanup()
			}
		}
	}
	defer cleanupAll()

	for _, j := range jobs {
		var buildStep *tui.Step
		layouts, cleanup, err := builder.Build(ctx, deploy.BuildRequest{
			Repo:   j.repo,
			Label:  j.label,
			Build:  j.build,
			Arches: arches,
		}, deploy.BuildCallbacks{
			OnArchStart: func(arch string) io.Writer {
				buildStep = r.Step(fmt.Sprintf("Building %s for linux/%s", j.label, arch))
				return buildStep.Output()
			},
			OnArchDone: func(string) {
				if buildStep != nil {
					buildStep.Done()
					buildStep = nil
				}
			},
			OnArchFail: func(string) {
				if buildStep != nil {
					buildStep.Fail()
					buildStep = nil
				}
			},
			OnArchInterrupt: func(string) {
				if buildStep != nil {
					buildStep.Interrupt()
					buildStep = nil
				}
			},
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil, context.Cause(ctx)
			}
			return nil, nil, err
		}
		built = append(built, builtJob{job: j, layouts: layouts, cleanup: cleanup})
	}

	pushedByBuild := make(map[appfile.Build]string, len(built))
	for _, bj := range built {
		pushStep := r.Step(fmt.Sprintf("Pushing %s", bj.job.label))
		digest, err := apiClient.PushImage(ctx, bj.job.repo, bj.layouts, func(complete, total int64) {
			pushStep.Progress(complete, total)
		})
		if err != nil {
			failOrInterruptStep(ctx, pushStep)
			if ctx.Err() != nil {
				return nil, nil, context.Cause(ctx)
			}
			if target.direct && isUnauthenticatedAPIError(err) {
				return nil, nil, directAuthError(target.label, err)
			}
			return nil, nil, err
		}
		pushStep.Done()
		pushedByBuild[bj.job.build] = registry.Name + "/" + bj.job.repo + "@sha256:" + digest
	}

	var builtContainers map[string]string
	if len(spec.ContainerBuilds) > 0 {
		builtContainers = make(map[string]string, len(spec.ContainerBuilds))
		for name, b := range spec.ContainerBuilds {
			builtContainers[name] = pushedByBuild[b]
		}
	}
	var builtCron map[string]string
	if len(spec.CronBuilds) > 0 {
		builtCron = make(map[string]string, len(spec.CronBuilds))
		for name, b := range spec.CronBuilds {
			builtCron[name] = pushedByBuild[b]
		}
	}
	return builtContainers, builtCron, nil
}

func sameDeclaredControlPlane(c clusterdir.Cluster, want cluster.Node) bool {
	cpName, decl, ok := c.ControlPlane()
	if !ok {
		return false
	}
	if cpName != want.Name {
		return false
	}
	if decl.Target != "" && want.Target != "" && decl.Target != want.Target {
		return false
	}
	if decl.PrivateAddress.IsValid() && want.PrivateAddress.IsValid() && decl.PrivateAddress != want.PrivateAddress {
		return false
	}
	return true
}

func readLocalSecretsForDeploy(ctx context.Context, env Env, cmd *cli.Command, keyCache *secretstore.KeyCache, storeInfo deploy.SecretStoreInfo, refs []appfile.SecretRef) (map[string]string, map[string]string, error) {
	if ctx.Err() != nil {
		return nil, nil, context.Cause(ctx)
	}
	t, closeTerminal := openTerminal(env)
	unlocked, err := secretstore.Unlock(storeInfo.Path, keyOptions(env, cmd, t, keyCache))
	closeTerminal()
	if err != nil {
		return nil, nil, err
	}
	plain := make(map[string]string, len(refs))
	hashes := make(map[string]string, len(refs))
	for _, ref := range refs {
		sec, gerr := unlocked.Get(ref.StoreKey)
		if gerr != nil {
			if errors.Is(gerr, secretstore.ErrNotFound) {
				return nil, nil, &deploy.MissingSecretError{Store: storeInfo, Ref: ref}
			}
			return nil, nil, gerr
		}
		plain[ref.StoreKey] = sec.Value
		hashes[ref.StoreKey] = model.SecretValueHash(sec.Value)
	}
	return plain, hashes, nil
}

func syncClusterDir(ctx context.Context, r *tui.Report, dir string) error {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return err
	}
	hasRemote, err := repo.HasRemote(ctx)
	if err != nil || !hasRemote {
		return err
	}
	step := r.Step("Syncing cluster repository")
	if err := updateFromRemote(ctx, dir); err != nil {
		failOrInterruptStep(ctx, step)
		return err
	}
	step.Done()
	return nil
}

func revalidateLocalDriftAfterConfirm(
	ctx context.Context,
	env Env,
	cmd *cli.Command,
	r *tui.Report,
	keyCache *secretstore.KeyCache,
	target appTarget,
	spec *appfile.File,
	overrideTarget *deploy.SecretStoreTarget,
	plannedDomain string,
	plannedStorage clusterdir.Storage,
	hasVolumes bool,
	plannedStore deploy.SecretStoreInfo,
	plannedHashes map[string]string,
) error {
	var refreshedDir *clusterdir.Dir
	if target.clusterDir != nil {
		if err := syncClusterDir(ctx, r, target.clusterDir.Path); err != nil {
			return err
		}
		d, err := clusterdir.Open(target.clusterDir.Path)
		if err != nil {
			return err
		}
		refreshedDir = d
		if d.Cluster.Domain != plannedDomain {
			return &deploy.ConcurrentChangeError{
				ClusterRef: d.Cluster.Ref,
				Message:    fmt.Sprintf("cluster %s domain changed in the remote meanwhile; run again", d.Cluster.Ref),
			}
		}
		if !sameDeclaredControlPlane(d.Cluster, target.cp) {
			return &deploy.ConcurrentChangeError{
				ClusterRef: d.Cluster.Ref,
				Message:    fmt.Sprintf("cluster %s control plane changed in the remote meanwhile; run again", d.Cluster.Ref),
			}
		}
		if hasVolumes && !d.Cluster.Storage.Equal(plannedStorage) {
			return &deploy.ConcurrentChangeError{
				ClusterRef: d.Cluster.Ref,
				Message:    fmt.Sprintf("cluster %s storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref),
			}
		}
	}
	if len(spec.Secrets) > 0 && plannedStore.Path != "" {
		var (
			afterStore deploy.SecretStoreInfo
			err        error
		)
		if refreshedDir != nil {
			afterStore, err = deploy.ResolveSecretStore(env.dir(), refreshedDir, spec.Ref, overrideTarget)
		} else {
			afterStore, err = resolveLocalOnlySecretStore(env.dir(), spec.Ref, overrideTarget)
		}
		if err != nil {
			var nse *deploy.NoSecretStoreError
			if plannedStore.InCluster && errors.As(err, &nse) {
				return &deploy.ConcurrentChangeError{
					ClusterRef: target.label,
					Message:    fmt.Sprintf("cluster %s secrets changed in the remote meanwhile; run again", target.label),
				}
			}
			return err
		}
		if afterStore.Path != plannedStore.Path {
			if plannedStore.InCluster || afterStore.InCluster {
				return &deploy.ConcurrentChangeError{
					ClusterRef: target.label,
					Message:    "resolved secret store changed in the remote meanwhile; run again",
				}
			}
			return &deploy.ConcurrentChangeError{
				ClusterRef: target.label,
				Message:    "resolved secret store changed meanwhile; run again",
			}
		}
		_, afterHashes, err := readLocalSecretsForDeploy(ctx, env, cmd, keyCache, afterStore, spec.Secrets)
		if err != nil {
			return err
		}
		if !maps.Equal(afterHashes, plannedHashes) {
			if afterStore.InCluster {
				return &deploy.ConcurrentChangeError{
					ClusterRef: target.label,
					Message:    fmt.Sprintf("cluster %s secrets changed in the remote meanwhile; run again", target.label),
				}
			}
			return &deploy.ConcurrentChangeError{
				ClusterRef: target.label,
				Message:    "local secrets changed meanwhile; run again",
			}
		}
	}
	return nil
}

func streamDeployOperation(ctx context.Context, client *apiclient.Client, opID, appName string, r *tui.Report, checkStep *tui.Step, out *server.AppApplyResult) (bool, error) {
	var (
		currentPhase string
		orchTell     func(orchestrator.Progress)
		orchEnd      func(error)
		buildStep    *tui.Step
		buildOut     io.Writer
		opErr        error
		deployed     bool
		checkDone    bool
	)
	finishBuild := func(err error) {
		if buildStep == nil {
			return
		}
		if err == nil {
			buildStep.Done()
		} else {
			failOrInterruptStep(ctx, buildStep)
		}
		buildStep = nil
		buildOut = nil
	}
	finishCheck := func(err error) {
		if checkStep == nil || checkDone {
			return
		}
		checkDone = true
		if err == nil {
			checkStep.Done()
		} else {
			failOrInterruptStep(ctx, checkStep)
		}
	}
	ensureBuildStep := func() io.Writer {
		if buildStep == nil {
			finishCheck(nil)
			buildStep = r.Step(fmt.Sprintf("Building %s from Git", tui.Clean(appName)))
			buildOut = buildStep.Output()
		}
		return buildOut
	}
	labelForPhase := func(phase string) func(orchestrator.Step) string {
		if phase == "certificates" {
			return func(orchestrator.Step) string { return "Waiting for certificates" }
		}
		return func(step orchestrator.Step) string {
			switch step {
			case orchestrator.WaitingForCluster:
				return "Waiting for the cluster to be ready for apps"
			case orchestrator.Applying:
				return "Applying " + appName
			case orchestrator.RollingBack:
				return "Rolling back " + appName
			default:
				return "Waiting for " + appName + " to be ready"
			}
		}
	}
	endPhase := func(err error) {
		if orchEnd != nil {
			orchEnd(err)
			orchTell = nil
			orchEnd = nil
			currentPhase = ""
		}
	}

	err := client.StreamOperationEvents(ctx, opID, 0, func(ev store.OperationEvent) error {
		switch ev.Type {
		case "build_log":
			var b server.BuildLogEventPayload
			if json.Unmarshal([]byte(ev.PayloadJSON), &b) == nil && b.Line != "" {
				w := ensureBuildStep()
				_, _ = fmt.Fprintln(w, tui.Clean(b.Line))
			}
		case "progress":
			finishCheck(nil)
			finishBuild(nil)
			var p server.ProgressEventPayload
			if json.Unmarshal([]byte(ev.PayloadJSON), &p) != nil {
				return nil
			}
			if p.Phase == "certificates" {
				deployed = true
			}
			if currentPhase != p.Phase {
				endPhase(nil)
				currentPhase = p.Phase
				orchTell, orchEnd = telling(r, labelForPhase(p.Phase))
			}
			orchTell(orchestrator.Progress{
				Step:    p.Step,
				Item:    p.Item,
				State:   p.State,
				Outcome: p.Outcome,
			})
		case "stage":
			var st store.OperationStage
			if json.Unmarshal([]byte(ev.PayloadJSON), &st) == nil {
				if st.Name == "check" && st.Status == "done" {
					finishCheck(nil)
				}
				if st.Name == "build" && st.Status == "running" {
					_ = ensureBuildStep()
				}
				if st.Name == "build" && st.Status == "done" {
					finishBuild(nil)
				}
				if st.Name == "build" && st.Status == "failed" {
					finishBuild(errors.New("build failed"))
				}
				if st.Name == "deploy" && st.Status == "done" {
					endPhase(nil)
				}
				if st.Name == "save" && st.Status == "done" {
					deployed = true
				}
			}
		case "warning":
			finishCheck(nil)
			var w server.CertificateWarning
			if json.Unmarshal([]byte(ev.PayloadJSON), &w) == nil && w.Host != "" {
				r.Warn("%s has no certificate yet: %s", w.Host, w.Reason)
			}
		case "result":
			finishCheck(nil)
			deployed = true
			if out != nil {
				_ = json.Unmarshal([]byte(ev.PayloadJSON), out)
			}
		case "done":
			finishCheck(nil)
			finishBuild(nil)
			deployed = true
			endPhase(nil)
		case "error":
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &payload)
			msg := cmp.Or(payload.Error, "app deploy failed")
			opErr = errors.New(msg)
			finishCheck(opErr)
			finishBuild(opErr)
			endPhase(opErr)
		case "interrupted":
			opErr = errors.New("operation was interrupted")
			finishCheck(opErr)
			finishBuild(opErr)
			endPhase(opErr)
		}
		return nil
	})
	if err != nil {
		finishCheck(err)
		finishBuild(err)
		endPhase(err)
		return deployed, err
	}
	finishCheck(opErr)
	finishBuild(opErr)
	return deployed, opErr
}

func streamRemoveOperation(ctx context.Context, client *apiclient.Client, opID, appName, targetLabel string, r *tui.Report, checkStep *tui.Step) error {
	var (
		rmStep    *tui.Step
		on        func(orchestrator.Progress)
		opErr     error
		checkDone bool
	)
	finishCheck := func(err error) {
		if checkStep == nil || checkDone {
			return
		}
		checkDone = true
		if err == nil {
			checkStep.Done()
		} else {
			failOrInterruptStep(ctx, checkStep)
		}
	}
	ensureRemoveStep := func() {
		finishCheck(nil)
		if rmStep == nil {
			rmStep = r.Step(fmt.Sprintf("Removing %s from %s", appName, targetLabel))
			on = tellingOn(rmStep)
		}
	}
	err := client.StreamOperationEvents(ctx, opID, 0, func(ev store.OperationEvent) error {
		switch ev.Type {
		case "stage":
			var st store.OperationStage
			if json.Unmarshal([]byte(ev.PayloadJSON), &st) == nil {
				if st.Name == "check" && st.Status == "done" {
					finishCheck(nil)
				}
				if st.Name == "remove" && st.Status == "running" {
					ensureRemoveStep()
				}
			}
		case "progress":
			ensureRemoveStep()
			var p server.ProgressEventPayload
			if json.Unmarshal([]byte(ev.PayloadJSON), &p) == nil {
				on(orchestrator.Progress{
					Step:    p.Step,
					Item:    p.Item,
					State:   p.State,
					Outcome: p.Outcome,
				})
			}
		case "done":
			ensureRemoveStep()
			rmStep.Done()
		case "error":
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &payload)
			msg := cmp.Or(payload.Error, "app removal failed")
			if msg == orchestrator.ErrNoApp.Error() {
				opErr = orchestrator.ErrNoApp
			} else {
				opErr = errors.New(msg)
			}
			if !checkDone {
				finishCheck(opErr)
			} else if rmStep != nil {
				rmStep.Fail()
			}
		case "interrupted":
			opErr = errors.New("operation was interrupted")
			if !checkDone {
				finishCheck(opErr)
			} else if rmStep != nil {
				rmStep.Interrupt()
			}
		}
		return nil
	})
	if err != nil {
		if !checkDone {
			finishCheck(err)
		} else if rmStep != nil {
			failOrInterruptStep(ctx, rmStep)
		}
		return err
	}
	return opErr
}

func formatServerDeployPlan(targetLabel string, spec *appfile.File, plan server.AppPlanResponse, storeInfo deploy.SecretStoreInfo) string {
	base := formatDeployPlan(&deploy.DeployPlan{
		ClusterRef:        targetLabel,
		Spec:              spec,
		App:               plan.App,
		Updating:          plan.Action == "update",
		SecretStore:       storeInfo,
		ExistingVolumes:   plan.ExistingVolumes,
		VolumeResizeModes: plan.VolumeResizeModes,
	})
	var b strings.Builder
	b.WriteString(base)

	if len(plan.Changes) > 0 {
		if plan.AppRevision > 0 && plan.ExistingSource != "" {
			fmt.Fprintf(&b, "  Changes (vs. r%d from %s):\n", plan.AppRevision, tui.Clean(string(plan.ExistingSource)))
		} else {
			b.WriteString("  Changes:\n")
		}
		for _, ch := range plan.Changes {
			sym := "~"
			switch ch.Kind {
			case "add":
				sym = "+"
			case "remove":
				sym = "-"
			}
			fmt.Fprintf(&b, "    %s %s %s: %s\n", sym, tui.Clean(ch.Section), tui.Clean(ch.Target), tui.Clean(ch.Detail))
		}
	}

	if len(plan.LiveDrift) > 0 {
		b.WriteString("  Live drift:\n")
		for _, d := range plan.LiveDrift {
			fmt.Fprintf(&b, "    - %s\n", tui.Clean(d))
		}
	}

	var noteworthySecrets []server.SecretChange
	for _, sd := range plan.SecretChanges {
		switch sd.Action {
		case server.SecretActionChanged, server.SecretActionRetained, server.SecretActionRemoved:
			noteworthySecrets = append(noteworthySecrets, sd)
		case server.SecretActionAdded:
			if plan.Action == "update" {
				noteworthySecrets = append(noteworthySecrets, sd)
			}
		}
	}
	if len(noteworthySecrets) > 0 {
		b.WriteString("  Secret changes:\n")
		for _, sd := range noteworthySecrets {
			switch sd.Action {
			case server.SecretActionAdded:
				fmt.Fprintf(&b, "    + %s: added\n", tui.Clean(sd.Key))
			case server.SecretActionChanged:
				fmt.Fprintf(&b, "    ~ %s: value differs from cluster (will overwrite)\n", tui.Clean(sd.Key))
			case server.SecretActionRetained:
				fmt.Fprintf(&b, "    = %s: retained on server\n", tui.Clean(sd.Key))
			case server.SecretActionRemoved:
				fmt.Fprintf(&b, "    - %s: removed\n", tui.Clean(sd.Key))
			}
		}
	}

	return b.String()
}

func formatServerRemovePlan(targetLabel string, plan server.AppRemovePlanResponse) string {
	return formatRemoveAppPlan(&deploy.RemovePlan{
		ClusterRef: targetLabel,
		App:        plan.App,
		Pushed:     plan.Pushed,
	})
}

func formatAppMutationError(target appTarget, cmdName string, err error) error {
	if target.direct && isUnauthenticatedAPIError(err) {
		return directAuthError(target.label, err)
	}
	var se *apiclient.StatusError
	if errors.As(err, &se) {
		msg := tui.Clean(se.Message)
		switch se.Code {
		case "app_revision_mismatch":
			return fmt.Errorf("app changed since the plan was computed; re-run %s to review the updated plan (%s)", cmdName, msg)
		case "cluster_revision_mismatch":
			return fmt.Errorf("cluster configuration changed since the plan was computed; re-run %s to review the updated plan (%s)", cmdName, msg)
		case "lock_held":
			return errors.New("another operation is currently running on this cluster; try again when it finishes")
		}
	}
	return err
}

func failOrInterruptStep(ctx context.Context, step *tui.Step) {
	if step == nil {
		return
	}
	if ctx.Err() != nil {
		step.Interrupt()
	} else {
		step.Fail()
	}
}

func newIdempotencyKey() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
