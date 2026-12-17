package deploy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/oplock"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
)

func (dep *Deployer) Execute(ctx context.Context, plan *DeployPlan, tell func(Event)) (DeployOutcome, error) {
	if plan == nil || plan.exec == nil || plan.exec.spec == nil {
		return DeployOutcome{}, ErrInvalidPlan
	}
	if err := plan.startExecute(); err != nil {
		return DeployOutcome{}, err
	}
	if ctx.Err() != nil {
		return DeployOutcome{}, context.Cause(ctx)
	}

	exec := plan.exec
	spec := exec.spec
	hasBuilds := len(spec.ContainerBuilds) > 0 || len(spec.CronBuilds) > 0

	var secretsBefore []byte
	var secrets map[string]string
	if len(spec.Secrets) > 0 {
		if dep.deps.Secrets == nil {
			return DeployOutcome{}, fmt.Errorf("deploy: SecretStore is required to deploy app %s with secrets", spec.Ref)
		}
		if err := verifySecretStoreSafeBeforeUnlock(exec.clusterDir, exec.secretStore); err != nil {
			return DeployOutcome{}, err
		}
		if exec.secretStore.InCluster {
			var err error
			secretsBefore, err = os.ReadFile(exec.secretStore.Path)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return DeployOutcome{}, err
			}
		}
		var err error
		secrets, err = dep.readSecrets(exec.secretStore, spec.Secrets)
		if err != nil {
			return DeployOutcome{}, err
		}
	}

	var staged []stagedBuild
	var cleanupBuilds func()
	if hasBuilds {
		emit(tell, Event{
			Kind:  EventStepStart,
			Step:  StepCheck,
			Label: "Checking " + exec.clusterRef,
		})
		if _, _, err := dep.verifyClusterState(ctx, exec, spec, secrets, secretsBefore, true); err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			return DeployOutcome{}, err
		}
		emit(tell, Event{Kind: EventStepDone, Step: StepCheck})

		var err error
		staged, cleanupBuilds, err = dep.buildLocalAll(ctx, spec, exec.plannedArches, tell)
		if cleanupBuilds != nil {
			defer cleanupBuilds()
		}
		if err != nil {
			return DeployOutcome{}, err
		}
	}

	emit(tell, Event{
		Kind:  EventStepStart,
		Step:  StepCheck,
		Label: "Checking " + exec.clusterRef,
	})

	lease, err := oplock.Acquire(ctx, exec.cpClient)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}
	defer lease.Release()
	lockedCtx := lease.Context()

	d, storageSpecs, err := dep.verifyClusterState(lockedCtx, exec, spec, secrets, secretsBefore, hasBuilds)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}

	var regSession RegistrySession
	if hasBuilds {
		regSession, err = dep.deps.Registry.Open(lockedCtx, exec.cpClient, exec.cp)
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			if lockedCtx.Err() != nil {
				return DeployOutcome{}, context.Cause(lockedCtx)
			}
			return DeployOutcome{}, err
		}
		if regSession == nil {
			err := errors.New("deploy: Registry.Open returned nil session")
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			return DeployOutcome{}, err
		}
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepCheck})

	images, err := dep.pushAll(lockedCtx, spec, staged, regSession, tell)
	if cleanupBuilds != nil {
		cleanupBuilds()
	}
	if err != nil {
		return DeployOutcome{}, err
	}

	run, err := spec.Resolve(appfile.ResolveInput{
		Domain:            d.Cluster.Domain,
		DefaultStorage:    d.Cluster.Storage.EffectiveDefault(),
		DefaultVolumeSize: DefaultVolumeSizeFunc(d.Cluster.Storage, storageSpecs),
		ContainerImages:   images.containers,
		CronImages:        images.cron,
		Secrets:           secrets,
	})
	if err != nil {
		return DeployOutcome{}, appfile.FormatError(err)
	}

	err = exec.orch.Deploy(lockedCtx, run, forwardOrchProgress(tell, StepDeploy, spec.Ref.Name))
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepDeploy, Subject: spec.Ref.Name, Err: err})
		return DeployOutcome{}, appfile.FormatError(err)
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepDeploy, Subject: spec.Ref.Name})

	if err := keepRunning(lockedCtx, regSession, images); err != nil {
		return DeployOutcome{}, err
	}

	lease.Release()

	outcome := DeployOutcome{
		ClusterRef: d.Cluster.Ref,
		App:        run.Ref(),
		Deployed:   true,
		Images:     collectBuiltImages(run, images),
	}

	hosts := run.Hosts()
	if len(hosts) == 0 {
		return outcome, nil
	}

	err = exec.orch.Certificate(ctx, run.Ref(), hosts, forwardOrchProgress(tell, StepCertificates, spec.Ref.Name))
	if err != nil && ctx.Err() != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCertificates, Subject: spec.Ref.Name, Err: err})
		return outcome, context.Cause(ctx)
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
			outcome.CertificateWarnings = append(outcome.CertificateWarnings, CertificateWarning{
				Host:   host,
				Reason: reason,
			})
			emit(tell, Event{
				Kind:    EventWarn,
				Step:    StepCertificates,
				Host:    host,
				Reason:  reason,
				Message: fmt.Sprintf("%s has no certificate yet: %s", host, reason),
			})
		}
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepCertificates, Subject: spec.Ref.Name})
	outcome.Hosts = hosts
	return outcome, nil
}

func (dep *Deployer) verifyClusterState(
	ctx context.Context,
	exec *deployExec,
	spec *appfile.File,
	secrets map[string]string,
	secretsBefore []byte,
	checkArches bool,
) (*clusterdir.Dir, []model.StorageProviderSpec, error) {
	if err := dep.syncCluster(ctx, exec.clusterDir); err != nil {
		if ctx.Err() != nil {
			return nil, nil, context.Cause(ctx)
		}
		return nil, nil, err
	}
	d, err := clusterdir.Open(exec.clusterDir)
	if err != nil {
		return nil, nil, err
	}
	if err := sameControlPlane(d, exec.cp); err != nil {
		return nil, nil, err
	}
	if d.Cluster.Domain != exec.plannedDomain {
		return nil, nil, &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    fmt.Sprintf("%s's domain changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
	}
	if exec.hasVolumes && !d.Cluster.Storage.Equal(exec.plannedStorage) {
		return nil, nil, &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    fmt.Sprintf("%s's storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
	}
	if len(spec.Secrets) > 0 {
		afterSecret, err := ResolveSecretStore(exec.appDir, d, spec.Ref, exec.secretsOverride)
		if err != nil {
			if exec.secretStore.InCluster && errors.Is(err, ErrNoSecretStore) {
				return nil, nil, &ConcurrentChangeError{
					ClusterRef: d.Cluster.Ref,
					Message:    fmt.Sprintf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref),
				}
			}
			return nil, nil, err
		}
		if afterSecret.Path != exec.secretStore.Path || afterSecret.InCluster != exec.secretStore.InCluster {
			var msg string
			if !exec.secretStore.InCluster && !afterSecret.InCluster {
				msg = fmt.Sprintf("%s's resolved secret store changed meanwhile; run again", d.Cluster.Ref)
			} else {
				msg = fmt.Sprintf("%s's resolved secret store changed in the remote meanwhile; run again", d.Cluster.Ref)
			}
			return nil, nil, &ConcurrentChangeError{ClusterRef: d.Cluster.Ref, Message: msg}
		}
		if exec.secretStore.InCluster {
			secretsAfter, err := os.ReadFile(exec.secretStore.Path)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, nil, err
			}
			if !bytes.Equal(secretsBefore, secretsAfter) {
				return nil, nil, &ConcurrentChangeError{
					ClusterRef: d.Cluster.Ref,
					Message:    fmt.Sprintf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref),
				}
			}
		}
	}

	existingNow, err := exec.orch.App(ctx, spec.Ref)
	var updatingNow bool
	var existingVolumesNow []model.VolumeSpec
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, context.Cause(ctx)
		}
		if !errors.Is(err, orchestrator.ErrNoApp) {
			return nil, nil, wrapLookupError(spec.Ref.Name, err)
		}
	} else {
		updatingNow = true
		existingVolumesNow = existingNow.VolumeSpecs
	}
	if updatingNow != exec.updating || !slices.Equal(existingVolumesNow, exec.existingVolumes) {
		return nil, nil, &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    fmt.Sprintf("app %s on %s changed meanwhile; run again", spec.Ref, d.Cluster.Ref),
		}
	}

	checked := exec.plannedApp
	storageSpecs := exec.orch.Capabilities().StorageProviders
	if len(spec.Secrets) > 0 {
		checked, err = spec.Resolve(appfile.ResolveInput{
			Domain:            d.Cluster.Domain,
			DefaultStorage:    d.Cluster.Storage.EffectiveDefault(),
			DefaultVolumeSize: DefaultVolumeSizeFunc(d.Cluster.Storage, storageSpecs),
			ContainerImages:   exec.placeholders.containers,
			CronImages:        exec.placeholders.cron,
			Secrets:           secrets,
		})
		if err != nil {
			return nil, nil, appfile.FormatError(err)
		}
	}
	if err := checkDeclaredVolumeBackends(d.Cluster.Storage, storageSpecs, checked.VolumeSpecs); err != nil {
		return nil, nil, err
	}
	if err := exec.orch.CheckOnCluster(ctx, checked); err != nil {
		return nil, nil, appfile.FormatError(err)
	}

	if checkArches {
		archesNow, err := architectures(ctx, d, exec.orch)
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil, context.Cause(ctx)
			}
			return nil, nil, err
		}
		if !slices.Equal(archesNow, exec.plannedArches) {
			return nil, nil, &ConcurrentChangeError{
				ClusterRef: d.Cluster.Ref,
				Message:    fmt.Sprintf("nodes' architectures on %s changed meanwhile; run again", d.Cluster.Ref),
			}
		}
	}

	return d, storageSpecs, nil
}

func (dep *Deployer) readSecrets(resolved SecretStoreInfo, refs []appfile.SecretRef) (map[string]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	store, err := dep.deps.Secrets.Unlock(resolved.Path)
	if err != nil {
		return nil, err
	}
	values := make(map[string]string, len(refs))
	for _, ref := range refs {
		val, found, err := store.Get(ref.StoreKey)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, &MissingSecretError{Store: resolved, Ref: ref}
		}
		values[ref.StoreKey] = val
	}
	return values, nil
}

type stagedBuild struct {
	repo    string
	label   string
	build   appfile.Build
	layouts map[string]string
}

func (dep *Deployer) buildLocalAll(ctx context.Context, spec *appfile.File, arches []string, tell func(Event)) ([]stagedBuild, func(), error) {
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
		return nil, nil, nil
	}
	if dep.deps.Builder == nil {
		return nil, nil, errors.New("deploy: ImageBuilder is required for apps with build steps")
	}

	var cleanups []func()
	var cleanOnce sync.Once
	cleanupAll := func() {
		cleanOnce.Do(func() {
			for _, fn := range cleanups {
				if fn != nil {
					fn()
				}
			}
		})
	}

	staged := make([]stagedBuild, 0, len(jobs))
	for _, j := range jobs {
		cb := BuildCallbacks{
			OnArchStart: func(arch string) io.Writer {
				emit(tell, Event{
					Kind:    EventStepStart,
					Step:    StepBuild,
					Label:   "Building " + j.label + " for linux/" + arch,
					Subject: j.label,
				})
				return eventWriter{tell: tell, step: StepBuild}
			},
			OnArchDone: func(string) {
				emit(tell, Event{Kind: EventStepDone, Step: StepBuild, Subject: j.label})
			},
			OnArchFail: func(string) {
				emit(tell, Event{Kind: EventStepFail, Step: StepBuild, Subject: j.label})
			},
			OnArchInterrupt: func(string) {
				emit(tell, Event{Kind: EventStepInterrupt, Step: StepBuild, Subject: j.label})
			},
		}
		layouts, cleanup, err := dep.deps.Builder.Build(ctx, BuildRequest{
			Repo:   j.repo,
			Label:  j.label,
			Build:  j.build,
			Arches: arches,
		}, cb)
		if cleanup != nil {
			cleanups = append(cleanups, cleanup)
		}
		if err != nil {
			cleanupAll()
			return nil, nil, err
		}
		staged = append(staged, stagedBuild{
			repo:    j.repo,
			label:   j.label,
			build:   j.build,
			layouts: layouts,
		})
	}
	return staged, cleanupAll, nil
}

func (dep *Deployer) pushAll(ctx context.Context, spec *appfile.File, staged []stagedBuild, regSession RegistrySession, tell func(Event)) (builtImages, error) {
	if len(staged) == 0 {
		return builtImages{}, nil
	}
	built := make(map[appfile.Build]string, len(staged))
	for _, sb := range staged {
		emit(tell, Event{
			Kind:    EventStepStart,
			Step:    StepPush,
			Label:   "Pushing " + sb.label,
			Subject: sb.label,
		})
		digest, err := regSession.Push(ctx, sb.repo, sb.layouts, func(complete, total int64) {
			emit(tell, Event{
				Kind:     EventStepProgress,
				Step:     StepPush,
				Subject:  sb.label,
				Complete: complete,
				Total:    total,
			})
		})
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepPush, Subject: sb.label, Err: err})
			if ctx.Err() != nil {
				return builtImages{}, context.Cause(ctx)
			}
			return builtImages{}, err
		}
		emit(tell, Event{Kind: EventStepDone, Step: StepPush, Subject: sb.label})
		built[sb.build] = registry.Image(sb.repo, digest)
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

func architectures(ctx context.Context, d *clusterdir.Dir, orch Orchestrator) ([]string, error) {
	onCluster, err := orch.Nodes(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("listing the nodes' architectures: %w", err)
	}
	var arches []string
	for _, n := range onCluster {
		if n.Architecture != "" {
			if !isSafeArch(n.Architecture) {
				return nil, fmt.Errorf("node %s reported invalid architecture %q", sanitizeDisplay(n.Name), sanitizeDisplay(n.Architecture))
			}
			arches = append(arches, n.Architecture)
		}
	}
	nodes, err := d.Nodes()
	if err != nil {
		return nil, err
	}
	for _, n := range nodes {
		if n.Architecture != "" {
			if !isSafeArch(n.Architecture) {
				return nil, fmt.Errorf("node %s has invalid architecture %q", sanitizeDisplay(n.Name), sanitizeDisplay(n.Architecture))
			}
			arches = append(arches, n.Architecture)
		}
	}
	slices.Sort(arches)
	arches = slices.Compact(arches)
	if len(arches) == 0 {
		return nil, fmt.Errorf("cluster %s has no nodes with a known architecture", sanitizeDisplay(d.Cluster.Ref))
	}
	return arches, nil
}

func keepRunning(ctx context.Context, regSession RegistrySession, images builtImages) error {
	var marked []string
	mark := func(byName map[string]string) error {
		for _, name := range slices.Sorted(maps.Keys(byName)) {
			ref := byName[name]
			repo, digest, ok := strings.Cut(strings.TrimPrefix(ref, registry.Name+"/"), "@sha256:")
			if !ok || slices.Contains(marked, ref) {
				continue
			}
			if err := regSession.TagLive(ctx, repo, digest); err != nil {
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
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

func collectBuiltImages(run model.App, images builtImages) []string {
	var out []string
	add := func(ref string) {
		if ref != "" && !slices.Contains(out, ref) {
			out = append(out, ref)
		}
	}
	for _, c := range run.Containers {
		add(images.containers[c.Name])
	}
	for _, cr := range run.Cron {
		add(images.cron[cr.Name])
	}
	return out
}

func sameControlPlane(d *clusterdir.Dir, want clusterdir.Node) error {
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	same := !ok && want.Name == "" ||
		ok && cp.Name == want.Name && cp.Target == want.Target && cp.PrivateAddress == want.PrivateAddress && cp.Architecture == want.Architecture && sameHostKey(cp.HostKey, want.HostKey)
	if !same {
		return &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    "the cluster's control plane changed in the remote meanwhile; run again",
		}
	}
	return nil
}

func sameHostKey(a, b ssh.PublicKey) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return bytes.Equal(a.Marshal(), b.Marshal())
}

func forwardOrchProgress(tell func(Event), step StepKind, subject string) func(orchestrator.Progress) {
	return func(p orchestrator.Progress) {
		emit(tell, Event{
			Kind:     EventOrchProgress,
			Step:     step,
			Subject:  subject,
			OrchStep: p.Step,
			Item:     p.Item,
			State:    p.State,
			Outcome:  p.Outcome,
		})
	}
}

type eventWriter struct {
	tell func(Event)
	step StepKind
}

func (w eventWriter) Write(p []byte) (int, error) {
	if len(p) > 0 && w.tell != nil {
		w.tell(Event{
			Kind:   EventStepOutput,
			Step:   w.step,
			Output: bytes.Clone(p),
		})
	}
	return len(p), nil
}
