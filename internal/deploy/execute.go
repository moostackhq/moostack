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

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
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

	emit(tell, Event{
		Kind:  EventStepStart,
		Step:  StepCheck,
		Label: "Checking " + exec.clusterRef,
	})

	ctx, release, err := holdLock(ctx, exec.cpClient)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}
	defer release()

	if err := dep.syncCluster(ctx, exec.clusterDir); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}
	d, err := clusterdir.Open(exec.clusterDir)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}
	if err := sameControlPlane(d, exec.cp); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}
	if d.Cluster.Domain != exec.plannedDomain {
		err := &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    fmt.Sprintf("%s's domain changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}
	if exec.hasVolumes && !d.Cluster.Storage.Equal(exec.plannedStorage) {
		err := &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    fmt.Sprintf("%s's storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}
	if len(spec.Secrets) > 0 {
		afterSecret, err := ResolveSecretStore(exec.appDir, d, spec.Ref, exec.secretsOverride)
		if err != nil {
			if exec.secretStore.InCluster && errors.Is(err, ErrNoSecretStore) {
				cc := &ConcurrentChangeError{
					ClusterRef: d.Cluster.Ref,
					Message:    fmt.Sprintf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref),
				}
				emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: cc})
				return DeployOutcome{}, cc
			}
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			return DeployOutcome{}, err
		}
		if afterSecret.Path != exec.secretStore.Path || afterSecret.InCluster != exec.secretStore.InCluster {
			var msg string
			if !exec.secretStore.InCluster && !afterSecret.InCluster {
				msg = fmt.Sprintf("%s's resolved secret store changed meanwhile; run again", d.Cluster.Ref)
			} else {
				msg = fmt.Sprintf("%s's resolved secret store changed in the remote meanwhile; run again", d.Cluster.Ref)
			}
			err := &ConcurrentChangeError{ClusterRef: d.Cluster.Ref, Message: msg}
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			return DeployOutcome{}, err
		}
		if exec.secretStore.InCluster {
			secretsAfter, err := os.ReadFile(exec.secretStore.Path)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
				return DeployOutcome{}, err
			}
			if !bytes.Equal(secretsBefore, secretsAfter) {
				err := &ConcurrentChangeError{
					ClusterRef: d.Cluster.Ref,
					Message:    fmt.Sprintf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref),
				}
				emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
				return DeployOutcome{}, err
			}
		}
	}

	appsNow, err := exec.orch.Apps(ctx)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		if ctx.Err() != nil {
			return DeployOutcome{}, context.Cause(ctx)
		}
		return DeployOutcome{}, fmt.Errorf("looking for %s: %w", spec.Ref.Name, err)
	}
	updatingNow, existingVolumesNow := existingAppState(appsNow, spec.Ref)
	if updatingNow != exec.updating || !slices.Equal(existingVolumesNow, exec.existingVolumes) {
		err := &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    fmt.Sprintf("app %s on %s changed meanwhile; run again", spec.Ref, d.Cluster.Ref),
		}
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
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
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			return DeployOutcome{}, appfile.FormatError(err)
		}
	}
	if err := checkDeclaredVolumeBackends(d.Cluster.Storage, storageSpecs, checked.VolumeSpecs); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, err
	}
	if err := exec.orch.CheckOnCluster(ctx, checked); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return DeployOutcome{}, appfile.FormatError(err)
	}

	var regSession RegistrySession
	var arches []string
	if len(spec.ContainerBuilds) > 0 || len(spec.CronBuilds) > 0 {
		regSession, err = dep.deps.Registry.Open(ctx, exec.cpClient, exec.cp)
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			if ctx.Err() != nil {
				return DeployOutcome{}, context.Cause(ctx)
			}
			return DeployOutcome{}, err
		}
		if regSession == nil {
			err := errors.New("deploy: Registry.Open returned nil session")
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			return DeployOutcome{}, err
		}
		arches, err = architectures(ctx, d, exec.orch)
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			if ctx.Err() != nil {
				return DeployOutcome{}, context.Cause(ctx)
			}
			return DeployOutcome{}, err
		}
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepCheck})

	images, err := dep.buildAll(ctx, spec, arches, regSession, tell)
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

	err = exec.orch.Deploy(ctx, run, forwardOrchProgress(tell, StepDeploy, spec.Ref.Name))
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepDeploy, Subject: spec.Ref.Name, Err: err})
		return DeployOutcome{}, appfile.FormatError(err)
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepDeploy, Subject: spec.Ref.Name})

	if err := keepRunning(ctx, regSession, images); err != nil {
		return DeployOutcome{}, err
	}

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

func (dep *Deployer) buildAll(ctx context.Context, spec *appfile.File, arches []string, regSession RegistrySession, tell func(Event)) (builtImages, error) {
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
	if dep.deps.Builder == nil {
		return builtImages{}, errors.New("deploy: ImageBuilder is required for apps with build steps")
	}
	built := make(map[appfile.Build]string, len(jobs))
	for _, j := range jobs {
		ref, err := dep.buildAndPushOne(ctx, j.repo, j.label, j.build, arches, regSession, tell)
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

func (dep *Deployer) buildAndPushOne(ctx context.Context, repo, label string, build appfile.Build, arches []string, regSession RegistrySession, tell func(Event)) (string, error) {
	cb := BuildCallbacks{
		OnArchStart: func(arch string) io.Writer {
			emit(tell, Event{
				Kind:    EventStepStart,
				Step:    StepBuild,
				Label:   "Building " + label + " for linux/" + arch,
				Subject: label,
			})
			return eventWriter{tell: tell, step: StepBuild}
		},
		OnArchDone: func(string) {
			emit(tell, Event{Kind: EventStepDone, Step: StepBuild, Subject: label})
		},
		OnArchFail: func(string) {
			emit(tell, Event{Kind: EventStepFail, Step: StepBuild, Subject: label})
		},
		OnArchInterrupt: func(string) {
			emit(tell, Event{Kind: EventStepInterrupt, Step: StepBuild, Subject: label})
		},
	}
	layouts, cleanup, err := dep.deps.Builder.Build(ctx, BuildRequest{
		Repo:   repo,
		Label:  label,
		Build:  build,
		Arches: arches,
	}, cb)
	if cleanup != nil {
		defer cleanup()
	}
	if err != nil {
		return "", err
	}

	emit(tell, Event{
		Kind:    EventStepStart,
		Step:    StepPush,
		Label:   "Pushing " + label,
		Subject: label,
	})
	digest, err := regSession.Push(ctx, repo, layouts, func(complete, total int64) {
		emit(tell, Event{
			Kind:     EventStepProgress,
			Step:     StepPush,
			Subject:  label,
			Complete: complete,
			Total:    total,
		})
	})
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepPush, Subject: label, Err: err})
		if ctx.Err() != nil {
			return "", context.Cause(ctx)
		}
		return "", err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepPush, Subject: label})
	return registry.Image(repo, digest), nil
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

func holdLock(ctx context.Context, cp Host) (_ context.Context, release func(), err error) {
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
		cancel(orchestrator.ErrLockLost)
	default:
		go func() {
			select {
			case <-lock.Done():
				cancel(orchestrator.ErrLockLost)
			case <-held.Done():
			}
		}()
	}
	return held, func() {
		cancel(context.Canceled)
		_ = lock.Close()
	}, nil
}

func sameControlPlane(d *clusterdir.Dir, want clusterdir.Node) error {
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	same := !ok && want.Name == "" ||
		ok && cp.Name == want.Name && cp.Target == want.Target && cp.PrivateAddress == want.PrivateAddress && bytes.Equal(cp.HostKey.Marshal(), want.HostKey.Marshal())
	if !same {
		return &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    "the cluster's control plane changed in the remote meanwhile; run again",
		}
	}
	return nil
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
