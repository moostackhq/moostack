package deploy

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
)

type builtImages struct {
	containers map[string]string
	cron       map[string]string
}

type deployExec struct {
	appDir          string
	clusterDir      string
	clusterRef      string
	spec            *appfile.File
	cp              clusterdir.Node
	cpClient        Host
	orch            Orchestrator
	plannedDomain   string
	plannedStorage  clusterdir.Storage
	plannedApp      model.App
	hasVolumes      bool
	updating        bool
	existingVolumes []model.VolumeSpec
	plannedArches   []string
	secretStore     SecretStoreInfo
	placeholders    builtImages
	secretsOverride *SecretStoreTarget
}

func (dep *Deployer) Plan(ctx context.Context, req PlanRequest, tell func(Event)) (*DeployPlan, error) {
	if req.SecretsOverride != nil {
		if err := ValidateDeploySecretTarget(*req.SecretsOverride); err != nil {
			return nil, err
		}
	}
	appDir := req.AppDir
	if appDir == "" {
		appDir = "."
	}
	spec, err := appfile.Read(appDir, req.Environment)
	if err != nil {
		return nil, err
	}
	placeholders := placeholderImages(spec)
	checkApp, err := spec.AppForCheck(placeholders.containers, placeholders.cron)
	if err != nil {
		return nil, appfile.FormatError(err)
	}
	checkOrch, err := dep.deps.Orchestrator(nil, OrchestratorSpec{})
	if err != nil {
		return nil, err
	}
	if err := checkOrch.Check(checkApp); err != nil {
		return nil, appfile.FormatError(err)
	}
	if (len(spec.ContainerBuilds) > 0 || len(spec.CronBuilds) > 0) && dep.deps.Builder == nil {
		return nil, errors.New("deploy: ImageBuilder is required for apps with build steps")
	}

	clusterDirPath := req.ClusterDir
	if clusterDirPath == "" && req.ResolveClusterDir != nil {
		clusterDirPath, err = req.ResolveClusterDir()
		if err != nil {
			return nil, err
		}
	}
	d, err := clusterdir.Open(clusterDirPath)
	if err != nil {
		return nil, err
	}
	if err := dep.syncCluster(ctx, d.Path); err != nil {
		return nil, err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		return nil, err
	}

	plannedDomain := d.Cluster.Domain
	plannedStorage := d.Cluster.Storage.Clone()
	plannedDefaultStorage := plannedStorage.EffectiveDefault()
	storageSpecs := checkOrch.Capabilities().StorageProviders
	defaultVolSize := DefaultVolumeSizeFunc(plannedStorage, storageSpecs)
	planned, err := spec.Resolve(appfile.ResolveInput{
		Domain:            plannedDomain,
		DefaultStorage:    plannedDefaultStorage,
		DefaultVolumeSize: defaultVolSize,
		ContainerImages:   placeholders.containers,
		CronImages:        placeholders.cron,
	})
	if err != nil {
		return nil, appfile.FormatError(err)
	}
	if err := checkDeclaredVolumeBackends(d.Cluster.Storage, storageSpecs, planned.VolumeSpecs); err != nil {
		return nil, err
	}

	var resolvedSecret SecretStoreInfo
	if len(spec.Secrets) > 0 {
		if dep.deps.Secrets == nil {
			return nil, fmt.Errorf("deploy: SecretStore is required to deploy app %s with secrets", spec.Ref)
		}
		if err := dep.deps.Secrets.ValidateKeyOptions(); err != nil {
			return nil, err
		}
		resolvedSecret, err = ResolveSecretStore(appDir, d, spec.Ref, req.SecretsOverride)
		if err != nil {
			return nil, err
		}
	}

	cp, ok, err := d.ControlPlane()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &NoNodesError{ClusterRef: d.Cluster.Ref, ForDeploy: true}
	}

	emit(tell, Event{
		Kind:    EventSay,
		Message: fmt.Sprintf("Deploying %s to %s", spec.Ref.Name, d.Cluster.Ref),
	})
	emit(tell, Event{
		Kind:  EventStepStart,
		Step:  StepConnect,
		Label: "Connecting to " + d.Cluster.Ref,
	})

	cpClient, err := dep.deps.Hosts.Dial(ctx, cp.Target, cp.HostKey)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("%s: %w", cp.Name, err)
	}
	keepConn := false
	defer func() {
		if !keepConn {
			_ = cpClient.Close()
		}
	}()

	orch, err := dep.deps.Orchestrator(cpClient, orchestratorSpecFor(d.Cluster))
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	if err := orch.CheckOnCluster(ctx, planned); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, appfile.FormatError(err)
	}
	existing, err := orch.App(ctx, spec.Ref)
	var updating bool
	var existingVolumes []model.VolumeSpec
	if err != nil {
		if ctx.Err() != nil {
			cause := context.Cause(ctx)
			emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: cause})
			return nil, cause
		}
		if !errors.Is(err, orchestrator.ErrNoApp) {
			wrapped := wrapLookupError(spec.Ref.Name, err)
			emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: wrapped})
			return nil, wrapped
		}
	} else {
		updating = true
		existingVolumes = existing.VolumeSpecs
	}
	var plannedArches []string
	if len(spec.ContainerBuilds) > 0 || len(spec.CronBuilds) > 0 {
		plannedArches, err = architectures(ctx, d, orch)
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, err
		}
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepConnect})

	resizeModes := volumeResizeModesForApp(d.Cluster.Storage, orch.Capabilities().StorageProviders, planned)

	var overrideCopy *SecretStoreTarget
	if req.SecretsOverride != nil {
		c := *req.SecretsOverride
		overrideCopy = &c
	}

	keepConn = true
	return &DeployPlan{
		ClusterRef:        d.Cluster.Ref,
		Spec:              spec,
		App:               planned,
		Updating:          updating,
		SecretStore:       resolvedSecret,
		ExistingVolumes:   slices.Clone(existingVolumes),
		VolumeResizeModes: resizeModes,
		exec: &deployExec{
			appDir:          appDir,
			clusterDir:      d.Path,
			clusterRef:      d.Cluster.Ref,
			spec:            spec,
			cp:              cp,
			cpClient:        cpClient,
			orch:            orch,
			plannedDomain:   plannedDomain,
			plannedStorage:  plannedStorage,
			plannedApp:      planned,
			hasVolumes:      len(planned.VolumeSpecs) > 0,
			updating:        updating,
			existingVolumes: slices.Clone(existingVolumes),
			plannedArches:   slices.Clone(plannedArches),
			secretStore:     resolvedSecret,
			placeholders:    placeholders,
			secretsOverride: overrideCopy,
		},
	}, nil
}

func (dep *Deployer) syncCluster(ctx context.Context, dir string) error {
	if dep.deps.Sync == nil {
		return nil
	}
	return dep.deps.Sync.Sync(ctx, dir)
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
