package deploy

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/oplock"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
)

type removeExec struct {
	clusterDir string
	clusterRef string
	plannedApp model.AppState
	pushed     []registry.Pushed
	cp         clusterdir.Node
	cpClient   Host
	orch       Orchestrator
	regSession RegistrySession
}

func cloneAppState(a model.AppState) model.AppState {
	out := a
	out.Containers = slices.Clone(a.Containers)
	out.Cron = slices.Clone(a.Cron)
	out.Volumes = slices.Clone(a.Volumes)
	out.VolumeSpecs = slices.Clone(a.VolumeSpecs)
	out.Images = slices.Clone(a.Images)
	out.Hosts = slices.Clone(a.Hosts)
	return out
}

func (dep *Deployer) PlanRemove(ctx context.Context, req RemoveRequest, tell func(Event)) (*RemovePlan, error) {
	appDir := req.AppDir
	if appDir == "" {
		appDir = "."
	}
	ref, err := appfile.ReadRef(appDir, req.Environment)
	if err != nil {
		return nil, err
	}
	name := ref.Name
	app := model.AppRef{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}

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
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &NoNodesError{ClusterRef: d.Cluster.Ref}
	}

	emit(tell, Event{
		Kind:  EventStepStart,
		Step:  StepConnect,
		Label: "Connecting to " + d.Cluster.Ref,
	})
	if err := dep.syncCluster(ctx, d.Path); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	cp, ok, err = d.ControlPlane()
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	if !ok {
		err := &NoNodesError{ClusterRef: d.Cluster.Ref}
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}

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
	foundApp, err := orch.App(ctx, app)
	if err != nil {
		if ctx.Err() != nil {
			cause := context.Cause(ctx)
			emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: cause})
			return nil, cause
		}
		if errors.Is(err, orchestrator.ErrNoApp) {
			emit(tell, Event{Kind: EventStepDone, Step: StepConnect})
			return nil, &AppNotFoundError{ClusterRef: d.Cluster.Ref, AppName: name}
		}
		wrapped := wrapLookupError(name, err)
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: wrapped})
		return nil, wrapped
	}
	plannedApp := cloneAppState(foundApp)

	regSession, err := dep.deps.Registry.Open(ctx, cpClient, cp)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	if regSession == nil {
		err := errors.New("deploy: Registry.Open returned nil session")
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	pushed, err := regSession.PushedUnder(ctx, repository(app.Project, app.Environment, app.Name))
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepConnect})

	keepConn = true
	return &RemovePlan{
		ClusterRef: d.Cluster.Ref,
		App:        cloneAppState(plannedApp),
		Pushed:     slices.Clone(pushed),
		exec: &removeExec{
			clusterDir: d.Path,
			clusterRef: d.Cluster.Ref,
			plannedApp: plannedApp,
			pushed:     slices.Clone(pushed),
			cp:         cp,
			cpClient:   cpClient,
			orch:       orch,
			regSession: regSession,
		},
	}, nil
}

func (dep *Deployer) Remove(ctx context.Context, plan *RemovePlan, tell func(Event)) (RemoveOutcome, error) {
	if plan == nil || plan.exec == nil {
		return RemoveOutcome{}, ErrInvalidPlan
	}
	if err := plan.startExecute(); err != nil {
		return RemoveOutcome{}, err
	}
	if ctx.Err() != nil {
		return RemoveOutcome{}, context.Cause(ctx)
	}

	exec := plan.exec
	app := exec.plannedApp.Ref()
	name := app.Name

	emit(tell, Event{
		Kind:  EventStepStart,
		Step:  StepCheck,
		Label: "Checking " + exec.clusterRef,
	})
	lease, err := oplock.Acquire(ctx, exec.cpClient)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return RemoveOutcome{}, err
	}
	defer lease.Release()
	ctx = lease.Context()

	if err := dep.syncCluster(ctx, exec.clusterDir); err != nil {
		if ctx.Err() != nil {
			cause := context.Cause(ctx)
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: cause})
			return RemoveOutcome{}, cause
		}
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return RemoveOutcome{}, err
	}
	d, err := clusterdir.Open(exec.clusterDir)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return RemoveOutcome{}, err
	}
	if err := sameControlPlane(d, exec.cp); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return RemoveOutcome{}, err
	}
	nowApp, err := exec.orch.App(ctx, app)
	if err != nil {
		if ctx.Err() != nil {
			cause := context.Cause(ctx)
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: cause})
			return RemoveOutcome{}, cause
		}
		if errors.Is(err, orchestrator.ErrNoApp) {
			err := &AppNotFoundError{ClusterRef: d.Cluster.Ref, AppName: name}
			emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
			return RemoveOutcome{}, err
		}
		wrapped := wrapLookupError(name, err)
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: wrapped})
		return RemoveOutcome{}, wrapped
	}
	if !slices.Equal(nowApp.Containers, exec.plannedApp.Containers) || !slices.Equal(nowApp.Cron, exec.plannedApp.Cron) || !slices.Equal(nowApp.Volumes, exec.plannedApp.Volumes) {
		err := &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    fmt.Sprintf("app %s on %s changed meanwhile; run again", app, d.Cluster.Ref),
		}
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return RemoveOutcome{}, err
	}
	nowPushed, err := exec.regSession.PushedUnder(ctx, repository(app.Project, app.Environment, app.Name))
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		if ctx.Err() != nil {
			return RemoveOutcome{}, context.Cause(ctx)
		}
		return RemoveOutcome{}, err
	}
	if !slices.Equal(nowPushed, exec.pushed) {
		err := &ConcurrentChangeError{
			ClusterRef: d.Cluster.Ref,
			Message:    fmt.Sprintf("images of %s on %s changed meanwhile; run again", app, d.Cluster.Ref),
		}
		emit(tell, Event{Kind: EventStepFail, Step: StepCheck, Err: err})
		return RemoveOutcome{}, err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepCheck})

	emit(tell, Event{
		Kind:    EventStepStart,
		Step:    StepRemove,
		Label:   fmt.Sprintf("Removing %s from %s", name, d.Cluster.Ref),
		Subject: name,
	})
	if err := exec.regSession.RemovePushed(ctx, exec.pushed); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepRemove, Subject: name, Err: err})
		if ctx.Err() != nil {
			return RemoveOutcome{}, context.Cause(ctx)
		}
		return RemoveOutcome{}, err
	}
	if err := exec.orch.Remove(ctx, app, forwardOrchProgress(tell, StepRemove, name)); errors.Is(err, orchestrator.ErrNoApp) {
		err := &AppNotFoundError{ClusterRef: d.Cluster.Ref, AppName: name}
		emit(tell, Event{Kind: EventStepFail, Step: StepRemove, Subject: name, Err: err})
		return RemoveOutcome{}, err
	} else if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepRemove, Subject: name, Err: err})
		return RemoveOutcome{}, err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepRemove, Subject: name})

	return RemoveOutcome{
		ClusterRef: d.Cluster.Ref,
		App:        app,
	}, nil
}
