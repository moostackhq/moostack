package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

// ClusterLockHandle represents an active server-side cluster lock lease.
type ClusterLockHandle struct {
	Lost    <-chan struct{}
	Confirm func(ctx context.Context) error
	Release func()
	Close   func()
}

type clusterLockAcquirer interface {
	AcquireClusterLock(ctx context.Context, kind string) (ClusterLockHandle, error)
}

func isServerLockHeldError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, store.ErrLockHeld) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "another operation is currently running") ||
		strings.Contains(msg, "another cluster operation is already in progress")
}

func checkRemoveCPLockOnly(ctx context.Context, srv NodeLifecycleClient, ref string, unreachable, hadServerState bool) (deferredErr error, err error) {
	berr := srv.BootstrapCluster(ctx, ref, clusterdir.Engine{}, clusterdir.Components{}, nil)
	if berr == nil || errors.Is(berr, ErrServerConfigUnsupported) {
		return nil, nil
	}
	if orchestrator.IsLockLost(ctx, berr) {
		return nil, orchestrator.ErrLockLost
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if isServerLockHeldError(berr) || !unreachable || hadServerState {
		return nil, berr
	}
	return berr, nil
}

func acquireRemoveCPLock(ctx context.Context, srv NodeLifecycleClient, ref string, unreachable, hadServerState bool) (handle ClusterLockHandle, deferredErr error, err error) {
	if acq, ok := srv.(clusterLockAcquirer); ok {
		h, lerr := acq.AcquireClusterLock(ctx, "cluster.remove")
		if lerr == nil {
			return h, nil, nil
		}
		if !errors.Is(lerr, ErrServerConfigUnsupported) {
			if orchestrator.IsLockLost(ctx, lerr) {
				return ClusterLockHandle{}, nil, orchestrator.ErrLockLost
			}
			if ctx.Err() != nil {
				return ClusterLockHandle{}, nil, context.Cause(ctx)
			}
			if isServerLockHeldError(lerr) || !unreachable || hadServerState {
				return ClusterLockHandle{}, nil, lerr
			}
			return ClusterLockHandle{}, lerr, nil
		}
	}
	deferredErr, err = checkRemoveCPLockOnly(ctx, srv, ref, unreachable, hadServerState)
	return ClusterLockHandle{}, deferredErr, err
}

func confirmClusterLock(ctx context.Context, h *ClusterLockHandle) error {
	if h == nil {
		return nil
	}
	if orchestrator.IsLockLost(ctx, nil) {
		return orchestrator.ErrLockLost
	}
	if h.Lost != nil {
		select {
		case <-h.Lost:
			return orchestrator.ErrLockLost
		default:
		}
	}
	if h.Confirm == nil {
		return nil
	}
	confirmCtx := ctx
	var cancelConfirm context.CancelCauseFunc
	var watchDone chan struct{}
	if h.Lost != nil {
		var baseCtx context.Context
		baseCtx, cancelConfirm = context.WithCancelCause(ctx)
		confirmCtx = orchestrator.WithLock(baseCtx, h.Lost)
		watchDone = make(chan struct{})
		go func() {
			defer close(watchDone)
			select {
			case <-h.Lost:
				if ctx.Err() == nil {
					cancelConfirm(orchestrator.ErrLockLost)
				}
			case <-baseCtx.Done():
			}
		}()
	}
	err := h.Confirm(confirmCtx)
	lostDuringCall := orchestrator.IsLockLost(confirmCtx, err)
	ctxCanceled := confirmCtx.Err() != nil
	ctxCause := context.Cause(confirmCtx)
	if cancelConfirm != nil {
		cancelConfirm(nil)
		<-watchDone
	}
	if lostDuringCall {
		return orchestrator.ErrLockLost
	}
	if ctxCanceled {
		return ctxCause
	}
	if err != nil {
		return err
	}
	if h.Lost != nil {
		select {
		case <-h.Lost:
			return orchestrator.ErrLockLost
		default:
		}
	}
	return nil
}

const (
	undoTimeout     = 5 * time.Minute
	appsReadTimeout = 10 * time.Second
	finishTimeout   = 2 * time.Minute
)

func (r *Reconciler) Apply(ctx context.Context, plan *Plan, tell func(Event)) (Outcome, error) {
	if plan == nil || plan.exec == nil {
		return Outcome{}, ErrInvalidPlan
	}
	if plan.DryRun {
		return Outcome{Ref: plan.Ref, Operation: plan.Operation}, ErrDryRunPlan
	}
	if !plan.applied.CompareAndSwap(false, true) {
		return Outcome{Ref: plan.Ref, Operation: plan.Operation}, ErrPlanAlreadyApplied
	}

	ex := plan.exec
	out := Outcome{
		Ref:            plan.Ref,
		Operation:      plan.Operation,
		ChosenNodeName: ex.chosenNodeName,
	}

	if plan.IsNoOp() {
		out.NoOp = true
		return out, nil
	}
	if ctx.Err() != nil {
		return out, context.Cause(ctx)
	}

	var consoleTar string
	var cleanupTarOnce sync.Once
	var rawCleanupTar func()
	cleanupConsoleTar := func() {
		cleanupTarOnce.Do(func() {
			if rawCleanupTar != nil {
				rawCleanupTar()
			}
		})
	}
	defer cleanupConsoleTar()

	var needConsoleTar bool
	var tarURL, tarArch string
	switch {
	case plan.AddCP != nil && plan.Versions.Console.Track == ConsoleTrackTarball:
		needConsoleTar = true
		tarURL = plan.Versions.Console.ReleaseURL
		tarArch = plan.AddCP.Node.Architecture
	case plan.AddCP == nil && plan.Console != nil && plan.Console.To.Track == ConsoleTrackTarball:
		needConsoleTar = true
		tarURL = plan.Console.To.ReleaseURL
		tarArch = ex.cpState.Architecture
	}
	if needConsoleTar {
		if r.deps.Release == nil {
			return out, errors.New("cluster: ReleaseFetcher is required to download the console")
		}
		emit(tell, Event{Kind: EventStepStart, Step: StepDownloadConsole, Label: "Downloading the console"})
		var err error
		consoleTar, rawCleanupTar, err = r.deps.Release.FetchConsole(ctx, tarURL, tarArch, func(complete, total int64) {
			emit(tell, Event{Kind: EventStepProgress, Step: StepDownloadConsole, Complete: complete, Total: total})
		})
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepDownloadConsole, Err: err})
			if ctx.Err() != nil {
				return out, context.Cause(ctx)
			}
			return out, err
		}
		emit(tell, Event{Kind: EventStepDone, Step: StepDownloadConsole})
	}

	checkingEnded := false
	emit(tell, Event{Kind: EventStepStart, Step: ex.applyStepKind, Label: ex.applyStepLabel})
	failChecking := func() {
		if !checkingEnded {
			emit(tell, Event{Kind: EventStepFail, Step: ex.applyStepKind})
			checkingEnded = true
		}
	}
	doneChecking := func() {
		if !checkingEnded {
			emit(tell, Event{Kind: EventStepDone, Step: ex.applyStepKind})
			checkingEnded = true
		}
	}
	defer failChecking()

	var cpClient Host
	var lockTarget LockTarget
	withoutCP := ex.withoutCP

	switch {
	case ex.hasCPState && !withoutCP:
		target := ex.cpState.Target
		for _, tu := range plan.TargetUpdates {
			if tu.ControlPlane {
				target = tu.NewTarget
				break
			}
		}
		var err error
		cpClient, _, err = r.deps.Hosts.Dial(ctx, target, ex.cpState.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return out, context.Cause(ctx)
			}
			return out, fmt.Errorf("%s: %w", ex.cpState.Name, err)
		}
		defer cpClient.Close()
		if plan.RemoveCP != nil {
			lockTarget = LockTarget{Host: cpClient}
		}
	case ex.hasCPState && withoutCP:
		var dialErr error
		cpClient, _, dialErr = r.deps.Hosts.Dial(ctx, ex.cpState.Target, ex.cpState.HostKey)
		if dialErr == nil {
			defer cpClient.Close()
			withoutCP = false
			if plan.RemoveCP != nil {
				lockTarget = LockTarget{Host: cpClient}
			}
		} else if ctx.Err() != nil {
			return out, context.Cause(ctx)
		}
	case !ex.hasCPState && plan.AddCP != nil:
		var err error
		cpClient, _, err = r.deps.Hosts.Dial(ctx, plan.AddCP.Node.Target, plan.AddCP.Node.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return out, context.Cause(ctx)
			}
			return out, fmt.Errorf("%s: %w", plan.AddCP.Node.Target, err)
		}
		defer cpClient.Close()
		lockTarget = LockTarget{Host: cpClient}
	default:
		lockTarget = LockTarget{}
	}

	tx, err := r.deps.Operations.Begin(ctx, ex.dir, lockTarget)
	if err != nil {
		return out, err
	}
	defer tx.Release()
	ctx = tx.Context()

	d, err := clusterdir.Open(ex.dir)
	if err != nil {
		return out, err
	}
	if _, err := r.checkGitTree(ctx, d.Path, d.Cluster.Ref, !ex.shortcut); err != nil {
		return out, err
	}
	if err := r.checkExpectedRef(ctx, d.Path, d.Cluster); err != nil {
		return out, err
	}

	pinNow, hasPinNow, err := r.lookupCPPin(d.Cluster.Ref)
	if err != nil {
		return out, err
	}
	if hasPinNow != ex.hasCPState {
		return out, errors.New("the cluster's control plane changed meanwhile; run again")
	}
	if hasPinNow {
		cpNow, err := NodeFromControlPlanePin(pinNow)
		if err != nil {
			return out, err
		}
		if cpNow.Name != ex.cpState.Name || !sameHostKey(cpNow.HostKey, ex.cpState.HostKey) {
			return out, errors.New("the cluster's control plane changed meanwhile; run again")
		}
	}

	if d.Cluster.Engine != plan.Engine {
		return out, &ConcurrentChangeError{
			Ref:     d.Cluster.Ref,
			Subject: "engine",
			Message: fmt.Sprintf("%s's engine changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
	}
	if !ex.shortcut && !d.Cluster.Equal(ex.desired) {
		return out, &ConcurrentChangeError{
			Ref:     d.Cluster.Ref,
			Subject: "cluster",
			Message: fmt.Sprintf("%s changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
	}
	if ex.shortcut && !d.Cluster.Equal(ex.beforeCluster) {
		return out, &ConcurrentChangeError{
			Ref:     d.Cluster.Ref,
			Subject: "cluster",
			Message: fmt.Sprintf("%s changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
	}

	if ex.checkSecretSnapshot && r.deps.Secrets != nil {
		afterSnap, err := r.deps.Secrets.Snapshot(d.Path, d.Cluster.Ref)
		if err != nil {
			return out, err
		}
		if afterSnap.Exists != ex.secretSnapshot.Exists || afterSnap.Path != ex.secretSnapshot.Path {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: "secrets",
				Message: fmt.Sprintf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref),
			}
		}
		if ex.secretSnapshot.Exists && !bytes.Equal(ex.secretSnapshot.Raw, afterSnap.Raw) {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: "secrets",
				Message: fmt.Sprintf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref),
			}
		}
	}

	cpAddr := ex.cpState.PrivateAddress
	if plan.AddCP != nil {
		cpAddr = plan.AddCP.Node.PrivateAddress
	}
	var orch Orchestrator
	if !withoutCP {
		var orchCP orchestrator.Host
		if ex.hasCPState {
			orchCP = cpClient
		}
		orchCluster := ex.desired
		if ex.shortcut {
			orchCluster = d.Cluster
		}
		spec := OrchestratorSpec{
			Engine:             orchCluster.Engine,
			CertManagerVersion: orchCluster.Components.CertManager,
			ACME:               orchCluster.ACME,
			ControlPlane:       cpAddr,
		}
		if plan.Versions.Engine.Type != "" {
			spec.Engine = plan.Versions.Engine
			spec.CertManagerVersion = plan.Versions.CertManager
		}
		orch, err = r.deps.Orchestrator(orchCP, spec)
		if err != nil {
			return out, err
		}
	}

	var (
		nodeSrv        NodeLifecycleClient
		cleanupNodeSrv func()
		cpServerLock   *ClusterLockHandle
		cpUninstalled  bool
	)
	defer func() {
		if cpServerLock != nil {
			if cpUninstalled {
				if cpServerLock.Close != nil {
					cpServerLock.Close()
				}
			} else if cpServerLock.Release != nil {
				cpServerLock.Release()
			}
		}
		if cleanupNodeSrv != nil {
			cleanupNodeSrv()
		}
	}()
	getNodeServer := func() (NodeLifecycleClient, error) {
		if nodeSrv != nil {
			return nodeSrv, nil
		}
		if r.deps.NodeServer == nil || cpClient == nil || orch == nil {
			return nil, nil
		}
		clForSrv := ex.desired
		if ex.shortcut {
			clForSrv = d.Cluster
		}
		cpInfo := ex.cpState
		if plan.AddCP != nil {
			cpInfo = plan.AddCP.Node
		}
		c, cleanup, serr := r.deps.NodeServer(ctx, cpClient, cpInfo, clForSrv, orch)
		if serr != nil {
			return nil, serr
		}
		nodeSrv, cleanupNodeSrv = c, cleanup
		return nodeSrv, nil
	}

	stateNow := ex.plannedState
	hasStateNow := ex.hasPlannedState
	serverReachable := ex.plannedState.FromServer
	if ex.hasCPState && !withoutCP && r.deps.NodeServer != nil {
		srv, serr := getNodeServer()
		if serr != nil {
			if orchestrator.IsLockLost(ctx, serr) {
				return out, orchestrator.ErrLockLost
			}
			if ctx.Err() != nil {
				return out, context.Cause(ctx)
			}
			if plan.RemoveCP == nil || !ex.unreachable || ex.plannedState.FromServer {
				return out, serr
			}
		} else if srv != nil {
			var deferredLockErr error
			if plan.RemoveCP != nil {
				if len(plan.RemoveWorkers) == 0 {
					handle, defErr, lerr := acquireRemoveCPLock(ctx, srv, d.Cluster.Ref, ex.unreachable, ex.plannedState.FromServer)
					if lerr != nil {
						return out, lerr
					}
					deferredLockErr = defErr
					if handle.Lost != nil || handle.Confirm != nil || handle.Release != nil || handle.Close != nil {
						h := handle
						cpServerLock = &h
						serverReachable = true
					}
				} else {
					defErr, lerr := checkRemoveCPLockOnly(ctx, srv, d.Cluster.Ref, ex.unreachable, ex.plannedState.FromServer)
					if lerr != nil {
						return out, lerr
					}
					deferredLockErr = defErr
				}
			}
			snap, ok, sErr := srv.ClusterSnapshot(ctx)
			if sErr != nil {
				if orchestrator.IsLockLost(ctx, sErr) {
					return out, orchestrator.ErrLockLost
				}
				if ctx.Err() != nil {
					return out, context.Cause(ctx)
				}
				if plan.RemoveCP == nil || !ex.unreachable || serverReachable {
					return out, sErr
				}
			} else if ok {
				serverReachable = true
				if deferredLockErr != nil {
					return out, deferredLockErr
				}
				var liveNodesNow []model.NodeState
				if orch != nil {
					ln, nerr := orch.Nodes(ctx)
					if nerr != nil {
						if ctx.Err() != nil {
							return out, context.Cause(ctx)
						}
						if plan.RemoveCP != nil && plan.RemoveCP.OnCluster && (!ex.unreachable || serverReachable) {
							return out, nerr
						}
					} else {
						liveNodesNow = ln
					}
				}
				if plan.RemoveCP != nil {
					confirmed := make([]Node, 0, len(plan.RemoveWorkers)+1)
					confirmed = append(confirmed, plan.RemoveCP.Node)
					for _, rm := range plan.RemoveWorkers {
						confirmed = append(confirmed, rm.Node)
					}
					if berr := CheckTeardownBlockers(d.Cluster.Ref, plan.RemoveCP.Name, confirmed, liveNodesNow, snap.PendingJoins, time.Now().UTC()); berr != nil {
						return out, berr
					}
				}
				stateNow = enrichServerSnapshot(snap, ex.cpState, d.Cluster, liveNodesNow)
				stateNow.FromServer = true
				stateNow.PendingJoins = snap.PendingJoins
				hasStateNow = true
			} else if ex.plannedState.FromServer {
				return out, &ConcurrentChangeError{
					Ref:     d.Cluster.Ref,
					Subject: "state",
					Message: fmt.Sprintf("%s's server state is no longer available; run again", d.Cluster.Ref),
				}
			} else if plan.RemoveCP != nil && plan.RemoveCP.OnCluster && orch != nil {
				ln, nerr := orch.Nodes(ctx)
				if nerr != nil {
					if ctx.Err() != nil {
						return out, context.Cause(ctx)
					}
					if !ex.unreachable {
						return out, nerr
					}
				} else {
					confirmed := make([]Node, 0, len(plan.RemoveWorkers)+1)
					confirmed = append(confirmed, plan.RemoveCP.Node)
					for _, rm := range plan.RemoveWorkers {
						confirmed = append(confirmed, rm.Node)
					}
					if berr := CheckTeardownBlockers(d.Cluster.Ref, plan.RemoveCP.Name, confirmed, ln, snap.PendingJoins, time.Now().UTC()); berr != nil {
						return out, berr
					}
				}
			}
		}
	}
	if ex.hasPlannedState && hasStateNow && !ex.withoutCP {
		if stateNow.Engine != ex.plannedStateEngine || stateNow.Components != ex.plannedStateComponents || !maps.Equal(stateNow.Storage, ex.plannedStateStorage) {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: "components",
				Message: fmt.Sprintf("%s's component state changed meanwhile; run again", d.Cluster.Ref),
			}
		}
	}
	if ex.shortcut {
		if err := checkClusterVsStateDrift(d.Cluster, stateNow, hasStateNow); err != nil {
			return out, err
		}
	}

	stateByName := make(map[string]Node, len(stateNow.Nodes))
	for _, n := range stateNow.Nodes {
		stateByName[n.Name] = n
	}
	if ex.hasCPState {
		if cpNow, ok := stateByName[ex.cpState.Name]; ok {
			if (ex.cpState.Architecture != "" && cpNow.Architecture != "" && cpNow.Architecture != ex.cpState.Architecture) ||
				(ex.cpState.PrivateAddress.IsValid() && cpNow.PrivateAddress.IsValid() && cpNow.PrivateAddress != ex.cpState.PrivateAddress) {
				return out, errors.New("the cluster's control plane changed meanwhile; run again")
			}
		}
	}
	for _, tu := range plan.TargetUpdates {
		n, ok := stateByName[tu.Name]
		if !ok || n.Target != tu.OldTarget || !sameHostKey(n.HostKey, tu.HostKey) {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: tu.Name,
				Message: fmt.Sprintf("%s on %s changed meanwhile; run again", tu.Name, d.Cluster.Ref),
			}
		}
	}
	for _, rm := range plan.RemoveWorkers {
		if !rm.InDir {
			continue
		}
		n, ok := stateByName[rm.Name]
		if !ok || n.Target != rm.Node.Target || !sameHostKey(n.HostKey, rm.Node.HostKey) {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: rm.Name,
				Message: fmt.Sprintf("%s on %s changed meanwhile; run again", rm.Name, d.Cluster.Ref),
			}
		}
	}
	plannedRemoveWorker := make(map[string]bool, len(plan.RemoveWorkers))
	for _, rm := range plan.RemoveWorkers {
		plannedRemoveWorker[rm.Name] = true
	}
	if plan.RemoveCP != nil {
		n, ok := stateByName[plan.RemoveCP.Name]
		if !ok || n.Target != plan.RemoveCP.Node.Target || !sameHostKey(n.HostKey, plan.RemoveCP.Node.HostKey) {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: plan.RemoveCP.Name,
				Message: fmt.Sprintf("%s on %s changed meanwhile; run again", plan.RemoveCP.Name, d.Cluster.Ref),
			}
		}
		for _, other := range stateNow.Nodes {
			if other.Name != plan.RemoveCP.Name && !plannedRemoveWorker[other.Name] {
				return out, &ConcurrentChangeError{
					Ref:     d.Cluster.Ref,
					Subject: other.Name,
					Message: fmt.Sprintf("%s gained node %s meanwhile; run again", d.Cluster.Ref, other.Name),
				}
			}
		}
	}

	if plan.AddCP != nil {
		foundNow, err := orch.Preflight(ctx, cpClient, orchestrator.NodeRequest{
			Name:           plan.AddCP.Node.Name,
			ControlPlane:   true,
			PrivateAddress: plan.AddCP.Declared.PrivateAddress,
		})
		if err != nil {
			if ctx.Err() != nil {
				return out, context.Cause(ctx)
			}
			return out, fmt.Errorf("%s: %w", plan.AddCP.Node.Target, err)
		}
		if foundNow.PrivateAddress != plan.AddCP.Node.PrivateAddress || foundNow.PublicAddress != plan.AddCP.Node.PublicAddress || foundNow.Architecture != plan.AddCP.Node.Architecture {
			return out, fmt.Errorf("%s changed meanwhile; run again", plan.AddCP.Node.Target)
		}
		plan.AddCP.Node.Interface = foundNow.Interface
		plan.AddCP.Node.MemoryMiB = foundNow.MemoryMiB
		plan.AddCP.Preflight = foundNow
	}

	if ex.hasCPState && !withoutCP {
		known, err := clusterNodeNames(ctx, orch)
		if err != nil {
			if ctx.Err() != nil {
				return out, context.Cause(ctx)
			}
			if plan.RemoveCP == nil || len(stateNow.Nodes) != 1 {
				return out, err
			}
		} else {
			if ex.shortcut {
				liveNow, lerr := orch.ClusterState(ctx)
				if lerr != nil {
					if ctx.Err() != nil {
						return out, context.Cause(ctx)
					}
					if plan.RemoveCP == nil || len(stateNow.Nodes) != 1 {
						return out, fmt.Errorf("reading cluster state: %w", lerr)
					}
				} else if err := checkLiveDrift(d.Cluster, stateNow, hasStateNow, liveNow, orch.Capabilities().StorageProviders, ex.driftPolicy); err != nil {
					return out, err
				}
			}
			for _, w := range plan.AddWorkers {
				if _, exists := stateByName[w.Node.Name]; exists {
					if ex.explicitName {
						return out, fmt.Errorf("cluster %s has a node %s already; choose another name with --name", d.Cluster.Ref, w.Node.Name)
					}
					return out, fmt.Errorf("cluster %s gained node %s meanwhile; run again", d.Cluster.Ref, w.Node.Name)
				}
				if slices.Contains(known, w.Node.Name) {
					return out, &StrayNodeCollisionError{Ref: d.Cluster.Ref, Node: w.Node.Name}
				}
				if err := notANode(d.Cluster.Ref, stateNow.Nodes, w.Node.Target); err != nil {
					return out, err
				}
			}
			for _, rm := range plan.RemoveWorkers {
				if rm.OnCluster != slices.Contains(known, rm.Name) {
					return out, &ConcurrentChangeError{
						Ref:     d.Cluster.Ref,
						Subject: rm.Name,
						Message: fmt.Sprintf("%s on %s changed meanwhile; run again", rm.Name, d.Cluster.Ref),
					}
				}
			}
			if plan.RemoveCP != nil {
				for _, k := range known {
					if k != plan.RemoveCP.Name && !plannedRemoveWorker[k] {
						return out, &ConcurrentChangeError{
							Ref:     d.Cluster.Ref,
							Subject: k,
							Message: fmt.Sprintf("%s gained node %s meanwhile; run again", d.Cluster.Ref, k),
						}
					}
				}
			}
		}
	}

	var shortcutAddConn Host
	var shortcutAddPreflight model.Node
	if ex.shortcut && len(plan.AddWorkers) == 1 {
		w := plan.AddWorkers[0]
		conn, _, err := r.deps.Hosts.Dial(ctx, w.Node.Target, w.Node.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return out, context.Cause(ctx)
			}
			return out, fmt.Errorf("%s: %w", w.Node.Target, err)
		}
		foundNow, err := orch.Preflight(ctx, conn, orchestrator.NodeRequest{
			Name:           w.Node.Name,
			ControlPlane:   false,
			PrivateAddress: w.Declared.PrivateAddress,
		})
		if err != nil {
			conn.Close()
			if ctx.Err() != nil {
				return out, context.Cause(ctx)
			}
			return out, fmt.Errorf("%s: %w", w.Node.Target, err)
		}
		if foundNow.PrivateAddress != w.Node.PrivateAddress || foundNow.PublicAddress != w.Node.PublicAddress || foundNow.Architecture != w.Node.Architecture {
			conn.Close()
			return out, fmt.Errorf("%s changed meanwhile; run again", w.Node.Target)
		}
		shortcutAddConn = conn
		shortcutAddPreflight = foundNow
		defer func() {
			if shortcutAddConn != nil {
				shortcutAddConn.Close()
			}
		}()
	}

	var shortcutRemoveConn Host
	if ex.shortcut && len(plan.RemoveWorkers) == 1 && plan.RemoveWorkers[0].InDir && plan.RemoveWorkers[0].HostReachable {
		rm := plan.RemoveWorkers[0]
		conn, err := r.dialNode(ctx, rm.Node)
		if err != nil {
			if ctx.Err() != nil {
				return out, err
			}
			if !ex.unreachable {
				return out, fmt.Errorf("%w\nPass --unreachable to remove %s from %s anyway, leaving %s on it.", err, rm.Name, d.Cluster.Ref, ex.desired.Engine.Type)
			}
		} else {
			shortcutRemoveConn = conn
			defer func() {
				if shortcutRemoveConn != nil {
					shortcutRemoveConn.Close()
				}
			}()
		}
	}

	var workerRegistryTLS *model.RegistryTLS
	if plan.AddCP == nil && len(plan.AddWorkers) > 0 && r.deps.Registry != nil && cpClient != nil {
		workerRegistryTLS, err = r.deps.Registry.ReadNodeTLS(ctx, cpClient)
		if err != nil {
			return out, err
		}
	}

	doneChecking()

	saveHostKeyPins := func() error {
		if r.deps.HostKeys == nil {
			return nil
		}
		var cpNode Node
		hasCP := false
		for _, n := range stateByName {
			if n.ControlPlane {
				cpNode = n
				hasCP = true
				break
			}
		}
		if !hasCP || cpNode.HostKey == nil {
			return nil
		}
		all := slices.Collect(maps.Values(stateByName))
		SortNodes(all)
		return r.deps.HostKeys.Save(PinFromState(d.Cluster.Ref, cpNode, all))
	}

	recordStage := func(stage StageKind, target string, checkpointed bool) {
		out.Applied = append(out.Applied, StageRecord{
			Stage:        stage,
			Target:       target,
			Checkpointed: checkpointed,
		})
		if checkpointed {
			out.Checkpointed = true
		}
	}
	failStage := func(stage StageKind, target string, err error) (Outcome, error) {
		out.Failed = &StageRecord{Stage: stage, Target: target, Err: err}
		return out, err
	}

	for _, tu := range plan.TargetUpdates {
		if !tu.ControlPlane {
			emit(tell, Event{Kind: EventStepStart, Step: StepConnect, Label: "Connecting to " + tu.NewTarget})
			conn, _, err := r.deps.Hosts.Dial(ctx, tu.NewTarget, tu.HostKey)
			if err != nil {
				emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
				if ctx.Err() != nil {
					return failStage(StageTargetUpdate, tu.Name, context.Cause(ctx))
				}
				return failStage(StageTargetUpdate, tu.Name, fmt.Errorf("node %s: %w", tu.Name, err))
			}
			conn.Close()
			emit(tell, Event{Kind: EventStepDone, Step: StepConnect})
		}
		stNode := stateByName[tu.Name]
		stNode.Target = tu.NewTarget
		if srv, serr := getNodeServer(); serr != nil {
			return failStage(StageTargetUpdate, tu.Name, serr)
		} else if srv != nil {
			if err := srv.SyncNodeSSH(ctx, tu.Name, tu.NewTarget, marshalSSHHostKey(tu.HostKey)); err != nil {
				return failStage(StageTargetUpdate, tu.Name, err)
			}
		}
		stateByName[tu.Name] = stNode
		if err := saveHostKeyPins(); err != nil {
			return failStage(StageTargetUpdate, tu.Name, err)
		}
		recordStage(StageTargetUpdate, tu.Name, true)
	}

	if plan.AddCP != nil {
		node := plan.AddCP.Node
		emit(tell, Event{Kind: EventSay, Message: fmt.Sprintf("Adding %s to %s (%s, %s, %d MiB, %s)", node.Name, d.Cluster.Ref, roleName(true), node.Architecture, node.MemoryMiB, node.PrivateAddress)})

		cpConsoleHost := ""
		if ex.shortcut && ex.desired.Domain != "" {
			cpConsoleHost = clusterdir.ConsoleHost(ex.desired.Domain)
		}
		cpNodeTLS, consoleVersion, err := r.addNode(ctx, tell, orch, cpClient, node, plan.AddCP.Preflight, plan.Versions, consoleTar, cpConsoleHost)
		cleanupConsoleTar()
		if err != nil {
			return failStage(StageAddControlPlane, node.Name, err)
		}
		workerRegistryTLS = cpNodeTLS
		if ex.shortcut {
			if err := d.SetDeclaredNode(node.Name, plan.AddCP.Declared); err != nil {
				return failStage(StagePersistConfig, node.Name, err)
			}
			recordStage(StagePersistConfig, node.Name, false)
		}
		if r.deps.HostKeys != nil {
			if err := r.deps.HostKeys.Save(PinFromNode(d.Cluster.Ref, node)); err != nil {
				return failStage(StageAddControlPlane, node.Name, err)
			}
		}
		stateByName[node.Name] = node
		out.Checkpointed = true
		orch, err = r.deps.Orchestrator(cpClient, OrchestratorSpec{
			Engine:             plan.Versions.Engine,
			CertManagerVersion: plan.Versions.CertManager,
			ACME:               ex.desired.ACME,
			ControlPlane:       node.PrivateAddress,
		})
		if err != nil {
			return failStage(StageAddControlPlane, node.Name, err)
		}
		if srv, serr := getNodeServer(); serr != nil {
			return failStage(StageAddControlPlane, node.Name, serr)
		} else if srv != nil {
			comps := clusterdir.Components{
				Server:      consoleVersion,
				Zot:         plan.Versions.Zot,
				CertManager: plan.Versions.CertManager,
			}
			if berr := srv.BootstrapCluster(ctx, d.Cluster.Ref, plan.Versions.Engine, comps, &node); berr != nil {
				return failStage(StageAddControlPlane, node.Name, fmt.Errorf("seeding server cluster state: %w", berr))
			}
		}
		if err := r.deps.Operations.MarkServerManaged(ctx, cpClient); err != nil {
			return failStage(StageAddControlPlane, node.Name, fmt.Errorf("marking cluster as server-managed: %w", err))
		}
		recordStage(StageAddControlPlane, node.Name, true)
	}

	for _, w := range plan.AddWorkers {
		node := w.Node
		var workerConn Host
		var foundNow model.Node
		if shortcutAddConn != nil {
			workerConn = shortcutAddConn
			shortcutAddConn = nil
			foundNow = shortcutAddPreflight
		} else {
			emit(tell, Event{Kind: EventStepStart, Step: StepConnect, Label: "Connecting to " + node.Target})
			workerConn, _, err = r.deps.Hosts.Dial(ctx, node.Target, node.HostKey)
			if err != nil {
				emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
				if ctx.Err() != nil {
					return failStage(StageAddWorker, node.Name, context.Cause(ctx))
				}
				return failStage(StageAddWorker, node.Name, fmt.Errorf("%s: %w", node.Target, err))
			}
			foundNow, err = orch.Preflight(ctx, workerConn, orchestrator.NodeRequest{
				Name:           node.Name,
				ControlPlane:   false,
				PrivateAddress: w.Declared.PrivateAddress,
			})
			if err != nil {
				emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
				workerConn.Close()
				if ctx.Err() != nil {
					return failStage(StageAddWorker, node.Name, context.Cause(ctx))
				}
				return failStage(StageAddWorker, node.Name, fmt.Errorf("%s: %w", node.Target, err))
			}
			if foundNow.PrivateAddress != node.PrivateAddress || foundNow.PublicAddress != node.PublicAddress || foundNow.Architecture != node.Architecture {
				emit(tell, Event{Kind: EventStepFail, Step: StepConnect})
				workerConn.Close()
				return failStage(StageAddWorker, node.Name, fmt.Errorf("%s changed meanwhile; run again", node.Target))
			}
			emit(tell, Event{Kind: EventStepDone, Step: StepConnect})
		}
		node.Interface = foundNow.Interface
		node.MemoryMiB = foundNow.MemoryMiB

		hadArch := false
		for _, existing := range stateByName {
			if existing.Architecture == node.Architecture {
				hadArch = true
				break
			}
		}
		emit(tell, Event{Kind: EventSay, Message: fmt.Sprintf("Adding %s to %s (%s, %s, %d MiB, %s)", node.Name, d.Cluster.Ref, roleName(false), node.Architecture, node.MemoryMiB, node.PrivateAddress)})
		if r.deps.NodeServer != nil {
			var srv NodeLifecycleClient
			srv, err = getNodeServer()
			if err == nil {
				if srv == nil {
					err = errors.New("node lifecycle client is unavailable")
				} else {
					err = r.addWorkerViaServer(ctx, tell, orch, srv, workerConn, node, foundNow, plan.Versions)
				}
			}
		} else {
			foundNow.RegistryTLS = workerRegistryTLS.Clone()
			_, _, err = r.addNode(ctx, tell, orch, workerConn, node, foundNow, plan.Versions, "", "")
		}
		workerConn.Close()
		if err != nil {
			return failStage(StageAddWorker, node.Name, err)
		}
		if ex.shortcut {
			if err := d.SetDeclaredNode(node.Name, w.Declared); err != nil {
				return failStage(StagePersistConfig, node.Name, err)
			}
			recordStage(StagePersistConfig, node.Name, false)
		}
		stateByName[node.Name] = node
		if err := saveHostKeyPins(); err != nil {
			return failStage(StageAddWorker, node.Name, err)
		}
		recordStage(StageAddWorker, node.Name, true)

		if !hadArch && len(stateByName) > 1 {
			reading, cancel := context.WithTimeout(context.WithoutCancel(ctx), appsReadTimeout)
			apps, aerr := orch.Apps(reading)
			cancel()
			if aerr == nil && len(apps) > 0 {
				out.Warnings = append(out.Warnings, fmt.Sprintf("%s is the cluster's first %s node; deploy its built apps again to run them there.", node.Name, node.Architecture))
			}
		}
	}

	var upgradeLease *upgradeLockLease
	upgradeCtx := ctx
	defer func() {
		if upgradeLease != nil {
			upgradeLease.Stop()
		}
	}()
	releaseUpgradeLock := func(failed bool, errMsg string) error {
		if upgradeLease == nil {
			return nil
		}
		lease := upgradeLease
		upgradeLease = nil
		upgradeCtx = ctx
		return lease.Release(failed, errMsg)
	}
	checkUpgradeLock := func() error {
		if upgradeLease != nil && upgradeLease.Lost() {
			return orchestrator.ErrLockLost
		}
		return nil
	}

	if plan.Console != nil {
		if r.deps.NodeServer != nil && !withoutCP {
			srv, serr := getNodeServer()
			if serr != nil {
				if plan.Console.From.Version != "" || serverReachable {
					return failStage(StageConsole, "server", fmt.Errorf("connecting to server before upgrade: %w", serr))
				}
			} else if srv != nil {
				if ulc, ok := srv.(UpgradeLockClient); ok {
					lctx, lease, lerr := startUpgradeLockLease(ctx, ulc, "cluster.upgrade", upgradeLockTTL)
					if lerr == nil {
						upgradeCtx = lctx
						upgradeLease = lease
					} else if errors.Is(lerr, ErrServerConfigUnsupported) {
						if berr := srv.BootstrapCluster(ctx, d.Cluster.Ref, clusterdir.Engine{}, clusterdir.Components{}, nil); berr != nil && !errors.Is(berr, ErrServerConfigUnsupported) {
							return failStage(StageConsole, "server", berr)
						}
					} else {
						return failStage(StageConsole, "server", lerr)
					}
				} else {
					if berr := srv.BootstrapCluster(ctx, d.Cluster.Ref, clusterdir.Engine{}, clusterdir.Components{}, nil); berr != nil && !errors.Is(berr, ErrServerConfigUnsupported) {
						return failStage(StageConsole, "server", berr)
					}
				}
			}
		}
		to := plan.Console.To
		if to.Track == ConsoleTrackTarball {
			err = r.installConsoleTarball(upgradeCtx, tell, orch, r.deps.Registry, cpClient, ex.cpState, to.Version, consoleTar, nil)
			cleanupConsoleTar()
			if err != nil {
				if lerr := checkUpgradeLock(); lerr != nil {
					err = lerr
				}
				_ = releaseUpgradeLock(true, err.Error())
				return failStage(StageConsole, "server", err)
			}
		} else {
			if err := r.runConsoleOCI(upgradeCtx, tell, orch, cpClient, ex.cpState, to.Version, to.Image, nil); err != nil {
				if lerr := checkUpgradeLock(); lerr != nil {
					err = lerr
				}
				_ = releaseUpgradeLock(true, err.Error())
				return failStage(StageConsole, "server", err)
			}
		}
		if err := checkUpgradeLock(); err != nil {
			_ = releaseUpgradeLock(true, err.Error())
			return failStage(StageConsole, "server", err)
		}
		if srv, serr := getNodeServer(); serr != nil {
			_ = releaseUpgradeLock(true, serr.Error())
			return failStage(StageConsole, "server", serr)
		} else if srv != nil {
			cpSeed := ex.cpState
			var cpPtr *Node
			if cpSeed.Name != "" && cpSeed.PrivateAddress.IsValid() {
				cpPtr = &cpSeed
			}
			comps := clusterdir.Components{
				Server:      to.Version,
				Zot:         plan.Versions.Zot,
				CertManager: plan.Versions.CertManager,
			}
			var berr error
			if ulc, ok := srv.(UpgradeLockClient); ok && upgradeLease != nil {
				res := upgradeLease.Reservation()
				berr = ulc.BootstrapClusterWithLock(upgradeCtx, d.Cluster.Ref, plan.Versions.Engine, comps, cpPtr, &res)
			} else {
				berr = srv.BootstrapCluster(upgradeCtx, d.Cluster.Ref, plan.Versions.Engine, comps, cpPtr)
			}
			if berr != nil {
				if lerr := checkUpgradeLock(); lerr != nil {
					berr = lerr
				}
				_ = releaseUpgradeLock(true, berr.Error())
				return failStage(StageConsole, "server", fmt.Errorf("recording upgraded server version: %w", berr))
			}
			if upgradeLease != nil {
				if rerr := upgradeLease.RenewNow(upgradeCtx); rerr != nil {
					if lerr := checkUpgradeLock(); lerr != nil {
						rerr = lerr
					}
					_ = releaseUpgradeLock(true, rerr.Error())
					return failStage(StageConsole, "server", fmt.Errorf("renewing upgrade lock: %w", rerr))
				}
			}
		}
		if err := checkUpgradeLock(); err != nil {
			_ = releaseUpgradeLock(true, err.Error())
			return failStage(StageConsole, "server", err)
		}
		if err := r.deps.Operations.MarkServerManaged(upgradeCtx, cpClient); err != nil {
			if lerr := checkUpgradeLock(); lerr != nil {
				err = lerr
			}
			_ = releaseUpgradeLock(true, err.Error())
			return failStage(StageConsole, "server", fmt.Errorf("marking cluster as server-managed: %w", err))
		}
		recordStage(StageConsole, "server", true)
	}
	if orch != nil && plan.RemoveCP == nil && !ex.shortcut && (plan.BackfillAppExec || plan.Console != nil || plan.AddCP != nil) {
		if upgradeLease == nil && plan.AddCP == nil && r.deps.NodeServer != nil && !withoutCP {
			srv, serr := getNodeServer()
			if serr != nil {
				return failStage(StageConsole, "server", fmt.Errorf("connecting to server before backfill: %w", serr))
			}
			if srv != nil {
				if ulc, ok := srv.(UpgradeLockClient); ok {
					lctx, lease, lerr := startUpgradeLockLease(ctx, ulc, "cluster.backfill", backfillUpgradeLockTTL)
					if lerr == nil {
						upgradeCtx = lctx
						upgradeLease = lease
					} else if !errors.Is(lerr, ErrServerConfigUnsupported) {
						return failStage(StageConsole, "server", lerr)
					}
				}
			}
		}
		if err := checkUpgradeLock(); err != nil {
			_ = releaseUpgradeLock(true, err.Error())
			return failStage(StageConsole, "server", err)
		}
		if plan.Console == nil && tell != nil {
			tell(Event{Kind: EventStepStart, Step: StepWaitConsoleReady, Label: "Updating app exec permissions"})
		}
		if err := orch.BackfillAppExecAccess(upgradeCtx); err != nil {
			if lerr := checkUpgradeLock(); lerr != nil {
				err = lerr
			}
			_ = releaseUpgradeLock(true, err.Error())
			if plan.Console == nil && tell != nil {
				tell(Event{Kind: EventStepFail, Step: StepWaitConsoleReady})
			}
			return failStage(StageConsole, "server", err)
		}
		if plan.Console == nil {
			if tell != nil {
				tell(Event{Kind: EventStepDone, Step: StepWaitConsoleReady})
			}
			recordStage(StageConsole, "server", false)
		}
	}
	if err := releaseUpgradeLock(false, ""); err != nil {
		return failStage(StageConsole, "server", fmt.Errorf("releasing upgrade lock: %w", err))
	}

	deferStorageAfterWorkers := plan.Storage != nil && plan.Storage.NeedsReconcile && len(plan.RemoveWorkers) > 0 && ex.unreachable
	hasConfigStages := plan.ACME != nil || plan.Storage != nil || plan.Features != nil || plan.Domain != nil

	reconcileConfigStages := func() (StageKind, string, error) {
		if r.deps.NodeServer != nil && !ex.shortcut && plan.RemoveCP == nil && !withoutCP && hasConfigStages {
			srv, serr := getNodeServer()
			if serr != nil {
				return StageStorage, "config", serr
			}
			if srv != nil {
				configDesired := ex.desired
				configDesired.Nodes = nil
				var lastStep StepKind
				stepForPhase := func(phase string) StepKind {
					switch phase {
					case "acme":
						return StepReconcileACME
					case "features":
						return StepReconcileFeatures
					case "domain":
						return StepReconcileDomain
					default:
						return StepReconcileStorage
					}
				}
				confirmedPlan := ConfirmedConfigPlan{
					ACME:     plan.ACME,
					Storage:  plan.Storage,
					Features: plan.Features,
					Domain:   plan.Domain,
				}
				err := srv.ApplyClusterConfig(ctx, configDesired, ex.storageCreds, confirmedPlan, func(phase string, p orchestrator.Progress) {
					step := stepForPhase(phase)
					if lastStep != 0 && lastStep != step {
						emit(tell, Event{Kind: EventStepDone, Step: lastStep})
					}
					lastStep = step
					emit(tell, Event{
						Kind:     EventOrchProgress,
						Step:     step,
						OrchStep: p.Step,
						Item:     p.Item,
						State:    p.State,
						Outcome:  p.Outcome,
					})
				})
				if err != nil {
					if errors.Is(err, ErrServerConfigUnsupported) {
						goto directConfigStages
					}
					if lastStep != 0 {
						emit(tell, Event{Kind: EventStepFail, Step: lastStep, Err: err})
					}
					return StageStorage, "config", err
				}
				if lastStep != 0 {
					emit(tell, Event{Kind: EventStepDone, Step: lastStep})
				}
				if plan.ACME != nil {
					recordStage(StageACME, "acme", true)
				}
				if plan.Storage != nil {
					recordStage(StageStorage, "storage", true)
				}
				if plan.Features != nil {
					recordStage(StageFeatures, "features", true)
				}
				if plan.Domain != nil {
					recordStage(StageDomain, plan.Domain.To, true)
				}
				return 0, "", nil
			}
		}

	directConfigStages:
		if plan.ACME != nil && !plan.ACME.PrivateOnly {
			curNodes := slices.Collect(maps.Values(stateByName))
			SortNodes(curNodes)
			err = r.runOrchStage(tell, StepReconcileACME, func(p func(orchestrator.Progress)) error {
				return orch.ReconcileACME(ctx, plan.ACME.To, modelNodesOf(curNodes), p)
			})
			if err != nil {
				return StageACME, "acme", err
			}
			recordStage(StageACME, "acme", false)
		}
		if plan.Storage != nil && plan.Storage.NeedsReconcile {
			err := r.runOrchStage(tell, StepReconcileStorage, func(p func(orchestrator.Progress)) error {
				return orch.ReconcileStorage(ctx, plan.Storage.Config, p)
			})
			if err != nil {
				return StageStorage, "storage", err
			}
			recordStage(StageStorage, "storage", true)
		}
		if plan.Features != nil {
			err := r.runOrchStage(tell, StepReconcileFeatures, func(p func(orchestrator.Progress)) error {
				return orch.ReconcileFeatures(ctx, plan.Features.To, p)
			})
			if err != nil {
				return StageFeatures, "features", err
			}
			recordStage(StageFeatures, "features", true)
		}
		if plan.Domain != nil {
			if err := r.reconcileDomainStage(ctx, tell, orch, cpClient, plan.Domain); err != nil {
				return StageDomain, plan.Domain.To, err
			}
			recordStage(StageDomain, plan.Domain.To, false)
		}
		return 0, "", nil
	}

	if hasConfigStages && !deferStorageAfterWorkers {
		if stg, tgt, err := reconcileConfigStages(); err != nil {
			return failStage(stg, tgt, err)
		}
	}

	for _, rm := range plan.RemoveWorkers {
		var workerConn Host
		if rm.InDir && rm.HostReachable {
			if shortcutRemoveConn != nil {
				workerConn = shortcutRemoveConn
				shortcutRemoveConn = nil
			} else {
				emit(tell, Event{Kind: EventStepStart, Step: StepConnect, Label: "Connecting to " + rm.Node.Target})
				workerConn, err = r.dialNode(ctx, rm.Node)
				if err != nil {
					if ctx.Err() != nil {
						emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
						return failStage(StageRemoveWorker, rm.Name, err)
					}
					if !ex.unreachable {
						emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
						return failStage(StageRemoveWorker, rm.Name, fmt.Errorf("%w\nPass --unreachable to remove %s from %s anyway, leaving %s on it.", err, rm.Name, d.Cluster.Ref, ex.desired.Engine.Type))
					}
					emit(tell, Event{Kind: EventStepDone, Step: StepConnect})
					workerConn = nil
				} else {
					emit(tell, Event{Kind: EventStepDone, Step: StepConnect})
				}
			}
		}

		if withoutCP {
			if workerConn != nil {
				emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
				o, oerr := r.deps.Orchestrator(nil, OrchestratorSpec{
					Engine:             ex.desired.Engine,
					CertManagerVersion: ex.desired.Components.CertManager,
					ACME:               ex.desired.ACME,
					ControlPlane:       ex.cpState.PrivateAddress,
				})
				if oerr != nil {
					workerConn.Close()
					emit(tell, Event{Kind: EventStepFail, Step: StepUninstallNode, Err: oerr})
					return failStage(StageRemoveWorker, rm.Name, oerr)
				}
				err := r.uninstallNode(ctx, o, workerConn, rm.Node)
				workerConn.Close()
				if err != nil {
					emit(tell, Event{Kind: EventStepFail, Step: StepUninstallNode, Err: err})
					if ex.shortcut {
						return failStage(StageRemoveWorker, rm.Name, fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove --unreachable %s again", rm.Name, err, d.Cluster.Ref, rm.Name))
					}
					return failStage(StageRemoveWorker, rm.Name, fmt.Errorf("uninstalling from %s: %w", rm.Name, err))
				}
				emit(tell, Event{Kind: EventStepDone, Step: StepUninstallNode})
			} else {
				emit(tell, Event{Kind: EventWarn, WarningCode: WarnWithoutCPNodeLeftover, Subject: rm.Name, EngineType: ex.desired.Engine.Type})
			}
		} else {
			var (
				last           orchestrator.Step
				handledCleanly bool
			)
			if r.deps.NodeServer != nil {
				var srv NodeLifecycleClient
				srv, err = getNodeServer()
				if err == nil {
					if srv == nil {
						err = errors.New("node lifecycle client is unavailable")
					} else {
						err, last, handledCleanly = r.removeWorkerViaServer(ctx, tell, orch, srv, rm, workerConn, ex.unreachable, ex.loseVolumes)
						if err == nil {
							serverReachable = true
						}
					}
				}
			} else {
				var workerHost orchestrator.Host
				if workerConn != nil {
					workerHost = workerConn
				}
				err = r.runOrchStage(tell, StepRemoveNode, func(p func(orchestrator.Progress)) error {
					return orch.RemoveNode(ctx, rm.Name, workerHost, orchestrator.RemoveOptions{
						Unreachable: ex.unreachable,
						LoseVolumes: ex.loseVolumes,
					}, func(prog orchestrator.Progress) {
						if prog.Item == "" && prog.State == "" && prog.Outcome == orchestrator.Waiting {
							last = prog.Step
						}
						p(prog)
					})
				}, rm.Name)
			}
			if workerConn != nil {
				workerConn.Close()
			}
			var held *orchestrator.VolumesError
			switch {
			case errors.As(err, &held):
				return failStage(StageRemoveWorker, rm.Name, fmt.Errorf("%w; pass --lose-volumes to remove it anyway", err))
			case err != nil && last == orchestrator.Uninstalling && ex.shortcut:
				if ex.loseVolumes {
					return failStage(StageRemoveWorker, rm.Name, fmt.Errorf("%w; run mooctl -c %s cluster node-remove --lose-volumes %s again", err, d.Cluster.Ref, rm.Name))
				}
				return failStage(StageRemoveWorker, rm.Name, fmt.Errorf("%w; run mooctl -c %s cluster node-remove %s again", err, d.Cluster.Ref, rm.Name))
			case err != nil:
				return failStage(StageRemoveWorker, rm.Name, err)
			}
			switch {
			case handledCleanly:
			case rm.InDir && workerConn == nil:
				emit(tell, Event{Kind: EventWarn, WarningCode: WarnUnreachableNodeLeftover, Subject: rm.Name, EngineType: ex.desired.Engine.Type})
			case !rm.InDir:
				emit(tell, Event{Kind: EventWarn, WarningCode: WarnStrayNodeLeftover, Subject: rm.Name, EngineType: ex.desired.Engine.Type})
			}
		}

		if rm.InDir {
			if ex.shortcut {
				if _, declared := d.Cluster.Nodes[rm.Name]; declared {
					if err := d.RemoveDeclaredNode(rm.Name); err != nil {
						return failStage(StagePersistConfig, rm.Name, err)
					}
					recordStage(StagePersistConfig, rm.Name, false)
				}
			}
			delete(stateByName, rm.Name)
			if err := saveHostKeyPins(); err != nil {
				return failStage(StageRemoveWorker, rm.Name, err)
			}
			recordStage(StageRemoveWorker, rm.Name, true)
		} else {
			recordStage(StageRemoveWorker, rm.Name, false)
		}
	}

	if hasConfigStages && deferStorageAfterWorkers {
		if stg, tgt, err := reconcileConfigStages(); err != nil {
			return failStage(stg, tgt, err)
		}
	}

	if plan.RemoveCP != nil {
		rm := *plan.RemoveCP
		if withoutCP {
			emit(tell, Event{Kind: EventWarn, WarningCode: WarnWithoutCPNodeLeftover, Subject: rm.Name, EngineType: ex.desired.Engine.Type})
		} else {
			hadServerState := serverReachable || stateNow.FromServer
			if cpServerLock == nil && len(plan.RemoveWorkers) > 0 && r.deps.NodeServer != nil {
				if srv, serr := getNodeServer(); serr != nil {
					if orchestrator.IsLockLost(ctx, serr) {
						return failStage(StageRemoveControlPlane, rm.Name, orchestrator.ErrLockLost)
					}
					if ctx.Err() != nil {
						return failStage(StageRemoveControlPlane, rm.Name, context.Cause(ctx))
					}
					if !ex.unreachable || hadServerState {
						return failStage(StageRemoveControlPlane, rm.Name, serr)
					}
				} else if srv != nil {
					handle, defErr, lerr := acquireRemoveCPLock(ctx, srv, d.Cluster.Ref, ex.unreachable, hadServerState)
					if lerr != nil {
						return failStage(StageRemoveControlPlane, rm.Name, lerr)
					}
					if defErr != nil {
						if _, ok, sErr := srv.ClusterSnapshot(ctx); sErr == nil && ok {
							return failStage(StageRemoveControlPlane, rm.Name, defErr)
						}
					}
					if handle.Lost != nil || handle.Confirm != nil || handle.Release != nil || handle.Close != nil {
						h := handle
						cpServerLock = &h
						hadServerState = true
					}
					snapNow, snapOK, sErr := srv.ClusterSnapshot(ctx)
					if sErr != nil {
						if orchestrator.IsLockLost(ctx, sErr) {
							return failStage(StageRemoveControlPlane, rm.Name, orchestrator.ErrLockLost)
						}
						if ctx.Err() != nil {
							return failStage(StageRemoveControlPlane, rm.Name, context.Cause(ctx))
						}
						if !ex.unreachable || hadServerState {
							return failStage(StageRemoveControlPlane, rm.Name, sErr)
						}
					} else if !snapOK && hadServerState {
						return failStage(StageRemoveControlPlane, rm.Name, &ConcurrentChangeError{
							Ref:     d.Cluster.Ref,
							Subject: "state",
							Message: fmt.Sprintf("%s's server state is no longer available; run again", d.Cluster.Ref),
						})
					}
					liveNow, lerr := orch.Nodes(ctx)
					if lerr != nil {
						if orchestrator.IsLockLost(ctx, lerr) {
							return failStage(StageRemoveControlPlane, rm.Name, orchestrator.ErrLockLost)
						}
						if ctx.Err() != nil {
							return failStage(StageRemoveControlPlane, rm.Name, context.Cause(ctx))
						}
						if rm.OnCluster && (!ex.unreachable || hadServerState) {
							return failStage(StageRemoveControlPlane, rm.Name, lerr)
						}
					}
					if berr := CheckTeardownBlockers(d.Cluster.Ref, rm.Name, []Node{rm.Node}, liveNow, snapNow.PendingJoins, time.Now().UTC()); berr != nil {
						return failStage(StageRemoveControlPlane, rm.Name, berr)
					}
				}
			}
			if err := confirmClusterLock(ctx, cpServerLock); err != nil {
				return failStage(StageRemoveControlPlane, rm.Name, err)
			}
			emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
			if err := r.uninstallNode(ctx, orch, cpClient, rm.Node); err != nil {
				emit(tell, Event{Kind: EventStepFail, Step: StepUninstallNode, Err: err})
				if ex.shortcut {
					if ex.unreachable {
						return failStage(StageRemoveControlPlane, rm.Name, fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove --unreachable %s again", rm.Name, err, d.Cluster.Ref, rm.Name))
					}
					return failStage(StageRemoveControlPlane, rm.Name, fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove %s again", rm.Name, err, d.Cluster.Ref, rm.Name))
				}
				return failStage(StageRemoveControlPlane, rm.Name, fmt.Errorf("uninstalling from %s: %w", rm.Name, err))
			}
			cpUninstalled = true
			emit(tell, Event{Kind: EventStepDone, Step: StepUninstallNode})
		}
		if ex.shortcut {
			if _, declared := d.Cluster.Nodes[rm.Name]; declared {
				if err := d.RemoveDeclaredNode(rm.Name); err != nil {
					return failStage(StagePersistConfig, rm.Name, err)
				}
				recordStage(StagePersistConfig, rm.Name, false)
			}
		}
		if r.deps.HostKeys != nil {
			if err := r.deps.HostKeys.Remove(d.Cluster.Ref); err != nil {
				return failStage(StageRemoveControlPlane, rm.Name, err)
			}
		}
		recordStage(StageRemoveControlPlane, rm.Name, true)
	}

	commitPaths := slices.Clone(clusterCommitPaths)
	commitRes, err := tx.Commit(ctx, ex.commitMsg, commitPaths)
	out.CommitID = commitRes.CommitID
	out.PushErr = commitRes.PushErr
	if err != nil {
		if commitRes.CommitID != "" {
			out.Committed = true
		}
		return failStage(StageCommit, "commit", err)
	}
	out.Committed = true
	recordStage(StageCommit, "commit", false)
	return out, nil
}

func (r *Reconciler) runOrchStage(tell func(Event), step StepKind, fn func(func(orchestrator.Progress)) error, subject ...string) error {
	subj := ""
	if len(subject) > 0 {
		subj = subject[0]
	}
	err := fn(func(p orchestrator.Progress) {
		emit(tell, Event{
			Kind:     EventOrchProgress,
			Step:     step,
			OrchStep: p.Step,
			Subject:  subj,
			Item:     p.Item,
			State:    p.State,
			Outcome:  p.Outcome,
		})
	})
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: step, Subject: subj, Err: err})
	} else {
		emit(tell, Event{Kind: EventStepDone, Step: step, Subject: subj})
	}
	return err
}

func (r *Reconciler) addNode(
	ctx context.Context,
	tell func(Event),
	orch Orchestrator,
	host Host,
	node Node,
	preflight model.Node,
	versions ResolvedVersions,
	consoleTar, consoleAt string,
) (*model.RegistryTLS, string, error) {
	var regSetup RegistrySetup
	var nodeTLS *model.RegistryTLS
	var consoleVersion string
	if node.ControlPlane {
		var err error
		regSetup, err = r.deps.Registry.PrepareInstall(node.PrivateAddress)
		if err != nil {
			return nil, "", err
		}
		nodeTLS = regSetup.NodeTLS()
		preflight.RegistryTLS = nodeTLS.Clone()
	}
	added, uninstallingStarted, err := r.installNode(ctx, tell, orch, host, node, preflight, regSetup, versions)
	if err == nil && node.ControlPlane {
		var regTLS *model.ServerRegistryTLS
		if p, ok := regSetup.(serverRegistryProvider); ok {
			regTLS = p.ServerTLS(node.PrivateAddress)
		}
		if versions.Console.Track == ConsoleTrackOCI {
			err = r.runConsoleOCI(ctx, tell, orch, host, node, versions.Console.Version, versions.Console.Image, regTLS)
			if err == nil {
				consoleVersion = versions.Console.Version
			}
		} else {
			err = r.installConsoleTarball(ctx, tell, orch, regSetup, host, node, versions.Console.Version, consoleTar, regTLS)
			if err == nil {
				consoleVersion = versions.Console.Version
			}
		}
	}
	if err == nil && node.ControlPlane && consoleAt != "" {
		emit(tell, Event{Kind: EventStepStart, Step: StepRouteConsole, Label: "Adding the console's route at " + consoleAt})
		if err = orch.ServeConsoleAt(ctx, consoleAt); err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepRouteConsole, Err: err})
			err = fmt.Errorf("adding the console's route at %s: %w", consoleAt, err)
		} else {
			emit(tell, Event{Kind: EventStepDone, Step: StepRouteConsole})
		}
	}
	if err == nil {
		return nodeTLS, consoleVersion, nil
	}

	undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
	defer cancel()
	if !uninstallingStarted && (added || node.ControlPlane) {
		emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
		uninstallingStarted = true
	}
	failed := false
	if added {
		if uerr := orch.Uninstall(undo, host, modelNode(node)); uerr != nil {
			failed = true
			err = errors.Join(err, fmt.Errorf("uninstalling from %s: %w", node.Target, uerr))
		}
	}
	if node.ControlPlane {
		if uerr := r.uninstallControlPlaneExtras(undo, host); uerr != nil {
			failed = true
			err = errors.Join(err, fmt.Errorf("uninstalling from %s: %w", node.Target, uerr))
		}
	}
	if uninstallingStarted {
		if failed {
			emit(tell, Event{Kind: EventStepFail, Step: StepUninstallNode, Err: err})
		} else {
			emit(tell, Event{Kind: EventStepDone, Step: StepUninstallNode})
		}
	}
	return nil, "", err
}

func (r *Reconciler) installNode(
	ctx context.Context,
	tell func(Event),
	orch Orchestrator,
	host Host,
	node Node,
	preflight model.Node,
	regSetup RegistrySetup,
	versions ResolvedVersions,
) (added bool, uninstallingStarted bool, err error) {
	interrupted := ctx.Err
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	installing, stopReg := context.WithCancel(ctx)
	defer stopReg()
	regDone := make(chan error, 1)
	started := false

	var mu sync.Mutex
	var activeStep StepKind
	hasActive := false

	onOrch := func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		if p.Item != "" || p.State != "" {
			emit(tell, Event{
				Kind:     EventOrchProgress,
				Step:     activeStep,
				OrchStep: p.Step,
				Subject:  node.Name,
				Item:     p.Item,
				State:    p.State,
				Outcome:  p.Outcome,
			})
			return
		}
		switch p.Step {
		case orchestrator.Installing:
			if hasActive {
				emit(tell, Event{Kind: EventStepDone, Step: activeStep})
			}
			activeStep = StepInstallEngine
			hasActive = true
			emit(tell, Event{Kind: EventStepStart, Step: StepInstallEngine, Subject: node.Name, EngineType: versions.Engine.Type, ControlPlane: node.ControlPlane})
		case orchestrator.Starting:
			if !node.ControlPlane || started {
				return
			}
			started = true
			go func() {
				zerr := regSetup.Install(installing, host, node, versions.Zot)
				switch {
				case zerr == nil:
				case installing.Err() == nil:
					zerr = fmt.Errorf("installing zot: %w", zerr)
					cancel(zerr)
				case ctx.Err() != nil:
					zerr = context.Cause(ctx)
				default:
					zerr = nil
				}
				regDone <- zerr
			}()
		case orchestrator.WaitingForNode:
			if hasActive {
				emit(tell, Event{Kind: EventStepDone, Step: activeStep})
			}
			activeStep = StepWaitNodeReady
			hasActive = true
			emit(tell, Event{Kind: EventStepStart, Step: StepWaitNodeReady, Subject: node.Name, Label: "Waiting for " + node.Name + " to be Ready"})
		case orchestrator.Uninstalling:
			stopReg()
			if hasActive {
				emit(tell, Event{Kind: EventStepFail, Step: activeStep})
			}
			activeStep = StepUninstallNode
			hasActive = true
			uninstallingStarted = true
			emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
		}
	}

	err = orch.AddNode(ctx, host, preflight, onOrch)
	added = err == nil
	if hasActive && !uninstallingStarted {
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: activeStep, Err: err})
		} else {
			emit(tell, Event{Kind: EventStepDone, Step: activeStep})
		}
	}
	if !started {
		return added, uninstallingStarted, err
	}
	if err != nil {
		stopReg()
		if zerr := <-regDone; zerr != nil && !errors.Is(err, zerr) {
			err = errors.Join(err, zerr)
		}
		return added, uninstallingStarted, err
	}
	stepShown := false
	select {
	case err = <-regDone:
		if err != nil && interrupted() == nil {
			stepShown = true
			emit(tell, Event{Kind: EventStepStart, Step: StepInstallRegistry, Label: "Installing zot"})
		}
	case <-time.After(time.Second):
		stepShown = true
		emit(tell, Event{Kind: EventStepStart, Step: StepInstallRegistry, Label: "Installing zot"})
		err = <-regDone
	}
	if stepShown {
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepInstallRegistry, Err: err})
		} else {
			emit(tell, Event{Kind: EventStepDone, Step: StepInstallRegistry})
		}
	}
	return added, uninstallingStarted, err
}

type consolePusher interface {
	PushConsole(ctx context.Context, cp Host, node Node, tarballPath string, progress func(complete, total int64)) (digest, imageRef string, err error)
	TagConsoleLive(ctx context.Context, cp Host, node Node, digest string) error
}

type serverRegistryProvider interface {
	ServerTLS(cpAddr netip.Addr) *model.ServerRegistryTLS
}

type serverRegistryReader interface {
	ReadServerTLS(ctx context.Context, cp Host, cpAddr netip.Addr) (*model.ServerRegistryTLS, error)
}

func (r *Reconciler) installConsoleTarball(ctx context.Context, tell func(Event), orch Orchestrator, pusher consolePusher, cp Host, node Node, version, tarballPath string, regTLS *model.ServerRegistryTLS) error {
	emit(tell, Event{Kind: EventStepStart, Step: StepPushConsole, Label: "Pushing the console"})
	digest, imageRef, err := pusher.PushConsole(ctx, cp, node, tarballPath, func(complete, total int64) {
		emit(tell, Event{Kind: EventStepProgress, Step: StepPushConsole, Complete: complete, Total: total})
	})
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepPushConsole, Err: err})
		return err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepPushConsole})
	if err := r.runConsoleOCI(ctx, tell, orch, cp, node, version, imageRef, regTLS); err != nil {
		return err
	}
	return pusher.TagConsoleLive(ctx, cp, node, digest)
}

func (r *Reconciler) runConsoleOCI(ctx context.Context, tell func(Event), orch Orchestrator, cp Host, node Node, version, image string, regTLS *model.ServerRegistryTLS) error {
	if regTLS == nil && cp != nil {
		if reader, ok := r.deps.Registry.(serverRegistryReader); ok {
			loaded, err := reader.ReadServerTLS(ctx, cp, node.PrivateAddress)
			if err != nil {
				if orchestrator.IsLockLost(ctx, err) {
					return orchestrator.ErrLockLost
				}
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				return fmt.Errorf("reading registry credentials for server: %w", err)
			}
			regTLS = loaded
		}
	}
	addresses := consoleAddresses(node)
	return r.runOrchStage(tell, StepWaitConsoleReady, func(p func(orchestrator.Progress)) error {
		return orch.RunConsole(ctx, model.ConsoleSpec{Version: version, Image: image, Registry: regTLS}, addresses, p)
	})
}

func consoleAddresses(node Node) []netip.Addr {
	addresses := []netip.Addr{node.PrivateAddress}
	if node.PublicAddress.IsValid() {
		addresses = []netip.Addr{node.PublicAddress, node.PrivateAddress}
	}
	return addresses
}

func (r *Reconciler) uninstallNode(ctx context.Context, orch Orchestrator, host Host, n Node) error {
	err := orch.Uninstall(ctx, host, modelNode(n))
	if n.ControlPlane {
		if uerr := r.uninstallControlPlaneExtras(ctx, host); uerr != nil {
			err = errors.Join(err, uerr)
		}
	}
	return err
}

func (r *Reconciler) uninstallControlPlaneExtras(ctx context.Context, cp Host) error {
	err := r.deps.Registry.Uninstall(ctx, cp)
	if cerr := r.deps.Operations.ClearGeneration(ctx, cp); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return err
}

func (r *Reconciler) reconcileDomainStage(ctx context.Context, tell func(Event), orch Orchestrator, cpClient Host, dc *PlannedDomainChange) error {
	was, domain := dc.From, dc.To
	inStep := func(step StepKind, what string, do func() error) error {
		label := what
		if len(label) > 0 && label[0] >= 'a' && label[0] <= 'z' {
			label = string(label[0]-32) + label[1:]
		}
		emit(tell, Event{Kind: EventStepStart, Step: step, Label: label})
		if err := do(); err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: step, Err: err})
			return fmt.Errorf("%s: %w", what, err)
		}
		emit(tell, Event{Kind: EventStepDone, Step: step})
		return nil
	}

	if domain == "" {
		route := "removing the console's route at any name"
		if was != "" {
			route = "removing the console's route at " + clusterdir.ConsoleHost(was)
		}
		if err := inStep(StepRouteConsole, route, func() error { return orch.ServeConsoleAt(ctx, "") }); err != nil {
			return err
		}
		return inStep(StepRouteDefaultHosts, "removing the default hosts", func() error { return orch.ServeDefaultHostsUnder(ctx, "") })
	}

	host := clusterdir.ConsoleHost(domain)
	moved := false
	err := func() error {
		if err := inStep(StepRouteConsole, "adding the console's route at "+host, func() error { return orch.ServeConsoleAt(ctx, host) }); err != nil {
			return err
		}
		url := "https://" + host + "/console/login"
		emit(tell, Event{Kind: EventStepStart, Step: StepWaitConsoleLogin, Label: "Waiting for " + url + " to answer"})
		err := r.deps.ConsoleProbe.WaitForLogin(ctx, cpClient, host, dc.Resolved, func(werr error) {
			emit(tell, Event{Kind: EventStepState, Step: StepWaitConsoleLogin, State: werr.Error()})
		})
		if err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepWaitConsoleLogin, Err: err})
			return err
		}
		emit(tell, Event{Kind: EventStepDone, Step: StepWaitConsoleLogin})
		return inStep(StepRouteDefaultHosts, "serving the default hosts under "+domain, func() error {
			moved = true
			return orch.ServeDefaultHostsUnder(ctx, domain)
		})
	}()
	if err != nil {
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
		defer cancel()
		wasHost := ""
		moveConsole, moveHosts := "removing the console's route at "+host, "removing the default hosts"
		if was != "" {
			wasHost = clusterdir.ConsoleHost(was)
			moveConsole, moveHosts = "moving the console's route back to "+wasHost, "moving the default hosts back under "+was
		}
		if uerr := inStep(StepRouteConsole, moveConsole, func() error { return orch.ServeConsoleAt(undo, wasHost) }); uerr != nil {
			err = errors.Join(err, uerr)
		}
		if moved {
			if uerr := inStep(StepRouteDefaultHosts, moveHosts, func() error { return orch.ServeDefaultHostsUnder(undo, was) }); uerr != nil {
				err = errors.Join(err, uerr)
			}
		}
		return err
	}
	return nil
}

func sameHostKey(a, b ssh.PublicKey) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return bytes.Equal(a.Marshal(), b.Marshal())
}

func clusterNodeNames(ctx context.Context, orch Orchestrator) ([]string, error) {
	nodes, err := orch.Nodes(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("listing the cluster's nodes: %w", err)
	}
	names := make([]string, 0, len(nodes))
	for _, n := range nodes {
		names = append(names, n.Name)
	}
	return names, nil
}

func roleName(controlPlane bool) string {
	if controlPlane {
		return "control plane"
	}
	return "node"
}

func modelNode(n Node) model.Node {
	return model.Node{
		Name:           n.Name,
		ControlPlane:   n.ControlPlane,
		PrivateAddress: n.PrivateAddress,
		Interface:      n.Interface,
		PublicAddress:  n.PublicAddress,
		Architecture:   n.Architecture,
		MemoryMiB:      n.MemoryMiB,
	}
}

func modelNodesOf(nodes []Node) []model.Node {
	out := make([]model.Node, len(nodes))
	for i, n := range nodes {
		out[i] = modelNode(n)
	}
	return out
}
