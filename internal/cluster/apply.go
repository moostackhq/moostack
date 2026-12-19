package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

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
	if ex.storageSet != nil {
		out.TargetProvider = ex.storageSet.provider
		out.TargetBackend = ex.storageSet.targetBackend
		out.ProviderOnlyUpdate = ex.storageSet.providerOnlyUpdate
	}
	if ex.storageDefault != "" {
		out.TargetBackend = ex.storageDefault
	}
	if ex.storageRemove != nil {
		out.TargetProvider = ex.storageRemove.targetProvider
		out.TargetBackend = ex.storageRemove.name
		out.RemovedBackendOnly = ex.storageRemove.removeSingleBackend
		out.RemovedShorthand = !ex.storageRemove.forceProvider && len(ex.storageRemove.removedProvCfg.Backends) == 0
	}
	if plan.Domain != nil {
		out.DomainUnchanged = plan.Domain.Unchanged
		out.PreviousDomain = plan.Domain.From
		out.NewDomain = plan.Domain.To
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

	switch {
	case ex.hasCPState && !ex.withoutCP:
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
		lockTarget = LockTarget{Host: cpClient, CheckApplied: true}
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
		lockTarget = LockTarget{Host: cpClient, CheckApplied: false}
	default:
		lockTarget = LockTarget{Host: nil, CheckApplied: false}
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
	if err := sameControlPlane(d, ex.cpState, ex.hasCPState); err != nil {
		return out, err
	}
	if d.Cluster.Engine != plan.Engine {
		return out, &ConcurrentChangeError{
			Ref:     d.Cluster.Ref,
			Subject: "engine",
			Message: fmt.Sprintf("%s's engine changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
	}
	stateNow, hasStateNow, err := d.State()
	if err != nil {
		return out, err
	}
	if ex.operation == OpApply || ex.operation == OpNodeAdd || ex.operation == OpNodeRemove {
		if ex.hasPlannedState && hasStateNow {
			if stateNow.Engine != ex.plannedStateEngine || stateNow.Components != ex.plannedStateComponents || !maps.Equal(stateNow.Storage, ex.plannedStateStorage) {
				return out, &ConcurrentChangeError{
					Ref:     d.Cluster.Ref,
					Subject: "components",
					Message: fmt.Sprintf("%s's component state changed in the remote meanwhile; run again", d.Cluster.Ref),
				}
			}
		}
	}
	if ex.shortcut {
		if err := checkClusterVsStateDrift(d.Cluster, stateNow, hasStateNow); err != nil {
			return out, err
		}
	}
	if !ex.shortcut && !d.Cluster.Equal(ex.desired) {
		return out, &ConcurrentChangeError{
			Ref:     d.Cluster.Ref,
			Subject: "cluster",
			Message: fmt.Sprintf("%s changed in the remote meanwhile; run again", d.Cluster.Ref),
		}
	}

	switch ex.operation {
	case OpDomain:
		domain := plan.Domain.To
		was := ex.domainWas
		if d.Cluster.Domain != domain && d.Cluster.Domain != was {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: "domain",
				Message: fmt.Sprintf("%s's domain changed in the remote meanwhile; run %s again", d.Cluster.Ref, domainAgainCmd(d.Cluster.Ref, domain)),
			}
		}
		if d.Cluster.Domain == domain && !plan.Domain.Unchanged {
			plan.Domain.Unchanged = true
			out.DomainUnchanged = true
		}
	case OpStorageSet, OpStorageDefault, OpStorageRemove:
		if !d.Cluster.Storage.Equal(ex.beforeCluster.Storage) || !maps.Equal(stateNow.Storage, ex.plannedStateStorage) {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: "storage",
				Message: fmt.Sprintf("%s's storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref),
			}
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

	stateByName := make(map[string]clusterdir.Node, len(stateNow.Nodes))
	for _, n := range stateNow.Nodes {
		stateByName[n.Name] = n
	}
	for _, tu := range plan.TargetUpdates {
		n, ok := stateByName[tu.Name]
		if !ok || n.Target != tu.OldTarget || !sameHostKey(n.HostKey, tu.HostKey) {
			return out, &ConcurrentChangeError{
				Ref:     d.Cluster.Ref,
				Subject: tu.Name,
				Message: fmt.Sprintf("%s on %s changed in the remote meanwhile; run again", tu.Name, d.Cluster.Ref),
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
				Message: fmt.Sprintf("%s on %s changed in the remote meanwhile; run again", rm.Name, d.Cluster.Ref),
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
				Message: fmt.Sprintf("%s on %s changed in the remote meanwhile; run again", plan.RemoveCP.Name, d.Cluster.Ref),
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

	cpAddr := ex.cpState.PrivateAddress
	if plan.AddCP != nil {
		cpAddr = plan.AddCP.Node.PrivateAddress
	}
	var orch Orchestrator
	if !ex.withoutCP {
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

	if ex.operation == OpStorageSet {
		if err := checkStorageCapabilities(orch.Capabilities().StorageProviders, ex.desired.Storage); err != nil {
			return out, err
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

	if ex.hasCPState && !ex.withoutCP {
		switch ex.operation {
		case OpDomain, OpStorageSet, OpStorageDefault, OpStorageRemove:
			liveNow, err := orch.ClusterState(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return out, context.Cause(ctx)
				}
				return out, fmt.Errorf("reading cluster state: %w", err)
			}
			if err := checkLiveDrift(d.Cluster, stateNow, hasStateNow, liveNow, orch.Capabilities().StorageProviders, ex.driftPolicy); err != nil {
				return out, err
			}
			if ex.operation == OpStorageSet && (plan.Storage == nil || !plan.Storage.NeedsReconcile) {
				recheckPlan, rerr := buildStoragePlan(ex.desired.Storage, ex.storageSet.desiredCfg, orch.Capabilities().StorageProviders, d.Cluster.Storage.EffectiveDefault(), liveNow, true)
				if rerr != nil {
					return out, rerr
				}
				if recheckPlan != nil && recheckPlan.NeedsReconcile {
					return out, &ConcurrentChangeError{
						Ref:     d.Cluster.Ref,
						Subject: "storage",
						Message: fmt.Sprintf("%s's storage state changed on the cluster meanwhile; run again", d.Cluster.Ref),
					}
				}
			}
			if ex.operation == OpStorageRemove {
				sr := ex.storageRemove
				if liveProv, ok := findStorageState(liveNow.Storage, sr.targetProvider); ok {
					if sr.removeSingleBackend {
						if lb, found := findStorageBackendState(liveProv, sr.name); found {
							if inUse := backendInUseRefs(lb); len(inUse) > 0 {
								return out, &StorageInUseError{Kind: "backend", Name: sr.name, InUseBy: inUse}
							}
						}
					} else if inUse := providerInUseRefs(liveProv); len(inUse) > 0 {
						return out, &StorageInUseError{Kind: "provider", Name: sr.targetProvider, InUseBy: inUse}
					}
				}
			}
		default:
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
							Message: fmt.Sprintf("%s on %s changed in the remote meanwhile; run again", rm.Name, d.Cluster.Ref),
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
	if plan.AddCP == nil && len(plan.AddWorkers) > 0 && r.deps.NodeServer == nil {
		workerRegistryTLS, err = r.deps.Registry.ReadNodeTLS(ctx, cpClient)
		if err != nil {
			return out, err
		}
	}

	var (
		nodeSrv        NodeLifecycleClient
		cleanupNodeSrv func()
	)
	defer func() {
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

	doneChecking()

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
		if err := d.WriteNode(stNode); err != nil {
			return failStage(StageTargetUpdate, tu.Name, err)
		}
		stateByName[tu.Name] = stNode
		if srv, serr := getNodeServer(); serr == nil && srv != nil {
			_ = srv.SyncNodeSSH(ctx, tu.Name, tu.NewTarget, marshalSSHHostKey(tu.HostKey))
		}
		recordStage(StageTargetUpdate, tu.Name, true)
	}

	var recordOn Host
	if ex.hasCPState && !ex.withoutCP {
		recordOn = cpClient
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
		if err := d.UpdateState(func(s *clusterdir.State) error {
			s.Engine = plan.Versions.Engine
			s.Components.Server = consoleVersion
			s.Components.Zot = plan.Versions.Zot
			s.Components.CertManager = plan.Versions.CertManager
			for i := range s.Nodes {
				if s.Nodes[i].Name == node.Name {
					s.Nodes[i] = node
					return nil
				}
			}
			s.Nodes = append(s.Nodes, node)
			return nil
		}); err != nil {
			return failStage(StageAddControlPlane, node.Name, err)
		}
		stateByName[node.Name] = node
		out.Checkpointed = true
		recordOn = cpClient
		if len(plan.AddWorkers) > 0 || plan.ACME != nil || plan.Storage != nil || plan.Features != nil || plan.Domain != nil {
			orch, err = r.deps.Orchestrator(cpClient, OrchestratorSpec{
				Engine:             plan.Versions.Engine,
				CertManagerVersion: plan.Versions.CertManager,
				ACME:               ex.desired.ACME,
				ControlPlane:       node.PrivateAddress,
			})
			if err != nil {
				return failStage(StageAddControlPlane, node.Name, err)
			}
		}
		if srv, serr := getNodeServer(); serr == nil && srv != nil {
			_ = srv.SyncNodeSSH(ctx, node.Name, node.Target, marshalSSHHostKey(node.HostKey))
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
		if err := d.WriteNode(node); err != nil {
			return failStage(StageAddWorker, node.Name, err)
		}
		stateByName[node.Name] = node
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

	if plan.Console != nil {
		to := plan.Console.To
		if to.Track == ConsoleTrackTarball {
			err = r.installConsoleTarball(ctx, tell, orch, r.deps.Registry, cpClient, ex.cpState, to.Version, consoleTar, nil)
			cleanupConsoleTar()
			if err != nil {
				return failStage(StageConsole, "server", err)
			}
		} else {
			if err := r.runConsoleOCI(ctx, tell, orch, cpClient, ex.cpState, to.Version, to.Image, nil); err != nil {
				return failStage(StageConsole, "server", err)
			}
		}
		if err := d.UpdateState(func(s *clusterdir.State) error {
			s.Components.Server = to.Version
			return nil
		}); err != nil {
			return failStage(StageConsole, "server", err)
		}
		recordStage(StageConsole, "server", true)
	}
	if orch != nil && plan.RemoveCP == nil && !ex.shortcut && (plan.BackfillAppExec || plan.Console != nil || plan.AddCP != nil) {
		if plan.Console == nil && tell != nil {
			tell(Event{Kind: EventStepStart, Step: StepWaitConsoleReady, Label: "Updating app exec permissions"})
		}
		if err := orch.BackfillAppExecAccess(ctx); err != nil {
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

	if plan.ACME != nil && !plan.ACME.PrivateOnly {
		curNodes, err := d.Nodes()
		if err != nil {
			return failStage(StageACME, "acme", err)
		}
		err = r.runOrchStage(tell, StepReconcileACME, func(p func(orchestrator.Progress)) error {
			return orch.ReconcileACME(ctx, plan.ACME.To, modelNodesOf(curNodes), p)
		})
		if err != nil {
			return failStage(StageACME, "acme", err)
		}
		recordStage(StageACME, "acme", false)
	}

	deferStorageAfterWorkers := plan.Storage != nil && plan.Storage.NeedsReconcile && len(plan.RemoveWorkers) > 0 && ex.unreachable
	updateStorageState := func() (bool, error) {
		switch ex.operation {
		case OpStorageSet:
			if ex.storageSet.wantVer != "" && stateNow.Storage[ex.storageSet.provider] != ex.storageSet.wantVer {
				err := d.UpdateState(func(s *clusterdir.State) error {
					if s.Storage == nil {
						s.Storage = map[string]string{}
					}
					s.Storage[ex.storageSet.provider] = ex.storageSet.wantVer
					return nil
				})
				return err == nil, err
			}
			return false, nil
		case OpStorageRemove:
			if !ex.storageRemove.removeSingleBackend {
				if _, had := stateNow.Storage[ex.storageRemove.targetProvider]; !had {
					return false, nil
				}
				err := d.UpdateState(func(s *clusterdir.State) error {
					delete(s.Storage, ex.storageRemove.targetProvider)
					return nil
				})
				if err == nil {
					delete(stateNow.Storage, ex.storageRemove.targetProvider)
				}
				return err == nil, err
			}
			return false, nil
		default:
			if maps.Equal(stateNow.Storage, plan.Versions.Storage) {
				return false, nil
			}
			err := d.UpdateState(func(s *clusterdir.State) error {
				if len(plan.Versions.Storage) > 0 {
					s.Storage = maps.Clone(plan.Versions.Storage)
				} else {
					s.Storage = nil
				}
				return nil
			})
			if err == nil {
				stateNow.Storage = maps.Clone(plan.Versions.Storage)
			}
			return err == nil, err
		}
	}

	if plan.Storage != nil && plan.Storage.NeedsReconcile && !deferStorageAfterWorkers {
		err := r.runOrchStage(tell, StepReconcileStorage, func(p func(orchestrator.Progress)) error {
			return orch.ReconcileStorage(ctx, plan.Storage.Config, p)
		})
		if err != nil {
			return failStage(StageStorage, "storage", err)
		}
		cpUpdated := false
		if ex.operation != OpStorageRemove {
			cpUpdated, err = updateStorageState()
			if err != nil {
				return failStage(StageStorage, "storage", err)
			}
		}
		recordStage(StageStorage, "storage", cpUpdated)
	} else if ex.operation == OpStorageSet && ex.storageSet.wantVer != "" && stateNow.Storage[ex.storageSet.provider] != ex.storageSet.wantVer {
		cpUpdated, err := updateStorageState()
		if err != nil {
			return failStage(StageStorage, ex.storageSet.provider, err)
		}
		recordStage(StageStorage, ex.storageSet.provider, cpUpdated)
	}

	if plan.Features != nil {
		err := r.runOrchStage(tell, StepReconcileFeatures, func(p func(orchestrator.Progress)) error {
			return orch.ReconcileFeatures(ctx, plan.Features.To, p)
		})
		if err != nil {
			return failStage(StageFeatures, "features", err)
		}
		wantMetricsVer := ""
		if plan.Features.To.MetricsServer {
			wantMetricsVer = plan.Versions.MetricsServer
		}
		cpUpdated := false
		if stateNow.Components.MetricsServer != wantMetricsVer {
			if err := d.UpdateState(func(s *clusterdir.State) error {
				s.Components.MetricsServer = wantMetricsVer
				return nil
			}); err != nil {
				return failStage(StageFeatures, "features", err)
			}
			stateNow.Components.MetricsServer = wantMetricsVer
			cpUpdated = true
		}
		recordStage(StageFeatures, "features", cpUpdated)
	}

	if plan.Domain != nil {
		if err := r.reconcileDomainStage(ctx, tell, orch, cpClient, d, plan.Domain, ex.shortcut); err != nil {
			return failStage(StageDomain, plan.Domain.To, err)
		}
		recordStage(StageDomain, plan.Domain.To, false)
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

		if ex.withoutCP {
			if workerConn != nil {
				emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
				o, oerr := r.deps.Orchestrator(nil, OrchestratorSpec{
					Engine:             ex.desired.Engine,
					CertManagerVersion: ex.desired.Components.CertManager,
					ACME:               ex.desired.ACME,
					ControlPlane:       ex.cpState.PrivateAddress,
				})
				if oerr != nil {
					emit(tell, Event{Kind: EventStepFail, Step: StepUninstallNode, Err: oerr})
					workerConn.Close()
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
			var last orchestrator.Step
			var err error
			var handledCleanly bool
			if r.deps.NodeServer != nil {
				var srv NodeLifecycleClient
				srv, err = getNodeServer()
				if err == nil {
					if srv == nil {
						err = errors.New("node lifecycle client is unavailable")
					} else {
						err, last, handledCleanly = r.removeWorkerViaServer(ctx, tell, orch, srv, rm, workerConn, ex.unreachable, ex.loseVolumes)
					}
				}
			} else {
				var on orchestrator.Host
				if workerConn != nil {
					on = workerConn
				}
				err = r.runOrchStage(tell, StepRemoveNode, func(p func(orchestrator.Progress)) error {
					return orch.RemoveNode(ctx, rm.Name, on, orchestrator.RemoveOptions{
						LoseVolumes: ex.loseVolumes,
						Unreachable: rm.InDir && workerConn == nil,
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
			if err := d.RemoveNode(rm.Name); err != nil {
				return failStage(StageRemoveWorker, rm.Name, err)
			}
			delete(stateByName, rm.Name)
			recordStage(StageRemoveWorker, rm.Name, true)
		} else {
			recordStage(StageRemoveWorker, rm.Name, false)
		}
	}

	if deferStorageAfterWorkers {
		err := r.runOrchStage(tell, StepReconcileStorage, func(p func(orchestrator.Progress)) error {
			return orch.ReconcileStorage(ctx, plan.Storage.Config, p)
		})
		if err != nil {
			return failStage(StageStorage, "storage", err)
		}
		cpUpdated, err := updateStorageState()
		if err != nil {
			return failStage(StageStorage, "storage", err)
		}
		recordStage(StageStorage, "storage", cpUpdated)
	}

	if plan.RemoveCP != nil {
		rm := *plan.RemoveCP
		if ex.withoutCP {
			var host Host
			if rm.HostReachable {
				emit(tell, Event{Kind: EventStepStart, Step: StepConnect, Label: "Connecting to " + rm.Node.Target})
				host, err = r.dialNode(ctx, rm.Node)
				if err != nil {
					if ctx.Err() != nil {
						emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
						return failStage(StageRemoveControlPlane, rm.Name, err)
					}
					emit(tell, Event{Kind: EventStepDone, Step: StepConnect})
					host = nil
				} else {
					emit(tell, Event{Kind: EventStepDone, Step: StepConnect})
				}
			}
			if host != nil {
				o, oerr := r.deps.Orchestrator(nil, OrchestratorSpec{
					Engine:             ex.desired.Engine,
					CertManagerVersion: ex.desired.Components.CertManager,
					ACME:               ex.desired.ACME,
					ControlPlane:       ex.cpState.PrivateAddress,
				})
				if oerr != nil {
					host.Close()
					return failStage(StageRemoveControlPlane, rm.Name, oerr)
				}
				emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
				err := r.uninstallNode(ctx, o, host, rm.Node)
				host.Close()
				if err != nil {
					emit(tell, Event{Kind: EventStepFail, Step: StepUninstallNode, Err: err})
					if ex.shortcut {
						return failStage(StageRemoveControlPlane, rm.Name, fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove --unreachable %s again", rm.Name, err, d.Cluster.Ref, rm.Name))
					}
					return failStage(StageRemoveControlPlane, rm.Name, fmt.Errorf("uninstalling from %s: %w", rm.Name, err))
				}
				emit(tell, Event{Kind: EventStepDone, Step: StepUninstallNode})
			} else {
				emit(tell, Event{Kind: EventWarn, WarningCode: WarnWithoutCPNodeLeftover, Subject: rm.Name, EngineType: ex.desired.Engine.Type})
			}
		} else {
			emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
			if err := r.uninstallNode(ctx, orch, cpClient, rm.Node); err != nil {
				emit(tell, Event{Kind: EventStepFail, Step: StepUninstallNode, Err: err})
				if ex.shortcut {
					return failStage(StageRemoveControlPlane, rm.Name, fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove %s again", rm.Name, err, d.Cluster.Ref, rm.Name))
				}
				return failStage(StageRemoveControlPlane, rm.Name, fmt.Errorf("uninstalling from %s: %w", rm.Name, err))
			}
			emit(tell, Event{Kind: EventStepDone, Step: StepUninstallNode})
		}
		recordOn = nil
		if ex.shortcut {
			if _, declared := d.Cluster.Nodes[rm.Name]; declared {
				if err := d.RemoveDeclaredNode(rm.Name); err != nil {
					return failStage(StagePersistConfig, rm.Name, err)
				}
				recordStage(StagePersistConfig, rm.Name, false)
			}
		}
		if err := d.RemoveNode(rm.Name); err != nil {
			return failStage(StageRemoveControlPlane, rm.Name, err)
		}
		recordStage(StageRemoveControlPlane, rm.Name, true)
	}

	if ex.syncComponents && plan.RemoveCP == nil {
		if err := d.UpdateState(func(s *clusterdir.State) error {
			if ex.desired.Features.MetricsServer {
				s.Components.MetricsServer = plan.Versions.MetricsServer
			} else {
				s.Components.MetricsServer = ""
			}
			if len(plan.Versions.Storage) > 0 {
				s.Storage = maps.Clone(plan.Versions.Storage)
			} else {
				s.Storage = nil
			}
			return nil
		}); err != nil {
			return failStage(StageSyncState, "state", err)
		}
		recordStage(StageSyncState, "state", true)
	}

	commitPaths := slices.Clone(clusterCommitPaths)

	switch ex.operation {
	case OpStorageSet:
		if len(ex.secretWrites) > 0 {
			if !ex.secretSnapshot.Exists {
				relPath, err := ex.secretCreator.CreateAndSave(d.Path, ex.secretWrites)
				if err != nil {
					return failStage(StagePersistConfig, "secrets", err)
				}
				out.CreatedSecretStore = true
				out.SecretStoreRel = relPath
				commitPaths = append(commitPaths, relPath)
			} else {
				for _, sk := range slices.Sorted(maps.Keys(ex.secretWrites)) {
					if err := ex.unlockedStore.Put(sk, ex.secretWrites[sk]); err != nil {
						return failStage(StagePersistConfig, "secrets", err)
					}
				}
				if err := ex.unlockedStore.Save(); err != nil {
					return failStage(StagePersistConfig, "secrets", err)
				}
				commitPaths = append(commitPaths, ex.secretSnapshot.RelPath)
			}
		}
		ss := ex.storageSet
		liveSpec, ok := storageProviderSpecByName(orch.Capabilities().StorageProviders, ss.provider)
		if !ok {
			return failStage(StagePersistConfig, ss.provider, fmt.Errorf("storage provider %q isn't supported by this cluster engine", ss.provider))
		}
		defaultBackend := ""
		if ss.makeDefault {
			defaultBackend = ss.targetBackend
		}
		switch {
		case !ss.hasExisting && !ss.backendSet:
			if err := d.SetStorageProvider(ss.provider, clusterdir.StorageProviderEdit{
				Credentials:     ss.credRefs,
				ProviderOptions: ss.provOpts,
				BackendOptions:  ss.backOpts,
			}, liveSpec, defaultBackend); err != nil {
				return failStage(StagePersistConfig, ss.provider, err)
			}
		case !ss.hasExisting && ss.backendSet:
			if err := d.SetStorageProvider(ss.provider, clusterdir.StorageProviderEdit{
				Credentials:     ss.credRefs,
				ProviderOptions: ss.provOpts,
				Backends:        map[string]map[string]string{ss.targetBackend: ss.backOpts},
			}, liveSpec, defaultBackend); err != nil {
				return failStage(StagePersistConfig, ss.provider, err)
			}
		case ss.hasExisting && !ss.backendSet && len(ss.existing.Backends) == 0:
			if err := d.SetStorageProvider(ss.provider, clusterdir.StorageProviderEdit{
				Credentials:     ss.credRefs,
				ProviderOptions: ss.provOpts,
				BackendOptions:  ss.backOpts,
			}, liveSpec, defaultBackend); err != nil {
				return failStage(StagePersistConfig, ss.provider, err)
			}
		case ss.hasExisting && !ss.backendSet && len(ss.existing.Backends) > 0:
			if err := d.SetStorageProvider(ss.provider, clusterdir.StorageProviderEdit{
				Credentials:     ss.credRefs,
				ProviderOptions: ss.provOpts,
			}, liveSpec, defaultBackend); err != nil {
				return failStage(StagePersistConfig, ss.provider, err)
			}
		case ss.hasExisting && ss.backendSet:
			edit := clusterdir.StorageProviderEdit{
				Credentials:     ss.credRefs,
				ProviderOptions: ss.provOpts,
			}
			if len(ss.existing.Backends) == 0 {
				edit.BackendOptions = rawBackendOptions(ss.existing, ss.provider, liveSpec)
			}
			if err := d.SetStorageProvider(ss.provider, edit, liveSpec, ""); err != nil {
				return failStage(StagePersistConfig, ss.provider, err)
			}
			if err := d.SetStorageBackend(ss.provider, ss.targetBackend, ss.backOpts, liveSpec, ss.makeDefault); err != nil {
				return failStage(StagePersistConfig, ss.targetBackend, err)
			}
		}
		recordStage(StagePersistConfig, ss.provider, false)

	case OpStorageDefault:
		if err := d.SetStorageDefault(ex.storageDefault); err != nil {
			return failStage(StagePersistConfig, ex.storageDefault, err)
		}
		recordStage(StagePersistConfig, ex.storageDefault, false)

	case OpStorageRemove:
		sr := ex.storageRemove
		storeRel := "secrets/cluster.enc.yaml"
		if r.deps.Secrets != nil {
			if snap, serr := r.deps.Secrets.Snapshot(d.Path, d.Cluster.Ref); serr == nil && snap.RelPath != "" {
				storeRel = snap.RelPath
			}
		}
		out.SecretStoreRel = storeRel
		if sr.removeSingleBackend {
			if err := d.RemoveStorageBackend(sr.targetProvider, sr.name); err != nil {
				return failStage(StagePersistConfig, sr.name, err)
			}
		} else {
			if err := d.RemoveStorageProvider(sr.targetProvider); err != nil {
				return failStage(StagePersistConfig, sr.targetProvider, err)
			}
			if _, had := stateNow.Storage[sr.targetProvider]; had {
				if _, err := updateStorageState(); err != nil {
					return failStage(StageStorage, sr.targetProvider, err)
				}
				out.Checkpointed = true
			}
			remainingSecrets := sr.wantStorage.SecretNames()
			for _, sk := range sr.removedProvCfg.SecretNames() {
				if !slices.Contains(remainingSecrets, sk) {
					out.LeftoverSecrets = append(out.LeftoverSecrets, sk)
				}
			}
		}
		recordStage(StagePersistConfig, sr.name, false)
	}

	commitRes, err := tx.Commit(ctx, ex.commitMsg, recordOn, commitPaths)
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
	node clusterdir.Node,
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
	node clusterdir.Node,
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
	PushConsole(ctx context.Context, cp Host, node clusterdir.Node, tarballPath string, progress func(complete, total int64)) (digest, imageRef string, err error)
	TagConsoleLive(ctx context.Context, cp Host, node clusterdir.Node, digest string) error
}

type serverRegistryProvider interface {
	ServerTLS(cpAddr netip.Addr) *model.ServerRegistryTLS
}

type serverRegistryReader interface {
	ReadServerTLS(ctx context.Context, cp Host, cpAddr netip.Addr) (*model.ServerRegistryTLS, error)
}

func (r *Reconciler) installConsoleTarball(ctx context.Context, tell func(Event), orch Orchestrator, pusher consolePusher, cp Host, node clusterdir.Node, version, tarballPath string, regTLS *model.ServerRegistryTLS) error {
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

func (r *Reconciler) runConsoleOCI(ctx context.Context, tell func(Event), orch Orchestrator, cp Host, node clusterdir.Node, version, image string, regTLS *model.ServerRegistryTLS) error {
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

func consoleAddresses(node clusterdir.Node) []netip.Addr {
	addresses := []netip.Addr{node.PrivateAddress}
	if node.PublicAddress.IsValid() {
		addresses = []netip.Addr{node.PublicAddress, node.PrivateAddress}
	}
	return addresses
}

func (r *Reconciler) uninstallNode(ctx context.Context, orch Orchestrator, host Host, n clusterdir.Node) error {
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

func (r *Reconciler) reconcileDomainStage(ctx context.Context, tell func(Event), orch Orchestrator, cpClient Host, d *clusterdir.Dir, dc *PlannedDomainChange, patchCluster bool) error {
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

	if dc.Unchanged || domain == "" {
		if domain == "" {
			route := "removing the console's route at any name"
			if was != "" {
				route = "removing the console's route at " + clusterdir.ConsoleHost(was)
			}
			if err := inStep(StepRouteConsole, route, func() error { return orch.ServeConsoleAt(ctx, "") }); err != nil {
				if patchCluster {
					return fmt.Errorf("%w; run %s again", err, domainAgainCmd(d.Cluster.Ref, domain))
				}
				return err
			}
			if err := inStep(StepRouteDefaultHosts, "removing the default hosts", func() error { return orch.ServeDefaultHostsUnder(ctx, "") }); err != nil {
				if patchCluster {
					return fmt.Errorf("%w; run %s again", err, domainAgainCmd(d.Cluster.Ref, domain))
				}
				return err
			}
		} else {
			host := clusterdir.ConsoleHost(domain)
			if err := inStep(StepRouteConsole, "adding the console's route at "+host, func() error { return orch.ServeConsoleAt(ctx, host) }); err != nil {
				if patchCluster {
					return fmt.Errorf("%w; run %s again", err, domainAgainCmd(d.Cluster.Ref, domain))
				}
				return err
			}
			if err := inStep(StepRouteDefaultHosts, "serving the default hosts under "+domain, func() error { return orch.ServeDefaultHostsUnder(ctx, domain) }); err != nil {
				if patchCluster {
					return fmt.Errorf("%w; run %s again", err, domainAgainCmd(d.Cluster.Ref, domain))
				}
				return err
			}
		}
		if patchCluster && !dc.Unchanged {
			if err := d.SetDomain(""); err != nil {
				return fmt.Errorf("%w; run %s again", err, domainAgainCmd(d.Cluster.Ref, domain))
			}
		}
		return nil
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
		err = inStep(StepRouteDefaultHosts, "serving the default hosts under "+domain, func() error {
			moved = true
			return orch.ServeDefaultHostsUnder(ctx, domain)
		})
		if err != nil {
			return err
		}
		if patchCluster {
			return d.SetDomain(domain)
		}
		return nil
	}()
	if err != nil {
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
		defer cancel()
		wasHost, rerun := "", domainAgainCmd(d.Cluster.Ref, domain)
		moveConsole, moveHosts := "removing the console's route at "+host, "removing the default hosts"
		if was != "" {
			wasHost, rerun = clusterdir.ConsoleHost(was), domainAgainCmd(d.Cluster.Ref, was)
			moveConsole, moveHosts = "moving the console's route back to "+wasHost, "moving the default hosts back under "+was
		}
		if uerr := inStep(StepRouteConsole, moveConsole, func() error { return orch.ServeConsoleAt(undo, wasHost) }); uerr != nil {
			if patchCluster {
				err = errors.Join(err, fmt.Errorf("%w; run %s again", uerr, rerun))
			} else {
				err = errors.Join(err, uerr)
			}
		}
		if moved {
			if uerr := inStep(StepRouteDefaultHosts, moveHosts, func() error { return orch.ServeDefaultHostsUnder(undo, was) }); uerr != nil {
				if patchCluster {
					err = errors.Join(err, fmt.Errorf("%w; run %s again", uerr, rerun))
				} else {
					err = errors.Join(err, uerr)
				}
			}
		}
		return err
	}
	return nil
}

func domainAgainCmd(ref, domain string) string {
	if domain == "" {
		return "mooctl -c " + ref + " cluster domain --remove"
	}
	return "mooctl -c " + ref + " cluster domain " + domain
}

func sameControlPlane(d *clusterdir.Dir, want clusterdir.Node, wantHas bool) error {
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	same := !ok && !wantHas ||
		ok && wantHas && cp.Name == want.Name && cp.Target == want.Target && cp.PrivateAddress == want.PrivateAddress && cp.Architecture == want.Architecture && sameHostKey(cp.HostKey, want.HostKey)
	if !same {
		return errors.New("the cluster's control plane changed in the remote meanwhile; run again")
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

func modelNode(n clusterdir.Node) model.Node {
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

func modelNodesOf(nodes []clusterdir.Node) []model.Node {
	out := make([]model.Node, len(nodes))
	for i, n := range nodes {
		out[i] = modelNode(n)
	}
	return out
}
