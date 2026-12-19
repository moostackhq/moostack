package cluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

var clusterCommitPaths = []string{
	"cluster.yaml",
	"cluster.yml",
	"cluster.state.yaml",
	"cluster.state.yml",
}

func isClusterFile(rel string) bool {
	return slices.Contains(clusterCommitPaths, rel)
}

type planExec struct {
	dir                    string
	operation              OperationKind
	shortcut               bool
	explicitName           bool
	unreachable            bool
	loseVolumes            bool
	desired                clusterdir.Cluster
	beforeCluster          clusterdir.Cluster
	cpState                clusterdir.Node
	hasCPState             bool
	withoutCP              bool
	hasPlannedState        bool
	plannedStateEngine     clusterdir.Engine
	plannedStateComponents clusterdir.Components
	plannedStateStorage    map[string]string
	driftPolicy            driftPolicy
	syncComponents         bool
	commitMsg              string
	applyStepKind          StepKind
	applyStepLabel         string

	secretSnapshot      SecretSnapshot
	checkSecretSnapshot bool
	secretWrites        map[string]string
	unlockedStore       UnlockedSecretStore
	secretCreator       SecretStoreCreator

	chosenNodeName string

	domainWas string

	storageSet     *storageSetExec
	storageDefault string
	storageRemove  *storageRemoveExec
}

type storageSetExec struct {
	provider           string
	targetBackend      string
	backendSet         bool
	hasExisting        bool
	existing           clusterdir.StorageProviderConfig
	providerOnlyUpdate bool
	makeDefault        bool
	provOpts           map[string]string
	backOpts           map[string]string
	credRefs           map[string]string
	wantVer            string
	desiredCfg         model.StorageConfig
}

type storageRemoveExec struct {
	name                string
	targetProvider      string
	removeSingleBackend bool
	forceProvider       bool
	removedProvCfg      clusterdir.StorageProviderConfig
	wantStorage         clusterdir.Storage
}

func (r *Reconciler) Plan(ctx context.Context, dir string, tell func(Event), opts ...PlanOption) (*Plan, error) {
	var cfg planOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return r.planDeclarativeOrNode(ctx, dir, OpApply, cfg, nil, tell)
}

func (r *Reconciler) PlanChange(ctx context.Context, dir string, change Change, tell func(Event)) (*Plan, error) {
	if change == nil {
		return nil, errors.New("cluster: change is required")
	}
	switch c := change.(type) {
	case NodeAdd:
		return r.planDeclarativeOrNode(ctx, dir, OpNodeAdd, planOptions{}, &c, tell)
	case *NodeAdd:
		if c == nil {
			return nil, ErrInvalidPlan
		}
		v := *c
		return r.planDeclarativeOrNode(ctx, dir, OpNodeAdd, planOptions{}, &v, tell)
	case NodeRemove:
		return r.planDeclarativeOrNode(ctx, dir, OpNodeRemove, planOptions{
			unreachable: c.Unreachable,
			loseVolumes: c.LoseVolumes,
		}, &c, tell)
	case *NodeRemove:
		if c == nil {
			return nil, ErrInvalidPlan
		}
		v := *c
		return r.planDeclarativeOrNode(ctx, dir, OpNodeRemove, planOptions{
			unreachable: v.Unreachable,
			loseVolumes: v.LoseVolumes,
		}, &v, tell)
	case DomainSet:
		return r.planDomain(ctx, dir, c, tell)
	case *DomainSet:
		if c == nil {
			return nil, ErrInvalidPlan
		}
		return r.planDomain(ctx, dir, *c, tell)
	case StorageSet:
		return r.planStorageSet(ctx, dir, c, tell)
	case *StorageSet:
		if c == nil {
			return nil, ErrInvalidPlan
		}
		return r.planStorageSet(ctx, dir, *c, tell)
	case StorageDefault:
		return r.planStorageDefault(ctx, dir, c, tell)
	case *StorageDefault:
		if c == nil {
			return nil, ErrInvalidPlan
		}
		return r.planStorageDefault(ctx, dir, *c, tell)
	case StorageRemove:
		return r.planStorageRemove(ctx, dir, c, tell)
	case *StorageRemove:
		if c == nil {
			return nil, ErrInvalidPlan
		}
		return r.planStorageRemove(ctx, dir, *c, tell)
	default:
		return nil, fmt.Errorf("cluster: unsupported change %T", change)
	}
}

func (r *Reconciler) checkGitTree(ctx context.Context, dir, ref string, allowClusterFiles bool) (bool, error) {
	dirty, err := r.deps.Operations.DirtyFiles(ctx, dir)
	if err != nil {
		return false, err
	}
	if len(dirty) == 0 {
		return false, nil
	}
	var unrelated, clusterDirty []string
	for _, f := range dirty {
		if isClusterFile(f) {
			clusterDirty = append(clusterDirty, f)
		} else {
			unrelated = append(unrelated, f)
		}
	}
	if len(unrelated) > 0 {
		return false, fmt.Errorf("the cluster directory %s has unrelated uncommitted changes (%s); commit or remove them first", dir, strings.Join(unrelated, ", "))
	}
	if !allowClusterFiles && len(clusterDirty) > 0 {
		return false, fmt.Errorf("the cluster directory %s has uncommitted edits (%s); run mooctl -c %s cluster apply first", dir, strings.Join(clusterDirty, ", "), ref)
	}
	return len(clusterDirty) > 0, nil
}

func (r *Reconciler) checkExpectedRef(ctx context.Context, dir string, c clusterdir.Cluster) error {
	expectedRef := r.deps.Operations.ExpectedRef(ctx, dir)
	if expectedRef != "" && c.Ref != expectedRef {
		return fmt.Errorf("cluster.yaml ref %q cannot be changed away from the cluster directory's ref %q", c.Ref, expectedRef)
	}
	return nil
}

func (r *Reconciler) planDeclarativeOrNode(
	ctx context.Context,
	dir string,
	op OperationKind,
	cfg planOptions,
	nodeChange any,
	tell func(Event),
) (*Plan, error) {
	shortcut := op != OpApply
	d, err := clusterdir.Open(dir)
	if err != nil {
		return nil, err
	}
	state, hasState, err := d.State()
	if err != nil {
		return nil, err
	}

	var connectStepLabel string
	var connectStep StepKind
	var explicitName bool
	var removeName string
	var strayRemove string
	var chosenNodeName string
	var commitMsg string

	switch op {
	case OpApply:
		connectStep = StepInspect
		connectStepLabel = "Inspecting " + d.Cluster.Ref
		commitMsg = "cluster apply"
	case OpNodeAdd:
		na := nodeChange.(*NodeAdd)
		explicitName = na.Name != ""
		chosenNodeName = na.Name
		if _, err := r.checkGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
			return nil, err
		}
		if err := checkClusterVsStateDrift(d.Cluster, state, hasState); err != nil {
			return nil, err
		}
		if err := notANode(d.Cluster.Ref, state.Nodes, na.Target); err != nil {
			return nil, err
		}
		connectStep = StepConnect
		connectStepLabel = "Connecting to " + na.Target + " for " + d.Cluster.Ref
	case OpNodeRemove:
		nr := nodeChange.(*NodeRemove)
		removeName = nr.Name
		_, hasCP, err := d.ControlPlane()
		if err != nil {
			return nil, err
		}
		if !hasCP && len(state.Nodes) > 0 {
			return nil, fmt.Errorf("cluster %s's directory has nodes but no control plane", d.Cluster.Ref)
		}
		if _, err := r.checkGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
			return nil, err
		}
		if err := checkClusterVsStateDrift(d.Cluster, state, hasState); err != nil {
			return nil, err
		}
		if !hasCP {
			return nil, fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, nr.Name)
		}
		emit(tell, Event{Kind: EventSay, Message: fmt.Sprintf("Removing %s from %s", nr.Name, d.Cluster.Ref)})
		connectStep = StepConnect
		connectStepLabel = "Connecting to " + d.Cluster.Ref
		commitMsg = "node-remove " + nr.Name
	}

	stateDirty, err := r.checkGitTree(ctx, d.Path, d.Cluster.Ref, !shortcut)
	if err != nil {
		return nil, err
	}

	connectingEnded := false
	emit(tell, Event{Kind: EventStepStart, Step: connectStep, Label: connectStepLabel})
	failConnecting := func() {
		if !connectingEnded {
			emit(tell, Event{Kind: EventStepFail, Step: connectStep})
			connectingEnded = true
		}
	}
	doneConnecting := func() {
		if !connectingEnded {
			emit(tell, Event{Kind: EventStepDone, Step: connectStep})
			connectingEnded = true
		}
	}
	defer failConnecting()

	if !cfg.dryRun {
		if err := r.deps.Operations.Sync(ctx, d.Path); err != nil {
			return nil, err
		}
		if d, err = clusterdir.Open(d.Path); err != nil {
			return nil, err
		}
		if stateDirty, err = r.checkGitTree(ctx, d.Path, d.Cluster.Ref, !shortcut); err != nil {
			return nil, err
		}
	}

	if err := r.checkExpectedRef(ctx, d.Path, d.Cluster); err != nil {
		return nil, err
	}

	state, hasState, err = d.State()
	if err != nil {
		return nil, err
	}
	if shortcut {
		if err := checkClusterVsStateDrift(d.Cluster, state, hasState); err != nil {
			return nil, err
		}
	}

	ref := d.Cluster.Ref
	stateByName := make(map[string]clusterdir.Node, len(state.Nodes))
	var stateCP clusterdir.Node
	hasStateCP := false
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
		if n.ControlPlane {
			stateCP = n
			hasStateCP = true
		}
	}
	if hasState && !hasStateCP && len(state.Nodes) > 0 {
		return nil, fmt.Errorf("cluster %s's directory has nodes but no control plane", ref)
	}

	if _, err := r.deps.Orchestrator(nil, OrchestratorSpec{Engine: d.Cluster.Engine}); err != nil {
		return nil, err
	}
	versions, err := ResolveVersions(r.deps.Build, d.Cluster, state, hasState)
	if err != nil {
		return nil, err
	}

	var cpClient Host
	var liveNodes []model.NodeState
	var liveNodeNames []string
	var liveState model.ClusterState
	hasLiveState := false
	withoutCP := false
	var cpTargetUpdate *PlannedTargetUpdate

	if hasStateCP {
		cpTarget := stateCP.Target
		if !shortcut {
			if declCP, ok := d.Cluster.Nodes[stateCP.Name]; ok && declCP.Target != "" && declCP.Target != stateCP.Target {
				cpTarget = declCP.Target
				cpTargetUpdate = &PlannedTargetUpdate{
					Name:         stateCP.Name,
					ControlPlane: true,
					OldTarget:    stateCP.Target,
					NewTarget:    declCP.Target,
					HostKey:      stateCP.HostKey,
				}
			}
		}
		cpClient, _, err = r.deps.Hosts.Dial(ctx, cpTarget, stateCP.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			if cpTargetUpdate != nil && errors.Is(err, ErrHostKeyMismatch) {
				return nil, fmt.Errorf(
					"node %s: target %s SSH host key does not match pinned host_key in %s: %w",
					stateCP.Name, cpTarget, clusterdir.StateFileName, err,
				)
			}
			if cfg.unreachable && r.canProceedWithoutCP(ctx, d.Path, d.Cluster, state, shortcut, removeName) {
				withoutCP = true
				cpTargetUpdate = nil
			} else {
				if shortcut {
					if removeName != "" {
						if _, inDir := findNode(state.Nodes, removeName); inDir {
							return nil, fmt.Errorf(
								"%s: %s: %w\nPass --unreachable to remove nodes from %s without the control plane.",
								ref, stateCP.Name, err, ref,
							)
						}
						return nil, fmt.Errorf("%s: %s: %w", ref, stateCP.Name, err)
					}
					return nil, fmt.Errorf(
						"%s: %s: %w\nIf %s is gone from %s, remove it with mooctl -c %s cluster node-remove --unreachable %s.",
						ref, stateCP.Name, err, stateCP.Name, ref, ref, stateCP.Name,
					)
				}
				return nil, fmt.Errorf("%s: %s: %w", ref, stateCP.Name, err)
			}
		} else {
			defer cpClient.Close()
		}
	}

	var orch Orchestrator
	if cpClient != nil {
		orch, err = r.deps.Orchestrator(cpClient, OrchestratorSpec{
			Engine:             versions.Engine,
			CertManagerVersion: versions.CertManager,
			ACME:               d.Cluster.ACME,
			ControlPlane:       stateCP.PrivateAddress,
		})
		if err != nil {
			return nil, err
		}
		removingLastCP := len(state.Nodes) == 1 && (len(d.Cluster.Nodes) == 0 || (shortcut && removeName == stateCP.Name))
		liveNodes, err = orch.Nodes(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			if !removingLastCP {
				return nil, fmt.Errorf("listing the cluster's nodes: %w", err)
			}
		} else {
			for _, ln := range liveNodes {
				liveNodeNames = append(liveNodeNames, ln.Name)
			}
			liveState, err = orch.ClusterState(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return nil, context.Cause(ctx)
				}
				if !removingLastCP {
					return nil, fmt.Errorf("reading cluster state: %w", err)
				}
			} else {
				hasLiveState = true
			}
		}
	} else if !withoutCP {
		orch, err = r.deps.Orchestrator(nil, OrchestratorSpec{
			Engine:             versions.Engine,
			CertManagerVersion: versions.CertManager,
			ACME:               d.Cluster.ACME,
		})
		if err != nil {
			return nil, err
		}
	}

	policy := driftPolicy{allowStorageNotReady: cfg.unreachable}
	if shortcut && hasLiveState {
		specs := r.storageSpecs(orch, d.Cluster)
		if err := checkLiveDrift(d.Cluster, state, hasState, liveState, specs, policy); err != nil {
			return nil, err
		}
	}

	desired := d.Cluster
	switch op {
	case OpNodeAdd:
		na := nodeChange.(*NodeAdd)
		if err := notANode(ref, state.Nodes, na.Target); err != nil {
			return nil, err
		}
		hasCP := slices.ContainsFunc(state.Nodes, func(n clusterdir.Node) bool { return n.ControlPlane })
		nodeName := na.Name
		if nodeName == "" {
			nodeName = freeName(state.Nodes, d.Cluster.Nodes, liveNodeNames)
		} else if slices.Contains(liveNodeNames, nodeName) && !slices.ContainsFunc(state.Nodes, func(n clusterdir.Node) bool { return n.Name == nodeName }) {
			return nil, &StrayNodeCollisionError{Ref: ref, Node: nodeName}
		}
		for _, n := range state.Nodes {
			if n.Name == nodeName {
				return nil, fmt.Errorf("cluster %s has a node %s already; choose another name with --name", ref, nodeName)
			}
		}
		decl := clusterdir.DeclaredNode{
			Target:         na.Target,
			ControlPlane:   !hasCP,
			PrivateAddress: na.PrivateAddress,
		}
		if err := d.ValidateDeclaredNode(nodeName, decl); err != nil {
			return nil, err
		}
		desired.Nodes = maps.Clone(d.Cluster.Nodes)
		if desired.Nodes == nil {
			desired.Nodes = map[string]clusterdir.DeclaredNode{}
		}
		desired.Nodes[nodeName] = decl
		chosenNodeName = nodeName
		commitMsg = "node-add " + nodeName

	case OpNodeRemove:
		nr := nodeChange.(*NodeRemove)
		n, inDir := findNode(state.Nodes, nr.Name)
		onCluster := slices.Contains(liveNodeNames, nr.Name)
		if !inDir && !onCluster {
			return nil, fmt.Errorf("cluster %s has no node %s", ref, nr.Name)
		}
		if !inDir && onCluster {
			strayRemove = nr.Name
		} else {
			if n.ControlPlane {
				if withoutCP && len(state.Nodes) > 1 {
					return nil, fmt.Errorf("%s is %s's control plane, which goes last; remove the other %s first, with --unreachable", nr.Name, ref, plural(len(state.Nodes)-1, "node"))
				}
				if others := otherNodes(state.Nodes, liveNodeNames, nr.Name); len(others) > 0 {
					return nil, fmt.Errorf("%s is %s's control plane, which goes last; remove %s first", nr.Name, ref, strings.Join(others, ", "))
				}
			}
			desired.Nodes = maps.Clone(d.Cluster.Nodes)
			delete(desired.Nodes, nr.Name)
		}
	}

	if shortcut {
		versions, err = ResolveVersions(r.deps.Build, desired, state, hasState)
		if err != nil {
			return nil, err
		}
	}

	var desiredCPName string
	hasDesiredCP := false
	for name, decl := range desired.Nodes {
		if decl.ControlPlane {
			desiredCPName = name
			hasDesiredCP = true
			break
		}
	}

	if hasStateCP {
		if hasDesiredCP && desiredCPName != stateCP.Name {
			if _, inState := stateByName[desiredCPName]; inState {
				return nil, fmt.Errorf("cannot swap control_plane: true from %s to %s in place", stateCP.Name, desiredCPName)
			}
			return nil, fmt.Errorf("cannot replace control plane %s with %s while cluster is provisioned; remove existing nodes first", stateCP.Name, desiredCPName)
		}
		if !hasDesiredCP && len(desired.Nodes) > 0 {
			others := sortedMapKeys(desired.Nodes)
			return nil, fmt.Errorf("%s is %s's control plane, which goes last; remove %s first", stateCP.Name, ref, strings.Join(others, ", "))
		}
	}

	for _, name := range sortedMapKeys(desired.Nodes) {
		decl := desired.Nodes[name]
		stNode, ok := stateByName[name]
		if !ok {
			continue
		}
		if decl.ControlPlane != stNode.ControlPlane {
			return nil, fmt.Errorf("cannot change control_plane on provisioned node %s", name)
		}
		if decl.PrivateAddress.IsValid() && decl.PrivateAddress != stNode.PrivateAddress {
			return nil, fmt.Errorf("cannot change private_address on provisioned node %s from %s to %s", name, stNode.PrivateAddress, decl.PrivateAddress)
		}
	}

	if orch != nil && desired.Features.MetricsServer {
		if !orch.Capabilities().MetricsServer {
			return nil, errors.New("metrics-server isn't supported by this cluster engine")
		}
	}
	storageSpecs := r.storageSpecs(orch, desired)
	if err := checkStorageCapabilities(storageSpecs, desired.Storage); err != nil {
		return nil, err
	}
	if err := checkResolvedStorageVersions(desired.Storage, versions.Storage, storageSpecs); err != nil {
		return nil, err
	}

	plan := &Plan{
		Ref:        ref,
		Engine:     desired.Engine,
		Versions:   versions,
		CPName:     desiredCPName,
		Operation:  op,
		DryRun:     cfg.dryRun,
		StateDirty: stateDirty,
		exec: &planExec{
			dir:                    d.Path,
			operation:              op,
			shortcut:               shortcut,
			explicitName:           explicitName,
			unreachable:            cfg.unreachable,
			loseVolumes:            cfg.loseVolumes,
			desired:                desired,
			beforeCluster:          d.Cluster,
			cpState:                stateCP,
			hasCPState:             hasStateCP,
			withoutCP:              withoutCP,
			hasPlannedState:        hasState,
			plannedStateEngine:     state.Engine,
			plannedStateComponents: state.Components,
			plannedStateStorage:    maps.Clone(state.Storage),
			driftPolicy:            policy,
			commitMsg:              commitMsg,
			applyStepKind:          StepCheck,
			applyStepLabel:         "Checking " + ref,
			chosenNodeName:         chosenNodeName,
		},
	}

	liveSet := make(map[string]bool, len(liveNodeNames))
	for _, n := range liveNodeNames {
		liveSet[n] = true
	}

	if hasLiveState {
		for _, name := range sortedMapKeys(desired.Nodes) {
			_, inState := stateByName[name]
			if inState && !liveSet[name] {
				return nil, fmt.Errorf(
					"node %s is in cluster.yaml and %s but is missing from the live cluster; remove it from cluster.yaml and apply before re-adding it",
					name, clusterdir.StateFileName,
				)
			}
			if !inState && liveSet[name] {
				decl := desired.Nodes[name]
				if decl.Target == "" && !decl.ControlPlane {
					continue
				}
				return nil, &StrayNodeCollisionError{Ref: ref, Node: name}
			}
		}
	}

	var strayNodes []string
	for _, name := range liveNodeNames {
		_, inDesired := desired.Nodes[name]
		_, inState := stateByName[name]
		if !inDesired && !inState {
			strayNodes = append(strayNodes, name)
		}
	}
	slices.SortFunc(strayNodes, clusterdir.CompareNames)

	removingCP := hasStateCP && !hasDesiredCP
	if removingCP {
		if len(strayNodes) > 0 {
			return nil, fmt.Errorf("%s is %s's control plane, which goes last; remove %s first", stateCP.Name, ref, strings.Join(strayNodes, ", "))
		}
		if withoutCP && len(state.Nodes) > 1 && shortcut {
			return nil, fmt.Errorf("%s is %s's control plane, which goes last; remove the other %s first, with --unreachable", stateCP.Name, ref, plural(len(state.Nodes)-1, "node"))
		}
	}

	if cpTargetUpdate != nil {
		for _, other := range state.Nodes {
			if other.Name != stateCP.Name && other.Target == cpTargetUpdate.NewTarget {
				return nil, fmt.Errorf(
					"node %s: target %s is currently used by provisioned node %s; apply the removal or target change in two steps",
					stateCP.Name, cpTargetUpdate.NewTarget, other.Name,
				)
			}
		}
		plan.TargetUpdates = append(plan.TargetUpdates, *cpTargetUpdate)
	}
	for _, name := range sortedMapKeys(desired.Nodes) {
		decl := desired.Nodes[name]
		stNode, ok := stateByName[name]
		if !ok || stNode.ControlPlane || decl.Target == "" || decl.Target == stNode.Target {
			continue
		}
		for _, other := range state.Nodes {
			if other.Name != name && other.Target == decl.Target {
				return nil, fmt.Errorf(
					"node %s: target %s is currently used by provisioned node %s; apply the removal or target change in two steps",
					name, decl.Target, other.Name,
				)
			}
		}
		conn, _, err := r.deps.Hosts.Dial(ctx, decl.Target, stNode.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			if errors.Is(err, ErrHostKeyMismatch) {
				return nil, fmt.Errorf(
					"node %s: target %s SSH host key does not match pinned host_key in %s: %w",
					name, decl.Target, clusterdir.StateFileName, err,
				)
			}
			return nil, fmt.Errorf("node %s: %w", name, err)
		}
		conn.Close()
		plan.TargetUpdates = append(plan.TargetUpdates, PlannedTargetUpdate{
			Name:         name,
			ControlPlane: false,
			OldTarget:    stNode.Target,
			NewTarget:    decl.Target,
			HostKey:      stNode.HostKey,
		})
	}

	var newNodeNames []string
	for name := range desired.Nodes {
		if _, inState := stateByName[name]; !inState {
			decl := desired.Nodes[name]
			if hasLiveState && liveSet[name] && decl.Target == "" && !decl.ControlPlane {
				continue
			}
			newNodeNames = append(newNodeNames, name)
		}
	}
	slices.SortFunc(newNodeNames, func(a, b string) int {
		if desired.Nodes[a].ControlPlane != desired.Nodes[b].ControlPlane {
			if desired.Nodes[a].ControlPlane {
				return -1
			}
			return 1
		}
		return clusterdir.CompareNames(a, b)
	})

	for _, name := range newNodeNames {
		decl := desired.Nodes[name]
		if decl.Target == "" {
			return nil, fmt.Errorf("node %s: target is required to provision a new node over SSH (set nodes.%s.target in cluster.yaml)", name, name)
		}
		for _, other := range state.Nodes {
			if other.Target != "" && other.Target == decl.Target {
				return nil, fmt.Errorf(
					"node %s: target %s is currently used by provisioned node %s; remove %s first before reusing its target",
					name, decl.Target, other.Name, other.Name,
				)
			}
		}
		host, key, err := r.deps.Hosts.Dial(ctx, decl.Target, nil)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, err
		}
		preflightOrch := orch
		if preflightOrch == nil {
			preflightOrch, err = r.deps.Orchestrator(nil, OrchestratorSpec{
				Engine:             versions.Engine,
				CertManagerVersion: versions.CertManager,
				ACME:               desired.ACME,
			})
			if err != nil {
				host.Close()
				return nil, err
			}
		}
		found, err := preflightOrch.Preflight(ctx, host, orchestrator.NodeRequest{
			Name:           name,
			ControlPlane:   decl.ControlPlane,
			PrivateAddress: decl.PrivateAddress,
		})
		host.Close()
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, fmt.Errorf("%s: %w", decl.Target, err)
		}
		n := clusterdir.Node{
			Name:           name,
			Target:         decl.Target,
			ControlPlane:   decl.ControlPlane,
			HostKey:        key,
			PrivateAddress: found.PrivateAddress,
			Interface:      found.Interface,
			PublicAddress:  found.PublicAddress,
			Architecture:   found.Architecture,
			MemoryMiB:      found.MemoryMiB,
		}
		pa := PlannedNodeAdd{
			Node:        n,
			Declared:    decl,
			Preflight:   found,
			Fingerprint: ssh.FingerprintSHA256(key),
		}
		if decl.ControlPlane {
			plan.AddCP = &pa
		} else {
			plan.AddWorkers = append(plan.AddWorkers, pa)
		}
	}

	var removeWorkerNames []string
	for _, stNode := range state.Nodes {
		if _, keep := desired.Nodes[stNode.Name]; keep {
			continue
		}
		if !stNode.ControlPlane {
			removeWorkerNames = append(removeWorkerNames, stNode.Name)
		}
	}
	slices.SortFunc(removeWorkerNames, clusterdir.CompareNames)

	for _, name := range removeWorkerNames {
		stNode := stateByName[name]
		hostReachable := false
		if h, err := r.dialNode(ctx, stNode); err != nil {
			if ctx.Err() != nil {
				return nil, err
			}
			if !cfg.unreachable {
				return nil, fmt.Errorf(
					"%w\nPass --unreachable to remove %s from %s anyway, leaving %s on it.",
					err, name, ref, desired.Engine.Type,
				)
			}
		} else {
			hostReachable = true
			h.Close()
		}
		plan.RemoveWorkers = append(plan.RemoveWorkers, PlannedNodeRemove{
			Name:          name,
			ControlPlane:  false,
			Node:          stNode,
			InDir:         true,
			OnCluster:     liveSet[name],
			WithoutCP:     withoutCP,
			HostReachable: hostReachable,
			LoseVolumes:   cfg.loseVolumes,
		})
	}

	if strayRemove != "" {
		if !liveSet[strayRemove] {
			return nil, fmt.Errorf("cluster %s has no node %s", ref, strayRemove)
		}
		plan.RemoveWorkers = append(plan.RemoveWorkers, PlannedNodeRemove{
			Name:        strayRemove,
			InDir:       false,
			OnCluster:   true,
			LoseVolumes: cfg.loseVolumes,
		})
	}

	if removingCP {
		hostReachable := !withoutCP
		if withoutCP {
			if h, err := r.dialNode(ctx, stateCP); err != nil {
				if ctx.Err() != nil {
					return nil, err
				}
			} else {
				hostReachable = true
				h.Close()
			}
		}
		plan.RemoveCP = &PlannedNodeRemove{
			Name:          stateCP.Name,
			ControlPlane:  true,
			Node:          stateCP,
			InDir:         true,
			OnCluster:     liveSet[stateCP.Name],
			LastNode:      true,
			WithoutCP:     withoutCP,
			HostReachable: hostReachable,
			LoseVolumes:   cfg.loseVolumes,
		}
		plan.Warnings = append(plan.Warnings, fmt.Sprintf(
			"%s is %s's last node; removing it deletes %s and everything running on the cluster.",
			stateCP.Name, ref, desired.Engine.Type,
		))
	}

	for _, stray := range strayNodes {
		if stray == strayRemove {
			continue
		}
		plan.Warnings = append(plan.Warnings, fmt.Sprintf(
			"stray node %s is on %s but not in cluster.yaml or %s; remove it with mooctl -c %s cluster node-remove %s",
			stray, ref, clusterdir.StateFileName, ref, stray,
		))
	}

	var projectedNodes []clusterdir.Node
	for _, stNode := range state.Nodes {
		if _, keep := desired.Nodes[stNode.Name]; keep {
			projectedNodes = append(projectedNodes, stNode)
		}
	}
	if plan.AddCP != nil {
		projectedNodes = append(projectedNodes, plan.AddCP.Node)
	}
	for _, w := range plan.AddWorkers {
		projectedNodes = append(projectedNodes, w.Node)
	}

	if hasDesiredCP && !withoutCP {
		if plan.AddCP == nil && hasLiveState && !shortcut {
			wantConsole := versions.Console
			liveConsole := liveState.Console
			stateConsole := state.Components.Server
			if desired.Components.Server == "" && stateConsole != "" && strings.HasPrefix(liveConsole.Image, DefaultConsoleImageRepo+":") && (!IsTarballConsoleVersion(stateConsole) || liveConsole.Image == ConsoleImageRef(stateConsole)) {
				wantConsole = ResolvedConsole{
					Track:   ConsoleTrackOCI,
					Version: stateConsole,
					Image:   ConsoleImageRef(stateConsole),
				}
			}
			if desired.Components.Server != "" {
				liveDiff := liveConsole.Image != wantConsole.Image || !SameLiveComponentVersion(liveConsole.Version, wantConsole.Version)
				stateDiff := stateConsole != wantConsole.Version
				if liveDiff || stateDiff {
					plan.Console = &PlannedConsoleChange{From: liveConsole, To: wantConsole}
				}
			} else if stateConsole != "" && wantConsole.Image != "" {
				if liveConsole.Image != wantConsole.Image || !SameLiveComponentVersion(liveConsole.Version, wantConsole.Version) {
					plan.Console = &PlannedConsoleChange{From: liveConsole, To: wantConsole}
				}
			} else if stateConsole != "" && wantConsole.Track == ConsoleTrackTarball {
				if ConsoleLiveDrifted(desired, state, liveState) {
					if r.deps.Build.Info.Channel == buildinfo.ChannelEdge || r.deps.Build.ReleaseURLSet || r.deps.Build.ReleaseURL != "" {
						relURL, err := ConsoleReleaseURL(r.deps.Build)
						if err != nil {
							return nil, err
						}
						wantConsole.ReleaseURL = relURL
						plan.Console = &PlannedConsoleChange{From: liveConsole, To: wantConsole}
					} else {
						return nil, fmt.Errorf(
							"component server on %s is missing or drifted (%s); set MOOCTL_RELEASE_URL or set components.server in cluster.yaml and run mooctl -c %s cluster apply",
							ref, stateConsole, ref,
						)
					}
				}
			}
		}

		hadPublic := HasPublicAddress(state.Nodes)
		willHavePublic := HasPublicAddress(projectedNodes)
		wantACME := toModelACME(desired.ACME)
		if (plan.AddCP == nil && hasLiveState) || (plan.AddCP != nil && !plan.AddCP.Node.PublicAddress.IsValid() && willHavePublic) {
			if willHavePublic && (plan.AddCP != nil || !hadPublic || liveState.ACME != wantACME) {
				fromACME := model.ACMEConfig{}
				if plan.AddCP == nil {
					fromACME = liveState.ACME
				}
				plan.ACME = &PlannedACMEChange{From: fromACME, To: wantACME}
			} else if !willHavePublic {
				if headCluster, ok := r.deps.Operations.HeadCluster(ctx, d.Path); ok && headCluster.ACME != desired.ACME {
					plan.ACME = &PlannedACMEChange{
						From:        toModelACME(headCluster.ACME),
						To:          wantACME,
						PrivateOnly: true,
					}
				}
			}
		}

		if !shortcut {
			doneConnecting()
			desiredCfg, snap, err := resolveClusterStorageSecrets(r.deps.Secrets, d.Path, ref, desired.Storage, versions.Storage, storageSpecs)
			if err != nil {
				return nil, err
			}
			if snap.Path != "" {
				plan.exec.secretSnapshot = snap
				plan.exec.checkSecretSnapshot = true
			}
			fromDefault := "local"
			if plan.AddCP == nil {
				if headCluster, ok := r.deps.Operations.HeadCluster(ctx, d.Path); ok {
					fromDefault = headCluster.Storage.EffectiveDefault()
				}
			}
			sp, err := buildStoragePlan(desired.Storage, desiredCfg, storageSpecs, fromDefault, liveState, plan.AddCP == nil && hasLiveState)
			if err != nil {
				return nil, err
			}
			if sp != nil {
				plan.Storage = sp
			}
		}

		if !shortcut || plan.AddCP != nil {
			wantFeatures := toModelFeatures(desired.Features, versions.MetricsServer)
			liveFeatures := model.ClusterFeatures{}
			if plan.AddCP == nil && hasLiveState {
				liveFeatures = liveState.Features
			}
			featuresChanged := wantFeatures.MetricsServer != liveFeatures.MetricsServer
			if !featuresChanged && wantFeatures.MetricsServer {
				if liveFeatures.MetricsServerVersion != wantFeatures.MetricsServerVersion {
					featuresChanged = true
				} else if desired.Components.MetricsServer != "" && state.Components.MetricsServer != versions.MetricsServer {
					featuresChanged = true
				}
			}
			if featuresChanged {
				plan.Features = &PlannedFeaturesChange{From: liveFeatures, To: wantFeatures}
			}
		}

		if plan.AddCP == nil && hasState && hasLiveState && !shortcut {
			msNeedSync := (!desired.Features.MetricsServer && state.Components.MetricsServer != "") ||
				(desired.Features.MetricsServer && versions.MetricsServer != "" && state.Components.MetricsServer != versions.MetricsServer)
			storageNeedSync := !maps.Equal(state.Storage, versions.Storage)
			if msNeedSync || storageNeedSync {
				plan.exec.syncComponents = true
				plan.StateDirty = true
			}
		}

		liveDomain := ""
		if plan.AddCP == nil && hasLiveState {
			liveDomain = liveState.Domain
		}
		if !shortcut && desired.Domain != liveDomain {
			doneConnecting()
			var resolved []netip.Addr
			if desired.Domain != "" {
				var warn string
				resolved, warn, err = lookupDomain(ctx, r.deps.DNS, desired.Domain, projectedNodes, tell)
				if err != nil {
					return nil, err
				}
				if warn != "" {
					plan.Warnings = append(plan.Warnings, warn)
				}
			}
			plan.Domain = &PlannedDomainChange{
				From:     liveDomain,
				To:       desired.Domain,
				Resolved: resolved,
				Nodes:    projectedNodes,
			}
		}
		if !shortcut && hasLiveState && liveState.AppExecAccessIncomplete && plan.RemoveCP == nil {
			plan.BackfillAppExec = true
		}
	}

	doneConnecting()

	return plan, nil
}

func (r *Reconciler) planDomain(ctx context.Context, dir string, change DomainSet, tell func(Event)) (*Plan, error) {
	domain := change.Domain
	if domain != "" {
		if err := clusterdir.CheckDomain(domain); err != nil {
			return nil, err
		}
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		return nil, err
	}
	if _, err := r.checkGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return nil, err
	}
	if err := r.checkExpectedRef(ctx, d.Path, d.Cluster); err != nil {
		return nil, err
	}
	state, hasState, err := d.State()
	if err != nil {
		return nil, err
	}
	if err := checkClusterVsStateDrift(d.Cluster, state, hasState); err != nil {
		return nil, err
	}
	was := d.Cluster.Domain
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}
	nodes := state.Nodes
	var resolved []netip.Addr
	var warnings []string
	switch {
	case domain == "" && was == "":
		emit(tell, Event{Kind: EventSay, Message: fmt.Sprintf("Removing the domain of %s", d.Cluster.Ref)})
	case domain == "":
		emit(tell, Event{Kind: EventSay, Message: fmt.Sprintf("Removing the domain %s from %s", was, d.Cluster.Ref)})
	case domain == was:
		emit(tell, Event{Kind: EventSay, Message: fmt.Sprintf("Giving %s the domain %s", d.Cluster.Ref, domain)})
	default:
		if was == "" {
			emit(tell, Event{Kind: EventSay, Message: fmt.Sprintf("Giving %s the domain %s", d.Cluster.Ref, domain)})
		} else {
			emit(tell, Event{Kind: EventSay, Message: fmt.Sprintf("Moving %s from the domain %s to %s", d.Cluster.Ref, was, domain)})
		}
		var warn string
		resolved, warn, err = lookupDomain(ctx, r.deps.DNS, domain, nodes, tell)
		if err != nil {
			return nil, err
		}
		if warn != "" {
			warnings = append(warnings, warn)
		}
	}

	desired := d.Cluster
	desired.Domain = domain
	commitMsg := "domain " + domain
	if domain == "" {
		commitMsg = "domain --remove"
	}

	return &Plan{
		Ref:       d.Cluster.Ref,
		Engine:    d.Cluster.Engine,
		CPName:    cp.Name,
		Operation: OpDomain,
		Domain: &PlannedDomainChange{
			From:      was,
			To:        domain,
			Resolved:  resolved,
			Nodes:     nodes,
			Unchanged: domain == was,
		},
		Warnings: warnings,
		exec: &planExec{
			dir:            d.Path,
			operation:      OpDomain,
			shortcut:       true,
			desired:        desired,
			beforeCluster:  d.Cluster,
			cpState:        cp,
			hasCPState:     true,
			driftPolicy:    driftPolicy{allowDomain: true},
			commitMsg:      commitMsg,
			applyStepKind:  StepConnect,
			applyStepLabel: "Connecting to " + d.Cluster.Ref,
			domainWas:      was,
		},
	}, nil
}

func (r *Reconciler) prepareStorageShortcut(ctx context.Context, dir string, tell func(Event)) (*clusterdir.Dir, clusterdir.State, bool, error) {
	d, err := clusterdir.Open(dir)
	if err != nil {
		return nil, clusterdir.State{}, false, err
	}
	if _, err := r.checkGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return nil, clusterdir.State{}, false, err
	}
	hasRemote, err := r.deps.Operations.HasRemote(ctx, d.Path)
	if err != nil {
		return nil, clusterdir.State{}, false, err
	}
	if hasRemote {
		emit(tell, Event{Kind: EventStepStart, Step: StepUpdateRepo, Label: "Updating " + d.Cluster.Ref})
		if err := r.deps.Operations.Sync(ctx, d.Path); err != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepUpdateRepo, Err: err})
			return nil, clusterdir.State{}, false, err
		}
		emit(tell, Event{Kind: EventStepDone, Step: StepUpdateRepo})
		if d, err = clusterdir.Open(d.Path); err != nil {
			return nil, clusterdir.State{}, false, err
		}
		if _, err := r.checkGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
			return nil, clusterdir.State{}, false, err
		}
	}
	if err := r.checkExpectedRef(ctx, d.Path, d.Cluster); err != nil {
		return nil, clusterdir.State{}, false, err
	}
	state, hasState, err := d.State()
	if err != nil {
		return nil, clusterdir.State{}, false, err
	}
	if err := checkClusterVsStateDrift(d.Cluster, state, hasState); err != nil {
		return nil, clusterdir.State{}, false, err
	}
	return d, state, hasState, nil
}

func mergeOptionOverrides(specs []model.StorageOptionSpec, existing, overrides map[string]string, isSet map[string]bool) (map[string]string, error) {
	out := map[string]string{}
	for _, opt := range specs {
		flagName := strings.ReplaceAll(opt.Name, "_", "-")
		val := existing[opt.Name]
		if isSet[opt.Name] {
			raw := overrides[opt.Name]
			if raw == "" {
				if opt.Required {
					return nil, fmt.Errorf("--%s is required and cannot be empty", flagName)
				}
				val = ""
			} else if opt.Kind == model.StorageOptionPEM {
				parsed, err := clusterdir.ParseACMECA(raw)
				if err != nil {
					return nil, fmt.Errorf("--%s: %w", flagName, err)
				}
				val = parsed
			} else {
				if err := opt.ValidateValue(raw); err != nil {
					return nil, fmt.Errorf("--%s: %w", flagName, err)
				}
				val = raw
			}
		} else {
			val = normalizePEMValue(opt, val)
		}
		if val != "" {
			out[opt.Name] = val
		}
	}
	return out, nil
}

func (r *Reconciler) planStorageSet(ctx context.Context, dir string, change StorageSet, tell func(Event)) (*Plan, error) {
	if change.BackendSet {
		if change.Backend == "" {
			return nil, errors.New("--backend is empty")
		}
		if change.Backend == "local" {
			return nil, errors.New(`--backend: "local" is reserved for built-in local storage`)
		}
		if err := clusterdir.CheckName(change.Backend); err != nil {
			return nil, fmt.Errorf("--backend: %w", err)
		}
	}

	d, state, hasState, err := r.prepareStorageShortcut(ctx, dir, tell)
	if err != nil {
		return nil, err
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	checkOrch, err := r.deps.Orchestrator(nil, OrchestratorSpec{Engine: d.Cluster.Engine})
	if err != nil {
		return nil, err
	}
	sp, ok := storageProviderSpecByName(checkOrch.Capabilities().StorageProviders, change.Provider)
	if !ok || sp.BuiltIn {
		return nil, fmt.Errorf("storage provider %q isn't supported by this cluster engine", change.Provider)
	}

	existing, hasExisting := d.Cluster.Storage.Providers[sp.Name]
	providerOnlyUpdate := hasExisting && len(existing.Backends) > 0 && !change.BackendSet

	if change.BackendSet {
		if owner, ok := d.Cluster.Storage.BackendProvider(change.Backend); ok && owner != sp.Name {
			return nil, fmt.Errorf("storage backend %q is already configured under provider %s", change.Backend, owner)
		}
	}

	if providerOnlyUpdate {
		for _, opt := range sp.BackendOptions {
			if change.BackendOptionsSet[opt.Name] {
				return nil, fmt.Errorf("--%s is a backend option and provider %s has explicit backends (%s); pass --backend <name>",
					strings.ReplaceAll(opt.Name, "_", "-"), sp.Name, strings.Join(existing.BackendNames(sp.Name), ", "))
			}
		}
		if change.MakeDefault && len(existing.Backends) > 1 {
			return nil, fmt.Errorf("--default needs --backend <name> when provider %s has multiple backends (%s)",
				sp.Name, strings.Join(existing.BackendNames(sp.Name), ", "))
		}
	}

	targetBackend := sp.Name
	switch {
	case change.BackendSet:
		targetBackend = change.Backend
	case providerOnlyUpdate && len(existing.Backends) == 1:
		targetBackend = existing.BackendNames(sp.Name)[0]
	}

	existingProvOpts := rawProviderOptions(existing, sp)
	provOpts, err := mergeOptionOverrides(sp.ProviderOptions, existingProvOpts, change.ProviderOptions, change.ProviderOptionsSet)
	if err != nil {
		return nil, err
	}
	provEff := sp.EffectiveProviderOptions(provOpts)
	for _, opt := range sp.ProviderOptions {
		if opt.Required && provEff[opt.Name] == "" {
			return nil, fmt.Errorf("--%s is required", strings.ReplaceAll(opt.Name, "_", "-"))
		}
		if opt.RequiresOption != "" && provEff[opt.Name] != "" && provEff[opt.RequiresOption] == "" {
			return nil, fmt.Errorf("--%s requires --%s", strings.ReplaceAll(opt.Name, "_", "-"), strings.ReplaceAll(opt.RequiresOption, "_", "-"))
		}
	}

	var backOpts map[string]string
	if !providerOnlyUpdate {
		var existingBackOpts map[string]string
		if hasExisting {
			if len(existing.Backends) > 0 {
				existingBackOpts = rawBackendOptions(existing, targetBackend, sp)
			} else if targetBackend == sp.Name {
				existingBackOpts = rawBackendOptions(existing, sp.Name, sp)
			}
		}
		backOpts, err = mergeOptionOverrides(sp.BackendOptions, existingBackOpts, change.BackendOptions, change.BackendOptionsSet)
		if err != nil {
			return nil, err
		}
		backEff := sp.EffectiveBackendOptions(backOpts)
		for _, opt := range sp.BackendOptions {
			if opt.Required && backEff[opt.Name] == "" {
				return nil, fmt.Errorf("--%s is required", strings.ReplaceAll(opt.Name, "_", "-"))
			}
			if opt.RequiresOption != "" && backEff[opt.Name] != "" && backEff[opt.RequiresOption] == "" && provEff[opt.RequiresOption] == "" {
				return nil, fmt.Errorf("--%s requires --%s", strings.ReplaceAll(opt.Name, "_", "-"), strings.ReplaceAll(opt.RequiresOption, "_", "-"))
			}
		}
	}

	credKeys := make(map[string]string, len(sp.Credentials))
	for _, cred := range sp.Credentials {
		secretKey := cred.DefaultSecretKey
		if hasExisting {
			if existingKey, ok := singleSecretRef(existing.Values[cred.Name]); ok {
				secretKey = existingKey
			}
		}
		ci := change.Credentials[cred.Name]
		if ci.ExplicitKey {
			secretKey = ci.SecretKey
			if err := model.CheckEnvName(secretKey); err != nil {
				return nil, fmt.Errorf("--%s-secret: %w", strings.ReplaceAll(cred.Name, "_", "-"), err)
			}
		}
		credKeys[cred.Name] = secretKey
	}

	wantValues := map[string]string{}
	for _, opt := range sp.ProviderOptions {
		if v := provOpts[opt.Name]; v != "" && v != opt.Default {
			wantValues[opt.Name] = v
		}
	}
	for _, cred := range sp.Credentials {
		ci := change.Credentials[cred.Name]
		if cred.Required || existing.Values[cred.Name] != "" || ci.ExplicitKey || ci.FromStdin || ci.Provided {
			wantValues[cred.Name] = "${secrets." + credKeys[cred.Name] + "}"
		}
	}

	wantProv := clusterdir.StorageProviderConfig{
		Version: existing.Version,
		Values:  wantValues,
	}
	trimmedBackOpts := map[string]string{}
	if !providerOnlyUpdate {
		for _, opt := range sp.BackendOptions {
			if v := backOpts[opt.Name]; v != "" && v != opt.Default {
				trimmedBackOpts[opt.Name] = v
			}
		}
	}
	switch {
	case !hasExisting && !change.BackendSet:
		for k, v := range trimmedBackOpts {
			wantProv.Values[k] = v
		}
	case !hasExisting && change.BackendSet:
		wantProv.Backends = map[string]map[string]string{targetBackend: trimmedBackOpts}
	case hasExisting && len(existing.Backends) == 0 && !change.BackendSet:
		for k, v := range trimmedBackOpts {
			wantProv.Values[k] = v
		}
	case hasExisting && len(existing.Backends) == 0 && change.BackendSet && targetBackend == sp.Name:
		for k, v := range trimmedBackOpts {
			wantProv.Values[k] = v
		}
	case hasExisting && len(existing.Backends) == 0 && change.BackendSet && targetBackend != sp.Name:
		origBack := map[string]string{}
		for _, opt := range sp.BackendOptions {
			if v := normalizePEMValue(opt, existing.Values[opt.Name]); v != "" && v != opt.Default {
				origBack[opt.Name] = v
			}
		}
		wantProv.Backends = map[string]map[string]string{
			sp.Name:       origBack,
			targetBackend: trimmedBackOpts,
		}
	case hasExisting && len(existing.Backends) > 0:
		wantProv.Backends = make(map[string]map[string]string, len(existing.Backends)+1)
		for bn, opts := range existing.Backends {
			wantProv.Backends[bn] = maps.Clone(opts)
		}
		if !providerOnlyUpdate {
			wantProv.Backends[targetBackend] = trimmedBackOpts
		}
	}

	wantStorage := d.Cluster.Storage.Clone()
	if wantStorage.Providers == nil {
		wantStorage.Providers = map[string]clusterdir.StorageProviderConfig{}
	}
	wantStorage.Providers[sp.Name] = wantProv
	if change.MakeDefault {
		wantStorage.Default = targetBackend
	}

	emit(tell, Event{Kind: EventStepStart, Step: StepConnect, Label: "Connecting to " + d.Cluster.Ref})
	cpPlanConn, err := r.dialNode(ctx, cp)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	orchPlan, err := r.deps.Orchestrator(cpPlanConn, OrchestratorSpec{
		Engine:             d.Cluster.Engine,
		CertManagerVersion: d.Cluster.Components.CertManager,
		ACME:               d.Cluster.ACME,
		ControlPlane:       cp.PrivateAddress,
	})
	if err != nil {
		cpPlanConn.Close()
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	liveSpecs := orchPlan.Capabilities().StorageProviders
	if err := checkStorageCapabilities(liveSpecs, wantStorage); err != nil {
		cpPlanConn.Close()
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	liveState, err := orchPlan.ClusterState(ctx)
	cpPlanConn.Close()
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("reading cluster state: %w", err)
	}
	policy := driftPolicy{excludeStorageProvider: sp.Name}
	if err := checkLiveDrift(d.Cluster, state, hasState, liveState, liveSpecs, policy); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepConnect})

	wantCluster := d.Cluster
	wantCluster.Storage = wantStorage
	wantVersions, err := ResolveVersions(r.deps.Build, wantCluster, state, hasState)
	if err != nil {
		return nil, err
	}
	if err := checkResolvedStorageVersions(wantStorage, wantVersions.Storage, liveSpecs); err != nil {
		return nil, err
	}

	var snap SecretSnapshot
	var existingStore UnlockedSecretStore
	var secretCreator SecretStoreCreator
	if r.deps.Secrets != nil {
		snap, err = r.deps.Secrets.Snapshot(d.Path, d.Cluster.Ref)
		if err != nil {
			return nil, err
		}
		if snap.Exists && wantStorage.HasSecrets() {
			existingStore, err = r.deps.Secrets.Unlock(d.Path, d.Cluster.Ref)
			if err != nil {
				return nil, fmt.Errorf("unlocking %s: %w", snap.RelPath, err)
			}
		}
	}

	resolvedCreds := map[string]string{}
	credRefs := map[string]string{}
	toWrite := map[string]string{}
	var refKeys []string

	for _, cred := range sp.Credentials {
		secretKey := credKeys[cred.Name]
		var existingVal string
		hasInStore := false
		if existingStore != nil {
			v, found, gerr := existingStore.Get(secretKey)
			if gerr != nil {
				return nil, fmt.Errorf("reading secret %q from %s: %w", secretKey, snap.RelPath, gerr)
			}
			if found && v != "" {
				existingVal = v
				hasInStore = true
			}
		}
		ci := change.Credentials[cred.Name]
		var val string
		var keepExisting bool
		switch {
		case ci.Provided:
			val = ci.Value
		case change.ResolveCredential != nil:
			val, keepExisting, err = change.ResolveCredential(ctx, CredentialQuery{
				Provider:    sp.Name,
				Spec:        cred,
				SecretKey:   secretKey,
				ExplicitKey: ci.ExplicitKey,
				FromStdin:   ci.FromStdin,
				HasExisting: hasInStore,
				StoreRel:    snap.RelPath,
				ClusterRef:  d.Cluster.Ref,
			})
			if err != nil {
				return nil, err
			}
		case hasInStore:
			keepExisting = true
		case ci.ExplicitKey:
			return nil, fmt.Errorf("secret %q not found in %s; set it with mooctl -c %s secret set cluster %s", secretKey, snap.RelPath, d.Cluster.Ref, secretKey)
		case cred.Required:
			return nil, fmt.Errorf("storage: providers: %s: %s: required credential not provided", sp.Name, cred.Name)
		}

		if keepExisting || (hasInStore && val == existingVal) {
			val = existingVal
		} else if val != "" {
			toWrite[secretKey] = val
		}
		if val == "" && cred.Required {
			return nil, fmt.Errorf("storage: providers: %s: %s: required credential cannot be empty", sp.Name, cred.Name)
		}
		if val != "" {
			resolvedCreds[cred.Name] = val
			credRefs[cred.Name] = "${secrets." + secretKey + "}"
			wantProv.Values[cred.Name] = "${secrets." + secretKey + "}"
			if !slices.Contains(refKeys, secretKey) {
				refKeys = append(refKeys, secretKey)
			}
		} else {
			delete(wantProv.Values, cred.Name)
		}
	}

	if len(toWrite) > 0 {
		if r.deps.Secrets == nil {
			return nil, errors.New("secret store adapter is required to save storage credentials")
		}
		if !snap.Exists {
			secretCreator, err = r.deps.Secrets.PrepareCreate(d.Path, d.Cluster.Ref)
			if err != nil {
				return nil, err
			}
		} else if existingStore == nil {
			snap, err = r.deps.Secrets.Snapshot(d.Path, d.Cluster.Ref)
			if err != nil {
				return nil, err
			}
			existingStore, err = r.deps.Secrets.Unlock(d.Path, d.Cluster.Ref)
			if err != nil {
				return nil, fmt.Errorf("unlocking %s: %w", snap.RelPath, err)
			}
		}
	}

	wantStorage.Providers[sp.Name] = wantProv
	needSecretStore := len(toWrite) > 0 || wantStorage.HasSecrets()

	desiredCfg, err := buildDesiredStorageConfig(
		d.Cluster.Ref, wantStorage, wantVersions.Storage, liveSpecs,
		existingStore, snap.RelPath,
		map[string]map[string]string{sp.Name: resolvedCreds},
	)
	if err != nil {
		return nil, err
	}

	storagePlan, err := buildStoragePlan(wantStorage, desiredCfg, liveSpecs, d.Cluster.Storage.EffectiveDefault(), liveState, true)
	if err != nil {
		return nil, err
	}
	wantVer := ""
	if sp.Versioned {
		wantVer = wantVersions.Storage[sp.Name]
	}
	needsStateCheckpoint := sp.Versioned && wantVer != "" && state.Storage[sp.Name] != wantVer

	execData := &planExec{
		dir:                    d.Path,
		operation:              OpStorageSet,
		shortcut:               true,
		desired:                wantCluster,
		beforeCluster:          d.Cluster,
		cpState:                cp,
		hasCPState:             true,
		hasPlannedState:        hasState,
		plannedStateEngine:     state.Engine,
		plannedStateComponents: state.Components,
		plannedStateStorage:    maps.Clone(state.Storage),
		driftPolicy:            policy,
		commitMsg:              storageSetCommitMsg(sp.Name, targetBackend, change.BackendSet),
		applyStepKind:          StepCheck,
		applyStepLabel:         "Checking " + d.Cluster.Ref,
		secretSnapshot:         snap,
		checkSecretSnapshot:    needSecretStore,
		secretWrites:           toWrite,
		unlockedStore:          existingStore,
		secretCreator:          secretCreator,
		storageSet: &storageSetExec{
			provider:           sp.Name,
			targetBackend:      targetBackend,
			backendSet:         change.BackendSet,
			hasExisting:        hasExisting,
			existing:           existing,
			providerOnlyUpdate: providerOnlyUpdate,
			makeDefault:        change.MakeDefault,
			provOpts:           provOpts,
			backOpts:           backOpts,
			credRefs:           credRefs,
			wantVer:            wantVer,
			desiredCfg:         desiredCfg,
		},
	}

	if storagePlan == nil && d.Cluster.Storage.Equal(wantStorage) && len(toWrite) == 0 && !needsStateCheckpoint {
		return &Plan{
			Ref:       d.Cluster.Ref,
			Engine:    d.Cluster.Engine,
			Versions:  wantVersions,
			CPName:    cp.Name,
			Operation: OpStorageSet,
			exec:      execData,
		}, nil
	}

	if storagePlan == nil {
		var refDiffs []StorageOptionDiff
		for _, cred := range sp.Credentials {
			if credRefs[cred.Name] != existing.Values[cred.Name] {
				refDiffs = append(refDiffs, StorageOptionDiff{
					Name: cred.Name,
					From: existing.Values[cred.Name],
					To:   credRefs[cred.Name],
				})
			}
		}
		pp := PlannedStorageProvider{
			Name:              sp.Name,
			Kind:              StorageChangeUpdate,
			SecretRefChanges:  refDiffs,
			ConfigUpdatedOnly: len(refDiffs) == 0,
		}
		storagePlan = &PlannedStorageChange{
			Providers:      []PlannedStorageProvider{pp},
			Config:         desiredCfg,
			NeedsReconcile: false,
		}
	}
	if len(refKeys) > 0 {
		storagePlan.SecretStoreRel = snap.RelPath
		storagePlan.SecretKeys = refKeys
		storagePlan.WillCreateStore = !snap.Exists && len(toWrite) > 0
	}

	return &Plan{
		Ref:       d.Cluster.Ref,
		Engine:    d.Cluster.Engine,
		Versions:  wantVersions,
		CPName:    cp.Name,
		Operation: OpStorageSet,
		Storage:   storagePlan,
		exec:      execData,
	}, nil
}

func storageSetCommitMsg(provider, targetBackend string, backendSet bool) string {
	msg := "cluster storage set " + provider
	if backendSet {
		msg += " " + targetBackend
	}
	return msg
}

func (r *Reconciler) planStorageDefault(ctx context.Context, dir string, change StorageDefault, tell func(Event)) (*Plan, error) {
	backend := change.Backend
	d, state, hasState, err := r.prepareStorageShortcut(ctx, dir, tell)
	if err != nil {
		return nil, err
	}
	if backend != "local" {
		if _, ok := d.Cluster.Storage.BackendProvider(backend); !ok {
			specs := r.storageSpecs(nil, d.Cluster)
			if sp, found := storageProviderSpecByName(specs, backend); found && !sp.BuiltIn {
				return nil, fmt.Errorf("storage backend %s is not configured on %s; run mooctl -c %s cluster storage set %s first", backend, d.Cluster.Ref, d.Cluster.Ref, backend)
			}
			return nil, fmt.Errorf("unknown storage backend %q (enabled: %s)", backend, strings.Join(d.Cluster.Storage.EnabledBackends(), ", "))
		}
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	emit(tell, Event{Kind: EventStepStart, Step: StepConnect, Label: "Connecting to " + d.Cluster.Ref})
	cpPlanConn, err := r.dialNode(ctx, cp)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	orchPlan, err := r.deps.Orchestrator(cpPlanConn, OrchestratorSpec{
		Engine:             d.Cluster.Engine,
		CertManagerVersion: d.Cluster.Components.CertManager,
		ACME:               d.Cluster.ACME,
		ControlPlane:       cp.PrivateAddress,
	})
	if err != nil {
		cpPlanConn.Close()
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	wantStorage := d.Cluster.Storage
	wantStorage.Default = backend
	specs := orchPlan.Capabilities().StorageProviders
	if err := checkStorageCapabilities(specs, wantStorage); err != nil {
		cpPlanConn.Close()
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	liveState, err := orchPlan.ClusterState(ctx)
	cpPlanConn.Close()
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("reading cluster state: %w", err)
	}
	policy := driftPolicy{allowStorageNotReady: backend == "local"}
	if err := checkLiveDrift(d.Cluster, state, hasState, liveState, specs, policy); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepConnect})

	desired := d.Cluster
	desired.Storage = wantStorage
	execData := &planExec{
		dir:                    d.Path,
		operation:              OpStorageDefault,
		shortcut:               true,
		desired:                desired,
		beforeCluster:          d.Cluster,
		cpState:                cp,
		hasCPState:             true,
		hasPlannedState:        hasState,
		plannedStateEngine:     state.Engine,
		plannedStateComponents: state.Components,
		plannedStateStorage:    maps.Clone(state.Storage),
		driftPolicy:            policy,
		commitMsg:              "cluster storage default " + backend,
		applyStepKind:          StepCheck,
		applyStepLabel:         "Checking " + d.Cluster.Ref,
		storageDefault:         backend,
	}

	if d.Cluster.Storage.EffectiveDefault() == backend {
		return &Plan{
			Ref:       d.Cluster.Ref,
			Engine:    d.Cluster.Engine,
			CPName:    cp.Name,
			Operation: OpStorageDefault,
			exec:      execData,
		}, nil
	}

	return &Plan{
		Ref:       d.Cluster.Ref,
		Engine:    d.Cluster.Engine,
		CPName:    cp.Name,
		Operation: OpStorageDefault,
		Storage: &PlannedStorageChange{
			DefaultFrom: d.Cluster.Storage.EffectiveDefault(),
			DefaultTo:   backend,
		},
		exec: execData,
	}, nil
}

func (r *Reconciler) planStorageRemove(ctx context.Context, dir string, change StorageRemove, tell func(Event)) (*Plan, error) {
	name := change.Name
	if name == "local" {
		return nil, errors.New("the local storage backend cannot be removed")
	}

	d, state, hasState, err := r.prepareStorageShortcut(ctx, dir, tell)
	if err != nil {
		return nil, err
	}

	_, isProvider := d.Cluster.Storage.Providers[name]
	ownerProv, isBackend := d.Cluster.Storage.BackendProvider(name)

	removeSingleBackend := false
	targetProv := ""
	switch {
	case change.ForceProvider:
		if !isProvider {
			if isBackend {
				return nil, fmt.Errorf("%q is a storage backend of provider %s, not a storage provider; omit --provider to remove the backend or pass %s", name, ownerProv, ownerProv)
			}
			return nil, fmt.Errorf("cluster %s has no %s storage provider", d.Cluster.Ref, name)
		}
		targetProv = name
	case isBackend:
		pCfg := d.Cluster.Storage.Providers[ownerProv]
		if len(pCfg.BackendNames(ownerProv)) > 1 {
			removeSingleBackend = true
		}
		targetProv = ownerProv
	case isProvider:
		targetProv = name
	default:
		return nil, fmt.Errorf("cluster %s has no %s storage backend or provider", d.Cluster.Ref, name)
	}

	def := d.Cluster.Storage.EffectiveDefault()
	if removeSingleBackend {
		if def == name {
			return nil, fmt.Errorf("cannot remove %s while it is the default storage backend; run mooctl -c %s cluster storage default local first", name, d.Cluster.Ref)
		}
	} else {
		if defOwner, ok := d.Cluster.Storage.BackendProvider(def); ok && defOwner == targetProv {
			if def == targetProv {
				return nil, fmt.Errorf("cannot remove %s while it is the default storage backend; run mooctl -c %s cluster storage default local first", targetProv, d.Cluster.Ref)
			}
			return nil, fmt.Errorf("cannot remove %s while its backend %s is the default storage backend; run mooctl -c %s cluster storage default local first", targetProv, def, d.Cluster.Ref)
		}
	}

	cp, ok, err := d.ControlPlane()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	removedProvCfg := d.Cluster.Storage.Providers[targetProv]
	wantStorage := d.Cluster.Storage.Clone()
	if removeSingleBackend {
		p := wantStorage.Providers[targetProv]
		delete(p.Backends, name)
		wantStorage.Providers[targetProv] = p
	} else {
		delete(wantStorage.Providers, targetProv)
	}

	emit(tell, Event{Kind: EventStepStart, Step: StepConnect, Label: "Connecting to " + d.Cluster.Ref})
	cpPlanConn, err := r.dialNode(ctx, cp)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	orchPlan, err := r.deps.Orchestrator(cpPlanConn, OrchestratorSpec{
		Engine:             d.Cluster.Engine,
		CertManagerVersion: d.Cluster.Components.CertManager,
		ACME:               d.Cluster.ACME,
		ControlPlane:       cp.PrivateAddress,
	})
	if err != nil {
		cpPlanConn.Close()
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	liveSpecs := orchPlan.Capabilities().StorageProviders
	liveState, err := orchPlan.ClusterState(ctx)
	cpPlanConn.Close()
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("reading cluster state: %w", err)
	}
	policy := driftPolicy{allowNotReadyProvider: targetProv}
	if err := checkLiveDrift(d.Cluster, state, hasState, liveState, liveSpecs, policy); err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: err})
		return nil, err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepConnect})

	if liveProv, ok := findStorageState(liveState.Storage, targetProv); ok {
		if removeSingleBackend {
			if lb, found := findStorageBackendState(liveProv, name); found {
				if inUse := backendInUseRefs(lb); len(inUse) > 0 {
					return nil, &StorageInUseError{Kind: "backend", Name: name, InUseBy: inUse}
				}
			}
		} else if inUse := providerInUseRefs(liveProv); len(inUse) > 0 {
			return nil, &StorageInUseError{Kind: "provider", Name: targetProv, InUseBy: inUse}
		}
	}

	wantCluster := d.Cluster
	wantCluster.Storage = wantStorage
	wantVersions, err := ResolveVersions(r.deps.Build, wantCluster, state, hasState)
	if err != nil {
		return nil, err
	}
	desiredCfg, snap, err := resolveClusterStorageSecrets(r.deps.Secrets, d.Path, d.Cluster.Ref, wantStorage, wantVersions.Storage, liveSpecs)
	if err != nil {
		return nil, err
	}

	storagePlan, err := buildStoragePlan(wantStorage, desiredCfg, liveSpecs, d.Cluster.Storage.EffectiveDefault(), liveState, true)
	if err != nil {
		return nil, err
	}
	if storagePlan == nil {
		var pp PlannedStorageProvider
		if removeSingleBackend {
			pp = PlannedStorageProvider{
				Name: targetProv,
				Kind: StorageChangeUpdate,
				Backends: []PlannedStorageBackend{{
					Name: name,
					Kind: StorageChangeRemove,
				}},
			}
		} else {
			pp = PlannedStorageProvider{
				Name: targetProv,
				Kind: StorageChangeRemove,
			}
		}
		storagePlan = &PlannedStorageChange{
			Providers:      []PlannedStorageProvider{pp},
			Config:         desiredCfg,
			NeedsReconcile: false,
		}
	}

	return &Plan{
		Ref:       d.Cluster.Ref,
		Engine:    d.Cluster.Engine,
		Versions:  wantVersions,
		CPName:    cp.Name,
		Operation: OpStorageRemove,
		Storage:   storagePlan,
		exec: &planExec{
			dir:                    d.Path,
			operation:              OpStorageRemove,
			shortcut:               true,
			desired:                wantCluster,
			beforeCluster:          d.Cluster,
			cpState:                cp,
			hasCPState:             true,
			hasPlannedState:        hasState,
			plannedStateEngine:     state.Engine,
			plannedStateComponents: state.Components,
			plannedStateStorage:    maps.Clone(state.Storage),
			driftPolicy:            policy,
			commitMsg:              "cluster storage remove " + name,
			applyStepKind:          StepCheck,
			applyStepLabel:         "Checking " + d.Cluster.Ref,
			secretSnapshot:         snap,
			checkSecretSnapshot:    snap.Path != "",
			storageRemove: &storageRemoveExec{
				name:                name,
				targetProvider:      targetProv,
				removeSingleBackend: removeSingleBackend,
				forceProvider:       change.ForceProvider,
				removedProvCfg:      removedProvCfg,
				wantStorage:         wantStorage,
			},
		},
	}, nil
}

func (r *Reconciler) storageSpecs(orch Orchestrator, c clusterdir.Cluster) []model.StorageProviderSpec {
	if orch != nil {
		return orch.Capabilities().StorageProviders
	}
	check, err := r.deps.Orchestrator(nil, OrchestratorSpec{Engine: c.Engine})
	if err != nil {
		return nil
	}
	return check.Capabilities().StorageProviders
}

func (r *Reconciler) dialNode(ctx context.Context, n clusterdir.Node) (Host, error) {
	h, _, err := r.deps.Hosts.Dial(ctx, n.Target, n.HostKey)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("%s: %w", n.Name, err)
	}
	return h, nil
}

func (r *Reconciler) canProceedWithoutCP(ctx context.Context, dir string, desired clusterdir.Cluster, state clusterdir.State, shortcut bool, _ string) bool {
	if shortcut {
		return true
	}
	if len(desired.Nodes) >= len(state.Nodes) {
		return false
	}
	if head, ok := r.deps.Operations.HeadCluster(ctx, dir); ok {
		if desired.Features != head.Features || desired.Domain != head.Domain || desired.ACME != head.ACME || !desired.Storage.Equal(head.Storage) || desired.Components != head.Components {
			return false
		}
	}
	stateByName := make(map[string]clusterdir.Node, len(state.Nodes))
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
	}
	for name, decl := range desired.Nodes {
		st, ok := stateByName[name]
		if !ok || (decl.Target != "" && decl.Target != st.Target) || decl.ControlPlane != st.ControlPlane {
			return false
		}
	}
	return true
}

func notANode(ref string, nodes []clusterdir.Node, target string) error {
	for _, n := range nodes {
		if n.Target == target {
			return fmt.Errorf("%s is node %s of %s already", target, n.Name, ref)
		}
	}
	return nil
}

func freeName(nodes []clusterdir.Node, declared map[string]clusterdir.DeclaredNode, known []string) string {
	for i := 1; ; i++ {
		name := fmt.Sprintf("node%d", i)
		_, isDeclared := declared[name]
		if !isDeclared && !slices.Contains(known, name) && !slices.ContainsFunc(nodes, func(n clusterdir.Node) bool { return n.Name == name }) {
			return name
		}
	}
}

func findNode(nodes []clusterdir.Node, name string) (clusterdir.Node, bool) {
	i := slices.IndexFunc(nodes, func(n clusterdir.Node) bool { return n.Name == name })
	if i < 0 {
		return clusterdir.Node{}, false
	}
	return nodes[i], true
}

func otherNodes(nodes []clusterdir.Node, known []string, name string) []string {
	var others []string
	for _, o := range nodes {
		if o.Name != name {
			others = append(others, o.Name)
		}
	}
	for _, k := range known {
		if k != name && !slices.Contains(others, k) {
			others = append(others, k)
		}
	}
	return others
}

func plural(n int, singular string) string {
	if n == 1 {
		return "1 " + singular
	}
	return fmt.Sprintf("%d %ss", n, singular)
}
