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
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

var clusterCommitPaths = []string{
	"cluster.yaml",
	"cluster.yml",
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
	cpState                Node
	hasCPState             bool
	withoutCP              bool
	plannedState           State
	hasPlannedState        bool
	plannedStateEngine     clusterdir.Engine
	plannedStateComponents clusterdir.Components
	plannedStateStorage    map[string]string
	driftPolicy            driftPolicy
	commitMsg              string
	applyStepKind          StepKind
	applyStepLabel         string

	secretSnapshot      SecretSnapshot
	checkSecretSnapshot bool
	storageCreds        map[string]map[string]string

	chosenNodeName string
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
	default:
		return nil, fmt.Errorf("cluster: unsupported change %T", change)
	}
}

func (r *Reconciler) lookupCPPin(ref string) (hostkeys.ControlPlanePin, bool, error) {
	if r.deps.HostKeys == nil {
		return hostkeys.ControlPlanePin{}, false, nil
	}
	return r.deps.HostKeys.Lookup(ref)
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

func fallbackStateWithoutCP(c clusterdir.Cluster, pin hostkeys.ControlPlanePin, cpNode Node) State {
	return State{
		Engine:     c.Engine,
		Components: c.Components,
		Nodes:      NodesFromPin(pin, cpNode),
	}
}

func enrichServerSnapshot(snap State, cpNode Node, desired clusterdir.Cluster, liveNodes []model.NodeState) State {
	if len(snap.Nodes) == 0 && cpNode.Name != "" {
		snap.Nodes = []Node{cpNode}
	}
	for i := range snap.Nodes {
		if snap.Nodes[i].Name == cpNode.Name {
			snap.Nodes[i].ControlPlane = true
			if snap.Nodes[i].HostKey == nil && snap.Nodes[i].HostKeyError == nil {
				snap.Nodes[i].HostKey = cpNode.HostKey
			}
			if snap.Nodes[i].Target == "" {
				snap.Nodes[i].Target = cpNode.Target
			}
			if !snap.Nodes[i].PrivateAddress.IsValid() {
				snap.Nodes[i].PrivateAddress = cpNode.PrivateAddress
			}
			if !snap.Nodes[i].PublicAddress.IsValid() {
				snap.Nodes[i].PublicAddress = cpNode.PublicAddress
			}
		}
	}
	if cpNode.Name != "" && !slices.ContainsFunc(snap.Nodes, func(n Node) bool { return n.ControlPlane }) {
		snap.Nodes = append(snap.Nodes, cpNode)
		SortNodes(snap.Nodes)
	}
	return mergeDeclaredLiveNodes(snap, desired, liveNodes)
}

func (r *Reconciler) loadAuthoritativeState(
	ctx context.Context,
	d *clusterdir.Dir,
	cpClient Host,
	cpNode Node,
	orch Orchestrator,
	liveNodes []model.NodeState,
	liveState model.ClusterState,
	pin hostkeys.ControlPlanePin,
) (State, bool, error) {
	if r.deps.NodeServer != nil && cpClient != nil && orch != nil {
		srv, cleanup, err := r.deps.NodeServer(ctx, cpClient, cpNode, d.Cluster, orch)
		if err != nil {
			return State{}, false, err
		}
		defer cleanup()
		snap, ok, err := srv.ClusterSnapshot(ctx)
		if err != nil {
			return State{}, false, err
		}
		if ok {
			snap = enrichServerSnapshot(snap, cpNode, d.Cluster, liveNodes)
			snap.FromServer = true
			return snap, true, nil
		}
	}
	st, ok := StateFromServer(nil, nil, liveNodes, liveState, &pin)
	if !ok {
		return fallbackStateWithoutCP(d.Cluster, pin, cpNode), true, nil
	}
	if st.Engine.Type == "" {
		st.Engine.Type = d.Cluster.Engine.Type
	}
	if st.Engine.Version == "" {
		st.Engine.Version = d.Cluster.Engine.Version
	}
	st = mergeDeclaredLiveNodes(st, d.Cluster, liveNodes)
	return st, true, nil
}

func mergeDeclaredLiveNodes(st State, desired clusterdir.Cluster, liveNodes []model.NodeState) State {
	seen := make(map[string]bool, len(st.Nodes))
	for _, n := range st.Nodes {
		seen[n.Name] = true
	}
	added := false
	for _, ln := range liveNodes {
		if seen[ln.Name] {
			continue
		}
		decl, ok := desired.Nodes[ln.Name]
		if !ok {
			continue
		}
		priv, _ := netip.ParseAddr(strings.TrimSpace(ln.Address))
		if !priv.IsValid() {
			priv = decl.PrivateAddress
		}
		pub, _ := netip.ParseAddr(strings.TrimSpace(ln.PublicAddress))
		st.Nodes = append(st.Nodes, Node{
			Name:           ln.Name,
			Target:         decl.Target,
			ControlPlane:   ln.ControlPlane || decl.ControlPlane,
			PrivateAddress: priv,
			PublicAddress:  pub,
			Architecture:   ln.Architecture,
			MemoryMiB:      ln.MemoryMiB,
		})
		seen[ln.Name] = true
		added = true
	}
	if added {
		SortNodes(st.Nodes)
	}
	return st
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

	var connectStepLabel string
	var connectStep StepKind
	var explicitName bool
	var removeName string
	var strayRemove string
	var chosenNodeName string
	var commitMsg string

	initialPin, initialHasPin, err := r.lookupCPPin(d.Cluster.Ref)
	if err != nil {
		return nil, err
	}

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
		if !initialHasPin && len(d.Cluster.Nodes) > 0 {
			return nil, &DriftError{
				Ref:     d.Cluster.Ref,
				Items:   []DriftItem{{Category: DriftNode, Kind: DriftUnprovisionedNodes, Count: len(d.Cluster.Nodes)}},
				Message: fmt.Sprintf("cluster.yaml declares unprovisioned nodes; run mooctl -c %s cluster apply first", d.Cluster.Ref),
			}
		}
		if initialHasPin {
			if initialPin.Target == na.Target {
				return nil, fmt.Errorf("%s is node %s of %s already", na.Target, initialPin.NodeName, d.Cluster.Ref)
			}
			for _, name := range sortedMapKeys(initialPin.Nodes) {
				if initialPin.Nodes[name].Target == na.Target {
					return nil, fmt.Errorf("%s is node %s of %s already", na.Target, name, d.Cluster.Ref)
				}
			}
		}
		connectStep = StepConnect
		connectStepLabel = "Connecting to " + na.Target + " for " + d.Cluster.Ref
	case OpNodeRemove:
		nr := nodeChange.(*NodeRemove)
		removeName = nr.Name
		if _, err := r.checkGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
			return nil, err
		}
		if !initialHasPin {
			if len(d.Cluster.Nodes) > 0 {
				return nil, &DriftError{
					Ref:     d.Cluster.Ref,
					Items:   []DriftItem{{Category: DriftNode, Kind: DriftUnprovisionedNodes, Count: len(d.Cluster.Nodes)}},
					Message: fmt.Sprintf("cluster.yaml declares unprovisioned nodes; run mooctl -c %s cluster apply first", d.Cluster.Ref),
				}
			}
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

	ref := d.Cluster.Ref
	if _, err := r.deps.Orchestrator(nil, OrchestratorSpec{Engine: d.Cluster.Engine}); err != nil {
		return nil, err
	}

	pin, hasPin, err := r.lookupCPPin(ref)
	if err != nil {
		return nil, err
	}

	var (
		state          State
		hasState       bool
		stateCP        Node
		hasStateCP     bool
		cpClient       Host
		liveNodes      []model.NodeState
		liveNodeNames  []string
		liveState      model.ClusterState
		hasLiveState   bool
		withoutCP      bool
		cpTargetUpdate *PlannedTargetUpdate
		orch           Orchestrator
	)

	if hasPin {
		stateCP, err = NodeFromControlPlanePin(pin)
		if err != nil {
			return nil, fmt.Errorf("reading pinned control plane host key for %s: %w", ref, err)
		}
		hasStateCP = true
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
					"node %s: target %s SSH host key does not match pinned SSH host key: %w",
					stateCP.Name, cpTarget, err,
				)
			}
			fallback := fallbackStateWithoutCP(d.Cluster, pin, stateCP)
			if cfg.unreachable && r.canProceedWithoutCP(ctx, d.Path, d.Cluster, fallback, shortcut, removeName) {
				withoutCP = true
				cpTargetUpdate = nil
				state = fallback
				hasState = true
			} else {
				if shortcut {
					if removeName != "" {
						if _, inDir := findNode(fallback.Nodes, removeName); inDir {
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

	if cpClient != nil {
		orch, err = r.deps.Orchestrator(cpClient, OrchestratorSpec{
			Engine:             d.Cluster.Engine,
			CertManagerVersion: d.Cluster.Components.CertManager,
			ACME:               d.Cluster.ACME,
			ControlPlane:       stateCP.PrivateAddress,
		})
		if err != nil {
			return nil, err
		}
		removingLastCP := len(d.Cluster.Nodes) == 0 || (shortcut && removeName == stateCP.Name && len(d.Cluster.Nodes) <= 1)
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
				if ln.Name == stateCP.Name {
					if !stateCP.PrivateAddress.IsValid() {
						stateCP.PrivateAddress, _ = netip.ParseAddr(strings.TrimSpace(ln.Address))
					}
					if !stateCP.PublicAddress.IsValid() {
						stateCP.PublicAddress, _ = netip.ParseAddr(strings.TrimSpace(ln.PublicAddress))
					}
					if stateCP.Architecture == "" {
						stateCP.Architecture = ln.Architecture
					}
					if stateCP.MemoryMiB == 0 {
						stateCP.MemoryMiB = ln.MemoryMiB
					}
				}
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
		if hasLiveState {
			state, hasState, err = r.loadAuthoritativeState(ctx, d, cpClient, stateCP, orch, liveNodes, liveState, pin)
			if err != nil {
				if !(cfg.unreachable && removingLastCP) {
					return nil, err
				}
				state = fallbackStateWithoutCP(d.Cluster, pin, stateCP)
				hasState = true
			}
		} else {
			if r.deps.NodeServer != nil {
				if loaded, ok, lerr := r.loadAuthoritativeState(ctx, d, cpClient, stateCP, orch, liveNodes, liveState, pin); lerr == nil && ok {
					state, hasState = loaded, true
				}
			}
			if !hasState {
				state = fallbackStateWithoutCP(d.Cluster, pin, stateCP)
				hasState = true
			}
		}
		for _, n := range state.Nodes {
			if n.ControlPlane {
				stateCP = n
				break
			}
		}
		if stateCP.HostKeyError != nil {
			return nil, fmt.Errorf("control plane %s: %w", stateCP.Name, stateCP.HostKeyError)
		}
		if stateCP.HostKey == nil {
			return nil, fmt.Errorf("control plane %s: missing pinned SSH host key", stateCP.Name)
		}
		cpTargetUpdate = nil
		if !shortcut {
			if declCP, ok := d.Cluster.Nodes[stateCP.Name]; ok && declCP.Target != "" && declCP.Target != stateCP.Target {
				cpTargetUpdate = &PlannedTargetUpdate{
					Name:         stateCP.Name,
					ControlPlane: true,
					OldTarget:    stateCP.Target,
					NewTarget:    declCP.Target,
					HostKey:      stateCP.HostKey,
				}
			}
		}
		if !cfg.dryRun && r.deps.HostKeys != nil && stateCP.Target != "" && stateCP.Target != pin.Target && stateCP.HostKey != nil {
			_ = r.deps.HostKeys.Save(PinFromState(d.Cluster.Ref, stateCP, state.Nodes))
		}
	} else if !withoutCP {
		orch, err = r.deps.Orchestrator(nil, OrchestratorSpec{
			Engine:             d.Cluster.Engine,
			CertManagerVersion: d.Cluster.Components.CertManager,
			ACME:               d.Cluster.ACME,
		})
		if err != nil {
			return nil, err
		}
	}

	if shortcut {
		if err := checkClusterVsStateDrift(d.Cluster, state, hasState); err != nil {
			return nil, err
		}
	}

	stateByName := make(map[string]Node, len(state.Nodes))
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
	}

	versions, err := ResolveVersions(r.deps.Build, d.Cluster, state, hasState)
	if err != nil {
		return nil, err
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
		hasCP := slices.ContainsFunc(state.Nodes, func(n Node) bool { return n.ControlPlane })
		nodeName := na.Name
		if nodeName == "" {
			nodeName = freeName(state.Nodes, d.Cluster.Nodes, liveNodeNames)
		} else if slices.Contains(liveNodeNames, nodeName) && !slices.ContainsFunc(state.Nodes, func(n Node) bool { return n.Name == nodeName }) {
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
		if decl.PrivateAddress.IsValid() && stNode.PrivateAddress.IsValid() && decl.PrivateAddress != stNode.PrivateAddress {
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
			plannedState:           state,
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
					"node %s is in cluster.yaml and server state but is missing from the live cluster; remove it from cluster.yaml and apply before re-adding it",
					name,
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
		if stNode.HostKeyError != nil {
			return nil, fmt.Errorf("node %s: %w", name, stNode.HostKeyError)
		}
		if stNode.HostKey == nil {
			return nil, fmt.Errorf("node %s: no pinned SSH host key in cluster state; remove and re-add the node to attach an SSH target", name)
		}
		conn, _, err := r.deps.Hosts.Dial(ctx, decl.Target, stNode.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			if errors.Is(err, ErrHostKeyMismatch) {
				return nil, fmt.Errorf(
					"node %s: target %s SSH host key does not match pinned SSH host key: %w",
					name, decl.Target, err,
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
		n := Node{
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
			if stNode.Target == "" && !(shortcut && removeName == stNode.Name) {
				continue
			}
			removeWorkerNames = append(removeWorkerNames, stNode.Name)
		}
	}
	slices.SortFunc(removeWorkerNames, clusterdir.CompareNames)

	for _, name := range removeWorkerNames {
		stNode := stateByName[name]
		hostReachable := false
		if stNode.Target != "" && stNode.HostKey != nil {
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
			"stray node %s is on %s but not in cluster.yaml; remove it with mooctl -c %s cluster node-remove %s",
			stray, ref, ref, stray,
		))
	}

	var projectedNodes []Node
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
			if len(desiredCfg.Providers) > 0 {
				creds := map[string]map[string]string{}
				for _, p := range desiredCfg.Providers {
					if p.Name != "local" && len(p.Credentials) > 0 {
						creds[p.Name] = maps.Clone(p.Credentials)
					}
				}
				if len(creds) > 0 {
					plan.exec.storageCreds = creds
				}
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

		liveDomain := ""
		if plan.AddCP == nil && hasLiveState {
			liveDomain = liveState.Domain
		}
		storedDomain := liveDomain
		if hasState && state.FromServer {
			storedDomain = state.Domain
		}
		if !shortcut && (desired.Domain != liveDomain || (hasState && state.FromServer && desired.Domain != storedDomain)) {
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
			fromDomain := liveDomain
			if hasState && state.FromServer && liveDomain == desired.Domain && storedDomain != desired.Domain {
				fromDomain = storedDomain
			}
			plan.Domain = &PlannedDomainChange{
				From:     fromDomain,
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

func (r *Reconciler) dialNode(ctx context.Context, n Node) (Host, error) {
	h, _, err := r.deps.Hosts.Dial(ctx, n.Target, n.HostKey)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("%s: %w", n.Name, err)
	}
	return h, nil
}

func (r *Reconciler) canProceedWithoutCP(ctx context.Context, dir string, desired clusterdir.Cluster, state State, shortcut bool, _ string) bool {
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
	stateByName := make(map[string]Node, len(state.Nodes))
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

func notANode(ref string, nodes []Node, target string) error {
	for _, n := range nodes {
		if n.Target != "" && n.Target == target {
			return fmt.Errorf("%s is node %s of %s already", target, n.Name, ref)
		}
	}
	return nil
}

func freeName(nodes []Node, declared map[string]clusterdir.DeclaredNode, known []string) string {
	for i := 1; ; i++ {
		name := fmt.Sprintf("node%d", i)
		_, isDeclared := declared[name]
		if !isDeclared && !slices.Contains(known, name) && !slices.ContainsFunc(nodes, func(n Node) bool { return n.Name == name }) {
			return name
		}
	}
}

func findNode(nodes []Node, name string) (Node, bool) {
	i := slices.IndexFunc(nodes, func(n Node) bool { return n.Name == name })
	if i < 0 {
		return Node{}, false
	}
	return nodes[i], true
}

func otherNodes(nodes []Node, known []string, name string) []string {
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
