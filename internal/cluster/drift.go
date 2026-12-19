package cluster

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
)

type GenerationStatus struct {
	Checked       bool
	AppliedCommit string
	ValidCommit   bool
	IsAncestor    bool
	ReadErr       error
}

type DriftInput struct {
	Desired      clusterdir.Cluster
	State        clusterdir.State
	HasState     bool
	Live         model.ClusterState
	LiveNodes    []model.NodeState
	HasLive      bool
	StorageSpecs []model.StorageProviderSpec
	Generation   GenerationStatus
}

type DriftCategory int

const (
	DriftGeneration DriftCategory = iota
	DriftEngine
	DriftNode
	DriftComponent
	DriftFeature
	DriftACME
	DriftDomain
	DriftStorage
)

type DriftKind int

const (
	DriftGenerationReadFailed DriftKind = iota
	DriftGenerationInvalid
	DriftGenerationBehind
	DriftMissingOnCluster
	DriftMissingInDir
	DriftNodeEngineVersion
	DriftNodeRoleMismatch
	DriftNodeAddressMismatch
	DriftNodeArchMismatch
	DriftUnprovisionedNodes
	DriftEngineMismatch
	DriftComponentImmutable
	DriftComponentDesiredDiff
	DriftComponentLiveDiff
	DriftComponentStateStale
	DriftStorageVersionDesiredDiff
	DriftStorageVersionStateStale
	DriftStorageVersionLiveDiff
	DriftNodeDeclaredUnprovisioned
	DriftNodeControlPlaneChanged
	DriftNodePrivateAddressChanged
	DriftNodeTargetChanged
	DriftNodeRemovedFromDesired
	DriftFeatureEnabledNotActive
	DriftFeatureActiveDisabled
	DriftFeatureVersionMismatch
	DriftDomainDeclaredNotActive
	DriftDomainActiveRemoved
	DriftDomainMismatch
	DriftACMEMismatch
	DriftStorageProviderNotActive
	DriftStorageProviderRemoved
	DriftStorageProviderDesiredVersion
	DriftStorageProviderOptionsMismatch
	DriftStorageBackendNotActive
	DriftStorageBackendRemoved
	DriftStorageBackendOptionsMismatch
	DriftStorageProviderNotReady
	DriftStorageBackendNotReady
)

type DriftItem struct {
	Category   DriftCategory
	Kind       DriftKind
	Subject    string
	Provider   string
	EngineType string
	Count      int
	Desired    string
	Recorded   string
	Live       string
	Immutable  bool
	Shorthand  bool
	Err        error
}

type Drift struct {
	Items   []DriftItem
	Updates []ComponentUpdate
}

func (d Drift) IsEmpty() bool {
	return len(d.Items) == 0
}

func DetectDrift(in DriftInput) Drift {
	var items []DriftItem

	if in.Generation.Checked {
		switch {
		case in.Generation.ReadErr != nil:
			items = append(items, DriftItem{
				Category: DriftGeneration,
				Kind:     DriftGenerationReadFailed,
				Err:      in.Generation.ReadErr,
			})
		case in.Generation.AppliedCommit != "" && !in.Generation.ValidCommit:
			items = append(items, DriftItem{
				Category: DriftGeneration,
				Kind:     DriftGenerationInvalid,
				Live:     in.Generation.AppliedCommit,
			})
		case in.Generation.AppliedCommit != "" && !in.Generation.IsAncestor:
			items = append(items, DriftItem{
				Category: DriftGeneration,
				Kind:     DriftGenerationBehind,
				Live:     in.Generation.AppliedCommit,
			})
		}
	}

	if in.HasLive && len(in.LiveNodes) > 0 || (in.HasLive && len(in.State.Nodes) > 0) {
		for _, n := range in.State.Nodes {
			i := slices.IndexFunc(in.LiveNodes, func(seen model.NodeState) bool { return seen.Name == n.Name })
			if i < 0 {
				items = append(items, DriftItem{
					Category: DriftNode,
					Kind:     DriftMissingOnCluster,
					Subject:  n.Name,
				})
				continue
			}
			seen := in.LiveNodes[i]
			if seen.Version != in.Desired.Engine.Version {
				items = append(items, DriftItem{
					Category:   DriftNode,
					Kind:       DriftNodeEngineVersion,
					Subject:    n.Name,
					EngineType: in.Desired.Engine.Type,
					Desired:    in.Desired.Engine.Version,
					Live:       seen.Version,
				})
			}
			if n.ControlPlane != seen.ControlPlane {
				items = append(items, DriftItem{
					Category: DriftNode,
					Kind:     DriftNodeRoleMismatch,
					Subject:  n.Name,
				})
			}
			if seen.Address != n.PrivateAddress.String() {
				items = append(items, DriftItem{
					Category: DriftNode,
					Kind:     DriftNodeAddressMismatch,
					Subject:  n.Name,
					Recorded: n.PrivateAddress.String(),
					Live:     seen.Address,
				})
			}
			if seen.Architecture != n.Architecture {
				items = append(items, DriftItem{
					Category: DriftNode,
					Kind:     DriftNodeArchMismatch,
					Subject:  n.Name,
					Recorded: n.Architecture,
					Live:     seen.Architecture,
				})
			}
		}
		for _, seen := range in.LiveNodes {
			if !slices.ContainsFunc(in.State.Nodes, func(n clusterdir.Node) bool { return n.Name == seen.Name }) {
				items = append(items, DriftItem{
					Category: DriftNode,
					Kind:     DriftMissingInDir,
					Subject:  seen.Name,
				})
			}
		}
	}

	if !in.HasLive && !in.HasState {
		if len(in.Desired.Nodes) > 0 {
			items = append(items, DriftItem{
				Category: DriftNode,
				Kind:     DriftUnprovisionedNodes,
				Count:    len(in.Desired.Nodes),
			})
		}
		return Drift{Items: items}
	}

	if in.HasState && in.Desired.Engine != in.State.Engine {
		items = append(items, DriftItem{
			Category:  DriftEngine,
			Kind:      DriftEngineMismatch,
			Desired:   in.Desired.Engine.Type + " " + in.Desired.Engine.Version,
			Recorded:  in.State.Engine.Type + " " + in.State.Engine.Version,
			Immutable: true,
		})
	}

	seenDrift := map[string]bool{}
	if in.HasState {
		c, s := in.Desired.Components, in.State.Components
		if c.Zot != "" && s.Zot != "" && c.Zot != s.Zot {
			seenDrift["zot"] = true
			items = append(items, DriftItem{
				Category:  DriftComponent,
				Kind:      DriftComponentImmutable,
				Subject:   "zot",
				Desired:   c.Zot,
				Recorded:  s.Zot,
				Immutable: true,
			})
		}
		if c.CertManager != "" && s.CertManager != "" && c.CertManager != s.CertManager {
			seenDrift["cert_manager"] = true
			items = append(items, DriftItem{
				Category:  DriftComponent,
				Kind:      DriftComponentImmutable,
				Subject:   "cert_manager",
				Desired:   c.CertManager,
				Recorded:  s.CertManager,
				Immutable: true,
			})
		}
		if c.Server != "" && c.Server != s.Server {
			seenDrift["server"] = true
			items = append(items, DriftItem{
				Category: DriftComponent,
				Kind:     DriftComponentDesiredDiff,
				Subject:  "server",
				Desired:  c.Server,
				Recorded: s.Server,
			})
		}
		if c.MetricsServer != "" && c.MetricsServer != s.MetricsServer {
			seenDrift["metrics_server"] = true
			items = append(items, DriftItem{
				Category: DriftComponent,
				Kind:     DriftComponentDesiredDiff,
				Subject:  "metrics_server",
				Desired:  c.MetricsServer,
				Recorded: s.MetricsServer,
			})
		}
		if in.HasLive && !seenDrift["server"] && ConsoleLiveDrifted(in.Desired, in.State, in.Live) {
			items = append(items, DriftItem{
				Category: DriftComponent,
				Kind:     DriftComponentLiveDiff,
				Subject:  "server",
				Recorded: s.Server,
				Live:     in.Live.Console.Version,
			})
		}
		if !seenDrift["metrics_server"] && s.MetricsServer != "" {
			if !in.Desired.Features.MetricsServer {
				seenDrift["metrics_server"] = true
				items = append(items, DriftItem{
					Category: DriftComponent,
					Kind:     DriftComponentStateStale,
					Subject:  "metrics_server",
					Recorded: s.MetricsServer,
				})
			} else if in.HasLive && in.Live.Features.MetricsServer && in.Live.Features.MetricsServerVersion != s.MetricsServer {
				seenDrift["metrics_server"] = true
				items = append(items, DriftItem{
					Category: DriftComponent,
					Kind:     DriftComponentLiveDiff,
					Subject:  "metrics_server",
					Recorded: s.MetricsServer,
					Live:     in.Live.Features.MetricsServerVersion,
				})
			}
		}
		for _, prov := range slices.Sorted(maps.Keys(in.Desired.Storage.Providers)) {
			p := in.Desired.Storage.Providers[prov]
			if p.Version != "" && p.Version != in.State.Storage[prov] {
				seenDrift["storage/"+prov] = true
				items = append(items, DriftItem{
					Category: DriftStorage,
					Kind:     DriftStorageVersionDesiredDiff,
					Subject:  "storage/" + prov,
					Provider: prov,
					Desired:  p.Version,
					Recorded: in.State.Storage[prov],
				})
			}
		}
		for _, prov := range slices.Sorted(maps.Keys(in.State.Storage)) {
			stateVer := in.State.Storage[prov]
			if seenDrift["storage/"+prov] || stateVer == "" {
				continue
			}
			if _, ok := in.Desired.Storage.Providers[prov]; !ok {
				seenDrift["storage/"+prov] = true
				items = append(items, DriftItem{
					Category: DriftStorage,
					Kind:     DriftStorageVersionStateStale,
					Subject:  "storage/" + prov,
					Provider: prov,
					Recorded: stateVer,
				})
				continue
			}
			if in.HasLive {
				if ss, ok := findStorageState(in.Live.Storage, prov); ok && ss.Version != stateVer {
					seenDrift["storage/"+prov] = true
					items = append(items, DriftItem{
						Category: DriftStorage,
						Kind:     DriftStorageVersionLiveDiff,
						Subject:  "storage/" + prov,
						Provider: prov,
						Recorded: stateVer,
						Live:     ss.Version,
					})
				}
			}
		}
	}

	stateByName := make(map[string]clusterdir.Node, len(in.State.Nodes))
	for _, n := range in.State.Nodes {
		stateByName[n.Name] = n
	}
	for _, name := range sortedMapKeys(in.Desired.Nodes) {
		decl := in.Desired.Nodes[name]
		st, ok := stateByName[name]
		if !ok {
			items = append(items, DriftItem{
				Category: DriftNode,
				Kind:     DriftNodeDeclaredUnprovisioned,
				Subject:  name,
			})
			continue
		}
		if decl.ControlPlane != st.ControlPlane {
			items = append(items, DriftItem{
				Category:  DriftNode,
				Kind:      DriftNodeControlPlaneChanged,
				Subject:   name,
				Immutable: true,
			})
		}
		if decl.PrivateAddress.IsValid() && decl.PrivateAddress != st.PrivateAddress {
			items = append(items, DriftItem{
				Category:  DriftNode,
				Kind:      DriftNodePrivateAddressChanged,
				Subject:   name,
				Recorded:  st.PrivateAddress.String(),
				Desired:   decl.PrivateAddress.String(),
				Immutable: true,
			})
		}
		if decl.Target != "" && decl.Target != st.Target {
			items = append(items, DriftItem{
				Category: DriftNode,
				Kind:     DriftNodeTargetChanged,
				Subject:  name,
				Recorded: st.Target,
				Desired:  decl.Target,
			})
		}
	}
	if in.HasState {
		for _, st := range in.State.Nodes {
			if _, ok := in.Desired.Nodes[st.Name]; !ok {
				items = append(items, DriftItem{
					Category: DriftNode,
					Kind:     DriftNodeRemovedFromDesired,
					Subject:  st.Name,
				})
			}
		}
	}

	if !in.HasLive {
		var updates []ComponentUpdate
		if in.HasState {
			updates = AvailableUpdates(in.State)
		}
		return Drift{Items: items, Updates: updates}
	}

	defs := defaults.Load()
	if in.Live.Features.MetricsServer != in.Desired.Features.MetricsServer {
		if in.Desired.Features.MetricsServer {
			items = append(items, DriftItem{
				Category: DriftFeature,
				Kind:     DriftFeatureEnabledNotActive,
				Subject:  "metrics_server",
			})
		} else {
			items = append(items, DriftItem{
				Category: DriftFeature,
				Kind:     DriftFeatureActiveDisabled,
				Subject:  "metrics_server",
			})
		}
	} else if in.Desired.Features.MetricsServer && !seenDrift["metrics_server"] {
		wantVer := cmp.Or(in.Desired.Components.MetricsServer, in.State.Components.MetricsServer, defs.Components.MetricsServer)
		if wantVer != "" && in.Live.Features.MetricsServerVersion != wantVer {
			items = append(items, DriftItem{
				Category: DriftFeature,
				Kind:     DriftFeatureVersionMismatch,
				Subject:  "metrics_server",
				Desired:  wantVer,
				Live:     cmp.Or(in.Live.Features.MetricsServerVersion, "unknown"),
			})
		}
	}

	if in.Live.Domain != in.Desired.Domain {
		switch {
		case in.Desired.Domain != "" && in.Live.Domain == "":
			items = append(items, DriftItem{
				Category: DriftDomain,
				Kind:     DriftDomainDeclaredNotActive,
				Desired:  in.Desired.Domain,
			})
		case in.Desired.Domain == "" && in.Live.Domain != "":
			items = append(items, DriftItem{
				Category: DriftDomain,
				Kind:     DriftDomainActiveRemoved,
				Live:     in.Live.Domain,
			})
		default:
			items = append(items, DriftItem{
				Category: DriftDomain,
				Kind:     DriftDomainMismatch,
				Desired:  in.Desired.Domain,
				Live:     in.Live.Domain,
			})
		}
	}

	wantACME := toModelACME(in.Desired.ACME)
	if HasPublicAddress(in.State.Nodes) && in.Live.ACME != wantACME {
		items = append(items, DriftItem{
			Category: DriftACME,
			Kind:     DriftACMEMismatch,
		})
	}

	specByName := storageProviderSpecIndex(in.StorageSpecs)
	liveStorageByName := map[string]model.StorageProviderState{}
	for _, ls := range in.Live.Storage {
		if isBuiltInStorageProvider(ls.Name, specByName) {
			continue
		}
		liveStorageByName[ls.Name] = ls
	}
	storageProvNames := map[string]struct{}{}
	for prov := range in.Desired.Storage.Providers {
		storageProvNames[prov] = struct{}{}
	}
	for prov := range liveStorageByName {
		storageProvNames[prov] = struct{}{}
	}
	for _, provName := range slices.Sorted(maps.Keys(storageProvNames)) {
		wantProv, hasWantProv := in.Desired.Storage.Providers[provName]
		liveProv, hasLiveProv := liveStorageByName[provName]
		sp := specByName[provName]
		switch {
		case hasWantProv && !hasLiveProv:
			items = append(items, DriftItem{
				Category: DriftStorage,
				Kind:     DriftStorageProviderNotActive,
				Subject:  provName,
				Provider: provName,
			})
		case !hasWantProv && hasLiveProv:
			items = append(items, DriftItem{
				Category: DriftStorage,
				Kind:     DriftStorageProviderRemoved,
				Subject:  provName,
				Provider: provName,
			})
		case hasWantProv && hasLiveProv:
			if !seenDrift["storage/"+provName] && sp.Versioned {
				wantVer := cmp.Or(wantProv.Version, in.State.Storage[provName], defs.Storage[in.Desired.Engine.Type][provName])
				if wantVer != "" && liveProv.Version != wantVer {
					items = append(items, DriftItem{
						Category: DriftStorage,
						Kind:     DriftStorageProviderDesiredVersion,
						Subject:  "storage/" + provName,
						Provider: provName,
						Desired:  wantVer,
						Live:     cmp.Or(liveProv.Version, "unknown"),
					})
				}
			}
			wantProvOpts := nonEmptyMap(sp.EffectiveProviderOptions(rawProviderOptions(wantProv, sp)))
			liveProvOpts := nonEmptyMap(sp.EffectiveProviderOptions(liveProv.Options))
			if !maps.Equal(wantProvOpts, liveProvOpts) {
				items = append(items, DriftItem{
					Category: DriftStorage,
					Kind:     DriftStorageProviderOptionsMismatch,
					Subject:  provName,
					Provider: provName,
				})
			}
			liveBacks := make(map[string]model.StorageBackendState, len(liveProv.Backends))
			for _, lb := range liveProv.Backends {
				liveBacks[lb.Name] = lb
			}
			wantBacks := map[string]struct{}{}
			for _, bn := range wantProv.BackendNames(provName) {
				wantBacks[bn] = struct{}{}
			}
			allBacks := map[string]struct{}{}
			for bn := range wantBacks {
				allBacks[bn] = struct{}{}
			}
			for bn := range liveBacks {
				allBacks[bn] = struct{}{}
			}
			for _, bn := range slices.Sorted(maps.Keys(allBacks)) {
				_, hasWB := wantBacks[bn]
				lb, hasLB := liveBacks[bn]
				switch {
				case hasWB && !hasLB:
					items = append(items, DriftItem{
						Category: DriftStorage,
						Kind:     DriftStorageBackendNotActive,
						Subject:  bn,
						Provider: provName,
					})
				case !hasWB && hasLB:
					items = append(items, DriftItem{
						Category: DriftStorage,
						Kind:     DriftStorageBackendRemoved,
						Subject:  bn,
						Provider: provName,
					})
				case hasWB && hasLB:
					wantBackOpts := nonEmptyMap(sp.EffectiveBackendOptions(rawBackendOptions(wantProv, bn, sp)))
					liveBackOpts := nonEmptyMap(lb.Options)
					if !maps.Equal(wantBackOpts, liveBackOpts) {
						items = append(items, DriftItem{
							Category: DriftStorage,
							Kind:     DriftStorageBackendOptionsMismatch,
							Subject:  bn,
							Provider: provName,
						})
					}
				}
			}
		}
	}

	for _, s := range in.Live.Storage {
		if isBuiltInStorageProvider(s.Name, specByName) {
			continue
		}
		if !s.Ready {
			shorthand := len(s.Backends) == 0 || (len(s.Backends) == 1 && s.Backends[0].Name == s.Name)
			items = append(items, DriftItem{
				Category:  DriftStorage,
				Kind:      DriftStorageProviderNotReady,
				Subject:   s.Name,
				Provider:  s.Name,
				Shorthand: shorthand,
			})
			continue
		}
		for _, b := range s.Backends {
			if !b.Ready && b.Name != "" {
				items = append(items, DriftItem{
					Category: DriftStorage,
					Kind:     DriftStorageBackendNotReady,
					Subject:  b.Name,
					Provider: s.Name,
				})
			}
		}
	}

	var updates []ComponentUpdate
	if in.HasState {
		updates = AvailableUpdates(in.State)
	}
	return Drift{Items: items, Updates: updates}
}

type driftPolicy struct {
	allowDomain            bool
	excludeStorageProvider string
	allowStorageNotReady   bool
	allowNotReadyProvider  string
}

func checkClusterVsStateDrift(desired clusterdir.Cluster, state clusterdir.State, hasState bool) error {
	ref := desired.Ref
	if !hasState {
		if len(desired.Nodes) > 0 {
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{{Category: DriftNode, Kind: DriftUnprovisionedNodes, Count: len(desired.Nodes)}},
				Message: fmt.Sprintf("cluster.yaml declares unprovisioned nodes; run mooctl -c %s cluster apply first", ref),
			}
		}
		return nil
	}
	if desired.Engine != state.Engine {
		return &DriftError{
			Ref: ref,
			Items: []DriftItem{{
				Category:  DriftEngine,
				Kind:      DriftEngineMismatch,
				Desired:   desired.Engine.Type + " " + desired.Engine.Version,
				Recorded:  state.Engine.Type + " " + state.Engine.Version,
				Immutable: true,
			}},
			Message: fmt.Sprintf("cluster.yaml has unapplied engine drift (%s %s vs %s %s); run mooctl -c %s cluster apply first",
				desired.Engine.Type, desired.Engine.Version, state.Engine.Type, state.Engine.Version, ref),
		}
	}
	c, s := desired.Components, state.Components
	if c.Zot != "" && s.Zot != "" && c.Zot != s.Zot {
		return &DriftError{
			Ref:     ref,
			Items:   []DriftItem{{Category: DriftComponent, Kind: DriftComponentImmutable, Subject: "zot", Desired: c.Zot, Recorded: s.Zot, Immutable: true}},
			Message: fmt.Sprintf("cluster.yaml has unapplied component zot drift; run mooctl -c %s cluster apply first", ref),
		}
	}
	if c.CertManager != "" && s.CertManager != "" && c.CertManager != s.CertManager {
		return &DriftError{
			Ref:     ref,
			Items:   []DriftItem{{Category: DriftComponent, Kind: DriftComponentImmutable, Subject: "cert_manager", Desired: c.CertManager, Recorded: s.CertManager, Immutable: true}},
			Message: fmt.Sprintf("cluster.yaml has unapplied component cert_manager drift; run mooctl -c %s cluster apply first", ref),
		}
	}
	if c.Server != "" && c.Server != s.Server {
		return &DriftError{
			Ref:     ref,
			Items:   []DriftItem{{Category: DriftComponent, Kind: DriftComponentDesiredDiff, Subject: "server", Desired: c.Server, Recorded: s.Server}},
			Message: fmt.Sprintf("cluster.yaml has unapplied component server drift; run mooctl -c %s cluster apply first", ref),
		}
	}
	if c.MetricsServer != "" && c.MetricsServer != s.MetricsServer {
		return &DriftError{
			Ref:     ref,
			Items:   []DriftItem{{Category: DriftComponent, Kind: DriftComponentDesiredDiff, Subject: "metrics_server", Desired: c.MetricsServer, Recorded: s.MetricsServer}},
			Message: fmt.Sprintf("cluster.yaml has unapplied component metrics_server drift; run mooctl -c %s cluster apply first", ref),
		}
	}
	for _, prov := range slices.Sorted(maps.Keys(desired.Storage.Providers)) {
		p := desired.Storage.Providers[prov]
		if p.Version != "" && p.Version != state.Storage[prov] {
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{{Category: DriftStorage, Kind: DriftStorageVersionDesiredDiff, Subject: "storage/" + prov, Provider: prov, Desired: p.Version, Recorded: state.Storage[prov]}},
				Message: fmt.Sprintf("cluster.yaml has unapplied storage/%s version drift; run mooctl -c %s cluster apply first", prov, ref),
			}
		}
	}
	stateByName := make(map[string]clusterdir.Node, len(state.Nodes))
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
	}
	for _, name := range sortedMapKeys(desired.Nodes) {
		decl := desired.Nodes[name]
		stNode, ok := stateByName[name]
		if !ok {
			if decl.Target == "" && !decl.ControlPlane {
				continue
			}
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{{Category: DriftNode, Kind: DriftNodeDeclaredUnprovisioned, Subject: name}},
				Message: fmt.Sprintf("cluster.yaml has unapplied node %s; run mooctl -c %s cluster apply first", name, ref),
			}
		}
		if decl.Target != "" && decl.Target != stNode.Target {
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{{Category: DriftNode, Kind: DriftNodeTargetChanged, Subject: name, Recorded: stNode.Target, Desired: decl.Target}},
				Message: fmt.Sprintf("cluster.yaml has unapplied target change on %s; run mooctl -c %s cluster apply first", name, ref),
			}
		}
		if decl.ControlPlane != stNode.ControlPlane {
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{{Category: DriftNode, Kind: DriftNodeControlPlaneChanged, Subject: name, Immutable: true}},
				Message: fmt.Sprintf("cluster.yaml has unapplied control_plane change on %s; run mooctl -c %s cluster apply first", name, ref),
			}
		}
		if decl.PrivateAddress.IsValid() && decl.PrivateAddress != stNode.PrivateAddress {
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{{Category: DriftNode, Kind: DriftNodePrivateAddressChanged, Subject: name, Recorded: stNode.PrivateAddress.String(), Desired: decl.PrivateAddress.String(), Immutable: true}},
				Message: fmt.Sprintf("cluster.yaml has unapplied private_address change on %s; run mooctl -c %s cluster apply first", name, ref),
			}
		}
	}
	for _, stNode := range state.Nodes {
		if _, ok := desired.Nodes[stNode.Name]; !ok {
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{{Category: DriftNode, Kind: DriftNodeRemovedFromDesired, Subject: stNode.Name}},
				Message: fmt.Sprintf("cluster.yaml removed %s without applying; run mooctl -c %s cluster apply first", stNode.Name, ref),
			}
		}
	}
	return nil
}

func checkLiveDrift(desired clusterdir.Cluster, state clusterdir.State, hasState bool, live model.ClusterState, specs []model.StorageProviderSpec, policy driftPolicy) error {
	drift := DetectDrift(DriftInput{
		Desired:      desired,
		State:        state,
		HasState:     hasState,
		Live:         live,
		HasLive:      true,
		StorageSpecs: specs,
	})
	ref := desired.Ref
	specByName := storageProviderSpecIndex(specs)

	var storageItems []DriftItem
	for _, item := range drift.Items {
		switch item.Category {
		case DriftFeature:
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{item},
				Message: fmt.Sprintf("cluster.yaml has unapplied feature drift; run mooctl -c %s cluster apply first", ref),
			}
		case DriftComponent:
			if item.Subject == "metrics_server" && (item.Kind == DriftComponentLiveDiff || item.Kind == DriftComponentStateStale) {
				return &DriftError{
					Ref:     ref,
					Items:   []DriftItem{item},
					Message: fmt.Sprintf("cluster.yaml has unapplied feature drift; run mooctl -c %s cluster apply first", ref),
				}
			}
			if item.Subject == "server" && item.Kind == DriftComponentLiveDiff {
				return &DriftError{
					Ref:     ref,
					Items:   []DriftItem{item},
					Message: fmt.Sprintf("cluster.yaml has unapplied server drift; run mooctl -c %s cluster apply first", ref),
				}
			}
		case DriftACME:
			return &DriftError{
				Ref:     ref,
				Items:   []DriftItem{item},
				Message: fmt.Sprintf("cluster.yaml has unapplied ACME drift; run mooctl -c %s cluster apply first", ref),
			}
		case DriftDomain:
			if !policy.allowDomain {
				return &DriftError{
					Ref:     ref,
					Items:   []DriftItem{item},
					Message: fmt.Sprintf("cluster.yaml has unapplied domain drift; run mooctl -c %s cluster apply first", ref),
				}
			}
		case DriftStorage:
			if isBuiltInStorageProvider(item.Provider, specByName) {
				continue
			}
			if policy.excludeStorageProvider != "" && item.Provider == policy.excludeStorageProvider {
				continue
			}
			if item.Kind == DriftStorageProviderNotReady || item.Kind == DriftStorageBackendNotReady {
				if policy.allowStorageNotReady || (policy.allowNotReadyProvider != "" && item.Provider == policy.allowNotReadyProvider) {
					continue
				}
				if _, declared := desired.Storage.Providers[item.Provider]; !declared {
					continue
				}
			}
			storageItems = append(storageItems, item)
		}
	}
	if len(storageItems) > 0 {
		return &DriftError{
			Ref:     ref,
			Items:   storageItems,
			Message: fmt.Sprintf("cluster.yaml has unapplied storage drift; run mooctl -c %s cluster apply first", ref),
		}
	}
	return nil
}

func toModelACME(a clusterdir.ACME) model.ACMEConfig {
	return model.ACMEConfig{
		Email:  a.Email,
		Server: a.Server,
		CA:     a.CA,
	}
}

func toModelFeatures(f clusterdir.Features, msVersion string) model.ClusterFeatures {
	out := model.ClusterFeatures{
		MetricsServer: f.MetricsServer,
	}
	if f.MetricsServer {
		out.MetricsServerVersion = msVersion
	}
	return out
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := slices.Collect(maps.Keys(m))
	slices.SortFunc(keys, clusterdir.CompareNames)
	return keys
}
