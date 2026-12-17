package cli

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/tui"
)

func clusterStatus(ctx context.Context, env Env, cmd *cli.Command) error {
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	state, hasState, err := d.State()
	if err != nil {
		return err
	}
	nodes := state.Nodes
	p := statusPrinter{out: env.Stdout, st: tui.StyleFor(env.Stdout)}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		if len(nodes) > 0 {
			p.dirNodes(nodes)
			return fmt.Errorf("cluster %s has nodes in its directory but no control plane", d.Cluster.Ref)
		}
		p.summary(toModelFeatures(d.Cluster.Features, ""), declaredStorageStates(d.Cluster.Storage), d.Cluster.Storage.EffectiveDefault())
		fmt.Fprintln(env.Stdout, "\nNo nodes.")
		if drift := statusDesiredDrift(d, state, hasState, model.ClusterState{}, false, orchestratorForCheck(env).Capabilities().StorageProviders); len(drift) > 0 {
			p.drift(drift)
		}
		return nil
	}
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		p.dirNodes(nodes)
		return fmt.Errorf("the control plane of %s can't be reached, so this is the cluster directory alone: %w", d.Cluster.Ref, err)
	}
	defer cpClient.Close()

	orch, err := orchestratorThrough(env, d.Cluster, cpClient)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		p.dirNodes(nodes)
		return err
	}
	onCluster, err := orch.Nodes(ctx)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		p.dirNodes(nodes)
		return err
	}
	liveState, err := orch.ClusterState(ctx)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		return err
	}
	envs, err := orch.Environments(ctx)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		return err
	}
	apps, err := orch.Apps(ctx)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		return err
	}

	var drift []string
	if applied, err := (remoteHost{cpClient}).appliedCommit(ctx); err != nil {
		drift = append(drift, err.Error())
	} else if applied != "" && !commitID.MatchString(applied) {
		drift = append(drift, fmt.Sprintf("the control plane's %s doesn't hold a commit: %q; operations are refused until it does", AppliedCommitFile, applied))
	} else if applied != "" {
		if repo, err := gitrepo.Open(ctx, d.Path); err == nil {
			if ok, err := repo.IsAncestor(ctx, applied); err == nil && !ok {
				drift = append(drift, fmt.Sprintf("the cluster applied commit %.12s, which the cluster directory doesn't have: fetch it", applied))
			}
		}
	}

	var nodeRows []statusNodeRow
	for _, n := range nodes {
		role := roleName(n.ControlPlane)
		i := slices.IndexFunc(onCluster, func(seen model.NodeState) bool { return seen.Name == n.Name })
		if i < 0 {
			nodeRows = append(nodeRows, statusNodeRow{
				missing: true,
				cols:    [6]string{tui.Clean(n.Name), role, "", tui.Clean(n.Architecture), mib(n.MemoryMiB), n.PrivateAddress.String()},
			})
			drift = append(drift, n.Name+" is in the cluster directory but not on the cluster")
			continue
		}
		seen := onCluster[i]
		nodeRows = append(nodeRows, statusNodeRow{
			readiness: seen.Readiness,
			cordoned:  seen.Cordoned,
			cols:      [6]string{tui.Clean(n.Name), role, tui.Clean(seen.Version), tui.Clean(seen.Architecture), capacity(seen), n.PrivateAddress.String()},
		})
		if seen.Version != d.Cluster.Engine.Version {
			drift = append(drift, fmt.Sprintf("%s runs %s %s, the cluster directory pins %s", n.Name, d.Cluster.Engine.Type, seen.Version, d.Cluster.Engine.Version))
		}
		if n.ControlPlane != seen.ControlPlane {
			drift = append(drift, n.Name+" is a control plane on one side and not on the other")
		}
		if seen.Address != n.PrivateAddress.String() {
			drift = append(drift, fmt.Sprintf("%s is at %s on the cluster, and at %s in the cluster directory", n.Name, seen.Address, n.PrivateAddress))
		}
		if seen.Architecture != n.Architecture {
			drift = append(drift, fmt.Sprintf("%s is %s on the cluster, and %s in the cluster directory", n.Name, seen.Architecture, n.Architecture))
		}
	}
	for _, seen := range onCluster {
		if !slices.ContainsFunc(nodes, func(n clusterdir.Node) bool { return n.Name == seen.Name }) {
			nodeRows = append(nodeRows, statusNodeRow{
				readiness: seen.Readiness,
				cordoned:  seen.Cordoned,
				cols:      [6]string{tui.Clean(seen.Name), "", tui.Clean(seen.Version), tui.Clean(seen.Architecture), capacity(seen), tui.Clean(seen.Address)},
			})
			drift = append(drift, seen.Name+" is on "+d.Cluster.Ref+" but not in the cluster directory; remove it with mooctl -c "+d.Cluster.Ref+" cluster node-remove "+seen.Name)
		}
	}

	drift = append(drift, statusDesiredDrift(d, state, hasState, liveState, true, orch.Capabilities().StorageProviders)...)

	projects := model.GroupProjects(envs, apps)
	envCount, appCount := 0, 0
	for _, proj := range projects {
		envCount += len(proj.Environments)
		for _, e := range proj.Environments {
			appCount += len(e.Apps)
		}
	}
	counts := strings.Join([]string{
		plural(len(nodeRows), "node"),
		plural(len(projects), "project"),
		plural(envCount, "environment"),
		plural(appCount, "app"),
	}, "  ")
	p.header(d.Cluster.Ref, d.Cluster.Engine, counts)
	p.summary(liveState.Features, liveState.Storage, d.Cluster.Storage.EffectiveDefault())
	if hasState && (!state.Components.IsZero() || len(state.Storage) > 0) {
		p.components(state.Components, state.Storage)
	}

	p.liveNodes(nodeRows)
	p.projects(projects)

	if hasState {
		if updates := availableComponentUpdates(state); len(updates) > 0 {
			p.updates(updates)
		}
	}

	if len(drift) > 0 {
		p.drift(drift)
	}
	return nil
}

func statusDesiredDrift(d *clusterdir.Dir, state clusterdir.State, hasState bool, live model.ClusterState, hasLive bool, specs []model.StorageProviderSpec) []string {
	var drift []string
	ref := d.Cluster.Ref
	applyHint := "run mooctl -c " + ref + " cluster apply"
	if !hasLive {
		if len(d.Cluster.Nodes) > 0 {
			drift = append(drift, fmt.Sprintf("cluster.yaml declares %s not yet provisioned; %s", plural(len(d.Cluster.Nodes), "node"), applyHint))
		}
		return drift
	}
	if hasState && d.Cluster.Engine != state.Engine {
		drift = append(drift, fmt.Sprintf("engine in cluster.yaml (%s %s) differs from cluster.state.yaml (%s %s; cannot change while provisioned)",
			d.Cluster.Engine.Type, d.Cluster.Engine.Version, state.Engine.Type, state.Engine.Version))
	}
	seenDrift := map[string]bool{}
	if hasState {
		for _, cd := range componentStateDrifts(d.Cluster.Components, state.Components) {
			seenDrift[cd.Name] = true
			if cd.Immutable {
				drift = append(drift, fmt.Sprintf("component %s in cluster.yaml (%s) differs from cluster.state.yaml (%s; cannot change while provisioned)", cd.Name, cd.DesiredVersion, cd.StateVersion))
			} else {
				drift = append(drift, fmt.Sprintf("component %s in cluster.yaml (%s) differs from cluster.state.yaml; %s", cd.Name, cd.DesiredVersion, applyHint))
			}
		}
		if !seenDrift["console"] && consoleLiveDrifted(d.Cluster, state, live) {
			drift = append(drift, fmt.Sprintf("component console on %s differs from cluster.state.yaml (%s); %s", ref, state.Components.Console, applyHint))
		}
		if !seenDrift["metrics_server"] && state.Components.MetricsServer != "" {
			if !d.Cluster.Features.MetricsServer {
				drift = append(drift, fmt.Sprintf("component metrics_server in cluster.state.yaml (%s) is stale while disabled; %s", state.Components.MetricsServer, applyHint))
			} else if live.Features.MetricsServer && live.Features.MetricsServerVersion != state.Components.MetricsServer {
				drift = append(drift, fmt.Sprintf("component metrics_server on %s differs from cluster.state.yaml (%s); %s", ref, state.Components.MetricsServer, applyHint))
			}
		}
		for _, sd := range storageStateDrifts(d.Cluster.Storage, state.Storage) {
			seenDrift[sd.Name] = true
			drift = append(drift, fmt.Sprintf("%s in cluster.yaml (%s) differs from cluster.state.yaml; %s", sd.Name, sd.DesiredVersion, applyHint))
		}
		for _, prov := range slices.Sorted(maps.Keys(state.Storage)) {
			stateVer := state.Storage[prov]
			if seenDrift["storage/"+prov] || stateVer == "" {
				continue
			}
			if _, ok := d.Cluster.Storage.Providers[prov]; !ok {
				drift = append(drift, fmt.Sprintf("storage/%s in cluster.state.yaml (%s) is stale while disabled; %s", prov, stateVer, applyHint))
				seenDrift["storage/"+prov] = true
				continue
			}
			if ss, ok := findStorageState(live.Storage, prov); ok && ss.Version != stateVer {
				drift = append(drift, fmt.Sprintf("storage/%s on %s differs from cluster.state.yaml (%s); %s", prov, ref, stateVer, applyHint))
				seenDrift["storage/"+prov] = true
			}
		}
	}
	stateByName := make(map[string]clusterdir.Node, len(state.Nodes))
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
	}
	for _, name := range sortedMapKeys(d.Cluster.Nodes) {
		decl := d.Cluster.Nodes[name]
		st, ok := stateByName[name]
		if !ok {
			drift = append(drift, fmt.Sprintf("%s is declared in cluster.yaml but not provisioned; %s", name, applyHint))
			continue
		}
		if decl.ControlPlane != st.ControlPlane {
			drift = append(drift, fmt.Sprintf("%s control_plane changed in cluster.yaml (cannot change while provisioned)", name))
		}
		if decl.PrivateAddress.IsValid() && decl.PrivateAddress != st.PrivateAddress {
			drift = append(drift, fmt.Sprintf("%s private_address changed in cluster.yaml (%s -> %s; cannot change while provisioned)", name, st.PrivateAddress, decl.PrivateAddress))
		}
		if decl.Target != st.Target {
			drift = append(drift, fmt.Sprintf("%s target changed in cluster.yaml (%s -> %s); %s", name, st.Target, decl.Target, applyHint))
		}
	}
	if hasState {
		for _, st := range state.Nodes {
			if _, ok := d.Cluster.Nodes[st.Name]; !ok {
				drift = append(drift, fmt.Sprintf("%s is provisioned but removed from cluster.yaml; %s", st.Name, applyHint))
			}
		}
	}
	wantFeatures := toModelFeatures(d.Cluster.Features, "")
	if live.Features.MetricsServer != wantFeatures.MetricsServer {
		if wantFeatures.MetricsServer {
			drift = append(drift, fmt.Sprintf("feature metrics_server is enabled in cluster.yaml but not active on %s; %s", ref, applyHint))
		} else {
			drift = append(drift, fmt.Sprintf("feature metrics_server is active on %s but disabled in cluster.yaml; %s", ref, applyHint))
		}
	}
	if live.Domain != d.Cluster.Domain {
		switch {
		case d.Cluster.Domain != "" && live.Domain == "":
			drift = append(drift, fmt.Sprintf("domain %s is declared in cluster.yaml but not active on %s; %s", d.Cluster.Domain, ref, applyHint))
		case d.Cluster.Domain == "" && live.Domain != "":
			drift = append(drift, fmt.Sprintf("domain %s is active on %s but removed from cluster.yaml; %s", live.Domain, ref, applyHint))
		default:
			drift = append(drift, fmt.Sprintf("domain is %s on %s, but cluster.yaml declares %s; %s", live.Domain, ref, d.Cluster.Domain, applyHint))
		}
	}
	wantACME := toModelACME(d.Cluster.ACME)
	if hasPublicAddress(state.Nodes) && live.ACME != wantACME {
		drift = append(drift, fmt.Sprintf("ACME configuration on %s differs from cluster.yaml; %s", ref, applyHint))
	}
	specByName := storageProviderSpecIndex(specs)
	liveStorageByName := map[string]model.StorageProviderState{}
	for _, ls := range live.Storage {
		if isBuiltInStorageProvider(ls.Name, specByName) {
			continue
		}
		liveStorageByName[ls.Name] = ls
	}
	storageProvNames := map[string]struct{}{}
	for prov := range d.Cluster.Storage.Providers {
		storageProvNames[prov] = struct{}{}
	}
	for prov := range liveStorageByName {
		storageProvNames[prov] = struct{}{}
	}
	for _, provName := range slices.Sorted(maps.Keys(storageProvNames)) {
		wantProv, hasWantProv := d.Cluster.Storage.Providers[provName]
		liveProv, hasLiveProv := liveStorageByName[provName]
		sp := specByName[provName]
		switch {
		case hasWantProv && !hasLiveProv:
			drift = append(drift, fmt.Sprintf("storage provider %s is declared in cluster.yaml but not active on %s; %s", provName, ref, applyHint))
		case !hasWantProv && hasLiveProv:
			drift = append(drift, fmt.Sprintf("storage provider %s is active on %s but removed from cluster.yaml; %s", provName, ref, applyHint))
		case hasWantProv && hasLiveProv:
			if !seenDrift["storage/"+provName] && sp.Versioned {
				wantVer := cmp.Or(wantProv.Version, state.Storage[provName], defaults.Load().Storage[d.Cluster.Engine.Type][provName])
				if wantVer != "" && liveProv.Version != wantVer {
					drift = append(drift, fmt.Sprintf("storage/%s on %s (%s) differs from desired version (%s); %s",
						provName, ref, cmp.Or(liveProv.Version, "unknown"), wantVer, applyHint))
				}
			}
			wantProvOpts := nonEmptyMap(sp.EffectiveProviderOptions(rawProviderOptions(wantProv, sp)))
			liveProvOpts := nonEmptyMap(sp.EffectiveProviderOptions(liveProv.Options))
			if !maps.Equal(wantProvOpts, liveProvOpts) {
				drift = append(drift, fmt.Sprintf("storage provider %s on %s differs from cluster.yaml; %s", provName, ref, applyHint))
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
					drift = append(drift, fmt.Sprintf("storage backend %s is declared in cluster.yaml but not active on %s; %s", bn, ref, applyHint))
				case !hasWB && hasLB:
					drift = append(drift, fmt.Sprintf("storage backend %s is active on %s but removed from cluster.yaml; %s", bn, ref, applyHint))
				case hasWB && hasLB:
					wantBackOpts := nonEmptyMap(sp.EffectiveBackendOptions(rawBackendOptions(wantProv, bn, sp)))
					liveBackOpts := nonEmptyMap(lb.Options)
					if !maps.Equal(wantBackOpts, liveBackOpts) {
						drift = append(drift, fmt.Sprintf("storage backend %s on %s differs from cluster.yaml; %s", bn, ref, applyHint))
					}
				}
			}
		}
	}
	for _, s := range live.Storage {
		if s.Name == "" {
			continue
		}
		if !s.Ready {
			if len(s.Backends) == 0 || (len(s.Backends) == 1 && s.Backends[0].Name == s.Name) {
				drift = append(drift, fmt.Sprintf("storage backend %s is not ready on %s; %s", s.Name, ref, applyHint))
			} else {
				drift = append(drift, fmt.Sprintf("storage provider %s is not ready on %s; %s", s.Name, ref, applyHint))
			}
			continue
		}
		for _, b := range s.Backends {
			if !b.Ready && b.Name != "" {
				drift = append(drift, fmt.Sprintf("storage backend %s is not ready on %s; %s", b.Name, ref, applyHint))
			}
		}
	}
	return drift
}

type statusPrinter struct {
	out io.Writer
	st  tui.Style
}

func (p statusPrinter) header(ref string, engine clusterdir.Engine, counts string) {
	meta := tui.Clean(engine.Type) + " " + tui.Clean(engine.Version)
	if counts != "" {
		meta += "  " + counts
	}
	fmt.Fprintf(p.out, "Cluster %s  %s\n", p.st.Bold(tui.Clean(ref)), p.st.Dim(meta))
}

func (p statusPrinter) summary(features model.ClusterFeatures, storage []model.StorageProviderState, defaultStorage string) {
	var enabled []string
	if features.MetricsServer {
		enabled = append(enabled, "metrics_server")
	}
	featLabel := "none"
	if len(enabled) > 0 {
		featLabel = strings.Join(enabled, ", ")
	}
	if defaultStorage == "" {
		defaultStorage = "local"
	}
	var backends []model.StorageBackendState
	for _, prov := range storage {
		if len(prov.Backends) == 0 && prov.Name != "" {
			backends = append(backends, model.StorageBackendState{Name: prov.Name, Ready: prov.Ready})
			continue
		}
		for _, b := range prov.Backends {
			b.Ready = b.Ready && prov.Ready
			backends = append(backends, b)
		}
	}
	if len(backends) == 0 {
		backends = []model.StorageBackendState{{Name: defaultStorage, Ready: true}}
	}
	slices.SortFunc(backends, func(a, b model.StorageBackendState) int {
		if a.Name == "local" && b.Name != "local" {
			return -1
		}
		if b.Name == "local" && a.Name != "local" {
			return 1
		}
		return cmp.Compare(a.Name, b.Name)
	})
	var storageLabels []string
	for _, s := range backends {
		name := tui.Clean(s.Name)
		if name == "" {
			continue
		}
		label := name
		if s.Name == defaultStorage {
			label += " (default)"
		}
		if !s.Ready {
			label += " (not ready)"
		}
		storageLabels = append(storageLabels, label)
	}
	if len(storageLabels) == 0 {
		storageLabels = []string{tui.Clean(defaultStorage) + " (default)"}
	}
	fmt.Fprintf(p.out, "%s\n", p.st.Dim("Features: "+featLabel+"  Storage: "+strings.Join(storageLabels, ", ")))
}

func (p statusPrinter) components(sc clusterdir.Components, storage map[string]string) {
	if line := formatProvisionedComponents(sc, storage); line != "" {
		fmt.Fprintf(p.out, "%s\n", p.st.Dim("Components: "+line))
	}
}

func (p statusPrinter) updates(updates []componentUpdate) {
	fmt.Fprintf(p.out, "\n%s\n", p.st.Bold("Updates available:"))
	for _, u := range updates {
		fmt.Fprintf(p.out, "- %s: %s -> %s\n", tui.Clean(u.Component), tui.Clean(u.Current), tui.Clean(u.Available))
	}
}

func (p statusPrinter) drift(items []string) {
	fmt.Fprintf(p.out, "\n%s\n", p.st.Yellow("Drift:"))
	for _, s := range items {
		fmt.Fprintln(p.out, "- "+tui.Clean(s))
	}
}

type statusNodeRow struct {
	missing   bool
	readiness model.NodeReadiness
	cordoned  bool
	cols      [6]string
}

func nodeStatus(r statusNodeRow) (ok bool, note string, warn bool) {
	if r.missing {
		return false, "(not on the cluster)", false
	}
	switch r.readiness {
	case model.NodeReady:
		if r.cordoned {
			return true, "(cordoned)", true
		}
		return true, "", false
	case model.NodeNotReady:
		if r.cordoned {
			return false, "(not ready, cordoned)", false
		}
		return false, "(not ready)", false
	default:
		if r.cordoned {
			return false, "(?, cordoned)", false
		}
		return false, "(?)", false
	}
}

func (p statusPrinter) liveNodes(rows []statusNodeRow) {
	fmt.Fprintf(p.out, "\n%s\n", p.st.Bold("Nodes"))
	var widths [6]int
	for _, r := range rows {
		for i, c := range r.cols {
			widths[i] = max(widths[i], utf8.RuneCountInString(c))
		}
	}
	for _, r := range rows {
		ok, note, warn := nodeStatus(r)
		mark := p.st.Bad()
		if ok {
			mark = p.st.OK()
		}
		line := formatColumns(r.cols[:], widths[:], note != "")
		if note != "" {
			if warn {
				line += "  " + p.st.Yellow(note)
			} else {
				line += "  " + p.st.Red(note)
			}
		}
		fmt.Fprintf(p.out, "  %s %s\n", mark, line)
	}
}

func (p statusPrinter) dirNodes(nodes []clusterdir.Node) {
	fmt.Fprintf(p.out, "\n%s\n", p.st.Bold("Nodes"))
	rows := make([][5]string, len(nodes))
	var widths [5]int
	for i, n := range nodes {
		rows[i] = [5]string{tui.Clean(n.Name), roleName(n.ControlPlane), tui.Clean(n.Architecture), mib(n.MemoryMiB), n.PrivateAddress.String()}
		for c, val := range rows[i] {
			widths[c] = max(widths[c], utf8.RuneCountInString(val))
		}
	}
	for _, r := range rows {
		fmt.Fprintf(p.out, "  %s\n", formatColumns(r[:], widths[:], false))
	}
}

func formatColumns(cols []string, widths []int, padLast bool) string {
	var parts []string
	lastNonEmpty := -1
	for i, w := range widths {
		if w > 0 {
			lastNonEmpty = i
		}
	}
	for i, val := range cols {
		if widths[i] == 0 {
			continue
		}
		if i == lastNonEmpty && !padLast {
			parts = append(parts, val)
		} else {
			parts = append(parts, padRight(val, widths[i]))
		}
	}
	joined := strings.Join(parts, "  ")
	if !padLast {
		return strings.TrimRight(joined, " ")
	}
	return joined
}

func padRight(s string, width int) string {
	if pad := width - utf8.RuneCountInString(s); pad > 0 {
		return s + strings.Repeat(" ", pad)
	}
	return s
}

func (p statusPrinter) projects(projects []model.ProjectGroup) {
	if len(projects) == 0 {
		fmt.Fprintf(p.out, "\n%s\n", p.st.Dim("No projects."))
		return
	}
	tr := p.st.Tree()
	fmt.Fprintf(p.out, "\n%s\n", p.st.Bold("Projects"))
	for pIdx, proj := range projects {
		if pIdx > 0 {
			fmt.Fprintln(p.out)
		}
		fmt.Fprintf(p.out, "  %s\n", p.st.Bold(tui.Clean(proj.Name)))
		for eIdx, e := range proj.Environments {
			lastE := eIdx == len(proj.Environments)-1
			eBranch, eCont := tr.Tee, tr.Bar
			if lastE {
				eBranch, eCont = tr.End, tr.Space
			}
			if len(e.Apps) == 0 {
				fmt.Fprintf(p.out, "  %s%s  %s\n", p.st.Dim(eBranch), tui.Clean(e.Name), p.st.Dim("(no apps)"))
				continue
			}
			fmt.Fprintf(p.out, "  %s%s\n", p.st.Dim(eBranch), tui.Clean(e.Name))
			appW, readyW := 0, 0
			for _, a := range e.Apps {
				appW = max(appW, utf8.RuneCountInString(tui.Clean(a.Name)))
				rawReady, _ := appReadyLabel(a)
				readyW = max(readyW, utf8.RuneCountInString(rawReady))
			}
			prefixPad := strings.Repeat(" ", 2+appW+2+readyW+2)
			for aIdx, a := range e.Apps {
				lastA := aIdx == len(e.Apps)-1
				aBranch, aCont := tr.Tee, tr.Bar
				if lastA {
					aBranch, aCont = tr.End, tr.Space
				}
				rawReady, cronOnly := appReadyLabel(a)
				var mark, readyText string
				switch {
				case a.Want == 0:
					mark, readyText = p.st.Idle(), p.st.Dim(rawReady)
				case a.Ready < a.Want:
					mark, readyText = p.st.Bad(), p.st.Red(rawReady)
				default:
					mark, readyText = p.st.OK(), p.st.Green(rawReady)
				}
				line := fmt.Sprintf("  %s%s %s  %s", p.st.Dim(eCont+aBranch), mark, padRight(tui.Clean(a.Name), appW), readyText)
				var extra []string
				if len(a.Hosts) > 0 {
					hosts := make([]string, len(a.Hosts))
					for i, h := range a.Hosts {
						hosts[i] = tui.Clean(h)
					}
					extra = append(extra, strings.Join(hosts, ", "))
				}
				if !cronOnly && len(a.Cron) > 0 {
					extra = append(extra, p.st.Dim(plural(len(a.Cron), "cron job")))
				}
				if len(extra) > 0 {
					readyPad := strings.Repeat(" ", readyW-utf8.RuneCountInString(rawReady))
					line += readyPad + "  " + strings.Join(extra, "  ")
				}
				fmt.Fprintln(p.out, strings.TrimRight(line, " "))
				for _, img := range uniqueShortImages(a.Images) {
					fmt.Fprintf(p.out, "  %s%s%s\n", p.st.Dim(eCont+aCont), prefixPad, p.st.Dim(img))
				}
			}
		}
	}
}

func appReadyLabel(a model.AppState) (raw string, cronOnly bool) {
	if a.Want == 0 && len(a.Cron) > 0 {
		return plural(len(a.Cron), "cron job"), true
	}
	return fmt.Sprintf("%d/%d", a.Ready, a.Want), false
}

func uniqueShortImages(images []string) []string {
	var out []string
	for _, image := range images {
		if image = model.ShortImage(strings.TrimSpace(tui.Clean(image))); image != "" && !slices.Contains(out, image) {
			out = append(out, image)
		}
	}
	return out
}

func capacity(n model.NodeState) string {
	if n.MemoryMiB <= 0 {
		return ""
	}
	return mib(n.MemoryMiB)
}

func mib(n int) string { return fmt.Sprintf("%d MiB", n) }
