package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/tui"
)

func clusterStatus(ctx context.Context, env Env, cmd *cli.Command) error {
	if directClient, targetURL, ok, err := resolveDirectAPIClient(env, cmd, false); err != nil {
		return err
	} else if ok {
		return renderDirectClusterStatus(ctx, env, directClient, targetURL)
	}
	d, err := openCluster(env, cmd)
	if err != nil {
		if errors.Is(err, errNoActiveCluster) {
			directClient, targetURL, ok, derr := resolveDirectAPIClient(env, cmd, true)
			if derr != nil {
				return derr
			}
			if ok {
				return renderDirectClusterStatus(ctx, env, directClient, targetURL)
			}
		}
		return err
	}
	ctx, stop := interrupt.Context(ctx, func(code int) {
		env.Exit(code)
	})
	defer stop()
	p := statusPrinter{out: env.Stdout, st: tui.StyleFor(env.Stdout)}
	cp, ok, err := resolveControlPlaneSSH(ctx, env, d, false)
	if err != nil {
		if errors.Is(err, errControlPlaneNotProvisioned) {
			ok = false
		} else {
			return err
		}
	}
	if !ok {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		p.summary(toModelFeatures(d.Cluster.Features, ""), declaredStorageStates(d.Cluster.Storage), d.Cluster.Storage.EffectiveDefault())
		fmt.Fprintln(env.Stdout, "\nNo nodes.")
		if drift := formatClusterDrift(d.Cluster.Ref, cluster.DetectDrift(cluster.DriftInput{
			Desired:      d.Cluster,
			StorageSpecs: orchestratorForCheck(env).Capabilities().StorageProviders,
		})); len(drift) > 0 {
			p.drift(drift)
		}
		return nil
	}
	pin, hasPin, _ := lookupControlPlanePin(env, d.Cluster.Ref)
	var cpPinPtr *hostkeys.ControlPlanePin
	if hasPin {
		cpPinPtr = &pin
	}
	cpNodes := cluster.NodesFromPin(pin, cp)
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		p.dirNodes(cpNodes)
		return fmt.Errorf("the control plane of %s can't be reached, so this is the cluster directory alone: %w", d.Cluster.Ref, err)
	}
	defer cpClient.Close()

	orch, err := orchestratorThrough(env, d.Cluster, cpClient)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		p.dirNodes(cpNodes)
		return err
	}
	apiClient, cleanupAPI, err := sshAPIClient(ctx, env, d.Cluster, cp, cpClient, orch)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		p.dirNodes(cpNodes)
		return err
	}
	defer cleanupAPI()

	statusResp, err := apiClient.ClusterStatus(ctx)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.Engine, "")
		if se, ok := errors.AsType[*apiclient.StatusError](err); !ok || se.Code == "nodes_read_failed" {
			p.dirNodes(cpNodes)
		}
		return err
	}
	onCluster := statusResp.Nodes
	liveState := statusResp.State
	envs := statusResp.Environments
	apps := statusResp.Apps
	storageSpecs := statusResp.StorageProviders
	if len(storageSpecs) == 0 {
		storageSpecs = orch.Capabilities().StorageProviders
	}
	state, hasState := cluster.StateFromServer(statusResp.ClusterState, statusResp.NodeRecords, onCluster, liveState, cpPinPtr)
	if state.Engine.Type == "" {
		state.Engine.Type = d.Cluster.Engine.Type
	}
	if state.Engine.Version == "" {
		state.Engine.Version = d.Cluster.Engine.Version
	}
	nodes := state.Nodes

	var nodeRows []statusNodeRow
	for _, n := range nodes {
		role := roleName(n.ControlPlane)
		i := slices.IndexFunc(onCluster, func(seen model.NodeState) bool { return seen.Name == n.Name })
		if i < 0 {
			mem := ""
			if n.MemoryMiB > 0 {
				mem = mib(n.MemoryMiB)
			}
			addr := ""
			if n.PrivateAddress.IsValid() {
				addr = n.PrivateAddress.String()
			}
			nodeRows = append(nodeRows, statusNodeRow{
				missing: true,
				cols:    [6]string{tui.Clean(n.Name), role, "", tui.Clean(n.Architecture), mem, addr},
			})
			continue
		}
		seen := onCluster[i]
		addr := n.PrivateAddress.String()
		if !n.PrivateAddress.IsValid() {
			addr = tui.Clean(seen.Address)
		}
		nodeRows = append(nodeRows, statusNodeRow{
			readiness: seen.Readiness,
			cordoned:  seen.Cordoned,
			cols:      [6]string{tui.Clean(n.Name), role, tui.Clean(seen.Version), tui.Clean(seen.Architecture), capacity(seen), addr},
		})
	}
	for _, seen := range onCluster {
		if !slices.ContainsFunc(nodes, func(n cluster.Node) bool { return n.Name == seen.Name }) {
			nodeRows = append(nodeRows, statusNodeRow{
				readiness: seen.Readiness,
				cordoned:  seen.Cordoned,
				cols:      [6]string{tui.Clean(seen.Name), "", tui.Clean(seen.Version), tui.Clean(seen.Architecture), capacity(seen), tui.Clean(seen.Address)},
			})
		}
	}

	detected := cluster.DetectDrift(cluster.DriftInput{
		Desired:      d.Cluster,
		State:        state,
		HasState:     hasState,
		Live:         liveState,
		LiveNodes:    onCluster,
		HasLive:      true,
		StorageSpecs: storageSpecs,
	})
	drift := formatClusterDrift(d.Cluster.Ref, detected)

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

	if len(detected.Updates) > 0 {
		p.updates(detected.Updates)
	}

	if len(drift) > 0 {
		p.drift(drift)
	}
	return nil
}

func renderDirectClusterStatus(ctx context.Context, env Env, client *apiclient.Client, targetURL string) error {
	statusResp, err := client.ClusterStatus(ctx)
	if err != nil {
		return directAuthError(targetURL, err)
	}
	p := statusPrinter{out: env.Stdout, st: tui.StyleFor(env.Stdout)}
	var nodeRows []statusNodeRow
	for _, seen := range statusResp.Nodes {
		nodeRows = append(nodeRows, statusNodeRow{
			readiness: seen.Readiness,
			cordoned:  seen.Cordoned,
			cols:      [6]string{tui.Clean(seen.Name), roleName(seen.ControlPlane), tui.Clean(seen.Version), tui.Clean(seen.Architecture), capacity(seen), tui.Clean(seen.Address)},
		})
	}
	projects := model.GroupProjects(statusResp.Environments, statusResp.Apps)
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
	label := targetURL
	if statusResp.State.Domain != "" {
		label = statusResp.State.Domain
	}
	eng := clusterdir.Engine{Type: "cluster"}
	if statusResp.ClusterState != nil && statusResp.ClusterState.Engine.Type != "" {
		eng.Type = statusResp.ClusterState.Engine.Type
		eng.Version = statusResp.ClusterState.Engine.Version
	} else if len(statusResp.Nodes) > 0 && statusResp.Nodes[0].Version != "" {
		eng.Version = statusResp.Nodes[0].Version
	}
	defaultStorage := "local"
	if statusResp.ClusterState != nil && statusResp.ClusterState.Storage.Default != "" {
		defaultStorage = statusResp.ClusterState.Storage.Default
	}
	p.header(label, eng, counts)
	p.summary(statusResp.State.Features, statusResp.State.Storage, defaultStorage)
	if state, ok := cluster.StateFromServer(statusResp.ClusterState, statusResp.NodeRecords, statusResp.Nodes, statusResp.State, nil); ok {
		if !state.Components.IsZero() || len(state.Storage) > 0 {
			p.components(state.Components, state.Storage)
		}
		p.liveNodes(nodeRows)
		p.projects(projects)
		if updates := cluster.AvailableUpdates(state); len(updates) > 0 {
			p.updates(updates)
		}
		return nil
	}
	p.liveNodes(nodeRows)
	p.projects(projects)
	return nil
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

func (p statusPrinter) dirNodes(nodes []cluster.Node) {
	fmt.Fprintf(p.out, "\n%s\n", p.st.Bold("Nodes"))
	rows := make([][5]string, len(nodes))
	var widths [5]int
	for i, n := range nodes {
		mem := ""
		if n.MemoryMiB > 0 {
			mem = mib(n.MemoryMiB)
		}
		addr := ""
		if n.PrivateAddress.IsValid() {
			addr = n.PrivateAddress.String()
		}
		rows[i] = [5]string{tui.Clean(n.Name), roleName(n.ControlPlane), tui.Clean(n.Architecture), mem, addr}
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
