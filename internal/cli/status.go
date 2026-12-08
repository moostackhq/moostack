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

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/tui"
)

func clusterStatus(ctx context.Context, env Env, cmd *cli.Command) error {
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	nodes, err := d.Nodes()
	if err != nil {
		return err
	}
	p := statusPrinter{out: env.Stdout, st: tui.StyleFor(env.Stdout)}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		p.header(d.Cluster.Ref, d.Cluster.K3s, "")
		if len(nodes) > 0 {
			p.dirNodes(nodes)
			return errors.New("the cluster directory has nodes but no control plane")
		}
		fmt.Fprintln(env.Stdout, "\nNo nodes.")
		return nil
	}
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.K3s, "")
		p.dirNodes(nodes)
		return fmt.Errorf("the control plane can't be reached, so this is the cluster directory alone: %w", err)
	}
	defer cpClient.Close()

	orch := orchestratorThrough(env, cpClient)
	onCluster, err := orch.Nodes(ctx)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.K3s, "")
		p.dirNodes(nodes)
		return err
	}
	envs, err := orch.Environments(ctx)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.K3s, "")
		return err
	}
	apps, err := orch.Apps(ctx)
	if err != nil {
		p.header(d.Cluster.Ref, d.Cluster.K3s, "")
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
				ready: "not on the cluster",
				cols:  [6]string{tui.Clean(n.Name), role, "", tui.Clean(n.Architecture), mib(n.MemoryMiB), n.PrivateAddress.String()},
			})
			drift = append(drift, n.Name+" is in the cluster directory but not on the cluster")
			continue
		}
		seen := onCluster[i]
		nodeRows = append(nodeRows, statusNodeRow{
			ready: tui.Clean(seen.Ready),
			cols:  [6]string{tui.Clean(n.Name), role, tui.Clean(seen.Version), tui.Clean(seen.Architecture), capacity(seen), n.PrivateAddress.String()},
		})
		if seen.Version != d.Cluster.K3s {
			drift = append(drift, fmt.Sprintf("%s runs k3s %s, the cluster directory pins %s", n.Name, seen.Version, d.Cluster.K3s))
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
				ready: tui.Clean(seen.Ready),
				cols:  [6]string{tui.Clean(seen.Name), "", tui.Clean(seen.Version), tui.Clean(seen.Architecture), capacity(seen), tui.Clean(seen.Address)},
			})
			drift = append(drift, seen.Name+" is on the cluster but not in the cluster directory; remove it with mooctl cluster node-remove "+seen.Name)
		}
	}

	projects, envCount, appCount := buildProjectTree(envs, apps)
	counts := strings.Join([]string{
		plural(len(nodeRows), "node"),
		plural(len(projects), "project"),
		plural(envCount, "environment"),
		plural(appCount, "app"),
	}, "  ")
	p.header(d.Cluster.Ref, d.Cluster.K3s, counts)

	p.liveNodes(nodeRows)
	p.projects(projects)

	if len(drift) > 0 {
		fmt.Fprintf(p.out, "\n%s\n", p.st.Yellow("Drift:"))
		for _, s := range drift {
			fmt.Fprintln(p.out, "- "+tui.Clean(s))
		}
	}
	return nil
}

type statusPrinter struct {
	out io.Writer
	st  tui.Style
}

func (p statusPrinter) header(ref, version, counts string) {
	meta := "k3s " + tui.Clean(version)
	if counts != "" {
		meta += "  " + counts
	}
	fmt.Fprintf(p.out, "Cluster %s  %s\n", p.st.Bold(tui.Clean(ref)), p.st.Dim(meta))
}

type statusNodeRow struct {
	ready string
	cols  [6]string
}

func nodeStatus(ready string) (ok bool, note string, warn bool) {
	ready = strings.TrimSpace(ready)
	if ready == "" {
		return false, "(?)", false
	}
	if ready == "yes" {
		return true, "", false
	}
	if suffix, ok := strings.CutPrefix(ready, "yes,"); ok {
		if suffix = strings.TrimSpace(suffix); suffix != "" {
			return true, "(" + suffix + ")", true
		}
		return true, "", false
	}
	if ready == "no" {
		return false, "(not ready)", false
	}
	if suffix, ok := strings.CutPrefix(ready, "no,"); ok {
		if suffix = strings.TrimSpace(suffix); suffix != "" {
			return false, "(not ready, " + suffix + ")", false
		}
		return false, "(not ready)", false
	}
	return false, "(" + ready + ")", false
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
		ok, note, warn := nodeStatus(r.ready)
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

type statusProject struct {
	name string
	envs []statusEnvironment
}

type statusEnvironment struct {
	name string
	apps []model.AppState
}

func buildProjectTree(envs []model.EnvironmentRef, apps []model.AppState) (projects []statusProject, envCount, appCount int) {
	byEnv := map[model.EnvironmentRef][]model.AppState{}
	for _, e := range envs {
		if _, ok := byEnv[e]; !ok {
			byEnv[e] = nil
		}
	}
	for _, a := range apps {
		ref := model.EnvironmentRef{Project: a.Project, Name: a.Environment}
		byEnv[ref] = append(byEnv[ref], a)
	}
	if len(byEnv) == 0 {
		return nil, 0, 0
	}
	refs := make([]model.EnvironmentRef, 0, len(byEnv))
	for ref := range byEnv {
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, model.EnvironmentRef.Compare)
	for _, ref := range refs {
		envApps := byEnv[ref]
		slices.SortFunc(envApps, func(a, b model.AppState) int { return cmp.Compare(a.Name, b.Name) })
		appCount += len(envApps)
		envCount++
		if len(projects) == 0 || projects[len(projects)-1].name != ref.Project {
			projects = append(projects, statusProject{name: ref.Project})
		}
		last := &projects[len(projects)-1]
		last.envs = append(last.envs, statusEnvironment{name: ref.Name, apps: envApps})
	}
	return projects, envCount, appCount
}

func (p statusPrinter) projects(projects []statusProject) {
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
		fmt.Fprintf(p.out, "  %s\n", p.st.Bold(tui.Clean(proj.name)))
		for eIdx, e := range proj.envs {
			lastE := eIdx == len(proj.envs)-1
			eBranch, eCont := tr.Tee, tr.Bar
			if lastE {
				eBranch, eCont = tr.End, tr.Space
			}
			if len(e.apps) == 0 {
				fmt.Fprintf(p.out, "  %s%s  %s\n", p.st.Dim(eBranch), tui.Clean(e.name), p.st.Dim("(no apps)"))
				continue
			}
			fmt.Fprintf(p.out, "  %s%s\n", p.st.Dim(eBranch), tui.Clean(e.name))
			appW, readyW := 0, 0
			for _, a := range e.apps {
				appW = max(appW, utf8.RuneCountInString(tui.Clean(a.Name)))
				readyW = max(readyW, len(fmt.Sprintf("%d/%d", a.Ready, a.Want)))
			}
			prefixPad := strings.Repeat(" ", 2+appW+2+readyW+2)
			for aIdx, a := range e.apps {
				lastA := aIdx == len(e.apps)-1
				aBranch, aCont := tr.Tee, tr.Bar
				if lastA {
					aBranch, aCont = tr.End, tr.Space
				}
				rawReady := fmt.Sprintf("%d/%d", a.Ready, a.Want)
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
				if len(a.Hosts) > 0 {
					hosts := make([]string, len(a.Hosts))
					for i, h := range a.Hosts {
						hosts[i] = tui.Clean(h)
					}
					readyPad := strings.Repeat(" ", readyW-len(rawReady))
					line += readyPad + "  " + strings.Join(hosts, ", ")
				}
				fmt.Fprintln(p.out, strings.TrimRight(line, " "))
				for _, img := range uniqueShortImages(a.Images) {
					fmt.Fprintf(p.out, "  %s%s%s\n", p.st.Dim(eCont+aCont), prefixPad, p.st.Dim(img))
				}
			}
		}
	}
}

func uniqueShortImages(images []string) []string {
	var out []string
	for _, image := range images {
		if image = shortImage(strings.TrimSpace(tui.Clean(image))); image != "" && !slices.Contains(out, image) {
			out = append(out, image)
		}
	}
	return out
}

const shortDigest = 12

func shortImage(image string) string {
	name, digest, ok := strings.Cut(image, "@")
	if !ok {
		return image
	}
	algorithm, hex, ok := strings.Cut(digest, ":")
	if !ok || len(hex) <= shortDigest {
		return image
	}
	return name + "@" + algorithm + ":" + hex[:shortDigest]
}

func capacity(n model.NodeState) string {
	if n.MemoryMiB == 0 {
		return ""
	}
	return mib(n.MemoryMiB)
}

func mib(n int) string { return fmt.Sprintf("%d MiB", n) }
