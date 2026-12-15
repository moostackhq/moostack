package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

var errAborted = errors.New("aborted; nothing changed")

func yesFlag() *cli.BoolFlag {
	return &cli.BoolFlag{
		Name:    "yes",
		Aliases: []string{"y"},
		Usage:   "apply the plan without asking for confirmation",
	}
}

func cleanPlan(plan string) string {
	lines := strings.Split(strings.TrimSuffix(plan, "\n"), "\n")
	for i, line := range lines {
		lines[i] = tui.Clean(line)
	}
	return strings.Join(lines, "\n") + "\n"
}

func confirmPlan(ctx context.Context, env Env, cmd *cli.Command, plan string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	fmt.Fprint(env.Stderr, cleanPlan(plan))
	if cmd.Bool("yes") {
		return nil
	}
	t, closeTerminal := openTerminal(env)
	defer closeTerminal()
	if t == nil {
		return fmt.Errorf("%s asks for confirmation on a terminal, and there is none; pass -y or --yes to apply without asking", cmd.FullName())
	}
	fmt.Fprint(t, "Apply? [y/N]: ")
	line, err := readConfirmLine(ctx, t)
	if err != nil {
		return err
	}
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "y", "yes":
		return nil
	default:
		return errAborted
	}
}

func readTerminalLine(ctx context.Context, t terminal.Terminal) (string, error) {
	type answer struct {
		line string
		err  error
	}
	answered := make(chan answer, 1)
	go func() {
		line, err := t.ReadLine()
		answered <- answer{line, err}
	}()
	select {
	case a := <-answered:
		if ctx.Err() != nil {
			fmt.Fprintln(t)
			return "", context.Cause(ctx)
		}
		return a.line, a.err
	case <-ctx.Done():
		fmt.Fprintln(t)
		return "", context.Cause(ctx)
	}
}

func readConfirmLine(ctx context.Context, t terminal.Terminal) (string, error) {
	line, err := readTerminalLine(ctx, t)
	if err != nil {
		if ctx.Err() != nil {
			return "", context.Cause(ctx)
		}
		if errors.Is(err, io.EOF) {
			fmt.Fprintln(t)
			return "", errAborted
		}
		return "", fmt.Errorf("reading confirmation: %w", err)
	}
	return line, nil
}

func matchesAnyNode(resolved []netip.Addr, nodes []clusterdir.Node) bool {
	for _, addr := range resolved {
		if !addr.IsValid() {
			continue
		}
		a := addr.Unmap()
		for _, n := range nodes {
			if n.PrivateAddress.IsValid() && a == n.PrivateAddress.Unmap() {
				return true
			}
			if n.PublicAddress.IsValid() && a == n.PublicAddress.Unmap() {
				return true
			}
		}
	}
	return false
}

func formatDomainPlan(ref, was, domain string, resolved []netip.Addr, nodes []clusterdir.Node) string {
	var b strings.Builder
	ref, was, domain = tui.Clean(ref), tui.Clean(was), tui.Clean(domain)
	fmt.Fprintf(&b, "Plan for cluster %s:\n", ref)
	switch {
	case domain == "" && was == "":
		b.WriteString("  Domain: none (unchanged)\n")
		b.WriteString("  Console URL: removed\n")
		b.WriteString("  Default hosts: removed\n")
	case domain == "":
		fmt.Fprintf(&b, "  Domain: %s -> none\n", was)
		fmt.Fprintf(&b, "  Console URL: removed (was https://%s)\n", tui.Clean(clusterdir.ConsoleHost(was)))
		fmt.Fprintf(&b, "  Default hosts: removed (was *.%s)\n", was)
	case was == "":
		fmt.Fprintf(&b, "  Domain: none -> %s\n", domain)
		fmt.Fprintf(&b, "  Console URL: https://%s\n", tui.Clean(clusterdir.ConsoleHost(domain)))
		writeResolvedIPs(&b, resolved, nodes)
		fmt.Fprintf(&b, "  Default hosts: routes with default_host served under *.%s\n", domain)
	case domain == was:
		fmt.Fprintf(&b, "  Domain: %s (unchanged)\n", domain)
		fmt.Fprintf(&b, "  Console URL: https://%s\n", tui.Clean(clusterdir.ConsoleHost(domain)))
		writeResolvedIPs(&b, resolved, nodes)
		fmt.Fprintf(&b, "  Default hosts: served under *.%s\n", domain)
	default:
		fmt.Fprintf(&b, "  Domain: %s -> %s\n", was, domain)
		fmt.Fprintf(&b, "  Console URL: https://%s\n", tui.Clean(clusterdir.ConsoleHost(domain)))
		writeResolvedIPs(&b, resolved, nodes)
		fmt.Fprintf(&b, "  Default hosts: moved from *.%s to *.%s\n", was, domain)
	}
	return b.String()
}

func writeResolvedIPs(b *strings.Builder, resolved []netip.Addr, nodes []clusterdir.Node) {
	if len(resolved) == 0 {
		return
	}
	ips := make([]string, len(resolved))
	for i, a := range resolved {
		ips[i] = a.Unmap().String()
	}
	label := "Resolved IP"
	if len(ips) > 1 {
		label = "Resolved IPs"
	}
	fmt.Fprintf(b, "  %s: %s\n", label, strings.Join(ips, ", "))
	if !matchesAnyNode(resolved, nodes) {
		b.WriteString("  Warning: resolved IPs do not match any node's public or private address\n")
	}
}

func formatNodeAddPlan(ref string, node clusterdir.Node, cpName string, engine clusterdir.Engine) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Plan for cluster %s:\n", tui.Clean(ref))
	b.WriteString("  Action: add node\n")
	fmt.Fprintf(&b, "  Node: %s (%s)\n", tui.Clean(node.Name), roleName(node.ControlPlane))
	fmt.Fprintf(&b, "  SSH target: %s\n", tui.Clean(node.Target))
	fmt.Fprintf(&b, "  Host: %s, %d MiB RAM\n", tui.Clean(node.Architecture), node.MemoryMiB)
	if node.Interface != "" {
		fmt.Fprintf(&b, "  Private address: %s (%s)\n", node.PrivateAddress, tui.Clean(node.Interface))
	} else {
		fmt.Fprintf(&b, "  Private address: %s\n", node.PrivateAddress)
	}
	if node.PublicAddress.IsValid() {
		fmt.Fprintf(&b, "  Public address: %s\n", node.PublicAddress)
	} else {
		b.WriteString("  Public address: none\n")
	}
	if node.ControlPlane {
		fmt.Fprintf(&b, "  %s: %s (install control plane)\n", tui.Clean(engine.Type), tui.Clean(engine.Version))
	} else {
		fmt.Fprintf(&b, "  %s: %s (join %s)\n", tui.Clean(engine.Type), tui.Clean(engine.Version), tui.Clean(cpName))
	}
	return b.String()
}

type nodeRemovePlan struct {
	ref           string
	name          string
	controlPlane  bool
	target        string
	hostKey       ssh.PublicKey
	inDir         bool
	onCluster     bool
	lastNode      bool
	withoutCP     bool
	hostReachable bool
	loseVolumes   bool
}

func formatNodeRemovePlan(p nodeRemovePlan) string {
	var b strings.Builder
	ref, name, target := tui.Clean(p.ref), tui.Clean(p.name), tui.Clean(p.target)
	fmt.Fprintf(&b, "Plan for cluster %s:\n", ref)
	b.WriteString("  Action: remove node\n")
	fmt.Fprintf(&b, "  Node: %s (%s)\n", name, roleName(p.controlPlane))
	if target != "" {
		fmt.Fprintf(&b, "  SSH target: %s\n", target)
	} else {
		b.WriteString("  SSH target: unknown (not in cluster directory)\n")
	}
	b.WriteString("  Consequences:\n")
	switch {
	case p.withoutCP:
		if p.hostReachable && p.controlPlane {
			fmt.Fprintf(&b, "    - uninstall k3s and registry from %s\n", target)
		} else if p.hostReachable {
			fmt.Fprintf(&b, "    - uninstall k3s from %s (control plane unreachable)\n", target)
		} else {
			fmt.Fprintf(&b, "    - %s is unreachable; --unreachable leaves k3s on the host\n", target)
		}
		fmt.Fprintf(&b, "    - remove %s from cluster directory\n", name)
	case p.inDir && p.controlPlane:
		fmt.Fprintf(&b, "    - uninstall k3s and registry from %s\n", target)
		fmt.Fprintf(&b, "    - remove %s from cluster directory\n", name)
	case p.inDir && !p.onCluster:
		if p.hostReachable {
			fmt.Fprintf(&b, "    - uninstall k3s from %s\n", target)
		} else {
			fmt.Fprintf(&b, "    - %s is unreachable; --unreachable leaves k3s on the host\n", target)
		}
		fmt.Fprintf(&b, "    - remove %s from cluster directory\n", name)
	default:
		if p.hostReachable {
			fmt.Fprintf(&b, "    - drain node and uninstall k3s from %s\n", target)
		} else if p.inDir {
			fmt.Fprintf(&b, "    - %s is unreachable; --unreachable leaves k3s on the host\n", target)
		} else {
			b.WriteString("    - drain node; host is not in cluster directory, k3s may remain on the host\n")
		}
		if p.loseVolumes {
			fmt.Fprintf(&b, "    - delete volumes held on %s (--lose-volumes)\n", name)
		}
		if p.inDir {
			fmt.Fprintf(&b, "    - remove %s from cluster and cluster directory\n", name)
		} else {
			fmt.Fprintf(&b, "    - remove %s from cluster\n", name)
		}
	}
	if p.lastNode {
		fmt.Fprintf(&b, "  Warning: %s is %s's last node; removing it deletes k3s and everything running on the cluster.\n", name, ref)
	}
	return b.String()
}

func buildSourceLabel(baseDir string, b appfile.Build) string {
	kind, path := "dockerfile", b.Dockerfile
	if b.Railpack != "" {
		kind, path = "railpack", b.Railpack
	}
	if baseDir != "" {
		if rel, err := filepath.Rel(baseDir, path); err == nil {
			path = filepath.ToSlash(rel)
		}
	}
	return "build " + kind + " " + tui.Clean(path)
}

func formatDeployPlan(ref string, spec *appfile.File, preview model.App, updating bool, secretStoreLabel string) string {
	var b strings.Builder
	action := "create"
	if updating {
		action = "update"
	}
	fmt.Fprintf(&b, "Plan for cluster %s:\n", tui.Clean(ref))
	fmt.Fprintf(&b, "  Action: %s app %s\n", action, tui.Clean(preview.Ref().String()))
	if len(preview.Containers) > 0 {
		b.WriteString("  Containers:\n")
		for _, c := range preview.Containers {
			var parts []string
			if build, ok := spec.ContainerBuilds[c.Name]; ok {
				parts = append(parts, buildSourceLabel(spec.Dir, build))
			} else {
				parts = append(parts, "image "+tui.Clean(c.Image))
			}
			parts = append(parts, plural(c.Replicas, "replica"))
			if c.Port != 0 {
				parts = append(parts, fmt.Sprintf("port %d", c.Port))
			}
			if c.Recreate() {
				parts = append(parts, "recreate")
			}
			fmt.Fprintf(&b, "    - %s: %s\n", tui.Clean(c.Name), strings.Join(parts, ", "))
		}
	}
	if len(preview.Cron) > 0 {
		b.WriteString("  Cron:\n")
		crons := slices.Clone(preview.Cron)
		slices.SortFunc(crons, func(a, b model.Cron) int {
			return cmp.Compare(a.Name, b.Name)
		})
		for _, cr := range crons {
			var source string
			if src, ok := spec.CronFrom[cr.Name]; ok {
				source = "from " + tui.Clean(src)
			} else if build, ok := spec.CronBuilds[cr.Name]; ok {
				source = buildSourceLabel(spec.Dir, build)
			} else {
				source = "image " + tui.Clean(cr.Image)
			}
			fmt.Fprintf(&b, "    - %s: %s, schedule %q\n", tui.Clean(cr.Name), source, tui.Clean(cr.Schedule))
		}
	}
	if vols := preview.Volumes(); len(vols) > 0 {
		type volumeMount struct {
			isCron      bool
			owner, path string
		}
		mountsByVolume := make(map[string][]volumeMount, len(vols))
		for _, c := range preview.Containers {
			for _, v := range c.Volumes {
				if v.Name == "" {
					continue
				}
				mountsByVolume[v.Name] = append(mountsByVolume[v.Name], volumeMount{owner: c.Name, path: v.Path})
			}
		}
		for _, cr := range preview.Cron {
			for _, v := range cr.Volumes {
				if v.Name == "" {
					continue
				}
				mountsByVolume[v.Name] = append(mountsByVolume[v.Name], volumeMount{isCron: true, owner: "cron/" + cr.Name, path: v.Path})
			}
		}
		b.WriteString("  Volumes:\n")
		for _, vol := range vols {
			mounts := mountsByVolume[vol]
			slices.SortFunc(mounts, func(a, b volumeMount) int {
				if a.isCron != b.isCron {
					if a.isCron {
						return 1
					}
					return -1
				}
				return cmp.Or(cmp.Compare(a.owner, b.owner), cmp.Compare(a.path, b.path))
			})
			formatted := make([]string, len(mounts))
			for i, m := range mounts {
				formatted[i] = tui.Clean(m.owner) + ":" + tui.Clean(m.path)
			}
			fmt.Fprintf(&b, "    - %s: %s\n", tui.Clean(vol), strings.Join(formatted, ", "))
		}
	}
	if len(preview.Routes) > 0 {
		b.WriteString("  Routes:\n")
		routes := slices.Clone(preview.Routes)
		slices.SortFunc(routes, func(a, b model.Route) int {
			return cmp.Compare(a.Name, b.Name)
		})
		for _, r := range routes {
			var hostLabel string
			switch {
			case !r.DefaultHost:
				hostLabel = tui.Clean(r.Host)
			case preview.Domain != "":
				hostLabel = tui.Clean(preview.RouteHost(r)) + " (default)"
			default:
				hostLabel = "default host (pending cluster domain)"
			}
			paths := slices.Clone(r.Paths)
			slices.SortFunc(paths, func(a, b model.RoutePath) int {
				return cmp.Compare(a.Path, b.Path)
			})
			if len(paths) == 1 && paths[0].Path == "/" {
				fmt.Fprintf(&b, "    - %s: %s -> %s\n", tui.Clean(r.Name), hostLabel, tui.Clean(paths[0].Container))
				continue
			}
			formatted := make([]string, len(paths))
			for i, p := range paths {
				formatted[i] = tui.Clean(p.Path) + " -> " + tui.Clean(p.Container)
			}
			fmt.Fprintf(&b, "    - %s: %s (%s)\n", tui.Clean(r.Name), hostLabel, strings.Join(formatted, ", "))
		}
	}
	if len(spec.Secrets) > 0 {
		if secretStoreLabel != "" {
			fmt.Fprintf(&b, "  Secret store: %s\n", tui.Clean(secretStoreLabel))
		}
		secrets := make([]string, len(spec.Secrets))
		for i, s := range spec.Secrets {
			if s.Name != s.StoreKey {
				secrets[i] = tui.Clean(s.Name) + " -> " + tui.Clean(s.StoreKey)
			} else {
				secrets[i] = tui.Clean(s.Name)
			}
		}
		fmt.Fprintf(&b, "  Secrets: %s\n", strings.Join(secrets, ", "))
	}
	return b.String()
}

func formatRemoveAppPlan(ref string, state model.AppState, pushed []registry.Pushed) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Plan for cluster %s:\n", tui.Clean(ref))
	fmt.Fprintf(&b, "  Action: remove app %s\n", tui.Clean(state.Ref().String()))
	if len(state.Containers) > 0 {
		containers := make([]string, len(state.Containers))
		for i, c := range state.Containers {
			containers[i] = tui.Clean(c)
		}
		fmt.Fprintf(&b, "  Containers deleted: %s\n", strings.Join(containers, ", "))
	} else {
		b.WriteString("  Containers deleted: none\n")
	}
	if len(state.Cron) > 0 {
		crons := make([]string, len(state.Cron))
		for i, c := range state.Cron {
			crons[i] = tui.Clean(c)
		}
		fmt.Fprintf(&b, "  Cron jobs deleted: %s\n", strings.Join(crons, ", "))
	} else {
		b.WriteString("  Cron jobs deleted: none\n")
	}
	if len(state.Volumes) > 0 {
		volumes := make([]string, len(state.Volumes))
		for i, v := range state.Volumes {
			volumes[i] = tui.Clean(v)
		}
		fmt.Fprintf(&b, "  Volumes deleted: %s\n", strings.Join(volumes, ", "))
	} else {
		b.WriteString("  Volumes deleted: none\n")
	}
	if len(pushed) > 0 {
		images := make([]string, len(pushed))
		for i, p := range pushed {
			images[i] = tui.Clean(p.Repository) + ":" + tui.Clean(p.Tag)
		}
		fmt.Fprintf(&b, "  Registry images removed: %s\n", strings.Join(images, ", "))
	} else {
		b.WriteString("  Registry images removed: none\n")
	}
	return b.String()
}
