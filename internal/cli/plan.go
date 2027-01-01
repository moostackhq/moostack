package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/server"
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

func matchesAnyNode(resolved []netip.Addr, nodes []cluster.Node) bool {
	return cluster.MatchesAnyNode(resolved, nodes)
}

func formatClusterPlan(p *cluster.Plan) string {
	var b strings.Builder
	ref := tui.Clean(p.Ref)
	engineType := tui.Clean(p.Engine.Type)
	engineVersion := tui.Clean(p.Engine.Version)
	fmt.Fprintf(&b, "Plan for cluster %s:\n", ref)

	if p.HasNodeChanges() {
		b.WriteString("  Nodes:\n")
		writeAdd := func(a cluster.PlannedNodeAdd) {
			n := a.Node
			fmt.Fprintf(&b, "    + %s (%s)  %s\n", tui.Clean(n.Name), roleName(n.ControlPlane), tui.Clean(n.Target))
			priv := n.PrivateAddress.String()
			if n.Interface != "" {
				priv += " (" + tui.Clean(n.Interface) + ")"
			}
			pub := "none"
			if n.PublicAddress.IsValid() {
				pub = n.PublicAddress.String()
			}
			fmt.Fprintf(&b, "      Host: %s, %d MiB RAM, %s, public %s\n", tui.Clean(n.Architecture), n.MemoryMiB, priv, pub)
			if a.Fingerprint != "" {
				fmt.Fprintf(&b, "      Host key: %s\n", tui.Clean(a.Fingerprint))
			}
			if n.ControlPlane {
				fmt.Fprintf(&b, "      Engine: %s %s (install control plane)\n", engineType, engineVersion)
			} else {
				fmt.Fprintf(&b, "      Engine: %s %s (join %s)\n", engineType, engineVersion, tui.Clean(p.CPName))
			}
		}
		if p.AddCP != nil {
			writeAdd(*p.AddCP)
		}
		for _, w := range p.AddWorkers {
			writeAdd(w)
		}
		for _, tu := range p.TargetUpdates {
			fmt.Fprintf(&b, "    ~ %s (%s)  target %s -> %s (host key verified)\n",
				tui.Clean(tu.Name), roleName(tu.ControlPlane), tui.Clean(tu.OldTarget), tui.Clean(tu.NewTarget))
		}
		writeRemove := func(rm cluster.PlannedNodeRemove) {
			name := tui.Clean(rm.Name)
			target := tui.Clean(rm.Node.Target)
			if target != "" {
				fmt.Fprintf(&b, "    - %s (%s)  %s\n", name, roleName(rm.ControlPlane), target)
			} else {
				fmt.Fprintf(&b, "    - %s (%s)  unknown (not in cluster directory)\n", name, roleName(rm.ControlPlane))
			}
			switch {
			case rm.WithoutCP:
				if rm.HostReachable && rm.ControlPlane {
					fmt.Fprintf(&b, "      uninstall %s and registry from %s\n", engineType, target)
				} else if rm.HostReachable {
					fmt.Fprintf(&b, "      uninstall %s from %s (control plane unreachable)\n", engineType, target)
				} else {
					fmt.Fprintf(&b, "      %s is unreachable; --unreachable leaves %s on the host\n", target, engineType)
				}
				fmt.Fprintf(&b, "      remove %s from cluster directory\n", name)
			case rm.InDir && rm.ControlPlane:
				fmt.Fprintf(&b, "      uninstall %s and registry from %s\n", engineType, target)
				fmt.Fprintf(&b, "      remove %s from cluster directory\n", name)
			case rm.InDir && !rm.OnCluster:
				if rm.HostReachable {
					fmt.Fprintf(&b, "      uninstall %s from %s\n", engineType, target)
				} else {
					fmt.Fprintf(&b, "      %s is unreachable; --unreachable leaves %s on the host\n", target, engineType)
				}
				fmt.Fprintf(&b, "      remove %s from cluster directory\n", name)
			default:
				if rm.HostReachable {
					fmt.Fprintf(&b, "      drain node and uninstall %s from %s\n", engineType, target)
				} else if rm.InDir {
					fmt.Fprintf(&b, "      %s is unreachable; --unreachable leaves %s on the host\n", target, engineType)
				} else {
					fmt.Fprintf(&b, "      drain node; host is not in cluster directory, %s may remain on the host\n", engineType)
				}
				if rm.LoseVolumes {
					fmt.Fprintf(&b, "      delete volumes held on %s (--lose-volumes)\n", name)
				}
				if rm.InDir {
					fmt.Fprintf(&b, "      remove %s from cluster and cluster directory\n", name)
				} else {
					fmt.Fprintf(&b, "      remove %s from cluster\n", name)
				}
			}
		}
		for _, rm := range p.RemoveWorkers {
			writeRemove(rm)
		}
		if p.RemoveCP != nil {
			writeRemove(*p.RemoveCP)
		}
	}

	if p.Console != nil {
		b.WriteString("  Components:\n")
		fromVer := tui.Clean(p.Console.From.Version)
		toVer := tui.Clean(p.Console.To.Version)
		switch {
		case fromVer != "" && fromVer != toVer:
			fmt.Fprintf(&b, "    ~ server: %s -> %s\n", fromVer, toVer)
		case fromVer == "" && toVer != "":
			fmt.Fprintf(&b, "    ~ server: -> %s\n", toVer)
		default:
			fmt.Fprintf(&b, "    ~ server: %s (image updated)\n", cmp.Or(toVer, "updated"))
		}
	}

	if p.BackfillAppExec {
		b.WriteString("  App exec access:\n")
		b.WriteString("    + backfill missing permissions for existing apps\n")
	}

	if p.ACME != nil {
		b.WriteString("  ACME:\n")
		from, to := p.ACME.From, p.ACME.To
		wroteField := false
		if from.Email != to.Email {
			wroteField = true
			switch {
			case from.Email == "":
				fmt.Fprintf(&b, "    + email: %s\n", tui.Clean(to.Email))
			case to.Email == "":
				fmt.Fprintf(&b, "    - email: %s\n", tui.Clean(from.Email))
			default:
				fmt.Fprintf(&b, "    ~ email: %s -> %s\n", tui.Clean(from.Email), tui.Clean(to.Email))
			}
		}
		if from.Server != to.Server {
			wroteField = true
			fromLabel := from.Server
			if fromLabel == "" {
				fromLabel = "Let's Encrypt"
			}
			toLabel := to.Server
			if toLabel == "" {
				toLabel = "Let's Encrypt"
			}
			fmt.Fprintf(&b, "    ~ server: %s -> %s\n", tui.Clean(fromLabel), tui.Clean(toLabel))
		}
		if from.CA != to.CA {
			wroteField = true
			switch {
			case from.CA == "":
				b.WriteString("    + ca: configured\n")
			case to.CA == "":
				b.WriteString("    - ca: removed\n")
			default:
				b.WriteString("    ~ ca: updated\n")
			}
		}
		if !wroteField && !p.ACME.PrivateOnly {
			serverLabel := to.Server
			if serverLabel == "" {
				serverLabel = "Let's Encrypt"
			}
			fmt.Fprintf(&b, "    + issuer: %s\n", tui.Clean(serverLabel))
		}
		if p.ACME.PrivateOnly {
			b.WriteString("    note: ACME activates once a node with a public address joins\n")
		}
	}

	if p.Storage != nil {
		lines := formatPlannedStorageLines(p.Storage)
		if len(lines) > 0 {
			b.WriteString("  Storage:\n")
			for _, line := range lines {
				fmt.Fprintf(&b, "    %s\n", tui.Clean(line))
			}
		}
	}

	if p.Features != nil {
		b.WriteString("  Features:\n")
		if p.Features.To.MetricsServer && !p.Features.From.MetricsServer {
			b.WriteString("    + metrics_server: enabled\n")
		} else if !p.Features.To.MetricsServer && p.Features.From.MetricsServer {
			b.WriteString("    - metrics_server: disabled\n")
		} else if p.Features.To.MetricsServer && p.Features.From.MetricsServer {
			fromVer := tui.Clean(p.Features.From.MetricsServerVersion)
			toVer := tui.Clean(p.Features.To.MetricsServerVersion)
			if fromVer != "" && fromVer != toVer {
				fmt.Fprintf(&b, "    ~ metrics_server: %s -> %s\n", fromVer, toVer)
			} else if fromVer == "" && toVer != "" {
				fmt.Fprintf(&b, "    ~ metrics_server: -> %s\n", toVer)
			} else {
				fmt.Fprintf(&b, "    ~ metrics_server: %s (image updated)\n", cmp.Or(toVer, "updated"))
			}
		}
	}

	if p.Domain != nil {
		was, domain := tui.Clean(p.Domain.From), tui.Clean(p.Domain.To)
		switch {
		case domain == "" && was == "":
			b.WriteString("  Domain: none (unchanged)\n")
			b.WriteString("    Console URL: removed\n")
			b.WriteString("    Default hosts: removed\n")
		case domain == "":
			fmt.Fprintf(&b, "  Domain: %s -> none\n", was)
			fmt.Fprintf(&b, "    Console URL: removed (was https://%s)\n", tui.Clean(clusterdir.ConsoleHost(was)))
			fmt.Fprintf(&b, "    Default hosts: removed (was *.%s)\n", was)
		case was == "":
			fmt.Fprintf(&b, "  Domain: none -> %s\n", domain)
			fmt.Fprintf(&b, "    Console URL: https://%s\n", tui.Clean(clusterdir.ConsoleHost(domain)))
			writeClusterPlanResolvedIPs(&b, p.Domain.Resolved)
			fmt.Fprintf(&b, "    Default hosts: routes with default_host served under *.%s\n", domain)
		case domain == was:
			fmt.Fprintf(&b, "  Domain: %s (unchanged)\n", domain)
			fmt.Fprintf(&b, "    Console URL: https://%s\n", tui.Clean(clusterdir.ConsoleHost(domain)))
			writeClusterPlanResolvedIPs(&b, p.Domain.Resolved)
			fmt.Fprintf(&b, "    Default hosts: served under *.%s\n", domain)
		default:
			fmt.Fprintf(&b, "  Domain: %s -> %s\n", was, domain)
			fmt.Fprintf(&b, "    Console URL: https://%s\n", tui.Clean(clusterdir.ConsoleHost(domain)))
			writeClusterPlanResolvedIPs(&b, p.Domain.Resolved)
			fmt.Fprintf(&b, "    Default hosts: moved from *.%s to *.%s\n", was, domain)
		}
	}

	if p.IsEmpty() && p.StateDirty {
		b.WriteString("  State:\n")
		b.WriteString("    ~ commit pending cluster files\n")
	}

	if len(p.Warnings) > 0 {
		b.WriteString("  Warnings:\n")
		for _, w := range p.Warnings {
			fmt.Fprintf(&b, "    - %s\n", tui.Clean(w))
		}
	}

	return b.String()
}

func formatPlannedStorageLines(sc *cluster.PlannedStorageChange) []string {
	var lines []string
	if sc.DefaultFrom != "" && sc.DefaultTo != "" && sc.DefaultFrom != sc.DefaultTo {
		lines = append(lines, fmt.Sprintf("~ default: %s -> %s", sc.DefaultFrom, sc.DefaultTo))
	}
	for _, pp := range sc.Providers {
		switch pp.Kind {
		case cluster.StorageChangeAdd:
			if pp.SingleShorthand && len(pp.Backends) == 1 {
				details := formatStorageOptionsList(pp.Backends[0].Options, pp.Backends[0].OptionSpecs, true)
				details = append(details, formatStorageOptionsList(pp.Options, pp.OptionSpecs, false)...)
				if len(details) > 0 {
					lines = append(lines, fmt.Sprintf("+ %s: enabled (%s)", pp.Name, strings.Join(details, ", ")))
				} else {
					lines = append(lines, fmt.Sprintf("+ %s: enabled", pp.Name))
				}
			} else {
				provDetails := formatStorageOptionsList(pp.Options, pp.OptionSpecs, false)
				if len(provDetails) > 0 {
					lines = append(lines, fmt.Sprintf("+ %s: enabled (%s)", pp.Name, strings.Join(provDetails, ", ")))
				} else {
					lines = append(lines, fmt.Sprintf("+ %s: enabled", pp.Name))
				}
				for _, b := range pp.Backends {
					bDetails := formatStorageOptionsList(b.Options, b.OptionSpecs, true)
					if len(bDetails) > 0 {
						lines = append(lines, fmt.Sprintf("+ %s/%s: added (%s)", pp.Name, b.Name, strings.Join(bDetails, ", ")))
					} else {
						lines = append(lines, fmt.Sprintf("+ %s/%s: added", pp.Name, b.Name))
					}
				}
			}

		case cluster.StorageChangeRemove:
			lines = append(lines, fmt.Sprintf("- %s: removed", pp.Name))

		case cluster.StorageChangeUpdate:
			if pp.NotReady {
				lines = append(lines, fmt.Sprintf("~ %s: reconcile (not ready)", pp.Name))
			}
			if pp.SingleShorthand && len(pp.Backends) == 1 {
				b := pp.Backends[0]
				if b.NotReady {
					lines = append(lines, fmt.Sprintf("~ %s: reconcile (not ready)", pp.Name))
				}
				lines = append(lines, formatStorageOptionDiffs(pp.Name, b.OptionDiffs)...)
			}
			lines = append(lines, formatStorageOptionDiffs(pp.Name, pp.OptionDiffs)...)
			if pp.CredentialsUpdated {
				if pp.SingleCredName != "" {
					lines = append(lines, fmt.Sprintf("~ %s: %s updated", pp.Name, pp.SingleCredName))
				} else {
					lines = append(lines, fmt.Sprintf("~ %s: credentials updated", pp.Name))
				}
			}
			if pp.VersionTo != "" {
				lines = append(lines, fmt.Sprintf("~ %s version: %s -> %s", pp.Name, cmp.Or(pp.VersionFrom, "unknown"), pp.VersionTo))
			}
			if !pp.SingleShorthand {
				for _, b := range pp.Backends {
					switch b.Kind {
					case cluster.StorageChangeAdd:
						bDetails := formatStorageOptionsList(b.Options, b.OptionSpecs, true)
						if len(bDetails) > 0 {
							lines = append(lines, fmt.Sprintf("+ %s/%s: added (%s)", pp.Name, b.Name, strings.Join(bDetails, ", ")))
						} else {
							lines = append(lines, fmt.Sprintf("+ %s/%s: added", pp.Name, b.Name))
						}
					case cluster.StorageChangeRemove:
						lines = append(lines, fmt.Sprintf("- %s/%s: removed", pp.Name, b.Name))
					case cluster.StorageChangeUpdate:
						if b.NotReady {
							lines = append(lines, fmt.Sprintf("~ %s/%s: reconcile (not ready)", pp.Name, b.Name))
						}
						lines = append(lines, formatStorageOptionDiffs(pp.Name+"/"+b.Name, b.OptionDiffs)...)
					}
				}
			}
		}
	}
	return lines
}

func formatStorageOptionsList(opts map[string]string, specs []model.StorageOptionSpec, includeDefaults bool) []string {
	var parts []string
	seen := map[string]bool{}
	for _, opt := range specs {
		seen[opt.Name] = true
		v := opts[opt.Name]
		if v == "" {
			continue
		}
		if !includeDefaults && v == opt.Default {
			continue
		}
		o := opt
		parts = append(parts, formatOptionDisplay(&o, opt.Name, v))
	}
	for _, k := range slices.Sorted(maps.Keys(opts)) {
		if seen[k] || opts[k] == "" {
			continue
		}
		parts = append(parts, formatOptionDisplay(nil, k, opts[k]))
	}
	return parts
}

func formatStorageOptionDiffs(prefix string, diffs []cluster.StorageOptionDiff) []string {
	var lines []string
	for _, d := range diffs {
		if d.IsPEM {
			switch {
			case d.From == "":
				lines = append(lines, fmt.Sprintf("+ %s: %s configured", prefix, d.Name))
			case d.To == "":
				lines = append(lines, fmt.Sprintf("- %s: %s removed", prefix, d.Name))
			default:
				lines = append(lines, fmt.Sprintf("~ %s: %s updated", prefix, d.Name))
			}
			continue
		}
		fromLabel := d.From
		if fromLabel == "" {
			if d.FromUnknown {
				fromLabel = "unknown"
			} else {
				fromLabel = "default"
			}
		}
		toLabel := cmp.Or(d.To, "default")
		lines = append(lines, fmt.Sprintf("~ %s: %s %s -> %s", prefix, d.Name, fromLabel, toLabel))
	}
	return lines
}

func writeClusterPlanResolvedIPs(b *strings.Builder, resolved []netip.Addr) {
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
	fmt.Fprintf(b, "    %s: %s\n", label, strings.Join(ips, ", "))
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

func formatDeployPlan(p *deploy.DeployPlan) string {
	if p == nil || p.Spec == nil {
		return ""
	}
	var b strings.Builder
	ref := p.ClusterRef
	spec := p.Spec
	preview := p.App
	updating := p.Updating
	secretStoreLabel := p.SecretStore.PlanLabel
	existingVolumes := p.ExistingVolumes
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
		specByVolume := make(map[string]model.VolumeSpec, len(preview.VolumeSpecs))
		for _, vs := range preview.VolumeSpecs {
			specByVolume[vs.Name] = vs
		}
		existingByVolume := make(map[string]model.VolumeSpec, len(existingVolumes))
		for _, vs := range existingVolumes {
			existingByVolume[vs.Name] = vs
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
			vs := specByVolume[vol]
			storage := cmp.Or(vs.Storage, "local")
			sizeRaw := vs.SizeRaw
			sizeBytes := vs.SizeBytes
			if sizeRaw == "" {
				sizeRaw = "1Gi"
				if n, err := model.ParseVolumeSize(sizeRaw); err == nil {
					sizeBytes = n
				}
			}
			sizePart := tui.Clean(sizeRaw)
			offlineNote := ""
			if old, ok := existingByVolume[vol]; ok && old.SizeRaw != "" && old.SizeBytes > 0 && sizeBytes > 0 && old.SizeBytes != sizeBytes {
				sizePart = tui.Clean(old.SizeRaw) + " -> " + tui.Clean(sizeRaw)
				if sizeBytes > old.SizeBytes && p.ResizeMode(storage) == model.ResizeOffline {
					offlineNote = " (offline resize: app will briefly stop)"
				}
			}
			fmt.Fprintf(&b, "    - %s: %s %s (%s)%s\n", tui.Clean(vol), tui.Clean(storage), sizePart, strings.Join(formatted, ", "), offlineNote)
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

func formatRemoveAppPlan(p *deploy.RemovePlan) string {
	if p == nil {
		return ""
	}
	var b strings.Builder
	ref := p.ClusterRef
	state := p.App
	pushed := p.Pushed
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
		for i, img := range pushed {
			images[i] = tui.Clean(img.Repository) + ":" + tui.Clean(img.Tag)
		}
		fmt.Fprintf(&b, "  Registry images removed: %s\n", strings.Join(images, ", "))
	} else {
		b.WriteString("  Registry images removed: none\n")
	}
	return b.String()
}

func formatGitDeployPlan(clusterRef string, gitSpec model.GitSourceSpec, plan server.GitDeployPlanResponse) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Plan for cluster %s:\n", tui.Clean(clusterRef))
	fmt.Fprintf(&b, "  Action: %s app %s\n", tui.Clean(plan.Action), tui.Clean(plan.AppRef.String()))
	fmt.Fprintf(&b, "  Git: %s", tui.Clean(gitSpec.URL))
	if gitSpec.Ref != "" {
		fmt.Fprintf(&b, " (ref %s)", tui.Clean(gitSpec.Ref))
	}
	if plan.CommitSHA != "" {
		short := plan.CommitSHA
		if len(short) > 12 {
			short = short[:12]
		}
		fmt.Fprintf(&b, " [%s]", tui.Clean(short))
	}
	b.WriteString("\n")
	if gitSpec.Subpath != "" {
		fmt.Fprintf(&b, "  Subpath: %s\n", tui.Clean(gitSpec.Subpath))
	}
	fmt.Fprintf(&b, "  Build mode: %s\n", tui.Clean(string(gitSpec.Mode)))
	if plan.Action == "update" {
		if plan.ExistingGit != nil && plan.ExistingGit.URL != "" {
			if plan.ExistingGit.URL != gitSpec.URL {
				fmt.Fprintf(&b, "  Replacing Git repository: %s -> %s\n", tui.Clean(plan.ExistingGit.URL), tui.Clean(gitSpec.URL))
			} else {
				fmt.Fprintf(&b, "  Existing Git repository: %s\n", tui.Clean(plan.ExistingGit.URL))
			}
		} else if plan.ExistingSource != "" {
			fmt.Fprintf(&b, "  Replacing existing source: %s -> git\n", tui.Clean(string(plan.ExistingSource)))
		}
	}
	if len(plan.Spec.Containers) > 0 {
		b.WriteString("  Containers:\n")
		for _, c := range plan.Spec.Containers {
			var parts []string
			if c.Image != "" {
				parts = append(parts, "image "+tui.Clean(c.Image))
			} else {
				parts = append(parts, "build from git")
			}
			parts = append(parts, plural(cmp.Or(c.Replicas, 1), "replica"))
			if c.Port != 0 {
				parts = append(parts, fmt.Sprintf("port %d", c.Port))
			}
			fmt.Fprintf(&b, "    - %s: %s\n", tui.Clean(c.Name), strings.Join(parts, ", "))
		}
	}
	var noteworthySecrets []server.SecretChange
	for _, sd := range plan.SecretChanges {
		switch sd.Action {
		case server.SecretActionChanged, server.SecretActionRetained, server.SecretActionRemoved:
			noteworthySecrets = append(noteworthySecrets, sd)
		case server.SecretActionAdded:
			if plan.Action == "update" {
				noteworthySecrets = append(noteworthySecrets, sd)
			}
		}
	}
	if len(noteworthySecrets) > 0 {
		b.WriteString("  Secret changes:\n")
		for _, sd := range noteworthySecrets {
			switch sd.Action {
			case server.SecretActionAdded:
				fmt.Fprintf(&b, "    + %s: added\n", tui.Clean(sd.Key))
			case server.SecretActionChanged:
				fmt.Fprintf(&b, "    ~ %s: value differs from cluster (will overwrite)\n", tui.Clean(sd.Key))
			case server.SecretActionRetained:
				fmt.Fprintf(&b, "    = %s: retained on server\n", tui.Clean(sd.Key))
			case server.SecretActionRemoved:
				fmt.Fprintf(&b, "    - %s: removed\n", tui.Clean(sd.Key))
			}
		}
	}
	if len(plan.MissingSecrets) > 0 {
		fmt.Fprintf(&b, "  Missing secrets: %s\n", tui.Clean(strings.Join(plan.MissingSecrets, ", ")))
	}
	if len(plan.Warnings) > 0 {
		b.WriteString("  Warnings:\n")
		for _, w := range plan.Warnings {
			fmt.Fprintf(&b, "    - %s\n", tui.Clean(w))
		}
	}
	return b.String()
}
