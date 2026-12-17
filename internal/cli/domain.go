package cli

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/dnslookup"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/tui"
)

func clusterDomain(ctx context.Context, env Env, cmd *cli.Command) error {
	remove := cmd.Bool("remove")
	if remove && cmd.NArg() > 0 {
		return fmt.Errorf("%s --remove takes no domain; see --help", cmd.FullName())
	}
	if cmd.NArg() > 1 {
		return wantArgs(cmd, 1)
	}
	if cmd.NArg() == 0 && !remove {
		d, err := openCluster(env, cmd)
		if err != nil {
			return err
		}
		if d.Cluster.Domain == "" {
			return fmt.Errorf("cluster %s has no cluster domain; set one with mooctl -c %s cluster domain <domain>", d.Cluster.Ref, d.Cluster.Ref)
		}
		fmt.Fprintln(env.Stdout, d.Cluster.Domain)
		return nil
	}
	domain := cmd.Args().First()
	if !remove {
		if err := clusterdir.CheckDomain(domain); err != nil {
			return err
		}
	}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return err
	}
	if repo, rerr := gitrepo.Open(ctx, d.Path); rerr == nil {
		if expectedRef := expectedClusterRef(ctx, env, d.Path, repo); expectedRef != "" && d.Cluster.Ref != expectedRef {
			return fmt.Errorf("cluster.yaml ref %q cannot be changed away from the cluster directory's ref %q", d.Cluster.Ref, expectedRef)
		}
	}
	state, hasState, err := d.State()
	if err != nil {
		return err
	}
	if err := checkClusterVsStateDrift(d, state, hasState); err != nil {
		return err
	}
	was := d.Cluster.Domain
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}
	nodes := state.Nodes
	var resolved []netip.Addr
	var warnings []string
	switch {
	case domain == "" && was == "":
		r.Say("Removing the domain of %s", d.Cluster.Ref)
	case domain == "":
		r.Say("Removing the domain %s from %s", was, d.Cluster.Ref)
	case domain == was:
		r.Say("Giving %s the domain %s", d.Cluster.Ref, domain)
	default:
		if was == "" {
			r.Say("Giving %s the domain %s", d.Cluster.Ref, domain)
		} else {
			r.Say("Moving %s from the domain %s to %s", d.Cluster.Ref, was, domain)
		}
		var warn string
		resolved, warn, err = lookupDomainHost(ctx, env, r, domain, nodes)
		if err != nil {
			return err
		}
		if warn != "" {
			warnings = append(warnings, warn)
		}
	}

	domainPlan := clusterPlan{
		Ref:    d.Cluster.Ref,
		Engine: d.Cluster.Engine,
		Domain: &plannedDomainChange{
			From:      was,
			To:        domain,
			Resolved:  resolved,
			Nodes:     nodes,
			Unchanged: domain == was,
		},
		Warnings: warnings,
	}
	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(domainPlan)); err != nil {
		return err
	}

	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	defer connecting.Fail()
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		return err
	}
	defer cpClient.Close()
	op, ctx, err := begin(ctx, env, d.Path, remoteHost{cpClient}, true)
	if err != nil {
		return err
	}
	defer op.release()
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	if err := sameControlPlane(d, cp); err != nil {
		return err
	}
	stateNow, hasStateNow, err := d.State()
	if err != nil {
		return err
	}
	if err := checkClusterVsStateDrift(d, stateNow, hasStateNow); err != nil {
		return err
	}
	if d.Cluster.Domain != domain && d.Cluster.Domain != was {
		return fmt.Errorf("%s's domain changed in the remote meanwhile; run %s again", d.Cluster.Ref, again(d.Cluster.Ref, domain))
	}
	orch, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	if err != nil {
		return err
	}
	if liveState, err := orch.ClusterState(ctx); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading cluster state: %w", err)
	} else if err := checkLiveNonDomainDrift(d, stateNow, liveState, orch.Capabilities().StorageProviders); err != nil {
		return err
	}
	if d.Cluster.Domain == domain {
		connecting.Done()
		dc := &plannedDomainChange{From: was, To: domain, Unchanged: true}
		if err := reconcileDomainStage(ctx, r, orch, cpClient, d, dc, true); err != nil {
			return err
		}
		message := "domain " + domain
		if domain == "" {
			message = "domain --remove"
		}
		if err := op.finishFiles(ctx, message, remoteHost{cpClient}, clusterCommitPaths...); err != nil {
			return err
		}
		if domain == "" {
			fmt.Fprintf(env.Stdout, "%s has no cluster domain\n", d.Cluster.Ref)
		} else {
			fmt.Fprintf(env.Stdout, "%s is the cluster domain of %s already\n", domain, d.Cluster.Ref)
		}
		return nil
	}
	connecting.Done()

	dc := &plannedDomainChange{
		From:     was,
		To:       domain,
		Resolved: resolved,
		Nodes:    nodes,
	}
	if err := reconcileDomainStage(ctx, r, orch, cpClient, d, dc, true); err != nil {
		return err
	}
	message := "domain " + domain
	if domain == "" {
		message = "domain --remove"
	}
	if err := op.finishFiles(ctx, message, remoteHost{cpClient}, clusterCommitPaths...); err != nil {
		return err
	}
	if domain == "" {
		fmt.Fprintf(env.Stdout, "Removed the cluster domain %s\n", was)
	} else {
		fmt.Fprintf(env.Stdout, "Cluster domain: %s\n", domain)
	}
	return nil
}

func again(ref, domain string) string {
	if domain == "" {
		return "mooctl -c " + ref + " cluster domain --remove"
	}
	return "mooctl -c " + ref + " cluster domain " + domain
}

func serveUnder(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, domain, was string) error {
	if domain == "" {
		route := "removing the console's route at any name"
		if was != "" {
			route = "removing the console's route at " + clusterdir.ConsoleHost(was)
		}
		if err := inStep(r, route, func() error { return orch.ServeConsoleAt(ctx, "") }); err != nil {
			return err
		}
		return inStep(r, "removing the default hosts", func() error { return orch.ServeDefaultHostsUnder(ctx, "") })
	}
	host := clusterdir.ConsoleHost(domain)
	if err := inStep(r, "adding the console's route at "+host, func() error { return orch.ServeConsoleAt(ctx, host) }); err != nil {
		return err
	}
	return inStep(r, "serving the default hosts under "+domain, func() error { return orch.ServeDefaultHostsUnder(ctx, domain) })
}

func inStep(r *tui.Report, what string, do func() error) error {
	step := r.Step(strings.ToUpper(what[:1]) + what[1:])
	if err := do(); err != nil {
		step.Fail()
		return fmt.Errorf("%s: %w", what, err)
	}
	step.Done()
	return nil
}

func hasPublicAddress(nodes []clusterdir.Node) bool {
	for _, n := range nodes {
		if n.PublicAddress.IsValid() {
			return true
		}
	}
	return false
}

func lookup(ctx context.Context, env Env, host string, privateOnly bool) ([]netip.Addr, error) {
	var resolved []netip.Addr
	var err error
	if env.Lookup != nil {
		resolved, err = env.Lookup(ctx, host)
	} else {
		resolved, err = dnslookup.DefaultResolver.Lookup(ctx, host, dnslookup.Options{PrivateOnly: privateOnly})
	}
	out := make([]netip.Addr, len(resolved))
	for i, a := range resolved {
		out[i] = a.Unmap()
	}
	return out, err
}

func recordToCreate(domain string, nodes []clusterdir.Node) error {
	var public, private []string
	for _, n := range nodes {
		to, address := &private, n.PrivateAddress
		if n.PublicAddress.IsValid() {
			to, address = &public, n.PublicAddress
		}
		kind := "A"
		if address.Is6() {
			kind = "AAAA"
		}
		if record := fmt.Sprintf("  *.%s  %s  %s", domain, kind, address); !slices.Contains(*to, record) {
			*to = append(*to, record)
		}
	}
	records := public
	if len(records) == 0 {
		records = private
	}
	return fmt.Errorf("%s doesn't resolve; create the DNS records\n%s\nand run again", clusterdir.ConsoleHost(domain), strings.Join(records, "\n"))
}
