package cli

import (
	"context"
	"fmt"
	"net/netip"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/dnslookup"
	"github.com/moostackhq/moostack/internal/interrupt"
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
	rec, err := newClusterReconciler(env, nil)
	if err != nil {
		return err
	}
	tell := tuiEventAdapter(r)
	plan, err := rec.PlanChange(ctx, d.Path, cluster.DomainSet{Domain: domain}, tell)
	if err != nil {
		return formatClusterError(err)
	}
	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(plan)); err != nil {
		return err
	}
	out, err := rec.Apply(ctx, plan, tell)
	if err != nil {
		return formatApplyError(out, err)
	}
	switch {
	case out.DomainUnchanged && domain == "":
		fmt.Fprintf(env.Stdout, "%s has no cluster domain\n", out.Ref)
	case out.DomainUnchanged:
		fmt.Fprintf(env.Stdout, "%s is the cluster domain of %s already\n", domain, out.Ref)
	case domain == "":
		fmt.Fprintf(env.Stdout, "Removed the cluster domain %s\n", out.PreviousDomain)
	default:
		fmt.Fprintf(env.Stdout, "Cluster domain: %s\n", domain)
	}
	return nil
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
