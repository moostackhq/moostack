package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/interrupt"
)

func clusterDomain(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.NArg() > 1 {
		return wantArgs(cmd, 1)
	}
	if cmd.NArg() == 0 {
		d, err := openCluster(env, cmd)
		if err != nil {
			return err
		}
		if d.Cluster.Domain == "" {
			return fmt.Errorf("cluster %s has no cluster domain; set one with mooctl cluster domain <domain>", d.Cluster.Ref)
		}
		fmt.Fprintln(env.Stdout, d.Cluster.Domain)
		return nil
	}
	domain := cmd.Args().First()
	if err := clusterdir.CheckDomain(domain); err != nil {
		return err
	}
	ctx, stop := interrupt.Context(ctx, env.Exit)
	defer stop()
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	if err := noOtherDomain(d, domain); err != nil {
		return err
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl cluster node-add", d.Cluster.Ref)
	}
	nodes, err := d.Nodes()
	if err != nil {
		return err
	}
	host := clusterdir.ConsoleHost(domain)
	var resolved []netip.Addr
	if d.Cluster.Domain == "" {
		say(env, "Giving %s the domain %s", d.Cluster.Ref, domain)
		say(env, "Looking up %s...", host)
		resolved, err = lookup(ctx, env, host)
		var dns *net.DNSError
		switch {
		case ctx.Err() != nil:
			return context.Cause(ctx)
		case errors.As(err, &dns) && dns.IsNotFound, err == nil && len(resolved) == 0:
			return recordToCreate(domain, nodes)
		case errors.As(err, &dns):
			return fmt.Errorf("looking up %s: %s", host, dns.Err)
		case err != nil:
			return fmt.Errorf("looking up %s: %w", host, err)
		}
	}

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
	if err := noOtherDomain(d, domain); err != nil {
		return err
	}
	orch := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	if d.Cluster.Domain == domain {
		if err := orch.ServeConsoleAt(ctx, host); err != nil {
			return fmt.Errorf("adding the console's route at %s: %w", host, err)
		}
		if err := op.finish(ctx, "domain "+domain, remoteHost{cpClient}); err != nil {
			return err
		}
		fmt.Fprintf(env.Stdout, "%s is the cluster domain of %s already\n", domain, d.Cluster.Ref)
		return nil
	}
	if resolved == nil {
		return errors.New("the cluster's domain changed in the remote meanwhile; run again")
	}

	err = func() error {
		say(env, "Adding the console's route at %s...", host)
		if err := orch.ServeConsoleAt(ctx, host); err != nil {
			return fmt.Errorf("adding the console's route at %s: %w", host, err)
		}
		url := consoleURLAt(host)
		say(env, "Waiting for %s to answer...", url)
		said := ""
		err := awaitLoginPage(ctx, ingressClient(cpClient, resolved, true), url, func(err error) {
			if state := err.Error(); state != said {
				say(env, "  %s", state)
				said = state
			}
		})
		if err != nil {
			return err
		}
		return d.SetDomain(domain)
	}()
	if err != nil {
		undo, cancel := finishing(ctx)
		defer cancel()
		say(env, "Removing the console's route at %s...", host)
		if uerr := orch.ServeConsoleAt(undo, ""); uerr != nil {
			err = errors.Join(err, fmt.Errorf("removing the console's route at %s: %w; run mooctl cluster domain %s again", host, uerr, domain))
		}
		return err
	}
	if err := op.finish(ctx, "domain "+domain, remoteHost{cpClient}); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Cluster domain: %s\n", domain)
	return nil
}

// noOtherDomain refuses a cluster of d that has another cluster domain
// than domain.
func noOtherDomain(d *clusterdir.Dir, domain string) error {
	if d.Cluster.Domain == "" || d.Cluster.Domain == domain {
		return nil
	}
	return fmt.Errorf("the cluster domain of %s is %s; mooctl can't change a cluster's domain", d.Cluster.Ref, d.Cluster.Domain)
}

// lookup asks env's Lookup, or else the machine's resolver, for the
// addresses of host.
func lookup(ctx context.Context, env Env, host string) ([]netip.Addr, error) {
	if env.Lookup != nil {
		return env.Lookup(ctx, host)
	}
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

// recordToCreate is the refusal of a domain whose console's host
// doesn't resolve: the wildcard records to create, one to each public
// address of nodes, or, if none has one, to each private address.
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
