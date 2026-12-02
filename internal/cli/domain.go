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
			return fmt.Errorf("cluster %s has no cluster domain; set one with mooctl cluster domain <domain>", d.Cluster.Ref)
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
	was := d.Cluster.Domain
	if err := needsYes(d, domain, cmd.Bool("yes")); err != nil {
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
	host := ""
	if domain != "" {
		host = clusterdir.ConsoleHost(domain)
	}
	var resolved []netip.Addr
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
		looking := r.Step("Looking up " + host)
		resolved, err = lookup(ctx, env, host)
		var dns *net.DNSError
		switch {
		case ctx.Err() != nil:
			err = context.Cause(ctx)
		case errors.As(err, &dns) && dns.IsNotFound, err == nil && len(resolved) == 0:
			err = recordToCreate(domain, nodes)
		case errors.As(err, &dns):
			err = fmt.Errorf("looking up %s: %s", host, dns.Err)
		case err != nil:
			err = fmt.Errorf("looking up %s: %w", host, err)
		}
		if err != nil {
			looking.Fail()
			return err
		}
		looking.Done()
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
	orch := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	if d.Cluster.Domain == domain {
		connecting.Done()
		if err := serveUnder(ctx, r, orch, domain, was); err != nil {
			return fmt.Errorf("%w; run %s again", err, again(domain))
		}
		message := "domain " + domain
		if domain == "" {
			message = "domain --remove"
		}
		if err := op.finish(ctx, message, remoteHost{cpClient}); err != nil {
			return err
		}
		if domain == "" {
			fmt.Fprintf(env.Stdout, "%s has no cluster domain\n", d.Cluster.Ref)
		} else {
			fmt.Fprintf(env.Stdout, "%s is the cluster domain of %s already\n", domain, d.Cluster.Ref)
		}
		return nil
	}
	if d.Cluster.Domain != was {
		return errors.New("the cluster's domain changed in the remote meanwhile; run again")
	}
	connecting.Done()

	if domain == "" {
		if err := serveUnder(ctx, r, orch, "", was); err != nil {
			return fmt.Errorf("%w; run %s again", err, again(domain))
		}
		if err := d.SetDomain(""); err != nil {
			return fmt.Errorf("%w; run %s again", err, again(domain))
		}
		if err := op.finish(ctx, "domain --remove", remoteHost{cpClient}); err != nil {
			return err
		}
		fmt.Fprintf(env.Stdout, "Removed the cluster domain %s\n", was)
		return nil
	}

	// moved says the call that moves the default hosts was made.
	moved := false
	err = func() error {
		if err := inStep(r, "adding the console's route at "+host, func() error { return orch.ServeConsoleAt(ctx, host) }); err != nil {
			return err
		}
		url := consoleURLAt(host)
		waiting := r.Step("Waiting for " + url + " to answer")
		err := awaitLoginPage(ctx, ingressClient(cpClient, resolved, true), url, func(err error) { waiting.State("%s", err) })
		if err != nil {
			waiting.Fail()
			return err
		}
		waiting.Done()
		err = inStep(r, "serving the default hosts under "+domain, func() error {
			moved = true
			return orch.ServeDefaultHostsUnder(ctx, domain)
		})
		if err != nil {
			return err
		}
		return d.SetDomain(domain)
	}()
	if err != nil {
		undo, cancel := finishing(ctx)
		defer cancel()
		wasHost, rerun := "", again(domain)
		moveConsole, moveHosts := "removing the console's route at "+host, "removing the default hosts"
		if was != "" {
			wasHost, rerun = clusterdir.ConsoleHost(was), again(was)
			moveConsole, moveHosts = "moving the console's route back to "+wasHost, "moving the default hosts back under "+was
		}
		if uerr := inStep(r, moveConsole, func() error { return orch.ServeConsoleAt(undo, wasHost) }); uerr != nil {
			err = errors.Join(err, fmt.Errorf("%w; run %s again", uerr, rerun))
		}
		if moved {
			if uerr := inStep(r, moveHosts, func() error { return orch.ServeDefaultHostsUnder(undo, was) }); uerr != nil {
				err = errors.Join(err, fmt.Errorf("%w; run %s again", uerr, rerun))
			}
		}
		return err
	}
	if err := op.finish(ctx, "domain "+domain, remoteHost{cpClient}); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Cluster domain: %s\n", domain)
	return nil
}

// needsYes refuses, without yes, to give the cluster of d another
// cluster domain than it has, and to remove its domain, which domain
// asks for if it is empty.
func needsYes(d *clusterdir.Dir, domain string, yes bool) error {
	was := d.Cluster.Domain
	switch {
	case yes:
		return nil
	case domain == "":
		if was == "" {
			return fmt.Errorf("removing the cluster domain of %s takes the console's name and every default host away; pass --yes to remove it", d.Cluster.Ref)
		}
		return fmt.Errorf("removing the cluster domain of %s, %s, takes the console's name and every default host away; pass --yes to remove it", d.Cluster.Ref, was)
	case was != "" && was != domain:
		return fmt.Errorf("the cluster domain of %s is %s: changing it moves the console and every default host to %s; pass --yes to change it", d.Cluster.Ref, was, domain)
	}
	return nil
}

// again is the command that gives a cluster domain, or removes the
// cluster's if domain is empty.
func again(domain string) string {
	if domain == "" {
		return "mooctl cluster domain --remove --yes"
	}
	return "mooctl cluster domain " + domain
}

// serveUnder has the console answer at its host under domain and every
// container that asks served at its default host under it, or neither
// without a domain, each as a step of r. Without a domain, the step
// names the console's host under was, the domain the cluster file had,
// or any name if it had none.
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

// inStep runs do as a step of r whose label is what, capitalized. If
// do fails, the step fails, and inStep returns do's error after what.
func inStep(r *tui.Report, what string, do func() error) error {
	step := r.Step(strings.ToUpper(what[:1]) + what[1:])
	if err := do(); err != nil {
		step.Fail()
		return fmt.Errorf("%s: %w", what, err)
	}
	step.Done()
	return nil
}

// lookup asks env's Lookup, or else the machine's resolver, for the
// addresses of host.
func lookup(ctx context.Context, env Env, host string) ([]netip.Addr, error) {
	if env.Lookup != nil {
		return env.Lookup(ctx, host)
	}
	resolved, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	for i, a := range resolved {
		resolved[i] = a.Unmap()
	}
	return resolved, err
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
