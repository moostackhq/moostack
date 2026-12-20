package cli

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"path"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/tui"
)

func roleName(controlPlane bool) string {
	if controlPlane {
		return "control plane"
	}
	return "node"
}

func modelNode(n cluster.Node) model.Node {
	return model.Node{
		Name:           n.Name,
		ControlPlane:   n.ControlPlane,
		PrivateAddress: n.PrivateAddress,
		Interface:      n.Interface,
		PublicAddress:  n.PublicAddress,
		Architecture:   n.Architecture,
		MemoryMiB:      n.MemoryMiB,
	}
}

func nodeAdd(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	target := cmd.Args().First()
	var override netip.Addr
	if s := cmd.String("private-address"); s != "" {
		a, err := netip.ParseAddr(s)
		if err != nil {
			return fmt.Errorf("--private-address: %w", err)
		}
		override = a
	}
	name := cmd.String("name")
	if name != "" {
		if err := clusterdir.CheckName(name); err != nil {
			return fmt.Errorf("--name: %w", err)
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
	if _, hasPin, perr := lookupControlPlanePin(env, d.Cluster.Ref); perr != nil {
		return perr
	} else if !hasPin {
		if _, declCP, hasDecl := d.Cluster.ControlPlane(); hasDecl && declCP.Target != "" {
			if _, _, rerr := resolveControlPlaneSSH(ctx, env, d, false); rerr != nil {
				return rerr
			}
		}
	}
	rec, err := newClusterReconciler(env, nil)
	if err != nil {
		return err
	}
	tell := tuiEventAdapter(r)
	plan, err := rec.PlanChange(ctx, d.Path, cluster.NodeAdd{
		Target:         target,
		Name:           name,
		PrivateAddress: override,
	}, tell)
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
	fmt.Fprintf(env.Stdout, "Added %s to %s\n", out.ChosenNodeName, out.Ref)
	for _, msg := range out.Warnings {
		r.Warn("%s", msg)
	}
	return nil
}

var ownUninstallScript = registry.ZotUninstallScript + "\nrm -f " + AppliedCommitFile + "\nrmdir " + path.Dir(AppliedCommitFile) + " 2>/dev/null\ntrue"

func uninstall(ctx context.Context, orch orchestrator.Orchestrator, host remote, n cluster.Node) error {
	err := orch.Uninstall(ctx, orchestratorHost{host}, modelNode(n))
	if n.ControlPlane {
		if _, oerr := run(ctx, host, ownUninstallScript, ""); oerr != nil {
			err = errors.Join(err, oerr)
		}
	}
	return err
}

const consoleRepository = cluster.ConsoleRepository

func consoleAddresses(node cluster.Node) []netip.Addr {
	addresses := []netip.Addr{node.PrivateAddress}
	if node.PublicAddress.IsValid() {
		addresses = []netip.Addr{node.PublicAddress, node.PrivateAddress}
	}
	return addresses
}

func runConsole(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node cluster.Node, version, digest string, adminTLS registry.TLS) error {
	addresses := consoleAddresses(node)
	nodeTLS, err := readRegistryNodeTLS(ctx, host)
	if err != nil {
		if orchestrator.IsLockLost(ctx, err) {
			return orchestrator.ErrLockLost
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading registry node credentials: %w", err)
	}
	serverReg := &model.ServerRegistryTLS{
		Address:   registryAddr(node),
		CACert:    adminTLS.CACert,
		AdminCert: adminTLS.ClientCert,
		AdminKey:  adminTLS.ClientKey,
		NodeCert:  nodeTLS.ClientCert,
		NodeKey:   nodeTLS.ClientKey,
	}
	tell, end := telling(r, func(orchestrator.Step) string { return "Waiting for the console to be ready" })
	err = orch.RunConsole(ctx, model.ConsoleSpec{Version: version, Image: registry.Image(consoleRepository, digest), Registry: serverReg}, addresses, tell)
	end(err)
	if err != nil {
		return err
	}
	if err := registry.Tag(ctx, registryAddr(node), consoleRepository, digest, registry.LiveTag, host.DialTCP, adminTLS); err != nil {
		if orchestrator.IsLockLost(ctx, err) {
			return orchestrator.ErrLockLost
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("the console's image: %w", err)
	}
	return nil
}

func nodeRemove(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	name := cmd.Args().First()
	if err := clusterdir.CheckName(name); err != nil {
		return err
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
	if !cmd.Bool("unreachable") {
		if _, hasPin, perr := lookupControlPlanePin(env, d.Cluster.Ref); perr != nil {
			return perr
		} else if !hasPin {
			if _, declCP, hasDecl := d.Cluster.ControlPlane(); hasDecl && declCP.Target != "" {
				if _, _, rerr := resolveControlPlaneSSH(ctx, env, d, true); rerr != nil {
					return rerr
				}
			}
		}
	}
	rec, err := newClusterReconciler(env, nil)
	if err != nil {
		return err
	}
	tell := tuiEventAdapter(r)
	plan, err := rec.PlanChange(ctx, d.Path, cluster.NodeRemove{
		Name:        name,
		Unreachable: cmd.Bool("unreachable"),
		LoseVolumes: cmd.Bool("lose-volumes"),
	}, tell)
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
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", name, out.Ref)
	return nil
}
