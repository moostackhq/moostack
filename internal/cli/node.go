package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/release"
	"github.com/moostackhq/moostack/internal/tui"
)

const (
	// undoTimeout bounds undoing a failed node-add.
	undoTimeout = 5 * time.Minute
	// appsReadTimeout bounds node-add's read of the cluster's apps,
	// which no interrupt cuts short.
	appsReadTimeout = 10 * time.Second
)

// roleName is how the operator sees what a node is in its cluster.
func roleName(controlPlane bool) string {
	if controlPlane {
		return "control plane"
	}
	return "node"
}

// modelNode is n as an orchestrator takes it.
func modelNode(n clusterdir.Node) model.Node {
	return model.Node{
		Name:           n.Name,
		ControlPlane:   n.ControlPlane,
		PrivateAddress: n.PrivateAddress,
		Interface:      n.Interface,
		PublicAddress:  n.PublicAddress,
		Architecture:   n.Architecture,
		MemoryMiB:      n.MemoryMiB,
		GOGC:           n.GOGC,
		GOMEMLIMIT:     n.GOMEMLIMIT,
	}
}

// nodeAdd is mooctl cluster node-add.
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
	cp, hasCP, err := d.ControlPlane()
	if err != nil {
		return err
	}
	listed, err := d.Nodes()
	if err != nil {
		return err
	}
	if err := notANode(d, listed, target); err != nil {
		return err
	}
	connecting := r.Step("Connecting to " + target)
	connected := false
	defer func() {
		if !connected {
			connecting.Fail()
		}
	}()
	host, key, err := connect(ctx, env, target, nil)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	defer host.Close()
	lockOn := host
	var cpClient remote
	if hasCP {
		if cpClient, err = dialNode(ctx, env, cp); err != nil {
			if ctx.Err() != nil {
				return err
			}
			return fmt.Errorf("%w\nIf %s is gone, remove it with mooctl cluster node-remove --unreachable %s.", err, cp.Name, cp.Name)
		}
		defer cpClient.Close()
		lockOn = cpClient
	}

	op, ctx, err := begin(ctx, env, d.Path, remoteHost{lockOn}, hasCP)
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
	nodes, err := d.Nodes()
	if err != nil {
		return err
	}
	orch := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	var known []string
	if hasCP {
		if known, err = clusterNodeNames(ctx, orch); err != nil {
			return err
		}
	}
	if name == "" {
		name = freeName(nodes, known)
	} else if slices.Contains(known, name) && !slices.ContainsFunc(nodes, func(n clusterdir.Node) bool { return n.Name == name }) {
		return fmt.Errorf("the cluster has a Kubernetes node %s that isn't in the cluster directory; remove it with mooctl cluster node-remove %s, or choose another name", name, name)
	}
	for _, n := range nodes {
		if n.Name == name {
			return fmt.Errorf("the cluster has a node %s already; choose another name with --name", name)
		}
	}
	if err := notANode(d, nodes, target); err != nil {
		return err
	}

	found, err := orch.Preflight(ctx, orchestratorHost{host}, orchestrator.NodeRequest{Name: name, ControlPlane: !hasCP, PrivateAddress: override})
	if err != nil {
		return fmt.Errorf("%s: %w", target, err)
	}
	node := clusterdir.Node{
		Name:           name,
		Target:         target,
		HostKey:        key,
		PrivateAddress: found.PrivateAddress,
		Interface:      found.Interface,
		PublicAddress:  found.PublicAddress,
		Architecture:   found.Architecture,
		MemoryMiB:      found.MemoryMiB,
		GOGC:           found.GOGC,
		GOMEMLIMIT:     found.GOMEMLIMIT,
		ControlPlane:   !hasCP,
	}

	connected = true
	connecting.Done()
	r.Say("Adding %s to %s (%s, %s, %d MiB, %s)", name, d.Cluster.Ref, roleName(node.ControlPlane), node.Architecture, node.MemoryMiB, node.PrivateAddress)
	var console string
	if node.ControlPlane {
		downloading := r.Step("Downloading the console")
		dir, err := os.MkdirTemp("", "mooctl-console-")
		if err != nil {
			downloading.Fail()
			return err
		}
		defer os.RemoveAll(dir)
		client := &http.Client{Timeout: 10 * time.Minute}
		if console, err = release.Fetch(ctx, client, cmp.Or(env.Release, release.URL(commit)), "console-linux-"+node.Architecture+".tar", dir, downloading.Progress); err != nil {
			downloading.Fail()
			return err
		}
		downloading.Done()
	}

	consoleAt := ""
	if d.Cluster.Domain != "" {
		consoleAt = clusterdir.ConsoleHost(d.Cluster.Domain)
	}
	if err := add(ctx, r, orch, host, node, console, consoleAt); err != nil {
		return err
	}
	if err := d.WriteNode(node); err != nil {
		return err
	}
	recordOn := cpClient
	if node.ControlPlane {
		recordOn = host
	}
	redeploy := false
	if hasCP && !slices.ContainsFunc(nodes, func(n clusterdir.Node) bool { return n.Architecture == node.Architecture }) {
		reading, cancel := context.WithTimeout(context.WithoutCancel(ctx), appsReadTimeout)
		apps, err := orch.Apps(reading)
		cancel()
		redeploy = err == nil && len(apps) > 0
	}
	if err := op.finish(ctx, "node-add "+name, remoteHost{recordOn}); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Added %s to %s\n", name, d.Cluster.Ref)
	if redeploy {
		r.Warn("%s is the cluster's first %s node; deploy its built apps again to run them there.", name, node.Architecture)
	}
	return nil
}

// notANode refuses target if it is the target of one of nodes, the nodes
// of the cluster of d.
func notANode(d *clusterdir.Dir, nodes []clusterdir.Node, target string) error {
	for _, n := range nodes {
		if n.Target == target {
			return fmt.Errorf("%s is node %s of %s already", target, n.Name, d.Cluster.Ref)
		}
	}
	return nil
}

// clusterNodeNames are the names of the nodes the cluster has.
func clusterNodeNames(ctx context.Context, orch orchestrator.Orchestrator) ([]string, error) {
	nodes, err := orch.Nodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing the cluster's nodes: %w", err)
	}
	var names []string
	for _, n := range nodes {
		names = append(names, n.Name)
	}
	return names, nil
}

// freeName is the first of node1, node2 and so on that neither a node of
// nodes nor a node of known, those the cluster has, is called.
func freeName(nodes []clusterdir.Node, known []string) string {
	for i := 1; ; i++ {
		name := fmt.Sprintf("node%d", i)
		if !slices.Contains(known, name) && !slices.ContainsFunc(nodes, func(n clusterdir.Node) bool { return n.Name == name }) {
			return name
		}
	}
}

// ownUninstallScript removes from a control plane what the commands put
// there themselves: the registry and the applied commit.
var ownUninstallScript = registry.ZotUninstallScript + "\nrm -f " + AppliedCommitFile + "\nrmdir " + path.Dir(AppliedCommitFile) + " 2>/dev/null\ntrue"

// uninstall removes the node n from host: what the orchestrator put
// there, and from a control plane the registry and the applied commit
// as well. It fails if the orchestrator's part does.
func uninstall(ctx context.Context, orch orchestrator.Orchestrator, host remote, n clusterdir.Node) error {
	err := orch.Uninstall(ctx, orchestratorHost{host}, modelNode(n))
	if n.ControlPlane {
		if _, oerr := run(ctx, host, ownUninstallScript, ""); oerr != nil {
			err = errors.Join(err, oerr)
		}
	}
	return err
}

// add makes host the node, and a control plane the host of the registry
// and of the console, whose image archive is at console, served at the
// host consoleAt too if it isn't empty. If it fails, it leaves nothing
// of them on host, which it reports as the step Uninstalling.
func add(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, console, consoleAt string) error {
	added, uninstalling, err := install(ctx, r, orch, host, node)
	if err == nil && node.ControlPlane {
		err = installConsole(ctx, r, orch, host, node, console)
	}
	if err == nil && node.ControlPlane && consoleAt != "" {
		routing := r.Step("Adding the console's route at " + consoleAt)
		if err = orch.ServeConsoleAt(ctx, consoleAt); err != nil {
			routing.Fail()
			err = fmt.Errorf("adding the console's route at %s: %w", consoleAt, err)
		} else {
			routing.Done()
		}
	}
	if err == nil {
		return nil
	}
	undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
	defer cancel()
	if uninstalling == nil && (added || node.ControlPlane) {
		uninstalling = r.Step("Uninstalling")
	}
	failed := false
	if added {
		if uerr := orch.Uninstall(undo, orchestratorHost{host}, modelNode(node)); uerr != nil {
			failed = true
			err = errors.Join(err, fmt.Errorf("uninstalling from %s: %w", node.Target, uerr))
		}
	}
	if node.ControlPlane {
		if _, uerr := run(undo, host, ownUninstallScript, ""); uerr != nil {
			failed = true
			err = errors.Join(err, fmt.Errorf("uninstalling from %s: %w", node.Target, uerr))
		}
	}
	switch {
	case uninstalling == nil:
	case failed:
		uninstalling.Fail()
	default:
		uninstalling.Done()
	}
	return err
}

// install has the orchestrator make host the node, and installs the
// registry on a control plane once the orchestrator starts it. It
// reports the orchestrator's steps, Starting under the step of
// Installing, each with the state the orchestrator tells of it, and
// the registry's install as the step Installing zot if it outlasts the
// orchestrator's by a second, or fails within it. A registry's install
// that fails while the orchestrator still adds ends the add, which
// fails with the registry's error. It stops the
// registry's install once the orchestrator tells that it uninstalls, or
// fails. It reports whether the orchestrator added the node, and
// returns the step Uninstalling, still running, if the orchestrator
// told that it uninstalls.
func install(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node) (added bool, uninstalling *tui.Step, err error) {
	interrupted := ctx.Err
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	installing, stopZot := context.WithCancel(ctx)
	defer stopZot()
	zot := make(chan error, 1)
	started := false
	var mu sync.Mutex
	var running *tui.Step
	on := func(orchestrator.Progress) {}
	next := func(label string) {
		if running != nil {
			running.Done()
		}
		running = r.Step(label)
		on = tellingOn(running)
	}
	tell := func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		if p.Item != "" || p.State != "" {
			on(p)
			return
		}
		switch p.Step {
		case orchestrator.Installing:
			if node.ControlPlane {
				next("Installing k3s and zot")
			} else {
				next("Installing k3s")
			}
		case orchestrator.Starting:
			if !node.ControlPlane {
				return
			}
			started = true
			go func() {
				_, err := runStoppable(installing, host, registry.ZotScript(node.Architecture, node.PrivateAddress))
				switch {
				case err == nil:
				case installing.Err() == nil:
					err = fmt.Errorf("installing zot: %w", err)
					cancel(err)
				case ctx.Err() != nil:
					err = context.Cause(ctx)
				default:
					err = nil
				}
				zot <- err
			}()
		case orchestrator.WaitingForNode:
			next("Waiting for " + node.Name + " to be Ready")
		case orchestrator.Uninstalling:
			stopZot()
			if running != nil {
				running.Fail()
			}
			running = r.Step("Uninstalling")
			uninstalling, on = running, func(orchestrator.Progress) {}
		}
	}
	err = orch.AddNode(ctx, orchestratorHost{host}, modelNode(node), tell)
	added = err == nil
	switch {
	case running == nil || uninstalling != nil:
	case err != nil:
		running.Fail()
	default:
		running.Done()
	}
	if !started {
		return added, uninstalling, err
	}
	if err != nil {
		stopZot()
		if zerr := <-zot; zerr != nil && !errors.Is(err, zerr) {
			err = errors.Join(err, zerr)
		}
		return added, uninstalling, err
	}
	var step *tui.Step
	select {
	case err = <-zot:
		if err != nil && interrupted() == nil {
			step = r.Step("Installing zot")
		}
	case <-time.After(time.Second):
		step = r.Step("Installing zot")
		err = <-zot
	}
	switch {
	case step == nil:
	case err != nil:
		step.Fail()
	default:
		step.Done()
	}
	return added, uninstalling, err
}

// consoleRepository is the console's repository in the cluster's
// registry, under a name no app can have.
const consoleRepository = "kube-system/console"

// installConsole pushes the console's image, the archive at console, to
// the registry on node, the control plane, at host, and runs it.
func installConsole(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, console string) error {
	pushing := r.Step("Pushing the console")
	digest, err := registry.Push(ctx, map[string]string{node.Architecture: console}, registryAddr(node), consoleRepository, host.DialTCP, pushing.Progress)
	if err != nil {
		pushing.Fail()
		return fmt.Errorf("the console's image: %w", err)
	}
	pushing.Done()
	return runConsole(ctx, r, orch, host, node, digest)
}

// runConsole has the orchestrator run the console from its image of
// digest, which is in the registry on node, the control plane, at host,
// on the node's addresses. It then marks the image as the one that
// runs. It reports the wait for the console as a step, with the state
// the orchestrator tells of it.
func runConsole(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, digest string) error {
	addresses := []netip.Addr{node.PrivateAddress}
	if node.PublicAddress.IsValid() {
		addresses = []netip.Addr{node.PublicAddress, node.PrivateAddress}
	}
	tell, end := telling(r, func(orchestrator.Step) string { return "Waiting for the console to be ready" })
	err := orch.RunConsole(ctx, registry.Image(consoleRepository, digest), addresses, tell)
	end(err)
	if err != nil {
		return err
	}
	if err := registry.Tag(ctx, registryAddr(node), consoleRepository, digest, registry.LiveTag, host.DialTCP); err != nil {
		return fmt.Errorf("the console's image: %w", err)
	}
	return nil
}

// nodeRemove is mooctl cluster node-remove.
func nodeRemove(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	name := cmd.Args().First()
	if err := clusterdir.CheckName(name); err != nil {
		return err
	}
	unreachable := cmd.Bool("unreachable")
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
	cp, hasCP, err := d.ControlPlane()
	if err != nil {
		return err
	}
	nodes, err := d.Nodes()
	if err != nil {
		return err
	}
	_, inDir := findNode(nodes, name)
	if !hasCP {
		if inDir {
			return errors.New("the cluster directory has nodes but no control plane")
		}
		return fmt.Errorf("the cluster has no node %s", name)
	}
	if inDir && len(nodes) == 1 && !cmd.Bool("yes") {
		return lastNode(name)
	}

	r.Say("Removing %s from %s", name, d.Cluster.Ref)
	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	defer connecting.Fail()
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		if !unreachable {
			return fmt.Errorf("%w\nPass --unreachable to remove nodes without the control plane.", err)
		}
		return removeWithoutControlPlane(ctx, env, r, connecting, d, cp, name, cmd.Bool("yes"))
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
	if nodes, err = d.Nodes(); err != nil {
		return err
	}
	n, inDir := findNode(nodes, name)
	lastControlPlane := inDir && n.ControlPlane && len(nodes) == 1
	orch := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	known, err := clusterNodeNames(ctx, orch)
	if err != nil && !lastControlPlane {
		return err
	}
	onCluster := slices.Contains(known, name)
	if !inDir && !onCluster {
		return fmt.Errorf("the cluster has no node %s", name)
	}
	if lastControlPlane && !cmd.Bool("yes") {
		return lastNode(name)
	}

	var recordOn lockHost = remoteHost{cpClient}
	switch {
	case inDir && n.ControlPlane:
		var others []string
		for _, o := range nodes {
			if o.Name != name {
				others = append(others, o.Name)
			}
		}
		for _, k := range known {
			if k != name && !slices.Contains(others, k) {
				others = append(others, k)
			}
		}
		if len(others) > 0 {
			return fmt.Errorf("%s is the control plane, which goes last; remove %s first", name, strings.Join(others, ", "))
		}
		connecting.Done()
		uninstalling := r.Step("Uninstalling")
		if err := uninstall(ctx, orch, cpClient, n); err != nil {
			uninstalling.Fail()
			return fmt.Errorf("uninstalling from %s: %w; run node-remove again", name, err)
		}
		uninstalling.Done()
		recordOn = nil
	default:
		var host remote
		if inDir {
			if host, err = dialNode(ctx, env, n); err != nil {
				if ctx.Err() != nil {
					return err
				}
				if !unreachable {
					return fmt.Errorf("%w\nPass --unreachable to remove it from the cluster anyway, leaving k3s on it.", err)
				}
				host = nil
			} else {
				defer host.Close()
			}
		}
		connecting.Done()
		var on orchestrator.Host
		if host != nil {
			on = orchestratorHost{host}
		}
		var last orchestrator.Step
		tell, end := telling(r, func(s orchestrator.Step) string {
			last = s
			switch s {
			case orchestrator.Draining:
				return "Draining " + name
			case orchestrator.Uninstalling:
				return "Uninstalling"
			}
			return "Removing " + name + " from the cluster"
		})
		err := orch.RemoveNode(ctx, name, on, orchestrator.RemoveOptions{LoseVolumes: cmd.Bool("lose-volumes"), Unreachable: inDir && host == nil}, tell)
		end(err)
		var held *orchestrator.VolumesError
		switch {
		case errors.As(err, &held):
			return fmt.Errorf("%w; pass --lose-volumes to remove it anyway", err)
		case err != nil && last == orchestrator.Uninstalling:
			return fmt.Errorf("%w; run node-remove again", err)
		case err != nil:
			return err
		}
		switch {
		case inDir && host == nil:
			r.Warn("%s can't be reached; if k3s still runs there, it registers again: run k3s-agent-uninstall.sh on it.", name)
		case !inDir:
			r.Warn("if k3s still runs on %s's host, it registers again: run k3s-agent-uninstall.sh there.", name)
		}
	}
	if inDir {
		if err := d.RemoveNode(name); err != nil {
			return err
		}
	}
	if err := op.finish(ctx, "node-remove "+name, recordOn); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", name, d.Cluster.Ref)
	return nil
}

// findNode is the node called name in nodes, and whether there is one.
func findNode(nodes []clusterdir.Node, name string) (clusterdir.Node, bool) {
	i := slices.IndexFunc(nodes, func(n clusterdir.Node) bool { return n.Name == name })
	if i < 0 {
		return clusterdir.Node{}, false
	}
	return nodes[i], true
}

// lastNode is the refusal to remove the cluster's last node, name,
// without --yes.
func lastNode(name string) error {
	return fmt.Errorf("%s is the cluster's last node: removing it removes the cluster's k3s and everything running on it; pass --yes to remove it", name)
}

// removeWithoutControlPlane removes the node called name from the
// cluster directory d, whose control plane cp can't be reached: an
// agent, uninstalled if its host answers, or the control plane once it
// is the last node, with yes. It takes no lock. It ends connecting, the
// step that connects, which is still running.
func removeWithoutControlPlane(ctx context.Context, env Env, r *tui.Report, connecting *tui.Step, d *clusterdir.Dir, cp clusterdir.Node, name string, yes bool) error {
	op, ctx, err := begin(ctx, env, d.Path, nil, false)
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
	nodes, err := d.Nodes()
	if err != nil {
		return err
	}
	n, ok := findNode(nodes, name)
	if !ok {
		return fmt.Errorf("the cluster has no node %s", name)
	}
	if n.ControlPlane && len(nodes) > 1 {
		return fmt.Errorf("%s is the control plane, which goes last; remove the other %s first, with --unreachable", name, plural(len(nodes)-1, "node"))
	}
	if len(nodes) == 1 && !yes {
		return lastNode(name)
	}
	host, err := dialNode(ctx, env, n)
	if ctx.Err() != nil {
		if err == nil {
			host.Close()
		}
		return context.Cause(ctx)
	}
	connecting.Done()
	if err == nil {
		uninstalling := r.Step("Uninstalling")
		err = uninstall(ctx, orchestratorOf(env, d.Cluster, cp.PrivateAddress, nil), host, n)
		host.Close()
		if err != nil {
			uninstalling.Fail()
			return fmt.Errorf("uninstalling from %s: %w; run node-remove again", name, err)
		}
		uninstalling.Done()
	} else {
		r.Warn("%s can't be reached; if k3s still runs there, uninstall it there.", name)
	}
	if err := d.RemoveNode(name); err != nil {
		return err
	}
	if err := op.finish(ctx, "node-remove "+name, nil); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", name, d.Cluster.Ref)
	return nil
}
