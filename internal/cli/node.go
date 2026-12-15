package cli

import (
	"bytes"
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
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/release"
	"github.com/moostackhq/moostack/internal/tui"
)

const (
	undoTimeout     = 5 * time.Minute
	appsReadTimeout = 10 * time.Second
)

func roleName(controlPlane bool) string {
	if controlPlane {
		return "control plane"
	}
	return "node"
}

func modelNode(n clusterdir.Node) model.Node {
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
	connecting := r.Step("Connecting to " + target + " for " + d.Cluster.Ref)
	defer connecting.Fail()
	if err := updateFromRemote(ctx, d.Path); err != nil {
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	if _, _, err := checkStateEngine(d); err != nil {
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
	if name != "" {
		if _, err := checkDeclaredForAdd(d, name, target, !hasCP, override); err != nil {
			return err
		}
	}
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
			return fmt.Errorf("%s: %w\nIf %s is gone from %s, remove it with mooctl -c %s cluster node-remove --unreachable %s.", d.Cluster.Ref, err, cp.Name, d.Cluster.Ref, d.Cluster.Ref, cp.Name)
		}
		defer cpClient.Close()
		lockOn = cpClient
	}

	orch, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	if err != nil {
		return err
	}
	var known []string
	if hasCP {
		if known, err = clusterNodeNames(ctx, orch); err != nil {
			return err
		}
	}
	explicitName := name != ""
	if name == "" {
		name = freeName(listed, d.Cluster.Nodes, known)
	} else if slices.Contains(known, name) && !slices.ContainsFunc(listed, func(n clusterdir.Node) bool { return n.Name == name }) {
		return fmt.Errorf("cluster %s has a Kubernetes node %s that isn't in the cluster directory; remove it with mooctl -c %s cluster node-remove %s, or choose another name", d.Cluster.Ref, name, d.Cluster.Ref, name)
	}
	for _, n := range listed {
		if n.Name == name {
			return fmt.Errorf("cluster %s has a node %s already; choose another name with --name", d.Cluster.Ref, name)
		}
	}
	if _, err := checkDeclaredForAdd(d, name, target, !hasCP, override); err != nil {
		return err
	}

	found, err := orch.Preflight(ctx, orchestratorHost{host}, orchestrator.NodeRequest{Name: name, ControlPlane: !hasCP, PrivateAddress: override})
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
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
		ControlPlane:   !hasCP,
	}
	plannedCluster := d.Cluster

	connecting.Done()
	if err := confirmPlan(ctx, env, cmd, formatNodeAddPlan(d.Cluster.Ref, node, cp.Name, plannedCluster.Engine)); err != nil {
		return err
	}

	checking := r.Step("Checking " + d.Cluster.Ref)
	defer checking.Fail()
	op, ctx, err := begin(ctx, env, d.Path, remoteHost{lockOn}, hasCP)
	if err != nil {
		return err
	}
	defer op.release()
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	if _, _, err := checkStateEngine(d); err != nil {
		return err
	}
	if err := sameControlPlane(d, cp); err != nil {
		return err
	}
	if d.Cluster.Engine != plannedCluster.Engine {
		return fmt.Errorf("%s's engine changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
	nodes, err := d.Nodes()
	if err != nil {
		return err
	}
	if !d.Cluster.Equal(plannedCluster) {
		orch, err = orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
		if err != nil {
			return err
		}
	}
	if hasCP {
		if known, err = clusterNodeNames(ctx, orch); err != nil {
			return err
		}
	}
	if slices.Contains(known, name) && !slices.ContainsFunc(nodes, func(n clusterdir.Node) bool { return n.Name == name }) {
		return fmt.Errorf("cluster %s has a Kubernetes node %s that isn't in the cluster directory; remove it with mooctl -c %s cluster node-remove %s, or choose another name", d.Cluster.Ref, name, d.Cluster.Ref, name)
	}
	for _, n := range nodes {
		if n.Name == name {
			if !explicitName {
				return fmt.Errorf("cluster %s gained node %s meanwhile; run again", d.Cluster.Ref, name)
			}
			return fmt.Errorf("cluster %s has a node %s already; choose another name with --name", d.Cluster.Ref, name)
		}
	}
	if err := notANode(d, nodes, target); err != nil {
		return err
	}
	declNode, err := checkDeclaredForAdd(d, name, target, !hasCP, override)
	if err != nil {
		return err
	}
	foundNow, err := orch.Preflight(ctx, orchestratorHost{host}, orchestrator.NodeRequest{Name: name, ControlPlane: !hasCP, PrivateAddress: override})
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("%s: %w", target, err)
	}
	if foundNow.PrivateAddress != node.PrivateAddress || foundNow.PublicAddress != node.PublicAddress || foundNow.Architecture != node.Architecture {
		return fmt.Errorf("%s changed meanwhile; run again", target)
	}
	node.Interface = foundNow.Interface
	node.MemoryMiB = foundNow.MemoryMiB
	checking.Done()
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
	if err := add(ctx, r, orch, host, node, foundNow, console, consoleAt); err != nil {
		return err
	}
	if err := d.SetDeclaredNode(name, declNode); err != nil {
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

func notANode(d *clusterdir.Dir, nodes []clusterdir.Node, target string) error {
	for _, n := range nodes {
		if n.Target == target {
			return fmt.Errorf("%s is node %s of %s already", target, n.Name, d.Cluster.Ref)
		}
	}
	return nil
}

func clusterNodeNames(ctx context.Context, orch orchestrator.Orchestrator) ([]string, error) {
	nodes, err := orch.Nodes(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf("listing the cluster's nodes: %w", err)
	}
	var names []string
	for _, n := range nodes {
		names = append(names, n.Name)
	}
	return names, nil
}

func checkStateEngine(d *clusterdir.Dir) (clusterdir.State, bool, error) {
	st, ok, err := d.State()
	if err != nil {
		return clusterdir.State{}, false, err
	}
	if ok && st.Engine != d.Cluster.Engine {
		return clusterdir.State{}, false, fmt.Errorf("cluster %s state records %s %s, but cluster.yaml declares %s %s; align engine before adding nodes", d.Cluster.Ref, st.Engine.Type, st.Engine.Version, d.Cluster.Engine.Type, d.Cluster.Engine.Version)
	}
	return st, ok, nil
}

func checkDeclaredForAdd(d *clusterdir.Dir, name, target string, controlPlane bool, override netip.Addr) (clusterdir.DeclaredNode, error) {
	decl := clusterdir.DeclaredNode{
		Target:         target,
		ControlPlane:   controlPlane,
		PrivateAddress: override,
	}
	if existing, ok := d.Cluster.Nodes[name]; ok {
		if existing.Target != target {
			return clusterdir.DeclaredNode{}, fmt.Errorf("cluster %s already declares node %s with target %s in cluster.yaml; choose another name with --name", d.Cluster.Ref, name, existing.Target)
		}
		if !decl.PrivateAddress.IsValid() {
			decl.PrivateAddress = existing.PrivateAddress
		}
	}
	if err := d.ValidateDeclaredNode(name, decl); err != nil {
		return clusterdir.DeclaredNode{}, err
	}
	return decl, nil
}

func checkRemoveDeclared(d *clusterdir.Dir, name string) error {
	if err := d.ValidateRemoveDeclaredNode(name); err != nil {
		var others []string
		for n := range d.Cluster.Nodes {
			if n != name {
				others = append(others, n)
			}
		}
		slices.Sort(others)
		if len(others) > 0 {
			return fmt.Errorf("%s is %s's control plane and cluster.yaml still declares %s; remove them from cluster.yaml first", name, d.Cluster.Ref, strings.Join(others, ", "))
		}
		return err
	}
	return nil
}

func freeName(nodes []clusterdir.Node, declared map[string]clusterdir.DeclaredNode, known []string) string {
	for i := 1; ; i++ {
		name := fmt.Sprintf("node%d", i)
		_, isDeclared := declared[name]
		if !isDeclared && !slices.Contains(known, name) && !slices.ContainsFunc(nodes, func(n clusterdir.Node) bool { return n.Name == name }) {
			return name
		}
	}
}

var ownUninstallScript = registry.ZotUninstallScript + "\nrm -f " + AppliedCommitFile + "\nrmdir " + path.Dir(AppliedCommitFile) + " 2>/dev/null\ntrue"

func uninstall(ctx context.Context, orch orchestrator.Orchestrator, host remote, n clusterdir.Node) error {
	err := orch.Uninstall(ctx, orchestratorHost{host}, modelNode(n))
	if n.ControlPlane {
		if _, oerr := run(ctx, host, ownUninstallScript, ""); oerr != nil {
			err = errors.Join(err, oerr)
		}
	}
	return err
}

func add(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, preflight model.Node, console, consoleAt string) error {
	added, uninstalling, err := install(ctx, r, orch, host, node, preflight)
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

func install(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, preflight model.Node) (added bool, uninstalling *tui.Step, err error) {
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
	err = orch.AddNode(ctx, orchestratorHost{host}, preflight, tell)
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

const consoleRepository = "moostack-system/console"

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
			return fmt.Errorf("cluster %s's directory has nodes but no control plane", d.Cluster.Ref)
		}
		return fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, name)
	}

	r.Say("Removing %s from %s", name, d.Cluster.Ref)
	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	defer connecting.Fail()
	if err := updateFromRemote(ctx, d.Path); err != nil {
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	cp, hasCP, err = d.ControlPlane()
	if err != nil {
		return err
	}
	nodes, err = d.Nodes()
	if err != nil {
		return err
	}
	if !hasCP {
		if _, inDir := findNode(nodes, name); inDir {
			return fmt.Errorf("cluster %s's directory has nodes but no control plane", d.Cluster.Ref)
		}
		return fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, name)
	}
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		if !unreachable {
			return fmt.Errorf("%s: %w\nPass --unreachable to remove nodes from %s without the control plane.", d.Cluster.Ref, err, d.Cluster.Ref)
		}
		return removeWithoutControlPlane(ctx, env, cmd, r, connecting, d, cp, nodes, name)
	}
	defer cpClient.Close()

	plannedCluster := d.Cluster
	n, inDir := findNode(nodes, name)
	lastControlPlane := inDir && n.ControlPlane && len(nodes) == 1
	orch, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	if err != nil {
		return err
	}
	known, err := clusterNodeNames(ctx, orch)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if !lastControlPlane {
			return err
		}
	}
	onCluster := slices.Contains(known, name)
	if !inDir && !onCluster {
		return fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, name)
	}
	if inDir && n.ControlPlane {
		if others := otherNodes(nodes, known, name); len(others) > 0 {
			return fmt.Errorf("%s is %s's control plane, which goes last; remove %s first", name, d.Cluster.Ref, strings.Join(others, ", "))
		}
	}
	if inDir {
		if err := checkRemoveDeclared(d, name); err != nil {
			return err
		}
	}
	var host remote
	if !n.ControlPlane && inDir {
		if host, err = dialNode(ctx, env, n); err != nil {
			if ctx.Err() != nil {
				return err
			}
			if !unreachable {
				return fmt.Errorf("%w\nPass --unreachable to remove %s from %s anyway, leaving k3s on it.", err, name, d.Cluster.Ref)
			}
			host = nil
		} else {
			defer host.Close()
		}
	}
	connecting.Done()

	plan := nodeRemovePlan{
		ref:           d.Cluster.Ref,
		name:          name,
		controlPlane:  inDir && n.ControlPlane,
		target:        n.Target,
		hostKey:       n.HostKey,
		inDir:         inDir,
		onCluster:     onCluster,
		lastNode:      lastControlPlane,
		hostReachable: inDir && (n.ControlPlane || host != nil),
		loseVolumes:   cmd.Bool("lose-volumes"),
	}
	if err := confirmPlan(ctx, env, cmd, formatNodeRemovePlan(plan)); err != nil {
		return err
	}

	checking := r.Step("Checking " + d.Cluster.Ref)
	defer checking.Fail()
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
	n, inDir = findNode(nodes, name)
	lastControlPlane = inDir && n.ControlPlane && len(nodes) == 1
	if !d.Cluster.Equal(plannedCluster) {
		orch, err = orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
		if err != nil {
			return err
		}
	}
	known, err = clusterNodeNames(ctx, orch)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if !lastControlPlane {
			return err
		}
	}
	onCluster = slices.Contains(known, name)
	if !inDir && !onCluster {
		return fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, name)
	}
	if inDir && n.ControlPlane {
		if others := otherNodes(nodes, known, name); len(others) > 0 {
			return fmt.Errorf("%s is %s's control plane, which goes last; remove %s first", name, d.Cluster.Ref, strings.Join(others, ", "))
		}
	}
	if inDir {
		if err := checkRemoveDeclared(d, name); err != nil {
			return err
		}
	}
	if plan.inDir != inDir || (!lastControlPlane && plan.onCluster != onCluster) || (inDir && (n.Target != plan.target || !sameHostKey(n.HostKey, plan.hostKey))) {
		return fmt.Errorf("%s on %s changed in the remote meanwhile; run again", name, d.Cluster.Ref)
	}
	checking.Done()

	var recordOn lockHost = remoteHost{cpClient}
	switch {
	case inDir && n.ControlPlane:
		uninstalling := r.Step("Uninstalling")
		if err := uninstall(ctx, orch, cpClient, n); err != nil {
			uninstalling.Fail()
			return fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove %s again", name, err, d.Cluster.Ref, name)
		}
		uninstalling.Done()
		recordOn = nil
	default:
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
			if cmd.Bool("lose-volumes") {
				return fmt.Errorf("%w; run mooctl -c %s cluster node-remove --lose-volumes %s again", err, d.Cluster.Ref, name)
			}
			return fmt.Errorf("%w; run mooctl -c %s cluster node-remove %s again", err, d.Cluster.Ref, name)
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
		if err := removeNodeFromDir(d, name); err != nil {
			return err
		}
	}
	if err := op.finish(ctx, "node-remove "+name, recordOn); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", name, d.Cluster.Ref)
	return nil
}

func otherNodes(nodes []clusterdir.Node, known []string, name string) []string {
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
	return others
}

func sameHostKey(a, b ssh.PublicKey) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return bytes.Equal(a.Marshal(), b.Marshal())
}

func findNode(nodes []clusterdir.Node, name string) (clusterdir.Node, bool) {
	i := slices.IndexFunc(nodes, func(n clusterdir.Node) bool { return n.Name == name })
	if i < 0 {
		return clusterdir.Node{}, false
	}
	return nodes[i], true
}

func removeWithoutControlPlane(ctx context.Context, env Env, cmd *cli.Command, r *tui.Report, connecting *tui.Step, d *clusterdir.Dir, cp clusterdir.Node, nodes []clusterdir.Node, name string) error {
	defer connecting.Fail()
	n, ok := findNode(nodes, name)
	if !ok {
		return fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, name)
	}
	if n.ControlPlane && len(nodes) > 1 {
		return fmt.Errorf("%s is %s's control plane, which goes last; remove the other %s first, with --unreachable", name, d.Cluster.Ref, plural(len(nodes)-1, "node"))
	}
	if err := checkRemoveDeclared(d, name); err != nil {
		return err
	}
	host, err := dialNode(ctx, env, n)
	if ctx.Err() != nil {
		if err == nil {
			host.Close()
		}
		return context.Cause(ctx)
	}
	if err == nil {
		defer host.Close()
	}
	connecting.Done()

	plan := nodeRemovePlan{
		ref:           d.Cluster.Ref,
		name:          name,
		controlPlane:  n.ControlPlane,
		target:        n.Target,
		hostKey:       n.HostKey,
		inDir:         true,
		lastNode:      len(nodes) == 1,
		withoutCP:     true,
		hostReachable: err == nil,
	}
	if err := confirmPlan(ctx, env, cmd, formatNodeRemovePlan(plan)); err != nil {
		return err
	}

	checking := r.Step("Checking " + d.Cluster.Ref)
	defer checking.Fail()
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
	if nodes, err = d.Nodes(); err != nil {
		return err
	}
	n, ok = findNode(nodes, name)
	if !ok {
		return fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, name)
	}
	if n.ControlPlane && len(nodes) > 1 {
		return fmt.Errorf("%s is %s's control plane, which goes last; remove the other %s first, with --unreachable", name, d.Cluster.Ref, plural(len(nodes)-1, "node"))
	}
	if err := checkRemoveDeclared(d, name); err != nil {
		return err
	}
	if n.Target != plan.target || !sameHostKey(n.HostKey, plan.hostKey) {
		return fmt.Errorf("%s on %s changed in the remote meanwhile; run again", name, d.Cluster.Ref)
	}
	checking.Done()

	if host != nil {
		orch, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, nil)
		if err != nil {
			return err
		}
		uninstalling := r.Step("Uninstalling")
		err = uninstall(ctx, orch, host, n)
		if err != nil {
			uninstalling.Fail()
			return fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove --unreachable %s again", name, err, d.Cluster.Ref, name)
		}
		uninstalling.Done()
	} else {
		r.Warn("%s can't be reached; if k3s still runs there, uninstall it there.", name)
	}
	if err := removeNodeFromDir(d, name); err != nil {
		return err
	}
	if err := op.finish(ctx, "node-remove "+name, nil); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", name, d.Cluster.Ref)
	return nil
}

func removeNodeFromDir(d *clusterdir.Dir, name string) error {
	if _, declared := d.Cluster.Nodes[name]; declared {
		if err := d.RemoveDeclaredNode(name); err != nil {
			return err
		}
	}
	return d.RemoveNode(name)
}
