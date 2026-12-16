package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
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
	if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return err
	}
	if state, hasState, err := d.State(); err != nil {
		return err
	} else {
		if err := checkClusterVsStateDrift(d, state, hasState); err != nil {
			return err
		}
		if err := notANode(d, state.Nodes, target); err != nil {
			return err
		}
	}
	chosenName := name
	explicitName := name != ""
	opts := reconcileOptions{
		Shortcut:     true,
		ExplicitName: explicitName,
		UpdateBefore: true,
		ConnectStep:  "Connecting to " + target + " for " + d.Cluster.Ref,
		BuildDesired: func(d *clusterdir.Dir, state clusterdir.State, hasState bool, liveNodes []string, _ bool, opts *reconcileOptions) (clusterdir.Cluster, error) {
			if err := notANode(d, state.Nodes, target); err != nil {
				return clusterdir.Cluster{}, err
			}
			hasCP := slices.ContainsFunc(state.Nodes, func(n clusterdir.Node) bool { return n.ControlPlane })
			nodeName := name
			if nodeName == "" {
				nodeName = freeName(state.Nodes, d.Cluster.Nodes, liveNodes)
			} else if slices.Contains(liveNodes, nodeName) && !slices.ContainsFunc(state.Nodes, func(n clusterdir.Node) bool { return n.Name == nodeName }) {
				return clusterdir.Cluster{}, fmt.Errorf("cluster %s has a Kubernetes node %s that isn't in the cluster directory; remove it with mooctl -c %s cluster node-remove %s, or choose another name", d.Cluster.Ref, nodeName, d.Cluster.Ref, nodeName)
			}
			for _, n := range state.Nodes {
				if n.Name == nodeName {
					return clusterdir.Cluster{}, fmt.Errorf("cluster %s has a node %s already; choose another name with --name", d.Cluster.Ref, nodeName)
				}
			}
			decl := clusterdir.DeclaredNode{
				Target:         target,
				ControlPlane:   !hasCP,
				PrivateAddress: override,
			}
			if err := d.ValidateDeclaredNode(nodeName, decl); err != nil {
				return clusterdir.Cluster{}, err
			}
			desired := d.Cluster
			desired.Nodes = maps.Clone(d.Cluster.Nodes)
			if desired.Nodes == nil {
				desired.Nodes = map[string]clusterdir.DeclaredNode{}
			}
			desired.Nodes[nodeName] = decl
			chosenName = nodeName
			opts.CommitMsg = "node-add " + nodeName
			return desired, nil
		},
	}
	res, err := reconcileCluster(ctx, env, cmd, r, d, opts)
	if err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Added %s to %s\n", chosenName, d.Cluster.Ref)
	for _, msg := range res.PostWarnings {
		r.Warn("%s", msg)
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

func add(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, preflight model.Node, pins resolvedClusterPins, consoleTar, consoleAt string) (*model.RegistryTLS, clusterdir.ConsoleState, error) {
	var pki registry.PKI
	var nodeTLS *model.RegistryTLS
	var consoleState clusterdir.ConsoleState
	if node.ControlPlane {
		var err error
		pki, err = registry.GeneratePKI(node.PrivateAddress)
		if err != nil {
			return nil, clusterdir.ConsoleState{}, err
		}
		nodeTLS = modelRegistryTLS(pki.NodeTLS())
		preflight.RegistryTLS = nodeTLS.Clone()
	}
	added, uninstalling, err := install(ctx, r, orch, host, node, preflight, pki, pins.Zot)
	if err == nil && node.ControlPlane {
		if pins.Console.Track == consoleTrackOCI {
			err = runConsoleOCI(ctx, r, orch, node, pins.Console.Version, pins.Console.Image)
			if err == nil {
				consoleState = clusterdir.ConsoleState{
					Version: pins.Console.Version,
					Image:   pins.Console.Image,
				}
			}
		} else {
			var pushedImage string
			pushedImage, err = installConsole(ctx, r, orch, host, node, pins.Console.Version, consoleTar, pki.AdminTLS())
			if err == nil {
				consoleState = clusterdir.ConsoleState{
					Version: pins.Console.Version,
					Image:   pushedImage,
					Channel: pins.Console.Channel,
				}
			}
		}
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
		return nodeTLS, consoleState, nil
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
	return nil, clusterdir.ConsoleState{}, err
}

func install(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, preflight model.Node, pki registry.PKI, zotPin clusterdir.ZotState) (added bool, uninstalling *tui.Step, err error) {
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
				zotScript, err := registry.ZotScript(zotPin.Version, node.Architecture, zotPin.SHA256[node.Architecture], node.PrivateAddress)
				if err == nil {
					err = uploadZotPKI(installing, host, pki)
				}
				if err == nil {
					_, err = runStoppable(installing, host, zotScript)
				}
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

func installConsole(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, version, console string, adminTLS registry.TLS) (string, error) {
	pushing := r.Step("Pushing the console")
	digest, err := registry.Push(ctx, map[string]string{node.Architecture: console}, registryAddr(node), consoleRepository, host.DialTCP, adminTLS, pushing.Progress)
	if err != nil {
		pushing.Fail()
		return "", fmt.Errorf("the console's image: %w", err)
	}
	pushing.Done()
	if err := runConsole(ctx, r, orch, host, node, version, digest, adminTLS); err != nil {
		return "", err
	}
	return registry.Image(consoleRepository, digest), nil
}

func runConsoleOCI(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, node clusterdir.Node, version, image string) error {
	addresses := consoleAddresses(node)
	tell, end := telling(r, func(orchestrator.Step) string { return "Waiting for the console to be ready" })
	err := orch.RunConsole(ctx, model.ConsoleSpec{Version: version, Image: image}, addresses, tell)
	end(err)
	return err
}

func consoleAddresses(node clusterdir.Node) []netip.Addr {
	addresses := []netip.Addr{node.PrivateAddress}
	if node.PublicAddress.IsValid() {
		addresses = []netip.Addr{node.PublicAddress, node.PrivateAddress}
	}
	return addresses
}

func runConsole(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, host remote, node clusterdir.Node, version, digest string, adminTLS registry.TLS) error {
	addresses := consoleAddresses(node)
	tell, end := telling(r, func(orchestrator.Step) string { return "Waiting for the console to be ready" })
	err := orch.RunConsole(ctx, model.ConsoleSpec{Version: version, Image: registry.Image(consoleRepository, digest)}, addresses, tell)
	end(err)
	if err != nil {
		return err
	}
	if err := registry.Tag(ctx, registryAddr(node), consoleRepository, digest, registry.LiveTag, host.DialTCP, adminTLS); err != nil {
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
	state, hasState, err := d.State()
	if err != nil {
		return err
	}
	_, hasCP, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !hasCP && len(state.Nodes) > 0 {
		return fmt.Errorf("cluster %s's directory has nodes but no control plane", d.Cluster.Ref)
	}
	if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return err
	}
	if err := checkClusterVsStateDrift(d, state, hasState); err != nil {
		return err
	}
	if !hasCP {
		return fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, name)
	}

	opts := reconcileOptions{
		Shortcut:     true,
		RemoveName:   name,
		UpdateBefore: true,
		Unreachable:  cmd.Bool("unreachable"),
		LoseVolumes:  cmd.Bool("lose-volumes"),
		SayBefore:    fmt.Sprintf("Removing %s from %s", name, d.Cluster.Ref),
		ConnectStep:  "Connecting to " + d.Cluster.Ref,
		CommitMsg:    "node-remove " + name,
		BuildDesired: func(d *clusterdir.Dir, state clusterdir.State, _ bool, liveNodes []string, withoutCP bool, opts *reconcileOptions) (clusterdir.Cluster, error) {
			n, inDir := findNode(state.Nodes, name)
			onCluster := slices.Contains(liveNodes, name)
			if !inDir && !onCluster {
				return clusterdir.Cluster{}, fmt.Errorf("cluster %s has no node %s", d.Cluster.Ref, name)
			}
			if !inDir && onCluster {
				opts.StrayRemove = name
				return d.Cluster, nil
			}
			if n.ControlPlane {
				if withoutCP && len(state.Nodes) > 1 {
					return clusterdir.Cluster{}, fmt.Errorf("%s is %s's control plane, which goes last; remove the other %s first, with --unreachable", name, d.Cluster.Ref, plural(len(state.Nodes)-1, "node"))
				}
				if others := otherNodes(state.Nodes, liveNodes, name); len(others) > 0 {
					return clusterdir.Cluster{}, fmt.Errorf("%s is %s's control plane, which goes last; remove %s first", name, d.Cluster.Ref, strings.Join(others, ", "))
				}
			}
			desired := d.Cluster
			desired.Nodes = maps.Clone(d.Cluster.Nodes)
			delete(desired.Nodes, name)
			return desired, nil
		},
	}
	if _, err := reconcileCluster(ctx, env, cmd, r, d, opts); err != nil {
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

func removeNodeFromDir(d *clusterdir.Dir, name string) error {
	if _, declared := d.Cluster.Nodes[name]; declared {
		if err := d.RemoveDeclaredNode(name); err != nil {
			return err
		}
	}
	return d.RemoveNode(name)
}
