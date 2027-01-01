package cli

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/oplock"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

func clusterList(env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	r, err := root(env)
	if err != nil {
		return err
	}
	dirs, err := clusterDirs(r)
	if err != nil {
		return err
	}
	if len(dirs) == 0 {
		fmt.Fprintln(env.Stdout, "No clusters.")
		return nil
	}
	active, err := activeCluster(env)
	if err != nil {
		fmt.Fprintf(env.Stderr, "Warning: ignoring active cluster file: %v\n", err)
	}
	w := tabwriter.NewWriter(env.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "CLUSTER\tNODES\tACTIVE")
	for _, d := range dirs {
		mark := ""
		if d.Cluster.Ref == active {
			mark = "yes"
		}
		fmt.Fprintf(w, "%s\t%d\t%s\n", d.Cluster.Ref, len(d.Cluster.Nodes), mark)
	}
	return w.Flush()
}

func clusterDirs(root string) ([]*clusterdir.Dir, error) {
	paths, err := filepath.Glob(filepath.Join(root, "*", "*"))
	if err != nil {
		return nil, err
	}
	var dirs []*clusterdir.Dir
	for _, p := range paths {
		if info, err := os.Stat(p); err != nil || !info.IsDir() {
			continue
		}
		d, err := clusterdir.Open(p)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		dirs = append(dirs, d)
	}
	return dirs, nil
}

func clusterRemove(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	ref, dir, err := refDir(env, cmd, cmd.Args().First())
	if err != nil {
		return err
	}
	d, err := clusterdir.Open(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("there is no cluster directory at %s", dir)
	}
	if err != nil {
		return err
	}
	if d.Cluster.Ref != ref.String() {
		return fmt.Errorf("%s is cluster %s, not %s", dir, d.Cluster.Ref, ref)
	}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	t, closeTerminal := openTerminal(env)
	defer closeTerminal()
	if t == nil {
		return errors.New("cluster remove asks for the cluster's name on a terminal, and there is none")
	}
	connecting := r.Step("Connecting to " + ref.String())
	defer connecting.Fail()
	conns := map[string]remote{}
	var reached, gone []string
	var dialErrs []error
	dial := func(n cluster.Node) {
		item := connecting.Item(n.Name)
		c, err := dialNode(ctx, env, n)
		if err != nil {
			item.Fail("%s", strings.TrimPrefix(err.Error(), n.Name+": "))
			gone = append(gone, nodeAt(n))
			dialErrs = append(dialErrs, err)
			return
		}
		item.Done("connected")
		conns[n.Name] = c
		reached = append(reached, nodeAt(n))
	}
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return err
	}
	hasRemote, err := repo.HasRemote(ctx)
	if err != nil {
		return err
	}
	if hasRemote {
		if err := oplock.Sync(ctx, dir); err != nil {
			return err
		}
		if d, err = clusterdir.Open(dir); err != nil {
			return err
		}
		if d.Cluster.Ref != ref.String() {
			return fmt.Errorf("%s is cluster %s, not %s", dir, d.Cluster.Ref, ref)
		}
	}
	declaredBefore := maps.Clone(d.Cluster.Nodes)
	var cp cluster.Node
	var hasCP bool
	pin, hasPin, err := lookupControlPlanePin(env, d.Cluster.Ref)
	if err != nil {
		return err
	}
	if hasPin {
		cp, err = cluster.NodeFromControlPlanePin(pin)
		if err != nil {
			return err
		}
		hasCP = true
	} else if cpName, declCP, hasDecl := d.Cluster.ControlPlane(); hasDecl && declCP.Target != "" {
		connecting.Done()
		cp, err = promptAndPinControlPlane(ctx, env, t, d.Cluster, cpName, declCP)
		if err != nil {
			return err
		}
		if refreshedPin, ok, perr := lookupControlPlanePin(env, d.Cluster.Ref); perr == nil && ok {
			pin = refreshedPin
		}
		hasCP = true
		connecting = r.Step("Connecting to " + ref.String())
		defer connecting.Fail()
	}

	var nodes []cluster.Node
	var serverNodesBefore []cluster.Node
	hadServerSnap := false
	var unmanagedWorkers []string
	var pendingJoins []cluster.ServerPendingJoin
	var cpOrch orchestrator.Orchestrator
	if hasCP {
		dial(cp)
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if c, ok := conns[cp.Name]; ok {
			orch, oerr := orchestratorThrough(env, d.Cluster, c)
			if oerr != nil {
				if !cmd.Bool("unreachable") {
					return fmt.Errorf("connecting to cluster %s: %w\nPass --unreachable to remove cluster %s anyway.", ref, oerr, ref)
				}
			} else {
				cpOrch = orch
				if apiClient, cleanupAPI, aerr := sshAPIClient(ctx, env, d.Cluster, cp, c, orch); aerr != nil {
					if ctx.Err() != nil {
						return context.Cause(ctx)
					}
					if !cmd.Bool("unreachable") {
						return fmt.Errorf("reading cluster nodes from %s: %w\nPass --unreachable to remove cluster %s anyway.", ref, aerr, ref)
					}
				} else {
					snap, serr := apiClient.ClusterStateSnapshot(ctx)
					cleanupAPI()
					if serr == nil {
						pendingJoins = pendingJoinsFromSnapshot(snap.PendingJoins)
						if snap.ClusterState != nil || len(snap.NodeRecords) > 0 {
							st, _ := cluster.StateFromServer(snap.ClusterState, snap.NodeRecords, nil, model.ClusterState{}, &pin)
							nodes = st.Nodes
							serverNodesBefore = slices.Clone(st.Nodes)
							hadServerSnap = true
						}
					} else if ctx.Err() != nil {
						return context.Cause(ctx)
					} else if se, isStatus := errors.AsType[*apiclient.StatusError](serr); isStatus && se.StatusCode == 404 {
						// Server without /api/v1/cluster/state falls back to local pin.
					} else if !cmd.Bool("unreachable") {
						return fmt.Errorf("reading cluster nodes from %s: %w\nPass --unreachable to remove cluster %s anyway.", ref, serr, ref)
					}
				}
			}
		}
		if len(nodes) == 0 {
			nodes = cluster.NodesFromPin(pin, cp)
		}
		if cpOrch != nil {
			liveBefore, lerr := cpOrch.Nodes(ctx)
			if lerr != nil {
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				if !cmd.Bool("unreachable") {
					return fmt.Errorf("reading live cluster nodes from %s: %w\nPass --unreachable to remove cluster %s anyway.", ref, lerr, ref)
				}
			} else if berr := cluster.CheckTeardownBlockers(ref.String(), cp.Name, nodes, liveBefore, pendingJoins, time.Now().UTC()); berr != nil {
				return berr
			}
		} else if len(pendingJoins) > 0 {
			if berr := cluster.CheckTeardownBlockers(ref.String(), cp.Name, nodes, nil, pendingJoins, time.Now().UTC()); berr != nil {
				return berr
			}
		}
	}
	var ordered []cluster.Node
	for _, n := range nodes {
		if !n.ControlPlane {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if n.Target == "" {
				unmanagedWorkers = append(unmanagedWorkers, tui.Clean(n.Name))
				continue
			}
			if n.HostKeyError != nil || n.HostKey == nil {
				if cmd.Bool("unreachable") {
					gone = append(gone, nodeAt(n))
					continue
				}
				if n.HostKeyError != nil {
					return fmt.Errorf("node %s: %w\nPass --unreachable to remove cluster %s without uninstalling from %s.", n.Name, n.HostKeyError, ref, n.Name)
				}
				return fmt.Errorf("node %s: missing pinned SSH host key in cluster state\nPass --unreachable to remove cluster %s without uninstalling from %s.", n.Name, ref, n.Name)
			}
			ordered = append(ordered, n)
			dial(n)
		}
	}
	if hasCP {
		at := nodeAt(cp)
		for _, list := range []*[]string{&reached, &gone} {
			if i := slices.Index(*list, at); i >= 0 {
				*list = append(slices.Delete(*list, i, i+1), at)
			}
		}
		ordered = append(ordered, cp)
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if len(gone) > 0 && !cmd.Bool("unreachable") {
		return fmt.Errorf("%w\nPass --unreachable to remove cluster %s anyway, leaving k3s on what can't be reached.", errors.Join(dialErrs...), ref)
	}
	connecting.Done()

	fmt.Fprintf(t, "Removing cluster %s:\n", ref)
	if len(reached) > 0 {
		fmt.Fprintf(t, "- k3s is uninstalled from %s: every app there stops, and its volumes are deleted\n", strings.Join(reached, ", "))
	}
	if len(gone) > 0 {
		fmt.Fprintf(t, "- %s can't be reached: k3s stays there\n", strings.Join(gone, ", "))
	}
	if len(unmanagedWorkers) > 0 {
		fmt.Fprintf(t, "- %s has no SSH target recorded: uninstall k3s-agent there manually\n", strings.Join(unmanagedWorkers, ", "))
	}
	fmt.Fprintf(t, "- the cluster directory %s is deleted, with its secret store\n", dir)
	if hasRemote {
		fmt.Fprintln(t, "- its git remote keeps what was pushed")
	}
	fmt.Fprintf(t, "This can't be undone. Type the cluster's name to remove it: ")
	typed, err := readName(ctx, t, "cluster")
	if err != nil {
		return err
	}
	if typed != ref.String() {
		return fmt.Errorf("that isn't %s; nothing was removed", ref)
	}

	checking := r.Step("Checking " + ref.String())
	checkingDone := false
	defer func() {
		if !checkingDone {
			checking.Fail()
		}
	}()
	var lockOn lockHost
	if hasCP {
		if c, ok := conns[cp.Name]; ok {
			lockOn = remoteHost{c}
		} else if cmd.Bool("unreachable") && cp.Target != "" && cp.HostKey != nil {
			if c, _, derr := connect(ctx, env, cp.Target, cp.HostKey); derr == nil {
				c.Close()
				return fmt.Errorf("cluster %s control plane became reachable meanwhile; run again", ref)
			} else if ctx.Err() != nil {
				return context.Cause(ctx)
			}
		}
	}
	op, err := oplock.Begin(ctx, dir, oplock.Options{
		Locker:        lockOn,
		CheckIdentity: false,
	})
	if err != nil {
		return err
	}
	defer op.Release()
	ctx = op.Context()
	if d, err = clusterdir.Open(dir); err != nil {
		return err
	}
	if d.Cluster.Ref != ref.String() {
		return fmt.Errorf("%s is cluster %s, not %s", dir, d.Cluster.Ref, ref)
	}
	if !maps.Equal(d.Cluster.Nodes, declaredBefore) {
		return fmt.Errorf("cluster %s changed in the remote meanwhile; run again", ref)
	}
	var (
		serverLock          *apiclient.ClusterLock
		cleanupAPI          func()
		cpUninstalled       bool
		teardownCtx         = ctx
		stopServerLockWatch func()
	)
	defer func() {
		if stopServerLockWatch != nil {
			stopServerLockWatch()
		}
		if serverLock != nil {
			if cpUninstalled {
				serverLock.Close()
			} else {
				serverLock.Release()
			}
		}
		if cleanupAPI != nil {
			cleanupAPI()
		}
	}()
	if hasCP {
		pinNow, okNow, perr := lookupControlPlanePin(env, d.Cluster.Ref)
		if perr != nil {
			return perr
		}
		if !okNow || pinNow.NodeName != cp.Name || pinNow.Target != cp.Target {
			return fmt.Errorf("cluster %s control plane changed meanwhile; run again", ref)
		}
		cpNow, perr := cluster.NodeFromControlPlanePin(pinNow)
		if perr != nil {
			return perr
		}
		if !sameHostKey(cpNow.HostKey, cp.HostKey) {
			return fmt.Errorf("cluster %s control plane changed meanwhile; run again", ref)
		}
		if c, ok := conns[cp.Name]; ok {
			orchCheck, oerr := orchestratorThrough(env, d.Cluster, c)
			if oerr != nil {
				if orchestrator.IsLockLost(ctx, oerr) {
					return orchestrator.ErrLockLost
				}
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				if hadServerSnap || !cmd.Bool("unreachable") {
					return oerr
				}
			} else if apiClient, apiCleanup, aerr := sshAPIClient(ctx, env, d.Cluster, cp, c, orchCheck); aerr != nil {
				if orchestrator.IsLockLost(ctx, aerr) {
					return orchestrator.ErrLockLost
				}
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				if hadServerSnap || !cmd.Bool("unreachable") {
					return fmt.Errorf("re-checking cluster nodes on %s: %w; run again", ref, aerr)
				}
			} else {
				cleanupAPI = apiCleanup
				lockHandle, lerr := apiClient.AcquireClusterLock(ctx, "cluster.remove")
				if lerr == nil {
					serverLock = lockHandle
					teardownCtx, stopServerLockWatch = watchServerLock(ctx, serverLock.Lost())
				} else {
					if orchestrator.IsLockLost(ctx, lerr) {
						return orchestrator.ErrLockLost
					}
					if ctx.Err() != nil {
						return context.Cause(ctx)
					}
					se, isStatus := errors.AsType[*apiclient.StatusError](lerr)
					if isStatus && se.StatusCode == 409 && se.Code == "lock_held" {
						return mapNodeAPIError("", lerr)
					}
					if isStatus && se.StatusCode == 404 {
						berr := apiClient.BootstrapCluster(ctx, server.BootstrapClusterRequest{CheckLockOnly: true})
						if berr != nil {
							if orchestrator.IsLockLost(ctx, berr) {
								return orchestrator.ErrLockLost
							}
							if ctx.Err() != nil {
								return context.Cause(ctx)
							}
							bse, bIsStatus := errors.AsType[*apiclient.StatusError](berr)
							if bIsStatus && bse.StatusCode == 409 && bse.Code == "lock_held" {
								return mapNodeAPIError("", berr)
							}
							if !(bIsStatus && bse.StatusCode == 404) && (!cmd.Bool("unreachable") || hadServerSnap) {
								return fmt.Errorf("checking cluster lock on %s: %w; run again", ref, mapNodeAPIError("", berr))
							}
						}
					} else if !cmd.Bool("unreachable") || hadServerSnap {
						return fmt.Errorf("acquiring cluster lock on %s: %w; run again", ref, mapNodeAPIError("", lerr))
					}
				}
				snapNow, serr := apiClient.ClusterStateSnapshot(teardownCtx)
				if serr != nil {
					if orchestrator.IsLockLost(teardownCtx, serr) {
						return orchestrator.ErrLockLost
					}
					if teardownCtx.Err() != nil {
						return context.Cause(teardownCtx)
					}
					if serverLock != nil || hadServerSnap || !cmd.Bool("unreachable") {
						if se, isStatus := errors.AsType[*apiclient.StatusError](serr); !(isStatus && se.StatusCode == 404 && !hadServerSnap) {
							return fmt.Errorf("re-reading cluster nodes from %s: %w; run again", ref, serr)
						}
					}
				} else {
					hasServerData := snapNow.ClusterState != nil || len(snapNow.NodeRecords) > 0
					if !hasServerData {
						if hadServerSnap {
							return fmt.Errorf("cluster %s state is no longer available on the server; run again", ref)
						}
					} else {
						stNow, _ := cluster.StateFromServer(snapNow.ClusterState, snapNow.NodeRecords, nil, model.ClusterState{}, &pinNow)
						if !hadServerSnap || !sameClusterNodeSet(stNow.Nodes, serverNodesBefore) {
							return fmt.Errorf("cluster %s nodes changed on the server meanwhile; run again", ref)
						}
					}
					liveNow, lerr := orchCheck.Nodes(teardownCtx)
					if lerr != nil {
						if orchestrator.IsLockLost(teardownCtx, lerr) {
							return orchestrator.ErrLockLost
						}
						if teardownCtx.Err() != nil {
							return context.Cause(teardownCtx)
						}
						if serverLock != nil || hadServerSnap || !cmd.Bool("unreachable") {
							return fmt.Errorf("re-reading live cluster nodes from %s: %w; run again", ref, lerr)
						}
					}
					if berr := cluster.CheckTeardownBlockers(ref.String(), cp.Name, nodes, liveNow, pendingJoinsFromSnapshot(snapNow.PendingJoins), time.Now().UTC()); berr != nil {
						return berr
					}
				}
				if orchestrator.IsLockLost(teardownCtx, nil) {
					return orchestrator.ErrLockLost
				}
			}
		}
	}
	checking.Done()
	checkingDone = true

	orch, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, conns[cp.Name])
	if err != nil {
		return err
	}
	for _, n := range ordered {
		c, ok := conns[n.Name]
		if !ok {
			continue
		}
		if orchestrator.IsLockLost(teardownCtx, nil) {
			flags := ""
			if len(gone) > 0 {
				flags = "--unreachable "
			}
			return fmt.Errorf("uninstalling from %s on %s: %w; run mooctl cluster remove %s%s again", n.Name, ref, orchestrator.ErrLockLost, flags, ref)
		}
		nodeCtx := teardownCtx
		if serverLock != nil {
			if cerr := serverLock.Confirm(teardownCtx); cerr != nil {
				if orchestrator.IsLockLost(teardownCtx, cerr) {
					cerr = orchestrator.ErrLockLost
				} else if teardownCtx.Err() != nil {
					cerr = context.Cause(teardownCtx)
				}
				flags := ""
				if len(gone) > 0 {
					flags = "--unreachable "
				}
				return fmt.Errorf("uninstalling from %s on %s: %w; run mooctl cluster remove %s%s again", n.Name, ref, cerr, flags, ref)
			}
		}
		if n.ControlPlane {
			nodeCtx = ctx
		}
		uninstalling := r.Step("Uninstalling k3s from " + n.Name)
		if err := uninstall(nodeCtx, orch, c, n); err != nil {
			uninstalling.Fail()
			if orchestrator.IsLockLost(nodeCtx, err) {
				err = orchestrator.ErrLockLost
			} else if nodeCtx.Err() != nil {
				err = context.Cause(nodeCtx)
			}
			flags := ""
			if len(gone) > 0 {
				flags = "--unreachable "
			}
			return fmt.Errorf("uninstalling from %s on %s: %w; run mooctl cluster remove %s%s again", n.Name, ref, err, flags, ref)
		}
		if n.ControlPlane {
			cpUninstalled = true
		}
		uninstalling.Done()
	}
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	if err := (cliHostKeyStore{env: env}).Remove(ref.String()); err != nil {
		r.Warn("removing local host-key pin for %s failed: %v", ref, err)
	}
	fmt.Fprintf(env.Stdout, "Removed cluster %s\n", ref)
	err = forgetCluster(env, ref, dir)
	for _, g := range gone {
		r.Warn("%s couldn't be reached; if k3s still runs there, uninstall it there.", g)
	}
	return err
}

func watchServerLock(parent context.Context, serverLost <-chan struct{}) (context.Context, func()) {
	if serverLost == nil {
		return parent, func() {}
	}
	lockCtx, cancelLock := context.WithCancelCause(orchestrator.WithLock(parent, serverLost))
	if parent.Err() != nil {
		return lockCtx, func() { cancelLock(nil) }
	}
	select {
	case <-serverLost:
		if parent.Err() == nil {
			cancelLock(orchestrator.ErrLockLost)
		}
		return lockCtx, func() { cancelLock(nil) }
	default:
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-serverLost:
			if parent.Err() == nil {
				cancelLock(orchestrator.ErrLockLost)
			}
		case <-lockCtx.Done():
		}
	}()
	return lockCtx, func() {
		cancelLock(nil)
		<-done
	}
}

func sameClusterNodeSet(a, b []cluster.Node) bool {
	if len(a) != len(b) {
		return false
	}
	byName := make(map[string]cluster.Node, len(a))
	for _, n := range a {
		byName[n.Name] = n
	}
	if len(byName) != len(b) {
		return false
	}
	for _, nb := range b {
		na, ok := byName[nb.Name]
		if !ok || na.ControlPlane != nb.ControlPlane || na.Target != nb.Target || !sameHostKey(na.HostKey, nb.HostKey) {
			return false
		}
	}
	return true
}

func readName(ctx context.Context, t terminal.Terminal, of string) (string, error) {
	line, err := readTerminalLine(ctx, t)
	if err != nil {
		if ctx.Err() != nil {
			return "", context.Cause(ctx)
		}
		return "", fmt.Errorf("reading the %s's name: %w", of, err)
	}
	return strings.TrimSpace(line), nil
}

func forgetCluster(env Env, ref clusterdir.Ref, dir string) error {
	r, err := root(env)
	if err != nil || !samePath(ref.Dir(r), dir) {
		return nil
	}
	os.Remove(filepath.Dir(dir))
	cleared, err := clearActiveCluster(env, ref)
	if err != nil {
		return err
	}
	if cleared {
		fmt.Fprintln(env.Stdout, "Active cluster: none")
	}
	return nil
}

func samePath(a, b string) bool {
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	if errA != nil || errB != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	return absA == absB
}

func nodeAt(n cluster.Node) string {
	return fmt.Sprintf("%s (%s)", n.Name, n.Target)
}
