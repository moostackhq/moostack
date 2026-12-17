package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/oplock"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/terminal"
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
		nodes, err := d.Nodes()
		if err != nil {
			return fmt.Errorf("%s: %w", d.Path, err)
		}
		mark := ""
		if d.Cluster.Ref == active {
			mark = "yes"
		}
		fmt.Fprintf(w, "%s\t%d\t%s\n", d.Cluster.Ref, len(nodes), mark)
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
	dial := func(n clusterdir.Node) {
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
	cp, hasCP, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if hasCP {
		dial(cp)
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if c, ok := conns[cp.Name]; ok {
			if err := oplock.CheckAppliedCommit(ctx, dir, remoteHost{c}); err != nil {
				return err
			}
		}
	}
	nodes, err := d.Nodes()
	if err != nil {
		return err
	}
	var ordered []clusterdir.Node
	for _, n := range nodes {
		if !n.ControlPlane {
			if ctx.Err() != nil {
				return context.Cause(ctx)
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
		}
	}
	op, err := oplock.Begin(ctx, dir, oplock.Options{
		Host:          lockOn,
		CheckApplied:  true,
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
	wantCP := cp
	if !hasCP {
		wantCP = clusterdir.Node{}
	}
	if err := sameControlPlane(d, wantCP); err != nil {
		return err
	}
	nodesNow, err := d.Nodes()
	if err != nil {
		return err
	}
	if !sameClusterNodes(nodesNow, nodes) {
		return fmt.Errorf("cluster %s changed in the remote meanwhile; run again", ref)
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
		uninstalling := r.Step("Uninstalling k3s from " + n.Name)
		if err := uninstall(ctx, orch, c, n); err != nil {
			uninstalling.Fail()
			if orchestrator.IsLockLost(ctx, err) {
				err = orchestrator.ErrLockLost
			} else if ctx.Err() != nil {
				err = context.Cause(ctx)
			}
			flags := ""
			if len(gone) > 0 {
				flags = "--unreachable "
			}
			return fmt.Errorf("uninstalling from %s on %s: %w; run mooctl cluster remove %s%s again", n.Name, ref, err, flags, ref)
		}
		uninstalling.Done()
	}
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Removed cluster %s\n", ref)
	err = forgetCluster(env, ref, dir)
	for _, g := range gone {
		r.Warn("%s couldn't be reached; if k3s still runs there, uninstall it there.", g)
	}
	return err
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

func nodeAt(n clusterdir.Node) string {
	return fmt.Sprintf("%s (%s)", n.Name, n.Target)
}

func sameClusterNodes(a, b []clusterdir.Node) bool {
	if len(a) != len(b) {
		return false
	}
	sa := slices.Clone(a)
	sb := slices.Clone(b)
	byName := func(x, y clusterdir.Node) int { return cmp.Compare(x.Name, y.Name) }
	slices.SortFunc(sa, byName)
	slices.SortFunc(sb, byName)
	for i := range sa {
		if sa[i].Name != sb[i].Name ||
			sa[i].Target != sb[i].Target ||
			sa[i].ControlPlane != sb[i].ControlPlane ||
			sa[i].PrivateAddress != sb[i].PrivateAddress ||
			sa[i].Architecture != sb[i].Architecture ||
			!sameHostKey(sa[i].HostKey, sb[i].HostKey) {
			return false
		}
	}
	return true
}
