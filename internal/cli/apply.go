package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/urfave/cli/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/dnslookup"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/release"
	"github.com/moostackhq/moostack/internal/sshclient"
	"github.com/moostackhq/moostack/internal/tui"
)

var clusterCommitPaths = []string{
	"cluster.yaml",
	"cluster.yml",
	"cluster.state.yaml",
	"cluster.state.yml",
}

func isClusterFile(rel string) bool {
	return slices.Contains(clusterCommitPaths, rel)
}

func isStateFile(rel string) bool {
	return rel == "cluster.state.yaml" || rel == "cluster.state.yml"
}

func toModelACME(a clusterdir.ACME) model.ACMEConfig {
	return model.ACMEConfig{
		Email:  a.Email,
		Server: a.Server,
		CA:     a.CA,
	}
}

func toModelFeatures(f clusterdir.Features, msVersion string) model.ClusterFeatures {
	out := model.ClusterFeatures{
		MetricsServer: f.MetricsServer,
	}
	if f.MetricsServer {
		out.MetricsServerVersion = msVersion
	}
	return out
}

func modelNodesOf(nodes []clusterdir.Node) []model.Node {
	out := make([]model.Node, len(nodes))
	for i, n := range nodes {
		out[i] = modelNode(n)
	}
	return out
}

func clusterApply(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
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
	opts := reconcileOptions{
		DryRun:       cmd.Bool("dry-run"),
		UpdateBefore: !cmd.Bool("dry-run"),
		Unreachable:  cmd.Bool("unreachable"),
		LoseVolumes:  cmd.Bool("lose-volumes"),
		CommitMsg:    "cluster apply",
		ConnectStep:  "Inspecting " + d.Cluster.Ref,
	}
	res, err := reconcileCluster(ctx, env, cmd, r, d, opts)
	if err != nil {
		return err
	}
	if res.NoOp {
		for _, w := range res.Warnings {
			r.Warn("%s", w)
		}
		fmt.Fprintf(env.Stdout, "Cluster %s is up to date\n", d.Cluster.Ref)
		return nil
	}
	if opts.DryRun {
		return nil
	}
	fmt.Fprintf(env.Stdout, "Applied cluster %s\n", d.Cluster.Ref)
	for _, msg := range res.PostWarnings {
		r.Warn("%s", msg)
	}
	return nil
}

type reconcileOptions struct {
	DryRun       bool
	Unreachable  bool
	LoseVolumes  bool
	Shortcut     bool
	ExplicitName bool
	RemoveName   string
	StrayRemove  string
	CommitMsg    string
	ConnectStep  string
	SayBefore    string
	UpdateBefore bool
	BuildDesired func(d *clusterdir.Dir, state clusterdir.State, hasState bool, liveNodes []string, withoutCP bool, opts *reconcileOptions) (clusterdir.Cluster, error)
}

type reconcileResult struct {
	NoOp         bool
	Plan         clusterPlan
	Warnings     []string
	PostWarnings []string
}

func checkApplyGitTree(ctx context.Context, dir, ref string, allowClusterFiles bool) (clusterFilesDirty bool, err error) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return false, err
	}
	dirty, err := repo.DirtyFiles(ctx)
	if err != nil {
		return false, err
	}
	if len(dirty) == 0 {
		return false, nil
	}
	var unrelated []string
	var clusterDirty []string
	for _, f := range dirty {
		if isClusterFile(f) {
			clusterDirty = append(clusterDirty, f)
		} else {
			unrelated = append(unrelated, f)
		}
	}
	if len(unrelated) > 0 {
		return false, fmt.Errorf("the cluster directory %s has unrelated uncommitted changes (%s); commit or remove them first", dir, strings.Join(unrelated, ", "))
	}
	if !allowClusterFiles && len(clusterDirty) > 0 {
		return false, fmt.Errorf("the cluster directory %s has uncommitted edits (%s); run mooctl -c %s cluster apply first", dir, strings.Join(clusterDirty, ", "), ref)
	}
	return len(clusterDirty) > 0, nil
}

func readHeadCluster(ctx context.Context, repo gitrepo.Repo) (clusterdir.Cluster, bool) {
	for _, name := range []string{"cluster.yaml", "cluster.yml"} {
		data, ok, err := repo.ShowFile(ctx, "HEAD", name)
		if err != nil || !ok {
			continue
		}
		c, err := clusterdir.ParseCluster(data)
		if err != nil {
			continue
		}
		return c, true
	}
	return clusterdir.Cluster{}, false
}

func expectedClusterRef(ctx context.Context, env Env, dir string, repo gitrepo.Repo) string {
	if r, err := root(env); err == nil {
		absRoot, errR := filepath.Abs(r)
		absDir, errD := filepath.Abs(dir)
		if errR == nil && errD == nil {
			if rel, err := filepath.Rel(absRoot, absDir); err == nil {
				parts := strings.Split(filepath.ToSlash(rel), "/")
				if len(parts) == 2 && parts[0] != ".." && parts[0] != "." && parts[1] != ".." && parts[1] != "." {
					if ref, err := clusterdir.ParseRef(parts[0] + "/" + parts[1]); err == nil {
						return ref.String()
					}
				}
			}
		}
	}
	if head, ok := readHeadCluster(ctx, repo); ok {
		return head.Ref
	}
	return ""
}

func checkClusterVsStateDrift(d *clusterdir.Dir, state clusterdir.State, hasState bool) error {
	ref := d.Cluster.Ref
	if !hasState {
		if len(d.Cluster.Nodes) > 0 {
			return fmt.Errorf("cluster.yaml declares unprovisioned nodes; run mooctl -c %s cluster apply first", ref)
		}
		return nil
	}
	if d.Cluster.Engine != state.Engine {
		return fmt.Errorf("cluster.yaml has unapplied engine drift (%s %s vs %s %s); run mooctl -c %s cluster apply first",
			d.Cluster.Engine.Type, d.Cluster.Engine.Version, state.Engine.Type, state.Engine.Version, ref)
	}
	if err := checkComponentStateDrift(d, state, hasState); err != nil {
		return err
	}
	stateByName := make(map[string]clusterdir.Node, len(state.Nodes))
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
	}
	for _, name := range sortedMapKeys(d.Cluster.Nodes) {
		decl := d.Cluster.Nodes[name]
		stNode, ok := stateByName[name]
		if !ok {
			return fmt.Errorf("cluster.yaml has unapplied node %s; run mooctl -c %s cluster apply first", name, ref)
		}
		if decl.Target != stNode.Target {
			return fmt.Errorf("cluster.yaml has unapplied target change on %s; run mooctl -c %s cluster apply first", name, ref)
		}
		if decl.ControlPlane != stNode.ControlPlane {
			return fmt.Errorf("cluster.yaml has unapplied control_plane change on %s; run mooctl -c %s cluster apply first", name, ref)
		}
		if decl.PrivateAddress.IsValid() && decl.PrivateAddress != stNode.PrivateAddress {
			return fmt.Errorf("cluster.yaml has unapplied private_address change on %s; run mooctl -c %s cluster apply first", name, ref)
		}
	}
	for _, stNode := range state.Nodes {
		if _, ok := d.Cluster.Nodes[stNode.Name]; !ok {
			return fmt.Errorf("cluster.yaml removed %s without applying; run mooctl -c %s cluster apply first", stNode.Name, ref)
		}
	}
	return nil
}

func checkLiveMetricsServerDrift(d *clusterdir.Dir, state clusterdir.State, live model.ClusterState) error {
	ref := d.Cluster.Ref
	if live.Features.MetricsServer != d.Cluster.Features.MetricsServer {
		return fmt.Errorf("cluster.yaml has unapplied feature drift; run mooctl -c %s cluster apply first", ref)
	}
	if d.Cluster.Features.MetricsServer && state.Components.MetricsServer != "" {
		if live.Features.MetricsServerVersion != state.Components.MetricsServer {
			return fmt.Errorf("cluster.yaml has unapplied feature drift; run mooctl -c %s cluster apply first", ref)
		}
	}
	return nil
}

func checkLiveConsoleDrift(d *clusterdir.Dir, state clusterdir.State, live model.ClusterState) error {
	if consoleLiveDrifted(d.Cluster, state, live) {
		return fmt.Errorf("cluster.yaml has unapplied console drift; run mooctl -c %s cluster apply first", d.Cluster.Ref)
	}
	return nil
}

func checkLiveNonDomainDrift(d *clusterdir.Dir, state clusterdir.State, live model.ClusterState, specs []model.StorageProviderSpec) error {
	ref := d.Cluster.Ref
	if err := checkLiveMetricsServerDrift(d, state, live); err != nil {
		return err
	}
	if err := checkLiveConsoleDrift(d, state, live); err != nil {
		return err
	}
	if hasPublicAddress(state.Nodes) && live.ACME != toModelACME(d.Cluster.ACME) {
		return fmt.Errorf("cluster.yaml has unapplied ACME drift; run mooctl -c %s cluster apply first", ref)
	}
	if err := checkLiveStorageDrift(d, state, live, specs, false); err != nil {
		return err
	}
	return nil
}

func checkLiveNonStorageDrift(d *clusterdir.Dir, state clusterdir.State, live model.ClusterState) error {
	ref := d.Cluster.Ref
	if err := checkLiveMetricsServerDrift(d, state, live); err != nil {
		return err
	}
	if err := checkLiveConsoleDrift(d, state, live); err != nil {
		return err
	}
	if hasPublicAddress(state.Nodes) && live.ACME != toModelACME(d.Cluster.ACME) {
		return fmt.Errorf("cluster.yaml has unapplied ACME drift; run mooctl -c %s cluster apply first", ref)
	}
	if live.Domain != d.Cluster.Domain {
		return fmt.Errorf("cluster.yaml has unapplied domain drift; run mooctl -c %s cluster apply first", ref)
	}
	return nil
}

func checkLiveShortcutDrift(d *clusterdir.Dir, state clusterdir.State, live model.ClusterState, specs []model.StorageProviderSpec, allowStorageNotReady bool) error {
	if err := checkLiveNonStorageDrift(d, state, live); err != nil {
		return err
	}
	if err := checkLiveStorageDrift(d, state, live, specs, allowStorageNotReady); err != nil {
		return err
	}
	return nil
}

func lookupDomainHost(ctx context.Context, env Env, r *tui.Report, domain string, nodes []clusterdir.Node) ([]netip.Addr, string, error) {
	host := clusterdir.ConsoleHost(domain)
	looking := r.Step("Looking up " + host)
	resolved, err := lookup(ctx, env, host, !hasPublicAddress(nodes))
	var dnsErr *net.DNSError
	var disagree *dnslookup.DisagreementError
	switch {
	case ctx.Err() != nil:
		err = context.Cause(ctx)
	case errors.As(err, &disagree):
		err = disagree
	case errors.Is(err, dnslookup.ErrNotFound), errors.As(err, &dnsErr) && dnsErr.IsNotFound, err == nil && len(resolved) == 0:
		err = recordToCreate(domain, nodes)
	case errors.As(err, &dnsErr):
		err = fmt.Errorf("looking up %s: %s", host, dnsErr.Err)
	case err != nil:
		err = fmt.Errorf("looking up %s: %w", host, err)
	}
	if err != nil {
		looking.Fail()
		return nil, "", err
	}
	looking.Done()
	warn := ""
	if !matchesAnyNode(resolved, nodes) {
		warn = "resolved IPs do not match any node's public or private address"
	}
	return resolved, warn, nil
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := slices.Collect(maps.Keys(m))
	slices.SortFunc(keys, clusterdir.CompareNames)
	return keys
}

func reconcileCluster(ctx context.Context, env Env, cmd *cli.Command, r *tui.Report, d *clusterdir.Dir, opts reconcileOptions) (reconcileResult, error) {
	if opts.SayBefore != "" {
		r.Say("%s", opts.SayBefore)
	}

	stateDirty, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, !opts.Shortcut)
	if err != nil {
		return reconcileResult{}, err
	}

	repo, err := gitrepo.Open(ctx, d.Path)
	if err != nil {
		return reconcileResult{}, err
	}

	connecting := r.Step(opts.ConnectStep)
	connectingEnded := false
	failConnecting := func() {
		if !connectingEnded {
			connecting.Fail()
			connectingEnded = true
		}
	}
	doneConnecting := func() {
		if !connectingEnded {
			connecting.Done()
			connectingEnded = true
		}
	}
	defer failConnecting()

	if opts.UpdateBefore {
		if err := updateFromRemote(ctx, d.Path); err != nil {
			return reconcileResult{}, err
		}
		if d, err = clusterdir.Open(d.Path); err != nil {
			return reconcileResult{}, err
		}
		if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, !opts.Shortcut); err != nil {
			return reconcileResult{}, err
		}
	}

	expectedRef := expectedClusterRef(ctx, env, d.Path, repo)
	if expectedRef != "" && d.Cluster.Ref != expectedRef {
		return reconcileResult{}, fmt.Errorf("cluster.yaml ref %q cannot be changed away from the cluster directory's ref %q", d.Cluster.Ref, expectedRef)
	}

	state, hasState, err := d.State()
	if err != nil {
		return reconcileResult{}, err
	}
	if opts.Shortcut {
		if err := checkClusterVsStateDrift(d, state, hasState); err != nil {
			return reconcileResult{}, err
		}
	}

	plan, cpState, hasCPState, withoutCP, desired, err := planClusterReconcile(ctx, env, cmd, r, d, repo, state, hasState, stateDirty, &opts, doneConnecting)
	if err != nil {
		return reconcileResult{}, err
	}
	doneConnecting()

	res := reconcileResult{
		Plan:     plan,
		Warnings: plan.Warnings,
	}

	if plan.isEmpty() && !plan.StateDirty {
		res.NoOp = true
		return res, nil
	}

	if opts.DryRun {
		fmt.Fprint(env.Stderr, cleanPlan(formatClusterPlan(plan)))
		return res, nil
	}

	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(plan)); err != nil {
		return reconcileResult{}, err
	}

	postWarnings, err := executeClusterReconcile(ctx, env, r, d, opts, plan, desired, cpState, hasCPState, withoutCP)
	if err != nil {
		return reconcileResult{}, err
	}
	res.PostWarnings = postWarnings
	return res, nil
}

func planClusterReconcile(
	ctx context.Context,
	env Env,
	cmd *cli.Command,
	r *tui.Report,
	d *clusterdir.Dir,
	repo gitrepo.Repo,
	state clusterdir.State,
	hasState bool,
	stateDirty bool,
	opts *reconcileOptions,
	doneConnecting func(),
) (clusterPlan, clusterdir.Node, bool, bool, clusterdir.Cluster, error) {
	ref := d.Cluster.Ref
	stateByName := make(map[string]clusterdir.Node, len(state.Nodes))
	var stateCP clusterdir.Node
	hasStateCP := false
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
		if n.ControlPlane {
			stateCP = n
			hasStateCP = true
		}
	}
	if hasState && !hasStateCP && len(state.Nodes) > 0 {
		return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf("cluster %s's directory has nodes but no control plane", ref)
	}

	versions, err := loadAndResolveClusterVersions(env, d.Cluster, state, hasState)
	if err != nil {
		return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
	}

	var cpClient remote
	var liveNodes []model.NodeState
	var liveNodeNames []string
	var liveState model.ClusterState
	hasLiveState := false
	withoutCP := false
	var cpTargetUpdate *plannedTargetUpdate

	if hasStateCP {
		cpTarget := stateCP.Target
		if !opts.Shortcut {
			if declCP, ok := d.Cluster.Nodes[stateCP.Name]; ok && declCP.Target != stateCP.Target {
				cpTarget = declCP.Target
				cpTargetUpdate = &plannedTargetUpdate{
					Name:         stateCP.Name,
					ControlPlane: true,
					OldTarget:    stateCP.Target,
					NewTarget:    declCP.Target,
					HostKey:      stateCP.HostKey,
				}
			}
		}
		var err error
		cpClient, _, err = connect(ctx, env, cpTarget, stateCP.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, context.Cause(ctx)
			}
			var mismatch *sshclient.HostKeyMismatchError
			if cpTargetUpdate != nil && errors.As(err, &mismatch) {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"node %s: target %s SSH host key does not match pinned host_key in %s: %w",
					stateCP.Name, cpTarget, clusterdir.StateFileName, err,
				)
			}
			if opts.Unreachable && canProceedWithoutCP(ctx, repo, d.Cluster, state, *opts) {
				withoutCP = true
				cpTargetUpdate = nil
			} else {
				if opts.Shortcut && opts.StrayRemove == "" && opts.BuildDesired != nil {
					if opts.RemoveName != "" {
						return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
							"%s: %s: %w\nPass --unreachable to remove nodes from %s without the control plane.",
							ref, stateCP.Name, err, ref,
						)
					}
					return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
						"%s: %s: %w\nIf %s is gone from %s, remove it with mooctl -c %s cluster node-remove --unreachable %s.",
						ref, stateCP.Name, err, stateCP.Name, ref, ref, stateCP.Name,
					)
				}
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf("%s: %s: %w", ref, stateCP.Name, err)
			}
		} else {
			defer cpClient.Close()
		}
	}

	var orch orchestrator.Orchestrator
	if cpClient != nil {
		var err error
		orch, err = orchestratorWithVersions(env, d.Cluster, versions, stateCP.PrivateAddress, cpClient)
		if err != nil {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
		}
		liveNodes, err = orch.Nodes(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, context.Cause(ctx)
			}
			removingLastCP := len(state.Nodes) == 1 && (len(d.Cluster.Nodes) == 0 || (opts.Shortcut && opts.RemoveName == stateCP.Name))
			if !removingLastCP {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf("listing the cluster's nodes: %w", err)
			}
		} else {
			for _, ln := range liveNodes {
				liveNodeNames = append(liveNodeNames, ln.Name)
			}
			liveState, err = orch.ClusterState(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, context.Cause(ctx)
				}
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf("reading cluster state: %w", err)
			}
			hasLiveState = true
		}
	} else if !withoutCP {
		var err error
		orch, err = orchestratorWithVersions(env, d.Cluster, versions, netip.Addr{}, nil)
		if err != nil {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
		}
	}

	if opts.Shortcut && hasLiveState {
		if err := checkLiveShortcutDrift(d, state, liveState, storageProviderSpecsForEnv(env, orch), opts.Unreachable); err != nil {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
		}
	}

	desired := d.Cluster
	if opts.BuildDesired != nil {
		var err error
		desired, err = opts.BuildDesired(d, state, hasState, liveNodeNames, withoutCP, opts)
		if err != nil {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
		}
	}

	if opts.Shortcut {
		var err error
		versions, err = loadAndResolveClusterVersions(env, desired, state, hasState)
		if err != nil {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
		}
	}

	var desiredCPName string
	hasDesiredCP := false
	for name, decl := range desired.Nodes {
		if decl.ControlPlane {
			desiredCPName = name
			hasDesiredCP = true
			break
		}
	}

	if hasStateCP {
		if hasDesiredCP && desiredCPName != stateCP.Name {
			if _, inState := stateByName[desiredCPName]; inState {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"cannot swap control_plane: true from %s to %s in place",
					stateCP.Name, desiredCPName,
				)
			}
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
				"cannot replace control plane %s with %s while cluster is provisioned; remove existing nodes first",
				stateCP.Name, desiredCPName,
			)
		}
		if !hasDesiredCP && len(desired.Nodes) > 0 {
			others := sortedMapKeys(desired.Nodes)
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
				"%s is %s's control plane, which goes last; remove %s first",
				stateCP.Name, ref, strings.Join(others, ", "),
			)
		}
	}

	for _, name := range sortedMapKeys(desired.Nodes) {
		decl := desired.Nodes[name]
		stNode, ok := stateByName[name]
		if !ok {
			continue
		}
		if decl.ControlPlane != stNode.ControlPlane {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
				"cannot change control_plane on provisioned node %s", name,
			)
		}
		if decl.PrivateAddress.IsValid() && decl.PrivateAddress != stNode.PrivateAddress {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
				"cannot change private_address on provisioned node %s from %s to %s",
				name, stNode.PrivateAddress, decl.PrivateAddress,
			)
		}
	}

	if orch != nil && desired.Features.MetricsServer {
		if !orch.Capabilities().MetricsServer {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, errors.New("metrics-server isn't supported by this cluster engine")
		}
	}
	capOrch := orch
	if capOrch == nil {
		capOrch = orchestratorForCheck(env)
	}
	if err := checkStorageCapabilities(capOrch, desired.Storage); err != nil {
		return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
	}
	if err := checkResolvedStorageVersions(desired.Storage, versions.Storage, storageProviderSpecsForEnv(env, capOrch)); err != nil {
		return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
	}

	plan := clusterPlan{
		Ref:                    ref,
		Engine:                 desired.Engine,
		Versions:               versions,
		CPName:                 desiredCPName,
		StateDirty:             stateDirty,
		HasPlannedState:        hasState,
		PlannedStateEngine:     state.Engine,
		PlannedStateComponents: state.Components,
		PlannedStateStorage:    maps.Clone(state.Storage),
	}

	liveSet := make(map[string]bool, len(liveNodeNames))
	for _, n := range liveNodeNames {
		liveSet[n] = true
	}

	if hasLiveState {
		for _, name := range sortedMapKeys(desired.Nodes) {
			_, inState := stateByName[name]
			if inState && !liveSet[name] {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"node %s is in cluster.yaml and %s but is missing from the live cluster; remove it from cluster.yaml and apply before re-adding it",
					name, clusterdir.StateFileName,
				)
			}
			if !inState && liveSet[name] {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"cluster %s has a Kubernetes node %s that isn't in the cluster directory; remove it with mooctl -c %s cluster node-remove %s, or choose another name",
					ref, name, ref, name,
				)
			}
		}
	}

	var strayNodes []string
	for _, name := range liveNodeNames {
		_, inDesired := desired.Nodes[name]
		_, inState := stateByName[name]
		if !inDesired && !inState {
			strayNodes = append(strayNodes, name)
		}
	}
	slices.SortFunc(strayNodes, clusterdir.CompareNames)

	removingCP := hasStateCP && !hasDesiredCP
	if removingCP {
		if len(strayNodes) > 0 {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
				"%s is %s's control plane, which goes last; remove %s first",
				stateCP.Name, ref, strings.Join(strayNodes, ", "),
			)
		}
		if withoutCP && len(state.Nodes) > 1 && opts.Shortcut {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
				"%s is %s's control plane, which goes last; remove the other %s first, with --unreachable",
				stateCP.Name, ref, plural(len(state.Nodes)-1, "node"),
			)
		}
	}

	if cpTargetUpdate != nil {
		for _, other := range state.Nodes {
			if other.Name != stateCP.Name && other.Target == cpTargetUpdate.NewTarget {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"node %s: target %s is currently used by provisioned node %s; apply the removal or target change in two steps",
					stateCP.Name, cpTargetUpdate.NewTarget, other.Name,
				)
			}
		}
		plan.TargetUpdates = append(plan.TargetUpdates, *cpTargetUpdate)
	}
	for _, name := range sortedMapKeys(desired.Nodes) {
		decl := desired.Nodes[name]
		stNode, ok := stateByName[name]
		if !ok || stNode.ControlPlane || decl.Target == stNode.Target {
			continue
		}
		for _, other := range state.Nodes {
			if other.Name != name && other.Target == decl.Target {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"node %s: target %s is currently used by provisioned node %s; apply the removal or target change in two steps",
					name, decl.Target, other.Name,
				)
			}
		}
		conn, _, err := connect(ctx, env, decl.Target, stNode.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, context.Cause(ctx)
			}
			var mismatch *sshclient.HostKeyMismatchError
			if errors.As(err, &mismatch) {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"node %s: target %s SSH host key does not match pinned host_key in %s: %w",
					name, decl.Target, clusterdir.StateFileName, err,
				)
			}
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf("node %s: %w", name, err)
		}
		conn.Close()
		plan.TargetUpdates = append(plan.TargetUpdates, plannedTargetUpdate{
			Name:         name,
			ControlPlane: false,
			OldTarget:    stNode.Target,
			NewTarget:    decl.Target,
			HostKey:      stNode.HostKey,
		})
	}

	var newNodeNames []string
	for name := range desired.Nodes {
		if _, inState := stateByName[name]; !inState {
			newNodeNames = append(newNodeNames, name)
		}
	}
	slices.SortFunc(newNodeNames, func(a, b string) int {
		if desired.Nodes[a].ControlPlane != desired.Nodes[b].ControlPlane {
			if desired.Nodes[a].ControlPlane {
				return -1
			}
			return 1
		}
		return clusterdir.CompareNames(a, b)
	})

	for _, name := range newNodeNames {
		decl := desired.Nodes[name]
		for _, other := range state.Nodes {
			if other.Target == decl.Target {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"node %s: target %s is currently used by provisioned node %s; remove %s first before reusing its target",
					name, decl.Target, other.Name, other.Name,
				)
			}
		}
		host, key, err := connect(ctx, env, decl.Target, nil)
		if err != nil {
			if ctx.Err() != nil {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, context.Cause(ctx)
			}
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
		}
		preflightOrch := orch
		if preflightOrch == nil {
			preflightOrch, err = orchestratorWithVersions(env, desired, versions, netip.Addr{}, nil)
			if err != nil {
				host.Close()
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
			}
		}
		found, err := preflightOrch.Preflight(ctx, orchestratorHost{host}, orchestrator.NodeRequest{
			Name:           name,
			ControlPlane:   decl.ControlPlane,
			PrivateAddress: decl.PrivateAddress,
		})
		host.Close()
		if err != nil {
			if ctx.Err() != nil {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, context.Cause(ctx)
			}
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf("%s: %w", decl.Target, err)
		}
		n := clusterdir.Node{
			Name:           name,
			Target:         decl.Target,
			ControlPlane:   decl.ControlPlane,
			HostKey:        key,
			PrivateAddress: found.PrivateAddress,
			Interface:      found.Interface,
			PublicAddress:  found.PublicAddress,
			Architecture:   found.Architecture,
			MemoryMiB:      found.MemoryMiB,
		}
		pa := plannedNodeAdd{
			Node:        n,
			Declared:    decl,
			Preflight:   found,
			Fingerprint: ssh.FingerprintSHA256(key),
		}
		if decl.ControlPlane {
			plan.AddCP = &pa
		} else {
			plan.AddWorkers = append(plan.AddWorkers, pa)
		}
	}

	var removeWorkerNames []string
	for _, stNode := range state.Nodes {
		if _, keep := desired.Nodes[stNode.Name]; keep {
			continue
		}
		if !stNode.ControlPlane {
			removeWorkerNames = append(removeWorkerNames, stNode.Name)
		}
	}
	slices.SortFunc(removeWorkerNames, clusterdir.CompareNames)

	for _, name := range removeWorkerNames {
		stNode := stateByName[name]
		hostReachable := false
		if h, err := dialNode(ctx, env, stNode); err != nil {
			if ctx.Err() != nil {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
			}
			if !opts.Unreachable {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
					"%w\nPass --unreachable to remove %s from %s anyway, leaving %s on it.",
					err, name, ref, desired.Engine.Type,
				)
			}
		} else {
			hostReachable = true
			h.Close()
		}
		plan.RemoveWorkers = append(plan.RemoveWorkers, plannedNodeRemove{
			Name:          name,
			ControlPlane:  false,
			Node:          stNode,
			InDir:         true,
			OnCluster:     liveSet[name],
			WithoutCP:     withoutCP,
			HostReachable: hostReachable,
			LoseVolumes:   opts.LoseVolumes,
		})
	}

	if opts.StrayRemove != "" {
		if !liveSet[opts.StrayRemove] {
			return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf("cluster %s has no node %s", ref, opts.StrayRemove)
		}
		plan.RemoveWorkers = append(plan.RemoveWorkers, plannedNodeRemove{
			Name:        opts.StrayRemove,
			InDir:       false,
			OnCluster:   true,
			LoseVolumes: opts.LoseVolumes,
		})
	}

	if removingCP {
		hostReachable := !withoutCP
		if withoutCP {
			if h, err := dialNode(ctx, env, stateCP); err != nil {
				if ctx.Err() != nil {
					return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
				}
			} else {
				hostReachable = true
				h.Close()
			}
		}
		plan.RemoveCP = &plannedNodeRemove{
			Name:          stateCP.Name,
			ControlPlane:  true,
			Node:          stateCP,
			InDir:         true,
			OnCluster:     liveSet[stateCP.Name],
			LastNode:      true,
			WithoutCP:     withoutCP,
			HostReachable: hostReachable,
			LoseVolumes:   opts.LoseVolumes,
		}
		plan.Warnings = append(plan.Warnings, fmt.Sprintf(
			"%s is %s's last node; removing it deletes %s and everything running on the cluster.",
			stateCP.Name, ref, desired.Engine.Type,
		))
	}

	for _, stray := range strayNodes {
		if stray == opts.StrayRemove {
			continue
		}
		plan.Warnings = append(plan.Warnings, fmt.Sprintf(
			"stray node %s is on %s but not in cluster.yaml or %s; remove it with mooctl -c %s cluster node-remove %s",
			stray, ref, clusterdir.StateFileName, ref, stray,
		))
	}

	var projectedNodes []clusterdir.Node
	for _, stNode := range state.Nodes {
		if _, keep := desired.Nodes[stNode.Name]; keep {
			projectedNodes = append(projectedNodes, stNode)
		}
	}
	if plan.AddCP != nil {
		projectedNodes = append(projectedNodes, plan.AddCP.Node)
	}
	for _, w := range plan.AddWorkers {
		projectedNodes = append(projectedNodes, w.Node)
	}

	if hasDesiredCP && !withoutCP {
		if plan.AddCP == nil && hasLiveState && !opts.Shortcut {
			wantConsole := versions.Console
			liveConsole := liveState.Console
			stateConsole := state.Components.Console
			if desired.Components.Console == "" && stateConsole != "" && strings.HasPrefix(liveConsole.Image, defaultConsoleImageRepo+":") {
				wantConsole = resolvedConsole{
					Track:   consoleTrackOCI,
					Version: stateConsole,
					Image:   consoleImageRef(stateConsole),
				}
			}
			if desired.Components.Console != "" {
				liveDiff := liveConsole.Image != wantConsole.Image || !sameLiveComponentVersion(liveConsole.Version, wantConsole.Version)
				stateDiff := stateConsole != wantConsole.Version
				if liveDiff || stateDiff {
					plan.Console = &plannedConsoleChange{
						From: liveConsole,
						To:   wantConsole,
					}
				}
			} else if stateConsole != "" && wantConsole.Image != "" {
				if liveConsole.Image != wantConsole.Image || !sameLiveComponentVersion(liveConsole.Version, wantConsole.Version) {
					plan.Console = &plannedConsoleChange{
						From: liveConsole,
						To:   wantConsole,
					}
				}
			} else if stateConsole != "" && wantConsole.Track == consoleTrackTarball {
				if liveConsole.Image == "" || !sameLiveComponentVersion(liveConsole.Version, stateConsole) {
					if env.buildInfo().Channel == buildinfo.ChannelEdge || env.ReleaseSet || env.Release != "" {
						relURL, err := consoleReleaseURL(env)
						if err != nil {
							return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
						}
						wantConsole.ReleaseURL = relURL
						plan.Console = &plannedConsoleChange{
							From: liveConsole,
							To:   wantConsole,
						}
					} else {
						return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, fmt.Errorf(
							"component console on %s is missing or drifted (%s); set MOOCTL_RELEASE_URL or set components.console in cluster.yaml and run mooctl -c %s cluster apply",
							d.Cluster.Ref, stateConsole, d.Cluster.Ref,
						)
					}
				}
			}
		}

		hadPublic := hasPublicAddress(state.Nodes)
		willHavePublic := hasPublicAddress(projectedNodes)
		wantACME := toModelACME(desired.ACME)
		if (plan.AddCP == nil && hasLiveState) || (plan.AddCP != nil && !plan.AddCP.Node.PublicAddress.IsValid() && willHavePublic) {
			if willHavePublic && (plan.AddCP != nil || !hadPublic || liveState.ACME != wantACME) {
				fromACME := model.ACMEConfig{}
				if plan.AddCP == nil {
					fromACME = liveState.ACME
				}
				plan.ACME = &plannedACMEChange{
					From: fromACME,
					To:   wantACME,
				}
			} else if !willHavePublic {
				if headCluster, ok := readHeadCluster(ctx, repo); ok && headCluster.ACME != desired.ACME {
					plan.ACME = &plannedACMEChange{
						From:        toModelACME(headCluster.ACME),
						To:          wantACME,
						PrivateOnly: true,
					}
				}
			}
		}

		if !opts.Shortcut {
			doneConnecting()
			storageSpecs := storageProviderSpecsForEnv(env, orch)
			desiredCfg, _, secretPath, secretsBefore, hadSecretFile, err := resolveClusterStorageSecrets(env, cmd, d, desired.Storage, versions.Storage, storageSpecs)
			if err != nil {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
			}
			plan.SecretPath = secretPath
			plan.SecretsBefore = secretsBefore
			plan.HadSecretFile = hadSecretFile
			fromDefault := "local"
			if plan.AddCP == nil {
				if headCluster, ok := readHeadCluster(ctx, repo); ok {
					fromDefault = headCluster.Storage.EffectiveDefault()
				}
			}
			sp, err := buildStoragePlan(desired.Storage, desiredCfg, storageSpecs, fromDefault, liveState, plan.AddCP == nil && hasLiveState, nil)
			if err != nil {
				return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
			}
			if sp != nil {
				plan.Storage = sp
			}
		}

		if !opts.Shortcut || plan.AddCP != nil {
			wantFeatures := toModelFeatures(desired.Features, versions.MetricsServer)
			liveFeatures := model.ClusterFeatures{}
			if plan.AddCP == nil && hasLiveState {
				liveFeatures = liveState.Features
			}
			featuresChanged := wantFeatures.MetricsServer != liveFeatures.MetricsServer
			if !featuresChanged && wantFeatures.MetricsServer {
				if liveFeatures.MetricsServerVersion != wantFeatures.MetricsServerVersion {
					featuresChanged = true
				} else if desired.Components.MetricsServer != "" && state.Components.MetricsServer != versions.MetricsServer {
					featuresChanged = true
				}
			}
			if featuresChanged {
				plan.Features = &plannedFeaturesChange{
					From: liveFeatures,
					To:   wantFeatures,
				}
			}
		}

		if plan.AddCP == nil && hasState && hasLiveState && !opts.Shortcut {
			msNeedSync := (!desired.Features.MetricsServer && state.Components.MetricsServer != "") ||
				(desired.Features.MetricsServer && versions.MetricsServer != "" && state.Components.MetricsServer != versions.MetricsServer)
			storageNeedSync := !maps.Equal(state.Storage, versions.Storage)
			if msNeedSync || storageNeedSync {
				plan.SyncComponents = true
				plan.StateDirty = true
			}
		}

		liveDomain := ""
		if plan.AddCP == nil && hasLiveState {
			liveDomain = liveState.Domain
		}
		if !opts.Shortcut && desired.Domain != liveDomain {
			doneConnecting()
			var resolved []netip.Addr
			if desired.Domain != "" {
				var warn string
				var err error
				resolved, warn, err = lookupDomainHost(ctx, env, r, desired.Domain, projectedNodes)
				if err != nil {
					return clusterPlan{}, clusterdir.Node{}, false, false, clusterdir.Cluster{}, err
				}
				if warn != "" {
					plan.Warnings = append(plan.Warnings, warn)
				}
			}
			plan.Domain = &plannedDomainChange{
				From:     liveDomain,
				To:       desired.Domain,
				Resolved: resolved,
				Nodes:    projectedNodes,
			}
		}
	}

	return plan, stateCP, hasStateCP, withoutCP, desired, nil
}

func canProceedWithoutCP(ctx context.Context, repo gitrepo.Repo, desired clusterdir.Cluster, state clusterdir.State, opts reconcileOptions) bool {
	if opts.Shortcut && opts.StrayRemove == "" {
		return true
	}
	if len(desired.Nodes) >= len(state.Nodes) {
		return false
	}
	if head, ok := readHeadCluster(ctx, repo); ok {
		if desired.Features != head.Features || desired.Domain != head.Domain || desired.ACME != head.ACME || !desired.Storage.Equal(head.Storage) || desired.Components != head.Components {
			return false
		}
	}
	stateByName := make(map[string]clusterdir.Node, len(state.Nodes))
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
	}
	for name, decl := range desired.Nodes {
		st, ok := stateByName[name]
		if !ok || decl.Target != st.Target || decl.ControlPlane != st.ControlPlane {
			return false
		}
	}
	return true
}

func executeClusterReconcile(
	ctx context.Context,
	env Env,
	r *tui.Report,
	d *clusterdir.Dir,
	opts reconcileOptions,
	plan clusterPlan,
	desired clusterdir.Cluster,
	cpState clusterdir.Node,
	hasCPState bool,
	withoutCP bool,
) ([]string, error) {
	checking := r.Step("Checking " + d.Cluster.Ref)
	checkingEnded := false
	failChecking := func() {
		if !checkingEnded {
			checking.Fail()
			checkingEnded = true
		}
	}
	doneChecking := func() {
		if !checkingEnded {
			checking.Done()
			checkingEnded = true
		}
	}
	defer failChecking()

	var cpClient remote
	var lockOn lockHost
	checkApplied := false

	switch {
	case hasCPState && !withoutCP:
		target := cpState.Target
		for _, tu := range plan.TargetUpdates {
			if tu.ControlPlane {
				target = tu.NewTarget
				break
			}
		}
		var err error
		cpClient, _, err = connect(ctx, env, target, cpState.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, fmt.Errorf("%s: %w", cpState.Name, err)
		}
		defer cpClient.Close()
		lockOn = remoteHost{cpClient}
		checkApplied = true
	case !hasCPState && plan.AddCP != nil:
		var err error
		cpClient, _, err = connect(ctx, env, plan.AddCP.Node.Target, plan.AddCP.Node.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, fmt.Errorf("%s: %w", plan.AddCP.Node.Target, err)
		}
		defer cpClient.Close()
		lockOn = remoteHost{cpClient}
		checkApplied = false
	default:
		lockOn = nil
		checkApplied = false
	}

	op, ctx, err := begin(ctx, env, d.Path, lockOn, checkApplied)
	if err != nil {
		return nil, err
	}
	defer op.release()

	if d, err = clusterdir.Open(d.Path); err != nil {
		return nil, err
	}
	if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, !opts.Shortcut); err != nil {
		return nil, err
	}
	if err := sameControlPlane(d, cpState); err != nil {
		return nil, err
	}
	if d.Cluster.Engine != plan.Engine {
		return nil, fmt.Errorf("%s's engine changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
	stateNow, hasStateNow, err := d.State()
	if err != nil {
		return nil, err
	}
	if plan.HasPlannedState && hasStateNow {
		if stateNow.Engine != plan.PlannedStateEngine || stateNow.Components != plan.PlannedStateComponents || !maps.Equal(stateNow.Storage, plan.PlannedStateStorage) {
			return nil, fmt.Errorf("%s's component state changed in the remote meanwhile; run again", d.Cluster.Ref)
		}
	}
	if opts.Shortcut {
		if err := checkClusterVsStateDrift(d, stateNow, hasStateNow); err != nil {
			return nil, err
		}
	}
	if !opts.Shortcut && !d.Cluster.Equal(desired) {
		return nil, fmt.Errorf("%s changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
	if plan.SecretPath != "" {
		afterResolved, afterExists, err := clusterSecretStorePath(d)
		if err != nil {
			return nil, err
		}
		if afterExists != plan.HadSecretFile || afterResolved.path != plan.SecretPath {
			return nil, fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
		}
		if plan.HadSecretFile {
			secretsAfter, err := os.ReadFile(afterResolved.path)
			if err != nil {
				return nil, err
			}
			if !bytes.Equal(plan.SecretsBefore, secretsAfter) {
				return nil, fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
			}
		}
	}

	stateByName := make(map[string]clusterdir.Node, len(stateNow.Nodes))
	for _, n := range stateNow.Nodes {
		stateByName[n.Name] = n
	}
	for _, tu := range plan.TargetUpdates {
		n, ok := stateByName[tu.Name]
		if !ok || n.Target != tu.OldTarget || !sameHostKey(n.HostKey, tu.HostKey) {
			return nil, fmt.Errorf("%s on %s changed in the remote meanwhile; run again", tu.Name, d.Cluster.Ref)
		}
	}
	for _, rm := range plan.RemoveWorkers {
		if !rm.InDir {
			continue
		}
		n, ok := stateByName[rm.Name]
		if !ok || n.Target != rm.Node.Target || !sameHostKey(n.HostKey, rm.Node.HostKey) {
			return nil, fmt.Errorf("%s on %s changed in the remote meanwhile; run again", rm.Name, d.Cluster.Ref)
		}
	}
	if plan.RemoveCP != nil {
		n, ok := stateByName[plan.RemoveCP.Name]
		if !ok || n.Target != plan.RemoveCP.Node.Target || !sameHostKey(n.HostKey, plan.RemoveCP.Node.HostKey) {
			return nil, fmt.Errorf("%s on %s changed in the remote meanwhile; run again", plan.RemoveCP.Name, d.Cluster.Ref)
		}
	}

	cpAddr := cpState.PrivateAddress
	if plan.AddCP != nil {
		cpAddr = plan.AddCP.Node.PrivateAddress
	}
	var orch orchestrator.Orchestrator
	if !withoutCP {
		var orchCP remote
		if hasCPState {
			orchCP = cpClient
		}
		orchCluster := desired
		if opts.Shortcut {
			orchCluster = d.Cluster
		}
		orch, err = orchestratorWithVersions(env, orchCluster, plan.Versions, cpAddr, orchCP)
		if err != nil {
			return nil, err
		}
	}

	if plan.AddCP != nil {
		foundNow, err := orch.Preflight(ctx, orchestratorHost{cpClient}, orchestrator.NodeRequest{
			Name:           plan.AddCP.Node.Name,
			ControlPlane:   true,
			PrivateAddress: plan.AddCP.Declared.PrivateAddress,
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, fmt.Errorf("%s: %w", plan.AddCP.Node.Target, err)
		}
		if foundNow.PrivateAddress != plan.AddCP.Node.PrivateAddress || foundNow.PublicAddress != plan.AddCP.Node.PublicAddress || foundNow.Architecture != plan.AddCP.Node.Architecture {
			return nil, fmt.Errorf("%s changed meanwhile; run again", plan.AddCP.Node.Target)
		}
		plan.AddCP.Node.Interface = foundNow.Interface
		plan.AddCP.Node.MemoryMiB = foundNow.MemoryMiB
		plan.AddCP.Preflight = foundNow
	}

	if hasCPState && !withoutCP {
		known, err := clusterNodeNames(ctx, orch)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			if plan.RemoveCP == nil || len(stateNow.Nodes) != 1 {
				return nil, err
			}
		} else {
			if opts.Shortcut {
				if liveNow, lerr := orch.ClusterState(ctx); lerr != nil {
					if ctx.Err() != nil {
						return nil, context.Cause(ctx)
					}
					return nil, fmt.Errorf("reading cluster state: %w", lerr)
				} else if err := checkLiveShortcutDrift(d, stateNow, liveNow, orch.Capabilities().StorageProviders, opts.Unreachable); err != nil {
					return nil, err
				}
			}
			for _, w := range plan.AddWorkers {
				if _, exists := stateByName[w.Node.Name]; exists {
					if opts.ExplicitName {
						return nil, fmt.Errorf("cluster %s has a node %s already; choose another name with --name", d.Cluster.Ref, w.Node.Name)
					}
					return nil, fmt.Errorf("cluster %s gained node %s meanwhile; run again", d.Cluster.Ref, w.Node.Name)
				}
				if slices.Contains(known, w.Node.Name) {
					return nil, fmt.Errorf("cluster %s has a Kubernetes node %s that isn't in the cluster directory; remove it with mooctl -c %s cluster node-remove %s, or choose another name", d.Cluster.Ref, w.Node.Name, d.Cluster.Ref, w.Node.Name)
				}
				if err := notANode(d, stateNow.Nodes, w.Node.Target); err != nil {
					return nil, err
				}
			}
			for _, rm := range plan.RemoveWorkers {
				if rm.OnCluster != slices.Contains(known, rm.Name) {
					return nil, fmt.Errorf("%s on %s changed in the remote meanwhile; run again", rm.Name, d.Cluster.Ref)
				}
			}
		}
	}

	var shortcutAddConn remote
	var shortcutAddPreflight model.Node
	if opts.Shortcut && len(plan.AddWorkers) == 1 {
		w := plan.AddWorkers[0]
		conn, _, err := connect(ctx, env, w.Node.Target, w.Node.HostKey)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, fmt.Errorf("%s: %w", w.Node.Target, err)
		}
		foundNow, err := orch.Preflight(ctx, orchestratorHost{conn}, orchestrator.NodeRequest{
			Name:           w.Node.Name,
			ControlPlane:   false,
			PrivateAddress: w.Declared.PrivateAddress,
		})
		if err != nil {
			conn.Close()
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, fmt.Errorf("%s: %w", w.Node.Target, err)
		}
		if foundNow.PrivateAddress != w.Node.PrivateAddress || foundNow.PublicAddress != w.Node.PublicAddress || foundNow.Architecture != w.Node.Architecture {
			conn.Close()
			return nil, fmt.Errorf("%s changed meanwhile; run again", w.Node.Target)
		}
		shortcutAddConn = conn
		shortcutAddPreflight = foundNow
		defer func() {
			if shortcutAddConn != nil {
				shortcutAddConn.Close()
			}
		}()
	}

	var shortcutRemoveConn remote
	if opts.Shortcut && len(plan.RemoveWorkers) == 1 && plan.RemoveWorkers[0].InDir && plan.RemoveWorkers[0].HostReachable {
		rm := plan.RemoveWorkers[0]
		conn, err := dialNode(ctx, env, rm.Node)
		if err != nil {
			if ctx.Err() != nil {
				return nil, err
			}
			if !opts.Unreachable {
				return nil, fmt.Errorf("%w\nPass --unreachable to remove %s from %s anyway, leaving %s on it.", err, rm.Name, d.Cluster.Ref, desired.Engine.Type)
			}
		} else {
			shortcutRemoveConn = conn
			defer func() {
				if shortcutRemoveConn != nil {
					shortcutRemoveConn.Close()
				}
			}()
		}
	}

	var workerRegistryTLS *model.RegistryTLS
	if plan.AddCP == nil && len(plan.AddWorkers) > 0 {
		var err error
		workerRegistryTLS, err = readRegistryNodeTLS(ctx, cpClient)
		if err != nil {
			return nil, err
		}
	}

	doneChecking()

	checkpointed := false
	partialErr := func(err error) error {
		if !checkpointed {
			return err
		}
		return fmt.Errorf("%w\nCompleted node changes were saved to %s without committing; fix the error and re-run mooctl -c %s cluster apply to finish.", err, clusterdir.StateFileName, d.Cluster.Ref)
	}

	for _, tu := range plan.TargetUpdates {
		if !tu.ControlPlane {
			verifying := r.Step("Connecting to " + tu.NewTarget)
			conn, _, err := connect(ctx, env, tu.NewTarget, tu.HostKey)
			if err != nil {
				verifying.Fail()
				if ctx.Err() != nil {
					return nil, partialErr(context.Cause(ctx))
				}
				return nil, partialErr(fmt.Errorf("node %s: %w", tu.Name, err))
			}
			conn.Close()
			verifying.Done()
		}
		stNode := stateByName[tu.Name]
		stNode.Target = tu.NewTarget
		if err := d.WriteNode(stNode); err != nil {
			return nil, partialErr(err)
		}
		stateByName[tu.Name] = stNode
		checkpointed = true
	}

	var postWarnings []string
	var recordOn lockHost
	if hasCPState && !withoutCP {
		recordOn = remoteHost{cpClient}
	}

	if plan.AddCP != nil {
		node := plan.AddCP.Node
		r.Say("Adding %s to %s (%s, %s, %d MiB, %s)", node.Name, d.Cluster.Ref, roleName(true), node.Architecture, node.MemoryMiB, node.PrivateAddress)
		var consoleTar string
		var tmpDir string
		if plan.Versions.Console.Track == consoleTrackTarball {
			downloading := r.Step("Downloading the console")
			var err error
			tmpDir, err = os.MkdirTemp("", "mooctl-console-")
			if err != nil {
				downloading.Fail()
				return nil, partialErr(err)
			}
			client := &http.Client{Timeout: 10 * time.Minute}
			consoleTar, err = release.Fetch(ctx, client, plan.Versions.Console.ReleaseURL, "console-linux-"+node.Architecture+".tar", tmpDir, downloading.Progress)
			if err != nil {
				downloading.Fail()
				os.RemoveAll(tmpDir)
				return nil, partialErr(err)
			}
			downloading.Done()
		}

		cpConsoleHost := ""
		if opts.Shortcut && desired.Domain != "" {
			cpConsoleHost = clusterdir.ConsoleHost(desired.Domain)
		}
		var cpNodeTLS *model.RegistryTLS
		var consoleVersion string
		cpNodeTLS, consoleVersion, err = add(ctx, r, orch, cpClient, node, plan.AddCP.Preflight, plan.Versions, consoleTar, cpConsoleHost)
		if tmpDir != "" {
			os.RemoveAll(tmpDir)
		}
		if err != nil {
			return nil, partialErr(err)
		}
		workerRegistryTLS = cpNodeTLS
		if opts.Shortcut {
			if err := d.SetDeclaredNode(node.Name, plan.AddCP.Declared); err != nil {
				return nil, err
			}
		}
		if err := d.UpdateState(func(s *clusterdir.State) error {
			s.Engine = plan.Versions.Engine
			s.Components.Console = consoleVersion
			s.Components.Zot = plan.Versions.Zot
			s.Components.CertManager = plan.Versions.CertManager
			for i := range s.Nodes {
				if s.Nodes[i].Name == node.Name {
					s.Nodes[i] = node
					return nil
				}
			}
			s.Nodes = append(s.Nodes, node)
			return nil
		}); err != nil {
			return nil, partialErr(err)
		}
		stateByName[node.Name] = node
		checkpointed = true
		recordOn = remoteHost{cpClient}
		if len(plan.AddWorkers) > 0 || plan.ACME != nil || plan.Storage != nil || plan.Features != nil || plan.Domain != nil {
			orch, err = orchestratorWithVersions(env, desired, plan.Versions, node.PrivateAddress, cpClient)
			if err != nil {
				return nil, partialErr(err)
			}
		}
	}

	for _, w := range plan.AddWorkers {
		node := w.Node
		var workerConn remote
		var foundNow model.Node
		if shortcutAddConn != nil {
			workerConn = shortcutAddConn
			shortcutAddConn = nil
			foundNow = shortcutAddPreflight
		} else {
			dialing := r.Step("Connecting to " + node.Target)
			var err error
			workerConn, _, err = connect(ctx, env, node.Target, node.HostKey)
			if err != nil {
				dialing.Fail()
				if ctx.Err() != nil {
					return nil, partialErr(context.Cause(ctx))
				}
				return nil, partialErr(fmt.Errorf("%s: %w", node.Target, err))
			}
			foundNow, err = orch.Preflight(ctx, orchestratorHost{workerConn}, orchestrator.NodeRequest{
				Name:           node.Name,
				ControlPlane:   false,
				PrivateAddress: w.Declared.PrivateAddress,
			})
			if err != nil {
				dialing.Fail()
				workerConn.Close()
				if ctx.Err() != nil {
					return nil, partialErr(context.Cause(ctx))
				}
				return nil, partialErr(fmt.Errorf("%s: %w", node.Target, err))
			}
			if foundNow.PrivateAddress != node.PrivateAddress || foundNow.PublicAddress != node.PublicAddress || foundNow.Architecture != node.Architecture {
				dialing.Fail()
				workerConn.Close()
				return nil, partialErr(fmt.Errorf("%s changed meanwhile; run again", node.Target))
			}
			dialing.Done()
		}
		node.Interface = foundNow.Interface
		node.MemoryMiB = foundNow.MemoryMiB

		hadArch := false
		for _, existing := range stateByName {
			if existing.Architecture == node.Architecture {
				hadArch = true
				break
			}
		}
		foundNow.RegistryTLS = workerRegistryTLS.Clone()
		r.Say("Adding %s to %s (%s, %s, %d MiB, %s)", node.Name, d.Cluster.Ref, roleName(false), node.Architecture, node.MemoryMiB, node.PrivateAddress)
		_, _, err = add(ctx, r, orch, workerConn, node, foundNow, plan.Versions, "", "")
		workerConn.Close()
		if err != nil {
			return nil, partialErr(err)
		}
		if opts.Shortcut {
			if err := d.SetDeclaredNode(node.Name, w.Declared); err != nil {
				return nil, err
			}
		}
		if err := d.WriteNode(node); err != nil {
			return nil, partialErr(err)
		}
		stateByName[node.Name] = node
		checkpointed = true

		if !hadArch && len(stateByName) > 1 {
			reading, cancel := context.WithTimeout(context.WithoutCancel(ctx), appsReadTimeout)
			apps, aerr := orch.Apps(reading)
			cancel()
			if aerr == nil && len(apps) > 0 {
				postWarnings = append(postWarnings, fmt.Sprintf("%s is the cluster's first %s node; deploy its built apps again to run them there.", node.Name, node.Architecture))
			}
		}
	}

	if plan.Console != nil {
		to := plan.Console.To
		if to.Track == consoleTrackTarball {
			downloading := r.Step("Downloading the console")
			tmpDir, err := os.MkdirTemp("", "mooctl-console-")
			if err != nil {
				downloading.Fail()
				return nil, partialErr(err)
			}
			client := &http.Client{Timeout: 10 * time.Minute}
			consoleTar, err := release.Fetch(ctx, client, to.ReleaseURL, "console-linux-"+cpState.Architecture+".tar", tmpDir, downloading.Progress)
			if err != nil {
				downloading.Fail()
				os.RemoveAll(tmpDir)
				return nil, partialErr(err)
			}
			downloading.Done()
			adminTLS, err := readRegistryAdminTLS(ctx, cpClient)
			if err != nil {
				os.RemoveAll(tmpDir)
				return nil, partialErr(err)
			}
			_, err = installConsole(ctx, r, orch, cpClient, cpState, to.Version, consoleTar, adminTLS)
			os.RemoveAll(tmpDir)
			if err != nil {
				return nil, partialErr(err)
			}
		} else {
			if err := runConsoleOCI(ctx, r, orch, cpState, to.Version, to.Image); err != nil {
				return nil, partialErr(err)
			}
		}
		if err := d.UpdateState(func(s *clusterdir.State) error {
			s.Components.Console = to.Version
			return nil
		}); err != nil {
			return nil, partialErr(err)
		}
		checkpointed = true
	}

	if plan.ACME != nil && !plan.ACME.PrivateOnly {
		curNodes, err := d.Nodes()
		if err != nil {
			return nil, partialErr(err)
		}
		tell, end := telling(r, func(s orchestrator.Step) string {
			switch s {
			case orchestrator.Applying:
				return "Applying ACME settings"
			case orchestrator.WaitingForReady:
				return "Waiting for certificate issuers to be ready"
			}
			return "Updating ACME settings"
		})
		err = orch.ReconcileACME(ctx, plan.ACME.To, modelNodesOf(curNodes), tell)
		end(err)
		if err != nil {
			return nil, partialErr(err)
		}
	}

	deferStorageAfterWorkers := plan.Storage != nil && plan.Storage.NeedsReconcile && len(plan.RemoveWorkers) > 0 && opts.Unreachable
	updateStorageState := func() error {
		return d.UpdateState(func(s *clusterdir.State) error {
			if len(plan.Versions.Storage) > 0 {
				s.Storage = maps.Clone(plan.Versions.Storage)
			} else {
				s.Storage = nil
			}
			return nil
		})
	}
	if plan.Storage != nil && plan.Storage.NeedsReconcile && !deferStorageAfterWorkers {
		if err := reconcileStorageStage(ctx, r, orch, plan.Storage.Config); err != nil {
			return nil, partialErr(err)
		}
		if err := updateStorageState(); err != nil {
			return nil, partialErr(err)
		}
		checkpointed = true
	}

	if plan.Features != nil {
		tell, end := telling(r, func(s orchestrator.Step) string {
			switch s {
			case orchestrator.Applying:
				return "Applying cluster features"
			case orchestrator.WaitingForReady:
				return "Waiting for cluster features to be ready"
			case orchestrator.Removing:
				return "Removing cluster features"
			}
			return "Reconciling cluster features"
		})
		err := orch.ReconcileFeatures(ctx, plan.Features.To, tell)
		end(err)
		if err != nil {
			return nil, partialErr(err)
		}
		if err := d.UpdateState(func(s *clusterdir.State) error {
			if plan.Features.To.MetricsServer {
				s.Components.MetricsServer = plan.Versions.MetricsServer
			} else {
				s.Components.MetricsServer = ""
			}
			return nil
		}); err != nil {
			return nil, partialErr(err)
		}
		checkpointed = true
	}

	if plan.Domain != nil {
		if err := reconcileDomainStage(ctx, r, orch, cpClient, d, plan.Domain, opts.Shortcut); err != nil {
			return nil, partialErr(err)
		}
	}

	for _, rm := range plan.RemoveWorkers {
		var workerConn remote
		if rm.InDir && rm.HostReachable {
			if shortcutRemoveConn != nil {
				workerConn = shortcutRemoveConn
				shortcutRemoveConn = nil
			} else {
				dialing := r.Step("Connecting to " + rm.Node.Target)
				var err error
				workerConn, err = dialNode(ctx, env, rm.Node)
				if err != nil {
					if ctx.Err() != nil {
						dialing.Fail()
						return nil, partialErr(err)
					}
					if !opts.Unreachable {
						dialing.Fail()
						return nil, partialErr(fmt.Errorf("%w\nPass --unreachable to remove %s from %s anyway, leaving %s on it.", err, rm.Name, d.Cluster.Ref, desired.Engine.Type))
					}
					dialing.Done()
					workerConn = nil
				} else {
					dialing.Done()
				}
			}
		}

		if withoutCP {
			if workerConn != nil {
				uninstalling := r.Step("Uninstalling")
				o, oerr := orchestratorOf(env, desired, cpState.PrivateAddress, nil)
				if oerr != nil {
					uninstalling.Fail()
					workerConn.Close()
					return nil, partialErr(oerr)
				}
				err := uninstall(ctx, o, workerConn, rm.Node)
				workerConn.Close()
				if err != nil {
					uninstalling.Fail()
					if opts.Shortcut {
						return nil, fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove --unreachable %s again", rm.Name, err, d.Cluster.Ref, rm.Name)
					}
					return nil, partialErr(fmt.Errorf("uninstalling from %s: %w", rm.Name, err))
				}
				uninstalling.Done()
			} else {
				r.Warn("%s can't be reached; if %s still runs there, uninstall it there.", rm.Name, desired.Engine.Type)
			}
		} else {
			var on orchestrator.Host
			if workerConn != nil {
				on = orchestratorHost{workerConn}
			}
			var last orchestrator.Step
			tell, end := telling(r, func(s orchestrator.Step) string {
				last = s
				switch s {
				case orchestrator.Draining:
					return "Draining " + rm.Name
				case orchestrator.Uninstalling:
					return "Uninstalling"
				}
				return "Removing " + rm.Name + " from the cluster"
			})
			err := orch.RemoveNode(ctx, rm.Name, on, orchestrator.RemoveOptions{
				LoseVolumes: opts.LoseVolumes,
				Unreachable: rm.InDir && workerConn == nil,
			}, tell)
			end(err)
			if workerConn != nil {
				workerConn.Close()
			}
			var held *orchestrator.VolumesError
			switch {
			case errors.As(err, &held):
				return nil, partialErr(fmt.Errorf("%w; pass --lose-volumes to remove it anyway", err))
			case err != nil && last == orchestrator.Uninstalling && opts.Shortcut:
				if opts.LoseVolumes {
					return nil, fmt.Errorf("%w; run mooctl -c %s cluster node-remove --lose-volumes %s again", err, d.Cluster.Ref, rm.Name)
				}
				return nil, fmt.Errorf("%w; run mooctl -c %s cluster node-remove %s again", err, d.Cluster.Ref, rm.Name)
			case err != nil:
				return nil, partialErr(err)
			}
			switch {
			case rm.InDir && workerConn == nil:
				r.Warn("%s can't be reached; if %s still runs there, it registers again: run k3s-agent-uninstall.sh on it.", rm.Name, desired.Engine.Type)
			case !rm.InDir:
				r.Warn("if %s still runs on %s's host, it registers again: run k3s-agent-uninstall.sh there.", desired.Engine.Type, rm.Name)
			}
		}

		if rm.InDir {
			if opts.Shortcut {
				if err := removeNodeFromDir(d, rm.Name); err != nil {
					return nil, err
				}
			} else {
				if err := d.RemoveNode(rm.Name); err != nil {
					return nil, partialErr(err)
				}
			}
			delete(stateByName, rm.Name)
			checkpointed = true
		}
	}

	if deferStorageAfterWorkers {
		if err := reconcileStorageStage(ctx, r, orch, plan.Storage.Config); err != nil {
			return nil, partialErr(err)
		}
		if err := updateStorageState(); err != nil {
			return nil, partialErr(err)
		}
		checkpointed = true
	}

	if plan.RemoveCP != nil {
		rm := *plan.RemoveCP
		if withoutCP {
			var host remote
			if rm.HostReachable {
				dialing := r.Step("Connecting to " + rm.Node.Target)
				var err error
				host, err = dialNode(ctx, env, rm.Node)
				if err != nil {
					if ctx.Err() != nil {
						dialing.Fail()
						return nil, partialErr(err)
					}
					dialing.Done()
					host = nil
				} else {
					dialing.Done()
				}
			}
			if host != nil {
				o, oerr := orchestratorOf(env, desired, cpState.PrivateAddress, nil)
				if oerr != nil {
					host.Close()
					return nil, partialErr(oerr)
				}
				uninstalling := r.Step("Uninstalling")
				err := uninstall(ctx, o, host, rm.Node)
				host.Close()
				if err != nil {
					uninstalling.Fail()
					if opts.Shortcut {
						return nil, fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove --unreachable %s again", rm.Name, err, d.Cluster.Ref, rm.Name)
					}
					return nil, partialErr(fmt.Errorf("uninstalling from %s: %w", rm.Name, err))
				}
				uninstalling.Done()
			} else {
				r.Warn("%s can't be reached; if %s still runs there, uninstall it there.", rm.Name, desired.Engine.Type)
			}
		} else {
			uninstalling := r.Step("Uninstalling")
			if err := uninstall(ctx, orch, cpClient, rm.Node); err != nil {
				uninstalling.Fail()
				if opts.Shortcut {
					return nil, fmt.Errorf("uninstalling from %s: %w; run mooctl -c %s cluster node-remove %s again", rm.Name, err, d.Cluster.Ref, rm.Name)
				}
				return nil, partialErr(fmt.Errorf("uninstalling from %s: %w", rm.Name, err))
			}
			uninstalling.Done()
		}
		recordOn = nil
		if opts.Shortcut {
			if err := removeNodeFromDir(d, rm.Name); err != nil {
				return nil, err
			}
		} else {
			if err := d.RemoveNode(rm.Name); err != nil {
				return nil, partialErr(err)
			}
		}
		checkpointed = true
	}

	if plan.SyncComponents && plan.RemoveCP == nil {
		if err := d.UpdateState(func(s *clusterdir.State) error {
			if desired.Features.MetricsServer {
				s.Components.MetricsServer = plan.Versions.MetricsServer
			} else {
				s.Components.MetricsServer = ""
			}
			if len(plan.Versions.Storage) > 0 {
				s.Storage = maps.Clone(plan.Versions.Storage)
			} else {
				s.Storage = nil
			}
			return nil
		}); err != nil {
			return nil, partialErr(err)
		}
		checkpointed = true
	}

	if err := op.finishFiles(ctx, opts.CommitMsg, recordOn, clusterCommitPaths...); err != nil {
		return nil, err
	}
	return postWarnings, nil
}

func reconcileDomainStage(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, cpClient remote, d *clusterdir.Dir, dc *plannedDomainChange, patchCluster bool) error {
	was, domain := dc.From, dc.To
	if dc.Unchanged || domain == "" {
		if err := serveUnder(ctx, r, orch, domain, was); err != nil {
			if patchCluster {
				return fmt.Errorf("%w; run %s again", err, again(d.Cluster.Ref, domain))
			}
			return err
		}
		if patchCluster && !dc.Unchanged {
			if err := d.SetDomain(""); err != nil {
				return fmt.Errorf("%w; run %s again", err, again(d.Cluster.Ref, domain))
			}
		}
		return nil
	}

	host := clusterdir.ConsoleHost(domain)
	moved := false
	err := func() error {
		if err := inStep(r, "adding the console's route at "+host, func() error { return orch.ServeConsoleAt(ctx, host) }); err != nil {
			return err
		}
		url := consoleURLAt(host)
		waiting := r.Step("Waiting for " + url + " to answer")
		err := awaitLoginPage(ctx, ingressClient(cpClient, dc.Resolved, true), url, func(err error) { waiting.State("%s", err) })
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
		if patchCluster {
			return d.SetDomain(domain)
		}
		return nil
	}()
	if err != nil {
		undo, cancel := finishing(ctx)
		defer cancel()
		wasHost, rerun := "", again(d.Cluster.Ref, domain)
		moveConsole, moveHosts := "removing the console's route at "+host, "removing the default hosts"
		if was != "" {
			wasHost, rerun = clusterdir.ConsoleHost(was), again(d.Cluster.Ref, was)
			moveConsole, moveHosts = "moving the console's route back to "+wasHost, "moving the default hosts back under "+was
		}
		if uerr := inStep(r, moveConsole, func() error { return orch.ServeConsoleAt(undo, wasHost) }); uerr != nil {
			if patchCluster {
				err = errors.Join(err, fmt.Errorf("%w; run %s again", uerr, rerun))
			} else {
				err = errors.Join(err, uerr)
			}
		}
		if moved {
			if uerr := inStep(r, moveHosts, func() error { return orch.ServeDefaultHostsUnder(undo, was) }); uerr != nil {
				if patchCluster {
					err = errors.Join(err, fmt.Errorf("%w; run %s again", uerr, rerun))
				} else {
					err = errors.Join(err, uerr)
				}
			}
		}
		return err
	}
	return nil
}

func consoleReleaseURL(env Env) (string, error) {
	if env.ReleaseSet && env.Release == "" {
		return "", errors.New("MOOCTL_RELEASE_URL is set to nothing; unset it, or give a release URL")
	}
	if env.Release != "" {
		return env.Release, nil
	}
	return release.URL(env.buildInfo().ReleaseCommit()), nil
}
