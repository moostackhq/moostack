package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/tui"
)

func runClusterExport(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	outputPath := cmd.String("output")
	if cmd.IsSet("output") && strings.TrimSpace(outputPath) == "" {
		return errors.New("--output is empty; give a file path")
	}

	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	target, err := resolveAppTarget(ctx, env, cmd, false)
	if err != nil {
		return err
	}

	var connStep *tui.Step
	if !target.direct {
		connStep = r.Step("Connecting to " + target.label)
	}
	client, cleanup, err := target.connect(ctx, env, false)
	if err != nil {
		if connStep != nil {
			failOrInterruptStep(ctx, connStep)
		}
		return err
	}
	defer cleanup()

	data, err := client.ExportCluster(ctx)
	if err != nil {
		if connStep != nil {
			failOrInterruptStep(ctx, connStep)
		}
		if target.direct && isUnauthenticatedAPIError(err) {
			return directAuthError(target.label, err)
		}
		return err
	}
	if connStep != nil {
		connStep.Done()
	}

	if outputPath != "" {
		dest := outputPath
		if !filepath.IsAbs(dest) {
			dest = filepath.Join(env.dir(), dest)
		}
		if err := writeFileAtomic(dest, data, 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", outputPath, err)
		}
		return nil
	}
	_, err = env.Stdout.Write(data)
	return err
}

func hasStandaloneClusterFile(dir string) bool {
	if _, err := os.Stat(filepath.Join(dir, clusterdir.FileName)); err == nil {
		return true
	}
	if _, err := os.Stat(filepath.Join(dir, "cluster.yml")); err == nil {
		return true
	}
	return false
}

func runDirectClusterApply(ctx context.Context, env Env, cmd *cli.Command, client *apiclient.Client, targetLabel string) error {
	if cmd.Bool("unreachable") || cmd.Bool("lose-volumes") {
		return errors.New("--unreachable and --lose-volumes require SSH access to the cluster directory; run mooctl -c <cluster> cluster apply without --server")
	}
	fileFlag := strings.TrimSpace(cmd.String("file"))
	if cmd.IsSet("file") && fileFlag == "" {
		return errors.New("--file is empty; give a cluster.yaml path")
	}
	clusterPath := fileFlag
	if clusterPath == "" {
		clusterPath = filepath.Join(env.dir(), clusterdir.FileName)
		if _, err := os.Stat(clusterPath); errors.Is(err, os.ErrNotExist) {
			if alt := filepath.Join(env.dir(), "cluster.yml"); func() bool { _, e := os.Stat(alt); return e == nil }() {
				clusterPath = alt
			}
		}
	} else if !filepath.IsAbs(clusterPath) {
		clusterPath = filepath.Join(env.dir(), clusterPath)
	}
	data, err := os.ReadFile(clusterPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && fileFlag == "" {
			return fmt.Errorf("no %s found in %s; pass -f <path> or export one with mooctl cluster export -o %s", clusterdir.FileName, env.dir(), clusterdir.FileName)
		}
		return err
	}
	cl, err := clusterdir.ParseCluster(data)
	if err != nil {
		return fmt.Errorf("%s: %w", clusterPath, err)
	}

	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	return executeServerClusterApply(ctx, env, cmd, r, client, targetLabel, true, filepath.Dir(clusterPath), cl)
}

func shouldUseServerClusterApply(d *clusterdir.Dir, state cluster.State, hasState bool, cmd *cli.Command) bool {
	if !hasState || len(state.Nodes) == 0 {
		return false
	}
	if cmd.Bool("unreachable") || cmd.Bool("lose-volumes") {
		return false
	}
	var hasCP bool
	stateByName := make(map[string]cluster.Node, len(state.Nodes))
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
		if n.ControlPlane {
			hasCP = true
		}
	}
	if !hasCP {
		return false
	}
	if state.Engine.Type != "" && d.Cluster.Engine != state.Engine {
		return false
	}
	if d.Cluster.Components.Server != "" && state.Components.Server != "" && !cluster.SameLiveComponentVersion(state.Components.Server, d.Cluster.Components.Server) {
		return false
	}
	if d.Cluster.Components.Zot != "" && state.Components.Zot != "" && d.Cluster.Components.Zot != state.Components.Zot {
		return false
	}
	if d.Cluster.Components.CertManager != "" && state.Components.CertManager != "" && d.Cluster.Components.CertManager != state.Components.CertManager {
		return false
	}
	for name, decl := range d.Cluster.Nodes {
		st, ok := stateByName[name]
		if !ok {
			if decl.Target != "" {
				return false
			}
			continue
		}
		if decl.ControlPlane != st.ControlPlane {
			return false
		}
		if decl.PrivateAddress.IsValid() && st.PrivateAddress.IsValid() && decl.PrivateAddress != st.PrivateAddress {
			return false
		}
		if decl.Target != "" && decl.Target != st.Target {
			return false
		}
	}
	for _, st := range state.Nodes {
		if !st.ControlPlane && st.Target == "" {
			continue
		}
		if _, keep := d.Cluster.Nodes[st.Name]; !keep {
			return false
		}
	}
	return true
}

func trySSHServerClusterApply(ctx context.Context, env Env, cmd *cli.Command, r *tui.Report, d *clusterdir.Dir, pin hostkeys.ControlPlanePin) (handled bool, err error) {
	dryRun := cmd.Bool("dry-run")
	repo, repoErr := gitrepo.Open(ctx, d.Path)
	if repoErr == nil {
		dirty, derr := repo.DirtyFiles(ctx)
		if derr != nil {
			return true, derr
		}
		var unrelated []string
		for _, f := range dirty {
			switch f {
			case "cluster.yaml", "cluster.yml":
			default:
				unrelated = append(unrelated, f)
			}
		}
		if len(unrelated) > 0 {
			return true, fmt.Errorf("the cluster directory %s has unrelated uncommitted changes (%s); commit or remove them first", d.Path, strings.Join(unrelated, ", "))
		}
		if !dryRun {
			if err := syncClusterDir(ctx, r, d.Path); err != nil {
				return true, err
			}
			refreshed, oerr := clusterdir.Open(d.Path)
			if oerr != nil {
				return true, oerr
			}
			d = refreshed
		}
		expectedRef := expectedClusterRef(ctx, env, d.Path, repo)
		if expectedRef != "" && d.Cluster.Ref != expectedRef {
			return true, fmt.Errorf("cluster.yaml ref %q cannot be changed away from the cluster directory's ref %q", d.Cluster.Ref, expectedRef)
		}
	}

	cpName, declCP, hasDeclCP := d.Cluster.ControlPlane()
	if !hasDeclCP || cpName != pin.NodeName || (declCP.Target != "" && declCP.Target != pin.Target) {
		return false, nil
	}
	cp, err := cluster.NodeFromControlPlanePin(pin)
	if err != nil {
		return true, err
	}

	inspectStep := r.Step("Inspecting " + d.Cluster.Ref)
	cpConn, err := dialNode(ctx, env, cp)
	if err != nil {
		failOrInterruptStep(ctx, inspectStep)
		if ctx.Err() != nil {
			return true, context.Cause(ctx)
		}
		return true, fmt.Errorf("%s: %s: %w", d.Cluster.Ref, cp.Name, err)
	}
	defer cpConn.Close()

	orch, err := orchestratorThrough(env, d.Cluster, cpConn)
	if err != nil {
		failOrInterruptStep(ctx, inspectStep)
		return true, err
	}
	apiClient, cleanupAPI, err := sshAPIClient(ctx, env, d.Cluster, cp, cpConn, orch)
	if err != nil {
		failOrInterruptStep(ctx, inspectStep)
		return true, err
	}
	defer cleanupAPI()

	status, err := apiClient.ClusterStatus(ctx)
	if err != nil {
		failOrInterruptStep(ctx, inspectStep)
		return true, err
	}
	hasCPNodeRec := false
	for _, nr := range status.NodeRecords {
		if nr.ControlPlane {
			hasCPNodeRec = true
			break
		}
	}
	if !dryRun && (status.ClusterState == nil || !hasCPNodeRec) {
		if merr := markServerManaged(ctx, cpConn); merr != nil {
			failOrInterruptStep(ctx, inspectStep)
			return true, fmt.Errorf("marking cluster as server-managed: %w", merr)
		}
		seedCP := cp
		for _, ln := range status.Nodes {
			if ln.Name == seedCP.Name || ln.ControlPlane {
				if !seedCP.PrivateAddress.IsValid() {
					seedCP.PrivateAddress, _ = netip.ParseAddr(strings.TrimSpace(ln.Address))
				}
				if !seedCP.PublicAddress.IsValid() {
					seedCP.PublicAddress, _ = netip.ParseAddr(strings.TrimSpace(ln.PublicAddress))
				}
				seedCP.Architecture = cmp.Or(seedCP.Architecture, ln.Architecture)
				if seedCP.MemoryMiB == 0 {
					seedCP.MemoryMiB = ln.MemoryMiB
				}
				break
			}
		}
		seedState, _ := cluster.StateFromServer(status.ClusterState, status.NodeRecords, status.Nodes, status.State, &pin)
		seedComps := map[string]string{}
		if v := cmp.Or(seedState.Components.Server, d.Cluster.Components.Server); v != "" {
			seedComps["server"] = v
		}
		if v := cmp.Or(seedState.Components.Zot, d.Cluster.Components.Zot); v != "" {
			seedComps["zot"] = v
		}
		if v := cmp.Or(seedState.Components.CertManager, d.Cluster.Components.CertManager); v != "" {
			seedComps["cert_manager"] = v
		}
		var cpBoot *server.BootstrapNode
		if seedCP.PrivateAddress.IsValid() {
			var pubStr string
			if seedCP.PublicAddress.IsValid() {
				pubStr = seedCP.PublicAddress.String()
			}
			cpBoot = &server.BootstrapNode{
				Name:           seedCP.Name,
				Target:         seedCP.Target,
				HostKey:        hostkeys.MarshalPublicKey(seedCP.HostKey),
				PrivateAddress: seedCP.PrivateAddress.String(),
				PublicAddress:  pubStr,
				Interface:      seedCP.Interface,
				Architecture:   seedCP.Architecture,
				MemoryMiB:      seedCP.MemoryMiB,
			}
		}
		if berr := apiClient.BootstrapCluster(ctx, server.BootstrapClusterRequest{
			Ref: d.Cluster.Ref,
			Engine: store.EngineSpec{
				Type:    cmp.Or(seedState.Engine.Type, d.Cluster.Engine.Type),
				Version: cmp.Or(seedState.Engine.Version, d.Cluster.Engine.Version),
			},
			Components:   seedComps,
			ControlPlane: cpBoot,
		}); berr != nil {
			failOrInterruptStep(ctx, inspectStep)
			return true, mapNodeAPIError("", berr)
		}
		if refreshedStatus, rerr := apiClient.ClusterStatus(ctx); rerr == nil {
			status = refreshedStatus
		}
	}
	state, hasState := cluster.StateFromServer(status.ClusterState, status.NodeRecords, status.Nodes, status.State, &pin)
	if state.Engine.Type == "" {
		state.Engine.Type = d.Cluster.Engine.Type
	}
	if state.Engine.Version == "" {
		state.Engine.Version = d.Cluster.Engine.Version
	}
	if !shouldUseServerClusterApply(d, state, hasState, cmd) {
		inspectStep.Done()
		return false, nil
	}
	stateByName := make(map[string]cluster.Node, len(state.Nodes))
	for _, n := range state.Nodes {
		stateByName[n.Name] = n
	}
	liveByName := make(map[string]struct{}, len(status.Nodes))
	var strayWarnings []string
	for _, ln := range status.Nodes {
		liveByName[ln.Name] = struct{}{}
		_, inDecl := d.Cluster.Nodes[ln.Name]
		_, inState := stateByName[ln.Name]
		if !inDecl && !inState {
			strayWarnings = append(strayWarnings, fmt.Sprintf(
				"stray node %s is on %s but not in cluster.yaml or cluster state; remove it with mooctl -c %s cluster node-remove %s",
				ln.Name, d.Cluster.Ref, d.Cluster.Ref, ln.Name,
			))
		}
	}
	for name := range stateByName {
		if _, live := liveByName[name]; !live {
			inspectStep.Done()
			return false, nil
		}
	}
	if status.State.AppExecAccessIncomplete || cluster.ConsoleLiveDrifted(d.Cluster, state, status.State) {
		inspectStep.Done()
		return false, nil
	}

	keyCache := &secretstore.KeyCache{}
	var (
		hashes map[string]string
		creds  map[string]map[string]string
	)
	if d.Cluster.Storage.HasSecrets() {
		if _, _, exists, serr := resolveClusterSecretStorePath(d.Path); serr != nil {
			failOrInterruptStep(ctx, inspectStep)
			return true, serr
		} else if exists {
			inspectStep.Done()
			hashes, creds, err = readLocalClusterStorageSecrets(ctx, env, cmd, d.Path, d.Cluster.Ref, d.Cluster.Storage, status.StorageProviders, keyCache)
			if err != nil {
				return true, err
			}
			inspectStep = r.Step("Planning " + d.Cluster.Ref)
		}
	}

	plan, err := apiClient.PlanCluster(ctx, server.ClusterPlanRequest{
		Spec:                server.ClusterDesiredSpecFromCluster(d.Cluster),
		StorageSecretHashes: hashes,
	})
	if err != nil {
		failOrInterruptStep(ctx, inspectStep)
		return true, err
	}
	if plan.RequiresSSH {
		inspectStep.Done()
		return false, nil
	}
	if len(plan.MissingSecrets) > 0 {
		inspectStep.Fail()
		return true, fmt.Errorf("missing storage credentials on %s (%s); create a local secret store with mooctl -c %s secret init cluster or configure them in Console",
			d.Cluster.Ref, strings.Join(plan.MissingSecrets, ", "), d.Cluster.Ref)
	}
	inspectStep.Done()

	plan.Warnings = append(plan.Warnings, strayWarnings...)

	var dirtyClusterFiles []string
	if repoErr == nil {
		if df, derr := repo.DirtyFiles(ctx); derr == nil {
			dirtyClusterFiles = df
		}
	}

	if plan.Empty && len(dirtyClusterFiles) == 0 {
		for _, w := range plan.Warnings {
			r.Warn("%s", w)
		}
		fmt.Fprintf(env.Stdout, "Cluster %s is up to date\n", plan.Ref)
		return true, nil
	}

	formatted := formatServerClusterPlanWithDirty(plan, len(dirtyClusterFiles) > 0)
	if dryRun {
		fmt.Fprint(env.Stderr, cleanPlan(formatted))
		return true, nil
	}
	if err := confirmPlan(ctx, env, cmd, formatted); err != nil {
		return true, err
	}

	if repoErr == nil {
		if err := syncClusterDir(ctx, r, d.Path); err != nil {
			return true, err
		}
		refreshed, oerr := clusterdir.Open(d.Path)
		if oerr != nil {
			return true, oerr
		}
		if !d.Cluster.Equal(refreshed.Cluster) {
			return true, errors.New("cluster configuration changed during confirmation; re-run mooctl cluster apply")
		}
		hashesAfter, credsAfter, serr := readLocalClusterStorageSecrets(ctx, env, cmd, refreshed.Path, refreshed.Cluster.Ref, refreshed.Cluster.Storage, status.StorageProviders, keyCache)
		if serr != nil {
			return true, serr
		}
		if !maps.Equal(hashes, hashesAfter) {
			return true, errors.New("cluster secrets changed during confirmation; re-run mooctl cluster apply")
		}
		d = refreshed
		creds = credsAfter
	}

	if !plan.Empty {
		if err := runServerClusterApplyOp(ctx, apiClient, d.Cluster, plan, creds, r, false, d.Cluster.Ref); err != nil {
			return true, err
		}
	}
	if repoErr == nil {
		if dirty, derr := repo.DirtyFiles(ctx); derr == nil && len(dirty) > 0 {
			commitID, cerr := repo.CommitFiles(ctx, "cluster apply", "cluster.yaml", "cluster.yml")
			if cerr != nil {
				return true, fmt.Errorf("committing %s: %w", d.Path, cerr)
			}
			if commitID != "" {
				if hasRem, herr := repo.HasRemote(ctx); herr == nil && hasRem {
					pushStep := r.Step("Pushing " + d.Cluster.Ref)
					if pushErr := repo.Push(ctx); pushErr != nil {
						pushStep.Fail()
						r.Warn("pushing the cluster directory failed: %v; push %s before anyone else operates the cluster", pushErr, d.Path)
					} else {
						pushStep.Done()
					}
				}
			}
		}
	}

	fmt.Fprintf(env.Stdout, "Applied cluster %s\n", plan.Ref)
	for _, w := range plan.Warnings {
		r.Warn("%s", w)
	}
	return true, nil
}

func executeServerClusterApply(
	ctx context.Context,
	env Env,
	cmd *cli.Command,
	r *tui.Report,
	apiClient *apiclient.Client,
	targetLabel string,
	direct bool,
	dir string,
	cl clusterdir.Cluster,
) error {
	dryRun := cmd.Bool("dry-run")
	inspectStep := r.Step("Inspecting " + cmp.Or(cl.Ref, targetLabel))
	status, err := apiClient.ClusterStatus(ctx)
	if err != nil {
		failOrInterruptStep(ctx, inspectStep)
		if direct && isUnauthenticatedAPIError(err) {
			return directAuthError(targetLabel, err)
		}
		return err
	}

	var (
		hashes map[string]string
		creds  map[string]map[string]string
	)
	if cl.Storage.HasSecrets() {
		if _, _, exists, serr := resolveClusterSecretStorePath(dir); serr != nil {
			failOrInterruptStep(ctx, inspectStep)
			return serr
		} else if exists {
			inspectStep.Done()
			hashes, creds, err = readLocalClusterStorageSecrets(ctx, env, cmd, dir, cl.Ref, cl.Storage, status.StorageProviders, &secretstore.KeyCache{})
			if err != nil {
				return err
			}
			inspectStep = r.Step("Planning " + cmp.Or(cl.Ref, targetLabel))
		}
	}

	plan, err := apiClient.PlanCluster(ctx, server.ClusterPlanRequest{
		Spec:                server.ClusterDesiredSpecFromCluster(cl),
		StorageSecretHashes: hashes,
	})
	if err != nil {
		failOrInterruptStep(ctx, inspectStep)
		if direct && isUnauthenticatedAPIError(err) {
			return directAuthError(targetLabel, err)
		}
		return err
	}
	if plan.RequiresSSH {
		inspectStep.Fail()
		return fmt.Errorf("plan requires SSH access to the control plane: %s", strings.Join(plan.SSHReasons, "; "))
	}
	if len(plan.MissingSecrets) > 0 {
		inspectStep.Fail()
		return fmt.Errorf("missing storage credentials on %s (%s); configure them in Console or provide a local cluster secret store",
			targetLabel, strings.Join(plan.MissingSecrets, ", "))
	}
	inspectStep.Done()

	if plan.Empty {
		for _, w := range plan.Warnings {
			r.Warn("%s", w)
		}
		fmt.Fprintf(env.Stdout, "Cluster %s is up to date\n", plan.Ref)
		return nil
	}

	formatted := formatServerClusterPlan(plan)
	if dryRun {
		fmt.Fprint(env.Stderr, cleanPlan(formatted))
		return nil
	}
	if err := confirmPlan(ctx, env, cmd, formatted); err != nil {
		return err
	}

	if err := runServerClusterApplyOp(ctx, apiClient, cl, plan, creds, r, direct, targetLabel); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Applied cluster %s\n", plan.Ref)
	for _, w := range plan.Warnings {
		r.Warn("%s", w)
	}
	return nil
}

func runServerClusterApplyOp(
	ctx context.Context,
	apiClient *apiclient.Client,
	cl clusterdir.Cluster,
	plan server.ClusterPlanResponse,
	creds map[string]map[string]string,
	r *tui.Report,
	direct bool,
	targetLabel string,
) error {
	checkStep := r.Step("Checking " + cmp.Or(cl.Ref, targetLabel))
	op, _, err := apiClient.ApplyCluster(ctx, server.ClusterApplyRequest{
		IdempotencyKey:          newIdempotencyKey(),
		Source:                  model.AppSourceCLI,
		Spec:                    server.ClusterDesiredSpecFromCluster(cl),
		ExpectedClusterRevision: plan.ClusterRevision,
		StorageCredentials:      creds,
	})
	if err != nil {
		failOrInterruptStep(ctx, checkStep)
		if direct && isUnauthenticatedAPIError(err) {
			return directAuthError(targetLabel, err)
		}
		if se, ok := errors.AsType[*apiclient.StatusError](err); ok {
			switch se.Code {
			case "cluster_revision_mismatch":
				return fmt.Errorf("cluster configuration changed meanwhile; re-run mooctl cluster apply to review the latest diff")
			case "lock_held":
				return fmt.Errorf("another operation is currently running on the cluster; try again once it finishes")
			}
		}
		return err
	}

	return streamClusterApplyOperation(ctx, apiClient, op.ID, r, checkStep)
}

func streamClusterApplyOperation(ctx context.Context, client *apiclient.Client, opID string, r *tui.Report, checkStep *tui.Step) error {
	var (
		currentPhase string
		phaseStep    *tui.Step
		orchTell     func(orchestrator.Progress)
		orchEnd      func(error)
		checkDone    bool
		opErr        error
	)
	finishCheck := func(failed bool) {
		if checkDone || checkStep == nil {
			return
		}
		checkDone = true
		if failed {
			failOrInterruptStep(ctx, checkStep)
		} else {
			checkStep.Done()
		}
	}
	closePhase := func(err error, interrupted bool) {
		if orchEnd != nil {
			if interrupted || ctx.Err() != nil {
				orchEnd(context.Canceled)
			} else {
				orchEnd(err)
			}
			orchEnd = nil
			orchTell = nil
		}
		if phaseStep != nil {
			if interrupted || ctx.Err() != nil {
				phaseStep.Interrupt()
			} else if err != nil {
				phaseStep.Fail()
			} else {
				phaseStep.Done()
			}
			phaseStep = nil
		}
	}
	defer func() {
		if !checkDone {
			finishCheck(true)
		}
		closePhase(opErr, ctx.Err() != nil)
	}()

	err := client.StreamOperationEvents(ctx, opID, 0, func(ev store.OperationEvent) error {
		switch ev.Type {
		case "stage":
			var st store.OperationStage
			if json.Unmarshal([]byte(ev.PayloadJSON), &st) != nil {
				return nil
			}
			if st.Name == "check" {
				if st.Status == "done" {
					finishCheck(false)
				} else if st.Status == "failed" {
					finishCheck(true)
				}
				return nil
			}
			switch st.Status {
			case "running":
				finishCheck(false)
				if currentPhase != st.Name {
					closePhase(nil, false)
					currentPhase = st.Name
					if st.Name == "domain" {
						label := "Routing cluster domain"
						if st.Target == "none" {
							label = "Removing cluster domain"
						}
						phaseStep = r.Step(label)
					}
				}
			case "done":
				closePhase(nil, false)
				currentPhase = ""
			case "failed":
				closePhase(errors.New("stage failed"), false)
				currentPhase = ""
			}

		case "progress":
			var p server.ProgressEventPayload
			if json.Unmarshal([]byte(ev.PayloadJSON), &p) != nil {
				return nil
			}
			finishCheck(false)
			if p.Phase != currentPhase || orchTell == nil {
				closePhase(nil, false)
				currentPhase = p.Phase
				orchTell, orchEnd = clusterPhaseReporter(r, p.Phase)
			}
			orchTell(orchestrator.Progress{
				Step:    p.Step,
				Item:    p.Item,
				State:   p.State,
				Outcome: p.Outcome,
			})

		case "done":
			finishCheck(false)
			closePhase(nil, false)

		case "error":
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &payload)
			msg := cmp.Or(payload.Error, "cluster operation failed")
			opErr = errors.New(msg)
			finishCheck(true)
			closePhase(opErr, false)

		case "interrupted":
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &payload)
			msg := cmp.Or(payload.Error, "cluster operation was interrupted on the server")
			opErr = errors.New(msg)
			finishCheck(true)
			closePhase(opErr, true)
		}
		return nil
	})
	if err != nil {
		opErr = err
		return err
	}
	return opErr
}

func clusterPhaseReporter(r *tui.Report, phase string) (func(orchestrator.Progress), func(error)) {
	var labels map[orchestrator.Step]string
	switch phase {
	case "acme":
		labels = map[orchestrator.Step]string{
			orchestrator.Applying:        "Applying ACME configuration",
			orchestrator.WaitingForReady: "Waiting for certificate issuers to be ready",
		}
	case "storage":
		labels = map[orchestrator.Step]string{
			orchestrator.Applying:        "Applying storage",
			orchestrator.WaitingForReady: "Waiting for storage to be ready",
			orchestrator.Removing:        "Removing storage",
		}
	case "features":
		labels = map[orchestrator.Step]string{
			orchestrator.Applying:        "Applying cluster features",
			orchestrator.WaitingForReady: "Waiting for cluster features to be ready",
			orchestrator.Removing:        "Disabling cluster features",
		}
	default:
		labels = map[orchestrator.Step]string{
			orchestrator.Applying:        "Applying cluster configuration",
			orchestrator.WaitingForReady: "Waiting for cluster to be ready",
			orchestrator.Removing:        "Removing cluster components",
		}
	}
	return telling(r, func(step orchestrator.Step) string {
		if l, ok := labels[step]; ok {
			return l
		}
		return "Applying cluster configuration"
	})
}

func readLocalClusterStorageSecrets(
	ctx context.Context,
	env Env,
	cmd *cli.Command,
	dir, ref string,
	storage clusterdir.Storage,
	specs []model.StorageProviderSpec,
	keyCache *secretstore.KeyCache,
) (map[string]string, map[string]map[string]string, error) {
	if len(storage.Providers) == 0 || !storage.HasSecrets() {
		return nil, nil, nil
	}
	storePath, relPath, exists, err := resolveClusterSecretStorePath(dir)
	if err != nil || !exists {
		return nil, nil, err
	}
	if ctx.Err() != nil {
		return nil, nil, context.Cause(ctx)
	}
	if keyCache == nil {
		keyCache = &secretstore.KeyCache{}
	}
	if err := keyOptions(env, cmd, nil, keyCache).Validate(); err != nil {
		return nil, nil, err
	}
	t, closeTerminal := openTerminal(env)
	unlocked, err := secretstore.Unlock(storePath, keyOptions(env, cmd, t, keyCache))
	closeTerminal()
	if err != nil {
		return nil, nil, err
	}

	specByName := make(map[string]model.StorageProviderSpec, len(specs))
	for _, sp := range specs {
		specByName[sp.Name] = sp
	}
	hashes := map[string]string{}
	creds := map[string]map[string]string{}
	for _, provName := range slices.Sorted(maps.Keys(storage.Providers)) {
		p := storage.Providers[provName]
		sp, ok := specByName[provName]
		if !ok || len(sp.Credentials) == 0 {
			continue
		}
		pCreds := map[string]string{}
		for _, cs := range sp.Credentials {
			rawRef := p.Values[cs.Name]
			if rawRef == "" {
				continue
			}
			tpl, terr := clusterdir.ParseTemplate(rawRef)
			if terr != nil {
				continue
			}
			key, ok := tpl.IsSingleSecretRef()
			if !ok {
				continue
			}
			sec, gerr := unlocked.Get(key)
			if errors.Is(gerr, secretstore.ErrNotFound) {
				hint := fmt.Sprintf("mooctl secret set cluster %s", key)
				if ref != "" {
					hint = fmt.Sprintf("mooctl -c %s secret set cluster %s", ref, key)
				}
				return nil, nil, fmt.Errorf("storage provider %s references ${secrets.%s}, which is not in %s; set it with %s", provName, key, relPath, hint)
			}
			if gerr != nil {
				return nil, nil, gerr
			}
			pCreds[cs.Name] = sec.Value
		}
		if len(pCreds) > 0 {
			creds[provName] = pCreds
			hashes[provName] = model.StorageSecretHash(pCreds)
		}
	}
	return hashes, creds, nil
}

func resolveClusterSecretStorePath(dir string) (path string, rel string, exists bool, err error) {
	yamlRel := filepath.Join("secrets", "cluster.enc.yaml")
	ymlRel := filepath.Join("secrets", "cluster.enc.yml")
	yamlPath := filepath.Join(dir, yamlRel)
	ymlPath := filepath.Join(dir, ymlRel)
	_, yamlErr := os.Lstat(yamlPath)
	_, ymlErr := os.Lstat(ymlPath)
	hasYAML := yamlErr == nil
	hasYML := ymlErr == nil
	if yamlErr != nil && !os.IsNotExist(yamlErr) {
		return "", "", false, yamlErr
	}
	if ymlErr != nil && !os.IsNotExist(ymlErr) {
		return "", "", false, ymlErr
	}
	if hasYAML && hasYML {
		return "", "", false, fmt.Errorf("ambiguous cluster secret store: both %s and %s exist", yamlRel, ymlRel)
	}
	if hasYAML {
		return yamlPath, yamlRel, true, nil
	}
	if hasYML {
		return ymlPath, ymlRel, true, nil
	}
	return yamlPath, yamlRel, false, nil
}

func formatServerClusterPlan(p server.ClusterPlanResponse) string {
	return formatServerClusterPlanWithDirty(p, false)
}

func formatServerClusterPlanWithDirty(p server.ClusterPlanResponse, dirtyLocalState bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Plan for cluster %s (revision %d):\n", tui.Clean(p.Ref), p.ClusterRevision)
	if p.ExistingSource == model.AppSourceConsole {
		b.WriteString("  Note: cluster configuration was last updated from Console\n")
	}
	if p.ACME != nil {
		b.WriteString("  ACME:\n")
		for _, ch := range p.Changes {
			if ch.Section == "acme" {
				fmt.Fprintf(&b, "    %s %s: %s\n", changeSymbol(ch.Kind), tui.Clean(ch.Target), tui.Clean(ch.Detail))
			}
		}
		if p.ACME.PrivateOnly {
			b.WriteString("    note: ACME activates once a node with a public address joins\n")
		}
	}
	if p.Storage != nil {
		b.WriteString("  Storage:\n")
		if p.Storage.DefaultFrom != p.Storage.DefaultTo {
			fmt.Fprintf(&b, "    ~ default: %s -> %s\n", tui.Clean(p.Storage.DefaultFrom), tui.Clean(p.Storage.DefaultTo))
		}
		for _, sp := range p.Storage.Providers {
			if sp.Action == "update" && sp.VersionTo != "" && sp.VersionFrom != sp.VersionTo {
				fmt.Fprintf(&b, "    ~ %s version: %s -> %s\n", tui.Clean(sp.Name), tui.Clean(cmp.Or(sp.VersionFrom, "unknown")), tui.Clean(sp.VersionTo))
			}
			fmt.Fprintf(&b, "    %s %s: %s\n", changeSymbol(sp.Action), tui.Clean(sp.Name), tui.Clean(sp.Detail))
			if sp.CredentialsAction == server.SecretActionRetained {
				b.WriteString("      credentials: retained on server\n")
			}
			for _, bk := range sp.Backends {
				if bk.Detail != "" {
					fmt.Fprintf(&b, "      %s %s/%s: %s\n", changeSymbol(bk.Action), tui.Clean(sp.Name), tui.Clean(bk.Name), tui.Clean(bk.Detail))
				} else {
					fmt.Fprintf(&b, "      %s %s/%s\n", changeSymbol(bk.Action), tui.Clean(sp.Name), tui.Clean(bk.Name))
				}
			}
		}
	}
	if p.Features != nil {
		b.WriteString("  Features:\n")
		if p.Features.To.MetricsServer && !p.Features.From.MetricsServer {
			fmt.Fprintf(&b, "    + metrics_server: enabled (%s)\n", tui.Clean(p.Features.To.MetricsServerVersion))
		} else if !p.Features.To.MetricsServer && p.Features.From.MetricsServer {
			b.WriteString("    - metrics_server: disabled\n")
		} else {
			fmt.Fprintf(&b, "    ~ metrics_server: %s -> %s\n", tui.Clean(cmp.Or(p.Features.From.MetricsServerVersion, "unknown")), tui.Clean(p.Features.To.MetricsServerVersion))
		}
	}
	if p.Domain != nil {
		from := cmp.Or(p.Domain.From, "none")
		to := cmp.Or(p.Domain.To, "none")
		fmt.Fprintf(&b, "  Domain: %s -> %s\n", tui.Clean(from), tui.Clean(to))
	}
	if p.Empty && dirtyLocalState {
		b.WriteString("  State:\n    ~ commit pending cluster files\n")
	}
	for _, w := range p.Warnings {
		fmt.Fprintf(&b, "  Warning: %s\n", tui.Clean(w))
	}
	return b.String()
}

func changeSymbol(kind string) string {
	switch kind {
	case "add":
		return "+"
	case "remove":
		return "-"
	default:
		return "~"
	}
}
