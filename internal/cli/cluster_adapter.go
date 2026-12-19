package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/urfave/cli/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/sshclient"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

func newClusterReconciler(env Env, secretStore cluster.SecretStore) (*cluster.Reconciler, error) {
	clearedGen := &sync.Map{}
	deps := cluster.Deps{
		Orchestrator: clusterOrchestratorFactory(env),
		Hosts:        cliHostDialer{env: env},
		Operations:   cliOperationStore{env: env, clearedGen: clearedGen},
		Secrets:      secretStore,
		Registry:     cliClusterRegistry{base: cluster.DefaultRegistry(), clearedGen: clearedGen},
		Build: cluster.BuildConfig{
			Info:          env.buildInfo(),
			ReleaseURL:    env.Release,
			ReleaseURLSet: env.ReleaseSet,
		},
	}
	if env.Lookup != nil {
		deps.DNS = cliDNSResolver{env: env}
	}
	return cluster.New(deps)
}

type cliClusterHost struct {
	r remote
}

func (h cliClusterHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	return orchestratorHost{h.r}.Run(ctx, cmd, stdin)
}

func (h cliClusterHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return orchestratorHost{h.r}.RunStoppable(ctx, cmd)
}

func (h cliClusterHost) Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error {
	return orchestratorHost{h.r}.Upload(ctx, file, r, mode)
}

func (h cliClusterHost) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	return h.r.DialTCP(ctx, addr)
}

func (h cliClusterHost) Close() error {
	return h.r.Close()
}

type cliHostDialer struct {
	env Env
}

type hostKeyMismatchWrap struct {
	err error
}

func (e hostKeyMismatchWrap) Error() string   { return e.err.Error() }
func (e hostKeyMismatchWrap) Unwrap() []error { return []error{cluster.ErrHostKeyMismatch, e.err} }

func (d cliHostDialer) Dial(ctx context.Context, target string, pinnedKey ssh.PublicKey) (cluster.Host, ssh.PublicKey, error) {
	r, key, err := connect(ctx, d.env, target, pinnedKey)
	if err != nil {
		var mismatch *sshclient.HostKeyMismatchError
		if errors.As(err, &mismatch) {
			return nil, nil, hostKeyMismatchWrap{err: err}
		}
		return nil, nil, err
	}
	return cliClusterHost{r: r}, key, nil
}

type cliClusterRegistry struct {
	base       cluster.Registry
	clearedGen *sync.Map
}

func (r cliClusterRegistry) PrepareInstall(cpAddr netip.Addr) (cluster.RegistrySetup, error) {
	return r.base.PrepareInstall(cpAddr)
}

func (r cliClusterRegistry) ReadNodeTLS(ctx context.Context, cp cluster.Host) (*model.RegistryTLS, error) {
	return r.base.ReadNodeTLS(ctx, cp)
}

func (r cliClusterRegistry) ReadServerTLS(ctx context.Context, cp cluster.Host, cpAddr netip.Addr) (*model.ServerRegistryTLS, error) {
	type serverTLSReader interface {
		ReadServerTLS(ctx context.Context, cp cluster.Host, cpAddr netip.Addr) (*model.ServerRegistryTLS, error)
	}
	if sr, ok := r.base.(serverTLSReader); ok {
		return sr.ReadServerTLS(ctx, cp, cpAddr)
	}
	return nil, nil
}

func (r cliClusterRegistry) PushConsole(ctx context.Context, cp cluster.Host, node clusterdir.Node, tarballPath string, progress func(complete, total int64)) (string, string, error) {
	return r.base.PushConsole(ctx, cp, node, tarballPath, progress)
}

func (r cliClusterRegistry) TagConsoleLive(ctx context.Context, cp cluster.Host, node clusterdir.Node, digest string) error {
	return r.base.TagConsoleLive(ctx, cp, node, digest)
}

func (r cliClusterRegistry) Uninstall(ctx context.Context, cp cluster.Host) error {
	if h, ok := cp.(cliClusterHost); ok {
		if r.clearedGen != nil {
			r.clearedGen.Store(h.r, struct{}{})
		}
		_, err := run(ctx, h.r, ownUninstallScript, "")
		return err
	}
	return r.base.Uninstall(ctx, cp)
}

type cliDNSResolver struct {
	env Env
}

func (d cliDNSResolver) Lookup(ctx context.Context, host string, privateOnly bool) ([]netip.Addr, error) {
	return lookup(ctx, d.env, host, privateOnly)
}

type cliOperationStore struct {
	env        Env
	clearedGen *sync.Map
}

func (s cliOperationStore) DirtyFiles(ctx context.Context, dir string) ([]string, error) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return nil, err
	}
	return repo.DirtyFiles(ctx)
}

func (s cliOperationStore) HasRemote(ctx context.Context, dir string) (bool, error) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return false, err
	}
	return repo.HasRemote(ctx)
}

func (s cliOperationStore) Sync(ctx context.Context, dir string) error {
	return updateFromRemote(ctx, dir)
}

func (s cliOperationStore) HeadCluster(ctx context.Context, dir string) (clusterdir.Cluster, bool) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return clusterdir.Cluster{}, false
	}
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

func (s cliOperationStore) ExpectedRef(ctx context.Context, dir string) string {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return ""
	}
	return expectedClusterRef(ctx, s.env, dir, repo)
}

func (s cliOperationStore) Begin(ctx context.Context, dir string, lock cluster.LockTarget) (cluster.Transaction, error) {
	var lh lockHost
	if lock.Host != nil {
		h, ok := lock.Host.(cliClusterHost)
		if !ok {
			return nil, errors.New("unexpected host adapter for operation lock")
		}
		lh = remoteHost{h.r}
	}
	op, opCtx, err := begin(ctx, s.env, dir, lh, lock.CheckApplied)
	if err != nil {
		return nil, err
	}
	return &cliClusterTx{op: op, ctx: opCtx}, nil
}

func (s cliOperationStore) ClearGeneration(ctx context.Context, cp cluster.Host) error {
	if cp == nil {
		return nil
	}
	h, ok := cp.(cliClusterHost)
	if !ok {
		return errors.New("unexpected host adapter for clearing applied commit")
	}
	if s.clearedGen != nil {
		if _, already := s.clearedGen.LoadAndDelete(h.r); already {
			return nil
		}
	}
	_, err := run(ctx, h.r, "rm -f "+AppliedCommitFile, "")
	return err
}

type cliClusterTx struct {
	op  *operation
	ctx context.Context
}

func (t *cliClusterTx) Context() context.Context {
	return t.ctx
}

func (t *cliClusterTx) Commit(ctx context.Context, message string, recordOn cluster.Host, paths []string) (cluster.CommitResult, error) {
	var rec lockHost
	if recordOn != nil {
		h, ok := recordOn.(cliClusterHost)
		if !ok {
			return cluster.CommitResult{}, errors.New("unexpected host adapter for recording commit")
		}
		rec = remoteHost{h.r}
	}
	commit, pushErr, err := t.op.finishFilesResult(ctx, message, rec, paths...)
	return cluster.CommitResult{CommitID: commit, PushErr: pushErr}, err
}

func (t *cliClusterTx) Release() {
	t.op.release()
}

type cliClusterSecretStore struct {
	env     Env
	cmd     *cli.Command
	term    terminal.Terminal
	termSet bool
	kCache  *secretstore.KeyCache
}

func newCLIClusterSecretStore(env Env, cmd *cli.Command, t terminal.Terminal, cache *secretstore.KeyCache) *cliClusterSecretStore {
	if cache == nil {
		cache = secretstore.NewKeyCache()
	}
	return &cliClusterSecretStore{
		env:     env,
		cmd:     cmd,
		term:    t,
		termSet: t != nil,
		kCache:  cache,
	}
}

func newCLIClusterSecretStoreWithTerm(env Env, cmd *cli.Command, t terminal.Terminal, cache *secretstore.KeyCache) *cliClusterSecretStore {
	s := newCLIClusterSecretStore(env, cmd, t, cache)
	s.termSet = true
	return s
}

func (s *cliClusterSecretStore) resolve(dir, ref string) (resolvedStore, bool, error) {
	target := storeTarget{kind: storeCluster, raw: "cluster"}
	rel, exists, err := resolveClusterStoreRel(dir, target, false)
	if err != nil {
		return resolvedStore{}, false, err
	}
	return resolvedStore{
		target:     target,
		path:       filepath.Join(dir, rel),
		relPath:    filepath.ToSlash(rel),
		clusterDir: dir,
		clusterRef: ref,
		label:      fmt.Sprintf("cluster %s: %s", ref, filepath.ToSlash(rel)),
	}, exists, nil
}

func (s *cliClusterSecretStore) Snapshot(dir, ref string) (cluster.SecretSnapshot, error) {
	resolved, exists, err := s.resolve(dir, ref)
	if err != nil {
		return cluster.SecretSnapshot{}, err
	}
	var raw []byte
	if exists {
		raw, err = os.ReadFile(resolved.path)
		if err != nil {
			return cluster.SecretSnapshot{}, err
		}
	}
	return cluster.SecretSnapshot{
		Path:    resolved.path,
		RelPath: resolved.relPath,
		Exists:  exists,
		Raw:     raw,
	}, nil
}

func (s *cliClusterSecretStore) Unlock(dir, ref string) (cluster.UnlockedSecretStore, error) {
	resolved, _, err := s.resolve(dir, ref)
	if err != nil {
		return nil, err
	}
	t := s.term
	var closeTerm func()
	if !s.termSet {
		t, closeTerm = openTerminal(s.env)
		defer closeTerm()
	}
	opts := keyOptions(s.env, s.cmd, t, s.kCache)
	st, err := secretstore.Unlock(resolved.path, opts)
	if err != nil {
		return nil, err
	}
	return &cliUnlockedSecretStore{store: st}, nil
}

func (s *cliClusterSecretStore) PrepareCreate(dir, ref string) (cluster.SecretStoreCreator, error) {
	resolved, _, err := s.resolve(dir, ref)
	if err != nil {
		return nil, err
	}
	t := s.term
	var closeTerm func()
	if !s.termSet {
		t, closeTerm = openTerminal(s.env)
		defer closeTerm()
	}
	opts := keyOptions(s.env, s.cmd, t, s.kCache)
	selected, err := secretstore.SelectKey(opts)
	if err != nil {
		return nil, err
	}
	return &cliSecretStoreCreator{
		env:      s.env,
		resolved: resolved,
		selected: selected,
	}, nil
}

type cliUnlockedSecretStore struct {
	store *secretstore.Store
}

func (u *cliUnlockedSecretStore) Get(key string) (string, bool, error) {
	sec, err := u.store.Get(key)
	if err != nil {
		if errors.Is(err, secretstore.ErrNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	return sec.Value, true, nil
}

func (u *cliUnlockedSecretStore) Put(key, value string) error {
	return u.store.Put(key, secretstore.Secret{Value: value})
}

func (u *cliUnlockedSecretStore) Save() error {
	return u.store.Save()
}

type cliSecretStoreCreator struct {
	env      Env
	resolved resolvedStore
	selected secretstore.SelectedKey
}

func (c *cliSecretStoreCreator) CreateAndSave(dir string, entries map[string]string) (string, error) {
	createdDirs, err := createClusterSecretDirs(dir, c.resolved.path, nil)
	if err != nil {
		return "", err
	}
	newStore, err := secretstore.Init(c.resolved.path, c.selected.Recipient)
	if err != nil {
		pruneCreatedDirs(createdDirs)
		return "", err
	}
	newStore.SetCacheDir(c.env.CacheDir)
	keys := make([]string, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := newStore.Put(k, secretstore.Secret{Value: entries[k]}); err != nil {
			os.Remove(c.resolved.path)
			pruneCreatedDirs(createdDirs)
			return "", err
		}
	}
	if err := newStore.Save(); err != nil {
		if !errors.Is(err, secretstore.ErrChanged) {
			os.Remove(c.resolved.path)
			pruneCreatedDirs(createdDirs)
		}
		return "", err
	}
	return c.resolved.relPath, nil
}

func tuiEventAdapter(r *tui.Report) func(cluster.Event) {
	var mu sync.Mutex
	var currentStep *tui.Step
	var currentKind cluster.StepKind
	var orchTell func(orchestrator.Progress)
	var orchEnd func(error)
	var orchActive bool

	resetOrch := func() {
		orchTell = nil
		orchEnd = nil
		orchActive = false
	}

	stepTitleForOrch := func(kind cluster.StepKind, subject string) func(orchestrator.Step) string {
		switch kind {
		case cluster.StepReconcileACME:
			return func(s orchestrator.Step) string {
				switch s {
				case orchestrator.Applying:
					return "Applying ACME settings"
				case orchestrator.WaitingForReady:
					return "Waiting for certificate issuers to be ready"
				}
				return "Updating ACME settings"
			}
		case cluster.StepReconcileStorage:
			return func(s orchestrator.Step) string {
				switch s {
				case orchestrator.Applying:
					return "Applying storage"
				case orchestrator.WaitingForReady:
					return "Waiting for storage to be ready"
				case orchestrator.Removing:
					return "Removing storage"
				}
				return "Reconciling storage"
			}
		case cluster.StepReconcileFeatures:
			return func(s orchestrator.Step) string {
				switch s {
				case orchestrator.Applying:
					return "Applying cluster features"
				case orchestrator.WaitingForReady:
					return "Waiting for cluster features to be ready"
				case orchestrator.Removing:
					return "Removing cluster features"
				}
				return "Reconciling cluster features"
			}
		case cluster.StepWaitConsoleReady:
			return func(orchestrator.Step) string {
				return "Waiting for the console to be ready"
			}
		case cluster.StepRemoveNode:
			return func(s orchestrator.Step) string {
				switch s {
				case orchestrator.Draining:
					return "Draining " + subject
				case orchestrator.Uninstalling:
					return "Uninstalling"
				}
				return "Removing " + subject + " from the cluster"
			}
		default:
			return func(orchestrator.Step) string { return "Working" }
		}
	}

	var directOn func(orchestrator.Progress)

	return func(e cluster.Event) {
		mu.Lock()
		defer mu.Unlock()

		switch e.Kind {
		case cluster.EventSay:
			r.Say("%s", e.Message)

		case cluster.EventWarn:
			switch e.WarningCode {
			case cluster.WarnUnreachableNodeLeftover:
				r.Warn("%s can't be reached; if %s still runs there, it registers again: run %s-agent-uninstall.sh on it.", e.Subject, e.EngineType, e.EngineType)
			case cluster.WarnStrayNodeLeftover:
				r.Warn("if %s still runs on %s's host, it registers again: run %s-agent-uninstall.sh there.", e.EngineType, e.Subject, e.EngineType)
			case cluster.WarnWithoutCPNodeLeftover:
				r.Warn("%s can't be reached; if %s still runs there, uninstall it there.", e.Subject, e.EngineType)
			default:
				if e.Message != "" {
					r.Warn("%s", e.Message)
				}
			}

		case cluster.EventStepStart:
			if orchActive {
				orchEnd(nil)
				resetOrch()
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}
			label := e.Label
			if e.Step == cluster.StepInstallEngine {
				if e.ControlPlane {
					label = "Installing " + e.EngineType + " and zot"
				} else {
					label = "Installing " + e.EngineType
				}
			}
			currentStep = r.Step(label)
			currentKind = e.Step
			if e.Step == cluster.StepInstallEngine || e.Step == cluster.StepWaitNodeReady || e.Step == cluster.StepUninstallNode {
				directOn = tellingOn(currentStep)
			} else {
				directOn = nil
			}

		case cluster.EventStepState:
			if currentStep != nil {
				currentStep.State("%s", e.State)
			}

		case cluster.EventStepProgress:
			if currentStep != nil {
				currentStep.Progress(e.Complete, e.Total)
			}

		case cluster.EventOrchProgress:
			p := orchestrator.Progress{
				Step:    e.OrchStep,
				Item:    e.Item,
				State:   e.State,
				Outcome: e.Outcome,
			}
			if e.Step == cluster.StepInstallEngine || e.Step == cluster.StepWaitNodeReady || e.Step == cluster.StepUninstallNode {
				if directOn != nil {
					directOn(p)
				}
				return
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}
			if orchActive && currentKind != e.Step {
				orchEnd(nil)
				resetOrch()
			}
			if !orchActive {
				orchTell, orchEnd = telling(r, stepTitleForOrch(e.Step, e.Subject))
				currentKind = e.Step
				orchActive = true
			}
			orchTell(p)

		case cluster.EventStepDone:
			if orchActive && currentKind == e.Step {
				orchEnd(nil)
				resetOrch()
				return
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}

		case cluster.EventStepFail:
			if orchActive && currentKind == e.Step {
				orchEnd(cmp.Or(e.Err, errors.New("failed")))
				resetOrch()
				return
			}
			if currentStep != nil {
				currentStep.Fail()
				currentStep = nil
				directOn = nil
			}
		}
	}
}

func formatClusterError(err error) error {
	if err == nil {
		return nil
	}
	var stray *cluster.StrayNodeCollisionError
	if errors.As(err, &stray) {
		return fmt.Errorf("cluster %s has a Kubernetes node %s that isn't in the cluster directory; remove it with mooctl -c %s cluster node-remove %s, or choose another name", stray.Ref, stray.Node, stray.Ref, stray.Node)
	}
	return err
}

func formatApplyError(out cluster.Outcome, err error) error {
	err = formatClusterError(err)
	if err == nil || !out.Checkpointed {
		return err
	}
	if out.Failed != nil && out.Failed.Stage == cluster.StageCommit {
		return err
	}
	return fmt.Errorf("%w\nCompleted changes were saved to %s without committing; fix the error and re-run mooctl -c %s cluster apply to finish.", err, clusterdir.StateFileName, out.Ref)
}

func formatClusterDrift(ref string, d cluster.Drift) []string {
	applyHint := "run mooctl -c " + ref + " cluster apply"
	var out []string
	for _, item := range d.Items {
		switch item.Kind {
		case cluster.DriftGenerationReadFailed:
			if item.Err != nil {
				out = append(out, item.Err.Error())
			} else {
				out = append(out, "failed to read the commit the cluster applied")
			}
		case cluster.DriftGenerationInvalid:
			out = append(out, fmt.Sprintf("the control plane's %s doesn't hold a commit: %q; operations are refused until it does", AppliedCommitFile, item.Live))
		case cluster.DriftGenerationBehind:
			out = append(out, fmt.Sprintf("the cluster applied commit %.12s, which the cluster directory doesn't have: fetch it", item.Live))
		case cluster.DriftMissingOnCluster:
			out = append(out, item.Subject+" is in the cluster directory but not on the cluster")
		case cluster.DriftMissingInDir:
			out = append(out, item.Subject+" is on "+ref+" but not in the cluster directory; remove it with mooctl -c "+ref+" cluster node-remove "+item.Subject)
		case cluster.DriftNodeEngineVersion:
			out = append(out, fmt.Sprintf("%s runs %s %s, the cluster directory pins %s", item.Subject, item.EngineType, item.Live, item.Desired))
		case cluster.DriftNodeRoleMismatch:
			out = append(out, item.Subject+" is a control plane on one side and not on the other")
		case cluster.DriftNodeAddressMismatch:
			out = append(out, fmt.Sprintf("%s is at %s on the cluster, and at %s in the cluster directory", item.Subject, item.Live, item.Recorded))
		case cluster.DriftNodeArchMismatch:
			out = append(out, fmt.Sprintf("%s is %s on the cluster, and %s in the cluster directory", item.Subject, item.Live, item.Recorded))
		case cluster.DriftUnprovisionedNodes:
			out = append(out, fmt.Sprintf("cluster.yaml declares %s not yet provisioned; %s", plural(item.Count, "node"), applyHint))
		case cluster.DriftEngineMismatch:
			out = append(out, fmt.Sprintf("engine in cluster.yaml (%s) differs from cluster.state.yaml (%s; cannot change while provisioned)", item.Desired, item.Recorded))
		case cluster.DriftComponentImmutable:
			out = append(out, fmt.Sprintf("component %s in cluster.yaml (%s) differs from cluster.state.yaml (%s; cannot change while provisioned)", item.Subject, item.Desired, item.Recorded))
		case cluster.DriftComponentDesiredDiff:
			out = append(out, fmt.Sprintf("component %s in cluster.yaml (%s) differs from cluster.state.yaml; %s", item.Subject, item.Desired, applyHint))
		case cluster.DriftComponentLiveDiff:
			out = append(out, fmt.Sprintf("component %s on %s differs from cluster.state.yaml (%s); %s", item.Subject, ref, item.Recorded, applyHint))
		case cluster.DriftComponentStateStale:
			out = append(out, fmt.Sprintf("component %s in cluster.state.yaml (%s) is stale while disabled; %s", item.Subject, item.Recorded, applyHint))
		case cluster.DriftStorageVersionDesiredDiff:
			out = append(out, fmt.Sprintf("%s in cluster.yaml (%s) differs from cluster.state.yaml; %s", item.Subject, item.Desired, applyHint))
		case cluster.DriftStorageVersionStateStale:
			out = append(out, fmt.Sprintf("%s in cluster.state.yaml (%s) is stale while disabled; %s", item.Subject, item.Recorded, applyHint))
		case cluster.DriftStorageVersionLiveDiff:
			out = append(out, fmt.Sprintf("%s on %s differs from cluster.state.yaml (%s); %s", item.Subject, ref, item.Recorded, applyHint))
		case cluster.DriftNodeDeclaredUnprovisioned:
			out = append(out, fmt.Sprintf("%s is declared in cluster.yaml but not provisioned; %s", item.Subject, applyHint))
		case cluster.DriftNodeControlPlaneChanged:
			out = append(out, fmt.Sprintf("%s control_plane changed in cluster.yaml (cannot change while provisioned)", item.Subject))
		case cluster.DriftNodePrivateAddressChanged:
			out = append(out, fmt.Sprintf("%s private_address changed in cluster.yaml (%s -> %s; cannot change while provisioned)", item.Subject, item.Recorded, item.Desired))
		case cluster.DriftNodeTargetChanged:
			out = append(out, fmt.Sprintf("%s target changed in cluster.yaml (%s -> %s); %s", item.Subject, item.Recorded, item.Desired, applyHint))
		case cluster.DriftNodeRemovedFromDesired:
			out = append(out, fmt.Sprintf("%s is provisioned but removed from cluster.yaml; %s", item.Subject, applyHint))
		case cluster.DriftFeatureEnabledNotActive:
			out = append(out, fmt.Sprintf("feature %s is enabled in cluster.yaml but not active on %s; %s", item.Subject, ref, applyHint))
		case cluster.DriftFeatureActiveDisabled:
			out = append(out, fmt.Sprintf("feature %s is active on %s but disabled in cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftFeatureVersionMismatch:
			out = append(out, fmt.Sprintf("%s on %s (%s) differs from desired version (%s); %s", item.Subject, ref, item.Live, item.Desired, applyHint))
		case cluster.DriftDomainDeclaredNotActive:
			out = append(out, fmt.Sprintf("domain %s is declared in cluster.yaml but not active on %s; %s", item.Desired, ref, applyHint))
		case cluster.DriftDomainActiveRemoved:
			out = append(out, fmt.Sprintf("domain %s is active on %s but removed from cluster.yaml; %s", item.Live, ref, applyHint))
		case cluster.DriftDomainMismatch:
			out = append(out, fmt.Sprintf("domain is %s on %s, but cluster.yaml declares %s; %s", item.Live, ref, item.Desired, applyHint))
		case cluster.DriftACMEMismatch:
			out = append(out, fmt.Sprintf("ACME configuration on %s differs from cluster.yaml; %s", ref, applyHint))
		case cluster.DriftStorageProviderNotActive:
			out = append(out, fmt.Sprintf("storage provider %s is declared in cluster.yaml but not active on %s; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageProviderRemoved:
			out = append(out, fmt.Sprintf("storage provider %s is active on %s but removed from cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageProviderDesiredVersion:
			out = append(out, fmt.Sprintf("%s on %s (%s) differs from desired version (%s); %s", item.Subject, ref, item.Live, item.Desired, applyHint))
		case cluster.DriftStorageProviderOptionsMismatch:
			out = append(out, fmt.Sprintf("storage provider %s on %s differs from cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageBackendNotActive:
			out = append(out, fmt.Sprintf("storage backend %s is declared in cluster.yaml but not active on %s; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageBackendRemoved:
			out = append(out, fmt.Sprintf("storage backend %s is active on %s but removed from cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageBackendOptionsMismatch:
			out = append(out, fmt.Sprintf("storage backend %s on %s differs from cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageProviderNotReady:
			if item.Shorthand {
				out = append(out, fmt.Sprintf("storage backend %s is not ready on %s; %s", item.Subject, ref, applyHint))
			} else {
				out = append(out, fmt.Sprintf("storage provider %s is not ready on %s; %s", item.Subject, ref, applyHint))
			}
		case cluster.DriftStorageBackendNotReady:
			out = append(out, fmt.Sprintf("storage backend %s is not ready on %s; %s", item.Subject, ref, applyHint))
		}
	}
	return out
}
