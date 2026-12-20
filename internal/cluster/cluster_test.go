package cluster_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
)

func TestClusterPackageIsSelfContainedAndProductFree(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbiddenImports := []string{
		"github.com/urfave/cli",
		"github.com/moostackhq/moostack/internal/tui",
		"github.com/moostackhq/moostack/internal/terminal",
		"github.com/moostackhq/moostack/internal/orchestrator/k3s",
		"github.com/moostackhq/moostack/internal/secretstore",
		"github.com/moostackhq/moostack/internal/gitrepo",
		"github.com/moostackhq/moostack/internal/sshclient",
	}
	forbiddenTerms := []string{
		"k3s", "k8s", "kube", "kubectl", "kubernetes",
		"hetzner", "hcloud", "digitalocean", "linode", "vultr", "scaleway",
		"csi", "storageclass", "persistentvolume", "volumeattachment",
		"statefulset", "daemonset", "local-path", "traefik",
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			for _, bad := range forbiddenImports {
				if strings.HasPrefix(p, bad) {
					t.Errorf("%s imports forbidden package %s", name, p)
				}
			}
		}
		lower := strings.ToLower(string(src))
		for _, term := range forbiddenTerms {
			if strings.Contains(lower, term) {
				t.Errorf("%s contains forbidden product term %q", name, term)
			}
		}
	}
}

type memHost struct {
	target string
	key    ssh.PublicKey
	closed atomic.Bool
}

func (h *memHost) Run(ctx context.Context, _ string, _ io.Reader) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	return "", nil
}
func (h *memHost) RunStoppable(ctx context.Context, _ string) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	return "", nil
}
func (h *memHost) Upload(ctx context.Context, _ string, _ io.Reader, _ fs.FileMode) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return nil
}
func (h *memHost) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return nil, errors.New("unused in memHost")
}
func (h *memHost) Close() error {
	h.closed.Store(true)
	return nil
}

type memDialer struct {
	mu    sync.Mutex
	hosts map[string]ssh.PublicKey
	fail  map[string]error
}

func (d *memDialer) Dial(_ context.Context, target string, pinned ssh.PublicKey) (cluster.Host, ssh.PublicKey, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.fail[target]; err != nil {
		return nil, nil, err
	}
	key, ok := d.hosts[target]
	if !ok {
		return nil, nil, errors.New("host not found: " + target)
	}
	if pinned != nil && string(pinned.Marshal()) != string(key.Marshal()) {
		return nil, nil, cluster.ErrHostKeyMismatch
	}
	return &memHost{target: target, key: key}, key, nil
}

type memOps struct {
	mu                  sync.Mutex
	dirty               []string
	hasRemote           bool
	expectedRef         string
	head                *clusterdir.Cluster
	onBegin             func() error
	lockLost            chan struct{}
	lastLockHadHost     bool
	commits             []string
	commitPaths         [][]string
	commitErr           error
	pushErr             error
	markedServerManaged atomic.Int32
	clearedGen          atomic.Int32
}

type memHostKeys struct {
	mu   sync.Mutex
	pins map[string]hostkeys.ControlPlanePin
}

func (m *memHostKeys) Lookup(ref string) (hostkeys.ControlPlanePin, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pins[ref]
	return p, ok, nil
}

func (m *memHostKeys) Save(pin hostkeys.ControlPlanePin) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pins == nil {
		m.pins = map[string]hostkeys.ControlPlanePin{}
	}
	m.pins[pin.Ref] = pin
	return nil
}

func (m *memHostKeys) Remove(ref string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.pins, ref)
	return nil
}

func (o *memOps) DirtyFiles(context.Context, string) ([]string, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.dirty), nil
}

func (o *memOps) HasRemote(context.Context, string) (bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.hasRemote, nil
}

func (o *memOps) Sync(context.Context, string) error { return nil }

func (o *memOps) HeadCluster(context.Context, string) (clusterdir.Cluster, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.head == nil {
		return clusterdir.Cluster{}, false
	}
	return *o.head, true
}

func (o *memOps) ExpectedRef(context.Context, string) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.expectedRef
}

func (o *memOps) Begin(ctx context.Context, dir string, lock cluster.LockTarget) (cluster.Transaction, error) {
	o.mu.Lock()
	o.lastLockHadHost = lock.Host != nil
	hook := o.onBegin
	lost := o.lockLost
	o.mu.Unlock()
	if hook != nil {
		if err := hook(); err != nil {
			return nil, err
		}
	}
	txCtx, cancel := context.WithCancelCause(orchestrator.WithLock(ctx, lost))
	if lost != nil {
		go func() {
			select {
			case <-lost:
				cancel(orchestrator.ErrLockLost)
			case <-txCtx.Done():
			}
		}()
	}
	return &memTx{ops: o, dir: dir, ctx: txCtx, cancel: cancel}, nil
}

func (o *memOps) MarkServerManaged(context.Context, cluster.Host) error {
	o.markedServerManaged.Add(1)
	return nil
}

func (o *memOps) ClearGeneration(context.Context, cluster.Host) error {
	o.clearedGen.Add(1)
	return nil
}

type memTx struct {
	ops    *memOps
	dir    string
	ctx    context.Context
	cancel context.CancelCauseFunc
}

func (t *memTx) Context() context.Context { return t.ctx }

func (t *memTx) Commit(_ context.Context, message string, paths []string) (cluster.CommitResult, error) {
	t.ops.mu.Lock()
	defer t.ops.mu.Unlock()
	if t.ops.commitErr != nil {
		return cluster.CommitResult{}, t.ops.commitErr
	}
	t.ops.commits = append(t.ops.commits, message)
	t.ops.commitPaths = append(t.ops.commitPaths, slices.Clone(paths))
	if d, err := clusterdir.Open(t.dir); err == nil {
		c := d.Cluster
		t.ops.head = &c
	}
	return cluster.CommitResult{CommitID: "0123456789abcdef0123456789abcdef01234567", PushErr: t.ops.pushErr}, nil
}

func (t *memTx) Release() { t.cancel(context.Canceled) }

type memSecretStore struct {
	mu         sync.Mutex
	exists     bool
	relPath    string
	raw        []byte
	values     map[string]string
	createErr  error
	saveErr    error
	createRuns int
}

func (s *memSecretStore) Snapshot(dir, _ string) (cluster.SecretSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rel := s.relPath
	if rel == "" {
		rel = "secrets/cluster.enc.yaml"
	}
	return cluster.SecretSnapshot{
		Path:    filepath.Join(dir, rel),
		RelPath: rel,
		Exists:  s.exists,
		Raw:     slices.Clone(s.raw),
	}, nil
}

func (s *memSecretStore) Unlock(string, string) (cluster.UnlockedSecretStore, error) {
	return &memUnlockedStore{parent: s}, nil
}

type memUnlockedStore struct {
	parent *memSecretStore
}

func (u *memUnlockedStore) Get(key string) (string, bool, error) {
	u.parent.mu.Lock()
	defer u.parent.mu.Unlock()
	v, ok := u.parent.values[key]
	return v, ok, nil
}

type memRegistry struct {
	mu            sync.Mutex
	installFn     func(ctx context.Context) error
	uninstalled   atomic.Int32
	installCalled atomic.Int32
}

func (r *memRegistry) PrepareInstall(netip.Addr) (cluster.RegistrySetup, error) {
	return &memRegistrySetup{parent: r}, nil
}
var (
	testPKIOnce sync.Once
	testNodeTLS *model.RegistryTLS
)

func cachedTestNodeTLS() *model.RegistryTLS {
	testPKIOnce.Do(func() {
		pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
		if err != nil {
			panic(err)
		}
		t := pki.NodeTLS()
		testNodeTLS = &model.RegistryTLS{
			CACert:     t.CACert,
			ClientCert: t.ClientCert,
			ClientKey:  t.ClientKey,
		}
	})
	return testNodeTLS.Clone()
}

func (r *memRegistry) ReadNodeTLS(context.Context, cluster.Host) (*model.RegistryTLS, error) {
	return cachedTestNodeTLS(), nil
}
func (r *memRegistry) PushConsole(context.Context, cluster.Host, cluster.Node, string, func(int64, int64)) (string, string, error) {
	return "sha256:deadbeef", "registry.internal:5000/moostack-system/console@sha256:deadbeef", nil
}
func (r *memRegistry) TagConsoleLive(context.Context, cluster.Host, cluster.Node, string) error {
	return nil
}
func (r *memRegistry) Uninstall(context.Context, cluster.Host) error {
	r.uninstalled.Add(1)
	return nil
}

type memRegistrySetup struct {
	parent *memRegistry
}

func (s *memRegistrySetup) NodeTLS() *model.RegistryTLS {
	return cachedTestNodeTLS()
}
func (s *memRegistrySetup) Install(ctx context.Context, _ cluster.Host, _ cluster.Node, _ string) error {
	s.parent.installCalled.Add(1)
	if s.parent.installFn != nil {
		return s.parent.installFn(ctx)
	}
	return nil
}
func (s *memRegistrySetup) PushConsole(ctx context.Context, cp cluster.Host, n cluster.Node, tar string, p func(int64, int64)) (string, string, error) {
	return s.parent.PushConsole(ctx, cp, n, tar, p)
}
func (s *memRegistrySetup) TagConsoleLive(ctx context.Context, cp cluster.Host, n cluster.Node, d string) error {
	return s.parent.TagConsoleLive(ctx, cp, n, d)
}

type memDNS struct {
	records map[string][]netip.Addr
	err     error
}

func (d *memDNS) Lookup(_ context.Context, host string, _ bool) ([]netip.Addr, error) {
	if d.err != nil {
		return nil, d.err
	}
	return d.records[host], nil
}

type memConsoleProbe struct {
	err error
}

func (p *memConsoleProbe) WaitForLogin(context.Context, cluster.Host, string, []netip.Addr, func(error)) error {
	return p.err
}

type testHarness struct {
	dir      string
	dialer   *memDialer
	hostKeys *memHostKeys
	ops      *memOps
	secrets  *memSecretStore
	reg      *memRegistry
	dns      *memDNS
	probe    *memConsoleProbe
	orch     *orchestratortest.Fake
	rec      *cluster.Reconciler
}

func syntheticCloudProvider() model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      "blockstore",
		Versioned: true,
		Credentials: []model.StorageCredentialSpec{
			{Name: "token", Prompt: "Blockstore API token", DefaultSecretKey: "BLOCKSTORE_TOKEN", Required: true},
		},
		ProviderOptions: []model.StorageOptionSpec{
			{Name: "endpoint", Kind: model.StorageOptionURL},
		},
		BackendOptions: []model.StorageOptionSpec{
			{Name: "fs", Kind: model.StorageOptionEnum, Allowed: []string{"ext4", "xfs"}, Default: "ext4"},
		},
		Volume: model.VolumeCapabilities{
			Bounds:  model.VolumeSizeBounds{MinUnits: 10, MaxUnits: 10240, UnitRule: model.SizeUnitGiB, DefaultSize: "10Gi"},
			Resize:  model.ResizeOnline,
			Movable: true,
		},
	}
}

func genTestKey(t *testing.T) ssh.PublicKey {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return sshPub
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "prod")
	defs := defaults.Load()
	eng := clusterdir.Engine{Type: defs.Engine.Type, Version: defs.Engine.Version}
	comps := clusterdir.Components{
		Server:      defs.Components.Server,
		Zot:         defs.Components.Zot,
		CertManager: defs.Components.CertManager,
	}
	if _, err := clusterdir.Init(dir, clusterdir.Cluster{
		Ref:        "prod",
		Engine:     eng,
		Components: comps,
	}); err != nil {
		t.Fatal(err)
	}

	h := &testHarness{
		dir: dir,
		dialer: &memDialer{
			hosts: map[string]ssh.PublicKey{
				"root@h1": genTestKey(t),
				"root@h2": genTestKey(t),
			},
			fail: map[string]error{},
		},
		hostKeys: &memHostKeys{},
		ops:      &memOps{expectedRef: "prod"},
		secrets: &memSecretStore{relPath: "secrets/cluster.enc.yaml", values: map[string]string{}},
		reg:     &memRegistry{},
		dns:     &memDNS{records: map[string][]netip.Addr{}},
		probe:   &memConsoleProbe{},
		orch: &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer: true,
				StorageProviders: []model.StorageProviderSpec{
					{Name: "local", BuiltIn: true},
					syntheticCloudProvider(),
				},
			},
		},
	}

	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
			return &preflightOrch{Fake: h.orch}, nil
		},
		Hosts:        h.dialer,
		HostKeys:     h.hostKeys,
		Operations:   h.ops,
		Secrets:      h.secrets,
		Registry:     h.reg,
		ConsoleProbe: h.probe,
		DNS:          h.dns,
		Build: cluster.BuildConfig{
			Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.rec = rec
	return h
}

type preflightOrch struct {
	*orchestratortest.Fake
}

func (p *preflightOrch) Preflight(_ context.Context, host orchestrator.Host, want orchestrator.NodeRequest) (model.Node, error) {
	mh := host.(*memHost)
	priv := netip.MustParseAddr("10.0.0.2")
	pub := netip.MustParseAddr("192.0.2.10")
	if mh.target == "root@h2" {
		priv = netip.MustParseAddr("10.0.0.3")
		pub = netip.MustParseAddr("192.0.2.11")
	}
	if want.PrivateAddress.IsValid() {
		priv = want.PrivateAddress
	}
	return model.Node{
		Name:           want.Name,
		ControlPlane:   want.ControlPlane,
		PrivateAddress: priv,
		PublicAddress:  pub,
		Interface:      "eth0",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, nil
}

func (h *testHarness) bootstrapCP(t *testing.T) {
	t.Helper()
	plan, err := h.rec.PlanChange(t.Context(), h.dir, cluster.NodeAdd{Target: "root@h1"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(NodeAdd): %v", err)
	}
	out, err := h.rec.Apply(t.Context(), plan, nil)
	if err != nil {
		t.Fatalf("Apply(NodeAdd): %v (out=%+v)", err, out)
	}
	if out.ChosenNodeName != "node1" || !out.Committed || !out.Checkpointed {
		t.Fatalf("unexpected CP add outcome: %+v", out)
	}
}

func TestPlanGuardErrors(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	if _, err := h.rec.Apply(t.Context(), nil, nil); !errors.Is(err, cluster.ErrInvalidPlan) {
		t.Fatalf("Apply(nil) = %v, want ErrInvalidPlan", err)
	}
	if _, err := h.rec.Apply(t.Context(), &cluster.Plan{}, nil); !errors.Is(err, cluster.ErrInvalidPlan) {
		t.Fatalf("Apply(zero) = %v, want ErrInvalidPlan", err)
	}

	d, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err != nil {
		t.Fatal(err)
	}
	dryPlan, err := h.rec.Plan(t.Context(), h.dir, nil, cluster.DryRun(true))
	if err != nil {
		t.Fatalf("Plan(DryRun): %v", err)
	}
	if _, err := h.rec.Apply(t.Context(), dryPlan, nil); !errors.Is(err, cluster.ErrDryRunPlan) {
		t.Fatalf("Apply(dryPlan) = %v, want ErrDryRunPlan", err)
	}

	plan, err := h.rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if _, err := h.rec.Apply(t.Context(), plan, nil); err != nil {
		t.Fatalf("first Apply: %v", err)
	}
	if _, err := h.rec.Apply(t.Context(), plan, nil); !errors.Is(err, cluster.ErrPlanAlreadyApplied) {
		t.Fatalf("second Apply = %v, want ErrPlanAlreadyApplied", err)
	}
}

func TestApplyUniformCheckpointingAndPartialFailureOutcome(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	h.bootstrapCP(t)

	h.secrets.exists = true
	h.secrets.raw = []byte("v1")
	h.secrets.values["BLOCKSTORE_TOKEN"] = "tok-123"

	d, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
	sp := syntheticCloudProvider()
	if err := d.SetStorageProvider("blockstore", clusterdir.StorageProviderEdit{
		Credentials: map[string]string{"token": "${secrets.BLOCKSTORE_TOKEN}"},
	}, sp, ""); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(h.dir, "cluster.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	updated := strings.ReplaceAll(string(raw), "token: ${secrets.BLOCKSTORE_TOKEN}", "version: v1.0.0\n      token: ${secrets.BLOCKSTORE_TOKEN}")
	updated += "\nfeatures:\n  metrics_server: true\n"
	if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), []byte(updated), 0o644); err != nil {
		t.Fatal(err)
	}

	plan, err := h.rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if plan.Storage == nil || plan.Features == nil {
		t.Fatalf("expected both Storage and Features planned: storage=%v features=%v", plan.Storage, plan.Features)
	}

	h.orch.Fail("ReconcileFeatures", errors.New("metrics-server failed"))
	commitsBefore := len(h.ops.commits)
	out, err := h.rec.Apply(t.Context(), plan, nil)
	if err == nil || !strings.Contains(err.Error(), "metrics-server failed") {
		t.Fatalf("Apply err = %v, want metrics-server failed", err)
	}
	if !out.Checkpointed || out.Committed {
		t.Fatalf("partial outcome Checkpointed=%v Committed=%v, want true/false", out.Checkpointed, out.Committed)
	}
	if out.Failed == nil || out.Failed.Stage != cluster.StageFeatures {
		t.Fatalf("Failed = %+v, want StageFeatures", out.Failed)
	}
	if len(out.Applied) == 0 || out.Applied[0].Stage != cluster.StageStorage || !out.Applied[0].Checkpointed {
		t.Fatalf("Applied = %+v, want StageStorage checkpointed", out.Applied)
	}
	if len(h.ops.commits) != commitsBefore {
		t.Fatalf("commits advanced on partial failure: got %d, want %d", len(h.ops.commits), commitsBefore)
	}
	if _, err := os.Stat(filepath.Join(h.dir, "cluster.state.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected cluster.state.yaml created: %v", err)
	}
}

func TestDetectDriftUnifiedCoverage(t *testing.T) {
	t.Parallel()
	d := cluster.DetectDrift(cluster.DriftInput{
		Desired: clusterdir.Cluster{
			Ref:        "prod",
			Engine:     clusterdir.Engine{Type: "eng", Version: "v2"},
			Domain:     "new.example.com",
			Features:   clusterdir.Features{MetricsServer: true},
			Components: clusterdir.Components{Server: "v0.2.0", Zot: "v2.2.0"},
			Nodes: map[string]clusterdir.DeclaredNode{
				"node1": {Target: "root@h1-new", ControlPlane: true},
				"node2": {Target: "root@h2"},
			},
		},
		State: cluster.State{
			Engine:     clusterdir.Engine{Type: "eng", Version: "v1"},
			Components: clusterdir.Components{Server: "v0.1.0", Zot: "v2.1.0"},
			Nodes: []cluster.Node{
				{Name: "node1", Target: "root@h1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64"},
				{Name: "old", Target: "root@old", PrivateAddress: netip.MustParseAddr("10.0.0.9"), Architecture: "amd64"},
			},
		},
		HasState: true,
		Live: model.ClusterState{
			Domain:   "old.example.com",
			Features: model.ClusterFeatures{MetricsServer: false},
		},
		LiveNodes: []model.NodeState{
			{Name: "node1", ControlPlane: true, Version: "v1", Address: "10.0.0.2", Architecture: "amd64"},
			{Name: "stray", Version: "v1", Address: "10.0.0.8", Architecture: "arm64"},
		},
		HasLive: true,
	})

	wantKinds := []cluster.DriftKind{
		cluster.DriftNodeEngineVersion,
		cluster.DriftMissingOnCluster,
		cluster.DriftMissingInDir,
		cluster.DriftEngineMismatch,
		cluster.DriftComponentImmutable,
		cluster.DriftComponentDesiredDiff,
		cluster.DriftNodeTargetChanged,
		cluster.DriftNodeDeclaredUnprovisioned,
		cluster.DriftNodeRemovedFromDesired,
		cluster.DriftFeatureEnabledNotActive,
		cluster.DriftDomainMismatch,
	}
	gotKinds := make([]cluster.DriftKind, len(d.Items))
	for i, it := range d.Items {
		gotKinds[i] = it.Kind
	}
	for _, want := range wantKinds {
		if !slices.Contains(gotKinds, want) {
			t.Errorf("DetectDrift missing kind %v in %v", want, gotKinds)
		}
	}
}

func TestAddControlPlaneFailureCancelsConcurrentRegistryAndRollsBack(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	regCanceled := make(chan struct{})
	h.reg.installFn = func(ctx context.Context) error {
		<-ctx.Done()
		close(regCanceled)
		return ctx.Err()
	}

	failAdd := &failingAddOrch{preflightOrch: &preflightOrch{Fake: h.orch}}
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
			return failAdd, nil
		},
		Hosts:        h.dialer,
		Operations:   h.ops,
		Secrets:      h.secrets,
		Registry:     h.reg,
		ConsoleProbe: h.probe,
		DNS:          h.dns,
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
	})
	if err != nil {
		t.Fatal(err)
	}

	plan, err := rec.PlanChange(t.Context(), h.dir, cluster.NodeAdd{Target: "root@h1"}, nil)
	if err != nil {
		t.Fatalf("PlanChange: %v", err)
	}
	_, err = rec.Apply(t.Context(), plan, nil)
	if err == nil || !strings.Contains(err.Error(), "engine start failed") {
		t.Fatalf("Apply err = %v, want engine start failed", err)
	}
	select {
	case <-regCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent registry install was not canceled when AddNode failed")
	}
	if h.reg.uninstalled.Load() != 1 || h.ops.clearedGen.Load() != 1 {
		t.Errorf("rollback uninstall=%d clearGen=%d, want 1/1", h.reg.uninstalled.Load(), h.ops.clearedGen.Load())
	}
}

type failingAddOrch struct {
	*preflightOrch
}

func (f *failingAddOrch) AddNode(_ context.Context, _ orchestrator.Host, _ model.Node, tell func(orchestrator.Progress)) error {
	tell(orchestrator.Progress{Step: orchestrator.Installing})
	tell(orchestrator.Progress{Step: orchestrator.Starting})
	return errors.New("engine start failed")
}

func TestOperationLockLossMidApplyReturnsCheckpointedOutcome(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	h.bootstrapCP(t)

	h.secrets.exists = true
	h.secrets.raw = []byte("v1")
	h.secrets.values["BLOCKSTORE_TOKEN"] = "tok-1"
	h.ops.lockLost = make(chan struct{})
	raw, err := os.ReadFile(filepath.Join(h.dir, "cluster.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), append(raw, []byte("\nfeatures:\n  metrics_server: true\nstorage:\n  providers:\n    blockstore:\n      version: v1.0.0\n      token: ${secrets.BLOCKSTORE_TOKEN}\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, err := h.rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}

	lockOrch := &dropLockOnFeaturesOrch{preflightOrch: &preflightOrch{Fake: h.orch}, lockLost: h.ops.lockLost}
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) { return lockOrch, nil },
		Hosts:        h.dialer,
		HostKeys:     h.hostKeys,
		Operations:   h.ops,
		Secrets:      h.secrets,
		Registry:     h.reg,
		ConsoleProbe: h.probe,
		DNS:          h.dns,
		Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
	})
	if err != nil {
		t.Fatal(err)
	}

	out, err := rec.Apply(t.Context(), plan, nil)
	if !errors.Is(err, orchestrator.ErrLockLost) {
		t.Fatalf("Apply err = %v, want ErrLockLost", err)
	}
	if !out.Checkpointed || out.Committed {
		t.Fatalf("Checkpointed=%v Committed=%v, want true/false", out.Checkpointed, out.Committed)
	}
	if len(out.Applied) == 0 || out.Applied[0].Stage != cluster.StageStorage || !out.Applied[0].Checkpointed {
		t.Fatalf("Applied = %+v, want StageStorage checkpointed", out.Applied)
	}
	if out.Failed == nil || out.Failed.Stage != cluster.StageFeatures {
		t.Fatalf("Failed = %+v, want StageFeatures", out.Failed)
	}
}

type dropLockOnFeaturesOrch struct {
	*preflightOrch
	lockLost chan struct{}
}

func (d *dropLockOnFeaturesOrch) ReconcileFeatures(ctx context.Context, want model.ClusterFeatures, tell func(orchestrator.Progress)) error {
	close(d.lockLost)
	<-ctx.Done()
	return context.Cause(ctx)
}

type orderReleaseFetcher struct {
	onFetch func() (string, func(), error)
}

func (f orderReleaseFetcher) FetchConsole(_ context.Context, _, _ string, _ func(int64, int64)) (string, func(), error) {
	return f.onFetch()
}

func TestConsoleTarballDownloadsBeforeLockAndCleansUpOnBeginFailure(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	if err := os.WriteFile(filepath.Join(h.dir, clusterdir.FileName), []byte(`version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
nodes:
  node1:
    control_plane: true
    target: root@h1
`), 0o644); err != nil {
		t.Fatal(err)
	}

	var events []string
	cleaned := false
	beginCalls := 0
	h.ops.onBegin = func() error {
		beginCalls++
		events = append(events, "begin")
		return errors.New("operation lock busy")
	}
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
			return &preflightOrch{Fake: h.orch}, nil
		},
		Hosts:      h.dialer,
		Operations: h.ops,
		Secrets:    h.secrets,
		Registry:   h.reg,
		Release: orderReleaseFetcher{onFetch: func() (string, func(), error) {
			if beginCalls != 0 {
				t.Errorf("FetchConsole called after Operations.Begin (%d calls)", beginCalls)
			}
			events = append(events, "fetch")
			return "/tmp/fake-console.tar", func() { cleaned = true }, nil
		}},
		Build: cluster.BuildConfig{
			Info:          buildinfo.Info{Channel: buildinfo.ChannelEdge, Commit: "abcdef123456", Release: true},
			ReleaseURL:    "https://example.test/edge",
			ReleaseURLSet: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	_, err = rec.Apply(t.Context(), plan, nil)
	if err == nil || !strings.Contains(err.Error(), "operation lock busy") {
		t.Fatalf("Apply = %v, want operation lock busy", err)
	}
	if !slices.Equal(events, []string{"fetch", "begin"}) {
		t.Fatalf("events = %v, want [fetch begin]", events)
	}
	if !cleaned {
		t.Fatal("console tarball cleanup did not run when Operations.Begin failed")
	}

	canceled, cancel := context.WithCancelCause(t.Context())
	wantCancel := errors.New("interrupted")
	cancel(wantCancel)
	plan2, err := rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan2: %v", err)
	}
	fetchBeforeCancelCalls := len(events)
	var canceledEvents []cluster.Event
	_, err = rec.Apply(canceled, plan2, func(e cluster.Event) { canceledEvents = append(canceledEvents, e) })
	if !errors.Is(err, wantCancel) {
		t.Fatalf("Apply(canceled) = %v, want %v", err, wantCancel)
	}
	if len(events) != fetchBeforeCancelCalls || len(canceledEvents) != 0 {
		t.Fatalf("Apply(canceled) fetched or emitted events: fetches=%d events=%+v", len(events)-fetchBeforeCancelCalls, canceledEvents)
	}
}

func TestConsoleTarballUpgradeDownloadsBeforeLockAndRefusesCPArchDrift(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	if err := os.WriteFile(filepath.Join(h.dir, clusterdir.FileName), []byte(`version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
nodes:
  node1:
    control_plane: true
    target: root@h1
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := h.hostKeys.Save(hostkeys.ControlPlanePin{
		Ref:            "prod",
		NodeName:       "node1",
		Target:         "root@h1",
		HostKey:        hostkeys.MarshalPublicKey(h.dialer.hosts["root@h1"]),
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
	}); err != nil {
		t.Fatal(err)
	}

	if err := h.orch.AddNode(t.Context(), nil, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Architecture:   "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := h.orch.RunConsole(t.Context(), model.ConsoleSpec{
		Version: "edge-000000000000",
		Image:   "moostack.local/moostack-system/console@sha256:0000000000000000000000000000000000000000000000000000000000000000",
	}, []netip.Addr{netip.MustParseAddr("10.0.0.2")}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	srv := &fakeNodeServer{
		hasState: true,
		state: cluster.State{
			Engine:     clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
			Components: clusterdir.Components{Server: "edge-abcdef1", Zot: "2.1.15", CertManager: "v1.20.2"},
			Nodes: []cluster.Node{{
				Name:           "node1",
				Target:         "root@h1",
				ControlPlane:   true,
				PrivateAddress: netip.MustParseAddr("10.0.0.2"),
				Architecture:   "amd64",
				HostKey:        h.dialer.hosts["root@h1"],
			}},
		},
	}

	cleaned := 0
	var order []string
	h.ops.onBegin = func() error {
		order = append(order, "begin")
		srv.mu.Lock()
		srv.state.Nodes[0].Architecture = "arm64"
		srv.mu.Unlock()
		return nil
	}
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
			return &preflightOrch{Fake: h.orch}, nil
		},
		Hosts:      h.dialer,
		HostKeys:   h.hostKeys,
		Operations: h.ops,
		Secrets:    h.secrets,
		Registry:   h.reg,
		NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
			return srv, func() {}, nil
		},
		Release: orderReleaseFetcher{onFetch: func() (string, func(), error) {
			order = append(order, "fetch")
			return "/tmp/fake-console-upgrade.tar", func() { cleaned++ }, nil
		}},
		Build: cluster.BuildConfig{
			Info:          buildinfo.Info{Channel: buildinfo.ChannelEdge, Commit: "abcdef123456", Release: true},
			ReleaseURL:    "https://example.test/edge",
			ReleaseURLSet: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if plan.Console == nil {
		t.Fatal("expected Console upgrade in plan")
	}
	_, err = rec.Apply(t.Context(), plan, nil)
	if err == nil || !strings.Contains(err.Error(), "control plane changed") {
		t.Fatalf("Apply with CP arch drift = %v, want control plane changed refusal", err)
	}
	if !slices.Equal(order, []string{"fetch", "begin"}) {
		t.Fatalf("order = %v, want [fetch begin]", order)
	}
	if cleaned != 1 {
		t.Fatalf("cleaned = %d, want 1", cleaned)
	}
}

func TestPlanAndApplyBackfillAppExecAccessAndTeardownGuard(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	if err := os.WriteFile(filepath.Join(h.dir, clusterdir.FileName), []byte(`version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
nodes:
  node1:
    control_plane: true
    target: root@h1
`), 0o644); err != nil {
		t.Fatal(err)
	}
	defs := defaults.Load()
	if err := h.hostKeys.Save(hostkeys.ControlPlanePin{
		Ref:            "prod",
		NodeName:       "node1",
		Target:         "root@h1",
		HostKey:        hostkeys.MarshalPublicKey(h.dialer.hosts["root@h1"]),
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.orch.AddNode(t.Context(), nil, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Architecture:   "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := h.orch.RunConsole(t.Context(), model.ConsoleSpec{
		Version: defs.Components.Server,
		Image:   "ghcr.io/moostackhq/server:" + defs.Components.Server,
	}, []netip.Addr{netip.MustParseAddr("10.0.0.2")}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	h.orch.SetAppExecAccessIncomplete(true)

	rec := h.rec
	plan, err := rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if !plan.BackfillAppExec || plan.IsNoOp() {
		t.Fatalf("plan BackfillAppExec=%v IsNoOp=%v, want true/false", plan.BackfillAppExec, plan.IsNoOp())
	}

	teardownPlan, err := rec.PlanChange(t.Context(), h.dir, cluster.NodeRemove{Name: "node1"}, nil)
	if err != nil {
		t.Fatalf("Plan(NodeRemove): %v", err)
	}
	if teardownPlan.BackfillAppExec {
		t.Errorf("teardown plan unexpectedly set BackfillAppExec = true")
	}

	outcome, err := rec.Apply(t.Context(), plan, nil)
	if err != nil {
		t.Fatalf("Apply(backfill): %v", err)
	}
	if len(outcome.Applied) == 0 {
		t.Errorf("Apply(backfill) recorded zero applied stages")
	}

	plan2, err := rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("second Plan: %v", err)
	}
	if plan2.BackfillAppExec || !plan2.IsNoOp() {
		t.Errorf("second Plan BackfillAppExec=%v IsNoOp=%v, want false/true", plan2.BackfillAppExec, plan2.IsNoOp())
	}
}
