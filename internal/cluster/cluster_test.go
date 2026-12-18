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
	"maps"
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
	mu          sync.Mutex
	dirty       []string
	hasRemote   bool
	expectedRef string
	head        *clusterdir.Cluster
	onBegin     func() error
	lockLost    chan struct{}
	commits     []string
	commitPaths [][]string
	commitErr   error
	pushErr     error
	clearedGen  atomic.Int32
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

func (o *memOps) Begin(ctx context.Context, dir string, _ cluster.LockTarget) (cluster.Transaction, error) {
	o.mu.Lock()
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

func (t *memTx) Commit(_ context.Context, message string, _ cluster.Host, paths []string) (cluster.CommitResult, error) {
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

func (s *memSecretStore) PrepareCreate(string, string) (cluster.SecretStoreCreator, error) {
	return &memSecretCreator{parent: s}, nil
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

func (u *memUnlockedStore) Put(key, value string) error {
	u.parent.mu.Lock()
	defer u.parent.mu.Unlock()
	if u.parent.values == nil {
		u.parent.values = map[string]string{}
	}
	u.parent.values[key] = value
	return nil
}

func (u *memUnlockedStore) Save() error {
	u.parent.mu.Lock()
	defer u.parent.mu.Unlock()
	if u.parent.saveErr != nil {
		return u.parent.saveErr
	}
	u.parent.exists = true
	u.parent.raw = append(u.parent.raw, '!')
	return nil
}

type memSecretCreator struct {
	parent *memSecretStore
}

func (c *memSecretCreator) CreateAndSave(_ string, entries map[string]string) (string, error) {
	c.parent.mu.Lock()
	defer c.parent.mu.Unlock()
	if c.parent.createErr != nil {
		return "", c.parent.createErr
	}
	c.parent.createRuns++
	c.parent.exists = true
	if c.parent.values == nil {
		c.parent.values = map[string]string{}
	}
	maps.Copy(c.parent.values, entries)
	c.parent.raw = []byte("created")
	rel := c.parent.relPath
	if rel == "" {
		rel = "secrets/cluster.enc.yaml"
	}
	return rel, nil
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
func (r *memRegistry) PushConsole(context.Context, cluster.Host, clusterdir.Node, string, func(int64, int64)) (string, string, error) {
	return "sha256:deadbeef", "registry.internal:5000/moostack-system/console@sha256:deadbeef", nil
}
func (r *memRegistry) TagConsoleLive(context.Context, cluster.Host, clusterdir.Node, string) error {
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
func (s *memRegistrySetup) Install(ctx context.Context, _ cluster.Host, _ clusterdir.Node, _ string) error {
	s.parent.installCalled.Add(1)
	if s.parent.installFn != nil {
		return s.parent.installFn(ctx)
	}
	return nil
}
func (s *memRegistrySetup) PushConsole(ctx context.Context, cp cluster.Host, n clusterdir.Node, tar string, p func(int64, int64)) (string, string, error) {
	return s.parent.PushConsole(ctx, cp, n, tar, p)
}
func (s *memRegistrySetup) TagConsoleLive(ctx context.Context, cp cluster.Host, n clusterdir.Node, d string) error {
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
	dir     string
	dialer  *memDialer
	ops     *memOps
	secrets *memSecretStore
	reg     *memRegistry
	dns     *memDNS
	probe   *memConsoleProbe
	orch    *orchestratortest.Fake
	rec     *cluster.Reconciler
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
		ops:     &memOps{expectedRef: "prod"},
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

	dAfter, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
	st, ok, err := dAfter.State()
	if err != nil || !ok {
		t.Fatalf("State after partial apply: ok=%v err=%v", ok, err)
	}
	if st.Storage["blockstore"] != "v1.0.0" {
		t.Errorf("state.Storage[blockstore] = %q, want v1.0.0 checkpointed", st.Storage["blockstore"])
	}
}

func TestStorageSetResolveCredentialLazyCreateAndTOCTOU(t *testing.T) {
	t.Parallel()
	t.Run("ResolveCredential callback and lazy secret store creation inside Apply", func(t *testing.T) {
		h := newTestHarness(t)
		h.bootstrapCP(t)

		d, err := clusterdir.Open(h.dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.UpdateState(func(s *clusterdir.State) error {
			s.Storage = map[string]string{"blockstore": "v1.2.3"}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		var queried []cluster.CredentialQuery
		plan, err := h.rec.PlanChange(t.Context(), h.dir, cluster.StorageSet{
			Provider:           "blockstore",
			BackendOptions:     map[string]string{"fs": "xfs"},
			BackendOptionsSet:  map[string]bool{"fs": true},
			MakeDefault:        true,
			Credentials:        map[string]cluster.CredentialInput{"token": {}},
			ResolveCredential: func(_ context.Context, q cluster.CredentialQuery) (string, bool, error) {
				queried = append(queried, q)
				return "secret-tok-1", false, nil
			},
		}, nil)
		if err != nil {
			t.Fatalf("PlanChange(StorageSet): %v", err)
		}
		if len(queried) != 1 || queried[0].HasExisting || queried[0].SecretKey != "BLOCKSTORE_TOKEN" {
			t.Fatalf("unexpected credential queries: %+v", queried)
		}
		if h.secrets.createRuns != 0 {
			t.Fatalf("PlanChange mutated secret store (createRuns=%d)", h.secrets.createRuns)
		}
		if plan.Storage == nil || !plan.Storage.WillCreateStore {
			t.Fatalf("plan.Storage = %+v, want WillCreateStore=true", plan.Storage)
		}

		out, err := h.rec.Apply(t.Context(), plan, nil)
		if err != nil {
			t.Fatalf("Apply(StorageSet): %v", err)
		}
		if !out.CreatedSecretStore || h.secrets.createRuns != 1 || h.secrets.values["BLOCKSTORE_TOKEN"] != "secret-tok-1" {
			t.Fatalf("secret store not created cleanly: out=%+v createRuns=%d vals=%v", out, h.secrets.createRuns, h.secrets.values)
		}
		lastPaths := h.ops.commitPaths[len(h.ops.commitPaths)-1]
		if !slices.Contains(lastPaths, "secrets/cluster.enc.yaml") {
			t.Errorf("commit paths %v missing secrets/cluster.enc.yaml", lastPaths)
		}
	})

	t.Run("TOCTOU rejects concurrent secret store modification before mutation", func(t *testing.T) {
		h := newTestHarness(t)
		h.bootstrapCP(t)
		h.secrets.exists = true
		h.secrets.raw = []byte("ciphertext-v1")
		h.secrets.values["BLOCKSTORE_TOKEN"] = "old-token"

		d, err := clusterdir.Open(h.dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.UpdateState(func(s *clusterdir.State) error {
			s.Storage = map[string]string{"blockstore": "v1.2.3"}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		plan, err := h.rec.PlanChange(t.Context(), h.dir, cluster.StorageSet{
			Provider:    "blockstore",
			Credentials: map[string]cluster.CredentialInput{"token": {Provided: true, Value: "new-token"}},
		}, nil)
		if err != nil {
			t.Fatalf("PlanChange: %v", err)
		}

		h.ops.onBegin = func() error {
			h.secrets.mu.Lock()
			h.secrets.raw = []byte("ciphertext-v2")
			h.secrets.mu.Unlock()
			return nil
		}
		_, err = h.rec.Apply(t.Context(), plan, nil)
		var cc *cluster.ConcurrentChangeError
		if !errors.As(err, &cc) || cc.Subject != "secrets" {
			t.Fatalf("Apply err = %v, want ConcurrentChangeError(secrets)", err)
		}
	})
}

func TestDomainSetDriftGatingAndRollback(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	h.bootstrapCP(t)
	h.dns.records["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}

	plan, err := h.rec.PlanChange(t.Context(), h.dir, cluster.DomainSet{Domain: "c1.example.com"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(DomainSet): %v", err)
	}

	h.probe.err = errors.New("certificate mismatch")
	if _, err := h.rec.Apply(t.Context(), plan, nil); err == nil || !strings.Contains(err.Error(), "certificate mismatch") {
		t.Fatalf("Apply err = %v, want certificate mismatch", err)
	}
	live, err := h.orch.ClusterState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if live.Domain != "" {
		t.Errorf("live domain = %q after rollback, want empty", live.Domain)
	}

	h.probe.err = nil
	if err := h.orch.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.9.0"}, nil); err != nil {
		t.Fatal(err)
	}
	plan2, err := h.rec.PlanChange(t.Context(), h.dir, cluster.DomainSet{Domain: "c1.example.com"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(DomainSet #2): %v", err)
	}
	_, err = h.rec.Apply(t.Context(), plan2, nil)
	var driftErr *cluster.DriftError
	if !errors.As(err, &driftErr) {
		t.Fatalf("Apply err = %v, want *cluster.DriftError", err)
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
		State: clusterdir.State{
			Engine:     clusterdir.Engine{Type: "eng", Version: "v1"},
			Components: clusterdir.Components{Server: "v0.1.0", Zot: "v2.1.0"},
			Nodes: []clusterdir.Node{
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
		Generation: cluster.GenerationStatus{
			Checked:       true,
			AppliedCommit: "abababababababababababababababababababab",
			ValidCommit:   true,
			IsAncestor:    false,
		},
	})

	wantKinds := []cluster.DriftKind{
		cluster.DriftGenerationBehind,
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

func TestStorageSetPartialFailureCheckpointsStateAndRemoveGuardsInUse(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	h.bootstrapCP(t)

	raw, err := os.ReadFile(filepath.Join(h.dir, "cluster.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	h.secrets.exists = true
	h.secrets.raw = []byte("v1")
	h.secrets.values["BLOCKSTORE_TOKEN"] = "tok-old"
	if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), append(raw, []byte("\nstorage:\n  providers:\n    blockstore:\n      version: v1.0.0\n      token: ${secrets.BLOCKSTORE_TOKEN}\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	p0, err := h.rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if _, err := h.rec.Apply(t.Context(), p0, nil); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	p1, err := h.rec.PlanChange(t.Context(), h.dir, cluster.StorageSet{
		Provider:    "blockstore",
		Credentials: map[string]cluster.CredentialInput{"token": {Provided: true, Value: "tok-new"}},
	}, nil)
	if err != nil {
		t.Fatalf("PlanChange(StorageSet): %v", err)
	}
	h.secrets.saveErr = errors.New("disk full")
	out, err := h.rec.Apply(t.Context(), p1, nil)
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("Apply err = %v, want disk full", err)
	}
	if out.Failed == nil || out.Failed.Stage != cluster.StagePersistConfig {
		t.Fatalf("Failed = %+v, want StagePersistConfig", out.Failed)
	}
	if len(out.Applied) == 0 || out.Applied[0].Stage != cluster.StageStorage {
		t.Fatalf("Applied = %+v, want StageStorage recorded before PersistConfig failure", out.Applied)
	}
	h.secrets.saveErr = nil

	noopProgress := func(orchestrator.Progress) {}
	if err := h.orch.Deploy(t.Context(), model.App{
		Project:     "acme",
		Environment: "main",
		Name:        "db",
		Containers:  []model.Container{{Name: "pg", Image: "postgres:16", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
		VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "blockstore", SizeRaw: "10Gi", SizeBytes: 10 << 30}},
	}, noopProgress); err != nil {
		t.Fatalf("Deploy app with volume: %v", err)
	}
	_, err = h.rec.PlanChange(t.Context(), h.dir, cluster.StorageRemove{Name: "blockstore"}, nil)
	var inUse *cluster.StorageInUseError
	if !errors.As(err, &inUse) {
		t.Fatalf("PlanChange(StorageRemove in-use) err = %v, want *StorageInUseError", err)
	}

	if err := h.orch.Remove(t.Context(), model.AppRef{Project: "acme", Environment: "main", Name: "db"}, noopProgress); err != nil {
		t.Fatalf("Remove app: %v", err)
	}
	pRm, err := h.rec.PlanChange(t.Context(), h.dir, cluster.StorageRemove{Name: "blockstore"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(StorageRemove): %v", err)
	}
	rmOut, err := h.rec.Apply(t.Context(), pRm, nil)
	if err != nil {
		t.Fatalf("Apply(StorageRemove): %v", err)
	}
	if !slices.Contains(rmOut.LeftoverSecrets, "BLOCKSTORE_TOKEN") {
		t.Errorf("LeftoverSecrets = %v, want BLOCKSTORE_TOKEN", rmOut.LeftoverSecrets)
	}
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

func TestStorageDefaultAllowNotReadyOnLocal(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	h.bootstrapCP(t)

	raw, err := os.ReadFile(filepath.Join(h.dir, "cluster.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	h.secrets.exists = true
	h.secrets.raw = []byte("v1")
	h.secrets.values["BLOCKSTORE_TOKEN"] = "tok-1"
	if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), append(raw, []byte("\nstorage:\n  default: blockstore\n  providers:\n    blockstore:\n      version: v1.0.0\n      token: ${secrets.BLOCKSTORE_TOKEN}\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	p0, err := h.rec.Plan(t.Context(), h.dir, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if _, err := h.rec.Apply(t.Context(), p0, nil); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	unready := &notReadyStorageOrch{preflightOrch: &preflightOrch{Fake: h.orch}, provider: "blockstore"}
	rec, err := cluster.New(cluster.Deps{
		Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) { return unready, nil },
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

	_, err = rec.PlanChange(t.Context(), h.dir, cluster.StorageDefault{Backend: "blockstore"}, nil)
	var driftErr *cluster.DriftError
	if !errors.As(err, &driftErr) {
		t.Fatalf("PlanChange(StorageDefault non-local while unready) err = %v, want *DriftError", err)
	}

	pLocal, err := rec.PlanChange(t.Context(), h.dir, cluster.StorageDefault{Backend: "local"}, nil)
	if err != nil {
		t.Fatalf("PlanChange(StorageDefault local while unready): %v", err)
	}
	if pLocal.Storage == nil || pLocal.Storage.DefaultFrom != "blockstore" || pLocal.Storage.DefaultTo != "local" {
		t.Fatalf("Storage plan = %+v, want blockstore -> local", pLocal.Storage)
	}
	out, err := rec.Apply(t.Context(), pLocal, nil)
	if err != nil {
		t.Fatalf("Apply(StorageDefault local): %v", err)
	}
	if !out.Committed {
		t.Errorf("Committed = false, want true")
	}
	d, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := d.Cluster.Storage.EffectiveDefault(); got != "local" {
		t.Errorf("effective default after switch = %q, want local", got)
	}
}

type notReadyStorageOrch struct {
	*preflightOrch
	provider string
}

func (n *notReadyStorageOrch) ClusterState(ctx context.Context) (model.ClusterState, error) {
	st, err := n.preflightOrch.ClusterState(ctx)
	if err != nil {
		return st, err
	}
	for i := range st.Storage {
		if st.Storage[i].Name == n.provider {
			st.Storage[i].Ready = false
		}
	}
	return st, nil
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
	d, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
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
	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Engine = clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}
		s.Components = clusterdir.Components{Server: "edge-abcdef1", Zot: "2.1.15", CertManager: "v1.20.2"}
		s.Nodes = []clusterdir.Node{{
			Name:           "node1",
			Target:         "root@h1",
			ControlPlane:   true,
			PrivateAddress: netip.MustParseAddr("10.0.0.2"),
			Architecture:   "amd64",
			HostKey:        h.dialer.hosts["root@h1"],
		}}
		return nil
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

	cleaned := 0
	var order []string
	h.ops.onBegin = func() error {
		order = append(order, "begin")
		d2, err := clusterdir.Open(h.dir)
		if err != nil {
			return err
		}
		return d2.UpdateState(func(s *clusterdir.State) error {
			s.Nodes[0].Architecture = "arm64"
			return nil
		})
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
	d, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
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
	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Engine = clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}
		s.Components = clusterdir.Components{Server: defs.Components.Server, Zot: defs.Components.Zot, CertManager: defs.Components.CertManager}
		s.Nodes = []clusterdir.Node{{
			Name:           "node1",
			Target:         "root@h1",
			ControlPlane:   true,
			PrivateAddress: netip.MustParseAddr("10.0.0.2"),
			Architecture:   "amd64",
			HostKey:        h.dialer.hosts["root@h1"],
		}}
		return nil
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
