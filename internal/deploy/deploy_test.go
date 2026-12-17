package deploy_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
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

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
)

func TestDeployPackageIsSelfContainedAndProductFree(t *testing.T) {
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
		"github.com/moostackhq/moostack/internal/buildx",
		"github.com/moostackhq/moostack/internal/cluster",
	}
	forbiddenTerms := []string{
		"k3s", "k8s", "kube", "kubectl", "kubernetes",
		"docker",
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
				if p == bad || strings.HasPrefix(p, bad+"/") {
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

type memLock struct {
	done   chan struct{}
	once   sync.Once
	closed atomic.Bool
}

func newMemLock() *memLock {
	return &memLock{done: make(chan struct{})}
}

func (l *memLock) Done() <-chan struct{} { return l.done }

func (l *memLock) Close() error {
	l.once.Do(func() {
		l.closed.Store(true)
		close(l.done)
	})
	return nil
}

type memHost struct {
	mu      sync.Mutex
	target  string
	key     ssh.PublicKey
	files   map[string]string
	runErr  map[string]error
	lockErr error
	lock    *memLock
	onLock  func(l *memLock)
	closed  atomic.Bool
}

var errHostClosed = errors.New("host closed")

func (h *memHost) Run(ctx context.Context, cmd string, _ io.Reader) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	if h.closed.Load() {
		return "", errHostClosed
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err, ok := h.runErr[cmd]; ok {
		return "", err
	}
	if path, ok := strings.CutPrefix(cmd, "cat "); ok {
		if data, exists := h.files[path]; exists {
			return data, nil
		}
		return "", fmt.Errorf("exit 1: %s: No such file or directory", path)
	}
	return "", nil
}

func (h *memHost) RunStoppable(ctx context.Context, _ string) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	if h.closed.Load() {
		return "", errHostClosed
	}
	return "", nil
}

func (h *memHost) Upload(ctx context.Context, _ string, _ io.Reader, _ fs.FileMode) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if h.closed.Load() {
		return errHostClosed
	}
	return nil
}

func (h *memHost) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if h.closed.Load() {
		return nil, errHostClosed
	}
	return nil, errors.New("unused in memHost")
}

func (h *memHost) Lock(ctx context.Context) (deploy.Lock, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if h.closed.Load() {
		return nil, errHostClosed
	}
	h.mu.Lock()
	err := h.lockErr
	onLock := h.onLock
	if err == nil && h.lock != nil && !h.lock.closed.Load() {
		h.mu.Unlock()
		return nil, errors.New("another mooctl operation is running on this cluster; wait for it to finish")
	}
	l := newMemLock()
	if err == nil {
		h.lock = l
	}
	h.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if onLock != nil {
		onLock(l)
	}
	return l, nil
}

func (h *memHost) Close() error {
	h.closed.Store(true)
	return nil
}

type memDialer struct {
	mu      sync.Mutex
	dials   int
	hosts   map[string]*memHost
	failErr error
}

func (d *memDialer) Dial(ctx context.Context, target string, pinnedKey ssh.PublicKey) (deploy.Host, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dials++
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if d.failErr != nil {
		return nil, d.failErr
	}
	if h, ok := d.hosts[target]; ok {
		if pinnedKey != nil && h.key != nil && !bytes.Equal(pinnedKey.Marshal(), h.key.Marshal()) {
			return nil, errors.New("SSH host key mismatch")
		}
		if h.closed.Load() {
			fresh := &memHost{
				target:  h.target,
				key:     h.key,
				files:   h.files,
				runErr:  h.runErr,
				lockErr: h.lockErr,
				onLock:  h.onLock,
			}
			d.hosts[target] = fresh
			return fresh, nil
		}
		return h, nil
	}
	h := &memHost{target: target, key: pinnedKey}
	if d.hosts == nil {
		d.hosts = map[string]*memHost{}
	}
	d.hosts[target] = h
	return h, nil
}

type memSync struct {
	mu    sync.Mutex
	calls int
	fn    func(ctx context.Context, dir string, call int) error
}

func (s *memSync) Sync(ctx context.Context, dir string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	s.mu.Lock()
	s.calls++
	call := s.calls
	fn := s.fn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, dir, call)
	}
	return nil
}

type memUnlockedStore struct {
	values map[string]string
	getErr map[string]error
}

func (u *memUnlockedStore) Get(key string) (string, bool, error) {
	if err, ok := u.getErr[key]; ok {
		return "", false, err
	}
	v, ok := u.values[key]
	return v, ok, nil
}

type memSecretStore struct {
	validateErr error
	unlockErr   error
	unlockCalls int
	stores      map[string]*memUnlockedStore
}

func (s *memSecretStore) ValidateKeyOptions() error {
	return s.validateErr
}

func (s *memSecretStore) Unlock(path string) (deploy.UnlockedSecretStore, error) {
	s.unlockCalls++
	if s.unlockErr != nil {
		return nil, s.unlockErr
	}
	if st, ok := s.stores[path]; ok {
		return st, nil
	}
	return nil, os.ErrNotExist
}

type memRegistrySession struct {
	mu           sync.Mutex
	pushed       []registry.Pushed
	pushCalls    []string
	tagCalls     []string
	removeCalls  [][]registry.Pushed
	pushErr      error
	tagErr       error
	pushedErr    error
	removeErr    error
	onPush       func(ctx context.Context, repo string) error
	onTag        func(ctx context.Context, repo, digest string) error
	onPushedCall func(call int)
	pushedCalls  int
}

func (s *memRegistrySession) Push(ctx context.Context, repo string, _ map[string]string, progress func(complete, total int64)) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	s.mu.Lock()
	s.pushCalls = append(s.pushCalls, repo)
	onPush := s.onPush
	pushErr := s.pushErr
	s.mu.Unlock()
	if onPush != nil {
		if err := onPush(ctx, repo); err != nil {
			return "", err
		}
	}
	if progress != nil {
		progress(50, 100)
		progress(100, 100)
	}
	if pushErr != nil {
		return "", pushErr
	}
	sum := sha256.Sum256([]byte(repo))
	digest := hex.EncodeToString(sum[:])
	s.mu.Lock()
	s.pushed = append(s.pushed, registry.Pushed{Repository: repo, Tag: digest})
	s.mu.Unlock()
	return digest, nil
}

func (s *memRegistrySession) TagLive(ctx context.Context, repo, digest string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	s.mu.Lock()
	s.tagCalls = append(s.tagCalls, repo+"@"+digest)
	onTag := s.onTag
	tagErr := s.tagErr
	s.mu.Unlock()
	if onTag != nil {
		if err := onTag(ctx, repo, digest); err != nil {
			return err
		}
	}
	if tagErr != nil {
		return tagErr
	}
	s.mu.Lock()
	s.pushed = append(s.pushed, registry.Pushed{Repository: repo, Tag: registry.LiveTag})
	s.mu.Unlock()
	return nil
}

func (s *memRegistrySession) PushedUnder(ctx context.Context, prefix string) ([]registry.Pushed, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	s.mu.Lock()
	s.pushedCalls++
	call := s.pushedCalls
	cb := s.onPushedCall
	s.mu.Unlock()
	if cb != nil {
		cb(call)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pushedErr != nil {
		return nil, s.pushedErr
	}
	var out []registry.Pushed
	for _, p := range s.pushed {
		if strings.HasPrefix(p.Repository, prefix+"/") || p.Repository == prefix {
			out = append(out, p)
		}
	}
	return out, nil
}

func (s *memRegistrySession) RemovePushed(ctx context.Context, pushed []registry.Pushed) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeCalls = append(s.removeCalls, slices.Clone(pushed))
	if s.removeErr != nil {
		return s.removeErr
	}
	var kept []registry.Pushed
	for _, existing := range s.pushed {
		if !slices.Contains(pushed, existing) {
			kept = append(kept, existing)
		}
	}
	s.pushed = kept
	return nil
}

type memRegistry struct {
	mu      sync.Mutex
	opens   int
	openErr error
	nilSess bool
	session *memRegistrySession
}

func (r *memRegistry) Open(ctx context.Context, _ deploy.Host, _ clusterdir.Node) (deploy.RegistrySession, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.opens++
	if r.openErr != nil {
		return nil, r.openErr
	}
	if r.nilSess {
		return nil, nil
	}
	if r.session == nil {
		r.session = &memRegistrySession{}
	}
	return r.session, nil
}

type memBuilder struct {
	mu       sync.Mutex
	requests []deploy.BuildRequest
	cleaned  int
	buildErr error
	onBuild  func(ctx context.Context, req deploy.BuildRequest, cb deploy.BuildCallbacks) (map[string]string, func(), error)
}

func (b *memBuilder) Build(ctx context.Context, req deploy.BuildRequest, cb deploy.BuildCallbacks) (map[string]string, func(), error) {
	if ctx.Err() != nil {
		return nil, nil, context.Cause(ctx)
	}
	b.mu.Lock()
	b.requests = append(b.requests, req)
	fn := b.onBuild
	err := b.buildErr
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, req, cb)
	}
	layouts := map[string]string{}
	for _, arch := range req.Arches {
		if ctx.Err() != nil {
			if cb.OnArchInterrupt != nil {
				cb.OnArchInterrupt(arch)
			}
			return nil, nil, context.Cause(ctx)
		}
		var w io.Writer
		if cb.OnArchStart != nil {
			w = cb.OnArchStart(arch)
		}
		if w != nil {
			_, _ = w.Write([]byte("building " + arch + "\n"))
		}
		if err != nil {
			if ctx.Err() != nil {
				if cb.OnArchInterrupt != nil {
					cb.OnArchInterrupt(arch)
				}
			} else if cb.OnArchFail != nil {
				cb.OnArchFail(arch)
			}
			return nil, nil, err
		}
		if cb.OnArchDone != nil {
			cb.OnArchDone(arch)
		}
		layouts[arch] = "/tmp/fake-" + arch
	}
	cleanup := func() {
		b.mu.Lock()
		b.cleaned++
		b.mu.Unlock()
	}
	return layouts, cleanup, nil
}

type hookOrch struct {
	*orchestratortest.Fake
	onCheckOnCluster func(ctx context.Context, app model.App) error
	onApp            func(ctx context.Context, app model.AppRef) (model.AppState, error)
	onNodes          func(ctx context.Context) ([]model.NodeState, error)
	onDeploy         func(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error
	onCertificate    func(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error
	onRemove         func(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error
}

func (h *hookOrch) CheckOnCluster(ctx context.Context, app model.App) error {
	if h.onCheckOnCluster != nil {
		return h.onCheckOnCluster(ctx, app)
	}
	return h.Fake.CheckOnCluster(ctx, app)
}

func (h *hookOrch) App(ctx context.Context, app model.AppRef) (model.AppState, error) {
	if h.onApp != nil {
		return h.onApp(ctx, app)
	}
	return h.Fake.App(ctx, app)
}

func (h *hookOrch) Nodes(ctx context.Context) ([]model.NodeState, error) {
	if h.onNodes != nil {
		return h.onNodes(ctx)
	}
	return h.Fake.Nodes(ctx)
}

func (h *hookOrch) Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	if h.onDeploy != nil {
		return h.onDeploy(ctx, app, tell)
	}
	return h.Fake.Deploy(ctx, app, tell)
}

func (h *hookOrch) Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error {
	if h.onCertificate != nil {
		return h.onCertificate(ctx, app, hosts, tell)
	}
	return h.Fake.Certificate(ctx, app, hosts, tell)
}

func (h *hookOrch) Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error {
	if h.onRemove != nil {
		return h.onRemove(ctx, app, tell)
	}
	return h.Fake.Remove(ctx, app, tell)
}

func newTestSSHKey(t *testing.T) ssh.PublicKey {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	k, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

type testRig struct {
	clusterDir string
	appDir     string
	cpKey      ssh.PublicKey
	cpHost     *memHost
	dialer     *memDialer
	sync       *memSync
	secrets    *memSecretStore
	reg        *memRegistry
	builder    *memBuilder
	orch       *hookOrch
	deployer   *deploy.Deployer
	mu         sync.Mutex
	orchSpecs  []deploy.OrchestratorSpec
}

func newTestRig(t *testing.T, appYAML string) *testRig {
	t.Helper()
	cDir := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(cDir, clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.35.0+k3s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	cpKey := newTestSSHKey(t)
	if err := d.WriteNode(clusterdir.Node{
		Name:           "node1",
		Target:         "root@h1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.1"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
		HostKey:        cpKey,
	}); err != nil {
		t.Fatal(err)
	}

	appDir := t.TempDir()
	if appYAML != "" {
		if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte(appYAML), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	cpHost := &memHost{target: "root@h1", key: cpKey}
	dialer := &memDialer{hosts: map[string]*memHost{"root@h1": cpHost}}
	syncer := &memSync{}
	secrets := &memSecretStore{stores: map[string]*memUnlockedStore{}}
	reg := &memRegistry{session: &memRegistrySession{}}
	builder := &memBuilder{}
	fakeOrch := &orchestratortest.Fake{}
	if err := fakeOrch.AddNode(t.Context(), cpHost, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.1"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	orch := &hookOrch{Fake: fakeOrch}

	rig := &testRig{
		clusterDir: cDir,
		appDir:     appDir,
		cpKey:      cpKey,
		cpHost:     cpHost,
		dialer:     dialer,
		sync:       syncer,
		secrets:    secrets,
		reg:        reg,
		builder:    builder,
		orch:       orch,
	}
	dep, err := deploy.New(deploy.Deps{
		Orchestrator: func(_ orchestrator.Host, spec deploy.OrchestratorSpec) (deploy.Orchestrator, error) {
			rig.mu.Lock()
			rig.orchSpecs = append(rig.orchSpecs, spec)
			rig.mu.Unlock()
			return orch, nil
		},
		Hosts:    dialer,
		Sync:     syncer,
		Secrets:  secrets,
		Registry: reg,
		Builder:  builder,
	})
	if err != nil {
		t.Fatal(err)
	}
	rig.deployer = dep
	return rig
}

func TestNewRequiresMandatoryDeps(t *testing.T) {
	t.Parallel()
	if _, err := deploy.New(deploy.Deps{}); err == nil {
		t.Error("New with nil Orchestrator succeeded")
	}
	if _, err := deploy.New(deploy.Deps{
		Orchestrator: func(orchestrator.Host, deploy.OrchestratorSpec) (deploy.Orchestrator, error) {
			return &orchestratortest.Fake{}, nil
		},
	}); err == nil {
		t.Error("New with nil Hosts succeeded")
	}
	d, err := deploy.New(deploy.Deps{
		Orchestrator: func(orchestrator.Host, deploy.OrchestratorSpec) (deploy.Orchestrator, error) {
			return &orchestratortest.Fake{}, nil
		},
		Hosts: &memDialer{},
	})
	if err != nil || d == nil {
		t.Fatalf("New with required deps failed: %v", err)
	}
}

func TestPlanAndExecuteHappyPathAndPlanGuards(t *testing.T) {
	t.Parallel()
	rig := newTestRig(t, `project: acme
environment: main
name: shop
containers:
  web:
    image: nginx:1
    port: 8080
    env:
      DB_PASS: "${secrets.DB_PASS}"
proxy:
  site:
    default_host: true
    to: web
`)
	d, err := clusterdir.Open(rig.clusterDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	storePath := filepath.Join(rig.appDir, "secrets.main.enc.yaml")
	if err := os.WriteFile(storePath, []byte("encrypted-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	rig.secrets.stores[storePath] = &memUnlockedStore{values: map[string]string{"DB_PASS": "s3cr3t"}}

	var events []deploy.Event
	tell := func(e deploy.Event) { events = append(events, e) }

	plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{
		AppDir:     rig.appDir,
		ClusterDir: rig.clusterDir,
	}, tell)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if plan.ClusterRef != "prod" || plan.Updating || plan.SecretStore.PlanLabel != "secrets.main.enc.yaml" {
		t.Fatalf("unexpected plan: ref=%q updating=%t store=%+v", plan.ClusterRef, plan.Updating, plan.SecretStore)
	}
	if rig.dialer.dials != 1 || rig.cpHost.closed.Load() {
		t.Fatalf("after Plan: dials=%d closed=%t, want 1 and false", rig.dialer.dials, rig.cpHost.closed.Load())
	}

	out, err := rig.deployer.Execute(t.Context(), plan, tell)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !out.Deployed || out.ClusterRef != "prod" || out.App.Name != "shop" {
		t.Fatalf("unexpected outcome: %+v", out)
	}
	if want := []string{"shop-site.c1.example.com"}; !slices.Equal(out.Hosts, want) {
		t.Errorf("outcome hosts = %q, want %q", out.Hosts, want)
	}
	if rig.dialer.dials != 1 {
		t.Errorf("dials = %d, want 1 (connection reused across Plan and Execute)", rig.dialer.dials)
	}
	if rig.cpHost.lock == nil || !rig.cpHost.lock.closed.Load() {
		t.Errorf("expected operation lock to be acquired and released")
	}

	if _, err := rig.deployer.Execute(t.Context(), plan, nil); !errors.Is(err, deploy.ErrPlanAlreadyExecuted) {
		t.Errorf("second Execute = %v, want ErrPlanAlreadyExecuted", err)
	}
	if err := plan.Close(); err != nil {
		t.Errorf("plan.Close: %v", err)
	}
	if !rig.cpHost.closed.Load() {
		t.Error("plan.Close did not close control-plane host")
	}
	if err := plan.Close(); err != nil {
		t.Errorf("second plan.Close: %v", err)
	}
	if _, err := rig.deployer.Execute(t.Context(), plan, nil); !errors.Is(err, deploy.ErrPlanAlreadyExecuted) {
		t.Errorf("Execute after Execute+Close = %v, want ErrPlanAlreadyExecuted", err)
	}
	var nilPlan *deploy.DeployPlan
	if err := nilPlan.Close(); err != nil {
		t.Errorf("nil plan.Close: %v", err)
	}
	if _, err := rig.deployer.Execute(t.Context(), nil, nil); !errors.Is(err, deploy.ErrInvalidPlan) {
		t.Errorf("Execute(nil) = %v, want ErrInvalidPlan", err)
	}

	plan2, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{
		AppDir:     rig.appDir,
		ClusterDir: rig.clusterDir,
	}, nil)
	if err != nil {
		t.Fatalf("second Plan: %v", err)
	}
	if !plan2.Updating {
		t.Error("second Plan has Updating=false, want true")
	}
	if err := plan2.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.deployer.Execute(t.Context(), plan2, nil); !errors.Is(err, deploy.ErrPlanClosed) {
		t.Errorf("Execute on closed plan = %v, want ErrPlanClosed", err)
	}

	var kinds []deploy.EventKind
	for _, e := range events {
		kinds = append(kinds, e.Kind)
	}
	if !slices.Contains(kinds, deploy.EventSay) || !slices.Contains(kinds, deploy.EventOrchProgress) {
		t.Errorf("missing expected event kinds in %v", kinds)
	}
}

func TestPlanAndExecuteBuildsMultiArchDedupAndLiveTag(t *testing.T) {
	t.Parallel()
	rig := newTestRig(t, `project: acme
environment: main
name: shop
containers:
  web:
    build: .
    port: 8080
  worker:
    build: .
  api:
    build: api
cron:
  nightly:
    build: .
    schedule: "0 2 * * *"
  cleanup:
    build: cleanup
    schedule: "0 3 * * *"
`)
	for _, rel := range []string{"Dockerfile", "api/Dockerfile", "cleanup/Dockerfile"} {
		p := filepath.Join(rig.appDir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rig.orch.onNodes = func(context.Context) ([]model.NodeState, error) {
		return []model.NodeState{
			{Name: "node1", Architecture: "amd64"},
			{Name: "node2", Architecture: "arm64"},
			{Name: "node3", Architecture: ""},
		}, nil
	}

	var events []deploy.Event
	plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{
		AppDir:     rig.appDir,
		ClusterDir: rig.clusterDir,
	}, nil)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer plan.Close()

	out, err := rig.deployer.Execute(t.Context(), plan, func(e deploy.Event) { events = append(events, e) })
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(rig.builder.requests) != 3 {
		t.Fatalf("built %d images, want 3 deduplicated builds: %+v", len(rig.builder.requests), rig.builder.requests)
	}
	gotLabels := []string{rig.builder.requests[0].Label, rig.builder.requests[1].Label, rig.builder.requests[2].Label}
	if want := []string{"api", "web", "cron/cleanup"}; !slices.Equal(gotLabels, want) {
		t.Errorf("build labels = %q, want %q", gotLabels, want)
	}
	for _, r := range rig.builder.requests {
		if want := []string{"amd64", "arm64"}; !slices.Equal(r.Arches, want) {
			t.Errorf("build %s arches = %q, want %q", r.Label, r.Arches, want)
		}
	}
	if rig.builder.cleaned != 3 {
		t.Errorf("cleanup called %d times, want 3", rig.builder.cleaned)
	}
	if len(rig.reg.session.tagCalls) != 3 {
		t.Errorf("TagLive called %d times, want 3: %q", len(rig.reg.session.tagCalls), rig.reg.session.tagCalls)
	}
	if len(out.Images) != 3 {
		t.Errorf("outcome.Images = %q, want 3 unique built images", out.Images)
	}
	var sawOutput, sawProgress bool
	for _, e := range events {
		if e.Kind == deploy.EventStepOutput && e.Step == deploy.StepBuild && bytes.Contains(e.Output, []byte("building amd64")) {
			sawOutput = true
		}
		if e.Kind == deploy.EventStepProgress && e.Step == deploy.StepPush && e.Complete == 100 && e.Total == 100 {
			sawProgress = true
		}
	}
	if !sawOutput || !sawProgress {
		t.Errorf("events missing build output (%t) or push progress (%t)", sawOutput, sawProgress)
	}
}

func TestPlanRefusesInvalidConfigBeforeDialingAndClosesOnPostDialError(t *testing.T) {
	t.Parallel()
	t.Run("cluster secret override refused before reading appfile or dialing", func(t *testing.T) {
		rig := newTestRig(t, "")
		override := deploy.SecretStoreTarget{Kind: deploy.SecretStoreCluster, Raw: "cluster"}
		_, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{
			AppDir:          rig.appDir,
			ClusterDir:      rig.clusterDir,
			SecretsOverride: &override,
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "cluster secret store cannot be used") {
			t.Fatalf("Plan with cluster override = %v", err)
		}
		if rig.dialer.dials != 0 {
			t.Errorf("dialed %d times, want 0", rig.dialer.dials)
		}
	})

	t.Run("missing storage backend refused before dialing", func(t *testing.T) {
		rig := newTestRig(t, `project: acme
environment: main
name: shop
volumes:
  data:
    storage: fastblk
    size: 10Gi
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`)
		_, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{
			AppDir:     rig.appDir,
			ClusterDir: rig.clusterDir,
		}, nil)
		if err == nil || !strings.Contains(err.Error(), `storage backend "fastblk" is not configured`) {
			t.Fatalf("Plan with unknown storage backend = %v", err)
		}
		if rig.dialer.dials != 0 {
			t.Errorf("dialed %d times, want 0", rig.dialer.dials)
		}
	})

	t.Run("cluster with no nodes returns NoNodesError before dialing", func(t *testing.T) {
		cDir := filepath.Join(t.TempDir(), "empty")
		if _, err := clusterdir.Init(cDir, clusterdir.Cluster{
			Ref:    "empty",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.35.0+k3s1"},
		}); err != nil {
			t.Fatal(err)
		}
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		_, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{
			AppDir:     rig.appDir,
			ClusterDir: cDir,
		}, nil)
		var noNodes *deploy.NoNodesError
		if !errors.As(err, &noNodes) || !noNodes.ForDeploy {
			t.Fatalf("Plan on empty cluster = %v, want *NoNodesError{ForDeploy: true}", err)
		}
		if rig.dialer.dials != 0 {
			t.Errorf("dialed %d times, want 0", rig.dialer.dials)
		}
	})

	t.Run("post-dial CheckOnCluster error closes control plane connection", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		rig.orch.onCheckOnCluster = func(context.Context, model.App) error {
			return errors.New("cluster check failed")
		}
		_, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{
			AppDir:     rig.appDir,
			ClusterDir: rig.clusterDir,
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "cluster check failed") {
			t.Fatalf("Plan = %v, want cluster check failed", err)
		}
		if !rig.cpHost.closed.Load() {
			t.Error("cpHost was leaked after CheckOnCluster failure")
		}
	})
}

func TestExecuteTOCTOUChecksAndLockLoss(t *testing.T) {
	t.Parallel()

	t.Run("domain change after plan is refused", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		rig.sync.fn = func(_ context.Context, dir string, _ int) error {
			d, err := clusterdir.Open(dir)
			if err != nil {
				return err
			}
			return d.SetDomain("changed.example.com")
		}
		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		var cc *deploy.ConcurrentChangeError
		if !errors.As(err, &cc) || !strings.Contains(err.Error(), "domain changed") {
			t.Fatalf("Execute = %v, want domain ConcurrentChangeError", err)
		}
	})

	t.Run("control plane change after plan is refused", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		rig.sync.fn = func(_ context.Context, dir string, _ int) error {
			d, err := clusterdir.Open(dir)
			if err != nil {
				return err
			}
			return d.WriteNode(clusterdir.Node{
				Name:           "node1",
				Target:         "root@h2",
				ControlPlane:   true,
				PrivateAddress: netip.MustParseAddr("10.0.0.1"),
				Architecture:   "amd64",
				HostKey:        rig.cpKey,
			})
		}
		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		var cc *deploy.ConcurrentChangeError
		if !errors.As(err, &cc) || !strings.Contains(err.Error(), "control plane changed") {
			t.Fatalf("Execute = %v, want control plane ConcurrentChangeError", err)
		}
	})

	t.Run("in-cluster secret store raw bytes change after unlock is refused", func(t *testing.T) {
		rig := newTestRig(t, `project: acme
environment: main
name: shop
containers:
  web:
    image: nginx:1
    env:
      K: "${secrets.K}"
`)
		storePath := filepath.Join(rig.clusterDir, "secrets", "acme", "main", "shop.enc.yaml")
		if err := os.MkdirAll(filepath.Dir(storePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(storePath, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		rig.secrets.stores[storePath] = &memUnlockedStore{values: map[string]string{"K": "val"}}

		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		rig.sync.fn = func(context.Context, string, int) error {
			return os.WriteFile(storePath, []byte("v2"), 0o600)
		}
		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		var cc *deploy.ConcurrentChangeError
		if !errors.As(err, &cc) || !strings.Contains(err.Error(), "secrets changed") {
			t.Fatalf("Execute = %v, want secrets ConcurrentChangeError", err)
		}
	})

	t.Run("missing secret returns MissingSecretError with sanitized control chars and takes no lock", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\nsecrets:\n  TOK: \"BAD\\x1b[31m\\nKEY\"\ncontainers: {web: {image: nginx:1, env: {K: '${secrets.TOK}'}}}\n")
		storePath := filepath.Join(rig.appDir, "secrets.main.enc.yaml")
		if err := os.WriteFile(storePath, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		rig.secrets.stores[storePath] = &memUnlockedStore{values: map[string]string{}}

		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		var missing *deploy.MissingSecretError
		if !errors.As(err, &missing) {
			t.Fatalf("Execute = %v, want *MissingSecretError", err)
		}
		if strings.ContainsAny(err.Error(), "\x1b\n\r") {
			t.Errorf("MissingSecretError.Error() leaked control chars: %q", err.Error())
		}
		if rig.cpHost.lock != nil {
			t.Error("lock was acquired despite missing secret")
		}
	})

	t.Run("lock loss attaches LockLost channel surviving WithoutCancel and returns ErrLockLost", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		var sawChan, survived bool
		rig.orch.onDeploy = func(ctx context.Context, _ model.App, _ func(orchestrator.Progress)) error {
			ch := orchestrator.LockLost(ctx)
			sawChan = ch != nil
			survived = orchestrator.LockLost(context.WithoutCancel(ctx)) == ch && ch != nil
			_ = rig.cpHost.lock.Close()
			<-ctx.Done()
			return context.Cause(ctx)
		}
		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Execute = %v, want ErrLockLost", err)
		}
		if !sawChan || !survived {
			t.Errorf("LockLost channel missing or did not survive WithoutCancel (saw=%t survived=%t)", sawChan, survived)
		}
	})
}

func TestExecuteCertificatesWarningsAndPartialInterrupt(t *testing.T) {
	t.Parallel()
	appYAML := `project: acme
environment: main
name: shop
containers:
  web:
    image: nginx:1
    port: 8080
proxy:
  a:
    host: a.example.com
    to: web
  b:
    host: b.example.com
    to: web
`

	t.Run("NoCertificateError emits warnings in host order before StepDone and succeeds", func(t *testing.T) {
		rig := newTestRig(t, appYAML)
		rig.orch.onCertificate = func(_ context.Context, _ model.AppRef, _ []string, _ func(orchestrator.Progress)) error {
			return &orchestrator.NoCertificateError{Why: map[string]string{
				"b.example.com": "order pending",
				"a.example.com": "challenge pending",
			}}
		}
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		var events []deploy.Event
		out, err := rig.deployer.Execute(t.Context(), plan, func(e deploy.Event) { events = append(events, e) })
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if !out.Deployed || !slices.Equal(out.Hosts, []string{"a.example.com", "b.example.com"}) {
			t.Fatalf("unexpected outcome: %+v", out)
		}
		if len(out.CertificateWarnings) != 2 || out.CertificateWarnings[0].Host != "a.example.com" || out.CertificateWarnings[1].Host != "b.example.com" {
			t.Fatalf("CertificateWarnings = %+v, want sorted a then b", out.CertificateWarnings)
		}
		warnIdx, doneIdx := -1, -1
		for i, e := range events {
			if e.Step == deploy.StepCertificates && e.Kind == deploy.EventWarn {
				warnIdx = i
			}
			if e.Step == deploy.StepCertificates && e.Kind == deploy.EventStepDone {
				doneIdx = i
			}
		}
		if warnIdx < 0 || doneIdx < 0 || warnIdx > doneIdx {
			t.Errorf("expected certificate warnings before StepDone (warnIdx=%d doneIdx=%d)", warnIdx, doneIdx)
		}
	})

	t.Run("interrupt during Certificate returns Deployed=true, nil Hosts, no warnings, and cause", func(t *testing.T) {
		rig := newTestRig(t, appYAML)
		ctx, cancel := context.WithCancelCause(t.Context())
		wantCause := errors.New("interrupted")
		rig.orch.onCertificate = func(context.Context, model.AppRef, []string, func(orchestrator.Progress)) error {
			cancel(wantCause)
			return &orchestrator.NoCertificateError{Why: map[string]string{"a.example.com": "pending"}}
		}
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		var warnings int
		out, err := rig.deployer.Execute(ctx, plan, func(e deploy.Event) {
			if e.Kind == deploy.EventWarn {
				warnings++
			}
		})
		if !errors.Is(err, wantCause) {
			t.Fatalf("Execute err = %v, want %v", err, wantCause)
		}
		if !out.Deployed || out.Hosts != nil || warnings != 0 {
			t.Errorf("outcome = %+v warnings=%d, want Deployed=true Hosts=nil warnings=0", out, warnings)
		}
	})
}

func TestPlanRemoveAndRemoveLifecycleAndTOCTOU(t *testing.T) {
	t.Parallel()
	appYAML := "project: acme\nenvironment: main\nname: web\ncontainers: {web: {image: nginx:1}}\n"

	t.Run("missing app closes connection without touching registry and completes StepConnect", func(t *testing.T) {
		rig := newTestRig(t, appYAML)
		var stepEnded deploy.EventKind
		_, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{
			AppDir:     rig.appDir,
			ClusterDir: rig.clusterDir,
		}, func(e deploy.Event) {
			if e.Step == deploy.StepConnect && (e.Kind == deploy.EventStepDone || e.Kind == deploy.EventStepFail) {
				stepEnded = e.Kind
			}
		})
		var notFound *deploy.AppNotFoundError
		if !errors.As(err, &notFound) || notFound.AppName != "web" {
			t.Fatalf("PlanRemove = %v, want *AppNotFoundError", err)
		}
		if stepEnded != deploy.EventStepDone {
			t.Errorf("StepConnect ended with %v, want EventStepDone", stepEnded)
		}
		if rig.reg.opens != 0 {
			t.Errorf("Registry.Open called %d times, want 0", rig.reg.opens)
		}
		if !rig.cpHost.closed.Load() {
			t.Error("cpHost leaked when app not found")
		}
	})

	t.Run("happy path removes registry images then orchestrator app and enforces plan guards", func(t *testing.T) {
		rig := newTestRig(t, appYAML)
		if err := rig.orch.Deploy(t.Context(), model.App{
			Project: "acme", Environment: "main", Name: "web",
			Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rig.reg.session.pushed = []registry.Pushed{{Repository: "acme/main/web/web", Tag: "live"}}

		plan, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{
			AppDir:     rig.appDir,
			ClusterDir: rig.clusterDir,
		}, nil)
		if err != nil {
			t.Fatalf("PlanRemove: %v", err)
		}
		if len(plan.Pushed) != 1 || plan.App.Name != "web" {
			t.Fatalf("unexpected RemovePlan: %+v", plan)
		}

		out, err := rig.deployer.Remove(t.Context(), plan, nil)
		if err != nil {
			t.Fatalf("Remove: %v", err)
		}
		if out.ClusterRef != "prod" || out.App.Name != "web" {
			t.Fatalf("unexpected RemoveOutcome: %+v", out)
		}
		if len(rig.reg.session.removeCalls) != 1 {
			t.Errorf("RemovePushed calls = %d, want 1", len(rig.reg.session.removeCalls))
		}
		apps, _ := rig.orch.Apps(t.Context())
		if len(apps) != 0 {
			t.Errorf("apps remaining after Remove: %+v", apps)
		}
		if _, err := rig.deployer.Remove(t.Context(), plan, nil); !errors.Is(err, deploy.ErrPlanAlreadyExecuted) {
			t.Errorf("second Remove = %v, want ErrPlanAlreadyExecuted", err)
		}
		if err := plan.Close(); err != nil {
			t.Fatal(err)
		}
		if !rig.cpHost.closed.Load() {
			t.Error("plan.Close did not close cpHost")
		}
		if _, err := rig.deployer.Remove(t.Context(), nil, nil); !errors.Is(err, deploy.ErrInvalidPlan) {
			t.Errorf("Remove(nil) = %v, want ErrInvalidPlan", err)
		}
	})

	t.Run("changed registry images between PlanRemove and Remove aborts without deleting", func(t *testing.T) {
		rig := newTestRig(t, appYAML)
		if err := rig.orch.Deploy(t.Context(), model.App{
			Project: "acme", Environment: "main", Name: "web",
			Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rig.reg.session.pushed = []registry.Pushed{{Repository: "acme/main/web/web", Tag: "live"}}
		plan, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{
			AppDir:     rig.appDir,
			ClusterDir: rig.clusterDir,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		rig.reg.session.pushed = append(rig.reg.session.pushed, registry.Pushed{Repository: "acme/main/web/web", Tag: "other"})
		_, err = rig.deployer.Remove(t.Context(), plan, nil)
		var cc *deploy.ConcurrentChangeError
		if !errors.As(err, &cc) || !strings.Contains(err.Error(), "images of") {
			t.Fatalf("Remove = %v, want images ConcurrentChangeError", err)
		}
		if len(rig.reg.session.removeCalls) != 0 {
			t.Error("RemovePushed called despite image drift")
		}
	})

	t.Run("RemovePushed failure prevents orch.Remove", func(t *testing.T) {
		rig := newTestRig(t, appYAML)
		if err := rig.orch.Deploy(t.Context(), model.App{
			Project: "acme", Environment: "main", Name: "web",
			Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rig.reg.session.removeErr = errors.New("registry down")
		plan, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{
			AppDir:     rig.appDir,
			ClusterDir: rig.clusterDir,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		if _, err := rig.deployer.Remove(t.Context(), plan, nil); err == nil || !strings.Contains(err.Error(), "registry down") {
			t.Fatalf("Remove = %v, want registry down", err)
		}
		apps, _ := rig.orch.Apps(t.Context())
		if len(apps) != 1 {
			t.Errorf("app was removed despite RemovePushed failure: %+v", apps)
		}
	})
}

func TestDefaultRegistryReadsAndValidatesAdminTLS(t *testing.T) {
	t.Parallel()
	cpNode := clusterdir.Node{Name: "node1", PrivateAddress: netip.MustParseAddr("10.0.0.1")}
	pki, err := registry.GeneratePKI(cpNode.PrivateAddress)
	if err != nil {
		t.Fatal(err)
	}
	admin := pki.AdminTLS()
	h := &memHost{
		target: "root@h1",
		files: map[string]string{
			registry.ZotCACert:    string(admin.CACert),
			registry.ZotAdminCert: string(admin.ClientCert),
			registry.ZotAdminKey:  string(admin.ClientKey),
		},
	}
	reg := deploy.DefaultRegistry()
	sess, err := reg.Open(t.Context(), h, cpNode)
	if err != nil || sess == nil {
		t.Fatalf("DefaultRegistry().Open valid PKI: %v", err)
	}

	nodeTLS := pki.NodeTLS()
	hBadRole := &memHost{
		target: "root@h1",
		files: map[string]string{
			registry.ZotCACert:    string(nodeTLS.CACert),
			registry.ZotAdminCert: string(nodeTLS.ClientCert),
			registry.ZotAdminKey:  string(nodeTLS.ClientKey),
		},
	}
	if _, err := reg.Open(t.Context(), hBadRole, cpNode); err == nil || !strings.Contains(err.Error(), "registry TLS credentials") {
		t.Fatalf("Open with node cert in admin slot = %v, want TLS validation error", err)
	}

	if _, err := reg.Open(t.Context(), &memHost{target: "root@h1"}, cpNode); err == nil || !strings.Contains(err.Error(), registry.ZotCACert) {
		t.Fatalf("Open with missing CA = %v, want CA read error", err)
	}
}

func TestParseSecretStoreTarget(t *testing.T) {
	t.Parallel()
	if _, err := deploy.ParseSecretStoreTarget("   "); err == nil {
		t.Error("empty target accepted")
	}
	cl, err := deploy.ParseSecretStoreTarget("cluster")
	if err != nil || cl.Kind != deploy.SecretStoreCluster {
		t.Fatalf("cluster target = %+v, %v", cl, err)
	}
	if err := deploy.ValidateDeploySecretTarget(cl); err == nil {
		t.Error("ValidateDeploySecretTarget accepted cluster")
	}
	appT, err := deploy.ParseSecretStoreTarget("cluster:acme/prod/shop")
	if err != nil || appT.Kind != deploy.SecretStoreClusterApp || appT.Project != "acme" || appT.Environment != "prod" || appT.App != "shop" {
		t.Fatalf("cluster app target = %+v, %v", appT, err)
	}
	if err := deploy.ValidateDeploySecretTarget(appT); err != nil {
		t.Errorf("ValidateDeploySecretTarget rejected cluster app: %v", err)
	}
	if _, err := deploy.ParseSecretStoreTarget("cluster:bad/target"); err == nil {
		t.Error("malformed cluster target accepted")
	}
	if _, err := deploy.ParseSecretStoreTarget("cluster:BAD/prod/shop"); err == nil {
		t.Error("invalid name in cluster target accepted")
	}
	loc, err := deploy.ParseSecretStoreTarget("../shared.enc.yaml")
	if err != nil || loc.Kind != deploy.SecretStoreLocal || loc.Raw != "../shared.enc.yaml" {
		t.Fatalf("local target = %+v, %v", loc, err)
	}
}

func TestDeployAndRemoveUseTargetedAppReadWithoutErrorStutter(t *testing.T) {
	t.Parallel()
	appYAML := `name: shop
project: acme
environment: prod
containers:
  web:
    image: example.test/web:1
    port: 8080
`
	wantRef := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}

	t.Run("Plan and Execute pass exact AppRef and handle ErrNoApp and lookup errors", func(t *testing.T) {
		t.Parallel()
		rig := newTestRig(t, appYAML)
		var seen []model.AppRef
		rig.orch.onApp = func(ctx context.Context, app model.AppRef) (model.AppState, error) {
			seen = append(seen, app)
			return rig.orch.Fake.App(ctx, app)
		}
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		defer plan.Close()
		if plan.Updating {
			t.Fatal("first deploy Plan.Updating = true, want false")
		}
		if _, err := rig.deployer.Execute(t.Context(), plan, nil); err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(seen) != 2 || seen[0] != wantRef || seen[1] != wantRef {
			t.Fatalf("App calls = %+v, want 2 calls for %s", seen, wantRef)
		}

		sentinel := errors.New("dial tcp failed")
		prefixed := fmt.Errorf("looking for shop: %w", sentinel)
		otherPrefixed := fmt.Errorf("looking for other: %w", sentinel)
		bare := errors.New("the connection is lost")

		for _, tc := range []struct {
			name    string
			retErr  error
			wantMsg string
			wantIs  error
		}{
			{"prefixed", prefixed, "looking for shop: dial tcp failed", sentinel},
			{"other-name prefix", otherPrefixed, "looking for shop: looking for other: dial tcp failed", sentinel},
			{"bare", bare, "looking for shop: the connection is lost", bare},
		} {
			var failEv *deploy.Event
			tell := func(e deploy.Event) {
				if e.Kind == deploy.EventStepFail {
					cp := e
					failEv = &cp
				}
			}
			rig.orch.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
				return model.AppState{}, tc.retErr
			}
			_, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, tell)
			if err == nil || err.Error() != tc.wantMsg || !errors.Is(err, tc.wantIs) {
				t.Errorf("Plan(%s) = %v, want %q wrapping %v", tc.name, err, tc.wantMsg, tc.wantIs)
			}
			if failEv == nil || failEv.Err == nil || failEv.Err.Error() != tc.wantMsg {
				t.Errorf("Plan(%s) EventStepFail.Err = %v, want %q", tc.name, failEv, tc.wantMsg)
			}

			rig.orch.onApp = nil
			p, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
			if err != nil {
				t.Fatalf("Plan for Execute(%s): %v", tc.name, err)
			}
			failEv = nil
			rig.orch.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
				return model.AppState{}, tc.retErr
			}
			_, err = rig.deployer.Execute(t.Context(), p, tell)
			p.Close()
			if err == nil || err.Error() != tc.wantMsg || !errors.Is(err, tc.wantIs) {
				t.Errorf("Execute(%s) = %v, want %q wrapping %v", tc.name, err, tc.wantMsg, tc.wantIs)
			}
			if failEv == nil || failEv.Err == nil || failEv.Err.Error() != tc.wantMsg {
				t.Errorf("Execute(%s) EventStepFail.Err = %v, want %q", tc.name, failEv, tc.wantMsg)
			}

			failEv = nil
			_, err = rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, tell)
			if err == nil || err.Error() != tc.wantMsg || !errors.Is(err, tc.wantIs) {
				t.Errorf("PlanRemove(%s) = %v, want %q wrapping %v", tc.name, err, tc.wantMsg, tc.wantIs)
			}
			if failEv == nil || failEv.Err == nil || failEv.Err.Error() != tc.wantMsg {
				t.Errorf("PlanRemove(%s) EventStepFail.Err = %v, want %q", tc.name, failEv, tc.wantMsg)
			}

			rig.orch.onApp = nil
			rp, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
			if err != nil {
				t.Fatalf("PlanRemove for Remove(%s): %v", tc.name, err)
			}
			failEv = nil
			rig.orch.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
				return model.AppState{}, tc.retErr
			}
			_, err = rig.deployer.Remove(t.Context(), rp, tell)
			rp.Close()
			if err == nil || err.Error() != tc.wantMsg || !errors.Is(err, tc.wantIs) {
				t.Errorf("Remove(%s) = %v, want %q wrapping %v", tc.name, err, tc.wantMsg, tc.wantIs)
			}
			if failEv == nil || failEv.Err == nil || failEv.Err.Error() != tc.wantMsg {
				t.Errorf("Remove(%s) EventStepFail.Err = %v, want %q", tc.name, failEv, tc.wantMsg)
			}
		}
	})

	t.Run("ctx cancellation takes precedence over ErrNoApp and matches EventStepFail.Err across all 4 call sites", func(t *testing.T) {
		t.Parallel()
		cause := errors.New("interrupted-mid-app")
		rig := newTestRig(t, appYAML)

		var failEv *deploy.Event
		tell := func(e deploy.Event) {
			if e.Kind == deploy.EventStepFail {
				cp := e
				failEv = &cp
			}
		}

		ctx1, cancel1 := context.WithCancelCause(t.Context())
		rig.orch.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
			cancel1(cause)
			return model.AppState{}, orchestrator.ErrNoApp
		}
		if _, err := rig.deployer.Plan(ctx1, deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, tell); !errors.Is(err, cause) {
			t.Fatalf("Plan(ctx cancel + ErrNoApp) = %v, want %v", err, cause)
		}
		if failEv == nil || !errors.Is(failEv.Err, cause) {
			t.Fatalf("Plan EventStepFail.Err = %v, want %v", failEv, cause)
		}

		rig.orch.onApp = nil
		planFirst, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatalf("Plan first deploy: %v", err)
		}
		defer planFirst.Close()
		failEv = nil
		ctx2, cancel2 := context.WithCancelCause(t.Context())
		checkCalled := false
		rig.orch.onCheckOnCluster = func(context.Context, model.App) error {
			checkCalled = true
			return nil
		}
		rig.orch.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
			cancel2(cause)
			return model.AppState{}, orchestrator.ErrNoApp
		}
		if _, err := rig.deployer.Execute(ctx2, planFirst, tell); !errors.Is(err, cause) {
			t.Fatalf("Execute(first deploy, ctx cancel + ErrNoApp) = %v, want %v", err, cause)
		}
		if checkCalled {
			t.Fatal("Execute called CheckOnCluster after App canceled context and returned ErrNoApp")
		}
		if failEv == nil || !errors.Is(failEv.Err, cause) {
			t.Fatalf("Execute EventStepFail.Err = %v, want %v", failEv, cause)
		}
		rig.orch.onCheckOnCluster = nil

		failEv = nil
		ctx3, cancel3 := context.WithCancelCause(t.Context())
		rig.orch.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
			cancel3(cause)
			return model.AppState{}, orchestrator.ErrNoApp
		}
		if _, err := rig.deployer.PlanRemove(ctx3, deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, tell); !errors.Is(err, cause) {
			t.Fatalf("PlanRemove(ctx cancel + ErrNoApp) = %v, want %v", err, cause)
		}
		if failEv == nil || !errors.Is(failEv.Err, cause) {
			t.Fatalf("PlanRemove EventStepFail.Err = %v, want %v", failEv, cause)
		}

		rig.orch.onApp = nil
		deployPlan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatalf("Plan deploy: %v", err)
		}
		if _, err := rig.deployer.Execute(t.Context(), deployPlan, nil); err != nil {
			t.Fatalf("Execute deploy: %v", err)
		}
		deployPlan.Close()

		planUpdate, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil || !planUpdate.Updating {
			t.Fatalf("Plan update = %+v, %v", planUpdate, err)
		}
		defer planUpdate.Close()
		failEv = nil
		ctxUpdate, cancelUpdate := context.WithCancelCause(t.Context())
		rig.orch.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
			cancelUpdate(cause)
			return model.AppState{}, orchestrator.ErrNoApp
		}
		if _, err := rig.deployer.Execute(ctxUpdate, planUpdate, tell); !errors.Is(err, cause) {
			t.Fatalf("Execute(update deploy, ctx cancel + ErrNoApp) = %v, want %v", err, cause)
		}
		if failEv == nil || !errors.Is(failEv.Err, cause) {
			t.Fatalf("Execute(update) EventStepFail.Err = %v, want %v", failEv, cause)
		}
		rig.orch.onApp = nil

		remPlan, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatalf("PlanRemove: %v", err)
		}
		defer remPlan.Close()
		failEv = nil
		ctx4, cancel4 := context.WithCancelCause(t.Context())
		rig.orch.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
			cancel4(cause)
			return model.AppState{}, orchestrator.ErrNoApp
		}
		if _, err := rig.deployer.Remove(ctx4, remPlan, tell); !errors.Is(err, cause) {
			t.Fatalf("Remove(ctx cancel + ErrNoApp) = %v, want %v", err, cause)
		}
		if failEv == nil || !errors.Is(failEv.Err, cause) {
			t.Fatalf("Remove EventStepFail.Err = %v, want %v", failEv, cause)
		}
	})

	t.Run("Execute refuses concurrent app deletion and lock loss mid-App", func(t *testing.T) {
		t.Parallel()
		rig := newTestRig(t, appYAML)
		p0, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rig.deployer.Execute(t.Context(), p0, nil); err != nil {
			t.Fatal(err)
		}
		p0.Close()

		pUpdate, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil || !pUpdate.Updating {
			t.Fatalf("Plan update = %+v, %v", pUpdate, err)
		}
		defer pUpdate.Close()
		if err := rig.orch.Fake.Remove(t.Context(), wantRef, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		var conc *deploy.ConcurrentChangeError
		if _, err := rig.deployer.Execute(t.Context(), pUpdate, nil); !errors.As(err, &conc) {
			t.Fatalf("Execute after concurrent removal = %v, want *ConcurrentChangeError", err)
		}

		pLock, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer pLock.Close()
		var activeLock *memLock
		rig.dialer.mu.Lock()
		rig.dialer.hosts["root@h1"].onLock = func(l *memLock) { activeLock = l }
		rig.dialer.mu.Unlock()
		rig.orch.onApp = func(ctx context.Context, app model.AppRef) (model.AppState, error) {
			_ = activeLock.Close()
			<-ctx.Done()
			return model.AppState{}, orchestrator.ErrNoApp
		}
		if _, err := rig.deployer.Execute(t.Context(), pLock, nil); !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Execute lock loss mid-App = %v, want ErrLockLost", err)
		}
	})

	t.Run("PlanRemove and Remove pass exact AppRef, map ErrNoApp, and guard concurrent Close", func(t *testing.T) {
		t.Parallel()
		rig := newTestRig(t, appYAML)
		var seen []model.AppRef
		rig.orch.onApp = func(ctx context.Context, app model.AppRef) (model.AppState, error) {
			seen = append(seen, app)
			return rig.orch.Fake.App(ctx, app)
		}
		var notFound *deploy.AppNotFoundError
		if _, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil); !errors.As(err, &notFound) {
			t.Fatalf("PlanRemove(absent) = %v, want *AppNotFoundError", err)
		}
		if len(seen) != 1 || seen[0] != wantRef {
			t.Fatalf("PlanRemove(absent) App calls = %+v, want [%s]", seen, wantRef)
		}

		seen = nil
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		if _, err := rig.deployer.Execute(t.Context(), plan, nil); err != nil {
			t.Fatalf("Execute: %v", err)
		}
		plan.Close()

		seen = nil
		remPlan, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatalf("PlanRemove(present): %v", err)
		}
		defer remPlan.Close()
		if err := rig.orch.Fake.Remove(t.Context(), wantRef, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Fake.Remove: %v", err)
		}
		notFound = nil
		if _, err := rig.deployer.Remove(t.Context(), remPlan, nil); !errors.As(err, &notFound) {
			t.Fatalf("Remove(gone meanwhile) = %v, want *AppNotFoundError", err)
		}
		if len(seen) != 2 || seen[0] != wantRef || seen[1] != wantRef {
			t.Fatalf("PlanRemove+Remove App calls = %+v, want 2 calls for %s", seen, wantRef)
		}

		rig.orch.onApp = nil
		pAgain, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rig.deployer.Execute(t.Context(), pAgain, nil); err != nil {
			t.Fatal(err)
		}
		pAgain.Close()

		rpRace, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() { _, _ = rig.deployer.Remove(t.Context(), rpRace, nil) })
		wg.Go(func() { _, _ = rig.deployer.Remove(t.Context(), rpRace, nil) })
		wg.Go(func() { _ = rpRace.Close() })
		wg.Wait()
	})
}
