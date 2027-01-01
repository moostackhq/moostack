package cli

import (
	"archive/tar"
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/random"
	ggcrremote "github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/sshclient"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func testHostKey(t testing.TB) ssh.PublicKey {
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

type fakeCluster struct {
	onLock                                                      func()
	onRecord                                                    func()
	unissued                                                    string
	t                                                           testing.TB
	mu                                                          sync.Mutex
	hosts                                                       map[string]*fakeNode
	nodes                                                       map[string]fakeClusterNode
	apps                                                        map[string]map[string]bool
	orch                                                        *fakeOrchestrator
	stateStore                                                  *sqlite.Store
	locked                                                      bool
	lock                                                        *fakeLock
	runs                                                        []string
	registry                                                    string
	lastRegistryFiles                                           map[string]string
	lastRegistryAddr                                            netip.Addr
	release                                                     string
	releaseSet                                                  bool
	buildInfo                                                   *buildinfo.Info
	downloads                                                   atomic.Int32
	consoles                                                    map[string]string
	consoleRuns                                                 string
	consoleAt                                                   []string
	tokens                                                      []string
	consolePageAfter, pageProbes                                int
	consolePageStalls                                           bool
	ingressDials                                                []string
	consoleFails, zotFails                                      bool
	zotHolds                                                    chan struct{}
	ownUninstallFails                                           bool
	zotStopped                                                  atomic.Bool
	cordoned                                                    map[string]bool
	servicesDown, servicesComeUp                                bool
	commitUnread                                                bool
	dns                                                         map[string][]netip.Addr
	lookups                                                     []string
	lookupFails                                                 error
	lookupEmpty                                                 bool
	onLookup                                                    func()
	hostUncertified, hostCertificateEnded, hostCertificateEarly bool
	refuses, silent                                             map[string]bool
}

func (c *fakeCluster) lookup(_ context.Context, host string) ([]netip.Addr, error) {
	if c.onLookup != nil {
		c.onLookup()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lookups = append(c.lookups, host)
	if c.lookupFails != nil {
		return nil, c.lookupFails
	}
	if c.lookupEmpty {
		return nil, nil
	}
	if len(c.dns[host]) == 0 {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	return c.dns[host], nil
}

type fakeOrchestrator struct {
	*orchestratortest.Fake
	c                         *fakeCluster
	calls                     []string
	deployed                  map[string]model.App
	hosts                     int
	onCertificate             func()
	onDeploy                  func(ctx context.Context) error
	onItem                    func()
	onDefaultHosts            func(domain string)
	onApp, onApps, onRemove, onLogs func()
	failed                          map[string]error
	states                          []model.AppState
	envs                      []model.EnvironmentRef
	asked                     []orchestrator.NodeRequest
	added                     map[string]model.Node
	removals                  map[string]orchestrator.RemoveOptions
	onUninstall               func(target string) error
	failRemovalAt             map[orchestrator.Step]error
	onRunConsole              func()
	zotAtInstalling           bool
	checkZotAtInstalling      bool
	lingers                   bool
	addEnded                  error
	zotStoppedAsItUninstalled bool
}

func hostOf(host orchestrator.Host) *fakeNode {
	switch h := host.(type) {
	case orchestratorHost:
		return h.r.(interface{ node() *fakeNode }).node()
	case cliClusterHost:
		return h.r.(interface{ node() *fakeNode }).node()
	default:
		return host.(orchestratorHost).r.(interface{ node() *fakeNode }).node()
	}
}

func (o *fakeOrchestrator) sync() {
	ctx := context.Background()
	has, err := o.Fake.Nodes(ctx)
	if err != nil {
		return
	}
	o.c.mu.Lock()
	want := maps.Clone(o.c.nodes)
	o.c.mu.Unlock()
	silent := func(orchestrator.Progress) {}
	for _, n := range has {
		if _, ok := want[n.Name]; !ok {
			o.Fake.RemoveNode(ctx, n.Name, nil, orchestrator.RemoveOptions{Unreachable: true}, silent)
		}
		delete(want, n.Name)
	}
	for name, fn := range want {
		mn := model.Node{
			Name:         name,
			ControlPlane: fn.controlPlane,
			Architecture: fn.arch,
		}
		if fn.ip != "" {
			if a, err := netip.ParseAddr(fn.ip); err == nil {
				mn.PrivateAddress = a
			}
		}
		if fn.publicIP != "" {
			if a, err := netip.ParseAddr(fn.publicIP); err == nil {
				mn.PublicAddress = a
			}
		}
		o.Fake.AddNode(ctx, orchestratortest.Host{}, mn, silent)
	}
}

func (o *fakeOrchestrator) Preflight(ctx context.Context, host orchestrator.Host, want orchestrator.NodeRequest) (model.Node, error) {
	o.called("Preflight %s", want.Name)
	if _, err := o.Fake.Preflight(ctx, host, want); err != nil {
		return model.Node{}, err
	}
	h := hostOf(host)
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	o.asked = append(o.asked, want)
	switch {
	case h.k3s:
		return model.Node{}, errors.New("it can't be a node: it has k3s, or k3s's files, already")
	case h.memMiB < 806:
		return model.Node{}, fmt.Errorf("it can't be a node: it has %d MiB of memory, and a node needs at least 806 MiB", h.memMiB)
	case want.PrivateAddress.IsValid() && want.PrivateAddress != h.private:
		return model.Node{}, fmt.Errorf("%s isn't a private IPv4 address", want.PrivateAddress)
	case !want.ControlPlane && h.noReach:
		return model.Node{}, errors.New("exit 1: it doesn't reach the control plane")
	}
	if !want.ControlPlane {
		for _, cp := range o.c.hosts {
			if cp.server && cp.version != defaultEngine().Version {
				return model.Node{}, fmt.Errorf("the control plane runs k3s %s, and the cluster is to run %s", cp.version, defaultEngine().Version)
			}
		}
	}
	n := model.Node{
		Name: want.Name, ControlPlane: want.ControlPlane,
		PrivateAddress: h.private, Interface: "ens10", PublicAddress: h.public,
		Architecture: goArchOf(h.arch), MemoryMiB: h.memMiB, GOGC: "25", GOMEMLIMIT: fmt.Sprintf("%dMiB", h.memMiB/10),
	}
	return n, nil
}

func (o *fakeOrchestrator) AddNode(ctx context.Context, host orchestrator.Host, n model.Node, step func(orchestrator.Progress)) error {
	o.called("AddNode %s", n.Name)
	o.sync()
	h := hostOf(host)
	o.c.mu.Lock()
	failInstall, failStart := h.failInstall, h.failStart
	o.c.mu.Unlock()
	if ctx.Err() == nil && (failInstall || failStart) {
		step(orchestrator.Progress{Step: orchestrator.Installing})
		step(orchestrator.Progress{Step: orchestrator.Installing, State: "downloading"})
		if failInstall {
			step(orchestrator.Progress{Step: orchestrator.Uninstalling})
			return errors.New("installing k3s: exit 1: install failed")
		}
		step(orchestrator.Progress{Step: orchestrator.Starting})
		step(orchestrator.Progress{Step: orchestrator.WaitingForNode})
		step(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: "not in the cluster yet"})
		step(orchestrator.Progress{Step: orchestrator.Uninstalling})
		if o.c.zotHolds != nil {
			time.Sleep(100 * time.Millisecond)
			o.zotStoppedAsItUninstalled = o.c.zotStopped.Load()
		}
		return errors.New("starting k3s: exit 1: k3s-agent: token is invalid")
	}
	err := o.Fake.AddNode(ctx, host, n, func(p orchestrator.Progress) {
		s := p.Step
		step(p)
		if s == orchestrator.Installing && o.checkZotAtInstalling {
			time.Sleep(20 * time.Millisecond)
			if o.c.ran(h.target, "zot serve") {
				o.zotAtInstalling = true
			}
		}
		if s == orchestrator.Starting && o.lingers {
			select {
			case <-ctx.Done():
				o.addEnded = context.Cause(ctx)
			case <-time.After(5 * time.Second):
			}
		}
	})

	if err != nil {
		return err
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	h.k3s, h.server, h.version, h.nodeName = true, n.ControlPlane, defaultEngine().Version, n.Name
	pubIP := ""
	if n.PublicAddress.IsValid() {
		pubIP = n.PublicAddress.String()
	}
	o.c.nodes[n.Name] = fakeClusterNode{ip: n.PrivateAddress.String(), publicIP: pubIP, arch: n.Architecture, controlPlane: n.ControlPlane}
	o.added[n.Name] = n
	return nil
}

func (o *fakeOrchestrator) uninstalled(host orchestrator.Host) error {
	h := hostOf(host)
	if o.onUninstall != nil {
		if err := o.onUninstall(h.target); err != nil {
			return err
		}
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	wasControlPlane := h.server
	if h.server {
		o.c.nodes = map[string]fakeClusterNode{}
	}
	h.k3s, h.server = false, false
	if wasControlPlane {
		o.c.mu.Unlock()
		o.Fake.ServeConsoleAt(context.Background(), "")
		o.c.mu.Lock()
	}
	return nil
}

func (o *fakeOrchestrator) RemoveNode(ctx context.Context, name string, host orchestrator.Host, opts orchestrator.RemoveOptions, step func(orchestrator.Progress)) error {
	o.called("RemoveNode %s", name)
	o.sync()
	o.c.mu.Lock()
	o.removals[name] = opts
	o.c.mu.Unlock()
	var failed error
	err := o.Fake.RemoveNode(ctx, name, host, opts, func(p orchestrator.Progress) {
		s := p.Step
		if failed != nil {
			return
		}
		step(p)
		if p.Item != "" && o.onItem != nil {
			time.Sleep(30 * time.Millisecond)
			o.onItem()
		}
		if failed = o.failRemovalAt[s]; failed != nil {
			return
		}
		if s == orchestrator.Uninstalling {
			if err := o.uninstalled(host); err != nil {
				failed = fmt.Errorf("uninstalling from %s: %w", name, err)
			}
		}
	})
	if err != nil {
		return err
	}
	if failed != nil {
		o.sync()
		return failed
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	for _, h := range o.c.hosts {
		if h.k3s && !h.unreachable && h.nodeName == name {
			return nil
		}
	}
	delete(o.c.nodes, name)
	return nil
}

func (o *fakeOrchestrator) Uninstall(ctx context.Context, host orchestrator.Host, n model.Node) error {
	o.called("Uninstall %s", n.Name)
	if !n.ControlPlane {
		if err := o.failRemovalAt[orchestrator.Uninstalling]; err != nil {
			return err
		}
	}
	if err := o.Fake.Uninstall(ctx, host, n); err != nil {
		return err
	}
	if err := o.uninstalled(host); err != nil {
		return err
	}
	if n.ControlPlane {
		_ = o.Fake.ReconcileACME(ctx, model.ACMEConfig{}, []model.Node{{Name: n.Name, PublicAddress: netip.MustParseAddr("192.0.2.1")}}, func(orchestrator.Progress) {})
		_ = o.Fake.ReconcileFeatures(ctx, model.ClusterFeatures{}, func(orchestrator.Progress) {})
		o.c.mu.Lock()
		oldStore := o.c.stateStore
		o.c.stateStore = nil
		o.c.mu.Unlock()
		if oldStore != nil {
			_ = oldStore.Close()
		}
	}
	return nil
}

func (o *fakeOrchestrator) RunConsole(ctx context.Context, console model.ConsoleSpec, addresses []netip.Addr, tell func(orchestrator.Progress)) error {
	o.called("RunConsole %s", console.Image)
	if o.onRunConsole != nil {
		o.onRunConsole()
	}
	o.c.mu.Lock()
	fails := o.c.consoleFails
	o.c.mu.Unlock()
	if fails && ctx.Err() == nil {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForConsole})
		tell(orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: "waiting for the cluster to start it"})
		return errors.New("the console isn't ready: deployment console: 0 of 1 replicas are updated and available")
	}
	if err := o.Fake.RunConsole(ctx, console, addresses, tell); err != nil {
		return err
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	o.c.consoleRuns, o.c.consoleAt = console.Image, nil
	for _, a := range addresses {
		o.c.consoleAt = append(o.c.consoleAt, a.String())
	}
	if console.Image != "" {
		o.Fake.SetServerTLSCA("-----BEGIN CERTIFICATE-----\nFAKE-SERVER-CA\n-----END CERTIFICATE-----\n")
	}
	return nil
}

func (o *fakeOrchestrator) JoinNode(ctx context.Context, host orchestrator.Host, n model.Node, bundle model.JoinBundle, step func(orchestrator.Progress)) error {
	o.called("JoinNode %s", n.Name)
	o.sync()
	h := hostOf(host)
	o.c.mu.Lock()
	failInstall, failStart := h.failInstall, h.failStart
	o.c.mu.Unlock()
	if ctx.Err() == nil && (failInstall || failStart) {
		step(orchestrator.Progress{Step: orchestrator.Installing})
		step(orchestrator.Progress{Step: orchestrator.Installing, State: "downloading"})
		if failInstall {
			step(orchestrator.Progress{Step: orchestrator.Uninstalling})
			return errors.New("installing k3s: exit 1: install failed")
		}
		step(orchestrator.Progress{Step: orchestrator.Starting})
		step(orchestrator.Progress{Step: orchestrator.WaitingForNode})
		step(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: "not in the cluster yet"})
		step(orchestrator.Progress{Step: orchestrator.Uninstalling})
		return errors.New("starting k3s: exit 1: k3s-agent: token is invalid")
	}
	err := o.Fake.JoinNode(ctx, host, n, bundle, func(p orchestrator.Progress) {
		s := p.Step
		step(p)
		if s == orchestrator.Starting && o.lingers {
			select {
			case <-ctx.Done():
				o.addEnded = context.Cause(ctx)
			case <-time.After(5 * time.Second):
			}
		}
	})
	if err != nil {
		return err
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	h.k3s, h.server, h.version, h.nodeName = true, false, defaultEngine().Version, n.Name
	pubIP := ""
	if n.PublicAddress.IsValid() {
		pubIP = n.PublicAddress.String()
	}
	o.c.nodes[n.Name] = fakeClusterNode{ip: n.PrivateAddress.String(), publicIP: pubIP, arch: n.Architecture, controlPlane: false}
	if bundle.RegistryTLS != nil {
		n.RegistryTLS = bundle.RegistryTLS.Clone()
	}
	o.added[n.Name] = n
	return nil
}

func (o *fakeOrchestrator) CreateJoinToken(ctx context.Context, ttl time.Duration) (model.JoinToken, error) {
	o.called("CreateJoinToken")
	return o.Fake.CreateJoinToken(ctx, ttl)
}

func (o *fakeOrchestrator) DeleteJoinToken(ctx context.Context, id string) error {
	o.called("DeleteJoinToken %s", id)
	return o.Fake.DeleteJoinToken(ctx, id)
}

func (o *fakeOrchestrator) ReconcileNodeIsolation(ctx context.Context, pending []model.Node, exclude string) error {
	o.called("ReconcileNodeIsolation")
	return o.Fake.ReconcileNodeIsolation(ctx, pending, exclude)
}

func (o *fakeOrchestrator) ReconcileNodeCertificates(ctx context.Context, acme model.ACMEConfig, pending model.Node, exclude string) error {
	o.called("ReconcileNodeCertificates")
	return o.Fake.ReconcileNodeCertificates(ctx, acme, pending, exclude)
}

func (o *fakeOrchestrator) WaitNodeReady(ctx context.Context, n model.Node, tell func(orchestrator.Progress)) error {
	o.called("WaitNodeReady %s", n.Name)
	o.sync()
	return o.Fake.WaitNodeReady(ctx, n, tell)
}

func (o *fakeOrchestrator) NodeVolumes(ctx context.Context, name string) ([]string, error) {
	o.called("NodeVolumes %s", name)
	o.sync()
	return o.Fake.NodeVolumes(ctx, name)
}

func (o *fakeOrchestrator) DrainNode(ctx context.Context, name string, opts orchestrator.RemoveOptions, step func(orchestrator.Progress)) error {
	o.called("DrainNode %s", name)
	o.sync()
	o.c.mu.Lock()
	o.removals[name] = opts
	o.c.mu.Unlock()
	var failed error
	err := o.Fake.DrainNode(ctx, name, opts, func(p orchestrator.Progress) {
		if failed != nil {
			return
		}
		if step != nil {
			step(p)
		}
		if p.Item != "" && o.onItem != nil {
			time.Sleep(30 * time.Millisecond)
			o.onItem()
		}
		if failed = o.failRemovalAt[p.Step]; failed != nil {
			return
		}
	})
	if err != nil {
		return err
	}
	if failed != nil {
		return failed
	}
	o.c.mu.Lock()
	if o.c.cordoned == nil {
		o.c.cordoned = map[string]bool{}
	}
	o.c.cordoned[name] = true
	o.c.mu.Unlock()
	return nil
}

func (o *fakeOrchestrator) UncordonNode(ctx context.Context, name string) error {
	o.called("UncordonNode %s", name)
	o.sync()
	if err := o.Fake.UncordonNode(ctx, name); err != nil {
		return err
	}
	o.c.mu.Lock()
	delete(o.c.cordoned, name)
	o.c.mu.Unlock()
	return nil
}

func (o *fakeOrchestrator) DeleteNode(ctx context.Context, name string, step func(orchestrator.Progress)) error {
	o.called("DeleteNode %s", name)
	o.sync()
	if step != nil {
		step(orchestrator.Progress{Step: orchestrator.Deleting})
	}
	if err := o.failRemovalAt[orchestrator.Deleting]; err != nil {
		return err
	}
	if err := o.Fake.DeleteNode(ctx, name, nil); err != nil {
		return err
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	delete(o.c.cordoned, name)
	if _, seen := o.removals[name]; !seen {
		o.removals[name] = orchestrator.RemoveOptions{Unreachable: true}
	}
	for _, h := range o.c.hosts {
		if h.k3s && !h.unreachable && h.nodeName == name {
			return nil
		}
	}
	delete(o.c.nodes, name)
	return nil
}

func (o *fakeOrchestrator) ConsoleToken(ctx context.Context) (string, error) {
	o.called("ConsoleToken")
	if _, err := o.Fake.ConsoleToken(ctx); err != nil {
		return "", err
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	token := strings.Repeat("A", 25) + string(rune('A'+len(o.c.tokens)))
	o.c.tokens = append(o.c.tokens, token)
	return token, nil
}

func (o *fakeOrchestrator) ServeConsoleAt(ctx context.Context, host string) error {
	o.called("ServeConsoleAt %s", host)
	return o.Fake.ServeConsoleAt(ctx, host)
}

func (o *fakeOrchestrator) ServeDefaultHostsUnder(ctx context.Context, domain string) error {
	o.called("ServeDefaultHostsUnder %s", domain)
	if o.onDefaultHosts != nil {
		o.onDefaultHosts(domain)
	}
	return o.Fake.ServeDefaultHostsUnder(ctx, domain)
}

func (o *fakeOrchestrator) ClusterState(ctx context.Context) (model.ClusterState, error) {
	o.called("ClusterState")
	return o.Fake.ClusterState(ctx)
}

func (o *fakeOrchestrator) ReconcileACME(ctx context.Context, acme model.ACMEConfig, nodes []model.Node, tell func(orchestrator.Progress)) error {
	o.called("ReconcileACME %s %s", acme.Email, acme.Server)
	return o.Fake.ReconcileACME(ctx, acme, nodes, tell)
}

func (o *fakeOrchestrator) ReconcileFeatures(ctx context.Context, want model.ClusterFeatures, tell func(orchestrator.Progress)) error {
	o.called("ReconcileFeatures metrics_server=%t", want.MetricsServer)
	return o.Fake.ReconcileFeatures(ctx, want, tell)
}

func (o *fakeOrchestrator) ReconcileStorage(ctx context.Context, want model.StorageConfig, tell func(orchestrator.Progress)) error {
	o.called("ReconcileStorage %s", want.Default)
	return o.Fake.ReconcileStorage(ctx, want, tell)
}

func (c *fakeCluster) stopConsole() {
	c.orch.Fake.RunConsole(context.Background(), model.ConsoleSpec{}, nil, func(orchestrator.Progress) {})
	c.mu.Lock()
	defer c.mu.Unlock()
	c.consoleRuns = ""
}

func (o *fakeOrchestrator) called(format string, args ...any) {
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	o.calls = append(o.calls, fmt.Sprintf(format, args...))
}

func (o *fakeOrchestrator) Check(app model.App) error {
	o.called("Check %s", app.Name)
	return o.Fake.Check(app)
}

func (o *fakeOrchestrator) CheckOnCluster(ctx context.Context, app model.App) error {
	o.called("CheckOnCluster %s", app.Name)
	return o.Fake.CheckOnCluster(ctx, app)
}

func (o *fakeOrchestrator) Deploy(ctx context.Context, app model.App, step func(orchestrator.Progress)) error {
	o.called("Deploy %s", app.Name)
	if o.onDeploy != nil {
		if err := o.onDeploy(ctx); err != nil {
			return err
		}
	}
	if err := o.Fake.CheckOnCluster(ctx, app); err != nil {
		return err
	}
	o.c.mu.Lock()
	down, comeUp := o.c.servicesDown, o.c.servicesComeUp
	o.c.mu.Unlock()
	if down {
		const waiting = orchestrator.WaitingForCluster
		step(orchestrator.Progress{Step: waiting})
		items := []orchestrator.Progress{
			{Step: waiting, Item: "cert-manager", State: "0 of 1 running"},
			{Step: waiting, Item: "Traefik", State: "installing"},
			{Step: waiting, Item: "certificate issuer", State: "waiting for cert-manager"},
		}
		for _, p := range items {
			step(p)
		}
		if !comeUp {
			for _, p := range items {
				p.Outcome = orchestrator.Failed
				step(p)
			}
			return errors.New("the cluster isn't ready for apps: still waiting for the issuer default, Traefik")
		}
		for i, state := range []string{"1 of 1 running", "1 of 1 running", "ready"} {
			items[i].State, items[i].Outcome = state, orchestrator.Done
			step(items[i])
		}
		o.c.mu.Lock()
		o.c.servicesDown = false
		o.c.mu.Unlock()
	}
	if o.onItem != nil {
		told := step
		step = func(p orchestrator.Progress) {
			told(p)
			if p.Item != "" {
				o.onItem()
			}
		}
	}
	if err := o.Fake.Deploy(ctx, app, step); err != nil {
		return err
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	o.deployed[app.Name] = app
	if o.c.apps[app.Name] == nil {
		o.c.apps[app.Name] = map[string]bool{}
	}
	return nil
}

func (o *fakeOrchestrator) Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error {
	o.called("Certificate %s %s", app.Name, strings.Join(hosts, " "))
	const step = orchestrator.WaitingForCertificates
	tell(orchestrator.Progress{Step: step})
	for _, host := range hosts {
		tell(orchestrator.Progress{Step: step, Item: host, State: "requested"})
	}
	if o.onCertificate != nil {
		o.onCertificate()
	}
	if ctx.Err() != nil {
		for _, host := range hosts {
			tell(orchestrator.Progress{Step: step, Item: host, State: "requested", Outcome: orchestrator.Failed})
		}
		return context.Cause(ctx)
	}
	var err error
	for _, host := range hosts {
		if host != o.c.unissued {
			tell(orchestrator.Progress{Step: step, Item: host, State: "issued", Outcome: orchestrator.Done})
			continue
		}
		tell(orchestrator.Progress{Step: step, Item: host, State: "waiting for the challenge"})
		tell(orchestrator.Progress{Step: step, Item: host, State: "waiting for the challenge", Outcome: orchestrator.Failed})
		err = &orchestrator.NoCertificateError{Why: map[string]string{host: "the challenge is pending"}}
	}
	return err
}

func (o *fakeOrchestrator) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	o.called("Environments")
	envs, err := o.Fake.Environments(ctx)
	if err != nil || o.envs == nil {
		return envs, err
	}
	return slices.Clone(o.envs), nil
}

func (o *fakeOrchestrator) Fail(method string, err error) {
	o.Fake.Fail(method, err)
	o.c.mu.Lock()
	if o.failed == nil {
		o.failed = map[string]error{}
	}
	o.failed[method] = err
	o.c.mu.Unlock()
}

func cloneFakeAppState(s model.AppState) model.AppState {
	out := s
	out.Containers = slices.Clone(s.Containers)
	out.Cron = slices.Clone(s.Cron)
	out.Volumes = slices.Clone(s.Volumes)
	out.VolumeSpecs = slices.Clone(s.VolumeSpecs)
	out.Images = slices.Clone(s.Images)
	out.Hosts = slices.Clone(s.Hosts)
	return out
}

func (o *fakeOrchestrator) App(ctx context.Context, app model.AppRef) (model.AppState, error) {
	o.called("App %s", app.Name)
	if o.onApp != nil {
		o.onApp()
	}
	if o.states == nil {
		return o.Fake.App(ctx, app)
	}
	if ctx.Err() != nil {
		return model.AppState{}, context.Cause(ctx)
	}
	o.c.mu.Lock()
	failErr := o.failed["App"]
	o.c.mu.Unlock()
	if failErr != nil {
		return model.AppState{}, failErr
	}
	for _, s := range o.states {
		if s.Ref() == app {
			return cloneFakeAppState(s), nil
		}
	}
	return model.AppState{}, orchestrator.ErrNoApp
}

func (o *fakeOrchestrator) Apps(ctx context.Context) ([]model.AppState, error) {
	o.called("Apps")
	if o.onApps != nil {
		o.onApps()
	}
	apps, err := o.Fake.Apps(ctx)
	if err != nil || o.states == nil {
		return apps, err
	}
	out := make([]model.AppState, len(o.states))
	for i, s := range o.states {
		out[i] = cloneFakeAppState(s)
	}
	return out, nil
}

func (o *fakeOrchestrator) Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error {
	o.called("Remove %s", app.Name)
	if o.onRemove != nil {
		o.onRemove()
	}
	if o.onItem != nil {
		told := tell
		tell = func(p orchestrator.Progress) {
			told(p)
			if p.Item != "" {
				o.onItem()
			}
		}
	}
	if err := o.Fake.Remove(ctx, app, tell); err != nil {
		return err
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	delete(o.c.apps, app.Name)
	delete(o.deployed, app.Name)
	return nil
}

func (o *fakeOrchestrator) Logs(ctx context.Context, app model.AppRef, opts orchestrator.LogOptions, w io.Writer) error {
	o.called("Logs %s, tail %d, follow %t", app.Name, opts.Tail, opts.Follow)
	if o.onLogs != nil {
		o.onLogs()
	}
	return o.Fake.Logs(ctx, app, opts, w)
}

func (o *fakeOrchestrator) Nodes(ctx context.Context) ([]model.NodeState, error) {
	o.called("Nodes")
	if _, err := o.Fake.Nodes(ctx); err != nil {
		return nil, err
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	var nodes []model.NodeState
	for name, n := range o.c.nodes {
		readiness := model.NodeReady
		if n.readiness != nil {
			readiness = *n.readiness
		}
		s := model.NodeState{
			Name:          name,
			Address:       n.ip,
			PublicAddress: n.publicIP,
			Architecture:  n.arch,
			Version:       defaultEngine().Version,
			MemoryMiB:     1974,
			ControlPlane:  n.controlPlane,
			Readiness:     readiness,
			Cordoned:      n.cordoned || o.c.cordoned[name],
		}
		if n.noMemory {
			s.MemoryMiB = 0
		}
		nodes = append(nodes, s)
	}
	slices.SortFunc(nodes, func(a, b model.NodeState) int { return cmp.Compare(a.Name, b.Name) })
	return nodes, nil
}

func (o *fakeOrchestrator) made(prefix string) []string {
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	var out []string
	for _, call := range o.calls {
		if strings.HasPrefix(call, prefix) {
			out = append(out, call)
		}
	}
	return out
}

type fakeClusterNode struct {
	ip, publicIP, arch string
	controlPlane       bool
	readiness          *model.NodeReadiness
	cordoned           bool
	noMemory           bool
}

type fakeNode struct {
	target                 string
	key                    ssh.PublicKey
	arch                   string
	memMiB                 int
	private, public        netip.Addr
	k3s, server            bool
	nodeName               string
	zot                    bool
	version                string
	files                  map[string]string
	modes                  map[string]fs.FileMode
	owners                 map[string]string
	unreachable            bool
	failInstall, failStart bool
	noReach                bool
}

func imageArchive(t testing.TB) ([]byte, string) {
	t.Helper()
	return imageArchiveOf(t, 256)
}

func imageArchiveOf(t testing.TB, size int64) ([]byte, string) {
	t.Helper()
	img, err := random.Image(size, 1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	p, err := layout.Write(dir, empty.Index)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.AppendImage(img); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	if err := tw.AddFS(os.DirFS(dir)); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	digest, _ := img.Digest()
	return archive.Bytes(), digest.String()
}

func testCLIStorageProviders() []model.StorageProviderSpec {
	return []model.StorageProviderSpec{
		{
			Name:    "local",
			BuiltIn: true,
			Volume: model.VolumeCapabilities{
				Resize: model.ResizeNone,
				Bounds: model.VolumeSizeBounds{DefaultSize: "1Gi"},
			},
		},
		{
			Name:      "hetzner",
			Versioned: true,
			ProviderOptions: []model.StorageOptionSpec{
				{Name: "endpoint", Kind: model.StorageOptionURL},
				{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint"},
			},
			BackendOptions: []model.StorageOptionSpec{
				{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
			},
			Credentials: []model.StorageCredentialSpec{
				{Name: "token", DefaultSecretKey: "HCLOUD_TOKEN", Required: true},
			},
			Volume: model.VolumeCapabilities{
				Movable: true,
				Resize:  model.ResizeOnline,
				Bounds: model.VolumeSizeBounds{
					DefaultSize: "10Gi",
					MinUnits:    10,
					MaxUnits:    10000,
					UnitRule:    model.SizeUnitGBOrGiB,
				},
			},
		},
	}
}

func testHetznerProviderSpec() model.StorageProviderSpec {
	return testCLIStorageProviders()[1]
}

func testSetHetznerStorage(t testing.TB, d *clusterdir.Dir, fs string, makeDefault bool) {
	t.Helper()
	def := ""
	if makeDefault {
		def = "hetzner"
	}
	var backOpts map[string]string
	if fs != "" {
		backOpts = map[string]string{"fs": fs}
	}
	if err := d.SetStorageProvider("hetzner", clusterdir.StorageProviderEdit{
		Credentials:    map[string]string{"token": "${secrets.HCLOUD_TOKEN}"},
		BackendOptions: backOpts,
	}, testHetznerProviderSpec(), def); err != nil {
		t.Fatal(err)
	}
}

func testHetznerState(fs, secretHash, version string, ready bool) model.StorageProviderState {
	return model.StorageProviderState{
		Name:       "hetzner",
		Version:    version,
		SecretHash: secretHash,
		Ready:      ready,
		Backends: []model.StorageBackendState{{
			Name:    "hetzner",
			Options: map[string]string{"fs": fs},
			Ready:   ready,
		}},
	}
}

func newFakeCluster(t testing.TB) *fakeCluster {
	c := &fakeCluster{t: t, hosts: map[string]*fakeNode{}, nodes: map[string]fakeClusterNode{}, apps: map[string]map[string]bool{}, dns: map[string][]netip.Addr{}, refuses: map[string]bool{}, silent: map[string]bool{}}
	c.orch = &fakeOrchestrator{
		Fake: &orchestratortest.Fake{
			Volumes: map[string][]string{},
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: testCLIStorageProviders(),
			},
		},
		c: c, deployed: map[string]model.App{}, added: map[string]model.Node{}, removals: map[string]orchestrator.RemoveOptions{},
	}
	reg := c.startMTLSRegistry(ggcrregistry.New(ggcrregistry.Logger(log.New(io.Discard, "", 0))))
	c.registry = reg.Listener.Addr().String()

	files := map[string][]byte{}
	var sums strings.Builder
	c.consoles = map[string]string{}
	for _, arch := range []string{"amd64", "arm64"} {
		archive, digest := imageArchive(t)
		c.consoles[arch] = digest
		name := "server-linux-" + arch + ".tar"
		files[name] = archive
		fmt.Fprintf(&sums, "%x  %s\n", sha256.Sum256(archive), name)
	}
	files["sha256sums.txt"] = []byte(sums.String())
	release := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.downloads.Add(1)
		content, ok := files[strings.TrimPrefix(r.URL.Path, "/edge/")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Write(content)
	}))
	t.Cleanup(release.Close)
	c.release = release.URL + "/edge"
	return c
}

func (c *fakeCluster) host(target, addr string) *fakeNode {
	n := &fakeNode{target: target, key: testHostKey(c.t), arch: "x86_64", memMiB: 1974,
		private: netip.MustParseAddr(addr), public: netip.MustParseAddr("192.0.2.10"),
		files: map[string]string{}, modes: map[string]fs.FileMode{}, owners: map[string]string{}}
	c.hosts[target] = n
	return n
}

func (c *fakeCluster) cpHost() *fakeNode {
	var fallback *fakeNode
	for _, n := range c.hosts {
		if n.files[registry.ZotServerCert] != "" {
			if n.server {
				return n
			}
			fallback = n
		}
	}
	return fallback
}

func (c *fakeCluster) startMTLSRegistry(next http.Handler) *httptest.Server {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 {
			http.Error(w, "TLS 1.3 required", http.StatusUpgradeRequired)
			return
		}
		if len(r.TLS.VerifiedChains) == 0 || r.TLS.PeerCertificates[0].Subject.CommonName != "admin" {
			http.Error(w, "admin client cert required", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			c.mu.Lock()
			files := c.registryFilesLocked()
			c.mu.Unlock()
			if len(files) == 0 {
				return nil, errors.New("no registry TLS material on control plane")
			}
			caPEM := []byte(files[registry.ZotCACert])
			certPEM := []byte(files[registry.ZotServerCert])
			keyPEM := []byte(files[registry.ZotServerKey])
			cert, err := tls.X509KeyPair(certPEM, keyPEM)
			if err != nil {
				return nil, err
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, errors.New("invalid registry CA PEM")
			}
			return &tls.Config{
				MinVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{cert},
				ClientCAs:    pool,
				ClientAuth:   tls.RequireAndVerifyClientCert,
			}, nil
		},
	}
	srv.StartTLS()
	c.t.Cleanup(srv.Close)
	return srv
}

func (c *fakeCluster) registryFilesLocked() map[string]string {
	if cp := c.cpHost(); cp != nil {
		return map[string]string{
			registry.ZotCACert:     cp.files[registry.ZotCACert],
			registry.ZotServerCert: cp.files[registry.ZotServerCert],
			registry.ZotServerKey:  cp.files[registry.ZotServerKey],
			registry.ZotAdminCert:  cp.files[registry.ZotAdminCert],
			registry.ZotAdminKey:   cp.files[registry.ZotAdminKey],
			registry.ZotNodeCert:   cp.files[registry.ZotNodeCert],
			registry.ZotNodeKey:    cp.files[registry.ZotNodeKey],
		}
	}
	return c.lastRegistryFiles
}

func (c *fakeCluster) registryHost() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cp := c.cpHost(); cp != nil {
		return netip.AddrPortFrom(cp.private, registry.Port).String()
	}
	if c.lastRegistryAddr.IsValid() {
		return netip.AddrPortFrom(c.lastRegistryAddr, registry.Port).String()
	}
	return c.registry
}

func (c *fakeCluster) registryTLS() registry.TLS {
	c.mu.Lock()
	defer c.mu.Unlock()
	files := c.registryFilesLocked()
	if len(files) == 0 {
		return registry.TLS{}
	}
	return registry.TLS{
		CACert:     []byte(files[registry.ZotCACert]),
		ClientCert: []byte(files[registry.ZotAdminCert]),
		ClientKey:  []byte(files[registry.ZotAdminKey]),
	}
}

func (c *fakeCluster) nodeRegistryTLS() *model.RegistryTLS {
	c.mu.Lock()
	defer c.mu.Unlock()
	files := c.registryFilesLocked()
	if len(files) == 0 {
		return nil
	}
	if files[registry.ZotNodeCert] == "" || files[registry.ZotNodeKey] == "" {
		return nil
	}
	return &model.RegistryTLS{
		CACert:     []byte(files[registry.ZotCACert]),
		ClientCert: []byte(files[registry.ZotNodeCert]),
		ClientKey:  []byte(files[registry.ZotNodeKey]),
	}
}

func (c *fakeCluster) registryTransport() *http.Transport {
	tlsCfg := c.registryTLS()
	cert, err := tls.X509KeyPair(tlsCfg.ClientCert, tlsCfg.ClientKey)
	if err != nil {
		c.t.Fatalf("fake registry client cert: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(tlsCfg.CACert) {
		c.t.Fatal("fake registry CA cert invalid")
	}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", c.registry)
		},
		TLSClientConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			RootCAs:      pool,
			Certificates: []tls.Certificate{cert},
		},
	}
	c.t.Cleanup(tr.CloseIdleConnections)
	return tr
}

func (c *fakeCluster) registryOpt() ggcrremote.Option {
	return ggcrremote.WithTransport(c.registryTransport())
}

func (c *fakeCluster) registryHTTPClient() *http.Client {
	return &http.Client{Transport: c.registryTransport()}
}

func (c *fakeCluster) connect(ctx context.Context, target string, hostKey ssh.PublicKey) (remote, ssh.PublicKey, error) {
	if ctx.Err() != nil {
		return nil, nil, fmt.Errorf("connecting to %s: %w", target, ctx.Err())
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.hosts[target]
	if !ok || n.unreachable {
		return nil, nil, fmt.Errorf("connecting to %s: no route to host", target)
	}
	if hostKey != nil && !bytes.Equal(hostKey.Marshal(), n.key.Marshal()) {
		return nil, nil, fmt.Errorf("connecting to %s: %w", target, &sshclient.HostKeyMismatchError{
			Target: target,
			Got:    n.key,
			Pinned: []ssh.PublicKey{hostKey},
		})
	}
	return &fakeConn{c: c, n: n}, n.key, nil
}

func (c *fakeCluster) orchestrator(host orchestrator.Host) orchestrator.Orchestrator {
	if host != nil {
		c.mu.Lock()
		c.orch.hosts++
		c.mu.Unlock()
	}
	return c.orch
}

func (c *fakeCluster) ran(target, s string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.ContainsFunc(c.runs, func(r string) bool { return strings.HasPrefix(r, target+": ") && strings.Contains(r, s) })
}

type fakeConn struct {
	c *fakeCluster
	n *fakeNode
}

func (f *fakeConn) Close() error { return nil }

func (f *fakeConn) node() *fakeNode { return f.n }

func (f *fakeConn) RunStoppable(ctx context.Context, cmd string) (sshclient.Result, error) {
	if f.c.zotHolds != nil && strings.Contains(cmd, "zot serve") {
		select {
		case <-f.c.zotHolds:
		case <-ctx.Done():
			f.c.zotStopped.Store(true)
			return sshclient.Result{}, ctx.Err()
		}
	}
	return f.Run(ctx, cmd, nil)
}

func left(n *fakeNode) string {
	var has []string
	for path := range n.files {
		has = append(has, path)
	}
	sort.Strings(has)
	if n.k3s {
		has = append(has, "k3s")
	}
	if n.zot {
		has = append(has, "zot")
	}
	return strings.Join(has, " ")
}

func (f *fakeConn) Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode, owner string) error {
	if ctx.Err() != nil {
		if f.c.zotHolds != nil && strings.HasPrefix(file, registry.ZotDir+"/") {
			f.c.zotStopped.Store(true)
		}
		return ctx.Err()
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if file == AppliedCommitFile && f.c.onRecord != nil {
		f.c.onRecord()
	}
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	f.n.files[file] = string(data)
	f.n.modes[file] = mode
	f.n.owners[file] = owner
	if strings.HasPrefix(file, registry.ZotDir+"/") {
		if f.c.lastRegistryFiles == nil {
			f.c.lastRegistryFiles = map[string]string{}
		}
		f.c.lastRegistryFiles[file] = string(data)
		f.c.lastRegistryAddr = f.n.private
	}
	return nil
}

func (f *fakeConn) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	if _, port, _ := net.SplitHostPort(addr); port == "443" {
		f.c.mu.Lock()
		refuses, silent := f.c.refuses[addr], f.c.silent[addr]
		if refuses || silent {
			f.c.ingressDials = append(f.c.ingressDials, addr)
		}
		f.c.mu.Unlock()
		switch {
		case refuses:
			return nil, fmt.Errorf("forwarding to %s: ssh: rejected: connect failed (Connection refused)", addr)
		case silent:
			<-ctx.Done()
			return nil, fmt.Errorf("forwarding to %s: %w", addr, ctx.Err())
		}
		return f.c.ingress(addr), nil
	}
	if f.c.registry == "" {
		return nil, errors.New("no registry")
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp", f.c.registry)
}

func (f *fakeConn) Lock(ctx context.Context) (held, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	if f.c.locked {
		return nil, errors.New("another mooctl operation is running on this cluster; wait for it to finish")
	}
	f.c.locked = true
	f.c.lock = &fakeLock{c: f.c, done: make(chan struct{})}
	if f.c.onLock != nil {
		f.c.onLock()
	}
	return f.c.lock, nil
}

type fakeLock struct {
	c    *fakeCluster
	done chan struct{}
	once sync.Once
}

func (l *fakeLock) Done() <-chan struct{} { return l.done }
func (l *fakeLock) Close() error {
	l.once.Do(func() {
		l.c.mu.Lock()
		l.c.locked = false
		l.c.mu.Unlock()
		close(l.done)
	})
	return nil
}

func ok(stdout string) (sshclient.Result, error) {
	return sshclient.Result{Stdout: []byte(stdout)}, nil
}

func fail(code int, stderr string) (sshclient.Result, error) {
	return sshclient.Result{ExitCode: code, Stderr: []byte(stderr)}, nil
}

func (f *fakeConn) Run(ctx context.Context, cmd string, _ io.Reader) (sshclient.Result, error) {
	if ctx.Err() != nil {
		if f.c.zotHolds != nil && cmd == zotDirScript {
			f.c.zotStopped.Store(true)
		}
		return sshclient.Result{}, ctx.Err()
	}
	c, n := f.c, f.n
	c.mu.Lock()
	defer c.mu.Unlock()
	c.runs = append(c.runs, n.target+": "+cmd)
	switch {
	case strings.HasPrefix(cmd, "mkdir -p "):
		return ok("")
	case strings.HasPrefix(cmd, "cat "+registry.ZotDir+"/"):
		p := strings.TrimPrefix(cmd, "cat ")
		content, exists := n.files[p]
		if !exists {
			return fail(1, "cat: "+p+": No such file or directory")
		}
		return ok(content)
	case cmd == "rm -f "+AppliedCommitFile:
		delete(n.files, AppliedCommitFile)
		return ok("")
	case strings.Contains(cmd, "zot serve"):
		if c.zotFails {
			return fail(1, "zot doesn't answer at 10.0.0.2:5000")
		}
		n.zot = true
		return ok("")
	case cmd == ownUninstallScript:
		if c.ownUninstallFails {
			return fail(1, "rm: cannot remove the registry")
		}
		n.zot = false
		delete(n.files, AppliedCommitFile)
		for p := range n.files {
			if strings.HasPrefix(p, registry.ZotDir+"/") {
				delete(n.files, p)
			}
		}
		return ok("")
	}
	c.t.Errorf("the fake cluster has no answer to a script on %s:\n%s", n.target, cmd)
	return fail(127, "fake: unknown script")
}

func goArchOf(uname string) string {
	if uname == "x86_64" {
		return "amd64"
	}
	return "arm64"
}

type staticTokenAuth string

func (t staticTokenAuth) Authenticate(_ context.Context, r *http.Request) (auth.Principal, error) {
	if r.Header.Get("Authorization") != "Bearer "+string(t) {
		return auth.Principal{}, auth.ErrUnauthenticated
	}
	return auth.Principal{Subject: "admin", Method: auth.MethodSSHToken}, nil
}

type fakeServerRegistry struct {
	c *fakeCluster
}

func (r *fakeServerRegistry) dial(ctx context.Context, _ string) (net.Conn, error) {
	r.c.mu.Lock()
	addr := r.c.registry
	r.c.mu.Unlock()
	if addr == "" {
		return nil, errors.New("fake cluster has no registry listening")
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
}

func (r *fakeServerRegistry) ProxyHandler() http.Handler {
	target := &url.URL{Scheme: "https", Host: r.c.registryHost()}
	tr := r.c.registryTransport()
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.Host = target.Host
		},
		Transport:     tr,
		FlushInterval: -1,
	}
}

func (r *fakeServerRegistry) TagLive(ctx context.Context, repo, digest string) error {
	return registry.Tag(ctx, r.c.registryHost(), repo, digest, "live", r.dial, r.c.registryTLS())
}

func (r *fakeServerRegistry) PushedUnder(ctx context.Context, prefix string) ([]registry.Pushed, error) {
	return registry.PushedUnder(ctx, r.c.registryHost(), prefix, r.dial, r.c.registryTLS())
}

func (r *fakeServerRegistry) RemovePushed(ctx context.Context, pushed []registry.Pushed) error {
	return registry.RemovePushed(ctx, r.c.registryHost(), pushed, r.dial, r.c.registryTLS())
}
func (r *fakeServerRegistry) NodePullTLS() (string, *model.RegistryTLS) {
	if r.c == nil {
		return "", nil
	}
	return r.c.registryHost(), r.c.nodeRegistryTLS()
}

func (c *fakeCluster) ensureStateStore(ctx context.Context, cl clusterdir.Cluster) (*sqlite.Store, error) {
	c.mu.Lock()
	st := c.stateStore
	if st == nil {
		opened, err := sqlite.Open(context.Background(), filepath.Join(c.t.TempDir(), "server.db"))
		if err != nil {
			c.mu.Unlock()
			return nil, err
		}
		c.stateStore = opened
		c.t.Cleanup(func() { _ = opened.Close() })
		st = opened
	}
	c.mu.Unlock()

	cur, err := st.GetClusterState(ctx)
	if errors.Is(err, store.ErrNotFound) {
		live, _ := c.orch.Fake.ClusterState(ctx)
		defStorage := cl.Storage.EffectiveDefault()
		if defStorage != "local" {
			foundLive := false
			for _, ps := range live.Storage {
				for _, b := range ps.Backends {
					if b.Name == defStorage {
						foundLive = true
					}
				}
			}
			if !foundLive {
				defStorage = "local"
			}
		}
		_, err = st.PutClusterState(ctx, store.ClusterRecord{
			Ref: cl.Ref,
			Engine: store.EngineSpec{
				Type:    cl.Engine.Type,
				Version: cl.Engine.Version,
			},
			Domain:   live.Domain,
			ACME:     live.ACME,
			Features: live.Features,
			Storage: store.ClusterStorage{
				Default: defStorage,
			},
			UpdatedAt: time.Now().UTC(),
		}, 0)
		return st, err
	}
	if err != nil {
		return nil, err
	}
	if cur.Source == "" {
		live, _ := c.orch.Fake.ClusterState(ctx)
		wantDef := cl.Storage.EffectiveDefault()
		if wantDef != "local" {
			foundLive := false
			for _, ps := range live.Storage {
				for _, b := range ps.Backends {
					if b.Name == wantDef {
						foundLive = true
					}
				}
			}
			if !foundLive {
				wantDef = "local"
			}
		}
		if cur.Domain != live.Domain || cur.Storage.Default != wantDef {
			cur.Domain = live.Domain
			cur.Storage.Default = wantDef
			cur.UpdatedAt = time.Now().UTC()
			if _, err := st.PutClusterState(ctx, cur, cur.Revision); err != nil && !errors.Is(err, store.ErrRevisionMismatch) {
				return nil, err
			}
		}
	}
	return st, nil
}

func (c *fakeCluster) inProcessAPIClient(ctx context.Context, _ remote, cl clusterdir.Cluster, orch orchestrator.Orchestrator) (*apiclient.Client, func(), error) {
	const testTok = "mst_inprocess_test_token"
	st, err := c.ensureStateStore(ctx, cl)
	if err != nil {
		return nil, func() {}, err
	}
	var opts []server.ServiceOption
	c.mu.Lock()
	hasReg := len(c.registryFilesLocked()) > 0
	c.mu.Unlock()
	if hasReg {
		opts = append(opts, server.WithRegistry(&fakeServerRegistry{c: c}))
	}
	svc := server.NewServiceWithOptions(orch, st, "boot-fake-cli", opts...)
	srv := server.NewWithAuthenticator(svc, nil, staticTokenAuth(testTok))
	ts := httptest.NewServer(srv)
	client, err := apiclient.NewWithHTTPClient(ts.URL, testTok, ts.Client(), nil)
	if err != nil {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
		return nil, func() {}, err
	}
	return client, func() {
		ts.Close()
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		svc.Shutdown(shutCtx)
		srv.Wait()
	}, nil
}

func fakeEnvFor(c *fakeCluster, home string, out *bytes.Buffer) Env {
	return Env{Home: home, ConfigDir: home + "/.config", CacheDir: home + "/.cache", LocalUser: "op", Stdout: out, Stderr: out, Root: home + "/clusters", Connect: c.connect, Exit: func(int) {}, Release: c.release, ReleaseSet: c.releaseSet, BuildInfo: c.buildInfo, Orchestrator: c.orchestrator, APIClient: c.inProcessAPIClient, Lookup: c.lookup}
}

func (c *fakeCluster) ingress(addr string) net.Conn {
	client, server := net.Pipe()
	c.mu.Lock()
	c.ingressDials = append(c.ingressDials, addr)
	c.mu.Unlock()
	go func() {
		defer server.Close()
		server.SetDeadline(time.Now().Add(time.Minute))
		conn := tls.Server(server, &tls.Config{GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			c.mu.Lock()
			uncertified, ended, early := c.hostUncertified, c.hostCertificateEnded, c.hostCertificateEarly
			c.mu.Unlock()
			cert := ingressCert()
			if host := c.orch.Fake.ConsoleHost(); host != "" && hello.ServerName == host && !uncertified {
				until := time.Now().Add(24 * time.Hour)
				switch {
				case ended:
					until = time.Now().Add(-24 * time.Hour)
				case early:
					until = time.Now().Add(72 * time.Hour)
				}
				cert = certificateUntil(until, host)
			}
			return &cert, nil
		}})
		req, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			return
		}
		status := http.StatusNotFound
		_, atAddress := netip.ParseAddr(strings.Trim(req.Host, "[]"))
		served := atAddress == nil || req.Host == c.orch.Fake.ConsoleHost()
		c.mu.Lock()
		stalls := false
		if c.consoleRuns != "" && served && req.URL.Path == "/console/login" {
			c.pageProbes++
			if c.pageProbes > c.consolePageAfter {
				status, stalls = http.StatusOK, c.consolePageStalls
			}
		}
		c.mu.Unlock()
		if stalls {
			conn.Read(make([]byte, 1))
			return
		}
		fmt.Fprintf(conn, "HTTP/1.1 %d %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", status, http.StatusText(status))
	}()
	return client
}

var ingressCert = sync.OnceValue(func() tls.Certificate { return certificateUntil(time.Now().Add(24 * time.Hour)) })

func certificateUntil(until time.Time, hosts ...string) tls.Certificate {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: until.Add(-48 * time.Hour), NotAfter: until, DNSNames: hosts}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		panic(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func hasApp(t testing.TB, c *fakeCluster) {
	t.Helper()
	app := model.App{Project: "acme", Environment: "main", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}
	if err := c.orch.Fake.Deploy(t.Context(), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
}

func (c *fakeCluster) dropLock() {
	c.mu.Lock()
	lock := c.lock
	c.mu.Unlock()
	lock.Close()
}

func headOf(t testing.TB, home string) string {
	t.Helper()
	return git(t, prodDir(t, home).Path, "rev-parse", "HEAD")
}

func withRemote(t testing.TB, c *fakeCluster, home string) string {
	t.Helper()
	remote := filepath.Join(t.TempDir(), "remote.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	mustRun(t, c, home, "cluster", "remote", remote)
	return remote
}

func prodWithANode(t testing.TB) (*fakeCluster, string) {
	t.Helper()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
	return c, home
}

func setClusterDomain(t testing.TB, ctx context.Context, c *fakeCluster, home, domain string) (stdout, stderr string, err error) {
	t.Helper()
	d := prodDir(t, home)
	if err := d.SetDomain(domain); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &errOut
	err = New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "apply", "-y"})
	return out.String(), errOut.String(), err
}

func testCPPin(t testing.TB, home, ref string) (hostkeys.ControlPlanePin, bool) {
	t.Helper()
	st, err := hostkeys.Load(home + "/.config")
	if err != nil {
		t.Fatalf("hostkeys.Load: %v", err)
	}
	return st.Lookup(ref)
}

func testServerState(t testing.TB, c *fakeCluster, home string) (cluster.State, bool) {
	t.Helper()
	d := prodDir(t, home)
	c.mu.Lock()
	st := c.stateStore
	c.mu.Unlock()
	var rec *store.ClusterRecord
	var nodeRecs []store.NodeRecord
	if st != nil {
		if r, err := st.GetClusterState(context.Background()); err == nil {
			rec = &r
		}
		if ns, err := st.ListNodes(context.Background()); err == nil {
			nodeRecs = ns
		}
	}
	liveNodes, _ := c.orch.Nodes(context.Background())
	liveState, _ := c.orch.ClusterState(context.Background())
	pin, hasPin := testCPPin(t, home, d.Cluster.Ref)
	var pinPtr *hostkeys.ControlPlanePin
	if hasPin {
		pinPtr = &pin
	}
	return cluster.StateFromServer(rec, nodeRecs, liveNodes, liveState, pinPtr)
}

func testServerNode(t testing.TB, c *fakeCluster, home, name string) (cluster.Node, bool) {
	t.Helper()
	st, ok := testServerState(t, c, home)
	if !ok {
		return cluster.Node{}, false
	}
	for _, n := range st.Nodes {
		if n.Name == name {
			return n, true
		}
	}
	return cluster.Node{}, false
}

func testMutateServerState(t testing.TB, c *fakeCluster, home string, fn func(*store.ClusterRecord)) {
	t.Helper()
	d := prodDir(t, home)
	st, err := c.ensureStateStore(context.Background(), d.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := st.GetClusterState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	fn(&rec)
	rec.UpdatedAt = time.Now().UTC()
	if _, err := st.PutClusterState(context.Background(), rec, rec.Revision); err != nil {
		t.Fatal(err)
	}
}

func unchanged(t testing.TB, c *fakeCluster, home, head string) {
	t.Helper()
	d := prodDir(t, home)
	if d.Cluster.Domain != "" {
		t.Errorf("the cluster file holds the domain %q", d.Cluster.Domain)
	}
	if got := git(t, d.Path, "rev-parse", "HEAD"); got != head {
		t.Errorf("the cluster directory is at %s (%s), want it left at %s", got, git(t, d.Path, "log", "-1", "--format=%s"), head)
	}
	if status := git(t, d.Path, "status", "--porcelain"); status != "" {
		t.Errorf("the cluster directory has changes that aren't committed:\n%s", status)
	}
	if host := c.orch.Fake.ConsoleHost(); host != "" {
		t.Errorf("the console is served at %q", host)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.locked {
		t.Error("the operation lock is held")
	}
}
