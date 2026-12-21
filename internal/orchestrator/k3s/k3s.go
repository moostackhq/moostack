package k3s

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

// DefaultVersion is the default k3s version for new clusters.
const DefaultVersion = "v1.37.2+k3s1"

const kubeconfigFile = "/etc/rancher/k3s/k3s.yaml"

func init() {
	klog.SetLogger(logr.Discard())
}

var requestTimeout = time.Minute

type Backend struct {
	mu               sync.Mutex
	host             orchestrator.Host
	cluster          Cluster
	hasClusterConfig bool
	api              *api
	drivers          []storageDriver
	pendingNodes     []model.Node
}

type Cluster struct {
	Version            string
	CertManagerVersion string
	Email              string
	ACMEServer         string
	ACMECA             string
	Registry           string
	RegistryPort       uint16
	ControlPlane       netip.Addr
}

type api struct {
	config         *rest.Config
	client         kubernetes.Interface
	streams        kubernetes.Interface
	dynamic        dynamic.Interface
	listed         metadata.Interface
	mapper         *restmapper.DeferredDiscoveryRESTMapper
	now            func() time.Time
	rollbackBudget time.Duration
	pollInterval   time.Duration
}

func (c Cluster) acmeConfig() model.ACMEConfig {
	return model.ACMEConfig{
		Email:  c.Email,
		Server: c.ACMEServer,
		CA:     c.ACMECA,
	}
}

func (b *Backend) ClusterConfig() Cluster {
	return b.clusterSnapshot()
}

func (b *Backend) setPendingNodes(pending []model.Node, leaving string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pendingNodes = normalizePendingNodes(pending, model.Node{}, leaving)
}

func (b *Backend) prunePendingNode(name string) {
	if name == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pendingNodes = normalizePendingNodes(b.pendingNodes, model.Node{}, name)
}

func (b *Backend) effectivePendingNodes(ctx context.Context, extra model.Node, leaving string) []model.Node {
	if ctxPending, ok := orchestrator.PendingNodes(ctx); ok {
		return normalizePendingNodes(ctxPending, extra, leaving)
	}
	b.mu.Lock()
	cached := slices.Clone(b.pendingNodes)
	b.mu.Unlock()
	return normalizePendingNodes(cached, extra, leaving)
}

func normalizePendingNodes(base []model.Node, extra model.Node, leaving string) []model.Node {
	var out []model.Node
	seen := make(map[string]bool, len(base)+1)
	if extra.Name != "" && extra.Name != leaving {
		out = append(out, extra)
		seen[extra.Name] = true
	}
	for _, n := range base {
		if n.Name == "" || n.Name == leaving || seen[n.Name] {
			continue
		}
		out = append(out, n)
		seen[n.Name] = true
	}
	return out
}

func New(config *rest.Config) (*Backend, error) {
	return newBackendWithConfig(config, Cluster{}, false)
}

func NewWithConfig(config *rest.Config, cluster Cluster) (*Backend, error) {
	return newBackendWithConfig(config, cluster, true)
}

func newBackendWithConfig(config *rest.Config, cluster Cluster, configured bool) (*Backend, error) {
	a, err := newAPI(config)
	if err != nil {
		return nil, err
	}
	return &Backend{api: a, cluster: cluster, hasClusterConfig: configured}, nil
}

func InCluster() (*Backend, error) {
	return inClusterWithConfig(Cluster{}, false)
}

func InClusterWithConfig(cluster Cluster) (*Backend, error) {
	return inClusterWithConfig(cluster, true)
}

func inClusterWithConfig(cluster Cluster, configured bool) (*Backend, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	return newBackendWithConfig(config, cluster, configured)
}

func Through(host orchestrator.Host, cluster Cluster) *Backend {
	return &Backend{host: host, cluster: cluster, hasClusterConfig: true}
}

func newAPI(config *rest.Config) (*api, error) {
	if config == nil {
		return nil, errors.New("cluster REST config is nil")
	}
	config = rest.CopyConfig(config)
	if config.QPS == 0 {
		config.QPS = 50
	}
	if config.Burst == 0 {
		config.Burst = 100
	}
	config.WarningHandler = rest.NoWarnings{}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	listed, err := metadata.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	unbounded := rest.CopyConfig(config)
	unbounded.Timeout = 0
	streams, err := kubernetes.NewForConfig(unbounded)
	if err != nil {
		return nil, err
	}
	return &api{
		config:  config,
		client:  client,
		streams: streams,
		dynamic: dyn,
		listed:  listed,
		mapper:  restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(client.Discovery())),
	}, nil
}

func (b *Backend) connect(ctx context.Context) (*api, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.api != nil {
		return b.api, nil
	}
	if b.host == nil {
		return nil, errNoControlPlane
	}
	a, err := connectThrough(ctx, b.host)
	if err != nil {
		return nil, err
	}
	b.api = a
	return a, nil
}

func connectThrough(ctx context.Context, host orchestrator.Host) (*api, error) {
	kubeconfig, err := host.Run(ctx, "cat "+kubeconfigFile, nil)
	if err != nil {
		return nil, fmt.Errorf("reading the control plane's %s: %w", kubeconfigFile, err)
	}
	config, ok := restConfig([]byte(kubeconfig))
	if !ok {
		return nil, fmt.Errorf("the control plane's %s isn't a kubeconfig", kubeconfigFile)
	}
	config.Dial = func(ctx context.Context, _, addr string) (net.Conn, error) { return host.DialTCP(ctx, addr) }
	config.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	config.Timeout = requestTimeout
	a, err := newAPI(config)
	if err != nil {
		return nil, fmt.Errorf("the control plane's %s can't be connected with", kubeconfigFile)
	}
	return a, nil
}

func restConfig(kubeconfig []byte) (*rest.Config, bool) {
	c, err := clientcmd.Load(kubeconfig)
	if err != nil {
		return nil, false
	}
	current := c.Contexts[c.CurrentContext]
	if current == nil {
		return nil, false
	}
	cluster, user := c.Clusters[current.Cluster], c.AuthInfos[current.AuthInfo]
	if cluster == nil || user == nil || cluster.Server == "" {
		return nil, false
	}
	if (len(user.ClientCertificateData) == 0) != (len(user.ClientKeyData) == 0) {
		return nil, false
	}
	return &rest.Config{
		Host:        cluster.Server,
		BearerToken: user.Token,
		Username:    user.Username,
		Password:    user.Password,
		TLSClientConfig: rest.TLSClientConfig{
			ServerName: cluster.TLSServerName,
			CAData:     cluster.CertificateAuthorityData,
			CertData:   user.ClientCertificateData,
			KeyData:    user.ClientKeyData,
		},
	}, true
}

func (a *api) mapping(ctx context.Context, gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	m, err := a.mapper.RESTMappingWithContext(ctx, gk, versions...)
	if meta.IsNoMatchError(err) {
		a.mapper.ResetWithContext(ctx)
		m, err = a.mapper.RESTMappingWithContext(ctx, gk, versions...)
	}
	return m, err
}

var errNotInTime = errors.New("not in time")

func poll(ctx context.Context, timeout, interval time.Duration, done func(ctx context.Context) (bool, error)) error {
	timed, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	wait := min(25*time.Millisecond, interval)
	for {
		ok, err := done(timed)
		if err == nil && ok {
			return nil
		}
		if err != nil && timed.Err() == nil {
			return err
		}
		if timed.Err() == nil {
			select {
			case <-timed.Done():
			case <-time.After(wait):
				wait = min(wait*2, interval)
				continue
			}
		}
		if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return context.Cause(ctx)
		}
		return errNotInTime
	}
}

type item struct {
	name, state string
	done        bool
}

type items struct {
	tell    func(orchestrator.Progress)
	step    orchestrator.Step
	gone    string
	waiting []item
}

func (t *items) are(now ...item) {
	for _, w := range t.waiting {
		if !slices.ContainsFunc(now, func(n item) bool { return n.name == w.name }) {
			t.tell(orchestrator.Progress{Step: t.step, Item: w.name, State: cmp.Or(t.gone, "removed"), Outcome: orchestrator.Done})
		}
	}
	t.waiting = nil
	for _, n := range now {
		p := orchestrator.Progress{Step: t.step, Item: n.name, State: n.state}
		if n.done {
			p.Outcome = orchestrator.Done
		} else {
			t.waiting = append(t.waiting, n)
		}
		t.tell(p)
	}
}

func (t *items) fail() {
	for _, w := range t.waiting {
		t.tell(orchestrator.Progress{Step: t.step, Item: w.name, State: w.state, Outcome: orchestrator.Failed})
	}
	t.waiting = nil
}

var _ orchestrator.Orchestrator = (*Backend)(nil)
