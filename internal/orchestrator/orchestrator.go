package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/model"
)

type Reader interface {
	Environments(ctx context.Context) ([]model.EnvironmentRef, error)
	Apps(ctx context.Context) ([]model.AppState, error)
	Running(ctx context.Context) ([]model.Running, error)
	ContainerLogs(ctx context.Context, id string, o LogOptions, w io.Writer) error
	Nodes(ctx context.Context) ([]model.NodeState, error)
}

type Capabilities struct {
	MetricsServer    bool
	InClusterBuilds  bool
	StorageProviders []model.StorageProviderSpec
}

type Orchestrator interface {
	Reader

	Capabilities() Capabilities
	IsReservedScope(name string) bool
	ClusterState(ctx context.Context) (model.ClusterState, error)
	ReconcileACME(ctx context.Context, acme model.ACMEConfig, nodes []model.Node, tell func(Progress)) error
	ReconcileFeatures(ctx context.Context, want model.ClusterFeatures, tell func(Progress)) error
	ReconcileStorage(ctx context.Context, want model.StorageConfig, tell func(Progress)) error
	StorageCredentials(ctx context.Context, provider string) (map[string]string, error)

	Check(app model.App) error
	CheckOnCluster(ctx context.Context, app model.App) error
	App(ctx context.Context, app model.AppRef) (model.AppState, error)
	AppSecrets(ctx context.Context, app model.AppRef) (map[string]string, error)
	PutAppSecrets(ctx context.Context, app model.AppRef, secrets map[string]string) error
	Deploy(ctx context.Context, app model.App, tell func(Progress)) error
	Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(Progress)) error
	Remove(ctx context.Context, app model.AppRef, tell func(Progress)) error
	Logs(ctx context.Context, app model.AppRef, o LogOptions, w io.Writer) error
	Exec(ctx context.Context, app model.AppRef, o ExecOptions) error

	Preflight(ctx context.Context, host Host, want NodeRequest) (model.Node, error)
	AddNode(ctx context.Context, host Host, n model.Node, tell func(Progress)) error
	JoinNode(ctx context.Context, host Host, n model.Node, bundle model.JoinBundle, tell func(Progress)) error
	RemoveNode(ctx context.Context, name string, host Host, o RemoveOptions, tell func(Progress)) error
	Uninstall(ctx context.Context, host Host, n model.Node) error

	CreateJoinToken(ctx context.Context, ttl time.Duration) (model.JoinToken, error)
	DeleteJoinToken(ctx context.Context, id string) error
	ReconcileNodeIsolation(ctx context.Context, pending []model.Node, leaving string) error
	ReconcileNodeCertificates(ctx context.Context, acme model.ACMEConfig, added model.Node, leaving string) error
	DrainNode(ctx context.Context, name string, o RemoveOptions, tell func(Progress)) error
	UncordonNode(ctx context.Context, name string) error
	DeleteNode(ctx context.Context, name string, tell func(Progress)) error
	WaitNodeReady(ctx context.Context, n model.Node, tell func(Progress)) error
	NodeVolumes(ctx context.Context, name string) ([]string, error)
	RenderWorkerJoinScript(cfg model.WorkerJoinScriptConfig) (string, error)
	RenderWorkerJoinPayload(n model.Node, bundle model.JoinBundle) (model.WorkerJoinPayload, error)
	NodeUninstallCommand() string
	ServerTLSCA(ctx context.Context) (string, error)

	RunConsole(ctx context.Context, console model.ConsoleSpec, addresses []netip.Addr, tell func(Progress)) error
	ConsoleToken(ctx context.Context) (string, error)
	ServerAPIToken(ctx context.Context) (string, error)
	BackfillAppExecAccess(ctx context.Context) error
	ServeConsoleAt(ctx context.Context, host string) error
	ServeDefaultHostsUnder(ctx context.Context, domain string) error

	RunBuildJob(ctx context.Context, spec model.BuildJobSpec, onLog func(line string)) (model.BuildJobResult, error)
}

var ErrNoApp = errors.New("no such app")

var ErrNoReplicas = errors.New("the app has no replicas")

var ErrNoContainer = errors.New("no such running container")

var ErrLockLost = errors.New("the connection that holds the operation lock dropped")

type lockKey struct{}

type pendingNodesKey struct{}

type deployIDKey struct{}

func WithDeployID(ctx context.Context, id string) context.Context {
	if id == "" {
		return ctx
	}
	return context.WithValue(ctx, deployIDKey{}, id)
}

func DeployID(ctx context.Context) string {
	id, _ := ctx.Value(deployIDKey{}).(string)
	return id
}

func WithPendingNodes(ctx context.Context, nodes []model.Node) context.Context {
	cloned := []model.Node{}
	if len(nodes) > 0 {
		cloned = slices.Clone(nodes)
	}
	return context.WithValue(ctx, pendingNodesKey{}, cloned)
}

func PendingNodes(ctx context.Context) ([]model.Node, bool) {
	nodes, ok := ctx.Value(pendingNodesKey{}).([]model.Node)
	if !ok {
		return nil, false
	}
	return slices.Clone(nodes), true
}

type lockNode struct {
	lost     <-chan struct{}
	combined <-chan struct{}
	parent   *lockNode
}

func WithLock(ctx context.Context, lost <-chan struct{}) context.Context {
	if lost == nil {
		return ctx
	}
	prev, _ := ctx.Value(lockKey{}).(*lockNode)
	combined := lost
	if prev != nil {
		merged := make(chan struct{})
		parentCh := prev.combined
		go func() {
			select {
			case <-lost:
				close(merged)
			case <-parentCh:
				close(merged)
			case <-ctx.Done():
				select {
				case <-lost:
					close(merged)
				case <-parentCh:
					close(merged)
				default:
				}
			}
		}()
		combined = merged
	}
	return context.WithValue(ctx, lockKey{}, &lockNode{lost: lost, combined: combined, parent: prev})
}

func LockLost(ctx context.Context) <-chan struct{} {
	node, _ := ctx.Value(lockKey{}).(*lockNode)
	if node == nil {
		return nil
	}
	return node.combined
}

func IsLockLost(ctx context.Context, err error) bool {
	if errors.Is(err, ErrLockLost) || errors.Is(context.Cause(ctx), ErrLockLost) {
		return true
	}
	for node, _ := ctx.Value(lockKey{}).(*lockNode); node != nil; node = node.parent {
		if node.lost != nil {
			select {
			case <-node.lost:
				return true
			default:
			}
		}
	}
	return false
}

type NoCertificateError struct {
	Why map[string]string
}

func (e *NoCertificateError) Error() string {
	var hosts []string
	for _, host := range slices.Sorted(maps.Keys(e.Why)) {
		hosts = append(hosts, fmt.Sprintf("%s has no certificate yet: %s", host, e.Why[host]))
	}
	return strings.Join(hosts, "; ")
}

type Progress struct {
	Step    Step
	Item    string
	State   string
	Outcome Outcome
}

type Outcome int

const (
	Waiting Outcome = iota
	Done
	Failed
)

type Step int

const (
	WaitingForCluster Step = iota
	Applying
	WaitingForReady
	RollingBack
	WaitingForCertificates
	Removing

	Installing
	Starting
	WaitingForNode
	Draining
	Uninstalling
	Deleting

	WaitingForConsole
)

type LogOptions struct {
	Tail   int
	Follow bool
}

type TerminalSize struct {
	Width  uint16
	Height uint16
}

type ExitError struct {
	Code int
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("exit status %d", e.Code)
}

type NodeRequest struct {
	Name           string
	ControlPlane   bool
	PrivateAddress netip.Addr
}

type RemoveOptions struct {
	LoseVolumes bool
	Unreachable bool
}

type VolumesError struct {
	Node    string
	Volumes []string
}

func (e *VolumesError) Error() string {
	return fmt.Sprintf("%s holds the volumes %s, which go with it", e.Node, strings.Join(e.Volumes, ", "))
}

func LabelTaken(route, label, app, other string) error {
	return &model.ValidationError{
		Field:   model.FieldRouteDefaultHost,
		Target:  route,
		Message: fmt.Sprintf("%s is the default host of %s's %s already; rename the app or the route", label, app, other),
	}
}

func DefaultHostTaken(route, host, app string) error {
	return &model.ValidationError{
		Field:   model.FieldRouteDefaultHost,
		Target:  route,
		Message: fmt.Sprintf("%s is a host of %s already; rename the app or the route", host, app),
	}
}

func HostTaken(route, host, app, other string) error {
	return &model.ValidationError{
		Field:   model.FieldRouteHost,
		Target:  route,
		Message: fmt.Sprintf("%s is the default host of %s's %s already; give another host", host, app, other),
	}
}

func HostServed(route, host, app string) error {
	return &model.ValidationError{
		Field:   model.FieldRouteHost,
		Target:  route,
		Message: fmt.Sprintf("%s is a host of %s already; give another host", host, app),
	}
}

func DefaultHostServed(app, route, host, other string) error {
	return fmt.Errorf("%s, the default host of %s's %s, is a host of %s already; give that host up or rename the route", host, app, route, other)
}

func ConsoleHostServed(host, other string) error {
	return fmt.Errorf("%s, the console's host, is a host of %s already; give that host up or choose another domain", host, other)
}

func AppTaken(other, app model.AppRef) error {
	return fmt.Errorf("the cluster has %s, named as %s is; name the project, the environment or the app otherwise", other, app)
}

func DefaultHostUnder(app, route, domain string) (string, error) {
	label := model.DefaultHostLabel(app, route)
	host := label + "." + domain
	refused := func(format string, args ...any) (string, error) {
		return "", fmt.Errorf("the default host of %s's %s: %s", app, route, fmt.Sprintf(format, args...))
	}
	switch {
	case strings.Contains(label, "."):
		return refused("%.300q isn't one label of a host name", label)
	case len(host) > 253:
		return refused("%s under %s is longer than 253 characters; shorten the app's name or the route's, or give a shorter domain", label, domain)
	}
	if err := model.CheckHost(host); err != nil {
		return refused("%v", err)
	}
	return host, nil
}

type Host interface {
	Run(ctx context.Context, cmd string, stdin io.Reader) (string, error)
	RunStoppable(ctx context.Context, cmd string) (string, error)
	Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error
	DialTCP(ctx context.Context, addr string) (net.Conn, error)
}
