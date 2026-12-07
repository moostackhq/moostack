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
	"regexp"
	"slices"
	"strings"

	"github.com/moostackhq/moostack/internal/model"
)

type Orchestrator interface {
	Check(app model.App) error
	CheckOnCluster(ctx context.Context, app model.App) error
	Deploy(ctx context.Context, app model.App, tell func(Progress)) error
	Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(Progress)) error
	Remove(ctx context.Context, app model.AppRef, tell func(Progress)) error
	Environment(ctx context.Context, project, environment string) (Environment, error)
	RemoveEnvironment(ctx context.Context, e Environment, tell func(Progress)) error
	Logs(ctx context.Context, app model.AppRef, o LogOptions, w io.Writer) error
	Apps(ctx context.Context) ([]model.AppState, error)
	Running(ctx context.Context) ([]model.Running, error)
	ContainerLogs(ctx context.Context, id string, o LogOptions, w io.Writer) error

	Preflight(ctx context.Context, host Host, want NodeRequest) (model.Node, error)
	AddNode(ctx context.Context, host Host, n model.Node, tell func(Progress)) error
	RemoveNode(ctx context.Context, name string, host Host, o RemoveOptions, tell func(Progress)) error
	Uninstall(ctx context.Context, host Host, n model.Node) error
	Nodes(ctx context.Context) ([]model.NodeState, error)

	RunConsole(ctx context.Context, image string, addresses []netip.Addr, tell func(Progress)) error
	ConsoleToken(ctx context.Context) (string, error)
	ServeConsoleAt(ctx context.Context, host string) error
	ServeDefaultHostsUnder(ctx context.Context, domain string) error

	Can() Capabilities
}

var ErrNoApp = errors.New("no such app")

var ErrNoEnvironment = errors.New("no such environment")

var ErrEnvironmentChanged = errors.New("holds apps it wasn't read with")

type Environment struct {
	Project, Name string
	ID            string
	Apps          []EnvironmentApp
}

type EnvironmentApp struct {
	Name, ID string
}

var ErrNoReplicas = errors.New("the app has no replicas")

var ErrNoContainer = errors.New("no such running container")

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
	App     string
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

var hostName = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)*[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func CheckHost(host string) error {
	if len(host) > 253 || !hostName.MatchString(host) {
		return fmt.Errorf("%.300q isn't a host name", host)
	}
	return nil
}

func LabelTaken(container, label, app, other string) error {
	return fmt.Errorf("containers: %s: default_host: %s is the default host of %s's %s already; rename the app or the container", container, label, app, other)
}

func DefaultHostTaken(container, host, app string) error {
	return fmt.Errorf("containers: %s: default_host: %s is a host of %s already; rename the app or the container", container, host, app)
}

func HostTaken(container, host, app, other string) error {
	return fmt.Errorf("containers: %s: host: %s is the default host of %s's %s already; give another host", container, host, app, other)
}

func DefaultHostServed(app, container, host, other string) error {
	return fmt.Errorf("%s, the default host of %s's %s, is a host of %s already; give that host up or rename the container", host, app, container, other)
}

func Taken(object, owner, app string) error {
	return fmt.Errorf("%s is %s's; name %s's otherwise", object, owner, app)
}

func ChartTaken(name string, app model.AppRef) error {
	return fmt.Errorf("the cluster has a chart %s that isn't the one of %s; name the project, the environment or the app otherwise", name, app)
}

func EnvironmentTaken(project, environment string, app model.AppRef) error {
	return fmt.Errorf("the cluster has %s's environment %s, named as %s's environment %s is; name the project or the environment otherwise", project, environment, app.Project, app.Environment)
}

func EnvironmentChanged(project, environment string) error {
	return fmt.Errorf("%s's environment %s %w", project, environment, ErrEnvironmentChanged)
}

func DefaultHostUnder(app, container, domain string) (string, error) {
	label := model.DefaultHostLabel(app, container)
	host := label + "." + domain
	refused := func(format string, args ...any) (string, error) {
		return "", fmt.Errorf("the default host of %s's %s: %s", app, container, fmt.Sprintf(format, args...))
	}
	switch {
	case strings.Contains(label, "."):
		return refused("%.300q isn't one label of a host name", label)
	case len(host) > 253:
		return refused("%s under %s is longer than 253 characters; shorten the app's name or the container's, or give a shorter domain", label, domain)
	}
	if err := CheckHost(host); err != nil {
		return refused("%v", err)
	}
	return host, nil
}

func CheckDefaultHosts(app model.App) error {
	const shorten = "shorten the app's name or the container's"
	for _, c := range app.Containers {
		if !c.DefaultHost {
			continue
		}
		label := model.DefaultHostLabel(app.Name, c.Name)
		refused := func(format string, args ...any) error {
			return fmt.Errorf("containers: %s: default_host: %s", c.Name, fmt.Sprintf(format, args...))
		}
		host := app.DefaultHost(c)
		switch {
		case c.Port == 0:
			return refused("the container has no port")
		case len(label) > 63:
			return refused("%s is longer than 63 characters; %s", label, shorten)
		case host == "":
			continue
		case strings.Contains(label, "."):
			return refused("%.300q isn't one label of a host name", label)
		case len(host) > 253:
			return refused("%s under the cluster domain is longer than 253 characters; %s", label, shorten)
		}
		if err := CheckHost(host); err != nil {
			return refused("%v", err)
		}
		for _, other := range app.Containers {
			if other.Host == host {
				return refused("%s is %s's host already", host, other.Name)
			}
		}
	}
	return nil
}

type Host interface {
	Run(ctx context.Context, cmd string, stdin io.Reader) (string, error)
	RunStoppable(ctx context.Context, cmd string) (string, error)
	Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error
	DialTCP(ctx context.Context, addr string) (net.Conn, error)
}

type Capabilities struct {
	KubernetesObjects bool
}
