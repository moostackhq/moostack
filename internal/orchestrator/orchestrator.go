// Package orchestrator is the port to what runs a cluster's containers.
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

// A call on an ended context fails and changes nothing.
type Orchestrator interface {
	// Check refuses, before anything is built, an app this orchestrator
	// can't run: a name it can't have, manifests it can't read.
	Check(app model.App) error
	// CheckOnCluster refuses, before anything is built, an app the
	// cluster can't run beside its others: one with a container whose
	// default host is another app's, or would be under a cluster
	// domain, and one with a container whose Host is the default host
	// of another app's container.
	CheckOnCluster(ctx context.Context, app model.App) error
	// Deploy makes the cluster run app as given, removes what the app
	// no longer has, and returns once it runs. It refuses, with nothing
	// changed, an app Check or CheckOnCluster does. A container with a
	// Host is served there, and one that asks for a default host at
	// the one app.DefaultHost gives, if any. It tells each step as it
	// starts it: WaitingForCluster, Applying, WaitingForReady. Of the
	// two it waits in, it tells each item it waits for, as it reads
	// the cluster, under a name of the backend's: a container of app
	// under the container's.
	Deploy(ctx context.Context, app model.App, tell func(Progress)) error
	// Certificate waits until each of hosts, which the app is served
	// at, has its certificate, all of them together. It tells
	// WaitingForCertificates, and each host as an item under its name,
	// with how far its certificate is, done as issued. It fails with a
	// *NoCertificateError once it gives up on the hosts that have none.
	// ErrNoApp, with no step told, if there is no such app.
	Certificate(ctx context.Context, app string, hosts []string, tell func(Progress)) error
	// Remove removes the app, and tells Removing, and each item of the
	// app that has replicas under the name Deploy tells it by, with how
	// many of them are still stopping, done as removed, and whatever
	// else it waits for under a name of the backend's. ErrNoApp, with
	// no step told, if there is none.
	Remove(ctx context.Context, app string, tell func(Progress)) error
	// Logs writes the last lines of each container of the app's
	// replicas to w, each line after its replica and container.
	// ErrNoApp if there is no such app, ErrNoReplicas if it has no
	// replicas.
	Logs(ctx context.Context, app string, o LogOptions, w io.Writer) error
	// Apps are the cluster's apps, ordered by name.
	Apps(ctx context.Context) ([]model.AppState, error)
	// Running are the cluster's running containers, ordered by app,
	// then instance, then container.
	Running(ctx context.Context) ([]model.Running, error)
	// ContainerLogs writes the last lines of the running container
	// that Running gave id to w, as the container wrote them.
	// ErrNoContainer if no such container runs. If a write to w
	// fails, it fails with that error.
	ContainerLogs(ctx context.Context, id string, o LogOptions, w io.Writer) error

	// Preflight reads what host is, and refuses one that can't be the
	// node asked for.
	Preflight(ctx context.Context, host Host, want NodeRequest) (model.Node, error)
	// AddNode makes host the node n and returns once the cluster has
	// it. It refuses, telling no step, a node under the name of one
	// the cluster has. It tells each step as it starts it: Installing,
	// Starting, WaitingForNode, and Uninstalling if it fails. Of
	// Installing and of WaitingForNode it tells how far the host or the
	// node is, as the state of the step while it is the one started
	// last, with no outcome, and it may of Starting; it tells no item.
	// If it fails, nothing of it is left on host.
	AddNode(ctx context.Context, host Host, n model.Node, tell func(Progress)) error
	// RemoveNode moves what runs on the node elsewhere, uninstalls it
	// from host and removes it from the cluster; host is nil if there
	// is none to uninstall from. It tells each step it has to do as it
	// starts it: Draining, Uninstalling, Deleting. Of Draining it tells
	// each container whose replicas it waits to leave the node as an item,
	// under its app's name, a hyphen and the name Deploy tells it by,
	// and whatever else it waits for there under a name of the
	// backend's, with how many of the replicas are left on the node,
	// done as moved. Containers of one such name are one item. It fails
	// with a *VolumesError for a node that holds volumes.
	RemoveNode(ctx context.Context, name string, host Host, o RemoveOptions, tell func(Progress)) error
	// Uninstall removes what AddNode put on host.
	Uninstall(ctx context.Context, host Host, n model.Node) error
	// Nodes are the cluster's nodes, ordered by name.
	Nodes(ctx context.Context) ([]model.NodeState, error)

	// RunConsole runs the console from image, tells WaitingForConsole,
	// and how far the console is as the state of that step, with no
	// item and no outcome, and returns once it is ready. ConsoleToken
	// has it issue a login token.
	RunConsole(ctx context.Context, image string, addresses []netip.Addr, tell func(Progress)) error
	ConsoleToken(ctx context.Context) (string, error)
	// ServeConsoleAt has the console answer at host too, over HTTPS
	// with a certificate of its own, under /console as at its
	// addresses, the root of host redirecting there. The host it was
	// served at before is no longer its. With no host it answers at its
	// addresses alone. It refuses a host CheckHost does, and doesn't
	// wait for the console to answer.
	ServeConsoleAt(ctx context.Context, host string) error
	// ServeDefaultHostsUnder has every container of the cluster that
	// asks for a default host served at it under domain, as Deploy
	// serves one, and no longer at the default host it had. With no
	// domain no container has a default host. It refuses, with nothing
	// changed, a domain CheckHost does and one under which a
	// container's default host is one DefaultHostUnder refuses or is a
	// host an app is served at already. It doesn't wait for the hosts'
	// certificates.
	ServeDefaultHostsUnder(ctx context.Context, domain string) error

	Can() Capabilities
}

// ErrNoApp is the error of an operation on an app the cluster doesn't
// have.
var ErrNoApp = errors.New("no such app")

// ErrNoReplicas is the error of Logs for an app that has no replicas.
var ErrNoReplicas = errors.New("the app has no replicas")

// ErrNoContainer is the error of ContainerLogs for an ID no running
// container has.
var ErrNoContainer = errors.New("no such running container")

// NoCertificateError is Certificate's error for the hosts it gave up
// on: why each has no certificate, by host.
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

// Progress is what a backend tells the command of an operation as it
// goes. With no Item and no State, Step has started. An item told as
// Waiting is told as Done or Failed before the method returns.
type Progress struct {
	Step Step
	// Item names one of what the step waits for. With a State
	// and no Item, the state is of the step itself.
	Item string
	// State is how far the item is, in the model's words.
	State   string
	Outcome Outcome
}

// Outcome is whether an item is still waited for. An item is Failed
// only once the method that tells it returns its error.
type Outcome int

const (
	Waiting Outcome = iota
	Done
	Failed
)

// Step is a step a backend tells of an operation.
type Step int

const (
	// The steps of a deploy.

	// WaitingForCluster: the cluster's own services aren't ready.
	WaitingForCluster Step = iota
	Applying
	WaitingForReady
	WaitingForCertificates
	// Removing: the app is removed.
	Removing

	// The steps of adding and removing a node.

	Installing
	// Starting: the host has what it downloads to be a node.
	Starting
	WaitingForNode
	Draining
	Uninstalling
	// Deleting: the node is removed from the cluster.
	Deleting

	WaitingForConsole
)

type LogOptions struct {
	// Tail is how many of each container's last lines to start with, or
	// -1 for all.
	Tail int
	// Follow keeps writing new lines until ctx ends or each log there
	// at the call does.
	Follow bool
}

// NodeRequest is the node a host is asked to be.
type NodeRequest struct {
	Name         string
	ControlPlane bool
	// PrivateAddress, if valid, is the address of the host to use as
	// the node's.
	PrivateAddress netip.Addr
}

type RemoveOptions struct {
	// LoseVolumes removes a node that holds volumes.
	LoseVolumes bool
	// Unreachable: the node's host can't be reached, and what runs on
	// it isn't moved elsewhere.
	Unreachable bool
}

// VolumesError is RemoveNode's refusal of a node that holds volumes,
// which go with it.
type VolumesError struct {
	Node    string
	Volumes []string
}

func (e *VolumesError) Error() string {
	return fmt.Sprintf("%s holds the volumes %s, which go with it", e.Node, strings.Join(e.Volumes, ", "))
}

// hostName is a host name of labels of 1 to 63 lowercase letters,
// digits and hyphens, none starting or ending with a hyphen.
var hostName = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)*[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// CheckHost reports why host can't be a host that is served: it isn't a
// host name of 253 characters at most.
func CheckHost(host string) error {
	if len(host) > 253 || !hostName.MatchString(host) {
		return fmt.Errorf("%.300q isn't a host name", host)
	}
	return nil
}

// LabelTaken is the refusal of the default host that container asks
// for, whose label is the one of the default host of app's container
// other.
func LabelTaken(container, label, app, other string) error {
	return fmt.Errorf("containers: %s: default_host: %s is the default host of %s's %s already; rename the app or the container", container, label, app, other)
}

// DefaultHostTaken is the refusal of the default host that container
// asks for, host, which app is served at.
func DefaultHostTaken(container, host, app string) error {
	return fmt.Errorf("containers: %s: default_host: %s is a host of %s already; rename the app or the container", container, host, app)
}

// HostTaken is the refusal of container's own host, which is the
// default host of app's container other.
func HostTaken(container, host, app, other string) error {
	return fmt.Errorf("containers: %s: host: %s is the default host of %s's %s already; give another host", container, host, app, other)
}

// DefaultHostServed is the refusal of a cluster domain under which
// host, the default host of app's container, is a host that other is
// served at.
func DefaultHostServed(app, container, host, other string) error {
	return fmt.Errorf("%s, the default host of %s's %s, is a host of %s already; give that host up or rename the container", host, app, container, other)
}

// DefaultHostUnder is the default host of app's container under
// domain, or why it can't be served: its label holds a dot, or the host
// is longer than 253 characters or isn't a host name.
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

// CheckDefaultHosts reports why a container of app can't have the
// default host it asks for: the container has no port, the host's label
// is longer than 63 characters, or, under app's Domain, the label holds
// a dot, or the host is longer than 253 characters, isn't a host name,
// or is the Host of a container of app.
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

// Host is a server a backend acts on, as root.
type Host interface {
	Run(ctx context.Context, cmd string, stdin io.Reader) (string, error)
	RunStoppable(ctx context.Context, cmd string) (string, error)
	Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error
	DialTCP(ctx context.Context, addr string) (net.Conn, error)
}

type Capabilities struct {
	// KubernetesObjects: an app may bring its own manifests or chart.
	KubernetesObjects bool
}
