// Package orchestratortest holds a fake Orchestrator, and Contract,
// which tests an Orchestrator.
package orchestratortest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

// Started is when the console and the containers of apps started on a
// Fake.
var Started = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// Fake is an Orchestrator that keeps a cluster's apps and nodes in
// memory. Every app is ready as soon as it is deployed. A call on an
// ended context fails with the context's cause and changes nothing.
type Fake struct {
	// Own are the cluster's own running containers. Set it before the
	// first call.
	Own []model.Running
	// Logged is what Logs writes, by app, in place of a line for each
	// running container. Set it before the first call.
	Logged map[string]string
	// ContainerLogged is what ContainerLogs writes, by the container's
	// ID, in place of its line. Set it before the first call.
	ContainerLogged map[string]string
	// Volumes are the volumes nodes hold, by node. Set it before the
	// first call.
	Volumes map[string][]string

	mu    sync.Mutex
	apps  map[string]model.App
	nodes map[string]model.Node
	// adding has the name of each node an AddNode still adds: true once
	// the node is in the cluster and not Ready.
	adding      map[string]bool
	console     string
	consoleHost string
	failures    map[string]error
}

// Fail makes the method named method fail with err from now on, or
// succeed again if err is nil. It panics for a name that isn't a method
// of Orchestrator returning an error.
func (f *Fake) Fail(method string, err error) {
	m, ok := reflect.TypeFor[orchestrator.Orchestrator]().MethodByName(method)
	if !ok || m.Type.NumOut() == 0 || m.Type.Out(m.Type.NumOut()-1) != reflect.TypeFor[error]() {
		panic("orchestratortest: Orchestrator has no method " + method + " that returns an error")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failures == nil {
		f.failures = map[string]error{}
	}
	f.failures[method] = err
}

// begin locks f and returns ctx's cause if it has ended, or else the
// failure set for method.
func (f *Fake) begin(ctx context.Context, method string) error {
	f.mu.Lock()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return f.failures[method]
}

// Check refuses an app without a name, and one with a default host
// that orchestrator.CheckDefaultHosts refuses.
func (f *Fake) Check(app model.App) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failures["Check"]; err != nil {
		return err
	}
	return check(app)
}

func check(app model.App) error {
	if app.Name == "" {
		return errors.New("the app has no name")
	}
	return orchestrator.CheckDefaultHosts(app)
}

// CheckOnCluster refuses app as Check does, and a container of it that
// asks for a default host whose label is that of a container of
// another app that asks for one, or whose default host is the host of a
// container of another app, and a container whose host is, under app's
// Domain, the default host of another app's container.
func (f *Fake) CheckOnCluster(ctx context.Context, app model.App) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "CheckOnCluster"); err != nil {
		return err
	}
	if err := check(app); err != nil {
		return err
	}
	return f.taken(app)
}

// taken refuses app as CheckOnCluster does, for what is another app's.
func (f *Fake) taken(app model.App) error {
	for _, c := range app.Containers {
		label, host := model.DefaultHostLabel(app.Name, c.Name), app.DefaultHost(c)
		for _, name := range slices.Sorted(maps.Keys(f.apps)) {
			if name == app.Name {
				continue
			}
			for _, other := range f.apps[name].Containers {
				theirs := model.DefaultHostLabel(name, other.Name)
				switch {
				case c.DefaultHost && other.DefaultHost && theirs == label:
					return orchestrator.LabelTaken(c.Name, label, name, other.Name)
				case host != "" && other.Host == host:
					return orchestrator.DefaultHostTaken(c.Name, host, name)
				case c.Host != "" && app.Domain != "" && other.DefaultHost && theirs+"."+app.Domain == c.Host:
					return orchestrator.HostTaken(c.Name, c.Host, name, other.Name)
				}
			}
		}
	}
	return nil
}

// Deploy refuses an app that CheckOnCluster does, telling no step. It
// tells without holding the fake, and fails, deploying nothing, if
// ctx has ended once the first step is told, or if what it refuses the
// app for was deployed meanwhile. Of WaitingForReady it tells each
// container, and chart for an app with one, as waited for and then as
// done. If ctx has ended once they are told as waited for, it tells
// them as failed and fails, with the app deployed.
func (f *Fake) Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "Deploy")
	if err == nil {
		err = check(app)
	}
	if err == nil {
		err = f.taken(app)
	}
	f.mu.Unlock()
	if err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.Applying})
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	app.Containers = slices.Clone(app.Containers)
	f.mu.Lock()
	if err := f.taken(app); err != nil {
		f.mu.Unlock()
		return err
	}
	if f.apps == nil {
		f.apps = map[string]model.App{}
	}
	f.apps[app.Name] = app
	f.mu.Unlock()
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	type item struct{ name, waiting, done string }
	var items []item
	if app.Chart != "" {
		items = append(items, item{"chart", "installing", "installed"})
	}
	for _, c := range app.Containers {
		items = append(items, item{c.Name, fmt.Sprintf("0 of %d running: starting", replicas(c)), fmt.Sprintf("%[1]d of %[1]d running", replicas(c))})
	}
	for _, t := range items {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: t.name, State: t.waiting})
	}
	err = context.Cause(ctx)
	for _, t := range items {
		p := orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: t.name, State: t.done, Outcome: orchestrator.Done}
		if err != nil {
			p.State, p.Outcome = t.waiting, orchestrator.Failed
		}
		tell(p)
	}
	return err
}

// Certificate tells each of hosts as requested, and then as issued, or
// as failed if the app isn't served at it, which it fails with. It
// tells without holding the fake.
func (f *Fake) Certificate(ctx context.Context, app string, hosts []string, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "Certificate")
	a, ok := f.apps[app]
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if !ok {
		return orchestrator.ErrNoApp
	}
	const step = orchestrator.WaitingForCertificates
	tell(orchestrator.Progress{Step: step})
	for _, host := range hosts {
		tell(orchestrator.Progress{Step: step, Item: host, State: "requested"})
	}
	served := hostsOf(a)
	why := map[string]string{}
	for _, host := range hosts {
		if slices.Contains(served, host) {
			tell(orchestrator.Progress{Step: step, Item: host, State: "issued", Outcome: orchestrator.Done})
			continue
		}
		tell(orchestrator.Progress{Step: step, Item: host, State: "requested", Outcome: orchestrator.Failed})
		why[host] = fmt.Sprintf("%s isn't served at %s", app, host)
	}
	if len(why) > 0 {
		return &orchestrator.NoCertificateError{Why: why}
	}
	return nil
}

// Remove tells without holding the fake: the step, and each container
// of the app, and chart for an app with one, as waited for and then as
// done. If ctx has ended once they are told as waited for, it tells
// them as failed and fails, with the app kept.
func (f *Fake) Remove(ctx context.Context, app string, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "Remove")
	a, ok := f.apps[app]
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if !ok {
		return orchestrator.ErrNoApp
	}
	const step = orchestrator.Removing
	tell(orchestrator.Progress{Step: step})
	type item struct{ name, waiting, done string }
	var items []item
	if a.Chart != "" {
		items = append(items, item{"chart", "uninstalling", "uninstalled"})
	}
	for _, c := range a.Containers {
		items = append(items, item{c.Name, stopping(replicas(c)), "removed"})
	}
	for _, t := range items {
		tell(orchestrator.Progress{Step: step, Item: t.name, State: t.waiting})
	}
	if err := context.Cause(ctx); err != nil {
		for _, t := range items {
			tell(orchestrator.Progress{Step: step, Item: t.name, State: t.waiting, Outcome: orchestrator.Failed})
		}
		return err
	}
	f.mu.Lock()
	delete(f.apps, app)
	f.mu.Unlock()
	for _, t := range items {
		tell(orchestrator.Progress{Step: step, Item: t.name, State: t.done, Outcome: orchestrator.Done})
	}
	return nil
}

// Logs writes Logged's text for the app, or else a line for each of its
// running containers, as "web-1 web: running", and fails with
// ErrNoReplicas for an app with neither. It writes without holding the
// fake.
func (f *Fake) Logs(ctx context.Context, app string, _ orchestrator.LogOptions, w io.Writer) error {
	text, err := f.logs(ctx, app)
	if err != nil {
		return err
	}
	_, err = io.WriteString(w, text)
	return err
}

func (f *Fake) logs(ctx context.Context, app string) (string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Logs"); err != nil {
		return "", err
	}
	if _, ok := f.apps[app]; !ok {
		return "", orchestrator.ErrNoApp
	}
	if text, ok := f.Logged[app]; ok {
		return text, nil
	}
	var text strings.Builder
	for _, r := range f.running() {
		if r.App == app {
			fmt.Fprintf(&text, "%s %s: running\n", r.Instance, r.Container)
		}
	}
	if text.Len() == 0 {
		return "", orchestrator.ErrNoReplicas
	}
	return text.String(), nil
}

// ContainerLogs writes ContainerLogged's text for the container, or
// else its line, as "web-1 web: running". It writes without holding the
// fake.
func (f *Fake) ContainerLogs(ctx context.Context, id string, _ orchestrator.LogOptions, w io.Writer) error {
	text, err := f.containerLogs(ctx, id)
	if err != nil {
		return err
	}
	_, err = io.WriteString(w, text)
	return err
}

func (f *Fake) containerLogs(ctx context.Context, id string) (string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ContainerLogs"); err != nil {
		return "", err
	}
	for _, r := range f.running() {
		if r.ID != id {
			continue
		}
		if text, ok := f.ContainerLogged[id]; ok {
			return text, nil
		}
		return fmt.Sprintf("%s %s: running\n", r.Instance, r.Container), nil
	}
	return "", orchestrator.ErrNoContainer
}

func (f *Fake) Apps(ctx context.Context) ([]model.AppState, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Apps"); err != nil {
		return nil, err
	}
	var apps []model.AppState
	for _, name := range slices.Sorted(maps.Keys(f.apps)) {
		a := f.apps[name]
		s := model.AppState{Name: name}
		for _, built := range slices.Sorted(maps.Keys(a.Images)) {
			s.Images = append(s.Images, a.Images[built])
		}
		for _, c := range a.Containers {
			s.Want += replicas(c)
			if !slices.Contains(s.Images, c.Image) {
				s.Images = append(s.Images, c.Image)
			}
		}
		s.Hosts = hostsOf(a)
		s.Ready = s.Want
		apps = append(apps, s)
	}
	return apps, nil
}

// Running has Own, the console once it runs, and each replica of each
// app's containers, the replicas of a container web named web-1, web-2
// and so on. A container without an ID has its app, instance and name
// as one, as "shop/web-1/web".
func (f *Fake) Running(ctx context.Context) ([]model.Running, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Running"); err != nil {
		return nil, err
	}
	return f.running(), nil
}

func (f *Fake) running() []model.Running {
	running := slices.Clone(f.Own)
	if f.console != "" {
		running = append(running, model.Running{Instance: "console-1", Container: "console", Image: f.console, Started: Started})
	}
	for name, a := range f.apps {
		for _, c := range a.Containers {
			for i := range replicas(c) {
				running = append(running, model.Running{App: name, Instance: fmt.Sprintf("%s-%d", c.Name, i+1), Container: c.Name, Image: c.Image, Started: Started})
			}
		}
	}
	for i, r := range running {
		if r.ID == "" {
			running[i].ID = r.App + "/" + r.Instance + "/" + r.Container
		}
	}
	slices.SortFunc(running, func(a, b model.Running) int {
		return cmp.Or(cmp.Compare(a.App, b.App), cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.Container, b.Container))
	})
	return running
}

// hostsOf are the hosts a is served at: each container's own, then its
// default host.
func hostsOf(a model.App) []string {
	var out []string
	for _, c := range a.Containers {
		out = append(out, a.Hosts(c)...)
	}
	return out
}

// replicas is how many replicas of c run: one, if c doesn't say.
func replicas(c model.Container) int {
	return max(c.Replicas, 1)
}

// stopping is the state of an item while n replicas of it stop.
func stopping(n int) string {
	if n == 1 {
		return "1 replica stopping"
	}
	return fmt.Sprintf("%d replicas stopping", n)
}

// Preflight finds every host to be an amd64 one of 4096 MiB whose
// private address is 10.0.0.1 on eth0, unless want names another.
func (f *Fake) Preflight(ctx context.Context, _ orchestrator.Host, want orchestrator.NodeRequest) (model.Node, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Preflight"); err != nil {
		return model.Node{}, err
	}
	n := model.Node{
		Name:           want.Name,
		ControlPlane:   want.ControlPlane,
		PrivateAddress: netip.MustParseAddr("10.0.0.1"),
		Interface:      "eth0",
		Architecture:   "amd64",
		MemoryMiB:      4096,
	}
	if want.PrivateAddress.IsValid() {
		n.PrivateAddress = want.PrivateAddress
	}
	return n, nil
}

// AddNode fails for a node the cluster has already or another AddNode
// still adds, and tells no step then. Of Installing it tells the state
// downloading, of a control plane's Starting starting, and of
// WaitingForNode that the node isn't in the cluster yet, that it is and
// isn't Ready, and that it is Ready. The cluster has the node, not
// Ready, from when it tells that it is in it, and Ready from when it
// tells so, though a RemoveNode took it meanwhile. It tells without holding the fake, and if ctx has ended
// once a step or a state is told, it tells Uninstalling and fails with
// nothing added.
func (f *Fake) AddNode(ctx context.Context, _ orchestrator.Host, n model.Node, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "AddNode")
	if err == nil {
		_, has := f.nodes[n.Name]
		if _, adds := f.adding[n.Name]; has || adds {
			err = fmt.Errorf("the cluster has a node %s already", n.Name)
		}
	}
	if err == nil {
		if f.adding == nil {
			f.adding = map[string]bool{}
		}
		f.adding[n.Name] = false
	}
	f.mu.Unlock()
	if err != nil {
		return err
	}
	const joined, ready = "in the cluster, not Ready", "Ready"
	for _, p := range []orchestrator.Progress{
		{Step: orchestrator.Installing},
		{Step: orchestrator.Installing, State: "downloading"},
		{Step: orchestrator.Starting},
		{Step: orchestrator.Starting, State: "starting"},
		{Step: orchestrator.WaitingForNode},
		{Step: orchestrator.WaitingForNode, State: "not in the cluster yet"},
		{Step: orchestrator.WaitingForNode, State: joined},
		{Step: orchestrator.WaitingForNode, State: ready},
	} {
		if p.Step == orchestrator.Starting && p.State != "" && !n.ControlPlane {
			continue
		}
		f.mu.Lock()
		switch p.State {
		case joined:
			if f.nodes == nil {
				f.nodes = map[string]model.Node{}
			}
			f.nodes[n.Name], f.adding[n.Name] = n, true
		case ready:
			f.nodes[n.Name] = n
			delete(f.adding, n.Name)
		}
		f.mu.Unlock()
		tell(p)
		if ctx.Err() != nil {
			tell(orchestrator.Progress{Step: orchestrator.Uninstalling})
			f.mu.Lock()
			delete(f.nodes, n.Name)
			delete(f.adding, n.Name)
			f.mu.Unlock()
			return context.Cause(ctx)
		}
	}
	return nil
}

// RemoveNode succeeds for a node the cluster doesn't have, of which it
// tells no Draining and no Deleting. It tells Uninstalling if it has a
// host. It refuses a node that Volumes gives volumes, unless o says to
// lose them. Of Draining it tells each container of each app, in the
// order of the apps' names, as waited for and then as done, as moved,
// containers of one name as one item with the replicas of all. It tells
// without holding the fake, and fails with the node kept if ctx has
// ended once a step is told, or once the containers are told as waited
// for, which it then tells as failed.
func (f *Fake) RemoveNode(ctx context.Context, name string, host orchestrator.Host, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "RemoveNode")
	_, has := f.nodes[name]
	type item struct{ name, waiting string }
	var items []item
	left := map[string]int{}
	for _, app := range slices.Sorted(maps.Keys(f.apps)) {
		for _, c := range f.apps[app].Containers {
			name := app + "-" + c.Name
			if left[name] == 0 {
				items = append(items, item{name: name})
			}
			left[name] += replicas(c)
		}
	}
	for i, t := range items {
		items[i].waiting = stopping(left[t.name])
	}
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if has && !o.Unreachable {
		if held := f.Volumes[name]; len(held) > 0 && !o.LoseVolumes {
			return &orchestrator.VolumesError{Node: name, Volumes: slices.Clone(held)}
		}
		const step = orchestrator.Draining
		tell(orchestrator.Progress{Step: step})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		for _, t := range items {
			tell(orchestrator.Progress{Step: step, Item: t.name, State: t.waiting})
		}
		if err := context.Cause(ctx); err != nil {
			for _, t := range items {
				tell(orchestrator.Progress{Step: step, Item: t.name, State: t.waiting, Outcome: orchestrator.Failed})
			}
			return err
		}
		for _, t := range items {
			tell(orchestrator.Progress{Step: step, Item: t.name, State: "moved", Outcome: orchestrator.Done})
		}
	}
	if host != nil {
		tell(orchestrator.Progress{Step: orchestrator.Uninstalling})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
	}
	if has {
		tell(orchestrator.Progress{Step: orchestrator.Deleting})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		f.mu.Lock()
		delete(f.nodes, name)
		f.mu.Unlock()
	}
	return nil
}

func (f *Fake) Uninstall(ctx context.Context, _ orchestrator.Host, _ model.Node) error {
	defer f.mu.Unlock()
	return f.begin(ctx, "Uninstall")
}

// Nodes gives a node its private address as its address, or none if it
// has none, and says it is Ready unless an AddNode has yet to tell so.
func (f *Fake) Nodes(ctx context.Context) ([]model.NodeState, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Nodes"); err != nil {
		return nil, err
	}
	var nodes []model.NodeState
	for _, name := range slices.Sorted(maps.Keys(f.nodes)) {
		n := f.nodes[name]
		address := ""
		if n.PrivateAddress.IsValid() {
			address = n.PrivateAddress.String()
		}
		nodes = append(nodes, model.NodeState{
			Name:         name,
			Address:      address,
			Architecture: n.Architecture,
			MemoryMiB:    n.MemoryMiB,
			ControlPlane: n.ControlPlane,
			Ready:        map[bool]string{false: "yes", true: "no"}[f.adding[name]],
		})
	}
	return nodes, nil
}

// RunConsole tells, as the states of WaitingForConsole, that the
// cluster hasn't started the console, that it starts, and that it waits
// for its health check. It tells without holding the fake, and if ctx
// has ended once the step or a state is told, it fails and the console
// that ran before still runs.
func (f *Fake) RunConsole(ctx context.Context, image string, _ []netip.Addr, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "RunConsole")
	f.mu.Unlock()
	if err != nil {
		return err
	}
	for _, state := range []string{"", "waiting for the cluster to start it", "starting", "waiting for its health check"} {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: state})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
	}
	f.mu.Lock()
	f.console = image
	f.mu.Unlock()
	return nil
}

// ConsoleToken fails until RunConsole has run the console.
func (f *Fake) ConsoleToken(ctx context.Context) (string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ConsoleToken"); err != nil {
		return "", err
	}
	if f.console == "" {
		return "", errors.New("the console isn't running")
	}
	return "fake-console-token", nil
}

func (f *Fake) ServeConsoleAt(ctx context.Context, host string) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ServeConsoleAt"); err != nil {
		return err
	}
	if host != "" {
		if err := orchestrator.CheckHost(host); err != nil {
			return err
		}
	}
	f.consoleHost = host
	return nil
}

func (f *Fake) ServeDefaultHostsUnder(ctx context.Context, domain string) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ServeDefaultHostsUnder"); err != nil {
		return err
	}
	if domain != "" {
		if err := orchestrator.CheckHost(domain); err != nil {
			return err
		}
	}
	names := slices.Sorted(maps.Keys(f.apps))
	for _, name := range names {
		for _, c := range f.apps[name].Containers {
			if !c.DefaultHost || domain == "" {
				continue
			}
			host, err := orchestrator.DefaultHostUnder(name, c.Name, domain)
			if err != nil {
				return err
			}
			for _, other := range names {
				if slices.ContainsFunc(f.apps[other].Containers, func(o model.Container) bool { return o.Host == host }) {
					return orchestrator.DefaultHostServed(name, c.Name, host, other)
				}
			}
		}
	}
	for _, name := range names {
		under := f.apps[name]
		under.Domain = domain
		f.apps[name] = under
	}
	return nil
}

// ConsoleHost is the host the console is served at, empty if none.
func (f *Fake) ConsoleHost() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.consoleHost
}

func (f *Fake) Can() orchestrator.Capabilities {
	return orchestrator.Capabilities{KubernetesObjects: true}
}

// Host is a host on which every command, upload and dial fails.
type Host struct{}

func (Host) Run(context.Context, string, io.Reader) (string, error) {
	return "", errNoHost
}

func (Host) RunStoppable(context.Context, string) (string, error) {
	return "", errNoHost
}

func (Host) Upload(context.Context, string, io.Reader, fs.FileMode) error {
	return errNoHost
}

func (Host) DialTCP(context.Context, string) (net.Conn, error) {
	return nil, errNoHost
}

var errNoHost = errors.New("orchestratortest.Host runs nothing")

var (
	_ orchestrator.Orchestrator = (*Fake)(nil)
	_ orchestrator.Host         = Host{}
)
