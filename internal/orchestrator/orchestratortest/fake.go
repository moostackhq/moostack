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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

var Started = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type Fake struct {
	Own             []model.Running
	Logged          map[model.AppRef]string
	ContainerLogged map[string]string
	Volumes         map[string][]string
	NoReplicas      map[model.AppRef]bool

	mu          sync.Mutex
	apps        map[model.AppRef]model.App
	named       map[string]pair
	timesMade   map[string]int
	recorded    map[model.AppRef]int
	records     int
	claims      map[model.AppRef][]string
	nodes       map[string]model.Node
	adding      map[string]bool
	console     string
	consoleHost string
	failures    map[string]error
}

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

func (f *Fake) begin(ctx context.Context, method string) error {
	f.mu.Lock()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return f.failures[method]
}

func (f *Fake) Check(app model.App) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failures["Check"]; err != nil {
		return err
	}
	return app.Check()
}

func (f *Fake) CheckOnCluster(ctx context.Context, app model.App) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "CheckOnCluster"); err != nil {
		return err
	}
	if err := app.Check(); err != nil {
		return err
	}
	return f.taken(app)
}

type pair struct{ project, environment string }

func (p pair) name() string { return p.project + "-" + p.environment }

func (f *Fake) taken(app model.App) error {
	if err := f.hostTaken(app); err != nil {
		return err
	}
	in := pair{app.Project, app.Environment}
	if there, ok := f.named[in.name()]; ok && there != in {
		return orchestrator.EnvironmentTaken(there.project, there.environment, app.Ref())
	}
	own := joined(app)
	for _, ref := range f.refs() {
		if ref == app.Ref() || ref.Project != app.Project || ref.Environment != app.Environment {
			continue
		}
		theirs := joined(f.apps[ref])
		theirs[ofVolume] = append(theirs[ofVolume], f.claims[ref]...)
		for kind, names := range own {
			for _, name := range names {
				if slices.Contains(theirs[kind], name) {
					return orchestrator.Taken(kinds[kind]+"/"+name, ref.Name, app.Name)
				}
			}
		}
	}
	return nil
}

const (
	ofContainer = iota
	ofVolume
	ofCron
)

var kinds = [...]string{ofContainer: "deployment", ofVolume: "persistentvolumeclaim", ofCron: "cronjob"}

func joined(app model.App) [3][]string {
	var names [3][]string
	for _, c := range app.Containers {
		name := app.Name + "-" + c.Name
		names[ofContainer] = append(names[ofContainer], name)
		for _, v := range c.Volumes {
			names[ofVolume] = append(names[ofVolume], name+"-"+v.Name)
		}
		for _, cron := range c.Cron {
			names[ofCron] = append(names[ofCron], name+"-"+cron.Name)
		}
	}
	return names
}

func (f *Fake) hostTaken(app model.App) error {
	for _, c := range app.Containers {
		label, host := model.DefaultHostLabel(app.Name, c.Name), app.DefaultHost(c)
		for _, ref := range f.refs() {
			if ref == app.Ref() {
				continue
			}
			theirsApp := f.apps[ref]
			for _, other := range theirsApp.Containers {
				theirs := model.DefaultHostLabel(ref.Name, other.Name)
				if c.DefaultHost && other.DefaultHost && theirs == label {
					return orchestrator.LabelTaken(c.Name, label, ref.String(), other.Name)
				}
				if host != "" && slices.Contains(other.Hosts, host) {
					return orchestrator.DefaultHostTaken(c.Name, host, ref.String())
				}
				for _, h := range c.Hosts {
					if app.Domain != "" && other.DefaultHost && theirs+"."+app.Domain == h {
						return orchestrator.HostTaken(c.Name, h, ref.String(), other.Name)
					}
					if slices.Contains(other.Hosts, h) || theirsApp.DefaultHost(other) == h {
						return orchestrator.HostServed(c.Name, h, ref.String())
					}
				}
			}
		}
	}
	return nil
}

func (f *Fake) refs() []model.AppRef {
	return slices.SortedFunc(maps.Keys(f.apps), model.AppRef.Compare)
}

func (f *Fake) Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "Deploy")
	if err == nil {
		err = app.Check()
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
	for i, c := range app.Containers {
		app.Containers[i].Hosts, app.Containers[i].Volumes, app.Containers[i].Cron = slices.Clone(c.Hosts), slices.Clone(c.Volumes), slices.Clone(c.Cron)
	}
	f.mu.Lock()
	if err := f.taken(app); err != nil {
		f.mu.Unlock()
		return err
	}
	if f.apps == nil {
		f.apps, f.named, f.claims, f.timesMade, f.recorded = map[model.AppRef]model.App{}, map[string]pair{}, map[model.AppRef][]string{}, map[string]int{}, map[model.AppRef]int{}
	}
	if _, there := f.apps[app.Ref()]; !there {
		f.records++
		f.recorded[app.Ref()] = f.records
	}
	f.apps[app.Ref()] = app
	for _, claim := range joined(app)[ofVolume] {
		if !slices.Contains(f.claims[app.Ref()], claim) {
			f.claims[app.Ref()] = append(f.claims[app.Ref()], claim)
		}
	}
	in := pair{app.Project, app.Environment}
	if _, there := f.named[in.name()]; !there {
		f.timesMade[in.name()]++
	}
	f.named[in.name()] = in
	f.mu.Unlock()
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	type item struct{ name, waiting, done string }
	var items []item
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

func (f *Fake) Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error {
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
		why[host] = fmt.Sprintf("%s isn't served at %s", app.Name, host)
	}
	if len(why) > 0 {
		return &orchestrator.NoCertificateError{Why: why}
	}
	return nil
}

func (f *Fake) Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "Remove")
	_, ok := f.apps[app]
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if !ok {
		return orchestrator.ErrNoApp
	}
	tell(orchestrator.Progress{Step: orchestrator.Removing})
	return f.removeApp(ctx, app, 0, tell)
}

var errRecordedAnew = errors.New("it was recorded anew meanwhile; run again")

func (f *Fake) removeApp(ctx context.Context, app model.AppRef, as int, tell func(orchestrator.Progress)) error {
	const step = orchestrator.Removing
	f.mu.Lock()
	a, there := f.apps[app]
	recorded := f.recorded[app]
	f.mu.Unlock()
	if !there {
		return nil
	}
	if as != 0 && recorded != as {
		return fmt.Errorf("removing %s: %w", app.Name, errRecordedAnew)
	}
	type item struct{ name, waiting, done string }
	var items []item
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
	delete(f.claims, app)
	delete(f.recorded, app)
	f.mu.Unlock()
	for _, t := range items {
		tell(orchestrator.Progress{Step: step, Item: t.name, State: t.done, Outcome: orchestrator.Done})
	}
	return nil
}

func (f *Fake) Environment(ctx context.Context, project, environment string) (orchestrator.Environment, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Environment"); err != nil {
		return orchestrator.Environment{}, err
	}
	in := pair{project, environment}
	if !f.has(in) {
		return orchestrator.Environment{}, orchestrator.ErrNoEnvironment
	}
	return orchestrator.Environment{Project: project, Name: environment, ID: f.id(in), Apps: f.appsOf(in)}, nil
}

func (f *Fake) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Environments"); err != nil {
		return nil, err
	}
	var envs []model.EnvironmentRef
	for _, in := range f.named {
		envs = append(envs, model.EnvironmentRef{Project: in.project, Name: in.environment})
	}
	slices.SortFunc(envs, model.EnvironmentRef.Compare)
	return envs, nil
}

func (f *Fake) has(in pair) bool {
	there, ok := f.named[in.name()]
	return ok && there == in
}

func (f *Fake) id(in pair) string {
	return fmt.Sprintf("%s-%d", in.name(), f.timesMade[in.name()])
}

func (f *Fake) appsOf(in pair) []orchestrator.EnvironmentApp {
	var apps []orchestrator.EnvironmentApp
	for _, ref := range f.refs() {
		if ref.Project == in.project && ref.Environment == in.environment {
			apps = append(apps, orchestrator.EnvironmentApp{Name: ref.Name, ID: strconv.Itoa(f.recorded[ref])})
		}
	}
	return apps
}

func (f *Fake) asRead(e orchestrator.Environment) ([]orchestrator.EnvironmentApp, error) {
	in := pair{e.Project, e.Name}
	if !f.has(in) || f.id(in) != e.ID {
		return nil, orchestrator.ErrNoEnvironment
	}
	apps := f.appsOf(in)
	if slices.ContainsFunc(apps, func(app orchestrator.EnvironmentApp) bool { return !slices.Contains(e.Apps, app) }) {
		return nil, orchestrator.EnvironmentChanged(e.Project, e.Name)
	}
	return apps, nil
}

func (f *Fake) RemoveEnvironment(ctx context.Context, e orchestrator.Environment, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "RemoveEnvironment")
	apps, read := f.asRead(e)
	f.mu.Unlock()
	if err = cmp.Or(err, read); err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.Removing})
	for len(apps) > 0 {
		app := model.AppRef{Project: e.Project, Environment: e.Name, Name: apps[0].Name}
		as, _ := strconv.Atoi(apps[0].ID)
		err := f.removeApp(ctx, app, as, func(p orchestrator.Progress) {
			p.App = app.Name
			tell(p)
		})
		if errors.Is(err, errRecordedAnew) {
			return orchestrator.EnvironmentChanged(e.Project, e.Name)
		}
		if err != nil {
			return err
		}
		f.mu.Lock()
		apps, err = f.asRead(e)
		f.mu.Unlock()
		if err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	in := pair{e.Project, e.Name}
	if !f.has(in) || f.id(in) != e.ID {
		return nil
	}
	for ref := range f.apps {
		if ref.Project == e.Project && ref.Environment == e.Name {
			delete(f.apps, ref)
			delete(f.claims, ref)
			delete(f.recorded, ref)
		}
	}
	delete(f.named, in.name())
	return nil
}

func (f *Fake) Logs(ctx context.Context, app model.AppRef, _ orchestrator.LogOptions, w io.Writer) error {
	text, err := f.logs(ctx, app)
	if err != nil {
		return err
	}
	_, err = io.WriteString(w, text)
	return err
}

func (f *Fake) logs(ctx context.Context, app model.AppRef) (string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Logs"); err != nil {
		return "", err
	}
	if _, ok := f.apps[app]; !ok {
		return "", orchestrator.ErrNoApp
	}
	if f.NoReplicas[app] {
		return "", orchestrator.ErrNoReplicas
	}
	if text, ok := f.Logged[app]; ok {
		return text, nil
	}
	var text strings.Builder
	for _, r := range f.running() {
		if r.Ref() == app {
			fmt.Fprintf(&text, "%s %s: running\n", r.Instance, r.Container)
		}
	}
	if text.Len() == 0 {
		return "", orchestrator.ErrNoReplicas
	}
	return text.String(), nil
}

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
	for _, ref := range f.refs() {
		a := f.apps[ref]
		s := model.AppState{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}
		prefix := ref.Name + "-"
		for _, c := range a.Containers {
			s.Want += replicas(c)
			if !slices.Contains(s.Containers, c.Name) {
				s.Containers = append(s.Containers, c.Name)
			}
			for _, v := range c.Volumes {
				vol := c.Name + "-" + v.Name
				if !slices.Contains(s.Volumes, vol) {
					s.Volumes = append(s.Volumes, vol)
				}
			}
			if !slices.Contains(s.Images, c.Image) {
				s.Images = append(s.Images, c.Image)
			}
		}
		for _, claim := range f.claims[ref] {
			vol := strings.TrimPrefix(claim, prefix)
			if !slices.Contains(s.Volumes, vol) {
				s.Volumes = append(s.Volumes, vol)
			}
		}
		slices.Sort(s.Containers)
		slices.Sort(s.Volumes)
		s.Hosts = hostsOf(a)
		if !f.NoReplicas[ref] {
			s.Ready = s.Want
		}
		apps = append(apps, s)
	}
	return apps, nil
}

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
	for ref, a := range f.apps {
		if f.NoReplicas[ref] {
			continue
		}
		for _, c := range a.Containers {
			for i := range replicas(c) {
				running = append(running, model.Running{Project: ref.Project, Environment: ref.Environment, App: ref.Name, Instance: fmt.Sprintf("%s-%d", c.Name, i+1), Container: c.Name, Image: c.Image, Started: Started})
			}
		}
	}
	for i, r := range running {
		switch {
		case r.ID != "":
		case r.App == "":
			running[i].ID = "/" + r.Instance + "/" + r.Container
		default:
			running[i].ID = r.Ref().String() + "/" + r.Instance + "/" + r.Container
		}
	}
	slices.SortFunc(running, func(a, b model.Running) int {
		return cmp.Or(a.Ref().Compare(b.Ref()), cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.Container, b.Container))
	})
	return running
}

func hostsOf(a model.App) []string {
	var out []string
	for _, c := range a.Containers {
		out = append(out, a.Hosts(c)...)
	}
	return out
}

func replicas(c model.Container) int {
	return max(c.Replicas, 1)
}

func stopping(n int) string {
	if n == 1 {
		return "1 replica stopping"
	}
	return fmt.Sprintf("%d replicas stopping", n)
}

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

func (f *Fake) RemoveNode(ctx context.Context, name string, host orchestrator.Host, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "RemoveNode")
	_, has := f.nodes[name]
	type item struct{ name, waiting string }
	var items []item
	left := map[string]int{}
	for _, app := range f.refs() {
		for _, c := range f.apps[app].Containers {
			name := app.Name + "-" + c.Name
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
		readiness := model.NodeReady
		if f.adding[name] {
			readiness = model.NodeNotReady
		}
		nodes = append(nodes, model.NodeState{
			Name:         name,
			Address:      address,
			Architecture: n.Architecture,
			MemoryMiB:    n.MemoryMiB,
			ControlPlane: n.ControlPlane,
			Readiness:    readiness,
		})
	}
	return nodes, nil
}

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
		if err := model.CheckHost(host); err != nil {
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
		if err := model.CheckHost(domain); err != nil {
			return err
		}
	}
	refs := f.refs()
	for _, ref := range refs {
		for _, c := range f.apps[ref].Containers {
			if !c.DefaultHost || domain == "" {
				continue
			}
			host, err := orchestrator.DefaultHostUnder(ref.Name, c.Name, domain)
			if err != nil {
				return err
			}
			for _, other := range refs {
				if slices.ContainsFunc(f.apps[other].Containers, func(o model.Container) bool { return slices.Contains(o.Hosts, host) }) {
					return orchestrator.DefaultHostServed(ref.Name, c.Name, host, other.String())
				}
			}
		}
	}
	for _, ref := range refs {
		under := f.apps[ref]
		under.Domain = domain
		f.apps[ref] = under
	}
	return nil
}

func (f *Fake) ConsoleHost() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.consoleHost
}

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
