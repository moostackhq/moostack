package orchestratortest

import (
	"cmp"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"reflect"
	"slices"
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
	StorageInUse    map[string][]string
	Supported       *orchestrator.Capabilities
	NoReplicas      map[model.AppRef]bool
	FailRollout     map[model.AppRef]error
	FailRollback    map[model.AppRef]error
	ExecReplicas    map[model.AppRef][]orchestrator.ExecReplica
	OnExec          func(ctx context.Context, target orchestrator.ExecReplica, o orchestrator.ExecOptions) error

	mu          sync.Mutex
	apps        map[model.AppRef]model.App
	gen         map[model.AppRef]uint64
	nextGen     uint64
	named       map[string]model.AppRef
	claims      map[model.AppRef][]string
	claimSpecs  map[model.AppRef]map[string]model.VolumeSpec
	nodes          map[string]model.Node
	adding         map[string]bool
	console        string
	consoleVersion string
	consoleHost    string
	features    model.ClusterFeatures
	acme        model.ACMEConfig
	storage     map[string]model.StorageState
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
	return f.checkFakeAppLocked(app)
}

func (f *Fake) CheckOnCluster(ctx context.Context, app model.App) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "CheckOnCluster"); err != nil {
		return err
	}
	if err := f.checkFakeAppLocked(app); err != nil {
		return err
	}
	if _, err := f.checkVolumesLocked(app); err != nil {
		return err
	}
	return f.taken(app)
}

func appKey(ref model.AppRef) string {
	return ref.Project + "-" + ref.Environment + "-" + ref.Name
}

func (f *Fake) checkFakeAppLocked(app model.App) error {
	if err := checkFakeApp(app); err != nil {
		return err
	}
	caps := f.capabilitiesLocked()
	for _, vs := range app.VolumeSpecs {
		if vs.Storage != "" && !slices.Contains(caps.StorageBackends, vs.Storage) {
			return &model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  vs.Name,
				Message: fmt.Sprintf("unknown storage backend %q", vs.Storage),
			}
		}
	}
	return nil
}

func checkFakeApp(app model.App) error {
	if err := app.Check(); err != nil {
		return err
	}
	if key := appKey(app.Ref()); key == "moostack-system" || strings.HasPrefix(key, "moostack-system-") {
		return fmt.Errorf("project, environment and name: %q is reserved for the cluster", key)
	}
	return nil
}

func (f *Fake) taken(app model.App) error {
	if err := f.hostTaken(app); err != nil {
		return err
	}
	ref := app.Ref()
	if there, ok := f.named[appKey(ref)]; ok && there != ref {
		return orchestrator.AppTaken(there, ref)
	}
	return nil
}

func (f *Fake) hostTaken(app model.App) error {
	for _, r := range app.Routes {
		if !r.DefaultHost && r.Host != "" && app.Domain != "" && r.Host == "console."+app.Domain {
			return orchestrator.HostServed(r.Name, r.Host, "the cluster's console")
		}
		label, host := model.DefaultHostLabel(app.Name, r.Name), app.RouteHost(r)
		for _, ref := range f.refs() {
			if ref == app.Ref() {
				continue
			}
			theirsApp := f.apps[ref]
			for _, other := range theirsApp.Routes {
				theirs := model.DefaultHostLabel(ref.Name, other.Name)
				if r.DefaultHost && other.DefaultHost && theirs == label {
					return orchestrator.LabelTaken(r.Name, label, ref.String(), other.Name)
				}
				if r.DefaultHost && host != "" && theirsApp.RouteHost(other) == host {
					return orchestrator.DefaultHostTaken(r.Name, host, ref.String())
				}
				if !r.DefaultHost && r.Host != "" {
					if app.Domain != "" && other.DefaultHost && theirs+"."+app.Domain == r.Host {
						return orchestrator.HostTaken(r.Name, r.Host, ref.String(), other.Name)
					}
					if theirsApp.RouteHost(other) == r.Host {
						return orchestrator.HostServed(r.Name, r.Host, ref.String())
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

func (f *Fake) checkVolumesLocked(app model.App) ([]model.VolumeSpec, error) {
	mounted := app.Volumes()
	if len(mounted) == 0 {
		return nil, nil
	}
	caps := f.capabilitiesLocked()
	byName := make(map[string]model.VolumeSpec, len(app.VolumeSpecs))
	for _, vs := range app.VolumeSpecs {
		byName[vs.Name] = vs
	}
	resolved := make([]model.VolumeSpec, 0, len(mounted))
	resolvedMap := make(map[string]model.VolumeSpec, len(mounted))
	for _, name := range mounted {
		vs := byName[name]
		vs.Name = name
		if vs.Storage == "" {
			vs.Storage = "local"
		}
		if !slices.Contains(caps.StorageBackends, vs.Storage) {
			return nil, &model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  name,
				Message: fmt.Sprintf("unknown storage backend %q (supported: %s)", vs.Storage, strings.Join(caps.StorageBackends, ", ")),
			}
		}
		if vs.Storage != "local" {
			st, ok := f.storage[vs.Storage]
			if !ok {
				return nil, &model.ValidationError{
					Field:   model.FieldVolumeStorage,
					Target:  name,
					Message: fmt.Sprintf("storage backend %q is not enabled on this cluster; enable it with mooctl cluster storage set %s", vs.Storage, vs.Storage),
				}
			}
			if !st.Ready {
				return nil, &model.ValidationError{
					Field:   model.FieldVolumeStorage,
					Target:  name,
					Message: fmt.Sprintf("storage backend %q is not ready on this cluster; run mooctl cluster status to inspect it", vs.Storage),
				}
			}
		}
		switch {
		case vs.SizeRaw != "":
			n, err := model.ParseVolumeSize(vs.SizeRaw)
			if err != nil {
				return nil, &model.ValidationError{Field: model.FieldVolumeSize, Target: name, Message: err.Error()}
			}
			vs.SizeBytes = n
		case vs.SizeBytes > 0:
			vs.SizeRaw = model.FormatVolumeSize(vs.SizeBytes)
		case vs.Storage == "hetzner":
			vs.SizeRaw = "10Gi"
			vs.SizeBytes = 10 << 30
		default:
			vs.SizeRaw = "1Gi"
			vs.SizeBytes = 1 << 30
		}
		resolved = append(resolved, vs)
		resolvedMap[name] = vs
	}
	existing := f.claimSpecs[app.Ref()]
	for _, vs := range resolved {
		live, ok := existing[vs.Name]
		if !ok {
			continue
		}
		if live.Storage != vs.Storage {
			return nil, &model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  vs.Name,
				Message: fmt.Sprintf("existing volume uses %s storage and cannot be changed to %s; pin volumes.%s.storage: %s in app.yaml or migrate the data manually", live.Storage, vs.Storage, vs.Name, live.Storage),
			}
		}
	}
	for _, vs := range resolved {
		if vs.Storage == "hetzner" {
			if err := checkFakeHetznerSize(vs.Name, vs.SizeRaw, vs.SizeBytes); err != nil {
				return nil, err
			}
		}
	}
	for _, c := range app.Containers {
		if c.Strategy != model.StrategyRolling {
			continue
		}
		for _, m := range c.Volumes {
			if resolvedMap[m.Name].Storage == "hetzner" {
				return nil, &model.ValidationError{
					Field:   model.FieldStrategy,
					Target:  c.Name,
					Message: fmt.Sprintf("rolling deploy cannot be used with hetzner volume %q; remove rolling: true or set rolling: false", m.Name),
				}
			}
		}
	}
	for _, vs := range resolved {
		live, ok := existing[vs.Name]
		if !ok {
			continue
		}
		if vs.SizeBytes < live.SizeBytes {
			return nil, &model.ValidationError{
				Field:   model.FieldVolumeSize,
				Target:  vs.Name,
				Message: fmt.Sprintf("cannot shrink existing volume from %s to %s", live.SizeRaw, vs.SizeRaw),
			}
		}
		if vs.SizeBytes > live.SizeBytes && vs.Storage == "local" {
			return nil, &model.ValidationError{
				Field:   model.FieldVolumeSize,
				Target:  vs.Name,
				Message: fmt.Sprintf("cannot grow existing local volume from %s to %s (local storage does not support volume expansion)", live.SizeRaw, vs.SizeRaw),
			}
		}
	}
	return resolved, nil
}

func checkFakeHetznerSize(name, sizeRaw string, sizeBytes int64) error {
	unit := int64(1_000_000_000)
	isBinary := strings.HasSuffix(sizeRaw, "Mi") || strings.HasSuffix(sizeRaw, "Gi") || strings.HasSuffix(sizeRaw, "Ti")
	if isBinary || (sizeRaw == "" && sizeBytes%(1<<30) == 0) {
		unit = 1 << 30
	}
	if sizeBytes%unit != 0 {
		return &model.ValidationError{
			Field:   model.FieldVolumeSize,
			Target:  name,
			Message: fmt.Sprintf("hetzner volume size %s must be in whole-GB or whole-GiB increments (10 GB to 10,000 GB)", sizeRaw),
		}
	}
	count := sizeBytes / unit
	if count < 10 || count > 10000 {
		return &model.ValidationError{
			Field:   model.FieldVolumeSize,
			Target:  name,
			Message: fmt.Sprintf("hetzner volume size %s is outside the supported range of 10 GB to 10,000 GB", sizeRaw),
		}
	}
	return nil
}

func (f *Fake) Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "Deploy")
	if err == nil {
		err = f.checkFakeAppLocked(app)
	}
	if err == nil {
		_, err = f.checkVolumesLocked(app)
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
		app.Containers[i].Entrypoint = slices.Clone(c.Entrypoint)
		app.Containers[i].Command = slices.Clone(c.Command)
		app.Containers[i].User = c.User.Clone()
		if c.PreStart != nil {
			ps := *c.PreStart
			ps.Entrypoint = slices.Clone(ps.Entrypoint)
			ps.Command = slices.Clone(ps.Command)
			ps.User = ps.User.Clone()
			app.Containers[i].PreStart = &ps
		}
		app.Containers[i].Env = maps.Clone(c.Env)
		app.Containers[i].Volumes = slices.Clone(c.Volumes)
	}
	app.Cron = slices.Clone(app.Cron)
	for i, cr := range app.Cron {
		app.Cron[i].Entrypoint = slices.Clone(cr.Entrypoint)
		app.Cron[i].Command = slices.Clone(cr.Command)
		app.Cron[i].User = cr.User.Clone()
		app.Cron[i].Env = maps.Clone(cr.Env)
		app.Cron[i].Volumes = slices.Clone(cr.Volumes)
	}
	app.Routes = slices.Clone(app.Routes)
	for i, r := range app.Routes {
		app.Routes[i].Paths = slices.Clone(r.Paths)
	}
	app.VolumeSpecs = slices.Clone(app.VolumeSpecs)
	f.mu.Lock()
	resolvedVols, volErr := f.checkVolumesLocked(app)
	if volErr != nil {
		f.mu.Unlock()
		return volErr
	}
	if err := f.taken(app); err != nil {
		f.mu.Unlock()
		return err
	}
	if f.apps == nil {
		f.apps, f.gen, f.named, f.claims, f.claimSpecs = map[model.AppRef]model.App{}, map[model.AppRef]uint64{}, map[string]model.AppRef{}, map[model.AppRef][]string{}, map[model.AppRef]map[string]model.VolumeSpec{}
	}
	if f.claimSpecs == nil {
		f.claimSpecs = map[model.AppRef]map[string]model.VolumeSpec{}
	}
	ref := app.Ref()
	prev, updating := f.apps[ref]
	staged := app
	if updating {
		staged.Routes = prev.Routes
		staged.Cron = prev.Cron
		merged := slices.Clone(app.Containers)
		for _, old := range prev.Containers {
			if !slices.ContainsFunc(merged, func(c model.Container) bool { return c.Name == old.Name }) {
				merged = append(merged, old)
			}
		}
		staged.Containers = merged
	} else {
		staged.Routes = nil
		staged.Cron = nil
	}
	f.nextGen++
	myGen := f.nextGen
	f.apps[ref] = staged
	f.gen[ref] = myGen
	for _, vol := range app.Volumes() {
		if !slices.Contains(f.claims[ref], vol) {
			f.claims[ref] = append(f.claims[ref], vol)
		}
	}
	if len(resolvedVols) > 0 {
		if f.claimSpecs[ref] == nil {
			f.claimSpecs[ref] = map[string]model.VolumeSpec{}
		}
		for _, vs := range resolvedVols {
			f.claimSpecs[ref][vs.Name] = vs
		}
	}
	f.named[appKey(ref)] = ref
	rolloutErr := f.FailRollout[ref]
	rollbackErr := f.FailRollback[ref]
	f.mu.Unlock()
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	type item struct{ name, waiting, done string }
	var items []item
	for _, c := range app.Containers {
		items = append(items, item{c.Name, fmt.Sprintf("0 of %d running: starting", c.Replicas), fmt.Sprintf("%[1]d of %[1]d running", c.Replicas)})
	}
	for _, t := range items {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: t.name, State: t.waiting})
	}
	err = cmp.Or(context.Cause(ctx), rolloutErr)
	for _, t := range items {
		p := orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: t.name, State: t.done, Outcome: orchestrator.Done}
		if err != nil {
			p.State, p.Outcome = t.waiting, orchestrator.Failed
		}
		tell(p)
	}
	if err == nil {
		f.mu.Lock()
		if f.gen[ref] == myGen {
			f.apps[ref] = app
		}
		f.mu.Unlock()
		return nil
	}
	if !updating {
		return err
	}
	if orchestrator.IsLockLost(ctx, err) {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.RollingBack})
	if rollbackErr != nil {
		tell(orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Failed})
		return errors.Join(err, rollbackErr)
	}
	f.mu.Lock()
	if f.gen[ref] == myGen {
		f.apps[ref] = prev
	}
	f.mu.Unlock()
	tell(orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done})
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
	served := a.Hosts()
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
	a, ok := f.apps[app]
	gen := f.gen[app]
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
	for _, c := range a.Containers {
		items = append(items, item{c.Name, stopping(c.Replicas), "removed"})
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
	if f.gen[app] == gen {
		delete(f.apps, app)
		delete(f.gen, app)
		delete(f.claims, app)
		delete(f.claimSpecs, app)
		if there, ok := f.named[appKey(app)]; ok && there == app {
			delete(f.named, appKey(app))
		}
	}
	f.mu.Unlock()
	for _, t := range items {
		tell(orchestrator.Progress{Step: step, Item: t.name, State: t.done, Outcome: orchestrator.Done})
	}
	return nil
}

func (f *Fake) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Environments"); err != nil {
		return nil, err
	}
	seen := map[model.EnvironmentRef]struct{}{}
	for ref := range f.apps {
		seen[model.EnvironmentRef{Project: ref.Project, Name: ref.Environment}] = struct{}{}
	}
	envs := slices.Collect(maps.Keys(seen))
	slices.SortFunc(envs, model.EnvironmentRef.Compare)
	return envs, nil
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

func (f *Fake) Exec(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error {
	deployed, replicas, onExec, err := f.execSnapshot(ctx, app, o)
	if err != nil {
		return err
	}
	target, err := orchestrator.SelectExecTarget(deployed, replicas, o.Container, o.Instance)
	if err != nil {
		return err
	}
	if o.Ready != nil {
		if err := o.Ready(); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if onExec != nil {
		return onExec(ctx, target, o)
	}
	return nil
}

func (f *Fake) execSnapshot(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) ([]string, []orchestrator.ExecReplica, func(context.Context, orchestrator.ExecReplica, orchestrator.ExecOptions) error, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Exec"); err != nil {
		return nil, nil, nil, err
	}
	if len(o.Command) == 0 {
		return nil, nil, nil, errors.New("exec requires a command")
	}
	a, ok := f.apps[app]
	if !ok {
		return nil, nil, nil, orchestrator.ErrNoApp
	}
	var deployed []string
	for _, c := range a.Containers {
		deployed = append(deployed, c.Name)
	}
	var replicas []orchestrator.ExecReplica
	if custom, hasCustom := f.ExecReplicas[app]; hasCustom {
		replicas = slices.Clone(custom)
	} else if !f.NoReplicas[app] {
		for _, c := range a.Containers {
			for i := 1; i <= c.Replicas; i++ {
				replicas = append(replicas, orchestrator.ExecReplica{
					Instance:  fmt.Sprintf("%s-%d", c.Name, i),
					Container: c.Name,
					Running:   true,
					Ready:     true,
					Started:   Started,
				})
			}
		}
	}
	return deployed, replicas, f.OnExec, nil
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
		for _, c := range a.Containers {
			s.Want += c.Replicas
			if !slices.Contains(s.Containers, c.Name) {
				s.Containers = append(s.Containers, c.Name)
			}
			if c.Image != "" && !slices.Contains(s.Images, c.Image) {
				s.Images = append(s.Images, c.Image)
			}
		}
		for _, cr := range a.Cron {
			if !slices.Contains(s.Cron, cr.Name) {
				s.Cron = append(s.Cron, cr.Name)
			}
			if cr.Image != "" && !slices.Contains(s.Images, cr.Image) {
				s.Images = append(s.Images, cr.Image)
			}
		}
		s.Volumes = append(s.Volumes, a.Volumes()...)
		for _, claim := range f.claims[ref] {
			if !slices.Contains(s.Volumes, claim) {
				s.Volumes = append(s.Volumes, claim)
			}
		}
		for _, name := range slices.Sorted(maps.Keys(f.claimSpecs[ref])) {
			s.VolumeSpecs = append(s.VolumeSpecs, f.claimSpecs[ref][name])
		}
		slices.Sort(s.Containers)
		slices.Sort(s.Cron)
		slices.Sort(s.Volumes)
		s.Hosts = a.Hosts()
		slices.Sort(s.Hosts)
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
			for i := range c.Replicas {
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
	if err == nil && n.RegistryTLS != nil {
		err = n.RegistryTLS.Validate()
	}
	if err == nil {
		_, has := f.nodes[n.Name]
		if _, adds := f.adding[n.Name]; has || adds {
			err = fmt.Errorf("the cluster has a node %s already", n.Name)
		}
	}
	n.RegistryTLS = nil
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
			left[name] += c.Replicas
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

func fakeLabelSafeVersion(version string) string {
	if version == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(version))
	for i := 0; i < len(version); i++ {
		c := version[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	s := strings.Trim(b.String(), "._-")
	if len(s) > 63 {
		s = strings.TrimRight(s[:63], "._-")
	}
	return s
}

func (f *Fake) RunConsole(ctx context.Context, console model.ConsoleSpec, _ []netip.Addr, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "RunConsole")
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if !model.IsSafeImageRef(console.Image) {
		return fmt.Errorf("console image %q is invalid", console.Image)
	}
	for _, state := range []string{"", "waiting for the cluster to start it", "starting", "waiting for its health check"} {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: state})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
	}
	f.mu.Lock()
	f.console = console.Image
	f.consoleVersion = fakeLabelSafeVersion(console.Version)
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
	if domain != "" {
		console := "console." + domain
		for _, ref := range refs {
			if slices.ContainsFunc(f.apps[ref].Routes, func(o model.Route) bool { return !o.DefaultHost && o.Host == console }) {
				return orchestrator.ConsoleHostServed(console, ref.String())
			}
		}
	}
	planned := map[string]model.AppRef{}
	for _, ref := range refs {
		routes := slices.Clone(f.apps[ref].Routes)
		slices.SortFunc(routes, func(x, y model.Route) int { return cmp.Compare(x.Name, y.Name) })
		for _, r := range routes {
			if !r.DefaultHost || domain == "" {
				continue
			}
			host, err := orchestrator.DefaultHostUnder(ref.Name, r.Name, domain)
			if err != nil {
				return err
			}
			if prev, dup := planned[host]; dup {
				return orchestrator.DefaultHostServed(ref.Name, r.Name, host, prev.String())
			}
			for _, other := range refs {
				if slices.ContainsFunc(f.apps[other].Routes, func(o model.Route) bool { return !o.DefaultHost && o.Host == host }) {
					return orchestrator.DefaultHostServed(ref.Name, r.Name, host, other.String())
				}
			}
			planned[host] = ref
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

var cgnat = netip.MustParsePrefix("100.64.0.0/10")

func isPublicIP(a netip.Addr) bool {
	return a.Is4() && a.IsGlobalUnicast() && !a.IsPrivate() && !cgnat.Contains(a)
}

func (f *Fake) capabilitiesLocked() orchestrator.Capabilities {
	if f.Supported != nil {
		return orchestrator.Capabilities{
			MetricsServer:   f.Supported.MetricsServer,
			StorageBackends: slices.Clone(f.Supported.StorageBackends),
		}
	}
	return orchestrator.Capabilities{
		MetricsServer:   true,
		StorageBackends: []string{"local", "hetzner"},
	}
}

func (f *Fake) Capabilities() orchestrator.Capabilities {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.capabilitiesLocked()
}

// SetStorageState sets the live storage state reported by ClusterState for st.Name.
func (f *Fake) SetStorageState(st model.StorageState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.storage == nil {
		f.storage = map[string]model.StorageState{}
	}
	f.storage[st.Name] = st
}

// SetFeaturesState sets the live feature state reported by ClusterState.
func (f *Fake) SetFeaturesState(features model.ClusterFeatures) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.features = features
}

// SetConsoleState sets the live console state reported by ClusterState.
func (f *Fake) SetConsoleState(st model.ConsoleSpec) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.console = st.Image
	f.consoleVersion = st.Version
}

func (f *Fake) ClusterState(ctx context.Context) (model.ClusterState, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ClusterState"); err != nil {
		return model.ClusterState{}, err
	}
	domain := f.consoleHost
	if d, ok := strings.CutPrefix(domain, "console."); ok {
		domain = d
	}
	caps := f.capabilitiesLocked()
	byName := map[string]model.StorageState{}
	if slices.Contains(caps.StorageBackends, "local") {
		byName["local"] = model.StorageState{Name: "local", Ready: true}
	}
	for name, st := range f.storage {
		st.InUseBy = nil
		byName[name] = st
	}
	inUse := f.storageInUseLocked()
	for name, st := range byName {
		if refs := inUse[name]; len(refs) > 0 {
			st.InUseBy = refs
			byName[name] = st
		}
	}
	storage := make([]model.StorageState, 0, len(byName))
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		storage = append(storage, byName[name])
	}
	return model.ClusterState{
		Features: f.features,
		ACME:     f.acme,
		Domain:   domain,
		Console: model.ComponentState{
			Version: f.consoleVersion,
			Image:   f.console,
		},
		Storage: storage,
	}, nil
}

func (f *Fake) ReconcileACME(ctx context.Context, acme model.ACMEConfig, nodes []model.Node, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	err := f.begin(ctx, "ReconcileACME")
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(nodes, func(n model.Node) bool { return isPublicIP(n.PublicAddress) }) {
		return nil
	}
	tell(orchestrator.Progress{Step: orchestrator.Applying})
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	const itemName = "certificate issuer"
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: itemName, State: "waiting for ready"})
	if ctx.Err() != nil {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: itemName, State: "waiting for ready", Outcome: orchestrator.Failed})
		return context.Cause(ctx)
	}
	f.mu.Lock()
	f.acme = acme
	f.mu.Unlock()
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: itemName, State: "ready", Outcome: orchestrator.Done})
	return nil
}

func (f *Fake) ReconcileFeatures(ctx context.Context, want model.ClusterFeatures, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	err := f.begin(ctx, "ReconcileFeatures")
	caps := f.capabilitiesLocked()
	was := f.features
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if want.MetricsServer && !caps.MetricsServer {
		return errors.New("metrics-server isn't supported by this cluster backend")
	}
	if want.MetricsServer && !model.IsOCITag(want.MetricsServerVersion) {
		return fmt.Errorf("metrics-server version %q is invalid", want.MetricsServerVersion)
	}
	const itemName = "metrics-server"
	if want.MetricsServer {
		tell(orchestrator.Progress{Step: orchestrator.Applying})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
		tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: itemName, State: "0 of 1 running"})
		if ctx.Err() != nil {
			tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: itemName, State: "0 of 1 running", Outcome: orchestrator.Failed})
			return context.Cause(ctx)
		}
		f.mu.Lock()
		f.features = model.ClusterFeatures{
			MetricsServer:        true,
			MetricsServerVersion: want.MetricsServerVersion,
		}
		f.mu.Unlock()
		tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: itemName, State: "1 of 1 running", Outcome: orchestrator.Done})
		return nil
	}
	if !was.MetricsServer {
		return nil
	}
	tell(orchestrator.Progress{Step: orchestrator.Removing})
	tell(orchestrator.Progress{Step: orchestrator.Removing, Item: itemName, State: "removing"})
	if ctx.Err() != nil {
		tell(orchestrator.Progress{Step: orchestrator.Removing, Item: itemName, State: "removing", Outcome: orchestrator.Failed})
		return context.Cause(ctx)
	}
	f.mu.Lock()
	f.features = model.ClusterFeatures{}
	f.mu.Unlock()
	tell(orchestrator.Progress{Step: orchestrator.Removing, Item: itemName, State: "removed", Outcome: orchestrator.Done})
	return nil
}

func (f *Fake) storageInUseLocked() map[string][]string {
	inUse := map[string][]string{}
	for k, v := range f.StorageInUse {
		inUse[k] = slices.Clone(v)
	}
	for ref, claims := range f.claimSpecs {
		for _, vs := range claims {
			if vs.Storage == "" || vs.Storage == "local" {
				continue
			}
			label := ref.String() + "/" + vs.Name
			if !slices.Contains(inUse[vs.Storage], label) {
				inUse[vs.Storage] = append(inUse[vs.Storage], label)
			}
		}
	}
	for k := range inUse {
		slices.Sort(inUse[k])
	}
	return inUse
}

func (f *Fake) ReconcileStorage(ctx context.Context, want model.StorageConfig, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	err := f.begin(ctx, "ReconcileStorage")
	caps := f.capabilitiesLocked()
	had := maps.Clone(f.storage)
	inUse := f.storageInUseLocked()
	f.mu.Unlock()
	if err != nil {
		return err
	}
	next := map[string]model.StorageState{}
	seen := map[string]bool{}
	for _, b := range want.Backends {
		if b.Name == "" || !slices.Contains(caps.StorageBackends, b.Name) {
			return fmt.Errorf("storage backend %q isn't supported", b.Name)
		}
		if seen[b.Name] {
			return fmt.Errorf("storage backend %q is listed more than once", b.Name)
		}
		seen[b.Name] = true
		if b.Name == "local" {
			continue
		}
		fsType := b.FS
		hash := b.SecretHash
		if b.Name == "hetzner" {
			if fsType == "" {
				fsType = "ext4"
			}
			if fsType != "ext4" && fsType != "xfs" {
				return fmt.Errorf("%s storage filesystem %q isn't supported (expected ext4 or xfs)", b.Name, fsType)
			}
			if b.Endpoint != "" {
				if len(b.Endpoint) > 2048 || strings.Contains(b.Endpoint, "@") || !strings.HasPrefix(b.Endpoint, "https://") {
					return fmt.Errorf("%s storage endpoint is invalid", b.Name)
				}
				for _, r := range b.Endpoint {
					if r < 0x21 || r > 0x7e {
						return fmt.Errorf("%s storage endpoint is invalid", b.Name)
					}
				}
				u, uerr := url.Parse(b.Endpoint)
				if uerr != nil || u.Scheme != "https" || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" {
					return fmt.Errorf("%s storage endpoint is invalid", b.Name)
				}
			}
			if b.CA != "" {
				if b.Endpoint == "" {
					return fmt.Errorf("%s storage CA requires endpoint", b.Name)
				}
				pool := x509.NewCertPool()
				if !pool.AppendCertsFromPEM([]byte(b.CA)) {
					return fmt.Errorf("%s storage CA has no valid PEM certificates", b.Name)
				}
			}
			tok := b.Credentials["token"]
			if tok == "" {
				return fmt.Errorf("%s storage backend requires a token", b.Name)
			}
			if hash == "" {
				hash = model.StorageSecretHash(tok)
			}
			if !model.IsOCITag(b.Version) {
				return fmt.Errorf("%s storage version %q is invalid", b.Name, b.Version)
			}
		}
		next[b.Name] = model.StorageState{
			Name:       b.Name,
			Version:    b.Version,
			FS:         fsType,
			Endpoint:   b.Endpoint,
			CA:         b.CA,
			SecretHash: hash,
			Ready:      true,
		}
	}
	if want.Default != "" {
		if want.Default == "local" {
			if !slices.Contains(caps.StorageBackends, "local") {
				return fmt.Errorf("storage backend %q isn't supported", want.Default)
			}
		} else if _, ok := next[want.Default]; !ok {
			return fmt.Errorf("default storage backend %q isn't configured", want.Default)
		}
	}
	var toRemove []string
	for _, name := range slices.Sorted(maps.Keys(had)) {
		if _, keep := next[name]; keep {
			continue
		}
		if refs := inUse[name]; len(refs) > 0 {
			slices.Sort(refs)
			return fmt.Errorf("storage backend %q is still in use by %s", name, strings.Join(refs, ", "))
		}
		toRemove = append(toRemove, name)
	}
	toApply := slices.Sorted(maps.Keys(next))

	if len(toRemove) > 0 {
		tell(orchestrator.Progress{Step: orchestrator.Removing})
		for _, name := range toRemove {
			tell(orchestrator.Progress{Step: orchestrator.Removing, Item: name, State: "removing"})
		}
		if ctx.Err() != nil {
			for _, name := range toRemove {
				tell(orchestrator.Progress{Step: orchestrator.Removing, Item: name, State: "removing", Outcome: orchestrator.Failed})
			}
			return context.Cause(ctx)
		}
		f.mu.Lock()
		liveInUse := f.storageInUseLocked()
		for _, name := range toRemove {
			if refs := liveInUse[name]; len(refs) > 0 {
				f.mu.Unlock()
				for _, r := range toRemove {
					tell(orchestrator.Progress{Step: orchestrator.Removing, Item: r, State: "removing", Outcome: orchestrator.Failed})
				}
				return fmt.Errorf("storage backend %q is still in use by %s", name, strings.Join(refs, ", "))
			}
		}
		if len(toApply) == 0 {
			f.storage = nil
		} else {
			for _, name := range toRemove {
				delete(f.storage, name)
			}
		}
		f.mu.Unlock()
		for _, name := range toRemove {
			tell(orchestrator.Progress{Step: orchestrator.Removing, Item: name, State: "removed", Outcome: orchestrator.Done})
		}
	}
	if len(toApply) > 0 {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		tell(orchestrator.Progress{Step: orchestrator.Applying})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
		for _, name := range toApply {
			tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: name, State: "starting"})
		}
		if ctx.Err() != nil {
			for _, name := range toApply {
				tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: name, State: "starting", Outcome: orchestrator.Failed})
			}
			return context.Cause(ctx)
		}
		f.mu.Lock()
		f.storage = maps.Clone(next)
		f.mu.Unlock()
		for _, name := range toApply {
			tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: name, State: "ready", Outcome: orchestrator.Done})
		}
	}
	return nil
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
