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
	OnBuildJob      func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error)

	mu             sync.Mutex
	apps           map[model.AppRef]model.App
	appSecrets     map[model.AppRef]map[string]string
	gen            map[model.AppRef]uint64
	nextGen        uint64
	named          map[string]model.AppRef
	claims         map[model.AppRef][]string
	claimSpecs     map[model.AppRef]map[string]model.VolumeSpec
	nodes          map[string]model.Node
	adding         map[string]bool
	cordoned       map[string]bool
	notReady       map[string]bool
	joinTokens     map[string]model.JoinToken
	joinTokenSeq   int
	netpolCalls    []string
	certCalls      []string
	serverTLSCA    string
	console        string
	consoleVersion string
	consoleHost    string
	features          model.ClusterFeatures
	acme              model.ACMEConfig
	storage                  map[string]model.StorageProviderState
	storageCreds             map[string]map[string]string
	VerifyStorageCredentials func(ctx context.Context, cfg model.StorageProvider) error
	failures                 map[string]error
	appExecIncomplete        bool
	deployIDs                map[model.AppRef]string
}

func (f *Fake) SetAppExecAccessIncomplete(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.appExecIncomplete = v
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
	return checkFakeApp(app)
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

type fakeLiveBackend struct {
	provider      model.StorageProviderState
	backend       model.StorageBackendState
	spec          model.StorageProviderSpec
	providerReady bool
	backendReady  bool
}

func (f *Fake) liveBackendsLocked() (map[string]fakeLiveBackend, map[string]model.StorageProviderSpec) {
	caps := f.capabilitiesLocked()
	specs := make(map[string]model.StorageProviderSpec, len(caps.StorageProviders))
	backends := map[string]fakeLiveBackend{}
	for _, sp := range caps.StorageProviders {
		specs[sp.Name] = sp
		if sp.BuiltIn {
			st := model.StorageProviderState{
				Name:  sp.Name,
				Ready: true,
				Backends: []model.StorageBackendState{
					{Name: sp.Name, Ready: true},
				},
			}
			backends[sp.Name] = fakeLiveBackend{
				provider:      st,
				backend:       st.Backends[0],
				spec:          sp,
				providerReady: true,
				backendReady:  true,
			}
		}
	}
	for name, st := range f.storage {
		sp, ok := specs[name]
		if !ok {
			continue
		}
		for _, b := range st.Backends {
			backends[b.Name] = fakeLiveBackend{
				provider:      st,
				backend:       b,
				spec:          sp,
				providerReady: st.Ready,
				backendReady:  b.Ready,
			}
		}
	}
	return backends, specs
}

func (f *Fake) checkVolumesLocked(app model.App) ([]model.VolumeSpec, error) {
	mounted := app.Volumes()
	if len(mounted) == 0 {
		return nil, nil
	}
	liveBackends, specs := f.liveBackendsLocked()
	byName := make(map[string]model.VolumeSpec, len(app.VolumeSpecs))
	for _, vs := range app.VolumeSpecs {
		byName[vs.Name] = vs
	}
	resolved := make([]model.VolumeSpec, 0, len(mounted))
	resolvedMap := make(map[string]model.VolumeSpec, len(mounted))
	volCapsMap := make(map[string]model.VolumeCapabilities, len(mounted))
	for _, name := range mounted {
		vs := byName[name]
		vs.Name = name
		if vs.Storage == "" {
			vs.Storage = "local"
		}
		lb, ok := liveBackends[vs.Storage]
		if !ok {
			if sp, isProv := specs[vs.Storage]; isProv && !sp.BuiltIn {
				return nil, &model.ValidationError{
					Field:   model.FieldVolumeStorage,
					Target:  name,
					Message: fmt.Sprintf("storage backend %q is not enabled on this cluster; configure it in cluster.yaml and run mooctl cluster apply, or enable it in the Console", vs.Storage),
				}
			}
			return nil, &model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  name,
				Message: fmt.Sprintf("unknown or unconfigured storage backend %q", vs.Storage),
			}
		}
		if !lb.providerReady || !lb.backendReady {
			return nil, &model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  name,
				Message: fmt.Sprintf("storage backend %q is not ready on this cluster; run mooctl cluster status to inspect it", vs.Storage),
			}
		}
		vc := lb.spec.VolumeCapabilitiesFor(lb.backend.Options)
		switch {
		case vs.SizeRaw != "":
			n, err := model.ParseVolumeSize(vs.SizeRaw)
			if err != nil {
				return nil, &model.ValidationError{Field: model.FieldVolumeSize, Target: name, Message: err.Error()}
			}
			vs.SizeBytes = n
		case vs.SizeBytes > 0:
			vs.SizeRaw = model.FormatVolumeSize(vs.SizeBytes)
		default:
			def := vc.Bounds.DefaultSize
			if def == "" {
				def = "1Gi"
			}
			n, err := model.ParseVolumeSize(def)
			if err != nil {
				return nil, &model.ValidationError{Field: model.FieldVolumeSize, Target: name, Message: err.Error()}
			}
			vs.SizeRaw = def
			vs.SizeBytes = n
		}
		resolved = append(resolved, vs)
		resolvedMap[name] = vs
		volCapsMap[name] = vc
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
		if err := volCapsMap[vs.Name].CheckSize(vs.Name, vs.Storage, vs.SizeRaw, vs.SizeBytes); err != nil {
			return nil, err
		}
	}
	for _, c := range app.Containers {
		if c.Strategy != model.StrategyRolling {
			continue
		}
		for _, m := range c.Volumes {
			if volCapsMap[m.Name].Movable {
				return nil, &model.ValidationError{
					Field:   model.FieldStrategy,
					Target:  c.Name,
					Message: fmt.Sprintf("rolling deploy cannot be used with %s volume %q; remove rolling: true or set rolling: false", resolvedMap[m.Name].Storage, m.Name),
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
		if vs.SizeBytes > live.SizeBytes && volCapsMap[vs.Name].Resize == model.ResizeNone {
			return nil, &model.ValidationError{
				Field:   model.FieldVolumeSize,
				Target:  vs.Name,
				Message: fmt.Sprintf("cannot grow existing %s volume from %s to %s (%s storage does not support volume expansion)", vs.Storage, live.SizeRaw, vs.SizeRaw, vs.Storage),
			}
		}
	}
	return resolved, nil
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
			if deployID := orchestrator.DeployID(ctx); deployID != "" {
				if f.deployIDs == nil {
					f.deployIDs = map[model.AppRef]string{}
				}
				f.deployIDs[ref] = deployID
			} else {
				delete(f.deployIDs, ref)
			}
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

func (f *Fake) AppSecrets(ctx context.Context, app model.AppRef) (map[string]string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "AppSecrets"); err != nil {
		return nil, err
	}
	src := f.appSecrets[app]
	out := make(map[string]string, len(src))
	maps.Copy(out, src)
	return out, nil
}

func (f *Fake) PutAppSecrets(ctx context.Context, app model.AppRef, secrets map[string]string) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "PutAppSecrets"); err != nil {
		return err
	}
	if err := model.CheckName(app.Project); err != nil {
		return fmt.Errorf("project: %w", err)
	}
	if err := model.CheckName(app.Environment); err != nil {
		return fmt.Errorf("environment: %w", err)
	}
	if err := model.CheckName(app.Name); err != nil {
		return fmt.Errorf("name: %w", err)
	}
	for k := range secrets {
		if k == "" || len(k) > 253 {
			return fmt.Errorf("invalid secret key %q", k)
		}
	}
	if len(secrets) == 0 {
		delete(f.appSecrets, app)
		return nil
	}
	if _, exists := f.apps[app]; !exists {
		return fmt.Errorf("writing %s's secrets: %w", app, orchestrator.ErrNoApp)
	}
	if f.appSecrets == nil {
		f.appSecrets = map[model.AppRef]map[string]string{}
	}
	cp := make(map[string]string, len(secrets))
	maps.Copy(cp, secrets)
	f.appSecrets[app] = cp
	return nil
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
		delete(f.deployIDs, app)
		delete(f.appSecrets, app)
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

func (f *Fake) App(ctx context.Context, app model.AppRef) (model.AppState, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "App"); err != nil {
		return model.AppState{}, err
	}
	a, ok := f.apps[app]
	if !ok {
		return model.AppState{}, orchestrator.ErrNoApp
	}
	return f.appState(app, a), nil
}

func (f *Fake) Apps(ctx context.Context) ([]model.AppState, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Apps"); err != nil {
		return nil, err
	}
	var apps []model.AppState
	for _, ref := range f.refs() {
		apps = append(apps, f.appState(ref, f.apps[ref]))
	}
	return apps, nil
}

func (f *Fake) appState(ref model.AppRef, a model.App) model.AppState {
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
	s.DeployID = f.deployIDs[ref]
	if !f.NoReplicas[ref] {
		s.Ready = s.Want
	}
	return s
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

func (f *Fake) IsReservedScope(name string) bool {
	return name == "default" || name == "moostack-system" || strings.HasPrefix(name, "moostack-system-") || name == "moostack-builds" || strings.HasPrefix(name, "moostack-builds-")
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
		pubAddress := ""
		if n.PublicAddress.IsValid() {
			pubAddress = n.PublicAddress.String()
		}
		readiness := model.NodeReady
		if f.adding[name] || f.notReady[name] {
			readiness = model.NodeNotReady
		}
		nodes = append(nodes, model.NodeState{
			Name:          name,
			Address:       address,
			PublicAddress: pubAddress,
			Architecture:  n.Architecture,
			MemoryMiB:     n.MemoryMiB,
			ControlPlane:  n.ControlPlane,
			Readiness:     readiness,
			Cordoned:      f.cordoned[name],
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
	if console.Registry != nil {
		if err := console.Registry.Validate(); err != nil {
			return fmt.Errorf("server registry credentials: %w", err)
		}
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
		return "", errors.New("the server isn't running")
	}
	return "fake-console-token", nil
}

func (f *Fake) ServerAPIToken(ctx context.Context) (string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ServerAPIToken"); err != nil {
		return "", err
	}
	if f.console == "" {
		return "", errors.New("the server isn't running")
	}
	return "mst_fake_api_token_0123456789abcdef0123456789", nil
}

func (f *Fake) BackfillAppExecAccess(ctx context.Context) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "BackfillAppExecAccess"); err != nil {
		return err
	}
	f.appExecIncomplete = false
	return nil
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

func defaultLocalStorageSpec() model.StorageProviderSpec {
	return model.StorageProviderSpec{
		Name:      "local",
		BuiltIn:   true,
		Versioned: false,
		Volume: model.VolumeCapabilities{
			Movable: false,
			Resize:  model.ResizeNone,
			Bounds: model.VolumeSizeBounds{
				DefaultSize: "1Gi",
				UnitRule:    model.SizeUnitAny,
			},
		},
	}
}

func cloneProviderSpecs(src []model.StorageProviderSpec) []model.StorageProviderSpec {
	if len(src) == 0 {
		return nil
	}
	out := make([]model.StorageProviderSpec, len(src))
	for i, sp := range src {
		out[i] = sp.Clone()
	}
	slices.SortFunc(out, func(a, b model.StorageProviderSpec) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out
}

func (f *Fake) capabilitiesLocked() orchestrator.Capabilities {
	if f.Supported != nil {
		return orchestrator.Capabilities{
			MetricsServer:    f.Supported.MetricsServer,
			InClusterBuilds:  f.Supported.InClusterBuilds,
			StorageProviders: cloneProviderSpecs(f.Supported.StorageProviders),
		}
	}
	return orchestrator.Capabilities{
		MetricsServer:    true,
		InClusterBuilds:  true,
		StorageProviders: []model.StorageProviderSpec{defaultLocalStorageSpec()},
	}
}

func (f *Fake) Capabilities() orchestrator.Capabilities {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.capabilitiesLocked()
}

func (f *Fake) SetStorageState(st model.StorageProviderState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.storage == nil {
		f.storage = map[string]model.StorageProviderState{}
	}
	f.storage[st.Name] = st.Clone()
}

func (f *Fake) SetFeaturesState(features model.ClusterFeatures) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.features = features
}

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
	byName := map[string]model.StorageProviderState{}
	for _, sp := range caps.StorageProviders {
		if sp.BuiltIn {
			byName[sp.Name] = model.StorageProviderState{
				Name:  sp.Name,
				Ready: true,
				Backends: []model.StorageBackendState{
					{Name: sp.Name, Ready: true},
				},
			}
		}
	}
	inUse := f.storageInUseLocked()
	for name, st := range f.storage {
		cp := st.Clone()
		groups := make([][]string, 0, len(cp.Backends)+2)
		groups = append(groups, st.InUseBy, inUse[name])
		for i := range cp.Backends {
			cp.Backends[i].InUseBy = backendInUseRefs(cp.Backends[i], inUse)
			groups = append(groups, cp.Backends[i].InUseBy)
		}
		cp.InUseBy = mergeUniqueSorted(groups...)
		slices.SortFunc(cp.Backends, func(a, b model.StorageBackendState) int {
			return cmp.Compare(a.Name, b.Name)
		})
		byName[name] = cp
	}
	storage := make([]model.StorageProviderState, 0, len(byName))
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
		Storage:                 storage,
		AppExecAccessIncomplete: f.appExecIncomplete,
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

func validateOptionsAgainstSpecs(scope string, raw map[string]string, specs []model.StorageOptionSpec, parentEff map[string]string) (map[string]string, error) {
	byName := make(map[string]model.StorageOptionSpec, len(specs))
	for _, sp := range specs {
		byName[sp.Name] = sp
	}
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		if _, ok := byName[k]; !ok {
			return nil, fmt.Errorf("%s: unknown option %q", scope, k)
		}
	}
	eff := map[string]string{}
	for _, sp := range specs {
		val := raw[sp.Name]
		if val == "" && sp.Default != "" {
			val = sp.Default
		}
		if err := sp.ValidateValue(val); err != nil {
			return nil, fmt.Errorf("%s: %w", scope, err)
		}
		if val != "" {
			eff[sp.Name] = val
		}
	}
	for _, sp := range specs {
		if sp.RequiresOption != "" && eff[sp.Name] != "" && eff[sp.RequiresOption] == "" && parentEff[sp.RequiresOption] == "" {
			return nil, fmt.Errorf("%s: option %q requires %q", scope, sp.Name, sp.RequiresOption)
		}
	}
	if len(eff) == 0 {
		return nil, nil
	}
	return eff, nil
}

func mergeUniqueSorted(groups ...[]string) []string {
	var out []string
	for _, g := range groups {
		for _, r := range g {
			if r != "" && !slices.Contains(out, r) {
				out = append(out, r)
			}
		}
	}
	slices.Sort(out)
	return out
}

func backendInUseRefs(b model.StorageBackendState, inUse map[string][]string) []string {
	return mergeUniqueSorted(b.InUseBy, inUse[b.Name])
}

func providerInUseRefs(st model.StorageProviderState, inUse map[string][]string) []string {
	groups := make([][]string, 0, len(st.Backends)*2+2)
	groups = append(groups, st.InUseBy, inUse[st.Name])
	for _, b := range st.Backends {
		groups = append(groups, b.InUseBy, inUse[b.Name])
	}
	return mergeUniqueSorted(groups...)
}

func (f *Fake) commitStorageLocked(next map[string]model.StorageProviderState) error {
	liveInUse := f.storageInUseLocked()
	for _, name := range slices.Sorted(maps.Keys(f.storage)) {
		liveProv := f.storage[name]
		nextProv, keep := next[name]
		if !keep {
			if refs := providerInUseRefs(liveProv, liveInUse); len(refs) > 0 {
				return fmt.Errorf("storage provider %q is still in use by %s", name, strings.Join(refs, ", "))
			}
			continue
		}
		wantBackends := map[string]bool{}
		for _, b := range nextProv.Backends {
			wantBackends[b.Name] = true
		}
		for _, lb := range liveProv.Backends {
			if wantBackends[lb.Name] {
				continue
			}
			if refs := backendInUseRefs(lb, liveInUse); len(refs) > 0 {
				return fmt.Errorf("storage backend %q is still in use by %s", lb.Name, strings.Join(refs, ", "))
			}
		}
	}
	if len(next) == 0 {
		f.storage = nil
		return nil
	}
	replaced := make(map[string]model.StorageProviderState, len(next))
	for k, v := range next {
		st := v.Clone()
		if prev, ok := f.storage[k]; ok {
			st.InUseBy = slices.Clone(prev.InUseBy)
			prevBackends := make(map[string][]string, len(prev.Backends))
			for _, pb := range prev.Backends {
				prevBackends[pb.Name] = pb.InUseBy
			}
			for i := range st.Backends {
				st.Backends[i].InUseBy = slices.Clone(prevBackends[st.Backends[i].Name])
			}
		}
		replaced[k] = st
	}
	f.storage = replaced
	return nil
}

func (f *Fake) ReconcileStorage(ctx context.Context, want model.StorageConfig, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	err := f.begin(ctx, "ReconcileStorage")
	caps := f.capabilitiesLocked()
	had := make(map[string]model.StorageProviderState, len(f.storage))
	for k, v := range f.storage {
		had[k] = v.Clone()
	}
	inUse := f.storageInUseLocked()
	f.mu.Unlock()
	if err != nil {
		return err
	}

	specByName := make(map[string]model.StorageProviderSpec, len(caps.StorageProviders))
	builtInNames := map[string]bool{}
	for _, sp := range caps.StorageProviders {
		specByName[sp.Name] = sp
		if sp.BuiltIn {
			builtInNames[sp.Name] = true
		}
	}

	next := map[string]model.StorageProviderState{}
	nextCreds := map[string]map[string]string{}
	var verifyList []model.StorageProvider
	seenProviders := map[string]bool{}
	seenBackends := map[string]bool{}
	for _, p := range want.Providers {
		sp, ok := specByName[p.Name]
		if p.Name == "" || !ok {
			return fmt.Errorf("storage provider %q isn't supported", p.Name)
		}
		if seenProviders[p.Name] {
			return fmt.Errorf("storage provider %q is listed more than once", p.Name)
		}
		seenProviders[p.Name] = true
		if sp.BuiltIn {
			if p.Version != "" {
				return fmt.Errorf("built-in storage provider %q does not accept a version", p.Name)
			}
			if len(p.Options) > 0 || len(p.Credentials) > 0 {
				return fmt.Errorf("built-in storage provider %q does not accept options or credentials", p.Name)
			}
			for _, b := range p.Backends {
				if b.Name != p.Name || len(b.Options) > 0 {
					return fmt.Errorf("built-in storage provider %q cannot configure backend %q", p.Name, b.Name)
				}
			}
			continue
		}
		if sp.Versioned {
			if !model.IsOCITag(p.Version) {
				return fmt.Errorf("storage provider %q version %q is invalid", p.Name, p.Version)
			}
		} else if p.Version != "" {
			return fmt.Errorf("storage provider %q does not accept a version", p.Name)
		}
		effProvOpts, err := validateOptionsAgainstSpecs("storage provider "+p.Name, p.Options, sp.ProviderOptions, nil)
		if err != nil {
			return err
		}
		credSpecs := make(map[string]model.StorageCredentialSpec, len(sp.Credentials))
		for _, cs := range sp.Credentials {
			credSpecs[cs.Name] = cs
		}
		for _, k := range slices.Sorted(maps.Keys(p.Credentials)) {
			if _, ok := credSpecs[k]; !ok {
				return fmt.Errorf("storage provider %q: unknown credential %q", p.Name, k)
			}
		}
		for _, cs := range sp.Credentials {
			if cs.Required && p.Credentials[cs.Name] == "" {
				return fmt.Errorf("storage provider %q requires credential %q", p.Name, cs.Name)
			}
		}
		hash := model.StorageSecretHash(p.Credentials)
		if p.SecretHash != "" && p.SecretHash != hash {
			return fmt.Errorf("storage provider %q secret hash does not match credentials", p.Name)
		}
		if len(p.Backends) == 0 {
			return fmt.Errorf("storage provider %q must declare at least one backend", p.Name)
		}
		backends := make([]model.StorageBackendState, 0, len(p.Backends))
		for _, b := range p.Backends {
			if err := model.CheckName(b.Name); err != nil {
				return fmt.Errorf("storage provider %q backend %q: %w", p.Name, b.Name, err)
			}
			if builtInNames[b.Name] || b.Name == "local" {
				return fmt.Errorf("storage backend name %q is reserved", b.Name)
			}
			if seenBackends[b.Name] {
				return fmt.Errorf("storage backend %q is declared more than once", b.Name)
			}
			seenBackends[b.Name] = true
			effBOpts, err := validateOptionsAgainstSpecs(fmt.Sprintf("storage backend %s", b.Name), b.Options, sp.BackendOptions, effProvOpts)
			if err != nil {
				return err
			}
			backends = append(backends, model.StorageBackendState{
				Name:    b.Name,
				Options: effBOpts,
				Ready:   true,
			})
		}
		slices.SortFunc(backends, func(a, b model.StorageBackendState) int {
			return cmp.Compare(a.Name, b.Name)
		})
		next[p.Name] = model.StorageProviderState{
			Name:       p.Name,
			Version:    p.Version,
			Options:    effProvOpts,
			SecretHash: hash,
			Ready:      true,
			Backends:   backends,
		}
		if len(p.Credentials) > 0 {
			nextCreds[p.Name] = maps.Clone(p.Credentials)
		}
		normBackends := make([]model.StorageBackend, len(backends))
		for i, b := range backends {
			normBackends[i] = model.StorageBackend{Name: b.Name, Options: maps.Clone(b.Options)}
		}
		verifyList = append(verifyList, model.StorageProvider{
			Name:        p.Name,
			Version:     p.Version,
			Options:     maps.Clone(effProvOpts),
			SecretHash:  hash,
			Credentials: maps.Clone(p.Credentials),
			Backends:    normBackends,
		})
	}

	if want.Default != "" {
		if builtInNames[want.Default] {
		} else if !seenBackends[want.Default] {
			return fmt.Errorf("default storage backend %q isn't configured", want.Default)
		}
	}

	var toRemove []string
	for _, name := range slices.Sorted(maps.Keys(had)) {
		liveProv := had[name]
		nextProv, keep := next[name]
		if !keep {
			if refs := providerInUseRefs(liveProv, inUse); len(refs) > 0 {
				return fmt.Errorf("storage provider %q is still in use by %s", name, strings.Join(refs, ", "))
			}
			toRemove = append(toRemove, name)
			continue
		}
		wantBackends := map[string]bool{}
		for _, b := range nextProv.Backends {
			wantBackends[b.Name] = true
		}
		for _, lb := range liveProv.Backends {
			if wantBackends[lb.Name] {
				continue
			}
			if refs := backendInUseRefs(lb, inUse); len(refs) > 0 {
				return fmt.Errorf("storage backend %q is still in use by %s", lb.Name, strings.Join(refs, ", "))
			}
		}
	}
	toApply := slices.Sorted(maps.Keys(next))

	if len(toApply) > 0 {
		tell(orchestrator.Progress{Step: orchestrator.Applying})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		f.mu.Lock()
		verifyFn := f.VerifyStorageCredentials
		f.mu.Unlock()
		if verifyFn != nil {
			slices.SortFunc(verifyList, func(a, b model.StorageProvider) int {
				return cmp.Compare(a.Name, b.Name)
			})
			for _, vp := range verifyList {
				itemName := "storage/" + vp.Name
				tell(orchestrator.Progress{Step: orchestrator.Applying, Item: itemName, State: "verifying credentials"})
				if err := verifyFn(ctx, vp); err != nil {
					tell(orchestrator.Progress{Step: orchestrator.Applying, Item: itemName, State: "verifying credentials", Outcome: orchestrator.Failed})
					return err
				}
				tell(orchestrator.Progress{Step: orchestrator.Applying, Item: itemName, State: "verified", Outcome: orchestrator.Done})
			}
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
		if len(toRemove) == 0 {
			f.mu.Lock()
			commitErr := f.commitStorageLocked(next)
			if commitErr == nil {
				f.storageCreds = nextCreds
			}
			f.mu.Unlock()
			if commitErr != nil {
				for _, a := range toApply {
					tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: a, State: "starting", Outcome: orchestrator.Failed})
				}
				return commitErr
			}
		}
		for _, name := range toApply {
			tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: name, State: "ready", Outcome: orchestrator.Done})
		}
	}
	if len(toRemove) > 0 {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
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
		commitErr := f.commitStorageLocked(next)
		if commitErr == nil {
			f.storageCreds = nextCreds
		}
		f.mu.Unlock()
		if commitErr != nil {
			for _, r := range toRemove {
				tell(orchestrator.Progress{Step: orchestrator.Removing, Item: r, State: "removing", Outcome: orchestrator.Failed})
			}
			return commitErr
		}
		for _, name := range toRemove {
			tell(orchestrator.Progress{Step: orchestrator.Removing, Item: name, State: "removed", Outcome: orchestrator.Done})
		}
	}
	return nil
}

func (f *Fake) StorageCredentials(ctx context.Context, provider string) (map[string]string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "StorageCredentials"); err != nil {
		return nil, err
	}
	caps := f.capabilitiesLocked()
	var found bool
	var builtIn bool
	for _, sp := range caps.StorageProviders {
		if sp.Name == provider {
			found = true
			builtIn = sp.BuiltIn
			break
		}
	}
	if provider == "" || !found {
		return nil, fmt.Errorf("storage provider %q isn't supported", provider)
	}
	if builtIn {
		return nil, nil
	}
	creds := f.storageCreds[provider]
	if len(creds) == 0 {
		return nil, nil
	}
	return maps.Clone(creds), nil
}

func (f *Fake) SetNodeNotReady(name string, notReady bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.notReady == nil {
		f.notReady = map[string]bool{}
	}
	if notReady {
		f.notReady[name] = true
	} else {
		delete(f.notReady, name)
	}
}

func (f *Fake) SetServerTLSCA(pem string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.serverTLSCA = pem
}

func (f *Fake) JoinTokens() map[string]model.JoinToken {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.joinTokens)
}

func (f *Fake) NetpolCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.netpolCalls)
}

func (f *Fake) CertCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.certCalls)
}

func (f *Fake) PutLiveNode(n model.Node) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nodes == nil {
		f.nodes = map[string]model.Node{}
	}
	f.nodes[n.Name] = n
	delete(f.adding, n.Name)
}

func (f *Fake) CreateJoinToken(ctx context.Context, ttl time.Duration) (model.JoinToken, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "CreateJoinToken"); err != nil {
		return model.JoinToken{}, err
	}
	if ttl == 0 {
		ttl = 15 * time.Minute
	}
	if ttl < time.Second || ttl > time.Hour {
		return model.JoinToken{}, fmt.Errorf("join token TTL %s out of range", ttl)
	}
	f.joinTokenSeq++
	id := fmt.Sprintf("tok%03d", f.joinTokenSeq)
	jt := model.JoinToken{
		ID:        id,
		Token:     fmt.Sprintf("K10fakehash::%s.secret000000%04d", id, f.joinTokenSeq),
		ExpiresAt: time.Now().UTC().Add(ttl).Truncate(time.Second),
	}
	if f.joinTokens == nil {
		f.joinTokens = map[string]model.JoinToken{}
	}
	f.joinTokens[id] = jt
	return jt, nil
}

func (f *Fake) DeleteJoinToken(ctx context.Context, id string) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "DeleteJoinToken"); err != nil {
		return err
	}
	if len(id) != 6 {
		return fmt.Errorf("invalid join token id %q", id)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return fmt.Errorf("invalid join token id %q", id)
		}
	}
	delete(f.joinTokens, id)
	return nil
}

func (f *Fake) ReconcileNodeIsolation(ctx context.Context, pending []model.Node, leaving string) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ReconcileNodeIsolation"); err != nil {
		return err
	}
	var parts []string
	for _, p := range pending {
		if p.Name != "" {
			parts = append(parts, fmt.Sprintf("%s(%s)", p.Name, p.PrivateAddress))
		}
	}
	f.netpolCalls = append(f.netpolCalls, fmt.Sprintf("add=%s leave=%s", strings.Join(parts, ","), leaving))
	return nil
}

func (f *Fake) ReconcileNodeCertificates(ctx context.Context, _ model.ACMEConfig, added model.Node, leaving string) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ReconcileNodeCertificates"); err != nil {
		return err
	}
	f.certCalls = append(f.certCalls, fmt.Sprintf("add=%s(%s) leave=%s", added.Name, added.PublicAddress, leaving))
	return nil
}

func (f *Fake) NodeVolumes(ctx context.Context, name string) ([]string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "NodeVolumes"); err != nil {
		return nil, err
	}
	return slices.Clone(f.Volumes[name]), nil
}

func (f *Fake) DrainNode(ctx context.Context, name string, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "DrainNode")
	_, has := f.nodes[name]
	held := slices.Clone(f.Volumes[name])
	type item struct{ name, waiting string }
	var items []item
	left := map[string]int{}
	for _, app := range f.refs() {
		for _, c := range f.apps[app].Containers {
			n := app.Name + "-" + c.Name
			if left[n] == 0 {
				items = append(items, item{name: n})
			}
			left[n] += c.Replicas
		}
	}
	for i, t := range items {
		items[i].waiting = stopping(left[t.name])
	}
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if !has {
		return nil
	}
	if len(held) > 0 && !o.LoseVolumes {
		return &orchestrator.VolumesError{Node: name, Volumes: held}
	}
	const step = orchestrator.Draining
	if tell != nil {
		tell(orchestrator.Progress{Step: step})
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	for _, t := range items {
		if tell != nil {
			tell(orchestrator.Progress{Step: step, Item: t.name, State: t.waiting})
		}
	}
	if err := context.Cause(ctx); err != nil {
		for _, t := range items {
			if tell != nil {
				tell(orchestrator.Progress{Step: step, Item: t.name, State: t.waiting, Outcome: orchestrator.Failed})
			}
		}
		return err
	}
	for _, t := range items {
		if tell != nil {
			tell(orchestrator.Progress{Step: step, Item: t.name, State: "moved", Outcome: orchestrator.Done})
		}
	}
	f.mu.Lock()
	if f.cordoned == nil {
		f.cordoned = map[string]bool{}
	}
	f.cordoned[name] = true
	f.mu.Unlock()
	return nil
}

func (f *Fake) UncordonNode(ctx context.Context, name string) error {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "UncordonNode"); err != nil {
		return err
	}
	delete(f.cordoned, name)
	return nil
}

func (f *Fake) DeleteNode(ctx context.Context, name string, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "DeleteNode")
	if err == nil {
		f.certCalls = append(f.certCalls, fmt.Sprintf("add=() leave=%s", name))
		f.netpolCalls = append(f.netpolCalls, fmt.Sprintf("add=() leave=%s", name))
		delete(f.nodes, name)
		delete(f.cordoned, name)
		delete(f.notReady, name)
		delete(f.adding, name)
	}
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if tell != nil {
		tell(orchestrator.Progress{Step: orchestrator.Deleting})
	}
	return nil
}

func (f *Fake) WaitNodeReady(ctx context.Context, n model.Node, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "WaitNodeReady")
	_, has := f.nodes[n.Name]
	notReady := f.notReady[n.Name]
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if tell != nil {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForNode})
	}
	if !has {
		return fmt.Errorf("node %s not in cluster", n.Name)
	}
	if notReady {
		if tell != nil {
			tell(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: "not in the cluster yet"})
		}
		return fmt.Errorf("node %s is not Ready", n.Name)
	}
	if tell != nil {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: "not in the cluster yet"})
		tell(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: "in the cluster, not Ready"})
		tell(orchestrator.Progress{Step: orchestrator.WaitingForNode, State: "Ready"})
	}
	return nil
}

func (f *Fake) JoinNode(ctx context.Context, _ orchestrator.Host, n model.Node, bundle model.JoinBundle, tell func(orchestrator.Progress)) error {
	err := f.begin(ctx, "JoinNode")
	if err == nil && bundle.Token == "" {
		err = errors.New("join token is required")
	}
	if err == nil && bundle.RegistryTLS != nil {
		err = bundle.RegistryTLS.Validate()
	}
	f.mu.Unlock()
	if err != nil {
		return err
	}
	steps := []orchestrator.Progress{
		{Step: orchestrator.Installing},
		{Step: orchestrator.Installing, State: "downloading"},
		{Step: orchestrator.Starting},
	}
	for _, p := range steps {
		if tell != nil {
			tell(p)
		}
		if ctx.Err() != nil {
			if tell != nil {
				tell(orchestrator.Progress{Step: orchestrator.Uninstalling})
			}
			return context.Cause(ctx)
		}
	}
	f.mu.Lock()
	if f.nodes == nil {
		f.nodes = map[string]model.Node{}
	}
	n.RegistryTLS = nil
	f.nodes[n.Name] = n
	f.mu.Unlock()
	return nil
}

func (f *Fake) RenderWorkerJoinPayload(n model.Node, bundle model.JoinBundle) (model.WorkerJoinPayload, error) {
	f.mu.Lock()
	err := f.failures["RenderWorkerJoinPayload"]
	f.mu.Unlock()
	if err != nil {
		return model.WorkerJoinPayload{}, err
	}
	if n.Name == "" || !n.PrivateAddress.Is4() {
		return model.WorkerJoinPayload{}, errors.New("invalid node")
	}
	if bundle.Token == "" {
		return model.WorkerJoinPayload{}, errors.New("join token is required")
	}
	return model.WorkerJoinPayload{
		Files: []model.NodeFile{
			{Path: "/etc/agent/config.yaml", Content: "token: " + bundle.Token + "\n", Mode: 0o600},
		},
		InstallScript:   "echo install",
		StartScript:     "echo start",
		UninstallScript: "echo uninstall",
	}, nil
}

func (f *Fake) RenderWorkerJoinScript(cfg model.WorkerJoinScriptConfig) (string, error) {
	f.mu.Lock()
	err := f.failures["RenderWorkerJoinScript"]
	f.mu.Unlock()
	if err != nil {
		return "", err
	}
	if cfg.ServerURL == "" || cfg.JoinID == "" || cfg.JoinSecret == "" {
		return "", errors.New("incomplete join script config")
	}
	var extra string
	if cfg.ServerCACert != "" {
		extra = " --cacert /tmp/ca.crt"
	}
	return fmt.Sprintf("#!/bin/sh\ncurl -fsSL%s %s/api/v1/nodes/join/%s/prepare\n", extra, strings.TrimRight(cfg.ServerURL, "/"), cfg.JoinID), nil
}

func (f *Fake) NodeUninstallCommand() string {
	return "sudo /usr/local/bin/agent-uninstall.sh"
}

func (f *Fake) ServerTLSCA(ctx context.Context) (string, error) {
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ServerTLSCA"); err != nil {
		return "", err
	}
	return f.serverTLSCA, nil
}

func (f *Fake) RunBuildJob(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
	err := f.begin(ctx, "RunBuildJob")
	hook := f.OnBuildJob
	f.mu.Unlock()
	if err != nil {
		return model.BuildJobResult{}, err
	}
	if hook != nil {
		return hook(ctx, spec, onLog)
	}
	return model.BuildJobResult{ExitCode: 0}, nil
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
