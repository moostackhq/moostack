package k3s

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/validation/path"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/dynamic"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

var (
	certificates = schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}
	challenges   = schema.GroupVersionResource{Group: "acme.cert-manager.io", Version: "v1", Resource: "challenges"}
)

const (
	fieldManager       = "mooctl"
	rolloutTimeout     = 5 * time.Minute
	certificateTimeout = 2 * time.Minute
	stoppingRead       = 5 * time.Second
	changeTimeout      = time.Minute
)

func (b *Backend) CheckOnCluster(ctx context.Context, app model.App) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	space, own, err := parsed(app)
	if err != nil {
		return err
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if err := a.checkHosts(ctx, app); err != nil {
		return causeIfEnded(ctx, err)
	}
	_, err = a.plan(ctx, app, space, own, b.storageDrivers())
	return causeIfEnded(ctx, err)
}

func parsed(app model.App, nodeIPs ...netip.Addr) (space *unstructured.Unstructured, own []*unstructured.Unstructured, err error) {
	objs, err := objectsOf(app, nodeIPs...)
	if err != nil {
		return nil, nil, err
	}
	spaces, err := parse(objs.namespace)
	if err != nil {
		return nil, nil, err
	}
	if own, err = parse(objs.own); err != nil {
		return nil, nil, err
	}
	return spaces[0], own, nil
}

type offlineResizeTarget struct {
	name      string
	boundPV   string
	wantBytes int64
}

type plan struct {
	planned, before   []string
	beforeRecord      recordSnapshot
	fresh             bool
	resolvedSizes     map[string]string
	offlineResizeVols []offlineResizeTarget
}

func (a *api) plan(ctx context.Context, app model.App, space *unstructured.Unstructured, own []*unstructured.Unstructured, drivers []storageDriver) (plan, error) {
	a.mapper.ResetWithContext(ctx)
	var p plan
	for _, o := range own {
		p.planned = append(p.planned, recorded(o))
	}
	live, err := a.live(ctx, space)
	if err != nil {
		return plan{}, err
	}
	if live != nil {
		if err := anothers(app, live); err != nil {
			return plan{}, err
		}
	}
	resolvedSizes, offlineResize, err := a.checkClusterVolumes(ctx, app, live != nil, drivers)
	if err != nil {
		return plan{}, err
	}
	p.resolvedSizes = resolvedSizes
	p.offlineResizeVols = offlineResize
	if live == nil {
		p.fresh = true
		return p, nil
	}
	record := "ConfigMap/" + appStateName
	if p.before, p.beforeRecord, err = a.recordState(ctx, app.Ref()); err != nil {
		return plan{}, err
	}
	all := append([]string{record}, union(p.planned, p.before)...)
	there, err := a.existingObjects(ctx, app.Ref(), all)
	if err != nil {
		return plan{}, err
	}
	for _, entry := range all[:1+len(p.planned)] {
		if o := there[entry]; o.lost != nil {
			kind, name, _ := strings.Cut(entry, "/")
			kind, _, _ = strings.Cut(kind, ".")
			return plan{}, fmt.Errorf("%s/%s: %w", strings.ToLower(kind), name, o.lost)
		}
	}
	for _, entry := range all {
		switch {
		case !there[entry].leaving:
		case strings.HasPrefix(entry, claimKind+"/") && !has(p.planned, entry):
		default:
			kind, name, _ := strings.Cut(entry, "/")
			kind, _, _ = strings.Cut(kind, ".")
			return plan{}, fmt.Errorf("%s/%s is being deleted; deploy %s once it is gone", strings.ToLower(kind), name, app.Name)
		}
	}
	for _, o := range own {
		if !isImmutableSecret(o) {
			continue
		}
		if _, ok := there[recorded(o)]; !ok {
			continue
		}
		live, err := a.live(ctx, o)
		if err != nil {
			return plan{}, err
		}
		if live != nil {
			if err := verifyImmutableSecret(app.Ref(), o, live); err != nil {
				return plan{}, err
			}
		}
	}
	return p, nil
}

type k3sLiveBackend struct {
	spec          model.StorageProviderSpec
	providerReady bool
	backend       model.StorageBackendState
}

func (a *api) checkClusterVolumes(ctx context.Context, app model.App, namespaceExists bool, drivers []storageDriver) (map[string]string, []offlineResizeTarget, error) {
	vols, err := resolveAppVolumes(app)
	if err != nil || len(vols) == 0 {
		return nil, nil, err
	}
	if len(drivers) == 0 {
		drivers = registeredStorageDrivers
	}

	drvSpecs := make(map[string]model.StorageProviderSpec, len(drivers))
	liveBackends := map[string]k3sLiveBackend{}
	for _, d := range drivers {
		sp := d.Spec()
		drvSpecs[sp.Name] = sp
		if sp.BuiltIn {
			liveBackends[sp.Name] = k3sLiveBackend{
				spec:          sp,
				providerReady: true,
				backend:       model.StorageBackendState{Name: sp.Name, Ready: true},
			}
		}
	}

	needsLiveStorage := false
	for _, v := range vols {
		if v.storage != localStorageBackend {
			needsLiveStorage = true
			break
		}
	}
	if needsLiveStorage {
		allStorage, err := a.readAllStorage(ctx, drivers)
		if err != nil {
			return nil, nil, err
		}
		for _, pst := range allStorage {
			sp, ok := drvSpecs[pst.Name]
			if !ok {
				continue
			}
			for _, bst := range pst.Backends {
				liveBackends[bst.Name] = k3sLiveBackend{
					spec:          sp,
					providerReady: pst.Ready,
					backend:       bst,
				}
			}
		}
	}

	byName := make(map[string]resolvedVolume, len(vols))
	volCaps := make(map[string]model.VolumeCapabilities, len(vols))
	var resolvedSizes map[string]string

	for i := range vols {
		v := &vols[i]
		lb, ok := liveBackends[v.storage]
		if !ok {
			if sp, isProv := drvSpecs[v.storage]; isProv && !sp.BuiltIn {
				return nil, nil, &model.ValidationError{
					Field:   model.FieldVolumeStorage,
					Target:  v.name,
					Message: fmt.Sprintf("storage backend %q is not enabled on this cluster; enable it with mooctl cluster storage set %s", v.storage, v.storage),
				}
			}
			return nil, nil, &model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  v.name,
				Message: fmt.Sprintf("storage backend %q is not enabled on this cluster", v.storage),
			}
		}
		if !lb.providerReady || !lb.backend.Ready {
			return nil, nil, &model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  v.name,
				Message: fmt.Sprintf("storage backend %q is not ready on this cluster; run mooctl cluster status to inspect it", v.storage),
			}
		}
		vc := lb.spec.VolumeCapabilitiesFor(lb.backend.Options)
		if !v.explicitSize && vc.Bounds.DefaultSize != "" && vc.Bounds.DefaultSize != v.sizeRaw {
			n, perr := model.ParseVolumeSize(vc.Bounds.DefaultSize)
			if perr != nil {
				return nil, nil, &model.ValidationError{Field: model.FieldVolumeSize, Target: v.name, Message: perr.Error()}
			}
			v.sizeRaw = vc.Bounds.DefaultSize
			v.sizeBytes = n
			if resolvedSizes == nil {
				resolvedSizes = map[string]string{}
			}
			resolvedSizes[v.name] = v.sizeRaw
		}
		byName[v.name] = *v
		volCaps[v.name] = vc
	}

	var existing map[string]corev1.PersistentVolumeClaim
	if namespaceExists {
		ns := namespace(app)
		list, err := a.client.CoreV1().PersistentVolumeClaims(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, nil, fmt.Errorf("listing %s's volumes: %w", app.Name, err)
		}
		existing = make(map[string]corev1.PersistentVolumeClaim, len(list.Items))
		for _, pvc := range list.Items {
			if pvc.DeletionTimestamp == nil {
				existing[pvc.Name] = pvc
			}
		}
		for _, v := range vols {
			livePVC, ok := existing[v.name]
			if !ok {
				continue
			}
			liveSC, explicit := pvcStorageClass(livePVC)
			effectiveLiveSC := liveSC
			if !explicit && effectiveLiveSC == "" {
				effectiveLiveSC = localStorageClass
			}
			if effectiveLiveSC != v.storageClass {
				var msg string
				if effectiveLiveSC == "" {
					msg = fmt.Sprintf("existing volume uses static provisioning and cannot be changed to %s; migrate the data manually", v.storage)
				} else if a.isManagedStorageClass(ctx, effectiveLiveSC, liveBackends) {
					liveBackend := storageBackendOfClass(effectiveLiveSC)
					msg = fmt.Sprintf("existing volume uses %s storage and cannot be changed to %s; pin volumes.%s.storage: %s in app.yaml or migrate the data manually", liveBackend, v.storage, v.name, liveBackend)
				} else {
					msg = fmt.Sprintf("existing volume uses storage class %q and cannot be changed to %s; migrate the data manually", effectiveLiveSC, v.storage)
				}
				return nil, nil, &model.ValidationError{
					Field:   model.FieldVolumeStorage,
					Target:  v.name,
					Message: msg,
				}
			}
		}
	}

	for _, v := range vols {
		if err := volCaps[v.name].CheckSize(v.name, v.storage, v.sizeRaw, v.sizeBytes); err != nil {
			return nil, nil, err
		}
	}
	for _, c := range app.Containers {
		if c.Strategy != model.StrategyRolling {
			continue
		}
		for _, m := range c.Volumes {
			if volCaps[m.Name].Movable {
				return nil, nil, &model.ValidationError{
					Field:   model.FieldStrategy,
					Target:  c.Name,
					Message: fmt.Sprintf("rolling deploy cannot be used with %s volume %q; remove rolling: true or set rolling: false", byName[m.Name].storage, m.Name),
				}
			}
		}
	}

	var offlineResize []offlineResizeTarget
	for _, v := range vols {
		livePVC, ok := existing[v.name]
		if !ok {
			continue
		}
		if qty, hasQty := livePVC.Spec.Resources.Requests[corev1.ResourceStorage]; hasQty {
			liveBytes := qty.Value()
			liveRaw := qty.String()
			if v.sizeBytes < liveBytes {
				return nil, nil, &model.ValidationError{
					Field:   model.FieldVolumeSize,
					Target:  v.name,
					Message: fmt.Sprintf("cannot shrink existing volume from %s to %s", liveRaw, v.sizeRaw),
				}
			}
			if v.sizeBytes > liveBytes {
				switch volCaps[v.name].Resize {
				case model.ResizeNone:
					return nil, nil, &model.ValidationError{
						Field:   model.FieldVolumeSize,
						Target:  v.name,
						Message: fmt.Sprintf("cannot grow existing %s volume from %s to %s (%s storage does not support volume expansion)", v.storage, liveRaw, v.sizeRaw, v.storage),
					}
				case model.ResizeOffline:
					offlineResize = append(offlineResize, offlineResizeTarget{
						name:      v.name,
						boundPV:   livePVC.Spec.VolumeName,
						wantBytes: v.sizeBytes,
					})
				}
			}
		}
	}
	return resolvedSizes, offlineResize, nil
}

func (a *api) isManagedStorageClass(ctx context.Context, scName string, liveBackends map[string]k3sLiveBackend) bool {
	if scName == localStorageClass {
		return true
	}
	if _, ok := liveBackends[scName]; ok {
		return true
	}
	sc, err := a.client.StorageV1().StorageClasses().Get(ctx, scName, metav1.GetOptions{})
	if err != nil {
		return false
	}
	labels := sc.GetLabels()
	return labels[managedByLabel] == managedByValue && labels[storageLabel] != ""
}

type existing struct {
	leaving bool
	lost    error
}

func (a *api) existingObjects(ctx context.Context, app model.AppRef, entries []string) (map[string]existing, error) {
	ns := namespaceOf(app)
	listed := map[schema.GroupVersionResource]map[string]*metav1.PartialObjectMetadata{}
	there := map[string]existing{}
	mapped := map[string]*meta.RESTMapping{}
	lost := map[schema.GroupVersionResource]error{}
	for _, entry := range entries {
		kind, name, _ := strings.Cut(entry, "/")
		mapping, seen := mapped[kind]
		if !seen {
			var err error
			if mapping, err = a.mapping(ctx, schema.ParseGroupKind(kind)); err != nil && !meta.IsNoMatchError(err) {
				return nil, fmt.Errorf("reading %s: %w", entry, err)
			}
			mapped[kind] = mapping
		}
		if mapping == nil || mapping.Scope.Name() != meta.RESTScopeNameNamespace {
			continue
		}
		kept := a.listed.Resource(mapping.Resource).Namespace(ns)
		objects, read := listed[mapping.Resource]
		if !read {
			list, err := kept.List(ctx, metav1.ListOptions{})
			switch {
			case apierrors.IsForbidden(err), apierrors.IsMethodNotSupported(err):
			case apierrors.IsNotFound(err):
				lost[mapping.Resource] = err
			case err != nil:
				return nil, fmt.Errorf("reading %s: %w", entry, err)
			default:
				objects = map[string]*metav1.PartialObjectMetadata{}
				for i := range list.Items {
					objects[list.Items[i].Name] = &list.Items[i]
				}
			}
			listed[mapping.Resource] = objects
		}
		if gone := lost[mapping.Resource]; gone != nil {
			there[entry] = existing{lost: gone}
			continue
		}
		o, is := objects[name]
		if objects == nil {
			var err error
			o, err = kept.Get(ctx, name, metav1.GetOptions{})
			if is = err == nil; err != nil && !apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("reading %s: %w", entry, err)
			}
		}
		if !is {
			continue
		}
		there[entry] = existing{leaving: o.DeletionTimestamp != nil}
	}
	return there, nil
}

func anothers(app model.App, live *unstructured.Unstructured) error {
	ns := namespace(app)
	l := live.GetLabels()
	there := model.AppRef{Project: l[projectLabel], Environment: l[environmentLabel], Name: l[appLabel]}
	switch {
	case there == app.Ref():
		if live.GetDeletionTimestamp() != nil {
			return fmt.Errorf("the namespace %s is being removed; deploy %s once it is gone", ns, app.Name)
		}
	case there.Project != "" && there.Environment != "" && there.Name != "" && namespaceOf(there) == ns:
		return orchestrator.AppTaken(there, app.Ref())
	default:
		return fmt.Errorf("the cluster has a namespace %s that isn't %s's; name the project, the environment or the app otherwise", ns, app.Ref())
	}
	return nil
}

func (a *api) checkHosts(ctx context.Context, app model.App) error {
	asks := slices.ContainsFunc(app.Routes, func(r model.Route) bool { return r.DefaultHost })
	custom := slices.ContainsFunc(app.Routes, func(r model.Route) bool { return !r.DefaultHost && r.Host != "" })
	if !asks && !custom {
		return nil
	}
	apps, err := a.appNamespaces(ctx)
	if err != nil {
		return err
	}
	var asking []asker
	if asks || (custom && app.Domain != "") {
		self := app.Ref()
		asking, err = a.asking(ctx, apps, &self)
		if err != nil {
			return err
		}
	}
	var byHost map[string][]*networkingv1.Ingress
	if custom || (asks && app.Domain != "") {
		list, err := a.client.NetworkingV1().Ingresses(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		if err != nil {
			return fmt.Errorf("listing the hosts that are served: %w", err)
		}
		byHost = make(map[string][]*networkingv1.Ingress, len(list.Items))
		for n := range list.Items {
			ing := &list.Items[n]
			for _, r := range ing.Spec.Rules {
				if r.Host != "" {
					byHost[r.Host] = append(byHost[r.Host], ing)
				}
			}
		}
	}
	servedByOther := func(host string) string {
		for _, i := range byHost[host] {
			if i.Namespace == namespace(app) {
				continue
			}
			return servedAs(apps, *i)
		}
		return ""
	}
	for _, r := range app.Routes {
		if !r.DefaultHost && r.Host != "" && app.Domain != "" && r.Host == "console."+app.Domain {
			return orchestrator.HostServed(r.Name, r.Host, "the cluster's console")
		}
		label, defHost := model.DefaultHostLabel(app.Name, r.Name), app.RouteHost(r)
		for _, other := range asking {
			theirs := model.DefaultHostLabel(other.app.Name, other.route)
			if r.DefaultHost && theirs == label {
				return orchestrator.LabelTaken(r.Name, label, other.app.String(), other.route)
			}
			if !r.DefaultHost && app.Domain != "" && r.Host == theirs+"."+app.Domain {
				return orchestrator.HostTaken(r.Name, r.Host, other.app.String(), other.route)
			}
		}
		if !r.DefaultHost && r.Host != "" {
			if owner := servedByOther(r.Host); owner != "" {
				return orchestrator.HostServed(r.Name, r.Host, owner)
			}
		}
		if r.DefaultHost && defHost != "" {
			if owner := servedByOther(defHost); owner != "" {
				return orchestrator.DefaultHostTaken(r.Name, defHost, owner)
			}
		}
	}
	return nil
}

func servedAs(apps map[string]appSpace, i networkingv1.Ingress) string {
	if space, ok := apps[i.Namespace]; ok && appOf(&i) == space.ref.Name {
		return space.ref.String()
	}
	return i.Namespace
}

type asker struct {
	app   model.AppRef
	route string
	paths []routeBackend
}

func defaultHostsJSON(app model.App) string {
	ports := make(map[string]int, len(app.Containers))
	for _, c := range app.Containers {
		ports[c.Name] = c.Port
	}
	var records []defaultHostRecord
	for _, r := range app.Routes {
		if !r.DefaultHost {
			continue
		}
		records = append(records, defaultHostRecord{
			Route: r.Name,
			Paths: routeBackends(r, ports),
		})
	}
	if len(records) == 0 {
		return ""
	}
	slices.SortFunc(records, func(x, y defaultHostRecord) int { return cmp.Compare(x.Route, y.Route) })
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(records); err != nil {
		panic(err)
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

func parseDefaultHosts(app model.AppRef, raw string) ([]asker, error) {
	if raw == "" {
		return nil, fmt.Errorf("reading the default hosts of %s: missing default-hosts data", app)
	}
	var records []defaultHostRecord
	if err := json.Unmarshal([]byte(raw), &records); err != nil {
		return nil, fmt.Errorf("reading the default hosts of %s: %w", app, err)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("reading the default hosts of %s: empty default-hosts list", app)
	}
	seenRoutes := make(map[string]struct{}, len(records))
	out := make([]asker, 0, len(records))
	for _, rec := range records {
		if err := model.CheckName(rec.Route); err != nil {
			return nil, fmt.Errorf("reading the default hosts of %s: invalid route %q: %w", app, rec.Route, err)
		}
		if len(rec.Route) > maxRoute {
			return nil, fmt.Errorf("reading the default hosts of %s: route %q is longer than %d characters", app, rec.Route, maxRoute)
		}
		if _, dup := seenRoutes[rec.Route]; dup {
			return nil, fmt.Errorf("reading the default hosts of %s: duplicate route %q", app, rec.Route)
		}
		seenRoutes[rec.Route] = struct{}{}
		if len(rec.Paths) == 0 {
			return nil, fmt.Errorf("reading the default hosts of %s: route %q has no paths", app, rec.Route)
		}
		seenPaths := make(map[string]struct{}, len(rec.Paths))
		paths := make([]routeBackend, 0, len(rec.Paths))
		for _, p := range rec.Paths {
			if err := model.CheckRoutePath(p.Path); err != nil {
				return nil, fmt.Errorf("reading the default hosts of %s: route %q: %w", app, rec.Route, err)
			}
			if _, dup := seenPaths[p.Path]; dup {
				return nil, fmt.Errorf("reading the default hosts of %s: route %q: duplicate path %q", app, rec.Route, p.Path)
			}
			seenPaths[p.Path] = struct{}{}
			if err := model.CheckName(p.Container); err != nil {
				return nil, fmt.Errorf("reading the default hosts of %s: route %q path %q: invalid container %q: %w", app, rec.Route, p.Path, p.Container, err)
			}
			if p.Port < 1 || p.Port > 65535 {
				return nil, fmt.Errorf("reading the default hosts of %s: route %q path %q: invalid port %d", app, rec.Route, p.Path, p.Port)
			}
			paths = append(paths, p)
		}
		slices.SortFunc(paths, func(x, y routeBackend) int { return cmp.Compare(x.Path, y.Path) })
		out = append(out, asker{app: app, route: rec.Route, paths: paths})
	}
	return out, nil
}

func (a *api) asking(ctx context.Context, apps map[string]appSpace, skip *model.AppRef) ([]asker, error) {
	records, err := a.client.CoreV1().ConfigMaps(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: defaultHostsLabel + "=true"})
	if err != nil {
		return nil, fmt.Errorf("listing the routes that ask for a default host: %w", err)
	}
	var asking []asker
	for _, cm := range records.Items {
		space, ok := apps[cm.Namespace]
		if !ok || space.terminating || (skip != nil && space.ref == *skip) || cm.Name != appStateName || cm.Labels[appLabel] != space.ref.Name || cm.DeletionTimestamp != nil {
			continue
		}
		parsed, err := parseDefaultHosts(space.ref, cm.Data["default-hosts"])
		if err != nil {
			return nil, err
		}
		asking = append(asking, parsed...)
	}
	slices.SortFunc(asking, func(x, y asker) int {
		return cmp.Or(x.app.Compare(y.app), cmp.Compare(x.route, y.route))
	})
	return asking, nil
}

func (b *Backend) ServeDefaultHostsUnder(ctx context.Context, domain string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if domain != "" {
		if err := model.CheckHost(domain); err != nil {
			return err
		}
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	return causeIfEnded(ctx, a.serveDefaultHostsUnder(ctx, domain))
}

func (a *api) serveDefaultHostsUnder(ctx context.Context, domain string) error {
	apps, err := a.appNamespaces(ctx)
	if err != nil {
		return err
	}
	asking, err := a.asking(ctx, apps, nil)
	if err != nil {
		return err
	}
	var ingresses *networkingv1.IngressList
	if len(asking) > 0 || domain != "" {
		if ingresses, err = a.client.NetworkingV1().Ingresses(metav1.NamespaceAll).List(ctx, metav1.ListOptions{}); err != nil {
			return fmt.Errorf("listing the hosts that are served: %w", err)
		}
	}
	type ingressKey struct{ namespace, name string }
	var byKey map[ingressKey]*networkingv1.Ingress
	var byHost map[string][]*networkingv1.Ingress
	if ingresses != nil {
		byKey = make(map[ingressKey]*networkingv1.Ingress, len(ingresses.Items))
		byHost = make(map[string][]*networkingv1.Ingress, len(ingresses.Items))
		for n := range ingresses.Items {
			i := &ingresses.Items[n]
			byKey[ingressKey{i.Namespace, i.Name}] = i
			for _, r := range i.Spec.Rules {
				if r.Host != "" {
					byHost[r.Host] = append(byHost[r.Host], i)
				}
			}
		}
	}
	if domain != "" {
		console := "console." + domain
		for _, i := range byHost[console] {
			if i.Labels[solverLabel] == "true" {
				continue
			}
			return orchestrator.ConsoleHostServed(console, servedAs(apps, *i))
		}
	}
	taken := func(o asker) (other string, is bool) {
		if i := byKey[ingressKey{namespaceOf(o.app), o.route}]; i != nil && !ownedDefaultHostIngress(o.app, i) {
			return appOf(i), true
		}
		return "", false
	}
	if domain == "" {
		asking = slices.DeleteFunc(asking, func(o asker) bool { _, is := taken(o); return is })
	}
	hosts := make([]string, len(asking))
	if domain != "" && len(asking) > 0 {
		planned := make(map[string]asker, len(asking))
		for n, o := range asking {
			if other, is := taken(o); is {
				return defaultHostTaken(o.app, o.route, other)
			}
			host, err := orchestrator.DefaultHostUnder(o.app.Name, o.route, domain)
			if err != nil {
				return err
			}
			if prev, dup := planned[host]; dup {
				return orchestrator.DefaultHostServed(o.app.Name, o.route, host, prev.app.String())
			}
			ns, name := namespaceOf(o.app), o.route
			for _, i := range byHost[host] {
				if i.Namespace == ns && ((i.Name == name && ownedDefaultHostIngress(o.app, i)) || i.Labels[solverLabel] == "true") {
					continue
				}
				return orchestrator.DefaultHostServed(o.app.Name, o.route, host, servedAs(apps, *i))
			}
			planned[host] = o
			hosts[n] = host
		}
	}
	for start, end := 0, 0; start < len(asking); start = end {
		app := asking[start].app
		for end < len(asking) && asking[end].app == app {
			end++
		}
		ns := namespaceOf(app)
		known := make([]*networkingv1.Ingress, end-start)
		for n, o := range asking[start:end] {
			known[n] = byKey[ingressKey{ns, o.route}]
		}
		err := a.serveDefaultHosts(ctx, app, asking[start:end], hosts[start:end], known)
		if apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) || isGone(err, "namespaces") {
			continue
		}
		if err != nil {
			return fmt.Errorf("the default hosts of %s: %w", app, err)
		}
	}
	return nil
}

type defaultHostTakenError struct {
	msg string
}

func (e defaultHostTakenError) Error() string {
	return e.msg
}

func defaultHostTaken(app model.AppRef, route, other string) error {
	whose := "isn't " + app.Name + "'s"
	if other == app.Name {
		whose = "isn't " + app.Name + "'s default-host ingress"
	} else if other != "" {
		whose = "is " + other + "'s"
	}
	return defaultHostTakenError{msg: fmt.Sprintf("ingress/%s %s; name it otherwise, or give %s's %s no default host", route, whose, app.Name, route)}
}

func isGone(err error, kind string) bool {
	var status apierrors.APIStatus
	return apierrors.IsNotFound(err) && errors.As(err, &status) && status.Status().Details != nil && status.Status().Details.Kind == kind
}

func (a *api) serveDefaultHosts(ctx context.Context, app model.AppRef, asking []asker, hosts []string, known []*networkingv1.Ingress) error {
	ns := namespaceOf(app)
	ingresses := make([]*unstructured.Unstructured, len(asking))
	for n, o := range asking {
		ingresses[n] = &unstructured.Unstructured{Object: defaultHostIngress(app, o.route, o.paths, hosts[n])}
	}
	entries := make([]string, len(ingresses))
	for n, i := range ingresses {
		entries[n] = recorded(i)
	}
	m, err := a.client.CoreV1().ConfigMaps(ns).Get(ctx, appStateName, metav1.GetOptions{})
	if isGone(err, "configmaps") || err == nil && m.Labels[appLabel] != app.Name {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading what %s's last deploy applied: %w", app.Name, err)
	}
	record, err := a.entries(ctx, app, m)
	if err != nil {
		return err
	}
	if hosts[0] != "" {
		inRecord := make(map[string]struct{}, len(record))
		for _, e := range record {
			inRecord[e] = struct{}{}
		}
		all := slices.Clone(record)
		added := make([]bool, len(entries))
		for n, entry := range entries {
			if _, ok := inRecord[entry]; !ok {
				inRecord[entry] = struct{}{}
				all = append(all, entry)
				added[n] = true
			}
		}
		if len(all) > len(record) {
			if m, err = a.updateRecord(ctx, m, all); m == nil {
				return err
			}
		}
		taken := make([]bool, len(entries))
		if err := each(ctx, len(ingresses), 16, func(ctx context.Context, n int) error {
			hint := knownObject{known: true}
			if live := known[n]; live != nil && ownedDefaultHostIngress(app, live) && live.DeletionTimestamp == nil {
				hint.uid, hint.rv = live.UID, live.ResourceVersion
			}
			putErr := a.putKnown(ctx, ingresses[n], hint, func(live *unstructured.Unstructured) error {
				if ownedDefaultHostIngress(app, live) {
					return nil
				}
				return defaultHostTaken(app, asking[n].route, appOf(live))
			})
			var takenErr defaultHostTakenError
			if errors.As(putErr, &takenErr) {
				taken[n] = true
			}
			return putErr
		}); err != nil {
			rollback := make(map[string]struct{})
			for n, entry := range entries {
				if added[n] && taken[n] {
					rollback[entry] = struct{}{}
				}
			}
			if len(rollback) > 0 {
				cleaned := slices.DeleteFunc(slices.Clone(all), func(e string) bool { _, ok := rollback[e]; return ok })
				_, _ = a.updateRecord(ctx, m, cleaned)
			}
			return err
		}
		_, err := a.client.CoreV1().ConfigMaps(ns).Get(ctx, appStateName, metav1.GetOptions{})
		if !isGone(err, "configmaps") {
			return err
		}
		known = nil
	}
	inRecord := make(map[string]struct{}, len(record))
	for _, e := range record {
		inRecord[e] = struct{}{}
	}
	dropped := make([]bool, len(entries))
	if err := each(ctx, len(entries), 16, func(ctx context.Context, n int) error {
		var live metav1.Object
		if known != nil && known[n] != nil {
			live = known[n]
		} else {
			if known != nil {
				if _, ok := inRecord[entries[n]]; !ok {
					return nil
				}
			}
			u, err := a.live(ctx, ingresses[n])
			if err != nil {
				return fmt.Errorf("deleting %s: %w", kindAndName(ingresses[n]), err)
			}
			if u == nil {
				dropped[n] = true
				return nil
			}
			live = u
		}
		var lastConflict error
		for range 3 {
			if !ownedDefaultHostIngress(app, live) {
				return nil
			}
			conflictErr, err := a.deleteRecordedVersion(ctx, ns, entries[n], live.GetUID(), live.GetResourceVersion())
			if err != nil {
				return fmt.Errorf("deleting %s: %w", kindAndName(ingresses[n]), err)
			}
			if conflictErr == nil {
				dropped[n] = true
				return nil
			}
			lastConflict = conflictErr
			u, err := a.live(ctx, ingresses[n])
			if err != nil {
				return fmt.Errorf("deleting %s: %w", kindAndName(ingresses[n]), err)
			}
			if u == nil {
				dropped[n] = true
				return nil
			}
			live = u
		}
		if ownedDefaultHostIngress(app, live) && lastConflict != nil {
			return fmt.Errorf("deleting %s: %w", kindAndName(ingresses[n]), lastConflict)
		}
		return nil
	}); err != nil {
		return err
	}
	toDrop := make(map[string]struct{}, len(entries))
	for n, e := range entries {
		if dropped[n] {
			toDrop[e] = struct{}{}
		}
	}
	kept := slices.DeleteFunc(slices.Clone(record), func(e string) bool { _, ok := toDrop[e]; return ok })
	if len(kept) == len(record) {
		return nil
	}
	_, err = a.updateRecord(ctx, m, kept)
	return err
}

func each(ctx context.Context, n, limit int, f func(context.Context, int) error) error {
	if n <= 1 {
		for i := range n {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if err := f(ctx, i); err != nil {
				return err
			}
		}
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	var first error
	slots := make(chan struct{}, min(n, limit))
	var wg sync.WaitGroup
	for i := range n {
		if ctx.Err() != nil {
			break
		}
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := f(ctx, i); err != nil {
				mu.Lock()
				if first == nil {
					first = err
					cancel()
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if first == nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return first
}

func (a *api) updateRecord(ctx context.Context, m *corev1.ConfigMap, entries []string) (*corev1.ConfigMap, error) {
	m = m.DeepCopy()
	if m.Data == nil {
		m.Data = map[string]string{}
	}
	m.Data["objects"] = strings.Join(entries, "\n")
	written, err := a.client.CoreV1().ConfigMaps(m.Namespace).Update(ctx, m, metav1.UpdateOptions{FieldManager: fieldManager})
	if isGone(err, "configmaps") {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("recording %s's objects: %w", m.Labels[appLabel], err)
	}
	return written, nil
}

func (b *Backend) Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return b.deploy(ctx, app, tell)
}

func causeIfEnded(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return context.Cause(ctx)
	}
	return err
}

func (b *Backend) deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	if err := checkNames(app); err != nil {
		return err
	}
	if _, err := resolveAppVolumes(app); err != nil {
		return err
	}
	a, err := b.connect(ctx)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	if err := a.checkHosts(ctx, app); err != nil {
		return causeIfEnded(ctx, err)
	}
	cp, _ := b.controlPlane()
	needStrict := false
	if cp != nil {
		if needStrict, err = a.traefikNeedsStrictPrefix(ctx); err != nil {
			return causeIfEnded(ctx, err)
		}
		if needStrict {
			if err := ensureTraefikConfig(ctx, cp); err != nil {
				return causeIfEnded(ctx, err)
			}
		}
	}
	_, missing, err := a.services(ctx)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	if len(missing) > 0 || needStrict {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForCluster})
		services := items{tell: tell, step: orchestrator.WaitingForCluster}
		if len(missing) > 0 {
			if err := a.waitServices(ctx, &services); err != nil {
				services.fail()
				return causeIfEnded(ctx, err)
			}
		}
		if needStrict {
			if err := a.waitTraefikStrictPrefix(ctx, &services); err != nil {
				services.fail()
				return causeIfEnded(ctx, err)
			}
		}
	}
	tell(orchestrator.Progress{Step: orchestrator.Applying})
	if len(missing) > 0 || needStrict {
		if err := a.checkHosts(ctx, app); err != nil {
			return causeIfEnded(ctx, err)
		}
	}
	nodeIPs, err := a.nodeAddresses(ctx, model.Node{}, "")
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	space, own, err := parsed(app, nodeIPs...)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	drivers := b.storageDrivers()
	p, err := a.plan(ctx, app, space, own, drivers)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	return a.deployPlanned(ctx, app, space, own, p, drivers, tell)
}

func applyResolvedVolumeSizes(own []*unstructured.Unstructured, resolved map[string]string) {
	if len(resolved) == 0 {
		return
	}
	for _, o := range own {
		if o.GetKind() != claimKind {
			continue
		}
		if sz, ok := resolved[o.GetName()]; ok {
			_ = unstructured.SetNestedField(o.Object, sz, "spec", "resources", "requests", "storage")
		}
	}
}

type scaledDownDeployment struct {
	name         string
	uid          types.UID
	prevReplicas *int32
	wasReady     bool
}

type suspendedCronJob struct {
	name        string
	uid         types.UID
	prevSuspend *bool
}

func (a *api) deployPlanned(ctx context.Context, app model.App, space *unstructured.Unstructured, own []*unstructured.Unstructured, p plan, drivers []storageDriver, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	if p.fresh {
		r, err := a.resource(ctx, space)
		if err != nil {
			return causeIfEnded(ctx, err)
		}
		_, err = r.Create(ctx, space, metav1.CreateOptions{FieldManager: fieldManager})
		if apierrors.IsAlreadyExists(err) {
			if p, err = a.plan(ctx, app, space, own, drivers); err != nil {
				return causeIfEnded(ctx, err)
			}
		} else if err != nil {
			return causeIfEnded(ctx, fmt.Errorf("%s: %w", kindAndName(space), err))
		}
	}
	applyResolvedVolumeSizes(own, p.resolvedSizes)
	if err := a.put(ctx, space, func(live *unstructured.Unstructured) error { return anothers(app, live) }); err != nil {
		return causeIfEnded(ctx, err)
	}
	phases, err := a.preparePhases(ctx, app, own, p.fresh, p.before)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	if err := a.writeRecordWithDefaultHosts(ctx, app, union(p.before, p.planned), p.beforeRecord); err != nil {
		return causeIfEnded(ctx, err)
	}

	touched := map[string]bool{}
	var created []string
	var scaledDeps []scaledDownDeployment
	var suspendedCrons []suspendedCronJob
	runRollback := func(rawErr, primaryErr error) error {
		if p.fresh || shouldSkipRollback(ctx, rawErr) {
			return primaryErr
		}
		tell(orchestrator.Progress{Step: orchestrator.RollingBack})
		rbErr := a.rollback(ctx, app, p, phases, touched, created, scaledDeps, suspendedCrons, tell)
		if rbErr != nil {
			tell(orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Failed})
			return errors.Join(primaryErr, fmt.Errorf("rolling back %s: %w", app.Name, rbErr))
		}
		tell(orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done})
		return primaryErr
	}

	appliedOfflinePVCs := map[string]bool{}
	if !p.fresh && len(p.offlineResizeVols) > 0 {
		if err := a.coordinateOfflineVolumeResize(ctx, app, phases.phase1, p.offlineResizeVols, touched, appliedOfflinePVCs, &scaledDeps, &suspendedCrons, tell); err != nil {
			primaryErr := causeIfEnded(ctx, fmt.Errorf("resizing %s's volumes offline: %w", app.Name, err))
			return runRollback(err, primaryErr)
		}
	}

	for _, o := range phases.phase1 {
		entry := recorded(o)
		if appliedOfflinePVCs[entry] {
			continue
		}
		touched[entry] = true
		wasCreated := !has(p.before, entry) && !phases.existed[entry]
		if wasCreated {
			created = append(created, entry)
		}
		if err := a.putOwn(ctx, app.Ref(), o); err != nil {
			if errors.Is(err, errObjectTerminating) {
				delete(touched, entry)
				if wasCreated {
					created = created[:len(created)-1]
				}
			}
			primaryErr := causeIfEnded(ctx, fmt.Errorf("applying %s's objects: %w", app.Name, err))
			return runRollback(err, primaryErr)
		}
	}

	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	ready := items{tell: tell, step: orchestrator.WaitingForReady}
	if err := a.waitRollout(ctx, app, &ready); err != nil {
		ready.fail()
		primaryErr := causeIfEnded(ctx, fmt.Errorf("%s isn't ready: %w", app.Name, err))
		return runRollback(err, primaryErr)
	}

	return causeIfEnded(ctx, a.commitPhase2(ctx, app, p, phases, suspendedCrons))
}

func (a *api) scaleDownDeploymentForOfflineResize(ctx context.Context, app model.AppRef, dep *appsv1.Deployment) (*scaledDownDeployment, error) {
	ns := namespaceOf(app)
	origUID := dep.UID
	cur := dep
	for attempt := range 3 {
		if attempt > 0 {
			fresh, err := a.client.AppsV1().Deployments(ns).Get(ctx, dep.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if !ownedBy(app, fresh) || fresh.DeletionTimestamp != nil {
				return nil, nil
			}
			if origUID != "" && fresh.UID != origUID {
				return nil, nil
			}
			cur = fresh
		}
		if cur.Spec.Replicas != nil && *cur.Spec.Replicas == 0 {
			return nil, nil
		}
		var prev *int32
		if cur.Spec.Replicas != nil {
			v := *cur.Spec.Replicas
			prev = &v
		}
		wasReady := deploymentRestoredReady(*cur) == ""
		zero := int32(0)
		scaled := cur.DeepCopy()
		scaled.Spec.Replicas = &zero
		_, err := a.client.AppsV1().Deployments(ns).Update(ctx, scaled, metav1.UpdateOptions{FieldManager: fieldManager})
		if err == nil {
			return &scaledDownDeployment{
				name:         cur.Name,
				uid:          cur.UID,
				prevReplicas: prev,
				wasReady:     wasReady,
			}, nil
		}
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		if !apierrors.IsConflict(err) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("deployment/%s: conflict scaling down for offline volume resize", dep.Name)
}

func (a *api) restoreScaledDeployment(ctx context.Context, app model.AppRef, sd scaledDownDeployment) (bool, error) {
	ns := namespaceOf(app)
	for range 3 {
		dep, err := a.client.AppsV1().Deployments(ns).Get(ctx, sd.name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !ownedBy(app, dep) || dep.DeletionTimestamp != nil {
			return false, nil
		}
		if sd.uid != "" && dep.UID != sd.uid {
			return false, nil
		}
		updated := dep.DeepCopy()
		if sd.prevReplicas != nil {
			v := *sd.prevReplicas
			updated.Spec.Replicas = &v
		} else {
			updated.Spec.Replicas = nil
		}
		_, err = a.client.AppsV1().Deployments(ns).Update(ctx, updated, metav1.UpdateOptions{FieldManager: fieldManager})
		if err == nil {
			return true, nil
		}
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if !apierrors.IsConflict(err) {
			return false, err
		}
	}
	return false, fmt.Errorf("deployment/%s: conflict restoring replicas", sd.name)
}

func (a *api) suspendCronJobForOfflineResize(ctx context.Context, app model.AppRef, cj *batchv1.CronJob) (*suspendedCronJob, error) {
	ns := namespaceOf(app)
	origUID := cj.UID
	cur := cj
	for attempt := range 3 {
		if attempt > 0 {
			fresh, err := a.client.BatchV1().CronJobs(ns).Get(ctx, cj.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if !ownedBy(app, fresh) || fresh.DeletionTimestamp != nil {
				return nil, nil
			}
			if origUID != "" && fresh.UID != origUID {
				return nil, nil
			}
			cur = fresh
		}
		if cur.Spec.Suspend != nil && *cur.Spec.Suspend {
			return nil, nil
		}
		var prev *bool
		if cur.Spec.Suspend != nil {
			v := *cur.Spec.Suspend
			prev = &v
		}
		suspend := true
		paused := cur.DeepCopy()
		paused.Spec.Suspend = &suspend
		_, err := a.client.BatchV1().CronJobs(ns).Update(ctx, paused, metav1.UpdateOptions{FieldManager: fieldManager})
		if err == nil {
			return &suspendedCronJob{
				name:        cur.Name,
				uid:         cur.UID,
				prevSuspend: prev,
			}, nil
		}
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		if !apierrors.IsConflict(err) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("cronjob/%s: conflict suspending for offline volume resize", cj.Name)
}

func (a *api) coordinateOfflineVolumeResize(
	ctx context.Context,
	app model.App,
	phase1 []*unstructured.Unstructured,
	targets []offlineResizeTarget,
	touched map[string]bool,
	appliedPVCs map[string]bool,
	scaledDeps *[]scaledDownDeployment,
	suspendedCrons *[]suspendedCronJob,
	tell func(orchestrator.Progress),
) (err error) {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	t := &items{tell: tell, step: orchestrator.Applying}
	defer func() {
		if err != nil {
			t.fail()
		}
	}()

	targets = slices.Clone(targets)
	initialItems := make([]item, len(targets))
	for i, target := range targets {
		initialItems[i] = item{name: target.name, state: "detaching"}
	}
	t.are(initialItems...)

	ns := namespace(app)
	growingClaims := make(map[string]offlineResizeTarget, len(targets))
	boundPVs := map[string]bool{}
	for _, target := range targets {
		growingClaims[target.name] = target
		if target.boundPV != "" {
			boundPVs[target.boundPV] = true
		}
	}

	deps, err := a.client.AppsV1().Deployments(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("listing deployments for offline resize: %w", err)
	}
	for i := range deps.Items {
		dep := &deps.Items[i]
		if !ownedBy(app.Ref(), dep) || dep.DeletionTimestamp != nil {
			continue
		}
		mountsTarget := false
		for _, v := range dep.Spec.Template.Spec.Volumes {
			if v.PersistentVolumeClaim != nil {
				if _, ok := growingClaims[v.PersistentVolumeClaim.ClaimName]; ok {
					mountsTarget = true
					break
				}
			}
		}
		if !mountsTarget {
			continue
		}
		if dep.Spec.Replicas != nil && *dep.Spec.Replicas == 0 {
			continue
		}
		sd, err := a.scaleDownDeploymentForOfflineResize(ctx, app.Ref(), dep)
		if err != nil {
			return fmt.Errorf("scaling down %s for offline volume resize: %w", dep.Name, err)
		}
		if sd != nil {
			touched["Deployment.apps/"+dep.Name] = true
			*scaledDeps = append(*scaledDeps, *sd)
		}
	}

	cronJobs, err := a.client.BatchV1().CronJobs(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("listing cron jobs for offline resize: %w", err)
	}
	for i := range cronJobs.Items {
		cj := &cronJobs.Items[i]
		if !ownedBy(app.Ref(), cj) || cj.DeletionTimestamp != nil {
			continue
		}
		mountsTarget := false
		for _, v := range cj.Spec.JobTemplate.Spec.Template.Spec.Volumes {
			if v.PersistentVolumeClaim != nil {
				if _, ok := growingClaims[v.PersistentVolumeClaim.ClaimName]; ok {
					mountsTarget = true
					break
				}
			}
		}
		if !mountsTarget {
			continue
		}
		if cj.Spec.Suspend != nil && *cj.Spec.Suspend {
			continue
		}
		sc, err := a.suspendCronJobForOfflineResize(ctx, app.Ref(), cj)
		if err != nil {
			return fmt.Errorf("suspending cron job %s for offline volume resize: %w", cj.Name, err)
		}
		if sc != nil {
			*suspendedCrons = append(*suspendedCrons, *sc)
		}
	}

	type preResizeState struct {
		fsResizePending bool
		lastTransition  metav1.Time
	}
	preState := make(map[string]preResizeState, len(targets))

	err = poll(ctx, rolloutTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		pods, err := a.client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			return false, fmt.Errorf("listing pods during offline volume resize: %w", err)
		}
		podBlocked := map[string]bool{}
		for _, pod := range pods.Items {
			if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
				continue
			}
			for _, v := range pod.Spec.Volumes {
				if v.PersistentVolumeClaim != nil {
					if _, ok := growingClaims[v.PersistentVolumeClaim.ClaimName]; ok {
						podBlocked[v.PersistentVolumeClaim.ClaimName] = true
					}
				}
			}
		}
		if len(podBlocked) == 0 {
			boundPVs = map[string]bool{}
			for i := range targets {
				pvc, err := a.client.CoreV1().PersistentVolumeClaims(ns).Get(ctx, targets[i].name, metav1.GetOptions{})
				if err != nil && !apierrors.IsNotFound(err) {
					return false, fmt.Errorf("reading volume %s before offline resize: %w", targets[i].name, err)
				}
				if err == nil {
					targets[i].boundPV = pvc.Spec.VolumeName
					growingClaims[targets[i].name] = targets[i]
					var st preResizeState
					for _, cond := range pvc.Status.Conditions {
						if cond.Type == corev1.PersistentVolumeClaimFileSystemResizePending && cond.Status == corev1.ConditionTrue {
							st.fsResizePending = true
							st.lastTransition = cond.LastTransitionTime
							break
						}
					}
					preState[targets[i].name] = st
				}
				if targets[i].boundPV != "" {
					boundPVs[targets[i].boundPV] = true
				}
			}
		}
		vaBlocked := map[string]bool{}
		if len(podBlocked) == 0 && len(boundPVs) > 0 {
			vas, err := a.client.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("listing volume attachments during offline volume resize: %w", err)
			}
			if err == nil {
				for _, va := range vas.Items {
					if va.Spec.Source.PersistentVolumeName != nil && boundPVs[*va.Spec.Source.PersistentVolumeName] {
						vaBlocked[*va.Spec.Source.PersistentVolumeName] = true
					}
				}
			}
		}
		if len(podBlocked) == 0 && len(vaBlocked) == 0 {
			return true, nil
		}
		updates := make([]item, len(targets))
		for i, target := range targets {
			state := "detached"
			if podBlocked[target.name] || (target.boundPV != "" && vaBlocked[target.boundPV]) {
				state = "detaching"
			}
			updates[i] = item{name: target.name, state: state}
		}
		t.are(updates...)
		return false, nil
	})
	if err != nil {
		if errors.Is(err, errNotInTime) {
			return errors.New("volumes did not detach in time for offline resize")
		}
		return err
	}

	for _, o := range phase1 {
		if o.GetKind() != claimKind {
			continue
		}
		if _, ok := growingClaims[o.GetName()]; !ok {
			continue
		}
		entry := recorded(o)
		touched[entry] = true
		if err := a.putOwn(ctx, app.Ref(), o); err != nil {
			return err
		}
		appliedPVCs[entry] = true
	}

	var toWait []offlineResizeTarget
	resizeStart := make([]item, len(targets))
	for i, target := range targets {
		if target.boundPV != "" {
			toWait = append(toWait, target)
			resizeStart[i] = item{name: target.name, state: "resizing"}
		} else {
			resizeStart[i] = item{name: target.name, state: "resized", done: true}
		}
	}
	t.are(resizeStart...)
	if len(toWait) == 0 {
		return nil
	}
	resized := map[string]bool{}
	err = poll(ctx, rolloutTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		var updates []item
		for _, target := range toWait {
			if resized[target.name] {
				continue
			}
			pvc, err := a.client.CoreV1().PersistentVolumeClaims(ns).Get(ctx, target.name, metav1.GetOptions{})
			if err != nil {
				return false, fmt.Errorf("reading volume %s during offline resize: %w", target.name, err)
			}
			ready := false
			if capQty, ok := pvc.Status.Capacity[corev1.ResourceStorage]; ok && capQty.Value() >= target.wantBytes {
				ready = true
			}
			if !ready {
				for _, cond := range pvc.Status.Conditions {
					if cond.Type == corev1.PersistentVolumeClaimFileSystemResizePending && cond.Status == corev1.ConditionTrue {
						if allocQty, hasAlloc := pvc.Status.AllocatedResources[corev1.ResourceStorage]; hasAlloc {
							if allocQty.Value() >= target.wantBytes {
								ready = true
							}
						} else if prev := preState[target.name]; !prev.fsResizePending || (!cond.LastTransitionTime.IsZero() && cond.LastTransitionTime.After(prev.lastTransition.Time)) {
							ready = true
						}
						break
					}
				}
			}
			if ready {
				resized[target.name] = true
				updates = append(updates, item{name: target.name, state: "resized", done: true})
			} else {
				updates = append(updates, item{name: target.name, state: "resizing"})
			}
		}
		t.are(updates...)
		return len(resized) == len(toWait), nil
	})
	if err != nil {
		if errors.Is(err, errNotInTime) {
			return errors.New("offline volume expansion did not complete in time")
		}
		return err
	}
	return nil
}

func (a *api) restoreSuspendedCronJob(ctx context.Context, app model.AppRef, sc suspendedCronJob) error {
	ns := namespaceOf(app)
	for range 3 {
		cj, err := a.client.BatchV1().CronJobs(ns).Get(ctx, sc.name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !ownedBy(app, cj) || cj.DeletionTimestamp != nil {
			return nil
		}
		if sc.uid != "" && cj.UID != sc.uid {
			return nil
		}
		updated := cj.DeepCopy()
		if sc.prevSuspend != nil {
			v := *sc.prevSuspend
			updated.Spec.Suspend = &v
		} else {
			updated.Spec.Suspend = nil
		}
		_, err = a.client.BatchV1().CronJobs(ns).Update(ctx, updated, metav1.UpdateOptions{FieldManager: fieldManager})
		if err == nil || apierrors.IsNotFound(err) {
			return nil
		}
		if !apierrors.IsConflict(err) {
			return err
		}
	}
	return fmt.Errorf("cronjob/%s: conflict restoring suspend state", sc.name)
}

func (a *api) commitPhase2(ctx context.Context, app model.App, p plan, phases deployPhases, suspendedCrons []suspendedCronJob) error {
	ns := namespace(app)
	for _, o := range phases.phase2 {
		if err := a.putOwn(ctx, app.Ref(), o); err != nil {
			return fmt.Errorf("applying %s's objects: %w", app.Name, err)
		}
	}
	for _, sc := range suspendedCrons {
		if !has(p.planned, "CronJob.batch/"+sc.name) {
			continue
		}
		if err := a.restoreSuspendedCronJob(ctx, app.Ref(), sc); err != nil {
			return fmt.Errorf("restoring cron job %s: %w", sc.name, err)
		}
	}
	finalEntries := slices.Clone(p.planned)
	var obsoleteOther, obsoleteSecrets []string
	for _, entry := range p.before {
		if has(p.planned, entry) {
			continue
		}
		if strings.HasPrefix(entry, "Secret/") {
			obsoleteSecrets = append(obsoleteSecrets, entry)
		} else {
			obsoleteOther = append(obsoleteOther, entry)
		}
	}
	for _, entry := range slices.Concat(obsoleteOther, obsoleteSecrets) {
		uid, err := a.recordedUID(ctx, app.Ref(), entry)
		if err != nil {
			return fmt.Errorf("reading %s's %s, which it no longer has: %w", app.Name, entry, err)
		}
		if uid == "" {
			continue
		}
		if strings.HasPrefix(entry, claimKind+"/") {
			finalEntries = append(finalEntries, entry)
			continue
		}
		if err := a.deleteRecorded(ctx, ns, entry, uid); err != nil {
			return fmt.Errorf("deleting %s's %s, which it no longer has: %w", app.Name, entry, err)
		}
	}
	return a.writeRecord(ctx, app, finalEntries)
}

func parse(docs string) ([]*unstructured.Unstructured, error) {
	var objs []*unstructured.Unstructured
	dec := yaml.NewYAMLOrJSONDecoder(strings.NewReader(docs), 4096)
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return objs, nil
		}
		if err != nil {
			return nil, err
		}
		if len(doc) == 0 {
			continue
		}
		objs = append(objs, &unstructured.Unstructured{Object: doc})
	}
}

func kindAndName(o *unstructured.Unstructured) string {
	return strings.ToLower(o.GetKind()) + "/" + o.GetName()
}

func recorded(o *unstructured.Unstructured) string {
	return o.GroupVersionKind().GroupKind().String() + "/" + o.GetName()
}

func (a *api) live(ctx context.Context, o *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	r, err := a.resource(ctx, o)
	if err != nil {
		return nil, err
	}
	live, err := r.Get(ctx, o.GetName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", kindAndName(o), err)
	}
	return live, nil
}

func (a *api) resource(ctx context.Context, o *unstructured.Unstructured) (dynamic.ResourceInterface, error) {
	gvk := o.GroupVersionKind()
	mapping, err := a.mapping(ctx, gvk.GroupKind(), gvk.Version)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", kindAndName(o), err)
	}
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		return a.dynamic.Resource(mapping.Resource).Namespace(o.GetNamespace()), nil
	}
	return a.dynamic.Resource(mapping.Resource), nil
}

type knownObject struct {
	known bool
	uid   types.UID
	rv    string
}

func (a *api) put(ctx context.Context, o *unstructured.Unstructured, theirs func(live *unstructured.Unstructured) error) error {
	return a.putKnown(ctx, o, knownObject{}, theirs)
}

func (a *api) putKnown(ctx context.Context, o *unstructured.Unstructured, hint knownObject, theirs func(live *unstructured.Unstructured) error) error {
	r, err := a.resource(ctx, o)
	if err != nil {
		return err
	}
	until := time.Now().Add(changeTimeout)
	var changed error
	var kept types.UID
	for makes := 0; ; {
		var uid types.UID
		var rv string
		var live *unstructured.Unstructured
		fromHint := hint.known
		hint.known = false
		if fromHint {
			uid, rv = hint.uid, hint.rv
		} else {
			var err error
			live, err = a.live(ctx, o)
			if err != nil {
				return err
			}
			if live != nil {
				if err := theirs(live); err != nil {
					return err
				}
				if kept != "" && live.GetUID() != kept {
					return fmt.Errorf("%s: %w", kindAndName(o), changed)
				}
				uid, rv = live.GetUID(), live.GetResourceVersion()
			}
		}
		if uid == "" {
			if makes++; makes > 5 {
				return fmt.Errorf("%s: another keeps making it", kindAndName(o))
			}
			made := o.DeepCopy()
			made.SetUID("")
			made.SetResourceVersion("")
			created, err := r.Create(ctx, made, metav1.CreateOptions{FieldManager: fieldManager + "-create"})
			if err != nil && !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("%s: %w", kindAndName(o), err)
			}
			if created != nil {
				uid, rv = created.GetUID(), created.GetResourceVersion()
			} else if fromHint {
				continue
			}
		}
		if uid != "" {
			var err error
			retryInvalid := false
			if live != nil && needsClearRollingUpdate(o, live) {
				var patched *unstructured.Unstructured
				patched, err = clearRollingUpdate(ctx, r, o.GetName(), uid, rv)
				if err == nil {
					rv = patched.GetResourceVersion()
				} else {
					retryInvalid = apierrors.IsInvalid(err)
				}
			} else if live != nil && needsReplaceClusterIssuerSpec(o, live) {
				var patched *unstructured.Unstructured
				patched, err = replaceClusterIssuerSpec(ctx, r, o.GetName(), uid, rv, o.Object["spec"])
				if err == nil {
					rv = patched.GetResourceVersion()
				} else {
					retryInvalid = apierrors.IsInvalid(err)
				}
			}
			if err == nil {
				o.SetUID(uid)
				o.SetResourceVersion(rv)
				var applied *unstructured.Unstructured
				applied, err = r.Apply(ctx, o.GetName(), o, metav1.ApplyOptions{FieldManager: fieldManager, Force: true})
				if err == nil {
					return a.asApplied(ctx, r, applied)
				}
			}
			if fromHint && (apierrors.IsConflict(err) || apierrors.IsNotFound(err)) {
				continue
			}
			if !apierrors.IsConflict(err) && !retryInvalid {
				return fmt.Errorf("%s: %w", kindAndName(o), err)
			}
			now, read := a.live(ctx, o)
			if read != nil {
				return read
			}
			if now == nil || now.GetUID() != uid || retryInvalid && now.GetResourceVersion() == rv {
				return fmt.Errorf("%s: %w", kindAndName(o), err)
			}
			if changed, kept = err, uid; time.Now().After(until) {
				return fmt.Errorf("%s: %w", kindAndName(o), changed)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", kindAndName(o), cmp.Or(changed, context.Cause(ctx)))
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func needsClearRollingUpdate(o, live *unstructured.Unstructured) bool {
	if o.GetKind() != "Deployment" || o.GetAPIVersion() != "apps/v1" {
		return false
	}
	wantType, _, _ := unstructured.NestedString(o.Object, "spec", "strategy", "type")
	if wantType != string(appsv1.RecreateDeploymentStrategyType) {
		return false
	}
	val, hasRolling, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "strategy", "rollingUpdate")
	return hasRolling && val != nil
}

func clearRollingUpdate(ctx context.Context, r dynamic.ResourceInterface, name string, uid types.UID, rv string) (*unstructured.Unstructured, error) {
	body, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": string(uid)},
		{"op": "test", "path": "/metadata/resourceVersion", "value": rv},
		{"op": "replace", "path": "/spec/strategy", "value": map[string]any{"type": string(appsv1.RecreateDeploymentStrategyType)}},
	})
	if err != nil {
		return nil, err
	}
	return r.Patch(ctx, name, types.JSONPatchType, body, metav1.PatchOptions{FieldManager: fieldManager + "-create"})
}

func needsReplaceClusterIssuerSpec(o, live *unstructured.Unstructured) bool {
	if o.GetKind() != "ClusterIssuer" || o.GetAPIVersion() != "cert-manager.io/v1" {
		return false
	}
	if _, hasSelfSigned, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "selfSigned"); hasSelfSigned {
		return true
	}
	wantEmail, _, _ := unstructured.NestedString(o.Object, "spec", "acme", "email")
	if wantEmail == "" {
		if _, hasEmail, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "acme", "email"); hasEmail {
			return true
		}
	}
	wantCA, _, _ := unstructured.NestedString(o.Object, "spec", "acme", "caBundle")
	if wantCA == "" {
		if _, hasCA, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "acme", "caBundle"); hasCA {
			return true
		}
	}
	return false
}

func replaceClusterIssuerSpec(ctx context.Context, r dynamic.ResourceInterface, name string, uid types.UID, rv string, spec any) (*unstructured.Unstructured, error) {
	body, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": string(uid)},
		{"op": "test", "path": "/metadata/resourceVersion", "value": rv},
		{"op": "replace", "path": "/spec", "value": spec},
	})
	if err != nil {
		return nil, err
	}
	return r.Patch(ctx, name, types.JSONPatchType, body, metav1.PatchOptions{FieldManager: fieldManager + "-create"})
}

func (a *api) asApplied(ctx context.Context, r dynamic.ResourceInterface, o *unstructured.Unstructured) error {
	made := o.GetUID()
	for range 5 {
		var patch []map[string]any
		managed := o.GetManagedFields()
		for n := len(managed) - 1; n >= 0; n-- {
			if m := managed[n]; (m.Manager == fieldManager || m.Manager == fieldManager+"-create") && m.Operation == metav1.ManagedFieldsOperationUpdate && m.Subresource == "" {
				at := fmt.Sprint("/metadata/managedFields/", n)
				patch = append(patch,
					map[string]any{"op": "test", "path": at + "/manager", "value": m.Manager},
					map[string]any{"op": "test", "path": at + "/operation", "value": metav1.ManagedFieldsOperationUpdate},
					map[string]any{"op": "remove", "path": at})
			}
		}
		if patch == nil {
			return nil
		}
		body, err := json.Marshal(patch)
		if err != nil {
			return err
		}
		if _, err = r.Patch(ctx, o.GetName(), types.JSONPatchType, body, metav1.PatchOptions{}); err == nil {
			return nil
		}
		if !apierrors.IsConflict(err) && !apierrors.IsInvalid(err) {
			return fmt.Errorf("%s: %w", kindAndName(o), err)
		}
		now, err := r.Get(ctx, o.GetName(), metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("%s: %w", kindAndName(o), err)
		}
		if now.GetUID() != made {
			return fmt.Errorf("%s: another has made it anew", kindAndName(o))
		}
		o = now
	}
	return fmt.Errorf("%s: it changes too fast to be taken as applied", kindAndName(o))
}

var errObjectTerminating = errors.New("is being deleted")

func terminatingErr(o *unstructured.Unstructured, app model.AppRef) error {
	return fmt.Errorf("%s %w; deploy %s once it is gone", kindAndName(o), errObjectTerminating, app.Name)
}

func (a *api) putOwn(ctx context.Context, app model.AppRef, o *unstructured.Unstructured) error {
	if isImmutableSecret(o) {
		return a.putImmutableSecret(ctx, app, o)
	}
	return a.put(ctx, o, func(live *unstructured.Unstructured) error {
		if live.GetDeletionTimestamp() == nil {
			return nil
		}
		return terminatingErr(o, app)
	})
}

func isImmutableSecret(o *unstructured.Unstructured) bool {
	if o.GetAPIVersion() != "v1" || o.GetKind() != "Secret" {
		return false
	}
	immutable, found, err := unstructured.NestedBool(o.Object, "immutable")
	return err == nil && found && immutable
}

func (a *api) putImmutableSecret(ctx context.Context, app model.AppRef, o *unstructured.Unstructured) error {
	r, err := a.resource(ctx, o)
	if err != nil {
		return err
	}
	for makes := 0; ; {
		made := o.DeepCopy()
		made.SetUID("")
		made.SetResourceVersion("")
		_, err := r.Create(ctx, made, metav1.CreateOptions{FieldManager: fieldManager})
		if err == nil {
			return nil
		}
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("%s: %w", kindAndName(o), err)
		}
		live, err := a.live(ctx, o)
		if err != nil {
			return err
		}
		if live != nil {
			return verifyImmutableSecret(app, o, live)
		}
		if makes++; makes > 5 {
			return fmt.Errorf("%s: another keeps deleting it", kindAndName(o))
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", kindAndName(o), context.Cause(ctx))
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func verifyImmutableSecret(app model.AppRef, want, live *unstructured.Unstructured) error {
	if live.GetDeletionTimestamp() != nil {
		return terminatingErr(want, app)
	}
	if !ownedBy(app, live) {
		return fmt.Errorf("%s isn't %s's", kindAndName(want), app.Name)
	}
	immutable, found, err := unstructured.NestedBool(live.Object, "immutable")
	if err != nil || !found || !immutable {
		return fmt.Errorf("%s isn't immutable", kindAndName(want))
	}
	liveType, _, err := unstructured.NestedString(live.Object, "type")
	wantType, _, _ := unstructured.NestedString(want.Object, "type")
	if err != nil || (liveType != "" && liveType != wantType) {
		return fmt.Errorf("%s has type %q, want %q", kindAndName(want), liveType, wantType)
	}
	if !secretDataEqual(want, live) {
		return fmt.Errorf("%s already exists with different data", kindAndName(want))
	}
	return nil
}

func secretDataEqual(want, live *unstructured.Unstructured) bool {
	if sd, found, err := unstructured.NestedFieldNoCopy(live.Object, "stringData"); err != nil || (found && sd != nil) {
		return false
	}
	wantData, ok := decodeSecretData(want.Object)
	if !ok {
		return false
	}
	liveData, ok := decodeSecretData(live.Object)
	if !ok {
		return false
	}
	if len(wantData) != len(liveData) {
		return false
	}
	for k, wb := range wantData {
		lb, exists := liveData[k]
		if !exists || !bytes.Equal(wb, lb) {
			return false
		}
	}
	return true
}

func decodeSecretData(obj map[string]any) (map[string][]byte, bool) {
	raw, found, err := unstructured.NestedFieldNoCopy(obj, "data")
	if err != nil {
		return nil, false
	}
	if !found || raw == nil {
		return map[string][]byte{}, true
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, false
	}
	out := make(map[string][]byte, len(m))
	for k, v := range m {
		s, ok := v.(string)
		if !ok {
			return nil, false
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return nil, false
		}
		out[k] = b
	}
	return out, true
}

func union(entries, more []string) []string {
	all := slices.Clone(entries)
	for _, entry := range more {
		if !has(all, entry) {
			all = append(all, entry)
		}
	}
	return all
}

func has(entries []string, entry string) bool {
	kind, name, _ := strings.Cut(entry, "/")
	return slices.ContainsFunc(entries, func(e string) bool {
		k, n, _ := strings.Cut(e, "/")
		return n == name && strings.EqualFold(k, kind)
	})
}

func (a *api) entries(ctx context.Context, app model.AppRef, m *corev1.ConfigMap) ([]string, error) {
	var entries []string
	mapped := map[string]*meta.RESTMapping{}
	for _, entry := range strings.Split(m.Data["objects"], "\n") {
		kind, name, _ := strings.Cut(entry, "/")
		if name == "" || len(path.IsValidPathSegmentName(name)) > 0 {
			continue
		}
		mapping, seen := mapped[kind]
		if !seen {
			var err error
			if mapping, err = a.mapping(ctx, schema.ParseGroupKind(kind)); err != nil && !meta.IsNoMatchError(err) {
				return nil, fmt.Errorf("reading what %s's last deploy applied: %w", app.Name, err)
			}
			mapped[kind] = mapping
		}
		if mapping != nil && mapping.Scope.Name() != meta.RESTScopeNameNamespace {
			continue
		}
		if mapping != nil {
			named, err := a.mapper.KindForWithContext(ctx, mapping.Resource)
			if err != nil {
				return nil, fmt.Errorf("reading what %s's last deploy applied: %w", app.Name, err)
			}
			entry = named.GroupKind().String() + "/" + name
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (a *api) writeRecord(ctx context.Context, app model.App, entries []string) error {
	dh := defaultHostsJSON(app)
	return a.writeRecordWithDefaultHosts(ctx, app, entries, recordSnapshot{
		defaultHosts: dh,
		hasLabel:     dh != "",
	})
}

func (a *api) deleteRecorded(ctx context.Context, namespace, entry string, uid types.UID) error {
	kind, name, _ := strings.Cut(entry, "/")
	mapping, err := a.mapping(ctx, schema.ParseGroupKind(kind))
	if meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	err = a.dynamic.Resource(mapping.Resource).Namespace(namespace).Delete(ctx, name, metav1.DeleteOptions{
		Preconditions: metav1.NewUIDPreconditions(string(uid)),
	})
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return err
}

func (a *api) deleteRecordedVersion(ctx context.Context, namespace, entry string, uid types.UID, rv string) (error, error) {
	kind, name, _ := strings.Cut(entry, "/")
	mapping, err := a.mapping(ctx, schema.ParseGroupKind(kind))
	if meta.IsNoMatchError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	pre := &metav1.Preconditions{UID: &uid}
	if rv != "" {
		pre.ResourceVersion = &rv
	}
	err = a.dynamic.Resource(mapping.Resource).Namespace(namespace).Delete(ctx, name, metav1.DeleteOptions{
		Preconditions: pre,
	})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if apierrors.IsConflict(err) {
		return err, nil
	}
	return nil, err
}

func (a *api) recordedUID(ctx context.Context, app model.AppRef, entry string) (types.UID, error) {
	kind, object, _ := strings.Cut(entry, "/")
	mapping, err := a.mapping(ctx, schema.ParseGroupKind(kind))
	if meta.IsNoMatchError(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	o, err := a.listed.Resource(mapping.Resource).Namespace(namespaceOf(app)).Get(ctx, object, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !ownedBy(app, o) {
		return "", nil
	}
	return o.GetUID(), nil
}

func (a *api) waitRollout(ctx context.Context, app model.App, t *items) error {
	if len(app.Containers) == 0 {
		return nil
	}
	planned := make(map[string]bool, len(app.Containers))
	for _, c := range app.Containers {
		planned[c.Name] = true
	}
	tracker := &failFastTracker{}
	var lastBehind []corev1.Pod
	waiting := "its workloads weren't read in time"
	err := poll(ctx, rolloutTimeout, a.pollEvery(), func(ctx context.Context) (bool, error) {
		w, err := a.rollingOut(ctx, app, planned, t, tracker, &lastBehind)
		if err != nil {
			return false, err
		}
		waiting = w
		return w == "", nil
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("%s\n%s", waiting, a.diagnosticsWithLogs(ctx, namespace(app), lastBehind))
	}
	return err
}

const deploymentKind = "deployment"

func containerOf(name string, labels map[string]string) string {
	container := labels[containerLabel]
	if labels[appLabel] == "" || container == "" || container != name {
		return ""
	}
	return container
}

func running(ready, want int32) string {
	return fmt.Sprintf("%d of %d running", ready, want)
}

type workload struct {
	kind, name string
	container  string
	waiting    string
	err        error
	want       int32
	unseen     bool
	replicas   func(pods []corev1.Pod, sets []appsv1.ReplicaSet) replicas
}

func (a *api) rollingOut(ctx context.Context, app model.App, planned map[string]bool, t *items, tracker *failFastTracker, lastBehind *[]corev1.Pod) (string, error) {
	namespace := namespace(app)
	deployments, err := a.client.AppsV1().Deployments(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	whose := a.lineage(ctx, namespace)
	var all []workload
	foundPlanned := make(map[string]bool, len(planned))
	for _, d := range deployments.Items {
		if !planned[d.Name] || !whose.is(app.Ref(), &d) {
			continue
		}
		foundPlanned[d.Name] = true
		w := workload{kind: deploymentKind, name: d.Name, container: containerOf(d.Name, d.Spec.Template.Labels), want: 1, replicas: func(pods []corev1.Pod, sets []appsv1.ReplicaSet) replicas {
			return deploymentReplicas(d, sets, pods)
		}}
		if d.Spec.Replicas != nil {
			w.want = *d.Spec.Replicas
		}
		w.waiting, w.err = deploymentRollingOut(d)
		all = append(all, w)
	}
	if whose.err != nil {
		return "", whose.err
	}
	for _, name := range slices.Sorted(maps.Keys(planned)) {
		if !foundPlanned[name] {
			return "", fmt.Errorf("deployment %s was removed while waiting for it to be ready\n%s", name, a.diagnosticsWithLogs(ctx, namespace, *lastBehind))
		}
	}
	if now, read, err := a.rolloutItems(ctx, app, all); err == nil {
		t.are(now...)
		ffErr, behind := tracker.check(a.clock(), all, read)
		*lastBehind = behind
		if ffErr != nil {
			return "", fmt.Errorf("%w\n%s", ffErr, a.diagnosticsWithLogs(ctx, namespace, behind))
		}
	}

	for _, w := range all {
		if w.err != nil && w.kind == deploymentKind {
			return "", fmt.Errorf("%w\n%s", w.err, a.diagnosticsWithLogs(ctx, namespace, *lastBehind))
		}
		if w.err != nil || w.waiting != "" {
			return w.waiting, w.err
		}
	}
	return "", nil
}

func (a *api) rolloutItems(ctx context.Context, app model.App, all []workload) ([]item, []replicas, error) {
	namespace := namespace(app)
	unsettled := func(w workload) bool { return w.waiting != "" || w.err != nil }
	var pods []corev1.Pod
	if slices.ContainsFunc(all, unsettled) {
		list, err := a.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, nil, err
		}
		pods = list.Items
	}
	var sets []appsv1.ReplicaSet
	if slices.ContainsFunc(all, func(w workload) bool { return w.kind == deploymentKind && unsettled(w) }) {
		list, err := a.client.AppsV1().ReplicaSets(namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, nil, err
		}
		sets = list.Items
	}
	var read []replicas
	creating := false
	for _, w := range all {
		var r replicas
		if unsettled(w) {
			r = w.replicas(pods, sets)
		}
		creating = creating || slices.ContainsFunc(r.behind, isCreating)
		read = append(read, r)
	}
	var pulling map[types.UID]bool
	if creating {
		var err error
		if pulling, err = a.pulling(ctx, namespace); err != nil {
			return nil, nil, err
		}
	}
	var now []item
	for i, w := range all {
		if w.unseen {
			continue
		}
		n := item{name: w.kind + "/" + w.name}
		if w.container != "" {
			n.name = w.container
		}
		if unsettled(w) {
			n.state = read[i].state(w.want, pulling)
		} else {
			n.state, n.done = running(w.want, w.want), true
		}
		now = append(now, n)
	}
	return now, read, nil
}

type replicas struct {
	ready  int
	behind []corev1.Pod
	before int
}

func (r *replicas) read(p corev1.Pod, applied bool) {
	switch {
	case p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed:
	case !applied && p.DeletionTimestamp != nil:
		r.before++
	case !applied || p.DeletionTimestamp != nil:
	case isReady(p):
		r.ready++
	default:
		r.behind = append(r.behind, p)
	}
}

func isReady(p corev1.Pod) bool {
	return p.DeletionTimestamp == nil && slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func controlledBy(owners []metav1.OwnerReference, uid types.UID) bool {
	return slices.ContainsFunc(owners, func(o metav1.OwnerReference) bool { return o.Controller != nil && *o.Controller && o.UID == uid })
}

func deploymentReplicas(d appsv1.Deployment, sets []appsv1.ReplicaSet, pods []corev1.Pod) replicas {
	var r replicas
	if d.Generation > d.Status.ObservedGeneration {
		return r
	}
	for _, s := range sets {
		if !controlledBy(s.OwnerReferences, d.UID) {
			continue
		}
		template := s.Spec.Template.DeepCopy()
		delete(template.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
		applied := equality.Semantic.DeepEqual(*template, d.Spec.Template)
		for _, p := range pods {
			if controlledBy(p.OwnerReferences, s.UID) {
				r.read(p, applied)
			}
		}
	}
	return r
}

func setReplicas(uid types.UID, ready int32, pods []corev1.Pod) replicas {
	r := replicas{ready: int(ready)}
	for _, p := range pods {
		switch {
		case !controlledBy(p.OwnerReferences, uid), p.Status.Phase == corev1.PodSucceeded, p.Status.Phase == corev1.PodFailed:
		case p.DeletionTimestamp != nil:
			r.before++
		case !isReady(p):
			r.behind = append(r.behind, p)
		}
	}
	return r
}

func daemonSetReplicas(d appsv1.DaemonSet, pods []corev1.Pod) replicas {
	return setReplicas(d.UID, d.Status.NumberReady, pods)
}

func (r replicas) state(want int32, pulling map[types.UID]bool) string {
	state := running(min(int32(r.ready), want), want)
	if why := r.why(want, pulling); why != "" {
		return state + ": " + why
	}
	return state
}

func (r replicas) why(want int32, pulling map[types.UID]bool) string {
	why := ""
	switch {
	case len(r.behind) > 0:
		furthest := len(reasons)
		for _, p := range r.behind {
			if rank, text := reason(p, pulling[p.UID]); rank < furthest {
				furthest, why = rank, text
			}
		}
	case r.before > 0:
		why = fmt.Sprintf("stopping %d of before", r.before)
	case r.ready < int(want):
		why = reasons[starting]
	}
	return why
}

const (
	cantPull = iota
	exited
	starting
	pullingImage
	runningPreStart
	unhealthy
)

var reasons = [...]string{
	cantPull:        "can't pull the image",
	exited:          "exited with code %d, restarted %s",
	starting:        "starting",
	pullingImage:    "pulling the image",
	runningPreStart: "running pre_start",
	unhealthy:       "waiting for its health check",
}

func reason(p corev1.Pod, pulls bool) (int, string) {
	var containers []corev1.ContainerStatus
	for _, s := range p.Status.InitContainerStatuses {
		keeps := slices.ContainsFunc(p.Spec.InitContainers, func(c corev1.Container) bool {
			return c.Name == s.Name && c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
		})
		switch {
		case s.State.Terminated != nil && s.State.Terminated.ExitCode == 0:
		case keeps && s.Started != nil && *s.Started:
			containers = append(containers, s)
		default:
			return containerReason(s, true, pulls)
		}
	}
	furthest, why := len(reasons), ""
	for _, s := range append(containers, p.Status.ContainerStatuses...) {
		if s.Ready {
			continue
		}
		if rank, text := containerReason(s, false, pulls); rank < furthest {
			furthest, why = rank, text
		}
	}
	if why == "" {
		return starting, reasons[starting]
	}
	return furthest, why
}

func containerReason(s corev1.ContainerStatus, init, pulls bool) (int, string) {
	ended := cmp.Or(s.State.Terminated, s.LastTerminationState.Terminated)
	switch {
	case s.State.Waiting != nil && slices.Contains(pullFailures, s.State.Waiting.Reason):
		return cantPull, reasons[cantPull]
	case ended != nil:
		restarted := fmt.Sprintf("%d times", s.RestartCount)
		if s.RestartCount == 1 {
			restarted = "once"
		}
		return exited, fmt.Sprintf(reasons[exited], ended.ExitCode, restarted)
	case s.State.Running != nil && init && s.Name == preStart:
		return runningPreStart, reasons[runningPreStart]
	case s.State.Running != nil && !init:
		return unhealthy, reasons[unhealthy]
	case pulls:
		return pullingImage, reasons[pullingImage]
	}
	return starting, reasons[starting]
}

var pullFailures = []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName"}

func isCreating(p corev1.Pod) bool {
	return slices.ContainsFunc(slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses), func(s corev1.ContainerStatus) bool {
		return s.State.Waiting != nil && !slices.Contains(pullFailures, s.State.Waiting.Reason)
	})
}

func (a *api) pulling(ctx context.Context, namespace string) (map[types.UID]bool, error) {
	events, err := a.client.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{FieldSelector: "involvedObject.kind=Pod"})
	if err != nil {
		return nil, err
	}
	slices.SortStableFunc(events.Items, func(x, y corev1.Event) int { return eventTime(x).Compare(eventTime(y)) })
	pulling := map[types.UID]bool{}
	for _, e := range events.Items {
		if e.Reason == "Pulling" || e.Reason == "Pulled" {
			pulling[e.InvolvedObject.UID] = e.Reason == "Pulling"
		}
	}
	return pulling, nil
}

func deploymentRollingOut(d appsv1.Deployment) (string, error) {
	return deploymentReadyState(d, true)
}

func deploymentReadyState(d appsv1.Deployment, checkDeadline bool) (string, error) {
	s := d.Status
	if d.Generation > s.ObservedGeneration {
		return fmt.Sprintf("deployment %s: its change isn't seen yet", d.Name), nil
	}
	if checkDeadline {
		for _, c := range s.Conditions {
			if c.Type == appsv1.DeploymentProgressing && c.Reason == "ProgressDeadlineExceeded" {
				return "", fmt.Errorf("deployment %s exceeded its progress deadline", d.Name)
			}
		}
	}
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	if s.UpdatedReplicas < want || s.AvailableReplicas < s.UpdatedReplicas {
		return fmt.Sprintf("deployment %s: %d of %d replicas are updated and available", d.Name, min(s.UpdatedReplicas, s.AvailableReplicas), want), nil
	}
	if s.Replicas > s.UpdatedReplicas {
		return fmt.Sprintf("deployment %s: %d replicas of before are still there", d.Name, s.Replicas-s.UpdatedReplicas), nil
	}
	return "", nil
}

func statefulSetRollingOut(s appsv1.StatefulSet) (string, error) {
	if s.Spec.UpdateStrategy.Type != appsv1.RollingUpdateStatefulSetStrategyType {
		return "", fmt.Errorf("statefulset %s: a rollout is waited for only with the update strategy RollingUpdate", s.Name)
	}
	st := s.Status
	if st.ObservedGeneration == 0 || s.Generation > st.ObservedGeneration {
		return fmt.Sprintf("statefulset %s: its change isn't seen yet", s.Name), nil
	}
	want := int32(1)
	if s.Spec.Replicas != nil {
		want = *s.Spec.Replicas
	}
	if st.ReadyReplicas < want {
		return fmt.Sprintf("statefulset %s: %d of %d replicas are ready", s.Name, st.ReadyReplicas, want), nil
	}
	if r := s.Spec.UpdateStrategy.RollingUpdate; r != nil && r.Partition != nil {
		if st.UpdatedReplicas < want-*r.Partition {
			return fmt.Sprintf("statefulset %s: %d of %d replicas are updated", s.Name, st.UpdatedReplicas, want-*r.Partition), nil
		}
		return "", nil
	}
	if st.UpdateRevision != st.CurrentRevision {
		return fmt.Sprintf("statefulset %s: %d replicas are updated", s.Name, st.UpdatedReplicas), nil
	}
	return "", nil
}

func daemonSetRollingOut(d appsv1.DaemonSet) (string, error) {
	if d.Spec.UpdateStrategy.Type != appsv1.RollingUpdateDaemonSetStrategyType {
		return "", fmt.Errorf("daemonset %s: a rollout is waited for only with the update strategy RollingUpdate", d.Name)
	}
	st := d.Status
	if d.Generation > st.ObservedGeneration {
		return fmt.Sprintf("daemonset %s: its change isn't seen yet", d.Name), nil
	}
	if st.UpdatedNumberScheduled < st.DesiredNumberScheduled || st.NumberAvailable < st.DesiredNumberScheduled {
		return fmt.Sprintf("daemonset %s: %d of %d replicas are updated and available", d.Name, min(st.UpdatedNumberScheduled, st.NumberAvailable), st.DesiredNumberScheduled), nil
	}
	return "", nil
}

func (a *api) diagnostics(ctx context.Context, namespace string) string {
	return plain(a.podsAndEvents(ctx, namespace))
}

func (a *api) podsAndEvents(ctx context.Context, namespace string) string {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	return a.podsAndEventsWithCtx(ctx, namespace)
}

func (a *api) podsAndEventsWithCtx(ctx context.Context, namespace string) string {
	var b strings.Builder
	pods, err := a.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "its pods can't be listed: " + err.Error()
	}
	for _, p := range pods.Items {
		state := string(p.Status.Phase)
		for _, s := range slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses) {
			if s.State.Waiting != nil && s.State.Waiting.Reason != "" {
				state = s.State.Waiting.Reason
			}
		}
		fmt.Fprintf(&b, "pod %s on %s: %s\n", p.Name, cmp.Or(p.Spec.NodeName, "no node"), state)
	}
	events, err := a.client.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return b.String() + "its events can't be listed: " + err.Error()
	}
	slices.SortStableFunc(events.Items, func(x, y corev1.Event) int { return eventTime(x).Compare(eventTime(y)) })
	for _, e := range events.Items[max(0, len(events.Items)-15):] {
		fmt.Fprintf(&b, "%s %s/%s: %s\n", e.Type, strings.ToLower(e.InvolvedObject.Kind), e.InvolvedObject.Name, e.Message)
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func eventTime(e corev1.Event) time.Time {
	latest := e.LastTimestamp.Time
	if e.EventTime.After(latest) {
		latest = e.EventTime.Time
	}
	if e.Series != nil && e.Series.LastObservedTime.After(latest) {
		latest = e.Series.LastObservedTime.Time
	}
	return latest
}

func (b *Backend) Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.certificate(ctx, app, hosts, tell))
}

func (b *Backend) certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if _, err := a.find(ctx, app); err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.WaitingForCertificates})
	t := items{tell: tell, step: orchestrator.WaitingForCertificates}
	w := certificateWait{why: map[string]string{}, presented: map[string]bool{}}
	for _, host := range hosts {
		w.why[host] = "it isn't asked for yet"
	}
	err = poll(ctx, certificateTimeout, time.Second, func(ctx context.Context) (bool, error) {
		now, err := a.certificateItems(ctx, app, hosts, &w)
		if err != nil {
			return false, err
		}
		t.are(now...)
		return len(w.why) == 0, nil
	})
	if err == nil {
		return nil
	}
	t.fail()
	if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return err
	}
	if len(hosts) == 0 {
		return err
	}
	if !errors.Is(err, errNotInTime) {
		for host := range w.why {
			w.why[host] = err.Error()
		}
	}
	return &orchestrator.NoCertificateError{Why: w.why}
}

type certificateWait struct {
	why       map[string]string
	presented map[string]bool
}

func (a *api) certificateItems(ctx context.Context, app model.AppRef, hosts []string, w *certificateWait) ([]item, error) {
	ns := namespaceOf(app)
	ingresses, err := a.client.NetworkingV1().Ingresses(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	secrets := map[string]string{}
	for _, i := range ingresses.Items {
		if i.Labels[solverLabel] == "true" {
			continue
		}
		for _, tls := range i.Spec.TLS {
			for _, host := range tls.Hosts {
				secrets[host] = tls.SecretName
			}
		}
	}
	list, err := a.dynamic.Resource(certificates).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	certs := map[string]*unstructured.Unstructured{}
	for i := range list.Items {
		certs[list.Items[i].GetName()] = &list.Items[i]
	}
	bounded, cancel := context.WithTimeout(ctx, time.Second)
	pending, err := a.dynamic.Resource(challenges).Namespace(ns).List(bounded, metav1.ListOptions{})
	cancel()
	if err == nil {
		for _, c := range pending.Items {
			host, _, _ := unstructured.NestedString(c.Object, "spec", "dnsName")
			if presented, _, _ := unstructured.NestedBool(c.Object, "status", "presented"); presented {
				w.presented[host] = true
			}
		}
	}
	var now []item
	for _, host := range hosts {
		if _, waiting := w.why[host]; !waiting {
			continue
		}
		cert := certs[secrets[host]]
		var names []string
		if cert != nil {
			names, _, _ = unstructured.NestedStringSlice(cert.Object, "spec", "dnsNames")
		}
		if !slices.Contains(names, host) {
			now = append(now, item{name: host, state: "not requested yet"})
			continue
		}
		issued := false
		var messages []string
		conditions, _, _ := unstructured.NestedSlice(cert.Object, "status", "conditions")
		for _, c := range conditions {
			m, ok := c.(map[string]any)
			if !ok {
				continue
			}
			seen, told := m["observedGeneration"].(int64)
			if m["type"] == "Ready" && m["status"] == "True" && (!told || seen >= cert.GetGeneration()) {
				issued = true
			}
			if m["message"] != nil {
				messages = append(messages, fmt.Sprint(m["message"]))
			}
		}
		switch {
		case issued:
			delete(w.why, host)
			now = append(now, item{name: host, state: "issued", done: true})
		case w.presented[host]:
			now = append(now, item{name: host, state: "waiting for the challenge"})
		default:
			now = append(now, item{name: host, state: "requested"})
		}
		if !issued && len(messages) > 0 {
			w.why[host] = strings.Join(messages, "; ")
		}
	}
	return now, nil
}

func matchesAppNamespace(ns *corev1.Namespace, app model.AppRef) bool {
	return app.Project != "" && app.Environment != "" && app.Name != "" &&
		ns.Labels[projectLabel] == app.Project &&
		ns.Labels[environmentLabel] == app.Environment &&
		ns.Labels[appLabel] == app.Name
}

func (a *api) appNamespace(ctx context.Context, app model.AppRef) (*corev1.Namespace, error) {
	if app.Project == "" || app.Environment == "" || app.Name == "" {
		return nil, orchestrator.ErrNoApp
	}
	name := namespaceOf(app)
	if ownNamespace(name) {
		return nil, orchestrator.ErrNoApp
	}
	ns, err := a.client.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || err == nil && !matchesAppNamespace(ns, app) {
		return nil, orchestrator.ErrNoApp
	}
	if err != nil {
		return nil, fmt.Errorf("looking for %s: %w", app.Name, err)
	}
	return ns, nil
}

func (a *api) find(ctx context.Context, app model.AppRef) (string, error) {
	ns, err := a.appNamespace(ctx, app)
	if err != nil {
		return "", err
	}
	return ns.Name, nil
}

func (b *Backend) Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.remove(ctx, app, tell))
}

func (b *Backend) remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	ns, err := a.appNamespace(ctx, app)
	if err != nil {
		return err
	}
	namespaces := a.client.CoreV1().Namespaces()
	if ns.DeletionTimestamp == nil {
		for try := 0; ; try++ {
			refused := namespaces.Delete(ctx, ns.Name, metav1.DeleteOptions{
				Preconditions: &metav1.Preconditions{UID: &ns.UID, ResourceVersion: &ns.ResourceVersion},
			})
			if refused == nil {
				break
			}
			if !apierrors.IsConflict(refused) && !apierrors.IsNotFound(refused) {
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				return fmt.Errorf("removing %s: %w", app.Name, refused)
			}
			now, err := namespaces.Get(ctx, ns.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) || err == nil && now.UID != ns.UID {
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				return nil
			}
			if err != nil {
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				return fmt.Errorf("removing %s: %w", app.Name, err)
			}
			if !matchesAppNamespace(now, app) {
				return orchestrator.ErrNoApp
			}
			if now.DeletionTimestamp != nil {
				ns = now
				break
			}
			if now.ResourceVersion == ns.ResourceVersion || try == 4 {
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				return fmt.Errorf("removing %s: %w", app.Name, refused)
			}
			ns = now
		}
	}
	tell(orchestrator.Progress{Step: orchestrator.Removing})
	told := items{tell: tell, step: orchestrator.Removing}
	left, lastLeft := "", ""
	var stopping []item
	err = poll(ctx, rolloutTimeout, time.Second, func(ctx context.Context) (bool, error) {
		now, err := namespaces.Get(ctx, ns.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil || now.UID != ns.UID {
			return err == nil, err
		}
		bounded, cancel := context.WithTimeout(ctx, stoppingRead)
		pods, podErr := a.client.CoreV1().Pods(ns.Name).List(bounded, metav1.ListOptions{})
		cancel()
		if podErr == nil {
			stopping = stoppingItems(pods.Items)
		}
		told.are(stopping...)
		if left = remaining(now); len(stopping) == 0 && left != "" && left != lastLeft {
			lastLeft = left
			tell(orchestrator.Progress{Step: orchestrator.Removing, State: left})
		}
		return false, nil
	})
	if err != nil {
		told.fail()
	}
	switch {
	case errors.Is(err, errNotInTime) && left != "":
		return fmt.Errorf("removing %s: it is still there: %s", app.Name, left)
	case errors.Is(err, errNotInTime):
		return fmt.Errorf("removing %s: it is still there", app.Name)
	case err != nil:
		return fmt.Errorf("removing %s: %w", app.Name, err)
	}
	told.are()
	return nil
}

func remaining(ns *corev1.Namespace) string {
	var messages []string
	for _, c := range ns.Status.Conditions {
		if c.Status != corev1.ConditionTrue || c.Message == "" {
			continue
		}
		switch c.Type {
		case corev1.NamespaceContentRemaining:
			messages = append(messages, strings.TrimPrefix(c.Message, "Some resources are remaining: "))
		case corev1.NamespaceFinalizersRemaining:
			messages = append(messages, strings.TrimPrefix(c.Message, "Some content in the namespace has finalizers remaining: "))
		case corev1.NamespaceDeletionDiscoveryFailure:
			if _, apis, found := strings.Cut(c.Message, "unable to retrieve the complete list of server APIs: "); found {
				messages = append(messages, "discovery failed for "+apis)
			} else {
				messages = append(messages, c.Message)
			}
		case corev1.NamespaceDeletionGVParsingFailure, corev1.NamespaceDeletionContentFailure:
			messages = append(messages, c.Message)
		}
	}
	for _, finalizer := range ns.Spec.Finalizers {
		if finalizer != corev1.FinalizerKubernetes {
			messages = append(messages, "its finalizer "+string(finalizer))
		}
	}
	for _, finalizer := range ns.Finalizers {
		messages = append(messages, "its finalizer "+finalizer)
	}
	return cleanConditionMessage(strings.Join(messages, "; "))
}

func isRecord(m corev1.ConfigMap) bool { return m.Name == appStateName }

func stoppingItems(pods []corev1.Pod) []item {
	return stoppingBy(pods, stoppingItem)
}

func stoppingBy(pods []corev1.Pod, named func(corev1.Pod) string) []item {
	var names []string
	left := map[string]int{}
	for _, p := range pods {
		if p.DeletionTimestamp == nil && (p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed) {
			continue
		}
		name := named(p)
		if left[name] == 0 {
			names = append(names, name)
		}
		left[name]++
	}
	var now []item
	for _, name := range names {
		state := fmt.Sprintf("%d replicas stopping", left[name])
		if left[name] == 1 {
			state = "1 replica stopping"
		}
		now = append(now, item{name: name, state: state})
	}
	return now
}

func stoppingItem(p corev1.Pod) string {
	if p.Labels[solverLabel] == "true" {
		return "certificate challenge"
	}
	for _, o := range p.OwnerReferences {
		if o.Controller == nil || !*o.Controller {
			continue
		}
		if o.Kind == "Job" && p.Labels[appLabel] != "" && p.Labels[cronLabel] != "" {
			return "cron/" + p.Labels[cronLabel]
		}
		hash := p.Labels[appsv1.DefaultDeploymentUniqueLabelKey]
		of, deployed := strings.CutSuffix(o.Name, "-"+hash)
		switch {
		case o.Kind != "ReplicaSet" || hash == "" || !deployed || of == "":
			return strings.ToLower(o.Kind) + "/" + o.Name
		case containerOf(of, p.Labels) != "":
			return containerOf(of, p.Labels)
		}
		return deploymentKind + "/" + of
	}
	return "pod/" + p.Name
}
