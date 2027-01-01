package k3s

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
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
	space, own, err := objectsOf(app)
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
	drivers := b.storageDrivers()
	_, err = a.plan(ctx, app, space, own, drivers)
	if apierrors.IsForbidden(err) {
		if ensureErr := a.ensureAppAccess(ctx, app, space); ensureErr == nil {
			_, err = a.plan(ctx, app, space, own, drivers)
		}
	}
	return causeIfEnded(ctx, err)
}

type plan struct {
	planned, before   []objectEntry
	beforeRecord      recordSnapshot
	fresh             bool
	resolvedSizes     map[string]string
	offlineResizeVols []offlineResizeTarget
}

func (a *api) ensureAppAccess(ctx context.Context, app model.App, space *unstructured.Unstructured) error {
	rec := a.objects()
	live, err := rec.live(ctx, space)
	if err != nil || live == nil {
		return err
	}
	if err := anothers(app, live); err != nil {
		return err
	}
	ns := namespace(app)
	rb, err := a.client.RbacV1().RoleBindings(ns).Get(ctx, serverAppRoleBindingName, metav1.GetOptions{})
	needsRepair := apierrors.IsNotFound(err)
	if err != nil && !needsRepair {
		if apierrors.IsForbidden(err) {
			return nil
		}
		return fmt.Errorf("checking server app role binding: %w", err)
	}
	if err == nil && rb.DeletionTimestamp == nil &&
		(rb.RoleRef.Kind != "ClusterRole" ||
			rb.RoleRef.Name != appManagerClusterRoleName ||
			len(rb.Subjects) != 1 ||
			rb.Subjects[0].Kind != "ServiceAccount" ||
			rb.Subjects[0].Namespace != systemNamespace ||
			rb.Subjects[0].Name != consoleName) {
		needsRepair = true
	}
	if needsRepair {
		if err := rec.putApp(ctx, app.Ref(), serverAppRoleBinding(app.Ref())); err != nil {
			return fmt.Errorf("ensuring server app role binding: %w", err)
		}
		return a.waitSelfAppAccessReady(ctx, ns)
	}
	return nil
}

func (a *api) plan(ctx context.Context, app model.App, space *unstructured.Unstructured, own []*unstructured.Unstructured, drivers []storageDriver) (plan, error) {
	a.mapper.ResetWithContext(ctx)
	rec := a.objects()
	p := plan{planned: entriesOf(own)}
	live, err := rec.live(ctx, space)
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
	ns := namespace(app)
	record := objectEntry{gk: schema.GroupKind{Kind: "ConfigMap"}, namespace: ns, name: appStateName}
	if p.before, p.beforeRecord, err = rec.readAppRecord(ctx, app.Ref()); err != nil {
		return plan{}, err
	}
	all := append([]objectEntry{record}, unionEntries(p.planned, p.before)...)
	there, err := rec.existingInNamespace(ctx, ns, all)
	if err != nil {
		return plan{}, err
	}
	for _, entry := range all[:1+len(p.planned)] {
		if o, _ := there.get(entry); o.lost != nil {
			return plan{}, fmt.Errorf("%s: %w", entry.kindAndName(), o.lost)
		}
	}
	for _, entry := range all {
		o, _ := there.get(entry)
		switch {
		case !o.leaving:
		case entry.isKind("", claimKind) && !hasEntry(p.planned, entry):
		default:
			return plan{}, fmt.Errorf("%s is being deleted; deploy %s once it is gone", entry.kindAndName(), app.Name)
		}
	}
	for _, o := range own {
		if !isImmutableSecret(o) {
			continue
		}
		if _, ok := there.get(objectEntryOf(o)); !ok {
			continue
		}
		live, err := rec.live(ctx, o)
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
					Message: fmt.Sprintf("storage backend %q is not enabled on this cluster; configure it in cluster.yaml and run mooctl cluster apply, or enable it in the Console", v.storage),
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

var (
	errTraefikStrictPrefixMissing = errors.New("Traefik is missing strictPrefixMatching; repair its configuration with mooctl over SSH before deploying")
	errTraefikAbsent              = errors.New("Traefik is not installed; repair the cluster with mooctl over SSH before deploying")
)

func (b *Backend) Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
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
	if _, err := validateApp(app); err != nil {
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
	strictStatus, err := a.traefikStrictPrefixStatus(ctx)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	if strictStatus == traefikStrictPrefixMissing && cp == nil {
		return errTraefikStrictPrefixMissing
	}
	needStrict := strictStatus != traefikStrictPrefixOK
	if cp != nil && needStrict {
		if err := ensureTraefikConfig(ctx, cp); err != nil {
			return causeIfEnded(ctx, err)
		}
	}
	_, missing, err := a.services(ctx)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	waited := len(missing) > 0 || needStrict
	if waited {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForCluster})
		services := items{tell: tell, step: orchestrator.WaitingForCluster}
		if len(missing) > 0 {
			if err := a.waitServices(ctx, &services); err != nil {
				services.fail()
				return causeIfEnded(ctx, err)
			}
		}
		if needStrict {
			if cp == nil {
				postStatus, err := a.traefikStrictPrefixStatus(ctx)
				if err != nil {
					services.fail()
					return causeIfEnded(ctx, err)
				}
				switch postStatus {
				case traefikStrictPrefixMissing:
					services.fail()
					return errTraefikStrictPrefixMissing
				case traefikStrictPrefixAbsent:
					services.fail()
					return errTraefikAbsent
				case traefikStrictPrefixOK:
					needStrict = false
				}
			}
			if needStrict {
				if err := a.waitTraefikStrictPrefix(ctx, &services, cp != nil); err != nil {
					services.fail()
					return causeIfEnded(ctx, err)
				}
			}
		}
	}
	tell(orchestrator.Progress{Step: orchestrator.Applying})
	if waited {
		if err := a.checkHosts(ctx, app); err != nil {
			return causeIfEnded(ctx, err)
		}
	}
	nodeIPs, err := a.nodeAddressesWithPending(ctx, b.effectivePendingNodes(ctx, model.Node{}, ""), "")
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	space, own, err := objectsOf(app, nodeIPs...)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	drivers := b.storageDrivers()
	p, err := a.plan(ctx, app, space, own, drivers)
	if apierrors.IsForbidden(err) {
		if ensureErr := a.ensureAppAccess(ctx, app, space); ensureErr != nil {
			return causeIfEnded(ctx, ensureErr)
		}
		p, err = a.plan(ctx, app, space, own, drivers)
	}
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

func (a *api) deployPlanned(ctx context.Context, app model.App, space *unstructured.Unstructured, own []*unstructured.Unstructured, p plan, drivers []storageDriver, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	rec := a.objects()
	if p.fresh {
		r, err := rec.resource(ctx, space)
		if err != nil {
			return causeIfEnded(ctx, err)
		}
		_, err = r.Create(ctx, space, metav1.CreateOptions{FieldManager: fieldManager})
		if apierrors.IsAlreadyExists(err) {
			p, err = a.plan(ctx, app, space, own, drivers)
			if apierrors.IsForbidden(err) {
				if ensureErr := a.ensureAppAccess(ctx, app, space); ensureErr != nil {
					return causeIfEnded(ctx, ensureErr)
				}
				p, err = a.plan(ctx, app, space, own, drivers)
			}
			if err != nil {
				return causeIfEnded(ctx, err)
			}
		} else if err != nil {
			return causeIfEnded(ctx, fmt.Errorf("%s: %w", kindAndName(space), err))
		}
	}
	applyResolvedVolumeSizes(own, p.resolvedSizes)
	if err := rec.put(ctx, space, putOptions{check: func(live *unstructured.Unstructured) error { return anothers(app, live) }}); err != nil {
		return causeIfEnded(ctx, err)
	}
	appRB := serverAppRoleBinding(app.Ref())
	if err := rec.putApp(ctx, app.Ref(), appRB); err != nil {
		return causeIfEnded(ctx, fmt.Errorf("applying %s's objects: %w", app.Name, err))
	}
	if p.fresh || !hasEntry(p.before, objectEntryOf(appRB)) {
		if err := a.waitSelfAppAccessReady(ctx, namespace(app)); err != nil {
			return causeIfEnded(ctx, err)
		}
	}
	phases, err := a.preparePhases(ctx, app, own, p.fresh, p.before)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	if err := rec.writeAppRecord(ctx, app.Ref(), unionEntries(p.before, p.planned), p.beforeRecord); err != nil {
		return causeIfEnded(ctx, err)
	}

	touched := map[objectEntry]bool{}
	var created []objectEntry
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

	appliedOfflinePVCs := map[objectEntry]bool{}
	if !p.fresh && len(p.offlineResizeVols) > 0 {
		if err := a.coordinateOfflineVolumeResize(ctx, app, phases.phase1, p.offlineResizeVols, touched, appliedOfflinePVCs, &scaledDeps, &suspendedCrons, tell); err != nil {
			primaryErr := causeIfEnded(ctx, fmt.Errorf("resizing %s's volumes offline: %w", app.Name, err))
			return runRollback(err, primaryErr)
		}
	}

	for _, o := range phases.phase1 {
		entry := objectEntryOf(o)
		if appliedOfflinePVCs[entry] {
			continue
		}
		touched[entry] = true
		wasCreated := !hasEntry(p.before, entry) && !phases.existed[entry]
		if wasCreated {
			created = append(created, entry)
		}
		if err := rec.putApp(ctx, app.Ref(), o); err != nil {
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

func (a *api) commitPhase2(ctx context.Context, app model.App, p plan, phases deployPhases, suspendedCrons []suspendedCronJob) error {
	rec := a.objects()
	ns := namespace(app)
	ref := app.Ref()
	ownedApp := func(live metav1.Object) bool { return ownedBy(ref, live) }
	for _, o := range phases.phase2 {
		if err := rec.putApp(ctx, ref, o); err != nil {
			return fmt.Errorf("applying %s's objects: %w", app.Name, err)
		}
	}
	for _, sc := range suspendedCrons {
		if !hasEntry(p.planned, objectEntry{gk: schema.GroupKind{Group: "batch", Kind: "CronJob"}, namespace: ns, name: sc.name}) {
			continue
		}
		if err := a.restoreSuspendedCronJob(ctx, ref, sc); err != nil {
			return fmt.Errorf("restoring cron job %s: %w", sc.name, err)
		}
	}
	finalEntries := slices.Clone(p.planned)
	var obsoleteOther, obsoleteSecrets []objectEntry
	for _, entry := range p.before {
		if hasEntry(p.planned, entry) {
			continue
		}
		if entry.isKind("", "Secret") {
			obsoleteSecrets = append(obsoleteSecrets, entry)
		} else {
			obsoleteOther = append(obsoleteOther, entry)
		}
	}
	for _, entry := range slices.Concat(obsoleteOther, obsoleteSecrets) {
		uid, err := rec.ownedUID(ctx, entry, ownedApp)
		if err != nil {
			return fmt.Errorf("reading %s's %s, which it no longer has: %w", app.Name, entry.scopedKey(), err)
		}
		if uid == "" {
			continue
		}
		if entry.isKind("", claimKind) {
			finalEntries = append(finalEntries, entry)
			continue
		}
		if err := rec.deleteByUID(ctx, entry, uid, true); err != nil {
			return fmt.Errorf("deleting %s's %s, which it no longer has: %w", app.Name, entry.scopedKey(), err)
		}
	}
	dh := defaultHostsJSON(app)
	return rec.writeAppRecord(ctx, ref, finalEntries, recordSnapshot{
		defaultHosts: dh,
		deployID:     orchestrator.DeployID(ctx),
		hasLabel:     dh != "",
	})
}

const rbacPropagationTimeout = 5 * time.Second

func isTransientRBACCheckError(err error) bool {
	return apierrors.IsTooManyRequests(err) ||
		apierrors.IsServiceUnavailable(err) ||
		apierrors.IsServerTimeout(err) ||
		apierrors.IsTimeout(err) ||
		apierrors.IsInternalError(err) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

func (a *api) waitSelfAppAccessReady(ctx context.Context, ns string) error {
	checks := []authorizationv1.ResourceAttributes{
		{Namespace: ns, Verb: "create", Resource: "secrets"},
		{Namespace: ns, Verb: "create", Resource: "configmaps"},
	}
	var lastErr error
	err := poll(ctx, rbacPropagationTimeout, 50*time.Millisecond, func(ctx context.Context) (bool, error) {
		for i := range checks {
			sar, err := a.client.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authorizationv1.SelfSubjectAccessReview{
				Spec: authorizationv1.SelfSubjectAccessReviewSpec{
					ResourceAttributes: &checks[i],
				},
			}, metav1.CreateOptions{})
			if apierrors.IsNotFound(err) || apierrors.IsMethodNotSupported(err) {
				return true, nil
			}
			if err != nil {
				if isTransientRBACCheckError(err) {
					lastErr = err
					return false, nil
				}
				return false, fmt.Errorf("verifying app namespace RBAC propagation in %s: %w", ns, err)
			}
			lastErr = nil
			if !sar.Status.Allowed {
				return false, nil
			}
		}
		return true, nil
	})
	if errors.Is(err, errNotInTime) {
		if lastErr != nil {
			return fmt.Errorf("RBAC permissions for namespace %s did not propagate in time: %w", ns, lastErr)
		}
		return fmt.Errorf("RBAC permissions for namespace %s did not propagate in time", ns)
	}
	return err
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
