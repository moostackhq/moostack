package k3s

import (
	"context"
	"errors"
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type offlineResizeTarget struct {
	name      string
	boundPV   string
	wantBytes int64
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
	touched map[objectEntry]bool,
	appliedPVCs map[objectEntry]bool,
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
			touched[objectEntry{gk: schema.GroupKind{Group: "apps", Kind: "Deployment"}, namespace: ns, name: dep.Name}] = true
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

	rec := a.objects()
	for _, o := range phase1 {
		if o.GetKind() != claimKind {
			continue
		}
		if _, ok := growingClaims[o.GetName()]; !ok {
			continue
		}
		entry := objectEntryOf(o)
		touched[entry] = true
		if err := rec.putApp(ctx, app.Ref(), o); err != nil {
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
