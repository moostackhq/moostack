package k3s

import (
	"cmp"
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/model"
)

func (b *Backend) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	envs, err := b.environments(ctx)
	return envs, causeIfEnded(ctx, err)
}

func (b *Backend) environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	found, err := a.appNamespaces(ctx)
	if err != nil {
		return nil, err
	}
	seen := map[model.EnvironmentRef]struct{}{}
	for _, space := range found {
		seen[model.EnvironmentRef{Project: space.ref.Project, Name: space.ref.Environment}] = struct{}{}
	}
	envs := make([]model.EnvironmentRef, 0, len(seen))
	for e := range seen {
		envs = append(envs, e)
	}
	slices.SortFunc(envs, model.EnvironmentRef.Compare)
	return envs, nil
}

func (b *Backend) App(ctx context.Context, ref model.AppRef) (model.AppState, error) {
	if ctx.Err() != nil {
		return model.AppState{}, context.Cause(ctx)
	}
	app, err := b.app(ctx, ref)
	return app, causeIfEnded(ctx, err)
}

func (b *Backend) app(ctx context.Context, ref model.AppRef) (model.AppState, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return model.AppState{}, err
	}
	ns, err := a.appNamespace(ctx, ref)
	if err != nil {
		return model.AppState{}, err
	}
	var records []corev1.ConfigMap
	cm, err := a.client.CoreV1().ConfigMaps(ns.Name).Get(ctx, appStateName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return model.AppState{}, fmt.Errorf("reading %s's state: %w", ref.Name, err)
	}
	if err == nil {
		records = []corev1.ConfigMap{*cm}
	}
	w, err := a.workloads(ctx, ns.Name)
	if err != nil {
		return model.AppState{}, err
	}
	ingresses, err := a.client.NetworkingV1().Ingresses(ns.Name).List(ctx, metav1.ListOptions{})
	if err != nil {
		return model.AppState{}, fmt.Errorf("listing %s's ingresses: %w", ref.Name, err)
	}
	pvcList, err := a.client.CoreV1().PersistentVolumeClaims(ns.Name).List(ctx, metav1.ListOptions{})
	if err != nil {
		return model.AppState{}, fmt.Errorf("listing %s's volumes: %w", ref.Name, err)
	}
	spaces := map[string]appSpace{
		ns.Name: {ref: ref, terminating: ns.DeletionTimestamp != nil},
	}
	return assembleAppStates(spaces, records, w, ingresses.Items, pvcList.Items)[0], nil
}

func (b *Backend) Apps(ctx context.Context) ([]model.AppState, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	apps, err := b.apps(ctx)
	return apps, causeIfEnded(ctx, err)
}

func (b *Backend) apps(ctx context.Context) ([]model.AppState, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	appNamespaces, err := a.appNamespaces(ctx)
	if err != nil {
		return nil, err
	}
	records, err := a.client.CoreV1().ConfigMaps(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: appLabel})
	if err != nil {
		return nil, fmt.Errorf("listing the apps: %w", err)
	}
	w, err := a.workloads(ctx, metav1.NamespaceAll)
	if err != nil {
		return nil, err
	}
	ingresses, err := a.client.NetworkingV1().Ingresses(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing the apps' ingresses: %w", err)
	}
	var pvcs []corev1.PersistentVolumeClaim
	if len(appNamespaces) > 0 {
		pvcList, err := a.client.CoreV1().PersistentVolumeClaims(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		if err != nil && !apierrors.IsForbidden(err) {
			return nil, fmt.Errorf("listing the apps' volumes: %w", err)
		}
		if err == nil {
			pvcs = pvcList.Items
		}
	}
	return assembleAppStates(appNamespaces, records.Items, w, ingresses.Items, pvcs), nil
}

func assembleAppStates(
	appNamespaces map[string]appSpace,
	records []corev1.ConfigMap,
	w workloads,
	ingresses []networkingv1.Ingress,
	pvcs []corev1.PersistentVolumeClaim,
) []model.AppState {
	whose := owners{appNamespaces, w.controllers}
	byRef := map[model.AppRef]int{}
	apps := make([]model.AppState, 0, len(appNamespaces))
	for _, space := range appNamespaces {
		byRef[space.ref] = len(apps)
		apps = append(apps, model.AppState{Project: space.ref.Project, Environment: space.ref.Environment, Name: space.ref.Name})
	}
	for _, record := range records {
		space, ok := appNamespaces[record.Namespace]
		if !ok || record.Labels[appLabel] != space.ref.Name || !isRecord(record) {
			continue
		}
		s := &apps[byRef[space.ref]]
		if id := record.Data["deploy-id"]; id != "" {
			s.DeployID = id
		}
		for _, entry := range strings.Split(record.Data["objects"], "\n") {
			if claim, ok := strings.CutPrefix(entry, claimKind+"/"); ok {
				appendVolume(&s.Volumes, claim)
			}
		}
	}
	addPodAssets := func(s *model.AppState, pod corev1.PodSpec) {
		for _, v := range pod.Volumes {
			if v.PersistentVolumeClaim != nil {
				appendVolume(&s.Volumes, v.PersistentVolumeClaim.ClaimName)
			}
		}
		for _, c := range pod.Containers {
			if c.Image != "" && !slices.Contains(s.Images, c.Image) {
				s.Images = append(s.Images, c.Image)
			}
		}
	}
	runs := func(o metav1.Object, want, ready int32, pod corev1.PodSpec) {
		i, ok := byRef[whose.of(o)]
		if !ok {
			return
		}
		s := &apps[i]
		s.Want += int(want)
		s.Ready += int(ready)
		if name := o.GetLabels()[containerLabel]; name != "" {
			if !slices.Contains(s.Containers, name) {
				s.Containers = append(s.Containers, name)
			}
		} else {
			for _, c := range pod.Containers {
				if !slices.Contains(s.Containers, c.Name) {
					s.Containers = append(s.Containers, c.Name)
				}
			}
		}
		addPodAssets(s, pod)
	}
	for i := range w.deployments {
		d := &w.deployments[i]
		runs(d, ptr.Deref(d.Spec.Replicas, 1), d.Status.ReadyReplicas, d.Spec.Template.Spec)
	}
	for i := range w.statefulSets {
		d := &w.statefulSets[i]
		runs(d, ptr.Deref(d.Spec.Replicas, 1), d.Status.ReadyReplicas, d.Spec.Template.Spec)
		if idx, ok := byRef[whose.of(d)]; ok {
			for _, tpl := range d.Spec.VolumeClaimTemplates {
				appendVolume(&apps[idx].Volumes, tpl.Name)
			}
		}
	}
	for i := range w.daemonSets {
		d := &w.daemonSets[i]
		runs(d, d.Status.DesiredNumberScheduled, d.Status.NumberReady, d.Spec.Template.Spec)
	}
	for i := range w.cronJobs {
		cj := &w.cronJobs[i]
		idx, ok := byRef[whose.of(cj)]
		if !ok {
			continue
		}
		s := &apps[idx]
		name := cj.Labels[cronLabel]
		if name == "" {
			name = cj.Name
		}
		if !slices.Contains(s.Cron, name) {
			s.Cron = append(s.Cron, name)
		}
		addPodAssets(s, cj.Spec.JobTemplate.Spec.Template.Spec)
	}
	for i := range ingresses {
		ing := &ingresses[i]
		idx, ok := byRef[whose.of(ing)]
		if !ok {
			continue
		}
		s := &apps[idx]
		for _, r := range ing.Spec.Rules {
			if r.Host != "" && !slices.Contains(s.Hosts, r.Host) {
				s.Hosts = append(s.Hosts, r.Host)
			}
		}
	}
	for i := range pvcs {
		pvc := &pvcs[i]
		space, ok := appNamespaces[pvc.Namespace]
		if !ok || pvc.DeletionTimestamp != nil {
			continue
		}
		s := &apps[byRef[space.ref]]
		if !ownedBy(space.ref, pvc) && !slices.Contains(s.Volumes, pvc.Name) {
			continue
		}
		appendVolume(&s.Volumes, pvc.Name)
		scName, explicit := pvcStorageClass(*pvc)
		storage := ""
		if !explicit || scName != "" {
			storage = storageBackendOfClass(scName)
		}
		vs := model.VolumeSpec{
			Name:    pvc.Name,
			Storage: storage,
		}
		if qty, hasQty := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; hasQty {
			vs.SizeRaw = qty.String()
			vs.SizeBytes = qty.Value()
		}
		if !slices.ContainsFunc(s.VolumeSpecs, func(existing model.VolumeSpec) bool { return existing.Name == vs.Name }) {
			s.VolumeSpecs = append(s.VolumeSpecs, vs)
		}
	}
	for i := range apps {
		slices.Sort(apps[i].Containers)
		slices.Sort(apps[i].Cron)
		slices.Sort(apps[i].Volumes)
		slices.SortFunc(apps[i].VolumeSpecs, func(x, y model.VolumeSpec) int { return cmp.Compare(x.Name, y.Name) })
		slices.Sort(apps[i].Hosts)
	}
	slices.SortFunc(apps, func(x, y model.AppState) int { return x.Ref().Compare(y.Ref()) })
	return apps
}

func (b *Backend) Running(ctx context.Context) ([]model.Running, error) {
	running, err := b.running(ctx)
	return running, causeIfEnded(ctx, err)
}

func (b *Backend) running(ctx context.Context) ([]model.Running, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	owners, err := a.owners(ctx)
	if err != nil {
		return nil, err
	}
	var running []model.Running
	opts := metav1.ListOptions{Limit: pageSize}
	for {
		pods, err := a.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("listing pods: %w", err)
		}
		for _, pod := range pods.Items {
			running = append(running, runningIn(pod, owners.of(&pod))...)
		}
		if pods.Continue == "" {
			break
		}
		opts.Continue = pods.Continue
	}
	slices.SortFunc(running, func(a, b model.Running) int {
		return cmp.Or(a.Ref().Compare(b.Ref()), cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.Container, b.Container))
	})
	return running, nil
}

type owners struct {
	apps        map[string]appSpace
	controllers controllers
}

func (a *api) owners(ctx context.Context) (owners, error) {
	apps, err := a.appNamespaces(ctx)
	if err != nil {
		return owners{}, err
	}
	controllers, err := a.controllers(ctx, metav1.NamespaceAll)
	return owners{apps, controllers}, err
}

func (o owners) of(obj metav1.Object) model.AppRef {
	space, ok := o.apps[obj.GetNamespace()]
	if !ok {
		return model.AppRef{}
	}
	if appOf(o.controllers.top(obj)) != space.ref.Name {
		return model.AppRef{}
	}
	return space.ref
}

func runningIn(pod corev1.Pod, app model.AppRef) []model.Running {
	images := map[string]string{}
	for _, c := range pod.Spec.InitContainers {
		images[c.Name] = c.Image
	}
	for _, c := range pod.Spec.Containers {
		images[c.Name] = c.Image
	}
	for _, c := range pod.Spec.EphemeralContainers {
		images[c.Name] = c.Image
	}
	var running []model.Running
	for _, s := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses, pod.Status.EphemeralContainerStatuses) {
		if s.State.Running == nil {
			continue
		}
		running = append(running, model.Running{
			Project:     app.Project,
			Environment: app.Environment,
			App:         app.Name,
			Instance:    pod.Name,
			Container:   s.Name,
			Image:       images[s.Name],
			ID:          pod.Namespace + "/" + pod.Name + "/" + s.Name,
			Started:     s.State.Running.StartedAt.Time,
		})
	}
	return running
}

const pageSize = 500

func (b *Backend) Nodes(ctx context.Context) ([]model.NodeState, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	nodes, err := b.nodes(ctx)
	return nodes, causeIfEnded(ctx, err)
}

func appendVolume(vols *[]string, claim string) {
	if claim == "" {
		return
	}
	if !slices.Contains(*vols, claim) {
		*vols = append(*vols, claim)
	}
}

func (b *Backend) nodes(ctx context.Context) ([]model.NodeState, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	list, err := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing nodes: %w", err)
	}
	nodes := make([]model.NodeState, 0, len(list.Items))
	for _, n := range list.Items {
		nodes = append(nodes, nodeStateOf(n))
	}
	slices.SortFunc(nodes, func(x, y model.NodeState) int { return cmp.Compare(x.Name, y.Name) })
	return nodes, nil
}

func nodeStateOf(n corev1.Node) model.NodeState {
	s := model.NodeState{
		Name:         n.Name,
		Architecture: n.Status.NodeInfo.Architecture,
		Version:      n.Status.NodeInfo.KubeletVersion,
		MemoryMiB:    int(n.Status.Capacity.Memory().Value() >> 20),
		ControlPlane: n.Labels[controlPlaneRoleLabel] == "true",
		Cordoned:     n.Spec.Unschedulable,
	}
	for _, addr := range n.Status.Addresses {
		switch addr.Type {
		case corev1.NodeInternalIP:
			if s.Address == "" {
				s.Address = addr.Address
			}
		case corev1.NodeExternalIP:
			if s.PublicAddress == "" {
				if parsed, err := netip.ParseAddr(addr.Address); err == nil {
					if u := parsed.Unmap(); public(u) {
						s.PublicAddress = u.String()
					}
				}
			}
		}
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			s.Readiness = model.NodeNotReady
			if c.Status == corev1.ConditionTrue {
				s.Readiness = model.NodeReady
			}
			break
		}
	}
	return s
}
