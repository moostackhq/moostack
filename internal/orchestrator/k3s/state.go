package k3s

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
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
	found, err := a.environments(ctx)
	if err != nil {
		return nil, err
	}
	envs := make([]model.EnvironmentRef, 0, len(found))
	for _, e := range found {
		envs = append(envs, model.EnvironmentRef{Project: e.project, Name: e.name})
	}
	slices.SortFunc(envs, model.EnvironmentRef.Compare)
	return envs, nil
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
	all := metav1.ListOptions{}
	environments, err := a.environments(ctx)
	if err != nil {
		return nil, err
	}
	records, err := a.client.CoreV1().ConfigMaps(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: appLabel})
	if err != nil {
		return nil, fmt.Errorf("listing the apps: %w", err)
	}
	deployments, err := a.client.AppsV1().Deployments(metav1.NamespaceAll).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the apps' deployments: %w", err)
	}
	statefulSets, err := a.client.AppsV1().StatefulSets(metav1.NamespaceAll).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the apps' statefulsets: %w", err)
	}
	daemonSets, err := a.client.AppsV1().DaemonSets(metav1.NamespaceAll).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the apps' daemonsets: %w", err)
	}
	ingresses, err := a.client.NetworkingV1().Ingresses(metav1.NamespaceAll).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the apps' ingresses: %w", err)
	}
	var apps []model.AppState
	lineages := map[string]*lineage{}
	for _, record := range records.Items {
		e, ok := environments[record.Namespace]
		s := model.AppState{Project: e.project, Environment: e.name, Name: record.Labels[appLabel]}
		if !ok || !isRecord(record) {
			continue
		}
		whose := lineages[record.Namespace]
		if whose == nil {
			whose = a.lineage(ctx, record.Namespace)
			lineages[record.Namespace] = whose
		}
		runs := func(o metav1.Object, want, ready int32, pod corev1.PodSpec) {
			if o.GetNamespace() != record.Namespace || !whose.is(s.Ref(), o) {
				return
			}
			s.Want += int(want)
			s.Ready += int(ready)
			for _, c := range pod.Containers {
				if !slices.Contains(s.Images, c.Image) {
					s.Images = append(s.Images, c.Image)
				}
			}
		}
		for _, d := range deployments.Items {
			runs(&d, ptr.Deref(d.Spec.Replicas, 1), d.Status.ReadyReplicas, d.Spec.Template.Spec)
		}
		for _, d := range statefulSets.Items {
			runs(&d, ptr.Deref(d.Spec.Replicas, 1), d.Status.ReadyReplicas, d.Spec.Template.Spec)
		}
		for _, d := range daemonSets.Items {
			runs(&d, d.Status.DesiredNumberScheduled, d.Status.NumberReady, d.Spec.Template.Spec)
		}
		for _, i := range ingresses.Items {
			if i.Namespace != record.Namespace || !whose.is(s.Ref(), &i) {
				continue
			}
			for _, r := range i.Spec.Rules {
				if r.Host != "" && !slices.Contains(s.Hosts, r.Host) {
					s.Hosts = append(s.Hosts, r.Host)
				}
			}
		}
		if whose.err != nil {
			return nil, whose.err
		}
		apps = append(apps, s)
	}
	slices.SortFunc(apps, func(x, y model.AppState) int { return x.Ref().Compare(y.Ref()) })
	return apps, nil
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
	environments map[string]environment
	controllers  controllers
}

func (a *api) owners(ctx context.Context) (owners, error) {
	environments, err := a.environments(ctx)
	if err != nil {
		return owners{}, err
	}
	controllers, err := a.controllers(ctx, metav1.NamespaceAll)
	return owners{environments, controllers}, err
}

func (o owners) of(pod *corev1.Pod) model.AppRef {
	e, ok := o.environments[pod.Namespace]
	if !ok {
		return model.AppRef{}
	}
	name := appOf(o.controllers.top(pod))
	if name == "" {
		return model.AppRef{}
	}
	return model.AppRef{Project: e.project, Environment: e.name, Name: name}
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

func (b *Backend) nodes(ctx context.Context) ([]model.NodeState, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	list, err := a.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing nodes: %w", err)
	}
	var nodes []model.NodeState
	for _, n := range list.Items {
		s := model.NodeState{
			Name:         n.Name,
			Architecture: n.Status.NodeInfo.Architecture,
			Version:      n.Status.NodeInfo.KubeletVersion,
			MemoryMiB:    int(n.Status.Capacity.Memory().Value() >> 20),
			ControlPlane: n.Labels["node-role.kubernetes.io/control-plane"] == "true",
			Ready:        "?",
		}
		for _, addr := range n.Status.Addresses {
			if addr.Type == corev1.NodeInternalIP {
				s.Address = addr.Address
				break
			}
		}
		for _, c := range n.Status.Conditions {
			if c.Type == corev1.NodeReady {
				s.Ready = "no"
				if c.Status == corev1.ConditionTrue {
					s.Ready = "yes"
				}
			}
		}
		if n.Spec.Unschedulable {
			s.Ready += ", cordoned"
		}
		nodes = append(nodes, s)
	}
	slices.SortFunc(nodes, func(x, y model.NodeState) int { return cmp.Compare(x.Name, y.Name) })
	return nodes, nil
}
