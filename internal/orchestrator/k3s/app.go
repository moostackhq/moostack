package k3s

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
	claimKind         = "PersistentVolumeClaim"
	projectLabel      = "moostack.dev/project"
	environmentLabel  = "moostack.dev/environment"
	appLabel          = "moostack.dev/app"
	containerLabel    = "moostack.dev/container"
	secretsAnnotation = "moostack.dev/secrets"
	preStart          = "pre-start"
	cronLabel         = "moostack.dev/cron"
	volumeRequest     = "1Gi"
	gracePeriod       = 30
	defaultHostLabel  = "moostack.dev/default-host"
	solverLabel       = "acme.cert-manager.io/http01-solver"
)

const (
	maxName    = 63
	podSuffix  = len("-") + 5
	hashSuffix = len("-") + 10
	timeSuffix = len("-") + 10
	maxObject  = maxName - hashSuffix - podSuffix
	maxCronJob = maxName - timeSuffix - podSuffix
)

var ownNamespaces = []string{"default", "cert-manager"}

func ownNamespace(name string) bool {
	return strings.HasPrefix(name, "kube-") || slices.Contains(ownNamespaces, name)
}

func namespaceOf(project, environment string) string { return project + "-" + environment }

func namespaceLabels(project, environment string) map[string]string {
	return map[string]string{projectLabel: project, environmentLabel: environment}
}

func objectOf(app, container string) string { return app + "-" + container }

func secretOf(app string) string { return app + ".secrets" }
func recordOf(app string) string { return app + ".objects" }

func tlsSecret(app, container string) string { return objectOf(app, container) + "-tls" }

func defaultHostName(app, container string) string {
	return objectOf(app, container) + ".default-host"
}

func defaultHostSecret(app, container string) string {
	return objectOf(app, container) + ".default-host-tls"
}

func claimOf(app, container, volume string) string {
	return objectOf(app, container) + "-" + volume
}

func cronJobOf(app, container, cron string) string {
	return objectOf(app, container) + "-" + cron
}

func appOf(o metav1.Object) string { return o.GetLabels()[appLabel] }

func ownedBy(app model.AppRef, o metav1.Object) bool { return appOf(o) == app.Name }

const maxLineage = 8

type lineage struct {
	a         *api
	ctx       context.Context
	namespace string
	known     map[types.UID]origin
	sets      []appsv1.StatefulSet
	err       error
}

func (a *api) lineage(ctx context.Context, namespace string) *lineage {
	return &lineage{a: a, ctx: ctx, namespace: namespace, known: map[types.UID]origin{}}
}

type origin struct {
	app   string
	reads int
}

func (l *lineage) of(o metav1.Object) string {
	var passed []types.UID
	app := ""
	ended, reads := false, 0
	for read := 0; !ended; read++ {
		reads = read
		if app = appOf(o); app != "" {
			ended = true
			break
		}
		owner := metav1.GetControllerOf(o)
		if owner == nil {
			ended = true
			break
		}
		if read == maxLineage {
			break
		}
		if known, ok := l.known[owner.UID]; ok {
			reads = read + 1 + known.reads
			app, ended = known.app, reads <= maxLineage
			break
		}
		version, _ := schema.ParseGroupVersion(owner.APIVersion)
		mapping, err := l.a.mapping(l.ctx, schema.GroupKind{Group: version.Group, Kind: owner.Kind})
		if meta.IsNoMatchError(err) {
			ended = true
			break
		}
		if err != nil {
			l.err = cmp.Or(l.err, err)
			return ""
		}
		if mapping.Scope.Name() != meta.RESTScopeNameNamespace {
			ended = true
			break
		}
		live, err := l.a.dynamic.Resource(mapping.Resource).Namespace(l.namespace).Get(l.ctx, owner.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) || err == nil && live.GetUID() != owner.UID {
			ended = true
			break
		}
		if err != nil {
			l.err = cmp.Or(l.err, fmt.Errorf("reading %s/%s: %w", strings.ToLower(owner.Kind), owner.Name, err))
			return ""
		}
		passed = append(passed, owner.UID)
		o = live
	}
	if !ended {
		return ""
	}
	for n, uid := range passed {
		l.known[uid] = origin{app, reads - n - 1}
	}
	return app
}

func (l *lineage) is(app model.AppRef, o metav1.Object) bool {
	return l.of(o) == app.Name
}

type environment struct {
	project, name string
}

func (a *api) environments(ctx context.Context) (map[string]environment, error) {
	list, err := a.client.CoreV1().Namespaces().List(ctx, metav1.ListOptions{LabelSelector: projectLabel + "," + environmentLabel})
	if err != nil {
		return nil, fmt.Errorf("listing the environments: %w", err)
	}
	out := map[string]environment{}
	for _, ns := range list.Items {
		e := environment{ns.Labels[projectLabel], ns.Labels[environmentLabel]}
		if namespaceOf(e.project, e.name) == ns.Name && !ownNamespace(ns.Name) {
			out[ns.Name] = e
		}
	}
	return out, nil
}

type controllers map[types.UID]metav1.Object

type workloads struct {
	controllers  controllers
	deployments  []appsv1.Deployment
	statefulSets []appsv1.StatefulSet
	daemonSets   []appsv1.DaemonSet
}

func (a *api) workloads(ctx context.Context, namespace string) (workloads, error) {
	all := metav1.ListOptions{}
	out := controllers{}
	deployments, err := a.client.AppsV1().Deployments(namespace).List(ctx, all)
	if err != nil {
		return workloads{}, fmt.Errorf("listing the deployments: %w", err)
	}
	for i := range deployments.Items {
		out[deployments.Items[i].UID] = &deployments.Items[i]
	}
	replicaSets, err := a.client.AppsV1().ReplicaSets(namespace).List(ctx, all)
	if err != nil {
		return workloads{}, fmt.Errorf("listing the replicasets: %w", err)
	}
	for i := range replicaSets.Items {
		out[replicaSets.Items[i].UID] = &replicaSets.Items[i]
	}
	statefulSets, err := a.client.AppsV1().StatefulSets(namespace).List(ctx, all)
	if err != nil {
		return workloads{}, fmt.Errorf("listing the statefulsets: %w", err)
	}
	for i := range statefulSets.Items {
		out[statefulSets.Items[i].UID] = &statefulSets.Items[i]
	}
	daemonSets, err := a.client.AppsV1().DaemonSets(namespace).List(ctx, all)
	if err != nil {
		return workloads{}, fmt.Errorf("listing the daemonsets: %w", err)
	}
	for i := range daemonSets.Items {
		out[daemonSets.Items[i].UID] = &daemonSets.Items[i]
	}
	cronJobs, err := a.client.BatchV1().CronJobs(namespace).List(ctx, all)
	if err != nil {
		return workloads{}, fmt.Errorf("listing the cronjobs: %w", err)
	}
	for i := range cronJobs.Items {
		out[cronJobs.Items[i].UID] = &cronJobs.Items[i]
	}
	jobs, err := a.client.BatchV1().Jobs(namespace).List(ctx, all)
	if err != nil {
		return workloads{}, fmt.Errorf("listing the jobs: %w", err)
	}
	for i := range jobs.Items {
		out[jobs.Items[i].UID] = &jobs.Items[i]
	}
	replicationControllers, err := a.client.CoreV1().ReplicationControllers(namespace).List(ctx, all)
	if err != nil {
		return workloads{}, fmt.Errorf("listing the replicationcontrollers: %w", err)
	}
	for i := range replicationControllers.Items {
		out[replicationControllers.Items[i].UID] = &replicationControllers.Items[i]
	}
	return workloads{
		controllers:  out,
		deployments:  deployments.Items,
		statefulSets: statefulSets.Items,
		daemonSets:   daemonSets.Items,
	}, nil
}

func (a *api) controllers(ctx context.Context, namespace string) (controllers, error) {
	w, err := a.workloads(ctx, namespace)
	return w.controllers, err
}

func (c controllers) top(o metav1.Object) metav1.Object {
	var seen map[types.UID]bool
	for {
		owner := metav1.GetControllerOf(o)
		if owner == nil || owner.UID == "" {
			return o
		}
		if owner.UID == o.GetUID() {
			return &metav1.ObjectMeta{}
		}
		above, ok := c[owner.UID]
		if !ok || above.GetNamespace() != o.GetNamespace() {
			return o
		}
		if seen == nil {
			seen = map[types.UID]bool{}
			if uid := o.GetUID(); uid != "" {
				seen[uid] = true
			}
		}
		if seen[above.GetUID()] {
			return &metav1.ObjectMeta{}
		}
		seen[above.GetUID()] = true
		o = above
	}
}

func (a *api) podsOf(ctx context.Context, app model.AppRef) ([]corev1.Pod, error) {
	ns := namespaceOf(app.Project, app.Environment)
	c, err := a.controllers(ctx, ns)
	if err != nil {
		return nil, err
	}
	list, err := a.client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing %s's pods: %w", app.Name, err)
	}
	whose := a.lineage(ctx, ns)
	var pods []corev1.Pod
	for i := range list.Items {
		if whose.is(app, c.top(&list.Items[i])) {
			pods = append(pods, list.Items[i])
		}
	}
	if whose.err != nil {
		return nil, whose.err
	}
	slices.SortFunc(pods, func(x, y corev1.Pod) int { return cmp.Compare(x.Name, y.Name) })
	return pods, nil
}

func (b *Backend) Check(app model.App) error {
	_, err := objectsOf(app)
	return err
}

func checkNames(app model.App) error {
	for _, part := range []struct{ key, name string }{{"project", app.Project}, {"environment", app.Environment}, {"name", app.Name}} {
		if part.name == "" {
			return fmt.Errorf("the app has no %s", part.key)
		}
		if problems := validation.IsDNS1123Label(part.name); len(problems) > 0 {
			return fmt.Errorf("%s: %q: %s", part.key, part.name, strings.Join(problems, "; "))
		}
	}
	ns := namespaceOf(app.Project, app.Environment)
	if ownNamespace(ns) {
		return fmt.Errorf("project and environment: %q is a namespace of the cluster's own", ns)
	}
	if len(ns) > maxName {
		return fmt.Errorf("project and environment: %s, their namespace's name, is longer than %d characters; shorten the project's name or the environment's", ns, maxName)
	}
	for _, c := range app.Containers {
		if problems := validation.IsDNS1035Label(c.Name); len(problems) > 0 {
			return fmt.Errorf("containers: %q: %s", c.Name, strings.Join(problems, "; "))
		}
		if name := objectOf(app.Name, c.Name); len(name) > maxObject {
			return fmt.Errorf("containers: %s: %s is longer than %d characters; shorten the app's name or the container's", c.Name, name, maxObject)
		}
	}
	if err := orchestrator.CheckDefaultHosts(app); err != nil {
		return err
	}
	var claims, cronJobs []string
	for i, c := range app.Containers {
		for _, v := range c.Volumes {
			if problems := validation.IsDNS1035Label(v.Name); len(problems) > 0 {
				return fmt.Errorf("containers: %s: volumes: %q: %s", c.Name, v.Name, strings.Join(problems, "; "))
			}
			claim := claimOf(app.Name, c.Name, v.Name)
			if slices.Contains(claims, claim) {
				return fmt.Errorf("containers: %s: volumes: %s: another volume is %s on the cluster too; rename one", c.Name, v.Name, claim)
			}
			claims = append(claims, claim)
		}
		for _, cron := range c.Cron {
			name := cronJobOf(app.Name, c.Name, cron.Name)
			if problems := validation.IsDNS1035Label(cron.Name); len(problems) > 0 {
				return fmt.Errorf("containers: %s: cron: %q: %s", c.Name, cron.Name, strings.Join(problems, "; "))
			}
			if len(name) > maxCronJob {
				return fmt.Errorf("containers: %s: cron: %s: %s is longer than %d characters; shorten a name", c.Name, cron.Name, name, maxCronJob)
			}
			if slices.Contains(cronJobs, name) {
				return fmt.Errorf("containers: %s: cron: %s: another scheduled command is %s on the cluster too; rename one", c.Name, cron.Name, name)
			}
			cronJobs = append(cronJobs, name)
		}
		if c.PreStart != nil && c.Name == preStart {
			return fmt.Errorf("containers: %s: its command before the start is named so on the cluster; name the container otherwise", c.Name)
		}
		if slices.ContainsFunc(app.Containers[:i], func(other model.Container) bool { return other.Name == c.Name }) {
			return fmt.Errorf("containers: %s is the name of two containers", c.Name)
		}
		if name := objectOf(app.Name, c.Name); len(validation.IsDNS1035Label(name)) > 0 {
			return fmt.Errorf("containers: %s: %q, its name on the cluster: %s", c.Name, name, strings.Join(validation.IsDNS1035Label(name), "; "))
		}
		for variable, v := range c.Env {
			if problems := validation.IsEnvVarName(variable); len(problems) > 0 {
				return fmt.Errorf("containers: %s: env: %q: %s", c.Name, variable, strings.Join(problems, "; "))
			}
			if _, ok := app.Secrets[v.Secret]; v.Secret != "" && !ok {
				return fmt.Errorf("containers: %s: env: %s: the app has no secret %q", c.Name, variable, v.Secret)
			}
		}
	}
	return nil
}

type objects struct {
	namespace, own string
}

func objectsOf(app model.App) (objects, error) {
	if err := checkNames(app); err != nil {
		return objects{}, err
	}
	if len(app.Containers) == 0 {
		return objects{}, errors.New("the app has no containers")
	}
	var space, own strings.Builder
	writeDoc(&space, map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]any{"name": namespace(app), "labels": namespaceLabels(app.Project, app.Environment)},
	})
	if len(app.Secrets) > 0 {
		writeDoc(&own, secret(app))
	}
	for _, c := range app.Containers {
		for _, d := range containerObjects(app, c) {
			writeDoc(&own, d)
		}
	}
	return objects{namespace: space.String(), own: own.String()}, nil
}

func writeDoc(b *strings.Builder, v any) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(quoteTabNewlines(v)); err != nil {
		panic(err)
	}
	if err := enc.Close(); err != nil {
		panic(err)
	}
	b.WriteString("---\n")
	b.Write(buf.Bytes())
}

func needsQuotedYAMLString(s string) bool {
	return utf8.ValidString(s) && strings.Contains(s, "\t") && strings.Contains(s, "\n")
}

func yamlScalar(s string, quoteMerge bool) *yaml.Node {
	if (quoteMerge && s == "<<") || needsQuotedYAMLString(s) {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Style: yaml.DoubleQuotedStyle, Value: s}
	}
	var n yaml.Node
	if err := n.Encode(s); err != nil {
		panic(err)
	}
	return &n
}

func quoteTabNewlines(v any) any {
	switch x := v.(type) {
	case string:
		if needsQuotedYAMLString(x) {
			return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Style: yaml.DoubleQuotedStyle, Value: x}
		}
		return x
	case []string:
		out := make([]any, len(x))
		for i, s := range x {
			out[i] = quoteTabNewlines(s)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = quoteTabNewlines(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = quoteTabNewlines(val)
		}
		return out
	case map[string]string:
		quoteKey := false
		for k := range x {
			if k == "<<" || needsQuotedYAMLString(k) {
				quoteKey = true
				break
			}
		}
		if !quoteKey {
			out := make(map[string]any, len(x))
			for k, val := range x {
				out[k] = quoteTabNewlines(val)
			}
			return out
		}
		m := &yaml.Node{Kind: yaml.MappingNode}
		for _, k := range slices.Sorted(maps.Keys(x)) {
			m.Content = append(m.Content, yamlScalar(k, true), yamlScalar(x[k], false))
		}
		return m
	default:
		return v
	}
}

func namespace(app model.App) string { return namespaceOf(app.Project, app.Environment) }

func appLabels(app model.App) map[string]string { return map[string]string{appLabel: app.Name} }

func secret(app model.App) any {
	data := map[string]string{}
	for name, value := range app.Secrets {
		data[name] = base64.StdEncoding.EncodeToString([]byte(value))
	}
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   map[string]any{"name": secretOf(app.Name), "namespace": namespace(app), "labels": appLabels(app)},
		"type":       "Opaque",
		"data":       data,
	}
}

func secretsHash(app model.App, c model.Container) string {
	var names []string
	for _, v := range c.Env {
		if v.Secret != "" && !slices.Contains(names, v.Secret) {
			names = append(names, v.Secret)
		}
	}
	if len(names) == 0 {
		return ""
	}
	slices.Sort(names)
	h := sha256.New()
	for _, name := range names {
		fmt.Fprintf(h, "%s=%q\n", name, app.Secrets[name])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func env(app model.App, c model.Container) []any {
	var out []any
	for _, variable := range slices.Sorted(maps.Keys(c.Env)) {
		v := c.Env[variable]
		if v.Secret == "" {
			out = append(out, map[string]any{"name": variable, "value": v.Value})
			continue
		}
		out = append(out, map[string]any{"name": variable, "valueFrom": map[string]any{
			"secretKeyRef": map[string]any{"name": secretOf(app.Name), "key": v.Secret},
		}})
	}
	return out
}

func containerObjects(app model.App, c model.Container) []any {
	labels := appLabels(app)
	labels[containerLabel] = c.Name
	name := objectOf(app.Name, c.Name)
	named := func(name string) map[string]any {
		return map[string]any{"name": name, "namespace": namespace(app), "labels": labels}
	}
	meta := func() map[string]any { return named(name) }
	var docs, mounts, volumes []any
	for _, v := range c.Volumes {
		docs = append(docs, map[string]any{
			"apiVersion": "v1",
			"kind":       "PersistentVolumeClaim",
			"metadata":   named(claimOf(app.Name, c.Name, v.Name)),
			"spec": map[string]any{
				"accessModes": []string{"ReadWriteOnce"},
				"resources":   map[string]any{"requests": map[string]any{"storage": volumeRequest}},
			},
		})
		mounts = append(mounts, map[string]any{"name": v.Name, "mountPath": v.Path})
		volumes = append(volumes, map[string]any{"name": v.Name, "persistentVolumeClaim": map[string]any{"claimName": claimOf(app.Name, c.Name, v.Name)}})
	}
	runs := func(name string) map[string]any {
		out := map[string]any{"name": name, "image": c.Image}
		if e := env(app, c); len(e) > 0 {
			out["env"] = e
		}
		if len(mounts) > 0 {
			out["volumeMounts"] = mounts
		}
		return out
	}
	command := func(name string, run model.Command) map[string]any {
		out := runs(name)
		out["command"] = run.Command
		if run.User != nil {
			user := map[string]any{"runAsUser": run.User.ID}
			if run.User.Group != nil {
				user["runAsGroup"] = *run.User.Group
			}
			out["securityContext"] = user
		}
		return out
	}
	container := runs(c.Name)
	if len(c.Command) > 0 {
		container["command"] = c.Command
	}
	if c.Port != 0 {
		container["ports"] = []any{map[string]any{"containerPort": c.Port}}
	}
	if probe := readiness(c); probe != nil {
		probe["periodSeconds"] = 2
		container["readinessProbe"] = probe
	}
	pod := map[string]any{"enableServiceLinks": false, "containers": []any{container}}
	if c.StopDelay > 0 {
		container["lifecycle"] = map[string]any{"preStop": map[string]any{"sleep": map[string]any{"seconds": c.StopDelay}}}
		pod["terminationGracePeriodSeconds"] = c.StopDelay + gracePeriod
	}
	if c.PreStart != nil {
		pod["initContainers"] = []any{command(preStart, *c.PreStart)}
	}
	if len(volumes) > 0 {
		pod["volumes"] = volumes
	}
	podMeta := map[string]any{"labels": labels}
	if hash := secretsHash(app, c); hash != "" {
		podMeta["annotations"] = map[string]string{secretsAnnotation: hash}
	}
	strategy := map[string]any{"rollingUpdate": map[string]any{"maxUnavailable": 0, "maxSurge": 1}}
	if len(c.Volumes) > 0 && !c.Rolling {
		strategy = map[string]any{"type": "Recreate"}
	}
	docs = append(docs, map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   meta(),
		"spec": map[string]any{
			"replicas": c.Replicas,
			"selector": map[string]any{"matchLabels": labels},
			"strategy": strategy,
			"template": map[string]any{
				"metadata": podMeta,
				"spec":     pod,
			},
		},
	})
	for _, cron := range c.Cron {
		run := map[string]any{"restartPolicy": "Never", "enableServiceLinks": false, "containers": []any{command(cron.Name, cron.Command)}}
		if len(volumes) > 0 {
			run["volumes"] = volumes
		}
		ran := maps.Clone(labels)
		delete(ran, containerLabel)
		ran[cronLabel] = cron.Name
		docs = append(docs, map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "CronJob",
			"metadata":   named(cronJobOf(app.Name, c.Name, cron.Name)),
			"spec": map[string]any{
				"schedule":          cron.Schedule,
				"concurrencyPolicy": "Forbid",
				"jobTemplate": map[string]any{"spec": map[string]any{"template": map[string]any{
					"metadata": map[string]any{"labels": ran},
					"spec":     run,
				}}},
			},
		})
	}
	if c.Port == 0 {
		return docs
	}
	service := meta()
	if c.DefaultHost {
		marked := maps.Clone(labels)
		marked[defaultHostLabel] = "true"
		service["labels"] = marked
	}
	docs = append(docs, map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata":   service,
		"spec": map[string]any{
			"selector": labels,
			"ports":    []any{map[string]any{"port": c.Port, "targetPort": c.Port}},
		},
	})
	if c.Host != "" {
		docs = append(docs, ingress(namespace(app), app.Name, c.Name, c.Port, name, c.Host, tlsSecret(app.Name, c.Name)))
	}
	if host := app.DefaultHost(c); host != "" {
		docs = append(docs, defaultHostIngress(namespace(app), app.Name, c.Name, c.Port, host))
	}
	return docs
}

func ingress(namespace, app, container string, port int, name, host, secret string) map[string]any {
	return map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "Ingress",
		"metadata": map[string]any{
			"name":        name,
			"namespace":   namespace,
			"labels":      map[string]string{appLabel: app, containerLabel: container},
			"annotations": map[string]string{"cert-manager.io/cluster-issuer": issuer},
		},
		"spec": map[string]any{
			"ingressClassName": "traefik",
			"tls":              []any{map[string]any{"hosts": []string{host}, "secretName": secret}},
			"rules": []any{map[string]any{
				"host": host,
				"http": map[string]any{"paths": []any{map[string]any{
					"path":     "/",
					"pathType": "Prefix",
					"backend":  map[string]any{"service": map[string]any{"name": objectOf(app, container), "port": map[string]any{"number": port}}},
				}}},
			}},
		},
	}
}

func defaultHostIngress(namespace, app, container string, port int, host string) map[string]any {
	return ingress(namespace, app, container, port, defaultHostName(app, container), host, defaultHostSecret(app, container))
}

func readiness(c model.Container) map[string]any {
	switch h := c.Healthcheck; {
	case h != nil && h.Path != "":
		get := map[string]any{"path": h.Path, "port": c.Port}
		if c.Host != "" {
			get["httpHeaders"] = []any{map[string]any{"name": "Host", "value": c.Host}}
		}
		return map[string]any{"httpGet": get}
	case h != nil:
		return map[string]any{"exec": map[string]any{"command": h.Command}}
	case c.Port != 0:
		return map[string]any{"tcpSocket": map[string]any{"port": c.Port}}
	}
	return nil
}
