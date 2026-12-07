package k3s

import (
	"archive/tar"
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	stdpath "path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"gopkg.in/yaml.v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/validation/path"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

var imageVar = regexp.MustCompile(`\$\{image:([^}]*)\}`)

const (
	claimKind                  = "PersistentVolumeClaim"
	projectLabel               = "moostack.dev/project"
	environmentLabel           = "moostack.dev/environment"
	appLabel                   = "moostack.dev/app"
	releaseAnnotation          = "meta.helm.sh/release-name"
	releaseNamespaceAnnotation = "meta.helm.sh/release-namespace"
	containerLabel             = "moostack.dev/container"
	secretsAnnotation          = "moostack.dev/secrets"
	preStart                   = "pre-start"
	cronLabel                  = "moostack.dev/cron"
	volumeRequest              = "1Gi"
	gracePeriod                = 30
	chartNamespace             = "kube-system"
	defaultHostLabel           = "moostack.dev/default-host"
	solverLabel                = "acme.cert-manager.io/http01-solver"
)

const (
	maxName    = 63
	podSuffix  = len("-") + 5
	hashSuffix = len("-") + 10
	timeSuffix = len("-") + 10
	maxObject  = maxName - hashSuffix - podSuffix
	maxCronJob = maxName - timeSuffix - podSuffix
	maxChart   = maxName - len("helm-install-") - podSuffix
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

func chartName(app model.AppRef) string {
	return namespaceOf(app.Project, app.Environment) + "-" + app.Name
}

func chartJob(app model.AppRef) string { return "helm-install-" + chartName(app) }

func chartLabels(app model.AppRef) map[string]string {
	l := namespaceLabels(app.Project, app.Environment)
	l[appLabel] = app.Name
	return l
}

func chartSelector(app model.AppRef) string {
	return labels.SelectorFromSet(chartLabels(app)).String()
}

func appOf(namespace string, o metav1.Object) string {
	if name := o.GetLabels()[appLabel]; name != "" {
		return name
	}
	return releaseApp(namespace, o)
}

func releaseApp(namespace string, o metav1.Object) string {
	name, charted := strings.CutPrefix(o.GetAnnotations()[releaseAnnotation], namespace+"-")
	if !charted || o.GetAnnotations()[releaseNamespaceAnnotation] != namespace {
		return ""
	}
	return name
}

func ownedBy(app model.AppRef, o metav1.Object) bool {
	return appOf(namespaceOf(app.Project, app.Environment), o) == app.Name
}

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
	app, release string
	reads        int
}

func (l *lineage) of(o metav1.Object) (app, release string) {
	var passed []types.UID
	clusterWide, ended, reads := false, false, 0
	for read := 0; !ended; read++ {
		reads = read
		if app = appOf(l.namespace, o); clusterWide {
			app = releaseApp(l.namespace, o)
		}
		if release = o.GetAnnotations()[releaseAnnotation]; app != "" || release != "" {
			if app != "" {
				release = ""
			}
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
			app, release, ended = known.app, known.release, reads <= maxLineage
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
			return "", ""
		}
		clusterWide = mapping.Scope.Name() != meta.RESTScopeNameNamespace
		var above dynamic.ResourceInterface = l.a.dynamic.Resource(mapping.Resource)
		if !clusterWide {
			above = l.a.dynamic.Resource(mapping.Resource).Namespace(l.namespace)
		}
		live, err := above.Get(l.ctx, owner.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) || err == nil && live.GetUID() != owner.UID {
			ended = true
			break
		}
		if err != nil {
			l.err = cmp.Or(l.err, fmt.Errorf("reading %s/%s: %w", strings.ToLower(owner.Kind), owner.Name, err))
			return "", ""
		}
		passed = append(passed, owner.UID)
		o = live
	}
	if !ended {
		return "", ""
	}
	for n, uid := range passed {
		l.known[uid] = origin{app, release, reads - n - 1}
	}
	return app, release
}

func (l *lineage) is(app model.AppRef, o metav1.Object) bool {
	name, _ := l.of(o)
	return name == app.Name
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

func (a *api) controllers(ctx context.Context, namespace string) (controllers, error) {
	all := metav1.ListOptions{}
	out := controllers{}
	deployments, err := a.client.AppsV1().Deployments(namespace).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the deployments: %w", err)
	}
	for i := range deployments.Items {
		out[deployments.Items[i].UID] = &deployments.Items[i]
	}
	replicaSets, err := a.client.AppsV1().ReplicaSets(namespace).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the replicasets: %w", err)
	}
	for i := range replicaSets.Items {
		out[replicaSets.Items[i].UID] = &replicaSets.Items[i]
	}
	statefulSets, err := a.client.AppsV1().StatefulSets(namespace).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the statefulsets: %w", err)
	}
	for i := range statefulSets.Items {
		out[statefulSets.Items[i].UID] = &statefulSets.Items[i]
	}
	daemonSets, err := a.client.AppsV1().DaemonSets(namespace).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the daemonsets: %w", err)
	}
	for i := range daemonSets.Items {
		out[daemonSets.Items[i].UID] = &daemonSets.Items[i]
	}
	cronJobs, err := a.client.BatchV1().CronJobs(namespace).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the cronjobs: %w", err)
	}
	for i := range cronJobs.Items {
		out[cronJobs.Items[i].UID] = &cronJobs.Items[i]
	}
	jobs, err := a.client.BatchV1().Jobs(namespace).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the jobs: %w", err)
	}
	for i := range jobs.Items {
		out[jobs.Items[i].UID] = &jobs.Items[i]
	}
	replicationControllers, err := a.client.CoreV1().ReplicationControllers(namespace).List(ctx, all)
	if err != nil {
		return nil, fmt.Errorf("listing the replicationcontrollers: %w", err)
	}
	for i := range replicationControllers.Items {
		out[replicationControllers.Items[i].UID] = &replicationControllers.Items[i]
	}
	return out, nil
}

func (c controllers) top(o metav1.Object) metav1.Object {
	for range len(c) + 1 {
		owner := metav1.GetControllerOf(o)
		if owner == nil {
			break
		}
		above, ok := c[owner.UID]
		if !ok {
			break
		}
		o = above
	}
	return o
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
	if name := chartName(app.Ref()); app.Chart != "" && len(name) > maxChart {
		return fmt.Errorf("chart: its name on the cluster, %s, is longer than %d characters; shorten the project's name, the environment's or the app's", name, maxChart)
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
	cluster, own string
}

func objectsOf(app model.App) (objects, error) {
	if err := checkNames(app); err != nil {
		return objects{}, err
	}
	var cluster, own strings.Builder
	writeDoc(&cluster, map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]any{"name": namespace(app), "labels": namespaceLabels(app.Project, app.Environment)},
	})
	if len(app.Secrets) > 0 {
		writeDoc(&own, secret(app))
	}
	switch {
	case len(app.Containers) > 0:
		for _, c := range app.Containers {
			for _, d := range containerObjects(app, c) {
				writeDoc(&own, d)
			}
		}
	case app.Manifests != "":
		m, err := readManifests(app)
		if err != nil {
			return objects{}, err
		}
		if err := checkApplied(app, m); err != nil {
			return objects{}, fmt.Errorf("%s: %w", app.Manifests, err)
		}
		own.WriteString(m)
	case app.Chart != "":
		c, err := chart(app)
		if err != nil {
			return objects{}, err
		}
		writeDoc(&cluster, c)
	default:
		return objects{}, errors.New("the app has no containers, manifests or chart")
	}
	return objects{cluster: cluster.String(), own: own.String()}, nil
}

func writeDoc(b *strings.Builder, v any) {
	data, err := yaml.Marshal(v)
	if err != nil {
		panic(err)
	}
	b.WriteString("---\n")
	b.Write(data)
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

func readManifests(app model.App) (string, error) {
	dir := app.Manifests
	var paths []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		switch filepath.Ext(p) {
		case ".yaml", ".yml", ".json":
			if !d.IsDir() {
				paths = append(paths, p)
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if len(paths) == 0 {
		return "", fmt.Errorf("%s has no manifests, files ending in .yaml, .yml or .json", dir)
	}
	slices.Sort(paths)
	var b strings.Builder
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return "", err
		}
		text := string(data)
		for _, m := range imageVar.FindAllStringSubmatch(text, -1) {
			if app.Images[m[1]] == "" {
				return "", fmt.Errorf("%s names %s, but the app builds no %s", p, m[0], m[1])
			}
		}
		text = imageVar.ReplaceAllStringFunc(text, func(v string) string {
			return app.Images[imageVar.FindStringSubmatch(v)[1]]
		})
		dec := yaml.NewDecoder(strings.NewReader(text))
		for {
			var doc yaml.Node
			err := dec.Decode(&doc)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return "", fmt.Errorf("%s: %w", p, err)
			}
			if len(doc.Content) == 0 || doc.Content[0].Kind == yaml.ScalarNode && doc.Content[0].Tag == "!!null" {
				continue
			}
			if err := label(&doc, app); err != nil {
				return "", fmt.Errorf("%s: %w", p, err)
			}
			writeDoc(&b, &doc)
		}
	}
	if b.Len() == 0 {
		return "", fmt.Errorf("%s has no objects", dir)
	}
	return b.String(), nil
}

func checkApplied(app model.App, manifests string) error {
	objs, err := parse(manifests)
	if err != nil {
		return err
	}
	for _, o := range objs {
		kind, name := o.GetKind(), o.GetName()
		_, _, err := unstructured.NestedStringMap(o.Object, "metadata", "labels")
		switch {
		case kind == "" || o.GetAPIVersion() == "":
			return errors.New("an object has no kind or no apiVersion")
		case !unicode.IsUpper(rune(kind[0])) || strings.HasSuffix(kind, "List"):
			return fmt.Errorf("an object's kind is %s, which is no kind of one object", kind)
		case err != nil:
			return fmt.Errorf("%s has a label that isn't a string; quote its value", kindAndName(o))
		case name == "":
			return errors.New("an object has no name")
		case strings.ContainsAny(name, "\n\r") || len(path.IsValidPathSegmentName(name)) > 0:
			return fmt.Errorf("an object's name is %q, which no object can have", name)
		case kind == "ConfigMap" && name == recordOf(app.Name):
			return fmt.Errorf("the ConfigMap %s is the record of the app's objects; name it otherwise", name)
		case kind == "Secret" && name == secretOf(app.Name) && len(app.Secrets) > 0:
			return fmt.Errorf("the Secret %s is the one of the app's secrets; name it otherwise", name)
		}
	}
	return nil
}

func label(doc *yaml.Node, app model.App) error {
	obj := doc.Content[0]
	if obj.Kind != yaml.MappingNode {
		return fmt.Errorf("an object isn't a mapping")
	}
	for _, key := range []string{"apiVersion", "kind"} {
		if v := value(obj, key); v == nil || v.Kind != yaml.ScalarNode || v.Value == "" {
			return fmt.Errorf("an object has no %s", key)
		}
	}
	meta := value(obj, "metadata")
	if meta == nil || meta.Kind != yaml.MappingNode {
		return fmt.Errorf("an object has no metadata")
	}
	for _, m := range []*yaml.Node{obj, meta, value(meta, "labels")} {
		if m == nil || m.Kind != yaml.MappingNode {
			continue
		}
		seen := map[string]bool{}
		for i := 0; i+1 < len(m.Content); i += 2 {
			key := m.Content[i].Value
			if seen[key] {
				return fmt.Errorf("an object has %s twice", key)
			}
			seen[key] = true
		}
	}
	if name := value(meta, "name"); name == nil || name.Kind != yaml.ScalarNode || name.Value == "" {
		return fmt.Errorf("an object has no name")
	}
	if ns := value(meta, "namespace"); ns != nil && ns.Value != "" && ns.Value != namespace(app) {
		return fmt.Errorf("an object is in namespace %s, not the app's, %s", ns.Value, namespace(app))
	}
	l := value(meta, "labels")
	if l == nil || l.Kind != yaml.MappingNode || l.Tag == "!!null" {
		fresh := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		if l == nil {
			meta.Content = append(meta.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "labels"}, fresh)
		} else {
			*l = *fresh
		}
		l = value(meta, "labels")
	}
	labels := appLabels(app)
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		v := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Style: yaml.DoubleQuotedStyle, Value: labels[k]}
		if existing := value(l, k); existing != nil {
			*existing = *v
			continue
		}
		l.Content = append(l.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: k}, v)
	}
	return nil
}

func value(m *yaml.Node, key string) *yaml.Node {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

func chart(app model.App) (any, error) {
	content, err := packChart(app.Chart)
	if err != nil {
		return nil, err
	}
	spec := map[string]any{
		"chartContent":    content,
		"targetNamespace": namespace(app),
	}
	if len(app.Images) > 0 {
		values, err := yaml.Marshal(map[string]any{"images": app.Images})
		if err != nil {
			return nil, err
		}
		spec["valuesContent"] = string(values)
	}
	return map[string]any{
		"apiVersion": "helm.cattle.io/v1",
		"kind":       "HelmChart",
		"metadata":   map[string]any{"name": chartName(app.Ref()), "namespace": chartNamespace, "labels": chartLabels(app.Ref())},
		"spec":       spec,
	}, nil
}

func packChart(dir string) (string, error) {
	ignore, err := readHelmignore(dir)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	top := filepath.Base(dir)
	var add func(path, rel string, parents []string) error
	add = func(path, rel string, parents []string) error {
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if rel != "." && (filepath.Base(rel) == ".git" || ignore.matches(rel, info.IsDir())) {
			return nil
		}
		if info.IsDir() {
			real, err := filepath.EvalSymlinks(path)
			if err != nil {
				return err
			}
			if slices.Contains(parents, real) {
				return fmt.Errorf("%s links back to %s", filepath.Join(dir, rel), real)
			}
			parents = append(parents, real)
			entries, err := os.ReadDir(path)
			if err != nil {
				return err
			}
			for _, e := range entries {
				if err := add(filepath.Join(path, e.Name()), filepath.Join(rel, e.Name()), parents); err != nil {
					return err
				}
			}
			return nil
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{Name: filepath.ToSlash(filepath.Join(top, rel)), Mode: 0o644, Size: int64(len(data)), Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		_, err = tw.Write(data)
		return err
	}
	if err := add(dir, ".", nil); err != nil {
		return "", err
	}
	if err := tw.Close(); err != nil {
		return "", err
	}
	if err := gz.Close(); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(buf.Bytes()), nil
}

type helmignore []string

func readHelmignore(dir string) (helmignore, error) {
	data, err := os.ReadFile(filepath.Join(dir, ".helmignore"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var h helmignore
	for _, line := range strings.Split(string(data), "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			h = append(h, line)
		}
	}
	return h, nil
}

func (h helmignore) matches(rel string, dir bool) bool {
	rel = filepath.ToSlash(rel)
	for _, p := range h {
		if strings.HasSuffix(p, "/") {
			if !dir {
				continue
			}
			p = strings.TrimSuffix(p, "/")
		}
		if ok, _ := stdpath.Match(p, rel); ok {
			return true
		}
		if ok, _ := stdpath.Match(p, stdpath.Base(rel)); ok {
			return true
		}
	}
	return false
}
