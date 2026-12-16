package k3s

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/moostackhq/moostack/internal/model"
)

const (
	claimKind         = "PersistentVolumeClaim"
	projectLabel      = "moostack.dev/project"
	environmentLabel  = "moostack.dev/environment"
	appLabel          = "moostack.dev/app"
	containerLabel    = "moostack.dev/container"
	appPortName       = "app"
	preStart          = "pre-start"
	cronLabel         = "moostack.dev/cron"
	localStorageBackend = "local"
	localStorageClass   = "local-path"
	localDefaultSize    = "1Gi"
	hetznerDefaultSize  = "10Gi"
	hetznerMinGB        = 10
	hetznerMaxGB        = 10000
	gracePeriod         = 30
	routeLabel        = "moostack.dev/route"
	defaultHostsLabel = "moostack.dev/default-hosts"
	solverLabel       = "acme.cert-manager.io/http01-solver"
)

const (
	maxName      = 63
	podSuffix    = len("-") + 5
	hashSuffix   = len("-") + 10
	timeSuffix   = len("-") + 10
	maxObject    = maxName - hashSuffix - podSuffix
	maxCronJob   = maxName - timeSuffix - podSuffix
	maxRoute     = maxName - len(".default-host-tls")
	maxSecretKey = 253
)

var ownNamespaces = []string{"default", "cert-manager", consoleNamespace}

func ownNamespace(name string) bool {
	return strings.HasPrefix(name, "kube-") || strings.HasPrefix(name, consoleNamespace+"-") || slices.Contains(ownNamespaces, name)
}

func namespaceOf(app model.AppRef) string { return app.Project + "-" + app.Environment + "-" + app.Name }

func namespaceLabels(app model.AppRef) map[string]string {
	return map[string]string{projectLabel: app.Project, environmentLabel: app.Environment, appLabel: app.Name}
}

func recordOf(app string) string        { return app + ".objects" }
func networkPolicyOf(app string) string { return app + ".default" }

func servicePortName(port int) string { return fmt.Sprintf("p%d", port) }

func workloadSecretName(app, kind, name, hash string) string {
	return app + ".secrets." + kind + "." + name + "-" + hash
}

func tlsSecret(route, host string) string {
	sum := sha256.Sum256([]byte(host))
	return route + "." + hex.EncodeToString(sum[:6]) + "-tls"
}

func defaultHostName(route string) string {
	return route + ".default-host"
}

func defaultHostSecret(route string) string {
	return route + ".default-host-tls"
}

func appOf(o metav1.Object) string { return o.GetLabels()[appLabel] }

func ownedBy(app model.AppRef, o metav1.Object) bool { return appOf(o) == app.Name }

const maxLineage = 8

type lineage struct {
	a         *api
	ctx       context.Context
	namespace string
	known     map[types.UID]origin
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

type appSpace struct {
	ref         model.AppRef
	terminating bool
}

func (a *api) appNamespaces(ctx context.Context) (map[string]appSpace, error) {
	list, err := a.client.CoreV1().Namespaces().List(ctx, metav1.ListOptions{LabelSelector: projectLabel + "," + environmentLabel + "," + appLabel})
	if err != nil {
		return nil, fmt.Errorf("listing the app namespaces: %w", err)
	}
	out := map[string]appSpace{}
	for _, ns := range list.Items {
		ref := model.AppRef{Project: ns.Labels[projectLabel], Environment: ns.Labels[environmentLabel], Name: ns.Labels[appLabel]}
		if ref.Project != "" && ref.Environment != "" && ref.Name != "" && namespaceOf(ref) == ns.Name && !ownNamespace(ns.Name) {
			out[ns.Name] = appSpace{ref: ref, terminating: ns.DeletionTimestamp != nil}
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
	cronJobs     []batchv1.CronJob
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
		cronJobs:     cronJobs.Items,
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
	ns := namespaceOf(app)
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

func checkSecretKeys(env map[string]model.Value, field model.Field, target string) error {
	for _, variable := range slices.Sorted(maps.Keys(env)) {
		if !env[variable].Secret {
			continue
		}
		if len(variable) > maxSecretKey {
			return &model.ValidationError{
				Field:   field,
				Target:  target,
				Item:    variable,
				Message: fmt.Sprintf("secret key %s is longer than %d characters; shorten the variable's name", variable, maxSecretKey),
			}
		}
	}
	return nil
}

func checkNames(app model.App) error {
	if err := app.CheckFields(); err != nil {
		return err
	}
	ns := namespaceOf(app.Ref())
	if ownNamespace(ns) {
		return fmt.Errorf("project, environment and name: %q is a namespace of the cluster's own", ns)
	}
	if len(ns) > maxName {
		return fmt.Errorf("project, environment and name: %s, their namespace's name, is longer than %d characters; shorten the project's name, the environment's or the app's", ns, maxName)
	}
	for _, c := range app.Containers {
		if len(c.Name) > maxObject {
			return fmt.Errorf("containers: %s: %s is longer than %d characters; shorten the container's name", c.Name, c.Name, maxObject)
		}
		if c.PreStart != nil && c.Name == preStart {
			return fmt.Errorf("containers: %s: its command before the start is named so on the cluster; name the container otherwise", c.Name)
		}
		if err := checkSecretKeys(c.Env, model.FieldEnv, c.Name); err != nil {
			return err
		}
	}
	for _, cron := range app.Cron {
		if len(cron.Name) > maxCronJob {
			return &model.ValidationError{
				Field:   model.FieldCron,
				Target:  cron.Name,
				Message: fmt.Sprintf("%s is longer than %d characters; shorten the cron job's name", cron.Name, maxCronJob),
			}
		}
		if err := checkSecretKeys(cron.Env, model.FieldCronEnv, cron.Name); err != nil {
			return err
		}
	}
	for _, r := range app.Routes {
		if len(r.Name) > maxRoute {
			return &model.ValidationError{
				Field:   model.FieldRoutes,
				Target:  r.Name,
				Message: fmt.Sprintf("%s is longer than %d characters; shorten the route's name", r.Name, maxRoute),
			}
		}
	}
	return model.CheckDefaultHosts(app)
}

type objects struct {
	namespace, own string
}

func objectsOf(app model.App, nodeIPs ...netip.Addr) (objects, error) {
	if err := checkNames(app); err != nil {
		return objects{}, err
	}
	var space, own strings.Builder
	writeDoc(&space, map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]any{"name": namespace(app), "labels": namespaceLabels(app.Ref())},
	})
	writeDoc(&own, networkPolicy(app.Ref(), nodeIPs))
	containerSecrets := make(map[string]string, len(app.Containers))
	for _, c := range app.Containers {
		if data, hash := workloadSecretData(c.Env); hash != "" {
			name := workloadSecretName(app.Name, "container", c.Name, hash)
			containerSecrets[c.Name] = name
			writeDoc(&own, workloadSecret(app, name, data))
		}
	}
	cronSecrets := make(map[string]string, len(app.Cron))
	for _, cron := range app.Cron {
		if data, hash := workloadSecretData(cron.Env); hash != "" {
			name := workloadSecretName(app.Name, "cron", cron.Name, hash)
			cronSecrets[cron.Name] = name
			writeDoc(&own, workloadSecret(app, name, data))
		}
	}
	vols, err := resolveAppVolumes(app)
	if err != nil {
		return objects{}, err
	}
	for _, vol := range vols {
		writeDoc(&own, claim(app, vol))
	}
	ports := make(map[string]int, len(app.Containers))
	for _, c := range app.Containers {
		ports[c.Name] = c.Port
		for _, d := range containerObjects(app, c, containerSecrets[c.Name]) {
			writeDoc(&own, d)
		}
	}
	for _, cron := range app.Cron {
		writeDoc(&own, cronObject(app, cron, cronSecrets[cron.Name]))
	}
	routes := slices.Clone(app.Routes)
	slices.SortFunc(routes, func(x, y model.Route) int { return cmp.Compare(x.Name, y.Name) })
	for _, r := range routes {
		paths := routeBackends(r, ports)
		if !r.DefaultHost {
			writeDoc(&own, customHostIngress(namespace(app), app.Name, r.Name, paths, r.Host))
		} else if host := app.RouteHost(r); host != "" {
			writeDoc(&own, defaultHostIngress(namespace(app), app.Name, r.Name, paths, host))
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

func namespace(app model.App) string { return namespaceOf(app.Ref()) }

func appLabels(app model.App) map[string]string { return map[string]string{appLabel: app.Name} }

func workloadSecretData(env map[string]model.Value) (map[string]string, string) {
	var names []string
	for variable, v := range env {
		if v.Secret {
			names = append(names, variable)
		}
	}
	if len(names) == 0 {
		return nil, ""
	}
	slices.Sort(names)
	h := sha256.New()
	data := make(map[string]string, len(names))
	for _, name := range names {
		val := env[name].Value
		fmt.Fprintf(h, "%s=%q\n", name, val)
		data[name] = base64.StdEncoding.EncodeToString([]byte(val))
	}
	sum := h.Sum(nil)
	return data, hex.EncodeToString(sum[:6])
}

func uniqueIPv4(addrs []netip.Addr) []netip.Addr {
	var out []netip.Addr
	for _, addr := range addrs {
		if unmapped := addr.Unmap(); unmapped.Is4() {
			out = append(out, unmapped)
		}
	}
	slices.SortFunc(out, netip.Addr.Compare)
	return slices.Compact(out)
}

func sameEnvPeer(app model.AppRef) map[string]any {
	return map[string]any{
		"namespaceSelector": map[string]any{
			"matchLabels": map[string]any{
				projectLabel:     app.Project,
				environmentLabel: app.Environment,
			},
		},
	}
}

func networkPolicy(app model.AppRef, nodeIPs []netip.Addr) map[string]any {
	except := []any{podCIDR.String(), serviceCIDR.String(), "169.254.0.0/16"}
	for _, addr := range uniqueIPv4(nodeIPs) {
		except = append(except, addr.String()+"/32")
	}
	return map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      networkPolicyOf(app.Name),
			"namespace": namespaceOf(app),
			"labels":    map[string]any{appLabel: app.Name},
		},
		"spec": map[string]any{
			"podSelector": map[string]any{},
			"policyTypes": []any{"Ingress", "Egress"},
			"ingress": []any{
				map[string]any{
					"from": []any{
						map[string]any{
							"namespaceSelector": map[string]any{
								"matchLabels": map[string]any{
									"kubernetes.io/metadata.name": "kube-system",
								},
							},
							"podSelector": map[string]any{
								"matchLabels": map[string]any{
									"app.kubernetes.io/name": "traefik",
								},
							},
						},
					},
				},
				map[string]any{
					"from": []any{sameEnvPeer(app)},
				},
			},
			"egress": []any{
				map[string]any{
					"to": []any{
						map[string]any{
							"namespaceSelector": map[string]any{
								"matchLabels": map[string]any{
									"kubernetes.io/metadata.name": "kube-system",
								},
							},
							"podSelector": map[string]any{
								"matchLabels": map[string]any{
									"k8s-app": "kube-dns",
								},
							},
						},
					},
					"ports": []any{
						map[string]any{"protocol": "UDP", "port": int64(53)},
						map[string]any{"protocol": "TCP", "port": int64(53)},
					},
				},
				map[string]any{
					"to": []any{sameEnvPeer(app)},
				},
				map[string]any{
					"to": []any{
						map[string]any{
							"ipBlock": map[string]any{
								"cidr":   "0.0.0.0/0",
								"except": except,
							},
						},
					},
				},
			},
		},
	}
}

func workloadSecret(app model.App, name string, data map[string]string) map[string]any {
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   map[string]any{"name": name, "namespace": namespace(app), "labels": appLabels(app)},
		"immutable":  true,
		"type":       "Opaque",
		"data":       data,
	}
}

type resolvedVolume struct {
	name         string
	storage      string
	storageClass string
	sizeRaw      string
	sizeBytes    int64
}

func storageBackendOfClass(sc string) string {
	switch sc {
	case "", localStorageClass:
		return localStorageBackend
	case hcloudStorageClass:
		return hcloudCSIStorageBackend
	default:
		return sc
	}
}

func resolveAppVolumes(app model.App) ([]resolvedVolume, error) {
	mounted := app.Volumes()
	if len(mounted) == 0 {
		return nil, nil
	}
	byName := make(map[string]model.VolumeSpec, len(app.VolumeSpecs))
	for _, vs := range app.VolumeSpecs {
		byName[vs.Name] = vs
	}
	out := make([]resolvedVolume, 0, len(mounted))
	for _, name := range mounted {
		vs := byName[name]
		storage := vs.Storage
		if storage == "" {
			storage = localStorageBackend
		}
		var sc string
		switch storage {
		case localStorageBackend:
			sc = localStorageClass
		case hcloudCSIStorageBackend:
			sc = hcloudStorageClass
		default:
			return nil, &model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  name,
				Message: fmt.Sprintf("unknown storage backend %q (supported: local, hetzner)", storage),
			}
		}
		sizeRaw := vs.SizeRaw
		sizeBytes := vs.SizeBytes
		switch {
		case sizeRaw != "":
			n, err := model.ParseVolumeSize(sizeRaw)
			if err != nil {
				return nil, &model.ValidationError{Field: model.FieldVolumeSize, Target: name, Message: err.Error()}
			}
			sizeBytes = n
		case sizeBytes > 0:
			sizeRaw = model.FormatVolumeSize(sizeBytes)
		case storage == hcloudCSIStorageBackend:
			sizeRaw = hetznerDefaultSize
			sizeBytes = 10 << 30
		default:
			sizeRaw = localDefaultSize
			sizeBytes = 1 << 30
		}
		out = append(out, resolvedVolume{
			name:         name,
			storage:      storage,
			storageClass: sc,
			sizeRaw:      sizeRaw,
			sizeBytes:    sizeBytes,
		})
	}
	return out, nil
}

func pvcStorageClass(pvc corev1.PersistentVolumeClaim) (string, bool) {
	if pvc.Spec.StorageClassName != nil {
		return *pvc.Spec.StorageClassName, true
	}
	sc, ok := pvc.Annotations["volume.beta.kubernetes.io/storage-class"]
	return sc, ok
}

func checkHetznerVolumeSize(name, sizeRaw string, sizeBytes int64) error {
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
	if count < hetznerMinGB || count > hetznerMaxGB {
		return &model.ValidationError{
			Field:   model.FieldVolumeSize,
			Target:  name,
			Message: fmt.Sprintf("hetzner volume size %s is outside the supported range of 10 GB to 10,000 GB", sizeRaw),
		}
	}
	return nil
}

func claim(app model.App, v resolvedVolume) any {
	return map[string]any{
		"apiVersion": "v1",
		"kind":       claimKind,
		"metadata":   map[string]any{"name": v.name, "namespace": namespace(app), "labels": appLabels(app)},
		"spec": map[string]any{
			"accessModes":      []string{"ReadWriteOnce"},
			"storageClassName": v.storageClass,
			"resources":        map[string]any{"requests": map[string]any{"storage": v.sizeRaw}},
		},
	}
}

func envVars(m map[string]model.Value, secretName string) []any {
	var out []any
	for _, variable := range slices.Sorted(maps.Keys(m)) {
		v := m[variable]
		if !v.Secret {
			out = append(out, map[string]any{"name": variable, "value": v.Value})
			continue
		}
		out = append(out, map[string]any{"name": variable, "valueFrom": map[string]any{
			"secretKeyRef": map[string]any{"name": secretName, "key": variable},
		}})
	}
	return out
}

func setSecurityContext(out map[string]any, u *model.User) {
	if u == nil {
		return
	}
	sc := map[string]any{"runAsUser": u.ID}
	if u.Group != nil {
		sc["runAsGroup"] = *u.Group
	}
	out["securityContext"] = sc
}

func volumeSpecs(vs []model.Volume) (mounts, volumes []any) {
	for _, v := range vs {
		mounts = append(mounts, map[string]any{"name": v.Name, "mountPath": v.Path})
		volumes = append(volumes, map[string]any{"name": v.Name, "persistentVolumeClaim": map[string]any{"claimName": v.Name}})
	}
	return mounts, volumes
}

func containerSpec(name, image string, run model.Command, fallbackUser *model.User, env map[string]model.Value, secretName string, mounts []any) map[string]any {
	out := map[string]any{"name": name, "image": image}
	if len(run.Entrypoint) > 0 {
		out["command"] = run.Entrypoint
	}
	if len(run.Command) > 0 {
		out["args"] = run.Command
	}
	setSecurityContext(out, cmp.Or(run.User, fallbackUser))
	if e := envVars(env, secretName); len(e) > 0 {
		out["env"] = e
	}
	if len(mounts) > 0 {
		out["volumeMounts"] = mounts
	}
	return out
}

func containerObjects(app model.App, c model.Container, secretName string) []any {
	labels := appLabels(app)
	labels[containerLabel] = c.Name
	meta := func() map[string]any {
		return map[string]any{"name": c.Name, "namespace": namespace(app), "labels": labels}
	}
	mounts, volumes := volumeSpecs(c.Volumes)
	var docs []any
	container := containerSpec(c.Name, c.Image, model.Command{Entrypoint: c.Entrypoint, Command: c.Command, User: c.User}, nil, c.Env, secretName, mounts)
	if c.Port != 0 {
		container["ports"] = []any{map[string]any{"name": appPortName, "containerPort": c.Port}}
	}
	if probe := readiness(app, c); probe != nil {
		probe["periodSeconds"] = 2
		container["readinessProbe"] = probe
	}
	pod := map[string]any{"automountServiceAccountToken": false, "enableServiceLinks": false, "containers": []any{container}}
	if c.StopDelay > 0 {
		container["lifecycle"] = map[string]any{"preStop": map[string]any{"sleep": map[string]any{"seconds": c.StopDelay}}}
		pod["terminationGracePeriodSeconds"] = c.StopDelay + gracePeriod
	}
	if c.PreStart != nil {
		pod["initContainers"] = []any{containerSpec(preStart, c.Image, *c.PreStart, c.User, c.Env, secretName, mounts)}
	}
	if len(volumes) > 0 {
		pod["volumes"] = volumes
	}
	podMeta := map[string]any{"labels": labels}
	strategy := map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxUnavailable": 0, "maxSurge": 1}}
	if c.Recreate() {
		strategy = map[string]any{"type": "Recreate"}
	}
	docs = append(docs, map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   meta(),
		"spec": map[string]any{
			"replicas":                c.Replicas,
			"progressDeadlineSeconds": 300,
			"selector":                map[string]any{"matchLabels": labels},
			"strategy":                strategy,
			"template": map[string]any{
				"metadata": podMeta,
				"spec":     pod,
			},
		},
	})
	if c.Port == 0 {
		return docs
	}
	docs = append(docs, map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata":   meta(),
		"spec": map[string]any{
			"selector": labels,
			"ports":    []any{map[string]any{"name": servicePortName(c.Port), "port": c.Port, "targetPort": appPortName}},
		},
	})
	return docs
}

func cronObject(app model.App, cron model.Cron, secretName string) map[string]any {
	labels := appLabels(app)
	labels[cronLabel] = cron.Name
	mounts, volumes := volumeSpecs(cron.Volumes)
	container := containerSpec(cron.Name, cron.Image, model.Command{Entrypoint: cron.Entrypoint, Command: cron.Command, User: cron.User}, nil, cron.Env, secretName, mounts)
	pod := map[string]any{
		"restartPolicy":                "Never",
		"automountServiceAccountToken": false,
		"enableServiceLinks":           false,
		"containers":                   []any{container},
	}
	if len(volumes) > 0 {
		pod["volumes"] = volumes
	}
	return map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "CronJob",
		"metadata":   map[string]any{"name": cron.Name, "namespace": namespace(app), "labels": labels},
		"spec": map[string]any{
			"schedule":          cron.Schedule,
			"concurrencyPolicy": "Forbid",
			"jobTemplate": map[string]any{
				"metadata": map[string]any{"labels": labels},
				"spec": map[string]any{"template": map[string]any{
					"metadata": map[string]any{"labels": labels},
					"spec":     pod,
				}},
			},
		},
	}
}

type routeBackend struct {
	Path      string `json:"path"`
	Container string `json:"container"`
	Port      int    `json:"port"`
}

type defaultHostRecord struct {
	Route string            `json:"route"`
	Paths []routeBackend `json:"paths"`
}

func routeBackends(r model.Route, ports map[string]int) []routeBackend {
	paths := make([]routeBackend, len(r.Paths))
	for i, p := range r.Paths {
		paths[i] = routeBackend{Path: p.Path, Container: p.Container, Port: ports[p.Container]}
	}
	slices.SortFunc(paths, func(x, y routeBackend) int { return cmp.Compare(x.Path, y.Path) })
	return paths
}

func routeIngress(namespace, app, route, name, host, secret string, paths []routeBackend) map[string]any {
	httpPaths := make([]any, len(paths))
	for i, p := range paths {
		httpPaths[i] = map[string]any{
			"path":     p.Path,
			"pathType": "Prefix",
			"backend":  map[string]any{"service": map[string]any{"name": p.Container, "port": map[string]any{"number": int64(p.Port)}}},
		}
	}
	return map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "Ingress",
		"metadata": map[string]any{
			"name":        name,
			"namespace":   namespace,
			"labels":      map[string]any{appLabel: app, routeLabel: route},
			"annotations": map[string]any{"cert-manager.io/cluster-issuer": issuer},
		},
		"spec": map[string]any{
			"ingressClassName": "traefik",
			"tls":              []any{map[string]any{"hosts": []any{host}, "secretName": secret}},
			"rules": []any{map[string]any{
				"host": host,
				"http": map[string]any{"paths": httpPaths},
			}},
		},
	}
}

func customHostIngress(namespace, app, route string, paths []routeBackend, host string) map[string]any {
	return routeIngress(namespace, app, route, route, host, tlsSecret(route, host), paths)
}

func defaultHostIngress(namespace, app, route string, paths []routeBackend, host string) map[string]any {
	return routeIngress(namespace, app, route, defaultHostName(route), host, defaultHostSecret(route), paths)
}

func readiness(app model.App, c model.Container) map[string]any {
	switch h := c.Healthcheck; {
	case h != nil && h.Path != "":
		get := map[string]any{"path": h.Path, "port": c.Port}
		host := h.Host
		if host == "" {
			host = app.DefaultHealthcheckHost(c.Name)
		}
		if host != "" {
			get["httpHeaders"] = []any{map[string]any{"name": "Host", "value": host}}
		}
		return map[string]any{"httpGet": get}
	case h != nil:
		return map[string]any{"exec": map[string]any{"command": h.Command}}
	case c.Port != 0:
		return map[string]any{"tcpSocket": map[string]any{"port": c.Port}}
	}
	return nil
}
