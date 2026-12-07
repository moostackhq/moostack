package k3s

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/api/validation/path"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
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
	helmCharts   = schema.GroupVersionResource{Group: "helm.cattle.io", Version: "v1", Resource: "helmcharts"}
	definitions  = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
)

const (
	certificateAnnotation = "cert-manager.io/certificate-name"
	fieldManager          = "mooctl"
	rolloutTimeout        = 5 * time.Minute
	certificateTimeout    = 2 * time.Minute
	stoppingRead          = 5 * time.Second
	chartFailures         = 3
	changeTimeout         = time.Minute
)

func (b *Backend) CheckOnCluster(ctx context.Context, app model.App) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	objs, err := objectsOf(app)
	if err != nil {
		return err
	}
	cluster, err := parse(objs.cluster)
	if err != nil {
		return err
	}
	own, err := parse(objs.own)
	if err != nil {
		return err
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if err := a.checkDefaultHosts(ctx, app); err != nil {
		return causeIfEnded(ctx, err)
	}
	_, err = a.plan(ctx, app, cluster, own, true)
	return causeIfEnded(ctx, err)
}

type plan struct {
	planned, before, made, shared []string
	fresh                         bool
}

func (a *api) plan(ctx context.Context, app model.App, cluster, own []*unstructured.Unstructured, starting bool) (plan, error) {
	ns := namespace(app)
	a.mapper.ResetWithContext(ctx)
	var p plan
	var served, defined map[string]bool
	var missing []string
	toCome := func(group string, err error) (bool, error) {
		if !meta.IsNoMatchError(err) || !starting {
			return false, nil
		}
		if served == nil {
			groups, err := a.client.Discovery().ServerGroupsWithContext(ctx)
			if err != nil {
				return false, fmt.Errorf("reading the cluster's kinds: %w", err)
			}
			served = map[string]bool{"": true}
			for _, g := range groups.Groups {
				served[g.Name] = true
			}
			if _, missing, err = a.services(ctx); err != nil {
				return false, err
			}
		}
		if len(missing) == 0 || !served[group] {
			return len(missing) > 0, nil
		}
		if defined == nil {
			list, err := a.listed.Resource(definitions).List(ctx, metav1.ListOptions{})
			if err != nil {
				return false, fmt.Errorf("reading the cluster's kinds: %w", err)
			}
			defined = map[string]bool{}
			for _, d := range list.Items {
				_, of, _ := strings.Cut(d.Name, ".")
				defined[of] = true
			}
		}
		return defined[group], nil
	}
	unmatched := map[schema.GroupVersionKind]error{}
	var deferred []*unstructured.Unstructured
	for _, o := range own {
		kind := o.GroupVersionKind()
		var mapping *meta.RESTMapping
		err, seen := unmatched[kind]
		if !seen {
			if mapping, err = a.mapping(ctx, kind.GroupKind(), kind.Version); meta.IsNoMatchError(err) {
				unmatched[kind] = err
			}
		}
		if later, failed := toCome(kind.Group, err); failed != nil {
			return plan{}, failed
		} else if !later {
			if err != nil {
				return plan{}, fmt.Errorf("%s: %w", kindAndName(o), err)
			}
			if mapping.Scope.Name() != meta.RESTScopeNameNamespace {
				return plan{}, fmt.Errorf("%s isn't in a namespace; an app's manifests hold only objects of its namespace", kindAndName(o))
			}
		} else if !seen {
			deferred = append(deferred, o)
		}
		o.SetNamespace(ns)
		p.planned = append(p.planned, recorded(o))
	}
	p.fresh = true
	for _, o := range cluster {
		live, err := a.live(ctx, o)
		if later, failed := toCome(o.GroupVersionKind().Group, err); failed != nil {
			return plan{}, failed
		} else if later {
			continue
		}
		if err == nil && live != nil {
			p.fresh = p.fresh && live.GetKind() != "Namespace"
			err = anothers(app, live)
		}
		if err != nil {
			return plan{}, err
		}
	}
	if p.fresh {
		for _, o := range deferred {
			mapping, err := a.mapping(ctx, o.GroupVersionKind().GroupKind())
			if err != nil && !meta.IsNoMatchError(err) {
				return plan{}, fmt.Errorf("%s: %w", kindAndName(o), err)
			}
			if err == nil && mapping.Scope.Name() != meta.RESTScopeNameNamespace {
				return plan{}, fmt.Errorf("%s isn't in a namespace; an app's manifests hold only objects of its namespace", kindAndName(o))
			}
		}
		return p, nil
	}
	record := "ConfigMap/" + recordOf(app.Name)
	var err error
	if p.before, p.made, p.shared, err = a.left(ctx, app.Ref(), ""); err != nil {
		return plan{}, err
	}
	all := append([]string{record}, union(p.planned, p.before)...)
	there, err := a.holders(ctx, app.Ref(), all)
	if err != nil {
		return plan{}, err
	}
	another := func(o held) bool { return o.owner != app.Name && o.owner+o.release != "" }
	for _, entry := range all[:1+len(p.planned)] {
		switch o := there[entry]; {
		case o.lost != nil:
			kind, name, _ := strings.Cut(entry, "/")
			kind, _, _ = strings.Cut(kind, ".")
			return plan{}, fmt.Errorf("%s/%s: %w", strings.ToLower(kind), name, o.lost)
		case o.unscoped:
			kind, name, _ := strings.Cut(entry, "/")
			kind, _, _ = strings.Cut(kind, ".")
			return plan{}, fmt.Errorf("%s/%s isn't in a namespace; an app's manifests hold only objects of its namespace", strings.ToLower(kind), name)
		case another(o):
			return plan{}, taken(app.Ref(), entry, o.owner, o.release)
		}
	}
	for _, entry := range all {
		switch {
		case !there[entry].leaving, another(there[entry]), has(p.made, entry) && !has(p.planned, entry):
		case entry == record || has(p.before, entry):
			return plan{}, fmt.Errorf("%s is being removed; remove it again, then deploy it", app.Name)
		default:
			kind, name, _ := strings.Cut(entry, "/")
			kind, _, _ = strings.Cut(kind, ".")
			return plan{}, fmt.Errorf("%s/%s is being deleted; deploy %s once it is gone", strings.ToLower(kind), name, app.Name)
		}
	}
	return p, nil
}

func ofSet(s appsv1.StatefulSet, claim string) bool {
	for _, t := range s.Spec.VolumeClaimTemplates {
		ordinal, of := strings.CutPrefix(claim, t.Name+"-"+s.Name+"-")
		if n, err := strconv.ParseUint(ordinal, 10, 31); of && err == nil && strconv.FormatUint(n, 10) == ordinal {
			return true
		}
	}
	return false
}

func (l *lineage) user(app model.AppRef, entry string, o metav1.Object) (owner, release string) {
	if owner, release = l.of(o); owner+release != "" || l.err != nil {
		return owner, release
	}
	switch kind, name, _ := strings.Cut(entry, "/"); kind {
	case claimKind:
		return l.claimant(app, name)
	case "Secret":
		owner, release = l.issuer(name, o.GetAnnotations()[certificateAnnotation])
	}
	if owner == app.Name {
		return "", ""
	}
	return owner, release
}

func (l *lineage) claimant(app model.AppRef, claim string) (owner, release string) {
	if l.sets == nil {
		sets, err := l.a.client.AppsV1().StatefulSets(l.namespace).List(l.ctx, metav1.ListOptions{})
		if err != nil {
			l.err = cmp.Or(l.err, fmt.Errorf("listing %s's statefulsets: %w", app.Name, err))
			return "", ""
		}
		l.sets = append([]appsv1.StatefulSet{}, sets.Items...)
	}
	for _, s := range l.sets {
		if !ofSet(s, claim) {
			continue
		}
		if owner, release = l.of(&s); owner != app.Name && owner+release != "" {
			return owner, release
		}
	}
	return "", ""
}

func (l *lineage) issuer(secret, certificate string) (owner, release string) {
	if len(validation.NameIsDNSSubdomain(certificate, false)) > 0 {
		return "", ""
	}
	c, err := l.a.dynamic.Resource(certificates).Namespace(l.namespace).Get(l.ctx, certificate, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", ""
	}
	if err != nil {
		l.err = cmp.Or(l.err, fmt.Errorf("reading certificate/%s: %w", certificate, err))
		return "", ""
	}
	if of, _, _ := unstructured.NestedString(c.Object, "spec", "secretName"); of != secret {
		return "", ""
	}
	return l.of(c)
}

type held struct {
	owner, release string
	leaving        bool
	unscoped       bool
	lost           error
}

func (a *api) holders(ctx context.Context, app model.AppRef, entries []string) (map[string]held, error) {
	ns := namespaceOf(app.Project, app.Environment)
	whose := a.lineage(ctx, ns)
	listed := map[schema.GroupVersionResource]map[string]*metav1.PartialObjectMetadata{}
	there := map[string]held{}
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
		if mapping == nil {
			continue
		}
		if mapping.Scope.Name() != meta.RESTScopeNameNamespace {
			there[entry] = held{unscoped: true}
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
			there[entry] = held{lost: gone}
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
		owner, release := whose.user(app, entry, o)
		if whose.err != nil {
			return nil, fmt.Errorf("reading %s: %w", entry, whose.err)
		}
		there[entry] = held{owner: owner, release: release, leaving: o.DeletionTimestamp != nil}
	}
	return there, nil
}

func anothers(app model.App, live *unstructured.Unstructured) error {
	ns := namespace(app)
	switch l := live.GetLabels(); {
	case live.GetKind() != "Namespace" && !labels.SelectorFromSet(chartLabels(app.Ref())).Matches(labels.Set(l)):
		return orchestrator.ChartTaken(live.GetName(), app.Ref())
	case live.GetKind() != "Namespace":
	case maps.Equal(namespaceLabels(l[projectLabel], l[environmentLabel]), namespaceLabels(app.Project, app.Environment)):
		if live.GetDeletionTimestamp() != nil {
			return fmt.Errorf("the namespace %s is being removed; deploy %s once it is gone", ns, app.Name)
		}
	case namespaceOf(l[projectLabel], l[environmentLabel]) == ns:
		return orchestrator.EnvironmentTaken(l[projectLabel], l[environmentLabel], app.Ref())
	default:
		return fmt.Errorf("the cluster has a namespace %s that isn't the one of %s's environment %s; name the project or the environment otherwise", ns, app.Project, app.Environment)
	}
	return nil
}

func (a *api) checkDefaultHosts(ctx context.Context, app model.App) error {
	asks := slices.ContainsFunc(app.Containers, func(c model.Container) bool { return c.DefaultHost })
	hosts := app.Domain != "" && slices.ContainsFunc(app.Containers, func(c model.Container) bool { return c.Host != "" })
	if !asks && !hosts {
		return nil
	}
	environments, err := a.environments(ctx)
	if err != nil {
		return err
	}
	asking, err := a.asking(ctx, environments)
	if err != nil {
		return err
	}
	asking = slices.DeleteFunc(asking, func(other asker) bool { return other.app == app.Ref() })
	var ingresses []networkingv1.Ingress
	if asks && app.Domain != "" {
		list, err := a.client.NetworkingV1().Ingresses(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		if err != nil {
			return fmt.Errorf("listing the hosts that are served: %w", err)
		}
		ingresses = list.Items
	}
	whose := a.lineage(ctx, namespace(app))
	for _, c := range app.Containers {
		label, host := model.DefaultHostLabel(app.Name, c.Name), app.DefaultHost(c)
		for _, other := range asking {
			theirs := model.DefaultHostLabel(other.app.Name, other.container)
			if c.DefaultHost && theirs == label {
				return orchestrator.LabelTaken(c.Name, label, other.app.String(), other.container)
			}
			if c.Host != "" && app.Domain != "" && theirs+"."+app.Domain == c.Host {
				return orchestrator.HostTaken(c.Name, c.Host, other.app.String(), other.container)
			}
		}
		if host == "" {
			continue
		}
		for _, i := range ingresses {
			own := i.Namespace == namespace(app) && (i.Labels[solverLabel] == "true" || whose.is(app.Ref(), &i))
			if whose.err != nil {
				return whose.err
			}
			if own {
				continue
			}
			if slices.ContainsFunc(i.Spec.Rules, func(r networkingv1.IngressRule) bool { return r.Host == host }) {
				return orchestrator.DefaultHostTaken(c.Name, host, servedAs(environments, i))
			}
		}
	}
	return nil
}

func servedAs(environments map[string]environment, i networkingv1.Ingress) string {
	if e, ok := environments[i.Namespace]; ok && appOf(i.Namespace, &i) != "" {
		return model.AppRef{Project: e.project, Environment: e.name, Name: appOf(i.Namespace, &i)}.String()
	}
	return i.Namespace
}

type asker struct {
	app       model.AppRef
	container string
	port      int
}

func (a *api) asking(ctx context.Context, environments map[string]environment) ([]asker, error) {
	services, err := a.client.CoreV1().Services(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: defaultHostLabel + "=true"})
	if err != nil {
		return nil, fmt.Errorf("listing the containers that ask for a default host: %w", err)
	}
	var asking []asker
	for _, s := range services.Items {
		e, ok := environments[s.Namespace]
		o := asker{app: model.AppRef{Project: e.project, Environment: e.name, Name: s.Labels[appLabel]}, container: s.Labels[containerLabel]}
		if !ok || s.Name != objectOf(o.app.Name, o.container) || s.DeletionTimestamp != nil {
			continue
		}
		if len(s.Spec.Ports) > 0 {
			o.port = int(s.Spec.Ports[0].Port)
		}
		asking = append(asking, o)
	}
	slices.SortFunc(asking, func(x, y asker) int {
		return cmp.Or(x.app.Compare(y.app), cmp.Compare(x.container, y.container))
	})
	return asking, nil
}

func (b *Backend) ServeDefaultHostsUnder(ctx context.Context, domain string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if domain != "" {
		if err := orchestrator.CheckHost(domain); err != nil {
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
	environments, err := a.environments(ctx)
	if err != nil {
		return err
	}
	asking, err := a.asking(ctx, environments)
	if err != nil {
		return err
	}
	asking = slices.DeleteFunc(asking, func(o asker) bool { return o.port == 0 })
	var ingresses *networkingv1.IngressList
	if len(asking) > 0 {
		if ingresses, err = a.client.NetworkingV1().Ingresses(metav1.NamespaceAll).List(ctx, metav1.ListOptions{}); err != nil {
			return fmt.Errorf("listing the hosts that are served: %w", err)
		}
	}
	taken := func(o asker) (other string, is bool) {
		for _, i := range ingresses.Items {
			if i.Namespace == namespaceOf(o.app.Project, o.app.Environment) && i.Name == defaultHostName(o.app.Name, o.container) && !ownedBy(o.app, &i) {
				return appOf(i.Namespace, &i), true
			}
		}
		return "", false
	}
	if domain == "" {
		asking = slices.DeleteFunc(asking, func(o asker) bool { _, is := taken(o); return is })
	}
	hosts := make([]string, len(asking))
	if domain != "" && len(asking) > 0 {
		for n, o := range asking {
			if other, is := taken(o); is {
				return defaultHostTaken(o.app, o.container, other)
			}
			host, err := orchestrator.DefaultHostUnder(o.app.Name, o.container, domain)
			if err != nil {
				return err
			}
			for _, i := range ingresses.Items {
				if i.Namespace == namespaceOf(o.app.Project, o.app.Environment) && (i.Name == defaultHostName(o.app.Name, o.container) || i.Labels[solverLabel] == "true") {
					continue
				}
				if slices.ContainsFunc(i.Spec.Rules, func(r networkingv1.IngressRule) bool { return r.Host == host }) {
					return orchestrator.DefaultHostServed(o.app.Name, o.container, host, servedAs(environments, i))
				}
			}
			hosts[n] = host
		}
	}
	for start, end := 0, 0; start < len(asking); start = end {
		app := asking[start].app
		for end < len(asking) && asking[end].app == app {
			end++
		}
		err := a.serveDefaultHosts(ctx, app, asking[start:end], hosts[start:end])
		if apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) || isGone(err, "namespaces") {
			continue
		}
		if err != nil {
			return fmt.Errorf("the default hosts of %s: %w", app, err)
		}
	}
	return nil
}

func defaultHostTaken(app model.AppRef, container, other string) error {
	whose := "isn't " + app.Name + "'s"
	if other != "" {
		whose = "is " + other + "'s"
	}
	return fmt.Errorf("ingress/%s %s; name it otherwise, or give %s's %s no default host", defaultHostName(app.Name, container), whose, app.Name, container)
}

func isGone(err error, kind string) bool {
	var status apierrors.APIStatus
	return apierrors.IsNotFound(err) && errors.As(err, &status) && status.Status().Details != nil && status.Status().Details.Kind == kind
}

func (a *api) serveDefaultHosts(ctx context.Context, app model.AppRef, asking []asker, hosts []string) error {
	ns := namespaceOf(app.Project, app.Environment)
	var doc strings.Builder
	for n, o := range asking {
		writeDoc(&doc, defaultHostIngress(ns, app.Name, o.container, o.port, hosts[n]))
	}
	ingresses, err := parse(doc.String())
	if err != nil {
		return err
	}
	var entries []string
	for _, i := range ingresses {
		entries = append(entries, recorded(i))
	}
	m, err := a.client.CoreV1().ConfigMaps(ns).Get(ctx, recordOf(app.Name), metav1.GetOptions{})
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
		all := slices.Clone(record)
		for _, entry := range entries {
			if !has(all, entry) {
				all = append(all, entry)
			}
		}
		if len(all) > len(record) {
			if m, err = a.updateRecord(ctx, m, all); m == nil {
				return err
			}
		}
		for n, i := range ingresses {
			err := a.put(ctx, i, func(live *unstructured.Unstructured) error {
				if ownedBy(app, live) {
					return nil
				}
				return defaultHostTaken(app, asking[n].container, appOf(ns, live))
			})
			if err != nil {
				return err
			}
		}
		_, err := a.client.CoreV1().ConfigMaps(ns).Get(ctx, recordOf(app.Name), metav1.GetOptions{})
		if !isGone(err, "configmaps") {
			return err
		}
	}
	var made []string
	if hosts[0] == "" {
		if _, made, _, err = a.left(ctx, app, ""); err != nil {
			return err
		}
	}
	if with := union(record, made); len(with) > len(record) {
		record = with
		if m, err = a.updateRecord(ctx, m, record); m == nil {
			return err
		}
	}
	for n, entry := range entries {
		live, err := a.live(ctx, ingresses[n])
		if err == nil && live != nil && ownedBy(app, live) {
			err = a.deleteRecorded(ctx, ns, entry, live.GetUID(), metav1.DeleteOptions{})
		}
		if err != nil {
			return fmt.Errorf("deleting %s: %w", kindAndName(ingresses[n]), err)
		}
	}
	kept := slices.DeleteFunc(slices.Clone(record), func(e string) bool { return has(entries, e) })
	if len(kept) == len(record) {
		return nil
	}
	_, err = a.updateRecord(ctx, m, kept)
	return err
}

func (a *api) updateRecord(ctx context.Context, m *corev1.ConfigMap, entries []string) (*corev1.ConfigMap, error) {
	m = m.DeepCopy()
	m.Data = map[string]string{"objects": strings.Join(entries, "\n")}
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
	return causeIfEnded(ctx, b.deploy(ctx, app, tell))
}

func causeIfEnded(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return context.Cause(ctx)
	}
	return err
}

func (b *Backend) deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	objs, err := objectsOf(app)
	if err != nil {
		return err
	}
	cluster, err := parse(objs.cluster)
	if err != nil {
		return err
	}
	own, err := parse(objs.own)
	if err != nil {
		return err
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if err := a.checkDefaultHosts(ctx, app); err != nil {
		return err
	}
	_, missing, err := a.services(ctx)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		tell(orchestrator.Progress{Step: orchestrator.WaitingForCluster})
		services := items{tell: tell, step: orchestrator.WaitingForCluster}
		if err := a.waitServices(ctx, &services); err != nil {
			services.fail()
			return err
		}
	}
	var before chartState
	if app.Chart != "" {
		if err := a.waitUninstalled(ctx, app.Ref()); err != nil {
			return err
		}
		if before, err = a.chartState(ctx, app.Ref()); err != nil {
			return fmt.Errorf("reading %s's chart: %w", app.Name, err)
		}
	}
	tell(orchestrator.Progress{Step: orchestrator.Applying})
	p, err := a.plan(ctx, app, cluster, own, false)
	if err != nil {
		return err
	}
	if err := a.apply(ctx, app, cluster, own, p); err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	ready := items{tell: tell, step: orchestrator.WaitingForReady}
	if app.Chart != "" {
		err = a.waitChart(ctx, app.Ref(), before, &ready)
	}
	if err == nil {
		err = a.waitRollout(ctx, app, &ready)
	}
	if err != nil {
		ready.fail()
		return fmt.Errorf("%s isn't ready: %w", app.Name, err)
	}
	return nil
}

func parse(manifests string) ([]*unstructured.Unstructured, error) {
	var objs []*unstructured.Unstructured
	dec := yaml.NewYAMLOrJSONDecoder(strings.NewReader(manifests), 4096)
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

func (a *api) apply(ctx context.Context, app model.App, cluster, own []*unstructured.Unstructured, p plan) error {
	ns := namespace(app)
	for _, o := range cluster {
		if o.GetKind() != "Namespace" || !p.fresh {
			continue
		}
		r, err := a.resource(ctx, o)
		if err != nil {
			return err
		}
		_, err = r.Create(ctx, o, metav1.CreateOptions{FieldManager: fieldManager})
		if apierrors.IsAlreadyExists(err) {
			if p, err = a.plan(ctx, app, cluster, own, false); err != nil {
				return err
			}
		} else if err != nil {
			return fmt.Errorf("%s: %w", kindAndName(o), err)
		}
	}
	planned, before, made, shared := slices.Clone(p.planned), p.before, p.made, p.shared
	theirs := func(live *unstructured.Unstructured) error { return anothers(app, live) }
	for _, o := range cluster {
		if o.GetKind() != "Namespace" {
			continue
		}
		if err := a.put(ctx, o, theirs); err != nil {
			return err
		}
	}
	if app.Chart == "" {
		if err := a.deleteCharts(ctx, app.Ref(), func() {}); err != nil {
			return fmt.Errorf("removing %s's chart: %w", app.Name, err)
		}
	}
	before = union(before, made)
	if err := a.writeRecord(ctx, app.Ref(), union(before, planned), true); err != nil {
		return err
	}
	for _, o := range cluster {
		if o.GetKind() == "Namespace" {
			continue
		}
		if err := a.put(ctx, o, theirs); err != nil {
			return err
		}
	}
	for _, o := range own {
		if err := a.putOwn(ctx, app.Ref(), o, true); err != nil {
			return fmt.Errorf("applying %s's objects: %w", app.Name, err)
		}
	}
	whose := a.lineage(ctx, ns)
	for _, entry := range before {
		if has(planned, entry) {
			continue
		}
		owner, release, uid, err := a.owner(ctx, whose, app.Ref(), entry)
		if err != nil {
			return fmt.Errorf("reading %s's %s, which it no longer has: %w", app.Name, entry, err)
		}
		kept := has(made, entry) || has(shared, entry) || owner == app.Name && strings.HasPrefix(entry, claimKind+"/")
		if uid != "" && (owner+release == "" || kept) {
			planned = append(planned, entry)
		}
		if uid == "" || owner != app.Name || kept {
			continue
		}
		if err := a.deleteRecorded(ctx, ns, entry, uid, metav1.DeleteOptions{}); err != nil {
			return fmt.Errorf("deleting %s's %s, which it no longer has: %w", app.Name, entry, err)
		}
	}
	return a.writeRecord(ctx, app.Ref(), planned, true)
}

func taken(app model.AppRef, entry, owner, release string) error {
	printed := func(name string) string {
		return strings.Map(func(r rune) rune {
			if unicode.IsControl(r) {
				return -1
			}
			return r
		}, name)
	}
	kind, name, _ := strings.Cut(entry, "/")
	kind, _, _ = strings.Cut(kind, ".")
	object := strings.ToLower(kind) + "/" + name
	if owner == "" {
		return fmt.Errorf("%s is of the Helm release %s; name %s's otherwise", object, printed(release), app.Name)
	}
	return orchestrator.Taken(object, printed(owner), app.Name)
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

func (a *api) put(ctx context.Context, o *unstructured.Unstructured, theirs func(live *unstructured.Unstructured) error) error {
	r, err := a.resource(ctx, o)
	if err != nil {
		return err
	}
	given, _, _ := unstructured.NestedFieldNoCopy(o.Object, "metadata", "resourceVersion")
	asRead := given == nil || given == ""
	until := time.Now().Add(changeTimeout)
	var changed error
	var kept types.UID
	for makes := 0; ; {
		live, err := a.live(ctx, o)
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
		} else {
			if makes++; makes > 5 {
				return fmt.Errorf("%s: another keeps making it", kindAndName(o))
			}
			made := o.DeepCopy()
			made.SetUID("")
			if asRead {
				made.SetResourceVersion("")
			}
			live, err = r.Create(ctx, made, metav1.CreateOptions{FieldManager: fieldManager})
			if err != nil && !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("%s: %w", kindAndName(o), err)
			}
		}
		if live != nil {
			o.SetUID(live.GetUID())
			if asRead {
				o.SetResourceVersion(live.GetResourceVersion())
			}
			applied, err := r.Apply(ctx, o.GetName(), o, metav1.ApplyOptions{FieldManager: fieldManager, Force: true})
			if err == nil {
				return a.asApplied(ctx, r, applied)
			}
			if !asRead || !apierrors.IsConflict(err) {
				return fmt.Errorf("%s: %w", kindAndName(o), err)
			}
			now, read := a.live(ctx, o)
			if read != nil {
				return read
			}
			if now == nil || now.GetUID() != live.GetUID() {
				return fmt.Errorf("%s: %w", kindAndName(o), err)
			}
			if changed, kept = err, live.GetUID(); time.Now().After(until) {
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

func (a *api) asApplied(ctx context.Context, r dynamic.ResourceInterface, o *unstructured.Unstructured) error {
	made := o.GetUID()
	for range 5 {
		var patch []map[string]any
		managed := o.GetManagedFields()
		for n := len(managed) - 1; n >= 0; n-- {
			if m := managed[n]; m.Manager == fieldManager && m.Operation == metav1.ManagedFieldsOperationUpdate && m.Subresource == "" {
				at := fmt.Sprint("/metadata/managedFields/", n)
				patch = append(patch,
					map[string]any{"op": "test", "path": at + "/manager", "value": fieldManager},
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

func (a *api) putOwn(ctx context.Context, app model.AppRef, o *unstructured.Unstructured, staying bool) error {
	return a.put(ctx, o, func(live *unstructured.Unstructured) error {
		whose := a.lineage(ctx, namespaceOf(app.Project, app.Environment))
		owner, release := whose.user(app, recorded(live), live)
		if whose.err != nil {
			return fmt.Errorf("reading %s: %w", kindAndName(o), whose.err)
		}
		switch {
		case owner != app.Name && owner+release != "":
			return taken(app, recorded(o), owner, release)
		case !staying || live.GetDeletionTimestamp() == nil:
			return nil
		case o.GetKind() == "ConfigMap" && o.GetName() == recordOf(app.Name):
			return fmt.Errorf("%s is being removed; remove it again, then deploy it", app.Name)
		}
		return fmt.Errorf("%s is being deleted; deploy %s once it is gone", kindAndName(o), app.Name)
	})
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

func (a *api) waitUninstalled(ctx context.Context, app model.AppRef) error {
	charts := a.dynamic.Resource(helmCharts).Namespace(chartNamespace)
	err := poll(ctx, rolloutTimeout, time.Second, func(ctx context.Context) (bool, error) {
		list, err := charts.List(ctx, metav1.ListOptions{LabelSelector: chartSelector(app)})
		if err != nil {
			return false, err
		}
		return !slices.ContainsFunc(list.Items, func(c unstructured.Unstructured) bool { return c.GetDeletionTimestamp() != nil }), nil
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("%s's chart of before is still being uninstalled", app.Name)
	}
	if err != nil {
		return fmt.Errorf("reading %s's chart: %w", app.Name, err)
	}
	return nil
}

func (a *api) deleteCharts(ctx context.Context, app model.AppRef, uninstalling func()) error {
	charts := a.dynamic.Resource(helmCharts).Namespace(chartNamespace)
	selector := metav1.ListOptions{LabelSelector: chartSelector(app)}
	var deleted map[types.UID]bool
	err := poll(ctx, rolloutTimeout, time.Second, func(ctx context.Context) (bool, error) {
		left, err := charts.List(ctx, selector)
		if err != nil || len(left.Items) == 0 {
			return err == nil, err
		}
		if deleted != nil {
			return !slices.ContainsFunc(left.Items, func(c unstructured.Unstructured) bool { return deleted[c.GetUID()] }), nil
		}
		deleted = map[types.UID]bool{}
		for _, c := range left.Items {
			err := charts.Delete(ctx, c.GetName(), metav1.DeleteOptions{Preconditions: metav1.NewUIDPreconditions(string(c.GetUID()))})
			if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				return false, err
			}
			deleted[c.GetUID()] = true
		}
		uninstalling()
		return false, nil
	})
	if errors.Is(err, errNotInTime) {
		return errors.New("it is still there")
	}
	return err
}

var errRecordedAnew = errors.New("it was recorded anew meanwhile; run again")

func (a *api) record(ctx context.Context, app model.AppRef, as types.UID) ([]string, error) {
	m, err := a.client.CoreV1().ConfigMaps(namespaceOf(app.Project, app.Environment)).Get(ctx, recordOf(app.Name), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading what %s's last deploy applied: %w", app.Name, err)
	}
	if as != "" && m.UID != as {
		return nil, errRecordedAnew
	}
	if m.Labels[appLabel] != app.Name {
		return nil, nil
	}
	return a.entries(ctx, app, m)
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

func (a *api) writeRecord(ctx context.Context, app model.AppRef, entries []string, staying bool) error {
	m := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": recordOf(app.Name), "namespace": namespaceOf(app.Project, app.Environment), "labels": map[string]any{appLabel: app.Name}},
		"data":       map[string]any{"objects": strings.Join(entries, "\n")},
	}}
	if err := a.putOwn(ctx, app, m, staying); err != nil {
		return fmt.Errorf("recording %s's objects: %w", app.Name, err)
	}
	return nil
}

func (a *api) deleteRecorded(ctx context.Context, namespace, entry string, uid types.UID, o metav1.DeleteOptions) error {
	kind, name, _ := strings.Cut(entry, "/")
	mapping, err := a.mapping(ctx, schema.ParseGroupKind(kind))
	if meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	o.Preconditions = metav1.NewUIDPreconditions(string(uid))
	err = a.dynamic.Resource(mapping.Resource).Namespace(namespace).Delete(ctx, name, o)
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return err
}

func (a *api) owner(ctx context.Context, whose *lineage, app model.AppRef, entry string) (name, release string, uid types.UID, err error) {
	kind, object, _ := strings.Cut(entry, "/")
	mapping, err := a.mapping(ctx, schema.ParseGroupKind(kind))
	if meta.IsNoMatchError(err) {
		return "", "", "", nil
	}
	if err != nil {
		return "", "", "", err
	}
	ns := namespaceOf(app.Project, app.Environment)
	o, err := a.dynamic.Resource(mapping.Resource).Namespace(ns).Get(ctx, object, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", "", "", nil
	}
	if err != nil {
		return "", "", "", err
	}
	name, release = whose.user(app, entry, o)
	return name, release, o.GetUID(), whose.err
}

func (a *api) recordedGone(ctx context.Context, namespace, entry string, uid types.UID) (bool, error) {
	kind, name, _ := strings.Cut(entry, "/")
	mapping, err := a.mapping(ctx, schema.ParseGroupKind(kind))
	if meta.IsNoMatchError(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	o, err := a.dynamic.Resource(mapping.Resource).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	return err == nil && o.GetUID() != uid, err
}

func (a *api) waitRollout(ctx context.Context, app model.App, t *items) error {
	waiting := "its workloads weren't read in time"
	err := poll(ctx, rolloutTimeout, time.Second, func(ctx context.Context) (bool, error) {
		w, err := a.rollingOut(ctx, app, t)
		if err != nil {
			return false, err
		}
		waiting = w
		return w == "", nil
	})
	if errors.Is(err, errNotInTime) {
		return fmt.Errorf("%s\n%s", waiting, a.appDiagnostics(ctx, app.Ref()))
	}
	return err
}

const deploymentKind = "deployment"

func containerOf(name string, labels map[string]string) string {
	container := labels[containerLabel]
	if container == "" || objectOf(labels[appLabel], container) != name {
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

func (a *api) rollingOut(ctx context.Context, app model.App, t *items) (string, error) {
	namespace := namespace(app)
	deployments, err := a.client.AppsV1().Deployments(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	sets, err := a.client.AppsV1().StatefulSets(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	daemons, err := a.client.AppsV1().DaemonSets(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	whose := a.lineage(ctx, namespace)
	var all []workload
	for _, d := range deployments.Items {
		if !whose.is(app.Ref(), &d) {
			continue
		}
		w := workload{kind: deploymentKind, name: d.Name, container: containerOf(d.Name, d.Spec.Template.Labels), want: 1, replicas: func(pods []corev1.Pod, sets []appsv1.ReplicaSet) replicas {
			return deploymentReplicas(d, sets, pods)
		}}
		if d.Spec.Replicas != nil {
			w.want = *d.Spec.Replicas
		}
		w.waiting, w.err = deploymentRollingOut(d)
		all = append(all, w)
	}
	for _, s := range sets.Items {
		if !whose.is(app.Ref(), &s) {
			continue
		}
		w := workload{kind: "statefulset", name: s.Name, want: 1, replicas: func(pods []corev1.Pod, _ []appsv1.ReplicaSet) replicas {
			return setReplicas(s.UID, s.Status.ReadyReplicas, pods)
		}}
		if s.Spec.Replicas != nil {
			w.want = *s.Spec.Replicas
		}
		w.waiting, w.err = statefulSetRollingOut(s)
		all = append(all, w)
	}
	for _, d := range daemons.Items {
		if !whose.is(app.Ref(), &d) {
			continue
		}
		w := workload{kind: "daemonset", name: d.Name, unseen: d.Status.ObservedGeneration == 0, want: d.Status.DesiredNumberScheduled, replicas: func(pods []corev1.Pod, _ []appsv1.ReplicaSet) replicas {
			return daemonSetReplicas(d, pods)
		}}
		w.waiting, w.err = daemonSetRollingOut(d)
		all = append(all, w)
	}
	if whose.err != nil {
		return "", whose.err
	}
	if now, err := a.rolloutItems(ctx, app, all); err == nil {
		t.are(now...)
	}

	for _, w := range all {
		if w.err != nil && w.kind == deploymentKind {
			return "", fmt.Errorf("%w\n%s", w.err, a.appDiagnostics(ctx, app.Ref()))
		}
		if w.err != nil || w.waiting != "" {
			return w.waiting, w.err
		}
	}
	return "", nil
}

func (a *api) rolloutItems(ctx context.Context, app model.App, all []workload) ([]item, error) {
	namespace := namespace(app)
	unsettled := func(w workload) bool { return w.waiting != "" || w.err != nil }
	var pods []corev1.Pod
	if slices.ContainsFunc(all, unsettled) {
		list, err := a.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, err
		}
		pods = list.Items
	}
	var sets []appsv1.ReplicaSet
	if slices.ContainsFunc(all, func(w workload) bool { return w.kind == deploymentKind && unsettled(w) }) {
		list, err := a.client.AppsV1().ReplicaSets(namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, err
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
			return nil, err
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
	return now, nil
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
	s := d.Status
	if d.Generation > s.ObservedGeneration {
		return fmt.Sprintf("deployment %s: its change isn't seen yet", d.Name), nil
	}
	for _, c := range s.Conditions {
		if c.Type == appsv1.DeploymentProgressing && c.Reason == "ProgressDeadlineExceeded" {
			return "", fmt.Errorf("deployment %s exceeded its progress deadline", d.Name)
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
	return plain(a.podsAndEvents(ctx, namespace, nil))
}

func (a *api) appDiagnostics(ctx context.Context, app model.AppRef) string {
	return plain(a.podsAndEvents(ctx, namespaceOf(app.Project, app.Environment), &app))
}

func (a *api) podsAndEvents(ctx context.Context, namespace string, app *model.AppRef) string {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	var b strings.Builder
	var controllers controllers
	if app != nil {
		bounded, cancel := context.WithTimeout(ctx, stoppingRead)
		controllers, _ = a.controllers(bounded, namespace)
		cancel()
	}
	pods, err := a.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "its pods can't be listed: " + err.Error()
	}
	var record []string
	mine := func(metav1.Object) bool { return true }
	if app != nil {
		bounded, cancel := context.WithTimeout(ctx, stoppingRead)
		defer cancel()
		record, _ = a.record(bounded, *app, "")
		whose := a.lineage(bounded, namespace)
		mine = func(o metav1.Object) bool { return whose.is(*app, controllers.top(o)) }
	}
	others := map[types.UID]bool{}
	for uid, c := range controllers {
		others[uid] = !mine(c)
	}
	for _, p := range pods.Items {
		if others[p.UID] = !mine(&p); others[p.UID] {
			continue
		}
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
	if app != nil {
		events.Items = slices.DeleteFunc(events.Items, func(e corev1.Event) bool {
			o := e.InvolvedObject
			if other, known := others[o.UID]; known {
				return other
			}
			group, _ := schema.ParseGroupVersion(o.APIVersion)
			if has(record, schema.GroupKind{Group: group.Group, Kind: o.Kind}.String()+"/"+o.Name) {
				return false
			}
			of, _, _ := cutLast(o.Name, "-")
			return o.Kind != "Pod" || !slices.ContainsFunc(slices.Collect(maps.Values(controllers)), func(c metav1.Object) bool {
				return c.GetName() == of && !others[c.GetUID()]
			})
		})
	}
	for _, e := range events.Items[max(0, len(events.Items)-15):] {
		fmt.Fprintf(&b, "%s %s/%s: %s\n", e.Type, strings.ToLower(e.InvolvedObject.Kind), e.InvolvedObject.Name, e.Message)
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func cutLast(s, sep string) (before, after string, found bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+len(sep):], true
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

type chartState struct {
	generation int64
	job        string
}

func (a *api) chartState(ctx context.Context, app model.AppRef) (chartState, error) {
	var s chartState
	c, err := a.dynamic.Resource(helmCharts).Namespace(chartNamespace).Get(ctx, chartName(app), metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return s, err
	}
	if err == nil {
		s.generation = c.GetGeneration()
	}
	job, err := a.client.BatchV1().Jobs(chartNamespace).Get(ctx, chartJob(app), metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return s, err
	}
	if err == nil {
		s.job = string(job.UID)
	}
	return s, nil
}

func (a *api) waitChart(ctx context.Context, app model.AppRef, before chartState, t *items) error {
	now, err := a.chartState(ctx, app)
	if err != nil {
		return err
	}
	changed := now.generation != before.generation
	installed := func(ctx context.Context) (bool, error) {
		job, err := a.client.BatchV1().Jobs(chartNamespace).Get(ctx, chartJob(app), metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if changed && string(job.UID) == before.job {
			return false, nil
		}
		if job.Status.Succeeded >= 1 {
			return true, nil
		}
		if job.Status.Failed >= chartFailures {
			return false, fmt.Errorf("its chart's install failed:\n%s", a.jobLog(ctx, job.Name))
		}
		return false, nil
	}
	err = poll(ctx, rolloutTimeout, time.Second, func(ctx context.Context) (bool, error) {
		done, err := installed(ctx)
		if err == nil && !done {
			t.are(item{name: "chart", state: "installing"})
		}
		return done, err
	})
	if errors.Is(err, errNotInTime) {
		return errors.New("its chart isn't installed yet")
	}
	if err == nil {
		t.are(item{name: "chart", state: "installed", done: true})
	}
	return err
}

func (a *api) jobLog(ctx context.Context, name string) string {
	pods, err := a.client.CoreV1().Pods(chartNamespace).List(ctx, metav1.ListOptions{LabelSelector: "job-name=" + name})
	if err != nil {
		return "its log can't be read: " + err.Error()
	}
	if len(pods.Items) == 0 {
		return "it has no log"
	}
	newest := slices.MaxFunc(pods.Items, func(x, y corev1.Pod) int { return x.CreationTimestamp.Compare(y.CreationTimestamp.Time) })
	tail := int64(20)
	log, err := a.client.CoreV1().Pods(chartNamespace).GetLogs(newest.Name, &corev1.PodLogOptions{TailLines: &tail}).DoRaw(ctx)
	if err != nil {
		return "its log can't be read: " + err.Error()
	}
	return plain(strings.TrimSpace(string(log)))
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
	if _, _, err := a.find(ctx, app); err != nil {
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
	ns := namespaceOf(app.Project, app.Environment)
	ingresses, err := a.client.NetworkingV1().Ingresses(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	secrets := map[string]string{}
	whose := a.lineage(ctx, ns)
	for _, i := range ingresses.Items {
		if !whose.is(app, &i) {
			continue
		}
		for _, tls := range i.Spec.TLS {
			for _, host := range tls.Hosts {
				secrets[host] = tls.SecretName
			}
		}
	}
	if whose.err != nil {
		return nil, whose.err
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

func (a *api) find(ctx context.Context, app model.AppRef) (string, types.UID, error) {
	name := namespaceOf(app.Project, app.Environment)
	if _, err := a.environmentsNamespace(ctx, app.Project, app.Environment); errors.Is(err, orchestrator.ErrNoEnvironment) {
		return "", "", orchestrator.ErrNoApp
	} else if err != nil {
		return "", "", fmt.Errorf("looking for %s: %w", app.Name, err)
	}
	record, err := a.client.CoreV1().ConfigMaps(name).Get(ctx, recordOf(app.Name), metav1.GetOptions{})
	if apierrors.IsNotFound(err) || err == nil && record.Labels[appLabel] != app.Name {
		return "", "", orchestrator.ErrNoApp
	}
	if err != nil {
		return "", "", fmt.Errorf("looking for %s: %w", app.Name, err)
	}
	return name, record.UID, nil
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
	ns, record, err := a.find(ctx, app)
	if err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.Removing})
	return a.removeApp(ctx, app, ns, record, tell)
}

func (a *api) removeApp(ctx context.Context, app model.AppRef, ns string, record types.UID, tell func(orchestrator.Progress)) error {
	told := items{tell: tell, step: orchestrator.Removing}
	failed := func(err error) error {
		told.fail()
		return fmt.Errorf("removing %s: %w", app.Name, err)
	}
	recorded, made, shared, err := a.left(ctx, app, record)
	if err != nil {
		return failed(err)
	}
	bounded, cancel := context.WithTimeout(ctx, stoppingRead)
	leaving, _ := a.podsOf(bounded, app)
	cancel()
	all := union(recorded, made)
	found := len(all) > len(recorded)
	there := map[string]types.UID{}
	whose := a.lineage(ctx, ns)
	for _, entry := range slices.Clone(all) {
		owner, release, uid, err := a.owner(ctx, whose, app, entry)
		if err != nil {
			return failed(fmt.Errorf("reading %s: %w", entry, err))
		}
		there[entry] = uid
		if uid == "" || owner != app.Name && owner+release != "" || has(shared, entry) {
			all = slices.DeleteFunc(all, func(e string) bool { return e == entry })
		}
	}
	if found {
		if err := a.writeRecord(ctx, app, all, false); err != nil {
			return failed(err)
		}
	}
	charted := false
	err = a.deleteCharts(ctx, app, func() {
		charted = true
		told.are(item{name: "chart", state: "uninstalling"})
	})
	if err != nil {
		told.fail()
		return fmt.Errorf("removing %s's chart: %w", app.Name, err)
	}
	if charted {
		told.are(item{name: "chart", state: "uninstalled", done: true})
	}
	kept := func(entry string) bool {
		return strings.HasPrefix(entry, "Secret/") || strings.HasPrefix(entry, claimKind+"/")
	}
	stopping := stoppingItems(slices.DeleteFunc(slices.Clone(leaving), func(p corev1.Pod) bool {
		return !isLeaving(p) && !has(all, "Pod/"+p.Name)
	}))
	for _, last := range []bool{false, true} {
		var entries []string
		for _, entry := range all {
			if kept(entry) == last {
				entries = append(entries, entry)
			}
		}
		foreground := metav1.DeletePropagationForeground
		for _, entry := range entries {
			if err := a.deleteRecorded(ctx, ns, entry, there[entry], metav1.DeleteOptions{PropagationPolicy: &foreground}); err != nil {
				return failed(fmt.Errorf("deleting %s: %w", entry, err))
			}
		}
		err = poll(ctx, rolloutTimeout, time.Second, func(ctx context.Context) (bool, error) {
			bounded, cancel := context.WithTimeout(ctx, stoppingRead)
			defer cancel()
			pods, err := a.client.CoreV1().Pods(ns).List(bounded, metav1.ListOptions{})
			if err == nil {
				pods.Items = slices.DeleteFunc(pods.Items, func(p corev1.Pod) bool {
					return !isLeaving(p) || !slices.ContainsFunc(leaving, func(l corev1.Pod) bool { return l.UID == p.UID })
				})
				stopping = stoppingItems(pods.Items)
			}
			told.are(stopping...)
			if err == nil && len(pods.Items) > 0 {
				return false, nil
			}
			for _, entry := range entries {
				if gone, err := a.recordedGone(ctx, ns, entry, there[entry]); err != nil || !gone {
					return false, err
				}
			}
			return true, nil
		})
		if err != nil {
			told.fail()
		}
		if errors.Is(err, errNotInTime) {
			return fmt.Errorf("removing %s: it is still there", app.Name)
		}
		if err != nil {
			return fmt.Errorf("removing %s: %w", app.Name, err)
		}
	}
	told.are()
	err = a.client.CoreV1().ConfigMaps(ns).Delete(ctx, recordOf(app.Name), metav1.DeleteOptions{Preconditions: metav1.NewUIDPreconditions(string(record))})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("removing %s: %w", app.Name, err)
	}
	return nil
}

func (b *Backend) RemoveEnvironment(ctx context.Context, e orchestrator.Environment, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.removeEnvironment(ctx, e, tell))
}

func (b *Backend) removeEnvironment(ctx context.Context, e orchestrator.Environment, tell func(orchestrator.Progress)) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	asRead := func() (*corev1.Namespace, []orchestrator.EnvironmentApp, error) {
		ns, apps, err := a.environment(ctx, e.Project, e.Name)
		switch {
		case err != nil:
			return nil, nil, err
		case string(ns.UID) != e.ID:
			return nil, nil, orchestrator.ErrNoEnvironment
		case slices.ContainsFunc(apps, func(app orchestrator.EnvironmentApp) bool { return !slices.Contains(e.Apps, app) }):
			return nil, nil, orchestrator.EnvironmentChanged(e.Project, e.Name)
		}
		return ns, apps, nil
	}
	ns, apps, err := asRead()
	if err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.Removing})
	for len(apps) > 0 {
		app := model.AppRef{Project: e.Project, Environment: e.Name, Name: apps[0].Name}
		err := a.removeApp(ctx, app, ns.Name, types.UID(apps[0].ID), func(p orchestrator.Progress) {
			p.App = app.Name
			tell(p)
		})
		if errors.Is(err, errRecordedAnew) {
			return orchestrator.EnvironmentChanged(e.Project, e.Name)
		}
		if err != nil {
			return err
		}
		removed := apps[0]
		if ns, apps, err = asRead(); err != nil {
			return err
		}
		if slices.Contains(apps, removed) {
			return fmt.Errorf("removing %s: it is still there", app.Name)
		}
	}
	namespaces := a.client.CoreV1().Namespaces()
	failed := func(err error) error {
		return fmt.Errorf("removing %s's environment %s: %w", e.Project, e.Name, err)
	}
	for try := 0; ; try++ {
		refused := namespaces.Delete(ctx, ns.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &ns.UID, ResourceVersion: &ns.ResourceVersion}})
		if refused == nil {
			break
		}
		if !apierrors.IsConflict(refused) && !apierrors.IsNotFound(refused) {
			return failed(refused)
		}
		now, err := namespaces.Get(ctx, ns.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) || err == nil && now.UID != ns.UID {
			return nil
		}
		if err != nil {
			return failed(err)
		}
		if now.ResourceVersion == ns.ResourceVersion || try == 4 {
			return failed(refused)
		}
		if ns, apps, err = a.environment(ctx, e.Project, e.Name); err != nil {
			return err
		}
		if string(ns.UID) != e.ID {
			return nil
		}
		if len(apps) > 0 {
			return orchestrator.EnvironmentChanged(e.Project, e.Name)
		}
	}
	left := ""
	err = poll(ctx, rolloutTimeout, time.Second, func(ctx context.Context) (bool, error) {
		now, err := namespaces.Get(ctx, ns.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil || now.UID != ns.UID {
			return err == nil, err
		}
		if left = remaining(now); left != "" {
			tell(orchestrator.Progress{Step: orchestrator.Removing, State: left})
		}
		return false, nil
	})
	switch {
	case errors.Is(err, errNotInTime) && left != "":
		return fmt.Errorf("removing %s's environment %s: it is still there: %s", e.Project, e.Name, left)
	case errors.Is(err, errNotInTime):
		return fmt.Errorf("removing %s's environment %s: it is still there", e.Project, e.Name)
	case err != nil:
		return failed(err)
	}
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
	return strings.Join(messages, "; ")
}

func (b *Backend) Environment(ctx context.Context, project, environment string) (orchestrator.Environment, error) {
	if ctx.Err() != nil {
		return orchestrator.Environment{}, context.Cause(ctx)
	}
	a, err := b.connect(ctx)
	if err != nil {
		return orchestrator.Environment{}, causeIfEnded(ctx, err)
	}
	ns, apps, err := a.environment(ctx, project, environment)
	if err != nil {
		return orchestrator.Environment{}, causeIfEnded(ctx, err)
	}
	return orchestrator.Environment{Project: project, Name: environment, ID: string(ns.UID), Apps: apps}, nil
}

func (a *api) environment(ctx context.Context, project, environment string) (*corev1.Namespace, []orchestrator.EnvironmentApp, error) {
	ns, err := a.environmentsNamespace(ctx, project, environment)
	if errors.Is(err, orchestrator.ErrNoEnvironment) {
		return nil, nil, err
	}
	if err != nil {
		return nil, nil, fmt.Errorf("looking for %s's environment %s: %w", project, environment, err)
	}
	records, err := a.client.CoreV1().ConfigMaps(ns.Name).List(ctx, metav1.ListOptions{LabelSelector: appLabel})
	if err != nil {
		return nil, nil, fmt.Errorf("looking for %s's environment %s: %w", project, environment, err)
	}
	var apps []orchestrator.EnvironmentApp
	for _, record := range records.Items {
		if isRecord(record) {
			apps = append(apps, orchestrator.EnvironmentApp{Name: record.Labels[appLabel], ID: string(record.UID)})
		}
	}
	slices.SortFunc(apps, func(a, b orchestrator.EnvironmentApp) int { return cmp.Compare(a.Name, b.Name) })
	return ns, apps, nil
}

func (a *api) environmentsNamespace(ctx context.Context, project, environment string) (*corev1.Namespace, error) {
	name := namespaceOf(project, environment)
	if ownNamespace(name) {
		return nil, orchestrator.ErrNoEnvironment
	}
	ns, err := a.client.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || err == nil && !maps.Equal(namespaceLabels(ns.Labels[projectLabel], ns.Labels[environmentLabel]), namespaceLabels(project, environment)) {
		return nil, orchestrator.ErrNoEnvironment
	}
	return ns, err
}

func isRecord(m corev1.ConfigMap) bool { return m.Name == recordOf(m.Labels[appLabel]) }

func isLeaving(p corev1.Pod) bool {
	ended := p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
	return p.DeletionTimestamp != nil || metav1.GetControllerOf(&p) != nil && !ended
}

func (a *api) left(ctx context.Context, app model.AppRef, as types.UID) (recorded, made, shared []string, err error) {
	ns := namespaceOf(app.Project, app.Environment)
	if recorded, err = a.record(ctx, app, as); err != nil {
		return nil, nil, nil, err
	}
	add := func(kind, name string) {
		if entry := kind + "/" + name; !has(made, entry) {
			made = append(made, entry)
		}
	}
	ingresses, err := a.client.NetworkingV1().Ingresses(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("listing %s's ingresses: %w", app.Name, err)
	}
	whose := a.lineage(ctx, ns)
	mine := func(o metav1.Object) bool { return whose.is(app, o) }
	for _, i := range ingresses.Items {
		if mine(&i) {
			continue
		}
		for _, tls := range i.Spec.TLS {
			if tls.SecretName != "" {
				shared = append(shared, "Secret/"+tls.SecretName)
			}
		}
	}
	for _, i := range ingresses.Items {
		if !mine(&i) {
			continue
		}
		for _, tls := range i.Spec.TLS {
			if tls.SecretName == "" || has(shared, "Secret/"+tls.SecretName) {
				continue
			}
			secret, err := a.client.CoreV1().Secrets(ns).Get(ctx, tls.SecretName, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				continue
			}
			if err != nil {
				return nil, nil, nil, fmt.Errorf("reading %s's certificates: %w", app.Name, err)
			}
			if _, issued := secret.Annotations[certificateAnnotation]; issued {
				add("Secret", secret.Name)
			}
		}
	}
	sets, err := a.client.AppsV1().StatefulSets(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("listing %s's statefulsets: %w", app.Name, err)
	}
	claims, err := a.client.CoreV1().PersistentVolumeClaims(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("listing %s's volumes: %w", app.Name, err)
	}
	for _, own := range []bool{false, true} {
		for _, s := range sets.Items {
			if mine(&s) != own {
				continue
			}
			for _, c := range claims.Items {
				switch entry := claimKind + "/" + c.Name; {
				case !ofSet(s, c.Name):
				case !own:
					shared = append(shared, entry)
				case !has(shared, entry):
					add(claimKind, c.Name)
				}
			}
		}
	}
	return recorded, made, shared, whose.err
}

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
