package k3s

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	networkingv1 "k8s.io/api/networking/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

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

func (a *api) serveDefaultHosts(ctx context.Context, app model.AppRef, asking []asker, hosts []string, known []*networkingv1.Ingress) error {
	rec := a.objects()
	ns := namespaceOf(app)
	ingresses := make([]*unstructured.Unstructured, len(asking))
	for n, o := range asking {
		ingresses[n] = &unstructured.Unstructured{Object: defaultHostIngress(app, o.route, o.paths, hosts[n])}
	}
	entries := entriesOf(ingresses)
	m, err := a.client.CoreV1().ConfigMaps(ns).Get(ctx, appStateName, metav1.GetOptions{})
	if isGone(err, "configmaps") || err == nil && m.Labels[appLabel] != app.Name {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading what %s's last deploy applied: %w", app.Name, err)
	}
	record, err := rec.parseScopedEntries(ctx, ns, fmt.Sprintf("what %s's last deploy applied", app.Name), m.Data["objects"])
	if err != nil {
		return err
	}
	if hosts[0] != "" {
		inRecord := make(map[objectEntry]struct{}, len(record))
		for _, e := range record {
			inRecord[e.normKey()] = struct{}{}
		}
		all := slices.Clone(record)
		added := make([]bool, len(entries))
		for n, entry := range entries {
			key := entry.normKey()
			if _, ok := inRecord[key]; !ok {
				inRecord[key] = struct{}{}
				all = append(all, entry)
				added[n] = true
			}
		}
		if len(all) > len(record) {
			if m, err = rec.updateAppRecord(ctx, m, all); m == nil {
				return err
			}
		}
		taken := make([]bool, len(entries))
		if err := each(ctx, len(ingresses), 16, func(ctx context.Context, n int) error {
			hint := knownObject{known: true}
			if live := known[n]; live != nil && ownedDefaultHostIngress(app, live) && live.DeletionTimestamp == nil {
				hint.uid, hint.rv = live.UID, live.ResourceVersion
			}
			putErr := rec.put(ctx, ingresses[n], putOptions{
				hint: hint,
				check: func(live *unstructured.Unstructured) error {
					if ownedDefaultHostIngress(app, live) {
						return nil
					}
					return defaultHostTaken(app, asking[n].route, appOf(live))
				},
			})
			var takenErr defaultHostTakenError
			if errors.As(putErr, &takenErr) {
				taken[n] = true
			}
			return putErr
		}); err != nil {
			rollback := make(map[objectEntry]struct{})
			for n, entry := range entries {
				if added[n] && taken[n] {
					rollback[entry.normKey()] = struct{}{}
				}
			}
			if len(rollback) > 0 {
				cleaned := slices.DeleteFunc(slices.Clone(all), func(e objectEntry) bool { _, ok := rollback[e.normKey()]; return ok })
				_, _ = rec.updateAppRecord(ctx, m, cleaned)
			}
			return err
		}
		_, err := a.client.CoreV1().ConfigMaps(ns).Get(ctx, appStateName, metav1.GetOptions{})
		if !isGone(err, "configmaps") {
			return err
		}
		known = nil
	}
	inRecord := make(map[objectEntry]struct{}, len(record))
	for _, e := range record {
		inRecord[e.normKey()] = struct{}{}
	}
	dropped := make([]bool, len(entries))
	if err := each(ctx, len(entries), 16, func(ctx context.Context, n int) error {
		var live metav1.Object
		if known != nil && known[n] != nil {
			live = known[n]
		} else {
			if known != nil {
				if _, ok := inRecord[entries[n].normKey()]; !ok {
					return nil
				}
			}
			u, err := rec.live(ctx, ingresses[n])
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
			conflictErr, err := rec.deleteByVersion(ctx, entries[n], live.GetUID(), live.GetResourceVersion())
			if err != nil {
				return fmt.Errorf("deleting %s: %w", kindAndName(ingresses[n]), err)
			}
			if conflictErr == nil {
				dropped[n] = true
				return nil
			}
			lastConflict = conflictErr
			u, err := rec.live(ctx, ingresses[n])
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
	toDrop := make(map[objectEntry]struct{}, len(entries))
	for n, e := range entries {
		if dropped[n] {
			toDrop[e.normKey()] = struct{}{}
		}
	}
	kept := slices.DeleteFunc(slices.Clone(record), func(e objectEntry) bool { _, ok := toDrop[e.normKey()]; return ok })
	if len(kept) == len(record) {
		return nil
	}
	_, err = rec.updateAppRecord(ctx, m, kept)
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
