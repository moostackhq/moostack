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
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/validation/path"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"

	"github.com/moostackhq/moostack/internal/model"
)

type objectReconciler struct {
	a *api
}

func (a *api) objects() objectReconciler {
	return objectReconciler{a: a}
}

type objectEntry struct {
	gk        schema.GroupKind
	namespace string
	name      string
}

func (e objectEntry) String() string {
	return e.gk.String() + "/" + e.namespace + "/" + e.name
}

func (e objectEntry) scopedKey() string {
	return e.gk.String() + "/" + e.name
}

func (e objectEntry) kindAndName() string {
	return strings.ToLower(e.gk.Kind) + "/" + e.name
}

func (e objectEntry) equal(other objectEntry) bool {
	return e.name == other.name && e.namespace == other.namespace && strings.EqualFold(e.gk.String(), other.gk.String())
}

func (e objectEntry) normKey() objectEntry {
	return objectEntry{
		gk:        schema.GroupKind{Group: strings.ToLower(e.gk.Group), Kind: strings.ToLower(e.gk.Kind)},
		namespace: e.namespace,
		name:      e.name,
	}
}

func (e objectEntry) isKind(group, kind string) bool {
	return strings.EqualFold(e.gk.Group, group) && strings.EqualFold(e.gk.Kind, kind)
}

func objectEntryOf(o *unstructured.Unstructured) objectEntry {
	return objectEntry{
		gk:        o.GroupVersionKind().GroupKind(),
		namespace: o.GetNamespace(),
		name:      o.GetName(),
	}
}

func entriesOf(objs []*unstructured.Unstructured) []objectEntry {
	entries := make([]objectEntry, 0, len(objs))
	for _, o := range objs {
		entries = append(entries, objectEntryOf(o))
	}
	return entries
}

func hasEntry(entries []objectEntry, entry objectEntry) bool {
	return slices.ContainsFunc(entries, entry.equal)
}

func unionEntries(entries, more []objectEntry) []objectEntry {
	all := slices.Clone(entries)
	for _, entry := range more {
		if !hasEntry(all, entry) {
			all = append(all, entry)
		}
	}
	return all
}

func parseGroupKindToken(kind string) (schema.GroupKind, bool) {
	if kind == "" || strings.ContainsAny(kind, " \t\r\n/") {
		return schema.GroupKind{}, false
	}
	gk := schema.ParseGroupKind(kind)
	if gk.Kind == "" || gk.String() != kind {
		return schema.GroupKind{}, false
	}
	return gk, true
}

func parseClusterEntry(line string) (objectEntry, bool) {
	if strings.ContainsAny(line, "\r\n") {
		return objectEntry{}, false
	}
	kind, rest, ok := strings.Cut(line, "/")
	if !ok {
		return objectEntry{}, false
	}
	gk, ok := parseGroupKindToken(kind)
	if !ok {
		return objectEntry{}, false
	}
	ns, name, ok := strings.Cut(rest, "/")
	if !ok || name == "" || len(path.IsValidPathSegmentName(name)) > 0 {
		return objectEntry{}, false
	}
	if ns != "" && len(path.IsValidPathSegmentName(ns)) > 0 {
		return objectEntry{}, false
	}
	return objectEntry{gk: gk, namespace: ns, name: name}, true
}

func formatRecordLines(entries []objectEntry, scoped bool) string {
	lines := make([]string, 0, len(entries))
	for _, e := range entries {
		if scoped {
			lines = append(lines, e.scopedKey())
		} else {
			lines = append(lines, e.String())
		}
	}
	return strings.Join(lines, "\n")
}

type recordSpec struct {
	namespace string
	name      string
	scoped    bool
	labels    map[string]any
	extraData map[string]string
	owned     func(metav1.Object) bool
	check     func(*unstructured.Unstructured) error
	readLabel string
}

type recordSnapshot struct {
	defaultHosts string
	hasLabel     bool
}

func recordObject(spec recordSpec, entries []objectEntry) *unstructured.Unstructured {
	data := make(map[string]any, len(spec.extraData)+1)
	for k, v := range spec.extraData {
		data[k] = v
	}
	data["objects"] = formatRecordLines(entries, spec.scoped)
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      spec.name,
			"namespace": spec.namespace,
			"labels":    maps.Clone(spec.labels),
		},
		"data": data,
	}}
}

func appRecordSpec(app model.AppRef, snap recordSnapshot) recordSpec {
	var extra map[string]string
	if snap.defaultHosts != "" {
		extra = map[string]string{"default-hosts": snap.defaultHosts}
	}
	return recordSpec{
		namespace: namespaceOf(app),
		name:      appStateName,
		scoped:    true,
		labels:    appStateLabels(app, snap.hasLabel),
		extraData: extra,
		owned:     func(live metav1.Object) bool { return ownedBy(app, live) },
		check:     refuseAppTerminating(app, nil),
		readLabel: fmt.Sprintf("what %s's last deploy applied", app.Name),
	}
}

func appStateObject(app model.App, entries []objectEntry, snap recordSnapshot) *unstructured.Unstructured {
	return recordObject(appRecordSpec(app.Ref(), snap), entries)
}

func (rec objectReconciler) parseScopedEntries(ctx context.Context, namespace, readLabel, raw string) ([]objectEntry, error) {
	var entries []objectEntry
	mapped := map[schema.GroupKind]*meta.RESTMapping{}
	for _, line := range strings.Split(raw, "\n") {
		if strings.ContainsAny(line, "\r\n") {
			continue
		}
		kind, name, ok := strings.Cut(line, "/")
		if !ok || name == "" || len(path.IsValidPathSegmentName(name)) > 0 {
			continue
		}
		gk, ok := parseGroupKindToken(kind)
		if !ok {
			continue
		}
		lookupGK := schema.GroupKind{Group: strings.ToLower(gk.Group), Kind: strings.ToLower(gk.Kind)}
		mapping, seen := mapped[lookupGK]
		if !seen {
			var err error
			if mapping, err = rec.a.mapping(ctx, lookupGK); err != nil && !meta.IsNoMatchError(err) {
				return nil, fmt.Errorf("reading %s: %w", readLabel, err)
			}
			mapped[lookupGK] = mapping
		}
		if mapping != nil && mapping.Scope.Name() != meta.RESTScopeNameNamespace {
			continue
		}
		if mapping != nil {
			named, err := rec.a.mapper.KindForWithContext(ctx, mapping.Resource)
			if err != nil {
				return nil, fmt.Errorf("reading %s: %w", readLabel, err)
			}
			gk = named.GroupKind()
		}
		entries = append(entries, objectEntry{gk: gk, namespace: namespace, name: name})
	}
	return entries, nil
}

func (rec objectReconciler) readRecord(ctx context.Context, spec recordSpec) ([]objectEntry, *corev1.ConfigMap, bool, error) {
	cm, err := rec.a.client.CoreV1().ConfigMaps(spec.namespace).Get(ctx, spec.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, fmt.Errorf("reading %s: %w", spec.readLabel, err)
	}
	if spec.owned != nil && !spec.owned(cm) {
		return nil, nil, false, nil
	}
	if spec.scoped {
		entries, err := rec.parseScopedEntries(ctx, spec.namespace, spec.readLabel, cm.Data["objects"])
		if err != nil {
			return nil, nil, false, err
		}
		return entries, cm, true, nil
	}
	var entries []objectEntry
	for _, line := range strings.Split(cm.Data["objects"], "\n") {
		if entry, ok := parseClusterEntry(line); ok {
			entries = append(entries, entry)
		}
	}
	return entries, cm, true, nil
}

func (rec objectReconciler) writeRecord(ctx context.Context, spec recordSpec, entries []objectEntry) error {
	return rec.put(ctx, recordObject(spec, entries), putOptions{check: spec.check})
}

func (rec objectReconciler) readAppRecord(ctx context.Context, app model.AppRef) ([]objectEntry, recordSnapshot, error) {
	entries, cm, ok, err := rec.readRecord(ctx, appRecordSpec(app, recordSnapshot{}))
	if err != nil || !ok {
		return nil, recordSnapshot{}, err
	}
	return entries, recordSnapshot{
		defaultHosts: cm.Data["default-hosts"],
		hasLabel:     cm.Labels[defaultHostsLabel] == "true",
	}, nil
}

func (rec objectReconciler) writeAppRecord(ctx context.Context, app model.AppRef, entries []objectEntry, snap recordSnapshot) error {
	if err := rec.writeRecord(ctx, appRecordSpec(app, snap), entries); err != nil {
		return fmt.Errorf("recording %s's objects: %w", app.Name, err)
	}
	return nil
}

func (rec objectReconciler) updateAppRecord(ctx context.Context, m *corev1.ConfigMap, entries []objectEntry) (*corev1.ConfigMap, error) {
	m = m.DeepCopy()
	if m.Data == nil {
		m.Data = map[string]string{}
	}
	m.Data["objects"] = formatRecordLines(entries, true)
	written, err := rec.a.client.CoreV1().ConfigMaps(m.Namespace).Update(ctx, m, metav1.UpdateOptions{FieldManager: fieldManager})
	if isGone(err, "configmaps") {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("recording %s's objects: %w", m.Labels[appLabel], err)
	}
	return written, nil
}

func isGone(err error, kind string) bool {
	var status apierrors.APIStatus
	return apierrors.IsNotFound(err) && errors.As(err, &status) && status.Status().Details != nil && status.Status().Details.Kind == kind
}

func isRecord(m corev1.ConfigMap) bool { return m.Name == appStateName }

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

func (rec objectReconciler) resource(ctx context.Context, o *unstructured.Unstructured) (dynamic.ResourceInterface, error) {
	gvk := o.GroupVersionKind()
	mapping, err := rec.a.mapping(ctx, gvk.GroupKind(), gvk.Version)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", kindAndName(o), err)
	}
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		return rec.a.dynamic.Resource(mapping.Resource).Namespace(o.GetNamespace()), nil
	}
	return rec.a.dynamic.Resource(mapping.Resource), nil
}

func (rec objectReconciler) entryResource(ctx context.Context, entry objectEntry) (dynamic.ResourceInterface, bool, error) {
	mapping, err := rec.a.mapping(ctx, entry.gk)
	if meta.IsNoMatchError(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		if entry.namespace == "" {
			return nil, false, nil
		}
		return rec.a.dynamic.Resource(mapping.Resource).Namespace(entry.namespace), true, nil
	}
	if entry.namespace != "" {
		return nil, false, nil
	}
	return rec.a.dynamic.Resource(mapping.Resource), true, nil
}

func (rec objectReconciler) live(ctx context.Context, o *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	r, err := rec.resource(ctx, o)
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

func (rec objectReconciler) preflight(ctx context.Context, objs []*unstructured.Unstructured, check func(*unstructured.Unstructured) error) error {
	for _, o := range objs {
		live, err := rec.live(ctx, o)
		if err != nil {
			return err
		}
		if live == nil || check == nil {
			continue
		}
		if err := check(live); err != nil {
			return err
		}
	}
	return nil
}

type existing struct {
	leaving bool
	lost    error
}

type existingSet map[objectEntry]existing

func (s existingSet) get(entry objectEntry) (existing, bool) {
	v, ok := s[entry.normKey()]
	return v, ok
}

func (rec objectReconciler) existingInNamespace(ctx context.Context, ns string, entries []objectEntry) (existingSet, error) {
	listed := map[schema.GroupVersionResource]map[string]*metav1.PartialObjectMetadata{}
	there := existingSet{}
	mapped := map[schema.GroupKind]*meta.RESTMapping{}
	lost := map[schema.GroupVersionResource]error{}
	for _, entry := range entries {
		if entry.namespace != "" && entry.namespace != ns {
			continue
		}
		lookupGK := schema.GroupKind{Group: strings.ToLower(entry.gk.Group), Kind: strings.ToLower(entry.gk.Kind)}
		mapping, seen := mapped[lookupGK]
		if !seen {
			var err error
			if mapping, err = rec.a.mapping(ctx, lookupGK); err != nil && !meta.IsNoMatchError(err) {
				return nil, fmt.Errorf("reading %s: %w", entry.scopedKey(), err)
			}
			mapped[lookupGK] = mapping
		}
		if mapping == nil || mapping.Scope.Name() != meta.RESTScopeNameNamespace {
			continue
		}
		kept := rec.a.listed.Resource(mapping.Resource).Namespace(ns)
		objects, read := listed[mapping.Resource]
		if !read {
			list, err := kept.List(ctx, metav1.ListOptions{})
			switch {
			case apierrors.IsForbidden(err), apierrors.IsMethodNotSupported(err):
			case apierrors.IsNotFound(err):
				lost[mapping.Resource] = err
			case err != nil:
				return nil, fmt.Errorf("reading %s: %w", entry.scopedKey(), err)
			default:
				objects = map[string]*metav1.PartialObjectMetadata{}
				for i := range list.Items {
					objects[list.Items[i].Name] = &list.Items[i]
				}
			}
			listed[mapping.Resource] = objects
		}
		key := entry.normKey()
		key.namespace = ns
		if gone := lost[mapping.Resource]; gone != nil {
			there[key] = existing{lost: gone}
			continue
		}
		o, is := objects[entry.name]
		if objects == nil {
			var err error
			o, err = kept.Get(ctx, entry.name, metav1.GetOptions{})
			if is = err == nil; err != nil && !apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("reading %s: %w", entry.scopedKey(), err)
			}
		}
		if !is {
			continue
		}
		there[key] = existing{leaving: o.DeletionTimestamp != nil}
	}
	return there, nil
}

type knownObject struct {
	known bool
	uid   types.UID
	rv    string
}

type preApplyFunc func(ctx context.Context, r dynamic.ResourceInterface, o, live *unstructured.Unstructured, uid types.UID, rv string) (*unstructured.Unstructured, bool, error)

type putOptions struct {
	hint     knownObject
	check    func(live *unstructured.Unstructured) error
	preApply preApplyFunc
}

func (rec objectReconciler) put(ctx context.Context, o *unstructured.Unstructured, opts putOptions) error {
	r, err := rec.resource(ctx, o)
	if err != nil {
		return err
	}
	until := time.Now().Add(changeTimeout)
	var changed error
	var kept types.UID
	hint := opts.hint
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
			live, err = rec.live(ctx, o)
			if err != nil {
				return err
			}
			if live != nil {
				if opts.check != nil {
					if err := opts.check(live); err != nil {
						return err
					}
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
			} else if live != nil && opts.preApply != nil {
				patched, didPatch, patchErr := opts.preApply(ctx, r, o, live, uid, rv)
				if patchErr != nil {
					err = patchErr
					retryInvalid = didPatch && apierrors.IsInvalid(patchErr)
				} else if didPatch && patched != nil {
					rv = patched.GetResourceVersion()
				}
			}
			if err == nil {
				applyObj := o.DeepCopy()
				applyObj.SetUID(uid)
				applyObj.SetResourceVersion(rv)
				var applied *unstructured.Unstructured
				applied, err = r.Apply(ctx, applyObj.GetName(), applyObj, metav1.ApplyOptions{FieldManager: fieldManager, Force: true})
				if err == nil {
					return rec.asApplied(ctx, r, applied)
				}
			}
			if fromHint && (apierrors.IsConflict(err) || apierrors.IsNotFound(err)) {
				continue
			}
			if !apierrors.IsConflict(err) && !retryInvalid {
				return fmt.Errorf("%s: %w", kindAndName(o), err)
			}
			now, read := rec.live(ctx, o)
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

func (rec objectReconciler) asApplied(ctx context.Context, r dynamic.ResourceInterface, o *unstructured.Unstructured) error {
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
		if made != "" {
			patch = append([]map[string]any{
				{"op": "test", "path": "/metadata/uid", "value": string(made)},
			}, patch...)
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

func refuseAppTerminating(app model.AppRef, want *unstructured.Unstructured) func(*unstructured.Unstructured) error {
	return func(live *unstructured.Unstructured) error {
		if live.GetDeletionTimestamp() == nil {
			return nil
		}
		target := live
		if want != nil {
			target = want
		}
		return terminatingErr(target, app)
	}
}

func refuseClusterTerminating(live *unstructured.Unstructured) error {
	if live.GetDeletionTimestamp() == nil {
		return nil
	}
	return fmt.Errorf("%s %w; retry once it is gone", kindAndName(live), errObjectTerminating)
}

func refuseForeignOrTerminating(owned func(metav1.Object) bool) func(*unstructured.Unstructured) error {
	return func(live *unstructured.Unstructured) error {
		if err := refuseClusterTerminating(live); err != nil {
			return err
		}
		if !owned(live) {
			return fmt.Errorf("%s already exists and is not managed by moostack", kindAndName(live))
		}
		return nil
	}
}

func (rec objectReconciler) putApp(ctx context.Context, app model.AppRef, o *unstructured.Unstructured) error {
	if isImmutableSecret(o) {
		return rec.putImmutableSecret(ctx, app, o)
	}
	return rec.put(ctx, o, putOptions{check: refuseAppTerminating(app, o)})
}

func isImmutableSecret(o *unstructured.Unstructured) bool {
	if o.GetAPIVersion() != "v1" || o.GetKind() != "Secret" {
		return false
	}
	immutable, found, err := unstructured.NestedBool(o.Object, "immutable")
	return err == nil && found && immutable
}

func (rec objectReconciler) putImmutableSecret(ctx context.Context, app model.AppRef, o *unstructured.Unstructured) error {
	r, err := rec.resource(ctx, o)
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
		live, err := rec.live(ctx, o)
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

func (rec objectReconciler) ownedUID(ctx context.Context, entry objectEntry, owned func(metav1.Object) bool) (types.UID, error) {
	mapping, err := rec.a.mapping(ctx, entry.gk)
	if meta.IsNoMatchError(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var client metadata.ResourceInterface = rec.a.listed.Resource(mapping.Resource)
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		if entry.namespace == "" {
			return "", nil
		}
		client = rec.a.listed.Resource(mapping.Resource).Namespace(entry.namespace)
	} else if entry.namespace != "" {
		return "", nil
	}
	o, err := client.Get(ctx, entry.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if owned != nil && !owned(o) {
		return "", nil
	}
	return o.GetUID(), nil
}

func (rec objectReconciler) deleteByUID(ctx context.Context, entry objectEntry, uid types.UID, ignoreConflict bool) error {
	if uid == "" {
		return fmt.Errorf("deleting %s: missing object UID", entry.kindAndName())
	}
	r, ok, err := rec.entryResource(ctx, entry)
	if err != nil || !ok {
		return err
	}
	err = r.Delete(ctx, entry.name, metav1.DeleteOptions{
		Preconditions: metav1.NewUIDPreconditions(string(uid)),
	})
	if apierrors.IsNotFound(err) || (ignoreConflict && apierrors.IsConflict(err)) {
		return nil
	}
	return err
}

func (rec objectReconciler) deleteByVersion(ctx context.Context, entry objectEntry, uid types.UID, rv string) (error, error) {
	if uid == "" {
		return nil, fmt.Errorf("deleting %s: missing object UID", entry.kindAndName())
	}
	r, ok, err := rec.entryResource(ctx, entry)
	if err != nil || !ok {
		return nil, err
	}
	pre := &metav1.Preconditions{UID: &uid}
	if rv != "" {
		pre.ResourceVersion = &rv
	}
	err = r.Delete(ctx, entry.name, metav1.DeleteOptions{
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

func (rec objectReconciler) deleteOwned(ctx context.Context, entry objectEntry, owned func(metav1.Object) bool) error {
	r, ok, err := rec.entryResource(ctx, entry)
	if err != nil || !ok {
		return err
	}
	live, err := r.Get(ctx, entry.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if owned != nil && !owned(live) {
		return nil
	}
	uid := live.GetUID()
	if uid == "" {
		return fmt.Errorf("deleting %s: missing object UID", entry.kindAndName())
	}
	err = r.Delete(ctx, entry.name, metav1.DeleteOptions{
		Preconditions: metav1.NewUIDPreconditions(string(uid)),
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if apierrors.IsConflict(err) {
		if _, gerr := r.Get(ctx, entry.name, metav1.GetOptions{}); apierrors.IsNotFound(gerr) {
			return nil
		}
	}
	return err
}

func (rec objectReconciler) pruneOwned(ctx context.Context, candidates, keep []objectEntry, owned func(metav1.Object) bool, formatErr func(objectEntry, error) error) error {
	for _, entry := range candidates {
		if hasEntry(keep, entry) {
			continue
		}
		if err := rec.deleteOwned(ctx, entry, owned); err != nil {
			if formatErr != nil {
				return formatErr(entry, err)
			}
			return err
		}
	}
	return nil
}
