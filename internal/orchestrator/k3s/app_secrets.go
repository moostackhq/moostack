package k3s

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/moostackhq/moostack/internal/model"
)

const appManagedSecretsDataKey = "secrets.json"

func matchesAppLabels(ref model.AppRef, o metav1.Object) bool {
	if o == nil {
		return false
	}
	lbl := o.GetLabels()
	return ref.Project != "" && ref.Environment != "" && ref.Name != "" &&
		lbl[projectLabel] == ref.Project &&
		lbl[environmentLabel] == ref.Environment &&
		lbl[appLabel] == ref.Name
}

func (b *Backend) IsReservedScope(name string) bool {
	return ownNamespace(name)
}

func (b *Backend) AppSecrets(ctx context.Context, ref model.AppRef) (map[string]string, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if err := checkAppRef(ref); err != nil {
		return nil, err
	}
	a, err := b.connect(ctx)
	if err != nil {
		return nil, causeIfEnded(ctx, err)
	}
	ns := namespaceOf(ref)
	rec := a.objects()
	spaceObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]any{"name": ns},
	}}
	liveNS, err := rec.live(ctx, spaceObj)
	if err != nil {
		return nil, causeIfEnded(ctx, fmt.Errorf("reading %s's namespace: %w", ref, err))
	}
	if liveNS == nil || liveNS.GetDeletionTimestamp() != nil {
		return map[string]string{}, nil
	}
	if !matchesAppLabels(ref, liveNS) {
		return nil, fmt.Errorf("namespace/%s isn't owned by %s", ns, ref)
	}
	secObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   map[string]any{"name": appManagedSecretName, "namespace": ns},
	}}
	live, err := rec.live(ctx, secObj)
	if apierrors.IsForbidden(err) {
		if ensureErr := a.ensureAppAccess(ctx, model.App{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}, spaceObj); ensureErr == nil {
			live, err = rec.live(ctx, secObj)
		}
	}
	if err != nil {
		return nil, causeIfEnded(ctx, fmt.Errorf("reading %s's secrets: %w", ref, err))
	}
	if live == nil {
		return map[string]string{}, nil
	}
	if !matchesAppLabels(ref, live) {
		return nil, fmt.Errorf("secret/%s in %s isn't owned by %s", appManagedSecretName, ns, ref)
	}
	decoded, ok := decodeSecretData(live.Object)
	if !ok {
		return nil, fmt.Errorf("secret/%s in %s has invalid data", appManagedSecretName, ns)
	}
	if raw, hasBlob := decoded[appManagedSecretsDataKey]; hasBlob {
		out := map[string]string{}
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, fmt.Errorf("secret/%s in %s has invalid JSON data: %w", appManagedSecretName, ns, err)
		}
		return out, nil
	}
	out := make(map[string]string, len(decoded))
	for k, v := range decoded {
		out[k] = string(v)
	}
	return out, nil
}

func (b *Backend) PutAppSecrets(ctx context.Context, ref model.AppRef, secrets map[string]string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if err := checkAppRef(ref); err != nil {
		return err
	}
	for k := range secrets {
		if k == "" || len(k) > maxSecretKey {
			return fmt.Errorf("invalid secret key %q", k)
		}
	}
	a, err := b.connect(ctx)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	ns := namespaceOf(ref)
	rec := a.objects()
	liveNS, err := rec.live(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]any{"name": ns},
	}})
	if err != nil {
		return causeIfEnded(ctx, fmt.Errorf("reading %s's namespace: %w", ref, err))
	}
	if liveNS == nil {
		if len(secrets) == 0 {
			return nil
		}
		return fmt.Errorf("writing %s's secrets: namespace/%s does not exist", ref, ns)
	}
	if !matchesAppLabels(ref, liveNS) {
		return fmt.Errorf("namespace/%s isn't owned by %s", ns, ref)
	}
	if liveNS.GetDeletionTimestamp() != nil {
		if len(secrets) == 0 {
			return nil
		}
		return fmt.Errorf("writing %s's secrets: namespace/%s is terminating", ref, ns)
	}
	if len(secrets) == 0 {
		entry := objectEntry{
			gk:        schema.GroupKind{Kind: "Secret"},
			namespace: ns,
			name:      appManagedSecretName,
		}
		err := rec.deleteOwned(ctx, entry, func(live metav1.Object) bool {
			return matchesAppLabels(ref, live)
		})
		if err != nil && !apierrors.IsNotFound(err) {
			return causeIfEnded(ctx, fmt.Errorf("deleting %s's secrets: %w", ref, err))
		}
		return nil
	}
	blob, err := json.Marshal(secrets)
	if err != nil {
		return fmt.Errorf("encoding %s's secrets: %w", ref, err)
	}
	encoded := map[string]any{
		appManagedSecretsDataKey: base64.StdEncoding.EncodeToString(blob),
	}
	want := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      appManagedSecretName,
			"namespace": ns,
			"labels":    appLabelsAny(ref),
		},
		"type": "Opaque",
		"data": encoded,
	}}
	r, err := rec.resource(ctx, want)
	if err != nil {
		return causeIfEnded(ctx, err)
	}
	for attempt := range 3 {
		live, err := rec.live(ctx, want)
		if err != nil {
			return causeIfEnded(ctx, fmt.Errorf("reading %s's secrets: %w", ref, err))
		}
		if live == nil {
			if _, err := r.Create(ctx, want, metav1.CreateOptions{FieldManager: fieldManager}); err != nil {
				if apierrors.IsAlreadyExists(err) && attempt < 2 {
					continue
				}
				return causeIfEnded(ctx, fmt.Errorf("writing %s's secrets: %w", ref, err))
			}
			return nil
		}
		if live.GetDeletionTimestamp() != nil {
			return fmt.Errorf("secret/%s in %s is being deleted", appManagedSecretName, ns)
		}
		if !matchesAppLabels(ref, live) {
			return fmt.Errorf("secret/%s in %s isn't owned by %s", appManagedSecretName, ns, ref)
		}
		upd := want.DeepCopy()
		upd.SetResourceVersion(live.GetResourceVersion())
		if _, err := r.Update(ctx, upd, metav1.UpdateOptions{FieldManager: fieldManager}); err != nil {
			if apierrors.IsConflict(err) && attempt < 2 {
				continue
			}
			return causeIfEnded(ctx, fmt.Errorf("writing %s's secrets: %w", ref, err))
		}
		return nil
	}
	return fmt.Errorf("writing %s's secrets: conflict retries exhausted", ref)
}

func checkAppRef(ref model.AppRef) error {
	if err := model.CheckName(ref.Project); err != nil {
		return fmt.Errorf("project: %w", err)
	}
	if err := model.CheckName(ref.Environment); err != nil {
		return fmt.Errorf("environment: %w", err)
	}
	if err := model.CheckName(ref.Name); err != nil {
		return fmt.Errorf("name: %w", err)
	}
	ns := namespaceOf(ref)
	if ownNamespace(ns) {
		return fmt.Errorf("project, environment and name: %q is a namespace of the cluster's own", ns)
	}
	if len(ns) > maxName {
		return fmt.Errorf("project, environment and name: %s is longer than %d characters", ns, maxName)
	}
	return nil
}
