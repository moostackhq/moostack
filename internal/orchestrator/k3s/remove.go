package k3s

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func matchesAppNamespace(ns *corev1.Namespace, app model.AppRef) bool {
	return app.Project != "" && app.Environment != "" && app.Name != "" &&
		ns.Labels[projectLabel] == app.Project &&
		ns.Labels[environmentLabel] == app.Environment &&
		ns.Labels[appLabel] == app.Name
}

func (a *api) appNamespace(ctx context.Context, app model.AppRef) (*corev1.Namespace, error) {
	if app.Project == "" || app.Environment == "" || app.Name == "" {
		return nil, orchestrator.ErrNoApp
	}
	name := namespaceOf(app)
	if ownNamespace(name) || len(validation.IsDNS1123Label(name)) > 0 {
		return nil, orchestrator.ErrNoApp
	}
	ns, err := a.client.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || err == nil && !matchesAppNamespace(ns, app) {
		return nil, orchestrator.ErrNoApp
	}
	if err != nil {
		return nil, fmt.Errorf("looking for %s: %w", app.Name, err)
	}
	return ns, nil
}

func (a *api) find(ctx context.Context, app model.AppRef) (string, error) {
	ns, err := a.appNamespace(ctx, app)
	if err != nil {
		return "", err
	}
	return ns.Name, nil
}

func (b *Backend) Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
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
	ns, err := a.appNamespace(ctx, app)
	if err != nil {
		return err
	}
	namespaces := a.client.CoreV1().Namespaces()
	if ns.DeletionTimestamp == nil {
		for try := 0; ; try++ {
			refused := namespaces.Delete(ctx, ns.Name, metav1.DeleteOptions{
				Preconditions: &metav1.Preconditions{UID: &ns.UID, ResourceVersion: &ns.ResourceVersion},
			})
			if refused == nil {
				break
			}
			if !apierrors.IsConflict(refused) && !apierrors.IsNotFound(refused) {
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				return fmt.Errorf("removing %s: %w", app.Name, refused)
			}
			now, err := namespaces.Get(ctx, ns.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) || err == nil && now.UID != ns.UID {
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				return nil
			}
			if err != nil {
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				return fmt.Errorf("removing %s: %w", app.Name, err)
			}
			if !matchesAppNamespace(now, app) {
				return orchestrator.ErrNoApp
			}
			if now.DeletionTimestamp != nil {
				ns = now
				break
			}
			if now.ResourceVersion == ns.ResourceVersion || try == 4 {
				tell(orchestrator.Progress{Step: orchestrator.Removing})
				return fmt.Errorf("removing %s: %w", app.Name, refused)
			}
			ns = now
		}
	}
	tell(orchestrator.Progress{Step: orchestrator.Removing})
	told := items{tell: tell, step: orchestrator.Removing}
	left, lastLeft := "", ""
	var stopping []item
	err = poll(ctx, rolloutTimeout, time.Second, func(ctx context.Context) (bool, error) {
		now, err := namespaces.Get(ctx, ns.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil || now.UID != ns.UID {
			return err == nil, err
		}
		bounded, cancel := context.WithTimeout(ctx, stoppingRead)
		pods, podErr := a.client.CoreV1().Pods(ns.Name).List(bounded, metav1.ListOptions{})
		cancel()
		if podErr == nil {
			stopping = stoppingItems(pods.Items)
		}
		told.are(stopping...)
		if left = remaining(now); len(stopping) == 0 && left != "" && left != lastLeft {
			lastLeft = left
			tell(orchestrator.Progress{Step: orchestrator.Removing, State: left})
		}
		return false, nil
	})
	if err != nil {
		told.fail()
	}
	switch {
	case errors.Is(err, errNotInTime) && left != "":
		return fmt.Errorf("removing %s: it is still there: %s", app.Name, left)
	case errors.Is(err, errNotInTime):
		return fmt.Errorf("removing %s: it is still there", app.Name)
	case err != nil:
		return fmt.Errorf("removing %s: %w", app.Name, err)
	}
	told.are()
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
	return cleanConditionMessage(strings.Join(messages, "; "))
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
		if o.Kind == "Job" && p.Labels[appLabel] != "" && p.Labels[cronLabel] != "" {
			return "cron/" + p.Labels[cronLabel]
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
