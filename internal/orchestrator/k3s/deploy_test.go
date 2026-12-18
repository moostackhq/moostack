package k3s_test

import (
	"cmp"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

var (
	crds           = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	clusterIssuers = schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "clusterissuers"}
	certificates   = schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}
	challenges     = schema.GroupVersionResource{Group: "acme.cert-manager.io", Version: "v1", Resource: "challenges"}
)

func definition(group, kind, plural, scope string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]any{"name": plural + "." + group},
		"spec": map[string]any{
			"group": group,
			"scope": scope,
			"names": map[string]any{"kind": kind, "plural": plural, "singular": strings.ToLower(kind), "listKind": kind + "List"},
			"versions": []any{map[string]any{
				"name": "v1", "served": true, "storage": true,
				"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "x-kubernetes-preserve-unknown-fields": true}},
			}},
		},
	}}
}

func theIssuer() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1",
		"kind":       "ClusterIssuer",
		"metadata":   map[string]any{"name": "default"},
		"status":     map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
	}}
}

func readyForApps(ctx context.Context) error {
	v1alpha1 := func(group, kind, plural, scope string) *unstructured.Unstructured {
		d := definition(group, kind, plural, scope)
		d.Object["spec"].(map[string]any)["versions"].([]any)[0].(map[string]any)["name"] = "v1alpha1"
		return d
	}
	for _, d := range []*unstructured.Unstructured{
		definition("cert-manager.io", "ClusterIssuer", "clusterissuers", "Cluster"),
		definition("cert-manager.io", "Certificate", "certificates", "Namespaced"),
		definition("acme.cert-manager.io", "Challenge", "challenges", "Namespaced"),
		v1alpha1("traefik.io", "IngressRoute", "ingressroutes", "Namespaced"),
		v1alpha1("traefik.io", "TLSStore", "tlsstores", "Namespaced"),
		v1alpha1("traefik.io", "Middleware", "middlewares", "Namespaced"),
	} {
		if _, err := objects.Resource(crds).Create(ctx, d, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	err := retry(ctx, func() error {
		_, err := objects.Resource(clusterIssuers).Create(ctx, theIssuer(), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("creating the issuer: %w", err)
	}
	const manifests = `
apiVersion: v1
kind: Namespace
metadata: {name: cert-manager}
---
apiVersion: v1
kind: Node
metadata: {name: kubeletless}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: cert-manager-webhook, namespace: cert-manager}
spec:
  selector: {matchLabels: {app: webhook}}
  template:
    metadata: {labels: {app: webhook}}
    spec: {containers: [{name: webhook, image: example.test/webhook}]}
---
apiVersion: apps/v1
kind: DaemonSet
metadata: {name: traefik, namespace: kube-system}
spec:
  selector: {matchLabels: {app: traefik}}
  template:
    metadata: {labels: {app: traefik}}
    spec: {containers: [{name: traefik, image: example.test/traefik, args: ["--providers.kubernetesingress.strictprefixmatching=true"]}]}
---
apiVersion: v1
kind: Pod
metadata: {name: svclb-traefik, namespace: kube-system, labels: {svccontroller.k3s.cattle.io/svcname: traefik}}
spec: {containers: [{name: lb, image: example.test/lb}]}
`
	if err := create(ctx, manifests); err != nil {
		return err
	}
	return retry(ctx, func() error {
		if err := servicesRun(ctx); err != nil {
			return err
		}
		webhook, err := admin.AppsV1().Deployments("cert-manager").Get(ctx, "cert-manager-webhook", metav1.GetOptions{})
		if err != nil {
			return err
		}
		traefik, err := admin.AppsV1().DaemonSets("kube-system").Get(ctx, "traefik", metav1.GetOptions{})
		if err != nil {
			return err
		}
		if webhook.Status.AvailableReplicas < 1 || traefik.Status.NumberAvailable < 1 {
			return errors.New("cert-manager's webhook and Traefik aren't available yet")
		}
		return nil
	})
}

var lastNodeHeartbeat atomic.Int64

func servicesRun(ctx context.Context) error {
	now := time.Now()
	if prev := lastNodeHeartbeat.Load(); now.UnixNano()-prev >= int64(5*time.Second) {
		node, err := admin.CoreV1().Nodes().Get(ctx, "kubeletless", metav1.GetOptions{})
		if err != nil {
			return err
		}
		ts := metav1.NewTime(now)
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady", LastHeartbeatTime: ts, LastTransitionTime: node.CreationTimestamp}}
		if _, err := admin.CoreV1().Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{}); err != nil && !apierrors.IsConflict(err) {
			return err
		}
		lastNodeHeartbeat.Store(now.UnixNano())
	}
	for _, pods := range [][2]string{
		{"cert-manager", "app=webhook"},
		{"kube-system", "app=traefik"},
		{"kube-system", "svccontroller.k3s.cattle.io/svcname=traefik"},
	} {
		if err := setPods(ctx, pods[0], pods[1], isReady); err != nil {
			return err
		}
	}
	return nil
}

var resources = map[string]schema.GroupVersionResource{
	"Namespace":             {Version: "v1", Resource: "namespaces"},
	"Node":                  {Version: "v1", Resource: "nodes"},
	"Pod":                   {Version: "v1", Resource: "pods"},
	"ReplicationController": {Version: "v1", Resource: "replicationcontrollers"},
	"Secret":                {Version: "v1", Resource: "secrets"},
	"Service":               {Version: "v1", Resource: "services"},
	"ConfigMap":             {Version: "v1", Resource: "configmaps"},
	"Deployment":            {Group: "apps", Version: "v1", Resource: "deployments"},
	"StatefulSet":           {Group: "apps", Version: "v1", Resource: "statefulsets"},
	"DaemonSet":             {Group: "apps", Version: "v1", Resource: "daemonsets"},
	"Ingress":               {Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"},
	"NetworkPolicy":         {Group: "networking.k8s.io", Version: "v1", Resource: "networkpolicies"},
	"RoleBinding":           {Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"},
	"Job":                   {Group: "batch", Version: "v1", Resource: "jobs"},
	"Certificate":           certificates,
}

func create(ctx context.Context, docs string) error {
	dec := yamlDecoder(docs)
	for {
		var doc map[string]any
		if err := dec.Decode(&doc); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}
		if len(doc) == 0 {
			continue
		}
		o := &unstructured.Unstructured{Object: doc}
		var err error
		if o.GetNamespace() == "" {
			_, err = objects.Resource(resources[o.GetKind()]).Create(ctx, o, metav1.CreateOptions{})
		} else {
			_, err = objects.Resource(resources[o.GetKind()]).Namespace(o.GetNamespace()).Create(ctx, o, metav1.CreateOptions{})
		}
		if err != nil {
			return fmt.Errorf("creating %s %s: %w", o.GetKind(), o.GetName(), err)
		}
	}
}

func isReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return false
		}
	}
	if pod.DeletionTimestamp != nil {
		return false
	}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}}
	pod.Status.ContainerStatuses = nil
	for _, c := range pod.Spec.Containers {
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
			Name: c.Name, Image: c.Image, ImageID: c.Image, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		})
	}
	return true
}

func has(phase corev1.PodPhase) func(*corev1.Pod) bool {
	return func(pod *corev1.Pod) bool {
		if pod.Status.Phase == phase {
			return false
		}
		pod.Status.Phase = phase
		return true
	}
}

func setPods(ctx context.Context, namespace, selector string, set func(*corev1.Pod) bool) error {
	pods, err := admin.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return err
	}
	for _, p := range pods.Items {
		if !set(&p) {
			continue
		}
		if _, err := admin.CoreV1().Pods(namespace).UpdateStatus(ctx, &p, metav1.UpdateOptions{}); err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func keep(t *testing.T, f func(ctx context.Context) error) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			if err := f(ctx); err != nil && ctx.Err() == nil {
				t.Errorf("standing in for the cluster: %v", err)
				return
			}
			select {
			case <-ctx.Done():
			case <-time.After(25 * time.Millisecond):
			}
		}
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		<-done
	})
	t.Cleanup(stop)
	return stop
}

func kubelet(t *testing.T, namespace string) (stop func()) {
	return keep(t, func(ctx context.Context) error { return setPods(ctx, namespace, "", isReady) })
}

func deployer(t *testing.T) *k3s.Backend {
	t.Helper()
	b, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func within(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func cleared(t *testing.T, namespace string) {
	t.Cleanup(func() {
		ctx := context.Background()
		if svcs, err := admin.CoreV1().Services(namespace).List(ctx, metav1.ListOptions{}); err == nil {
			for _, s := range svcs.Items {
				admin.CoreV1().Services(namespace).Delete(ctx, s.Name, metav1.DeleteOptions{})
			}
		}
		if ings, err := admin.NetworkingV1().Ingresses(namespace).List(ctx, metav1.ListOptions{}); err == nil {
			for _, i := range ings.Items {
				admin.NetworkingV1().Ingresses(namespace).Delete(ctx, i.Name, metav1.DeleteOptions{})
			}
		}
		admin.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
	})
}

func starts(steps *[]orchestrator.Step) func(orchestrator.Progress) {
	return func(p orchestrator.Progress) {
		if p.Item == "" && p.State == "" {
			*steps = append(*steps, p.Step)
		}
	}
}

func deploy(t *testing.T, b *k3s.Backend, app model.App) []orchestrator.Step {
	t.Helper()
	ns := nsOf(app.Ref())
	cleared(t, ns)
	kubelet(t, ns)
	var steps []orchestrator.Step
	if err := b.Deploy(within(t, time.Minute), app, starts(&steps)); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	return steps
}

func shop(name string) model.App {
	return model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name,
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 2, Env: map[string]model.Value{"HELLO": {Value: "hi", Secret: true}, "LEVEL": {Value: "info"}}},
			{Name: "worker", Image: "example.test/worker:1", Command: []string{"work"}, Replicas: 1},
		},
		Routes: []model.Route{
			{Name: "web", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
}

var entries = map[string]string{
	"Secret":      "Secret",
	"Service":     "Service",
	"ConfigMap":   "ConfigMap",
	"Deployment":  "Deployment.apps",
	"StatefulSet": "StatefulSet.apps",
	"DaemonSet":   "DaemonSet.apps",
	"Ingress":       "Ingress.networking.k8s.io",
	"NetworkPolicy": "NetworkPolicy.networking.k8s.io",
	"RoleBinding":   "RoleBinding.rbac.authorization.k8s.io",
}

func applied(t *testing.T, app string) []string {
	t.Helper()
	ns := nsFor(app)
	var names []string
	for kind, entry := range entries {
		list, err := objects.Resource(resources[kind]).Namespace(ns).List(context.Background(), metav1.ListOptions{LabelSelector: appLabel + "=" + app})
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range list.Items {
			if kind == "ConfigMap" && o.GetName() == k3s.RecordOf(app) || o.GetDeletionTimestamp() != nil {
				continue
			}
			names = append(names, entry+"/"+o.GetName())
		}
	}
	slices.Sort(names)
	return names
}

func record(t *testing.T, app string) []string {
	t.Helper()
	m, err := admin.CoreV1().ConfigMaps(nsFor(app)).Get(context.Background(), k3s.RecordOf(app), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	if m.Labels[appLabel] != app {
		t.Errorf("the record of %s carries the labels %v, want the app's", app, m.Labels)
	}
	names := strings.Fields(m.Data["objects"])
	slices.Sort(names)
	return names
}

func TestADeployAppliesTheAppsObjectsAndRecordsThem(t *testing.T) {
	t.Parallel()
	name := unique("applied")
	ns := nsFor(name)
	app := shop(name)
	steps := deploy(t, deployer(t), app)
	if !slices.Equal(steps, []orchestrator.Step{orchestrator.Applying, orchestrator.WaitingForReady}) {
		t.Errorf("the steps told were %v, want Applying, then WaitingForReady", steps)
	}
	webSec := k3s.ContainerSecretOf(name, "web", app.Containers[0].Env)
	want := []string{"Deployment.apps/web", "Deployment.apps/worker", "Ingress.networking.k8s.io/web", "NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec", "Secret/" + webSec, "Service/web"}
	if got := applied(t, name); !slices.Equal(got, want) {
		t.Errorf("the cluster has %q, want %q", got, want)
	}
	if got := record(t, name); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}
	ctx := context.Background()
	gotNS, err := admin.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if want := map[string]string{"app.kubernetes.io/managed-by": "moostack", "pod-security.kubernetes.io/enforce": "baseline", "pod-security.kubernetes.io/enforce-version": "latest", "pod-security.kubernetes.io/warn": "baseline", "moostack.dev/project": projectOf(name), "moostack.dev/environment": environmentOf(name), appLabel: name, "kubernetes.io/metadata.name": ns}; err != nil || !maps.Equal(gotNS.Labels, want) {
		t.Errorf("the namespace: %v, labels %v, want %v", err, gotNS.Labels, want)
	}
	web, err := admin.AppsV1().Deployments(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(web.Spec.Template.Annotations) != 0 {
		t.Errorf("web's Deployment pod template carries annotations %v, want none", web.Spec.Template.Annotations)
	}
	if c := web.Spec.Template.Spec.Containers[0]; *web.Spec.Replicas != 2 || c.Image != "example.test/web:1" || c.Ports[0].Name != "app" || c.Ports[0].ContainerPort != 8080 ||
		len(c.Env) != 2 || c.Env[0].Name != "HELLO" || c.Env[0].ValueFrom.SecretKeyRef.Name != webSec || c.Env[0].ValueFrom.SecretKeyRef.Key != "HELLO" || c.Env[1] != (corev1.EnvVar{Name: "LEVEL", Value: "info"}) {
		t.Errorf("web's Deployment has %d replicas of %+v", *web.Spec.Replicas, c)
	}
	if links := web.Spec.Template.Spec.EnableServiceLinks; links == nil || *links {
		t.Errorf("web's pods get the namespace's Service variables: enableServiceLinks is %v, want false", links)
	}
	if !slices.ContainsFunc(web.ManagedFields, func(f metav1.ManagedFieldsEntry) bool {
		return f.Manager == "mooctl" && f.Operation == metav1.ManagedFieldsOperationApply
	}) {
		t.Errorf("web's Deployment wasn't applied server side as mooctl: %+v", web.ManagedFields)
	}
	svc, err := admin.CoreV1().Services(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Name != "p8080" || svc.Spec.Ports[0].Port != 8080 || svc.Spec.Ports[0].TargetPort != intstr.FromString("app") {
		t.Errorf("web's Service ports = %+v, want [{Name:p8080 Port:8080 TargetPort:app}]", svc.Spec.Ports)
	}
	secret, err := admin.CoreV1().Secrets(ns).Get(ctx, webSec, metav1.GetOptions{})
	if err != nil || secret.Immutable == nil || !*secret.Immutable || string(secret.Data["HELLO"]) != "hi" || len(secret.Data) != 1 {
		t.Errorf("the Secret: %v, immutable=%v, data=%q", err, secret.Immutable, secret.Data)
	}
	if !slices.ContainsFunc(secret.ManagedFields, func(f metav1.ManagedFieldsEntry) bool {
		return f.Manager == "mooctl"
	}) {
		t.Errorf("web's Secret wasn't created as mooctl: %+v", secret.ManagedFields)
	}
	ingress, err := admin.NetworkingV1().Ingresses(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if ingress.Annotations["cert-manager.io/cluster-issuer"] != "default" || ingress.Spec.Rules[0].Host != name+".example.test" || ingress.Spec.TLS[0].SecretName != k3s.TLSSecret("web", name+".example.test") {
		t.Errorf("the Ingress: %+v, %+v", ingress.Annotations, ingress.Spec)
	}
}

func TestADeployDeletesWhatTheLastAppliedAndThisOneDoesnt(t *testing.T) {
	t.Parallel()
	name := unique("trimmed")
	b := deployer(t)
	app := shop(name)
	deploy(t, b, app)
	app.Containers = app.Containers[1:]
	app.Routes = nil
	deploy(t, b, app)
	want := []string{"Deployment.apps/worker", "NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec"}
	if got := applied(t, name); !slices.Equal(got, want) {
		t.Errorf("the cluster has %q after a deploy of worker alone, want %q", got, want)
	}
	if got := record(t, name); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}
}

func TestADeployLeavesAVolumeTheAppNoLongerHasAndDeletesItsOtherObjects(t *testing.T) {
	t.Parallel()
	name := unique("volumes")
	ns := nsFor(name)
	b := deployer(t)
	app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Containers: []model.Container{
		{
			Name: "db", Image: "example.test/db:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		},
		{
			Name: "worker", Image: "example.test/worker:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "data", Path: "/work/data"}},
		},
	}, Cron: []model.Cron{
		{
			Name: "tidy", Image: "example.test/db:1", Schedule: "0 3 * * *",
			Command: []string{"tidy"}, User: &model.User{ID: 33},
			Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		},
	}}
	deploy(t, b, app)
	ctx := context.Background()
	db, err := admin.AppsV1().Deployments(ns).Get(ctx, "db", metav1.GetOptions{})
	if err != nil || db.Spec.Strategy.Type != "Recreate" || db.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != "data" {
		t.Errorf("db's Deployment: %v, %+v, want it recreated, with bare volume claim data", err, db.Spec)
	}
	worker, err := admin.AppsV1().Deployments(ns).Get(ctx, "worker", metav1.GetOptions{})
	if err != nil || worker.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != "data" {
		t.Errorf("worker's Deployment: %v, %+v, want bare volume claim data", err, worker.Spec)
	}
	claim, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data", metav1.GetOptions{})
	if err != nil || claim.Labels[appLabel] != name {
		t.Fatalf("PVC data: %v, labels=%v", err, claim.Labels)
	}
	if _, hasContainer := claim.Labels["moostack.dev/container"]; hasContainer {
		t.Errorf("PVC data unexpectedly carries moostack.dev/container: %v", claim.Labels)
	}
	claimUID := claim.UID
	job, err := admin.BatchV1().CronJobs(ns).Get(ctx, "tidy", metav1.GetOptions{})
	if err != nil || job.Spec.Schedule != "0 3 * * *" || *job.Spec.JobTemplate.Spec.Template.Spec.Containers[0].SecurityContext.RunAsUser != 33 {
		t.Errorf("the CronJob tidy: %v, %+v", err, job.Spec)
	}
	if job.Labels["moostack.dev/app"] != name || job.Labels["moostack.dev/cron"] != "tidy" || job.Labels["moostack.dev/container"] != "" {
		t.Errorf("CronJob tidy labels = %v, want only app and cron labels", job.Labels)
	}
	want := []string{"CronJob.batch/tidy", "Deployment.apps/db", "Deployment.apps/worker", "NetworkPolicy.networking.k8s.io/app-default", "PersistentVolumeClaim/data", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec"}
	if got := record(t, name); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}

	app.Containers = app.Containers[:1]
	deploy(t, b, app)
	if _, err := admin.AppsV1().Deployments(ns).Get(ctx, "worker", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("worker Deployment after removal: %v, want NotFound", err)
	}
	if claim, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data", metav1.GetOptions{}); err != nil || claim.UID != claimUID || claim.DeletionTimestamp != nil {
		t.Errorf("PVC data while still mounted by db: %v, uid=%s (want %s), deleted=%v", err, claim.UID, claimUID, claim.DeletionTimestamp)
	}

	app.Containers[0].Volumes, app.Cron = nil, nil
	deploy(t, b, app)
	if claim, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data", metav1.GetOptions{}); err != nil || claim.UID != claimUID || claim.DeletionTimestamp != nil {
		t.Errorf("the claim of a volume the app no longer has: %v, uid=%s (want %s), deleted at %v, want it left", err, claim.UID, claimUID, claim.DeletionTimestamp)
	}
	if _, err := admin.BatchV1().CronJobs(ns).Get(ctx, "tidy", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the CronJob of a cron job the app no longer has: %v, want it deleted", err)
	}
	if got, want := record(t, name), []string{"Deployment.apps/db", "NetworkPolicy.networking.k8s.io/app-default", "PersistentVolumeClaim/data", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec"}; !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}

	app.Containers[0].Volumes = []model.Volume{{Name: "data", Path: "/data"}}
	deploy(t, b, app)
	if claim, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data", metav1.GetOptions{}); err != nil || claim.UID != claimUID || claim.DeletionTimestamp != nil {
		t.Errorf("the claim of a volume the app has again: %v, uid=%s (want %s), deleted at %v", err, claim.UID, claimUID, claim.DeletionTimestamp)
	}
}

func TestContainerStrategyCanBeSetAndSwitchedOnAllContainers(t *testing.T) {
	t.Parallel()
	name := unique("strategy")
	ns := nsFor(name)
	b := deployer(t)
	ctx := context.Background()
	app := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name,
		Containers: []model.Container{
			{Name: "bot", Image: "example.test/bot:1", Replicas: 2, Strategy: model.StrategyRecreate},
			{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}, Strategy: model.StrategyRolling},
		},
	}
	deploy(t, b, app)

	check := func(container string, wantReplicas int32, wantRecreate bool) {
		t.Helper()
		d, err := admin.AppsV1().Deployments(ns).Get(ctx, container, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get deployment %s: %v", container, err)
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != wantReplicas {
			t.Errorf("%s replicas = %v, want %d", container, d.Spec.Replicas, wantReplicas)
		}
		if wantRecreate {
			if d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || d.Spec.Strategy.RollingUpdate != nil {
				t.Errorf("%s strategy = %+v, want Recreate", container, d.Spec.Strategy)
			}
			return
		}
		ru := d.Spec.Strategy.RollingUpdate
		if d.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType || ru == nil || ru.MaxUnavailable.IntVal != 0 || ru.MaxSurge.IntVal != 1 {
			t.Errorf("%s strategy = %+v, want RollingUpdate(maxUnavailable=0, maxSurge=1)", container, d.Spec.Strategy)
		}
	}

	check("bot", 2, true)
	check("db", 1, false)

	app.Containers[0].Strategy = model.StrategyRolling
	app.Containers[1].Strategy = model.StrategyRecreate
	deploy(t, b, app)
	check("bot", 2, false)
	check("db", 1, true)

	app.Containers[0].Strategy = model.StrategyRecreate
	app.Containers[0].Image = "example.test/bot:2"
	app.Containers[1].Strategy = model.StrategyRolling
	deploy(t, b, app)
	check("bot", 2, true)
	check("db", 1, false)
	bot, err := admin.AppsV1().Deployments(ns).Get(ctx, "bot", metav1.GetOptions{})
	if err != nil || bot.Spec.Template.Spec.Containers[0].Image != "example.test/bot:2" {
		t.Errorf("bot image after recreate update = %v, %+v", err, bot)
	}
}

func TestStrategySwitchRecoversAfterCrashBeforeAsAppliedAndTakesOverForeignManager(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	assertCleanStrategy := func(t *testing.T, ns, depName string, wantRecreate bool) {
		t.Helper()
		d, err := admin.AppsV1().Deployments(ns).Get(ctx, depName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get deployment %s: %v", depName, err)
		}
		if wantRecreate {
			if d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || d.Spec.Strategy.RollingUpdate != nil {
				t.Errorf("%s strategy = %+v, want Recreate", depName, d.Spec.Strategy)
			}
		} else {
			ru := d.Spec.Strategy.RollingUpdate
			if d.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType || ru == nil || ru.MaxUnavailable.IntVal != 0 || ru.MaxSurge.IntVal != 1 {
				t.Errorf("%s strategy = %+v, want RollingUpdate(0,1)", depName, d.Spec.Strategy)
			}
		}
		for _, m := range d.ManagedFields {
			if m.Manager == "mooctl-create" && m.Operation == metav1.ManagedFieldsOperationUpdate {
				t.Errorf("%s kept mooctl-create Update managedFields entry", depName)
			}
		}
	}

	for name, tc := range map[string]struct {
		initial  model.DeployStrategy
		target   model.DeployStrategy
		crash    bool
		wantRecr bool
	}{
		"crash before asApplied recreate to rolling": {model.StrategyRecreate, model.StrategyRolling, true, false},
		"crash before asApplied rolling to recreate": {model.StrategyRolling, model.StrategyRecreate, true, true},
		"foreign manager sets recreate then rolling": {model.StrategyRecreate, model.StrategyRolling, false, false},
		"foreign manager sets rolling then recreate": {model.StrategyRolling, model.StrategyRecreate, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			appName := unique("ssaswitch")
			ns := nsFor(appName)
			b := deployer(t)
			app := model.App{
				Project: projectOf(appName), Environment: environmentOf(appName), Name: appName,
				Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 2, Strategy: tc.initial}},
			}
			if tc.crash {
				cleared(t, ns)
				createAppNamespace(t, app.Ref())
				_, own, err := k3s.Objects(app)
				if err != nil {
					t.Fatalf("Objects: %v", err)
				}
				var dep *unstructured.Unstructured
				for _, o := range own {
					if o.GetKind() == "Deployment" {
						dep = o
						break
					}
				}
				if dep == nil {
					t.Fatal("missing Deployment")
				}
				dep.SetNamespace(ns)
				if _, err := objects.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace(ns).Create(ctx, dep, metav1.CreateOptions{FieldManager: "mooctl-create"}); err != nil {
					t.Fatalf("create with mooctl-create: %v", err)
				}
				kubelet(t, ns)
			} else {
				initial := app
				initial.Containers[0].Strategy = tc.target
				deploy(t, b, initial)
				var patch []byte
				if tc.initial == model.StrategyRecreate {
					patch = []byte(`[{"op":"replace","path":"/spec/strategy","value":{"type":"Recreate"}}]`)
				} else {
					patch = []byte(`[{"op":"replace","path":"/spec/strategy","value":{"type":"RollingUpdate","rollingUpdate":{"maxUnavailable":1,"maxSurge":2}}}]`)
				}
				if _, err := admin.AppsV1().Deployments(ns).Patch(ctx, "web", types.JSONPatchType, patch, metav1.PatchOptions{FieldManager: "other"}); err != nil {
					t.Fatalf("foreign manager patch: %v", err)
				}
			}

			app.Containers[0].Strategy = tc.target
			if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Deploy(%s): %v", name, err)
			}
			assertCleanStrategy(t, ns, "web", tc.wantRecr)
		})
	}
}

func TestADeployTakesOverWhatAnotherManagerSet(t *testing.T) {
	t.Parallel()
	name := unique("forced")
	ns := nsFor(name)
	b := deployer(t)
	deploy(t, b, shop(name))
	scale := []byte(`{"apiVersion":"apps/v1","kind":"Deployment","spec":{"replicas":5}}`)
	if _, err := admin.AppsV1().Deployments(ns).Patch(context.Background(), "web", types.ApplyPatchType, scale, metav1.PatchOptions{FieldManager: "other", Force: new(true)}); err != nil {
		t.Fatal(err)
	}
	deploy(t, b, shop(name))
	web, err := admin.AppsV1().Deployments(ns).Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil || *web.Spec.Replicas != 2 {
		t.Errorf("web has %d replicas after a deploy over another manager's 5, %v, want 2", *web.Spec.Replicas, err)
	}
}

func withPort(name string) model.App {
	app := web(name, 1)
	app.Containers[0].Port = 8080
	return app
}

func changedPort(name string) model.App {
	app := withPort(name)
	app.Containers[0].Port = 9090
	return app
}

func ownIn(t *testing.T, namespace, app string, docs ...string) []*unstructured.Unstructured {
	t.Helper()
	made := decode(t, strings.Join(docs, "\n---\n"))
	for _, o := range made {
		labels := o.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[appLabel] = app
		o.SetLabels(labels)
		o.SetNamespace(namespace)
		if _, err := objects.Resource(resources[o.GetKind()]).Namespace(namespace).Create(context.Background(), o, metav1.CreateOptions{}); err != nil {
			t.Fatalf("creating %s %s: %v", o.GetKind(), o.GetName(), err)
		}
	}
	return made
}

func own(t *testing.T, name string, docs ...string) {
	t.Helper()
	ownIn(t, nsFor(name), name, docs...)
}

func recordedIn(t *testing.T, namespace, app string, docs ...string) {
	t.Helper()
	for _, o := range ownIn(t, namespace, app, docs...) {
		addToRecord(t, namespace, app, o.GroupVersionKind().GroupKind().String()+"/"+o.GetName())
	}
}

func containersKubelet(t *testing.T, namespace string) (stop func()) {
	return keep(t, func(ctx context.Context) error { return setPods(ctx, namespace, "moostack.dev/container", isReady) })
}

const (
	configMap  = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings}\ndata: {a: b}"
	deployment = `apiVersion: apps/v1
kind: Deployment
metadata: {name: extra}
spec:
  replicas: 2
  selector: {matchLabels: {app: extra}}
  template:
    metadata: {labels: {app: extra}}
    spec: {containers: [{name: extra, image: example.test/extra}]}`
	statefulSet = `apiVersion: apps/v1
kind: StatefulSet
metadata: {name: db}
spec:
  serviceName: db
  replicas: 2
  selector: {matchLabels: {app: db}}
  template:
    metadata: {labels: {app: db}}
    spec: {containers: [{name: db, image: example.test/db}]}`
	customParent = "apiVersion: cert-manager.io/v1\nkind: Certificate\nmetadata: {name: parent}\nspec: {}"
	daemonSet    = `apiVersion: apps/v1
kind: DaemonSet
metadata: {name: agent}
spec:
  selector: {matchLabels: {app: agent}}
  template:
    metadata: {labels: {app: agent}}
    spec: {containers: [{name: agent, image: example.test/agent}]}`
)

func absent(t *testing.T, name string) {
	t.Helper()
	ns := nsFor(name)
	if _, err := admin.CoreV1().Namespaces().Get(context.Background(), ns, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the cluster has the namespace %s: %v, want nothing applied", ns, err)
	}
}

func gone(t *testing.T, name string) {
	t.Helper()
	ns := nsFor(name)
	if got, err := admin.CoreV1().Namespaces().Get(context.Background(), ns, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the namespace %s of %s once the app is removed: %v, %+v; want it gone", ns, name, err, got)
	}
}

func TestADeployLeavesARecordedKindTheClusterNoLongerHasAndWhatIsntTheAppsToDelete(t *testing.T) {
	t.Parallel()
	name := unique("stale")
	ns := nsFor(name)
	b := deployer(t)
	app := shop(name)
	deploy(t, b, app)
	ctx := context.Background()
	records := admin.CoreV1().ConfigMaps(ns)
	m, err := records.Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	webSec := k3s.ContainerSecretOf(name, "web", app.Containers[0].Env)
	asKubectl := "secret/" + webSec + "\nservice/web\ningress.networking.k8s.io/web\ndeployment.apps/web\ndeployment.apps/worker"
	m.Data["objects"] = asKubectl + "\nWidget.example.test/gone\nDeployment.apps/\nNamespace/" + ns
	if _, err := records.Update(ctx, m, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	deploy(t, b, app)
	all := []string{"Deployment.apps/web", "Deployment.apps/worker", "Ingress.networking.k8s.io/web", "NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec", "Secret/" + webSec, "Service/web"}
	if got := applied(t, name); !slices.Equal(got, all) {
		t.Errorf("the cluster has %q after a deploy over a record that names the app's objects as kubectl does, want %q", got, all)
	}
	if got := record(t, name); !slices.Equal(got, all) {
		t.Errorf("the record lists %q, want %q", got, all)
	}
	m, err = records.Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	m.Data["objects"] = asKubectl
	if _, err := records.Update(ctx, m, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	app.Containers = app.Containers[:1]
	deploy(t, b, app)
	want := []string{"Deployment.apps/web", "Ingress.networking.k8s.io/web", "NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec", "Secret/" + webSec, "Service/web"}
	if got := applied(t, name); !slices.Equal(got, want) {
		t.Errorf("the cluster has %q, want %q", got, want)
	}
	if got := record(t, name); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}
	if gotNS, err := admin.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{}); err != nil || gotNS.DeletionTimestamp != nil {
		t.Errorf("the app's namespace, which its record listed: %v, deleted at %v", err, gotNS.DeletionTimestamp)
	}
}

func blocked(t *testing.T, done <-chan error, d time.Duration, why string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("the call returned %v, %s", err, why)
	case <-time.After(d):
	}
}

func returned(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(time.Minute):
		t.Fatal("the call didn't return")
		return nil
	}
}

func TestADeployReturnsOnceEveryWorkloadRunsAsApplied(t *testing.T) {
	t.Parallel()
	t.Run("Deployment", func(t *testing.T) {
		name := unique("waits")
		ns := nsFor(name)
		cleared(t, ns)
		b := deployer(t)
		start := func(app model.App) <-chan error {
			done := make(chan error, 1)
			go func() { done <- b.Deploy(within(t, 2*time.Minute), app, func(orchestrator.Progress) {}) }()
			return done
		}
		done := start(web(name, 1))
		blocked(t, done, 4*time.Second, "with none of the workload's pods ready")
		stop := kubelet(t, ns)
		if err := returned(t, done); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		stop()

		changed := web(name, 1)
		changed.Containers[0].Image = "example.test/new-web:1"
		done = start(changed)
		blocked(t, done, 4*time.Second, "with the pods of the changed workload not ready")
		kubelet(t, ns)
		if err := returned(t, done); err != nil {
			t.Fatalf("Deploy with the changed workload: %v", err)
		}
		pods, err := admin.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range pods.Items {
			if p.DeletionTimestamp == nil && !strings.HasPrefix(p.Spec.Containers[0].Image, "example.test/new-") {
				t.Errorf("the pod %s runs %s once the deploy with the changed workload returned", p.Name, p.Spec.Containers[0].Image)
			}
		}
	})
	t.Run("ignores unplanned workloads", func(t *testing.T) {
		name := unique("unplanned")
		ns := nsFor(name)
		cleared(t, ns)
		createAppNamespace(t, refOf(name))
		own(t, name, deployment, statefulSet, daemonSet)
		containersKubelet(t, ns)
		if err := deployer(t).Deploy(within(t, time.Minute), web(name, 1), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy with unready unplanned workloads: %v", err)
		}
	})
}

func TestADeployThatIsntReadyInTimeFailsWithTheAppsPodsAndLastEvents(t *testing.T) {
	t.Parallel()
	name := unique("never")
	cleared(t, nsFor(name))
	app := shop(name)
	app.Containers = app.Containers[:1]
	start := time.Now()
	err := deployer(t).Deploy(within(t, 6*time.Second), app, func(orchestrator.Progress) {})
	if err == nil {
		t.Fatal("a deploy whose pods never get ready succeeded")
	}
	if took := time.Since(start); took < 5*time.Second || took > 30*time.Second {
		t.Errorf("the deploy failed after %s, with 6 seconds to get ready in", took)
	}
	lines := strings.Split(err.Error(), "\n")
	if want := name + " isn't ready: deployment web: 0 of 2 replicas are updated and available"; lines[0] != want {
		t.Errorf("the error starts with %q, want %q", lines[0], want)
	}
	pods, events := 0, 0
	for _, line := range lines[1:] {
		switch {
		case strings.HasPrefix(line, "pod web-") && strings.HasSuffix(line, " on no node: Pending"):
			pods++
		case strings.HasPrefix(line, "Normal deployment/web: Scaled up replica set"), strings.HasPrefix(line, "Normal replicaset/web-"):
			events++
		}
	}
	if pods != 2 || events < 2 {
		t.Errorf("the error lists %d pods and %d events of the app, want its 2 pods and its events:\n%s", pods, events, err)
	}
}

func TestTheLastEventsOfADeployThatIsntReadyAreItsNewestWhoeverToldThem(t *testing.T) {
	t.Parallel()
	name := unique("events")
	ns := nsFor(name)
	cleared(t, ns)
	app := shop(name)
	app.Containers = app.Containers[:1]
	b := deployer(t)
	first := b.Deploy(within(t, 8*time.Second), app, func(orchestrator.Progress) {})
	if first == nil || !strings.Contains(first.Error(), "nodes are available") {
		t.Fatalf("Deploy: %v, want the scheduler's event of pods that no node takes", first)
	}
	old := metav1.NewTime(time.Now().Add(-30 * time.Minute))
	for i := range 16 {
		e := &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: fmt.Sprintf("old-%d", i), Namespace: ns},
			InvolvedObject: corev1.ObjectReference{Kind: "Deployment", APIVersion: "apps/v1", Name: "web", Namespace: ns},
			Reason:         "Pulled", Message: "an event\x1b[2J of half an hour ago\x07", Type: "Normal",
			FirstTimestamp: old, LastTimestamp: old,
		}
		if _, err := admin.CoreV1().Events(ns).Create(context.Background(), e, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	neighbour := unique("neighbour")
	neighbourNS := nsFor(neighbour)
	createAppNamespace(t, refOf(neighbour))
	soon := metav1.NewTime(time.Now().Add(time.Minute))
	for i, about := range []corev1.ObjectReference{
		{Kind: "PersistentVolumeClaim", APIVersion: "v1", Name: "db-data"},
		{Kind: "Ingress", APIVersion: "networking.k8s.io/v1", Name: "web"},
		{Kind: "Pod", APIVersion: "v1", Name: "web-5d4f8c7b9-abcde"},
	} {
		for n := range 6 {
			about.Namespace = neighbourNS
			e := &corev1.Event{
				ObjectMeta:     metav1.ObjectMeta{Name: fmt.Sprintf("other-%d-%d", i, n), Namespace: neighbourNS},
				InvolvedObject: about, Reason: "Failed", Message: "an event of a neighbour", Type: "Warning",
				FirstTimestamp: soon, LastTimestamp: soon,
			}
			if _, err := admin.CoreV1().Events(neighbourNS).Create(context.Background(), e, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	err := b.Deploy(within(t, 8*time.Second), app, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "nodes are available") {
		t.Errorf("Deploy with 16 older events in the namespace: %v, want the scheduler's event among the last", err)
	}
	if lines := strings.Split(err.Error(), "\n"); strings.Count(err.Error(), "an event[2J of half an hour ago") > 14 || len(lines) > 1+2+15 {
		t.Errorf("the error holds more than the last 15 events:\n%v", err)
	}
	if !strings.Contains(err.Error(), "Normal deployment/web: an event[2J of half an hour ago\n") || strings.ContainsAny(err.Error(), "\x1b\x07") {
		t.Errorf("the error holds an event's message with its control characters:\n%q", err)
	}
	if strings.Contains(err.Error(), "of a neighbour") {
		t.Errorf("the error holds events of what isn't the app's:\n%v", err)
	}
	err = failingAt(t, http.MethodGet, "/replicationcontrollers").Deploy(within(t, 8*time.Second), app, func(orchestrator.Progress) {})
	if err == nil || strings.Contains(err.Error(), "of a neighbour") || !strings.Contains(err.Error(), "Normal deployment/web: an event[2J of half an hour ago\n") {
		t.Errorf("Deploy that can't list what controls the pods: %v, want the app's events alone", err)
	}
}

func TestADeployRefusesAnAppWhoseNamespaceIsThereAndIsntItsOwn(t *testing.T) {
	t.Parallel()
	name := unique("theirs")
	ns := nsFor(name)
	createNamespace(t, ns)
	cleared(t, ns)
	app := shop(name)
	want := "the cluster has a namespace " + ns + " that isn't " + app.Ref().String() + "'s; name the project, the environment or the app otherwise"
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster: %v, want %q", err, want)
	}
	err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
	if err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	gotNS, err := admin.CoreV1().Namespaces().Get(context.Background(), ns, metav1.GetOptions{})
	if err != nil || len(gotNS.Labels) != 1 {
		t.Errorf("the namespace after the refused deploy: %v, labelled %v, want it as it was", err, gotNS.Labels)
	}
	if got := applied(t, name); len(got) != 0 || record(t, name) != nil {
		t.Errorf("the refused deploy applied %q and the record %q", got, record(t, name))
	}
}

func TestADeployWhoseRolloutExceedsItsDeadlineFailsAtOnce(t *testing.T) {
	t.Parallel()
	name := unique("deadline")
	ns := nsFor(name)
	cleared(t, ns)
	start := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- deployer(t).Deploy(within(t, 2*time.Minute), web(name, 1), func(p orchestrator.Progress) {
			if p.Step == orchestrator.WaitingForReady && p.Item == "" && p.State == "" {
				_, _ = admin.AppsV1().Deployments(ns).Patch(context.Background(), "web", types.MergePatchType, []byte(`{"spec":{"progressDeadlineSeconds":2}}`), metav1.PatchOptions{})
			}
		})
	}()
	err := returned(t, done)
	if err == nil || !strings.Contains(err.Error(), name+" isn't ready: deployment web exceeded its progress deadline\npod ") || !strings.Contains(err.Error(), "\npod web-") {
		t.Errorf("Deploy: %v, want the progress deadline exceeded, and the pods", err)
	}
	if took := time.Since(start); took > time.Minute {
		t.Errorf("the deploy failed after %s, want soon after the 2 seconds of the deadline", took)
	}
}

func TestAnAppsWorkloadThatIsntRolledIsRefusedToWaitFor(t *testing.T) {
	t.Parallel()
	name := unique("ondelete")
	ns := nsFor(name)
	cleared(t, ns)
	createAppNamespace(t, refOf(name))
	own(t, name, strings.Replace(daemonSet, "spec:\n", "spec:\n  updateStrategy: {type: OnDelete}\n", 1))
	kubelet(t, ns)
	if err := deployer(t).Deploy(within(t, time.Minute), web(name, 1), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy with unplanned OnDelete daemonset: %v, want nil (waits only on planned deployments)", err)
	}
}

func TestADeployWaitsForTheClustersOwnServices(t *testing.T) {
	ctx := context.Background()
	issuers := objects.Resource(clusterIssuers)
	restore := func() {
		if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Errorf("restoring the issuer: %v", err)
		}
	}
	t.Cleanup(restore)
	if err := issuers.Delete(ctx, "default", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	notReady := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer", "metadata": map[string]any{"name": "default"},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "False"}}},
	}}

	b := deployer(t)
	name := unique("early")
	ns := nsFor(name)
	cleared(t, ns)
	refused := notReady.DeepCopy()
	unstructured.SetNestedSlice(refused.Object, []any{map[string]any{"type": "Ready", "status": "False",
		"message": "Failed to register ACME account: x509: certificate signed by unknown authority"}}, "status", "conditions")
	for _, c := range []struct {
		state string
		make  func()
		want  string
	}{
		{"absent", func() {}, "the issuer default"},
		{"not ready", func() { issuers.Create(ctx, notReady, metav1.CreateOptions{}) }, "the issuer default"},
		{"not ready for a reason it gives", func() {
			issuers.Delete(ctx, "default", metav1.DeleteOptions{})
			issuers.Create(ctx, refused, metav1.CreateOptions{})
		}, "the issuer default (Failed to register ACME account: x509: certificate signed by unknown authority)"},
	} {
		state := c.state
		c.make()
		var steps []orchestrator.Step
		err := b.Deploy(within(t, 5*time.Second), shop(name), starts(&steps))
		if want := "the cluster isn't ready for apps: still waiting for " + c.want; err == nil || err.Error() != want {
			t.Errorf("Deploy with the issuer %s: %v, want %q", state, err, want)
		}
		if !slices.Equal(steps, []orchestrator.Step{orchestrator.WaitingForCluster}) {
			t.Errorf("the steps told with the issuer %s were %v, want WaitingForCluster alone", state, steps)
		}
		absent(t, name)
	}
	if err := issuers.Delete(ctx, "default", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	kubelet(t, ns)
	var steps []orchestrator.Step
	done := make(chan error, 1)
	go func() {
		done <- b.Deploy(within(t, time.Minute), shop(name), starts(&steps))
	}()
	blocked(t, done, 3*time.Second, "with no issuer")
	restore()
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	if !slices.Equal(steps, []orchestrator.Step{orchestrator.WaitingForCluster, orchestrator.Applying, orchestrator.WaitingForReady}) {
		t.Errorf("the steps told were %v, want WaitingForCluster, Applying, WaitingForReady", steps)
	}
}

func TestADeployNamesEachOfTheClustersServicesThatIsntReady(t *testing.T) {
	ctx := context.Background()
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			for _, own := range []string{"/clusterissuers/", "/namespaces/cert-manager/", "/namespaces/kube-system/daemonsets/"} {
				r.URL.Path = strings.Replace(r.URL.Path, own, own+"no-", 1)
			}
			if r.URL.Query().Get("labelSelector") == "svccontroller.k3s.cattle.io/svcname=traefik" {
				q := r.URL.Query()
				q.Set("labelSelector", "svccontroller.k3s.cattle.io/svcname=none")
				r.URL.RawQuery = q.Encode()
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	name := unique("bare")
	deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	err = b.Deploy(deadline, shop(name), func(orchestrator.Progress) {})
	if want := "the cluster isn't ready for apps: still waiting for the issuer default, cert-manager's webhook, Traefik, Traefik's ports"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	absent(t, name)
}

func certificate(app, status, message string) *unstructured.Unstructured {
	host := app + ".example.test"
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
		"metadata": map[string]any{"name": k3s.TLSSecret("web", host), "namespace": nsFor(app)},
		"spec":     map[string]any{"dnsNames": []any{host}},
		"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": status, "message": message}}},
	}}
}

func uncertified(err error, host, why string) bool {
	var none *orchestrator.NoCertificateError
	return errors.As(err, &none) && maps.Equal(none.Why, map[string]string{host: why})
}

func TestCertificateWaitsUntilTheHostsCertificateIsIssued(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("cert")
	ns := nsFor(name)
	b := deployer(t)
	deploy(t, b, shop(name))

	host := name + ".example.test"
	err := b.Certificate(within(t, 3*time.Second), refOf(name), []string{host}, func(orchestrator.Progress) {})
	if want := "it isn't asked for yet"; !uncertified(err, host, want) {
		t.Errorf("Certificate with none asked for: %v, want %q", err, want)
	}
	certs := objects.Resource(certificates).Namespace(ns)
	if _, err := certs.Create(ctx, certificate(name, "False", "the challenge is pending"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	err = b.Certificate(within(t, 3*time.Second), refOf(name), []string{host}, func(orchestrator.Progress) {})
	if want := "the challenge is pending"; !uncertified(err, host, want) {
		t.Errorf("Certificate with one that isn't issued: %v, want %q", err, want)
	}

	done := make(chan error, 1)
	go func() {
		done <- b.Certificate(within(t, time.Minute), refOf(name), []string{host}, func(orchestrator.Progress) {})
	}()
	blocked(t, done, 3*time.Second, "with the certificate not issued")
	issued := certificate(name, "True", "issued")
	current, err := certs.Get(ctx, k3s.TLSSecret("web", host), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	issued.SetResourceVersion(current.GetResourceVersion())
	if _, err := certs.Update(ctx, issued, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := returned(t, done); err != nil {
		t.Errorf("Certificate once it is issued: %v", err)
	}
}

func TestCertificateWaitsForTheCertificateAsItIsNow(t *testing.T) {
	t.Parallel()
	name := unique("oldcert")
	b := deployer(t)
	deploy(t, b, shop(name))
	c := certificate(name, "True", "issued for the host before")
	condition := c.Object["status"].(map[string]any)["conditions"].([]any)[0].(map[string]any)
	condition["observedGeneration"] = int64(0)
	certs := objects.Resource(certificates).Namespace(nsFor(name))
	created, err := certs.Create(context.Background(), c, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if created.GetGeneration() < 1 {
		t.Fatalf("the Certificate's generation is %d, want one later than its condition's 0", created.GetGeneration())
	}
	if err := b.Certificate(within(t, 3*time.Second), refOf(name), []string{name + ".example.test"}, func(orchestrator.Progress) {}); !uncertified(err, name+".example.test", "issued for the host before") {
		t.Errorf("Certificate with a Ready condition of an earlier generation: %v, want it not issued", err)
	}
	condition["observedGeneration"] = created.GetGeneration() + 1
	c.SetResourceVersion(created.GetResourceVersion())
	if _, err := certs.Update(context.Background(), c, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.Certificate(within(t, time.Minute), refOf(name), []string{name + ".example.test"}, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Certificate with a Ready condition of its generation: %v", err)
	}
}

func TestCertificateWhoseContextEndsAsItReadsTheAppFailsWithTheCause(t *testing.T) {
	t.Parallel()
	name := unique("cutcert")
	deploy(t, deployer(t), shop(name))
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			cancel(cause)
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Certificate(ctx, refOf(name), []string{name + ".example.test"}, func(orchestrator.Progress) {}); err == nil || err.Error() != cause.Error() {
		t.Errorf("Certificate: %v, want the context's cause alone", err)
	}
}

func TestADeployWhoseWorkloadsArentReadInTimeSaysSo(t *testing.T) {
	t.Parallel()
	name := unique("unread")
	ns := nsFor(name)
	cleared(t, ns)
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/"+ns+"/deployments") {
				<-r.Context().Done()
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	err = b.Deploy(within(t, 5*time.Second), shop(name), func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), name+" isn't ready: its workloads weren't read in time\npod web-") {
		t.Errorf("Deploy: %v, want that its workloads weren't read in time, and its pods", err)
	}
}

func TestCertificateOfAnAppTheClusterDoesntHaveIsErrNoApp(t *testing.T) {
	b := deployer(t)
	var told []orchestrator.Progress
	tell := func(p orchestrator.Progress) { told = append(told, p) }
	if err := b.Certificate(within(t, time.Minute), refOf(unique("absent")), []string{unique("absent") + ".example.test"}, tell); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Certificate of an app never deployed: %v, want ErrNoApp", err)
	}
	if err := b.Certificate(within(t, time.Minute), refOf("kube-system"), []string{"kube-system.example.test"}, tell); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Certificate of the cluster's own namespace: %v, want ErrNoApp", err)
	}
	if len(told) != 0 {
		t.Errorf("Certificate of an app the cluster doesn't have told %+v, want nothing", told)
	}
}

func TestACallOnAnEndedContextFailsAndADeployChangesNothing(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	there := unique("there")
	deploy(t, b, shop(there))
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	cancel(cause)
	name := unique("ended")
	cleared(t, nsFor(name))
	var steps []orchestrator.Step
	if err := b.Deploy(ctx, shop(name), starts(&steps)); !errors.Is(err, cause) {
		t.Errorf("Deploy on an ended context: %v, want its cause", err)
	}
	if len(steps) != 0 {
		t.Errorf("a deploy on an ended context told the steps %v", steps)
	}
	absent(t, name)
	if err := b.Certificate(ctx, refOf(there), []string{there + ".example.test"}, func(orchestrator.Progress) {}); !errors.Is(err, cause) {
		t.Errorf("Certificate on an ended context: %v, want its cause", err)
	}
	if _, err := b.Nodes(ctx); !errors.Is(err, cause) {
		t.Errorf("Nodes on an ended context: %v, want its cause", err)
	}
}

func TestADeployWhoseContextEndsWhileItWaitsFailsWithTheCause(t *testing.T) {
	t.Parallel()
	name := unique("interrupted")
	cleared(t, nsFor(name))
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	done := make(chan error, 1)
	go func() { done <- deployer(t).Deploy(ctx, shop(name), func(orchestrator.Progress) {}) }()
	blocked(t, done, 3*time.Second, "with none of its pods ready")
	cancel(cause)
	if err := returned(t, done); !errors.Is(err, cause) || strings.Contains(err.Error(), "pod ") {
		t.Errorf("Deploy: %v, want the context's cause alone", err)
	}
}

func TestADeployWhoseContextEndsAsItAppliesFailsWithTheCause(t *testing.T) {
	t.Parallel()
	name := unique("cut")
	cleared(t, nsFor(name))
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	err := deployer(t).Deploy(ctx, shop(name), func(p orchestrator.Progress) {
		s := p.Step
		if s == orchestrator.Applying {
			cancel(cause)
		}
	})
	if err == nil || err.Error() != cause.Error() {
		t.Errorf("Deploy: %v, want the context's cause alone", err)
	}
}

func TestACallThroughAHostToAnAPIThatNeverAnswersFailsInTime(t *testing.T) {
	if got := k3s.RequestTimeout(); got != time.Minute {
		t.Fatalf("requestTimeout = %s, want 1m", got)
	}
	k3s.SetRequestTimeout(t, 500*time.Millisecond)
	release := make(chan struct{})
	silent := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer silent.Close()
	defer close(release)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: silent.Certificate().Raw})
	config := clientcmdapi.NewConfig()
	config.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	config.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	config.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	config.CurrentContext = "x"
	text, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	b := k3s.Through(hostTo{&controlPlane{kubeconfig: string(text)}, silent.Listener.Addr().String()}, k3s.Cluster{})
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := b.Nodes(context.Background())
		done <- err
	}()
	select {
	case err := <-done:
		if took := time.Since(start); err == nil || took < 400*time.Millisecond {
			t.Errorf("Nodes: %v after %s, want a failure after the request timeout", err, took)
		}
	case <-time.After(5 * time.Second):
		t.Error("a call to an API that never answers hasn't failed after 5 seconds")
	}
}

type hostTo struct {
	*controlPlane
	address string
}

func (h hostTo) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", h.address)
}

func TestNodesAreTheClustersNodesOrderedByName(t *testing.T) {
	ctx := context.Background()
	id := unique("node")
	wanted := func() int32 {
		d, err := admin.AppsV1().DaemonSets("kube-system").Get(ctx, "traefik", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return d.Status.DesiredNumberScheduled
	}
	before := wanted()
	t.Cleanup(func() {
		pods, err := admin.CoreV1().Pods("kube-system").List(ctx, metav1.ListOptions{LabelSelector: "app=traefik"})
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range pods.Items {
			if strings.Contains(fmt.Sprint(p.Spec.Affinity), id) {
				admin.CoreV1().Pods("kube-system").Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: ptr.To(int64(0))})
			}
		}
		for deadline := time.Now().Add(time.Minute); wanted() != before; time.Sleep(200 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("Traefik is still wanted on %d nodes a minute after the test's nodes were deleted, want %d as before", wanted(), before)
			}
		}
	})
	make := func(name string, labels map[string]string, unschedulable bool, status corev1.NodeStatus) {
		t.Helper()
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}, Spec: corev1.NodeSpec{Unschedulable: unschedulable}}
		created, err := admin.CoreV1().Nodes().Create(ctx, n, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { admin.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{}) })
		err = retry(within(t, time.Minute), func() error {
			created.Status = status
			_, err := admin.CoreV1().Nodes().UpdateStatus(ctx, created, metav1.UpdateOptions{})
			if apierrors.IsConflict(err) {
				if latest, err := admin.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{}); err == nil {
					created = latest
				}
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	status := func(ready corev1.ConditionStatus, arch, address, memory string) corev1.NodeStatus {
		return corev1.NodeStatus{
			Capacity:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memory)},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}},
			Addresses:  []corev1.NodeAddress{{Type: corev1.NodeHostName, Address: "host"}, {Type: corev1.NodeInternalIP, Address: address}, {Type: corev1.NodeInternalIP, Address: "fd00::1"}},
			NodeInfo:   corev1.NodeSystemInfo{Architecture: arch, KubeletVersion: "v1.37.2+k3s1"},
		}
	}
	make(id+"-z", map[string]string{"node-role.kubernetes.io/control-plane": "true"}, false, status(corev1.ConditionTrue, "amd64", "10.0.0.2", "2021376Ki"))
	make(id+"-a", nil, true, status(corev1.ConditionFalse, "arm64", "10.0.0.3", "2014832Ki"))
	make(id+"-c", nil, true, status(corev1.ConditionTrue, "amd64", "10.0.0.5", "2021376Ki"))
	make(id+"-g", nil, false, status(corev1.ConditionUnknown, "amd64", "10.0.0.4", "2Gi"))
	make(id+"-m", map[string]string{"node-role.kubernetes.io/control-plane": "false"}, false, corev1.NodeStatus{})
	make(id+"-u", nil, true, corev1.NodeStatus{})
	all, err := deployer(t).Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []model.NodeState
	for _, n := range all {
		if strings.HasPrefix(n.Name, id) {
			got = append(got, n)
		}
	}
	want := []model.NodeState{
		{Name: id + "-a", Address: "10.0.0.3", Architecture: "arm64", Version: "v1.37.2+k3s1", MemoryMiB: 1967, Readiness: model.NodeNotReady, Cordoned: true},
		{Name: id + "-c", Address: "10.0.0.5", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeReady, Cordoned: true},
		{Name: id + "-g", Address: "10.0.0.4", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 2048, Readiness: model.NodeNotReady},
		{Name: id + "-m", Readiness: model.NodeReadinessUnknown},
		{Name: id + "-u", Readiness: model.NodeReadinessUnknown, Cordoned: true},
		{Name: id + "-z", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, ControlPlane: true, Readiness: model.NodeReady},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Nodes:\n got %+v\nwant %+v", got, want)
	}
}

func failing(t *testing.T, n int) (*k3s.Backend, *int) {
	t.Helper()
	return losing(t, n, false)
}

func losing(t *testing.T, n int, answered bool) (*k3s.Backend, *int) {
	t.Helper()
	b, requests, _ := losingA(t, n, answered)
	return b, requests
}

func losingA(t *testing.T, n int, answered bool) (*k3s.Backend, *int, *string) {
	t.Helper()
	requests, lost := new(int), new(string)
	var mu sync.Mutex
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			*requests++
			hit := *requests == n
			if hit {
				*lost = r.Method + " " + r.URL.Path
			}
			mu.Unlock()
			if hit {
				if answered {
					if res, err := rt.RoundTrip(r); err == nil {
						io.Copy(io.Discard, res.Body)
						res.Body.Close()
					}
				}
				return nil, errors.New("the connection is lost")
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b, requests, lost
}

func recordHasWhatIsApplied(t *testing.T, app, when string) {
	t.Helper()
	listed := record(t, app)
	for _, o := range applied(t, app) {
		if !slices.Contains(listed, o) {
			t.Errorf("%s: the cluster has %s, and the record lists only %q", when, o, listed)
		}
	}
}

func objectsOf(app model.App) []string {
	names := []string{"NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec"}
	for _, c := range app.Containers {
		if sec := k3s.ContainerSecretOf(app.Name, c.Name, c.Env); sec != "" {
			names = append(names, "Secret/"+sec)
		}
		names = append(names, "Deployment.apps/"+c.Name)
		if c.Port != 0 {
			names = append(names, "Service/"+c.Name)
		}
	}
	for _, cron := range app.Cron {
		if sec := k3s.CronSecretOf(app.Name, cron.Name, cron.Env); sec != "" {
			names = append(names, "Secret/"+sec)
		}
		names = append(names, "CronJob.batch/"+cron.Name)
	}
	for _, r := range app.Routes {
		if r.DefaultHost {
			if app.Domain != "" {
				names = append(names, "Ingress.networking.k8s.io/"+r.Name)
			}
		} else {
			names = append(names, "Ingress.networking.k8s.io/"+r.Name)
		}
	}
	slices.Sort(names)
	return names
}

func TestADeployThatFailsAtAnyRequestLosesNoObjectFromTheRecordAndADeployAgainFinishes(t *testing.T) {
	t.Parallel()
	for name, answered := range map[string]bool{"the request never sent": false, "its answer lost": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			deployFailingAtEachRequest(t, answered)
		})
	}
}

func deployFailingAtEachRequest(t *testing.T, answered bool) {
	again := deployer(t)
	const batch = 4
	for base := 1; ; base += batch {
		if base > 200 {
			t.Fatal("a deploy made more than 200 requests")
		}
		var reached atomic.Int32
		reached.Store(1000)
		var wg sync.WaitGroup
		for i := range batch {
			n := base + i
			wg.Go(func() {
				name := unique("crash")
				ns := nsFor(name)
				defer admin.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{})
				stop := kubelet(t, ns)
				defer stop()
				first := shop(name)
				if err := again.Deploy(within(t, time.Minute), first, func(orchestrator.Progress) {}); err != nil {
					t.Errorf("Deploy: %v", err)
					return
				}
				second := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Containers: []model.Container{
					{Name: "api", Image: "example.test/api:1", Port: 9000, Replicas: 1},
					{Name: "worker", Image: "example.test/worker:2", Replicas: 1},
				}, Routes: []model.Route{
					{Name: "api", Host: "api." + name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
				}}
				var requests int
				var lost string
				var mutated bool
				config := rest.CopyConfig(adminConfig)
				config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
					return roundTripper(func(r *http.Request) (*http.Response, error) {
						requests++
						write := r.Method != http.MethodGet && r.Method != http.MethodHead
						if requests == n {
							lost = r.Method + " " + r.URL.Path
							if answered {
								if write {
									mutated = true
								}
								if res, err := rt.RoundTrip(r); err == nil {
									io.Copy(io.Discard, res.Body)
									res.Body.Close()
								}
							}
							return nil, errors.New("the connection is lost")
						}
						if write {
							mutated = true
						}
						return rt.RoundTrip(r)
					})
				})
				b, err := k3s.New(config)
				if err != nil {
					t.Errorf("New: %v", err)
					return
				}
				err = b.Deploy(within(t, time.Minute), second, func(orchestrator.Progress) {})
				when := fmt.Sprintf("after a deploy whose request %d failed", n)
				recordHasWhatIsApplied(t, name, when)
				if requests < n {
					for cur := reached.Load(); int32(n) < cur && !reached.CompareAndSwap(cur, int32(n)); cur = reached.Load() {
					}
					if err != nil {
						t.Errorf("Deploy with no request failed: %v", err)
						return
					}
					if n < 10 {
						t.Errorf("the deploy made %d requests, too few to have applied anything", requests)
					}
					if got, want := applied(t, name), objectsOf(second); !slices.Equal(got, want) {
						t.Errorf("the cluster has %q, want %q", got, want)
					}
					if got, want := record(t, name), objectsOf(second); !slices.Equal(got, want) {
						t.Errorf("the record lists %q, want %q", got, want)
					}
					return
				}
				if err == nil {
					replicas := slices.ContainsFunc([]string{"pods", "replicasets", "events"}, func(kind string) bool {
						return strings.HasPrefix(lost, "GET ") && strings.HasSuffix(lost, "/namespaces/"+ns+"/"+kind)
					})
					if got, want := applied(t, name), objectsOf(second); !replicas || !slices.Equal(got, want) {
						t.Errorf("%s, %s, the deploy succeeded, and the cluster has %q, want %q", when, lost, got, want)
					}
				}
				if mutated {
					if err := again.Deploy(within(t, time.Minute), first, func(orchestrator.Progress) {}); err != nil {
						t.Errorf("Deploy: %v", err)
						return
					}
				}
				if got, want := applied(t, name), objectsOf(first); !slices.Equal(got, want) {
					t.Errorf("%s and a deploy of the app before: the cluster has %q, want %q", when, got, want)
				}
			})
		}
		wg.Wait()
		if reached.Load() < 1000 || t.Failed() {
			return
		}
	}
}

func TestSequencesOfDeploysMatchAModel(t *testing.T) {
	t.Parallel()
	for seed := range uint64(4) {
		rng := rand.New(rand.NewPCG(seed, 4))
		name := unique("model")
		ns := nsFor(name)
		cleared(t, ns)
		kubelet(t, ns)
		var history []string
		for range 6 {
			app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name}
			for _, c := range []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1},
				{Name: "api", Image: "example.test/api:1", Port: 9000, Replicas: 1},
				{Name: "worker", Image: "example.test/worker:1", Replicas: 1},
			} {
				if rng.IntN(2) == 0 {
					c.Image = fmt.Sprintf("%s-%d", c.Image, rng.IntN(3))
					c.Strategy = []model.DeployStrategy{model.StrategyDefault, model.StrategyRolling, model.StrategyRecreate}[rng.IntN(3)]
					app.Containers = append(app.Containers, c)
					if c.Name == "web" {
						app.Routes = append(app.Routes, model.Route{Name: "web", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
					}
				}
			}
			if len(app.Containers) == 0 {
				app.Containers = []model.Container{{Name: "worker", Image: "example.test/worker:1", Replicas: 1}}
			}
			if rng.IntN(2) == 0 {
				app.Containers[0].Env = map[string]model.Value{"A": {Value: fmt.Sprint(rng.IntN(3)), Secret: true}}
			}
			fail := 0
			if rng.IntN(2) == 0 {
				fail = 1 + rng.IntN(30)
			}
			b, requests, lost := losingA(t, fail, false)
			err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
			history = append(history, fmt.Sprintf("deploy %q failing request %d: %v", objectsOf(app), fail, err))
			when := fmt.Sprintf("seed %d, after %s", seed, strings.Join(history, "; "))
			told := slices.Contains([]string{"pods", "replicasets", "events"}, path.Base(*lost)) && strings.HasPrefix(*lost, "GET ")
			if failed := fail != 0 && *requests >= fail && !(told && err == nil); failed != (err != nil) {
				t.Fatalf("%s: Deploy returned %v after %d requests", when, err, *requests)
			}
			recordHasWhatIsApplied(t, name, when)
			if err != nil {
				continue
			}
			if got, want := applied(t, name), objectsOf(app); !slices.Equal(got, want) {
				t.Fatalf("%s: the cluster has %q, want %q", when, got, want)
			}
			if got, want := record(t, name), objectsOf(app); !slices.Equal(got, want) {
				t.Fatalf("%s: the record lists %q, want %q", when, got, want)
			}
			for _, c := range app.Containers {
				d, derr := admin.AppsV1().Deployments(ns).Get(context.Background(), c.Name, metav1.GetOptions{})
				if derr != nil {
					t.Fatalf("%s: get deployment %s: %v", when, c.Name, derr)
				}
				if c.Recreate() {
					if d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || d.Spec.Strategy.RollingUpdate != nil {
						t.Fatalf("%s: %s strategy = %+v, want Recreate", when, c.Name, d.Spec.Strategy)
					}
				} else {
					ru := d.Spec.Strategy.RollingUpdate
					if d.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType || ru == nil || ru.MaxUnavailable.IntVal != 0 || ru.MaxSurge.IntVal != 1 {
						t.Fatalf("%s: %s strategy = %+v, want RollingUpdate(0,1)", when, c.Name, d.Spec.Strategy)
					}
				}
			}
		}
	}
}

type controlPlane struct {
	kubeconfig string
	broken     bool

	mu    sync.Mutex
	runs  []string
	dials []string
}

func (h *controlPlane) Run(_ context.Context, cmd string, stdin io.Reader) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs = append(h.runs, cmd)
	if cmd != "cat /etc/rancher/k3s/k3s.yaml" || stdin != nil {
		return "", fmt.Errorf("exit 127: %s: not found", cmd)
	}
	if h.kubeconfig == "" {
		return "", errors.New("exit 1: cat: /etc/rancher/k3s/k3s.yaml: No such file or directory")
	}
	return h.kubeconfig, nil
}

func (h *controlPlane) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return h.Run(ctx, cmd, nil)
}

func (h *controlPlane) Upload(context.Context, string, io.Reader, fs.FileMode) error {
	return errors.New("the test's control plane takes no files")
}

func (h *controlPlane) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	h.mu.Lock()
	h.dials = append(h.dials, addr)
	broken := h.broken
	h.mu.Unlock()
	if broken {
		return nil, errors.New("the connection to the host is lost")
	}
	api, err := url.Parse(adminConfig.Host)
	if err != nil {
		return nil, err
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp", api.Host)
}

func TestThroughAHostTheBackendReadsTheKubeconfigOnceAndDialsTheAPIThroughIt(t *testing.T) {
	t.Parallel()
	host := &controlPlane{kubeconfig: string(kubeconfig)}
	b := k3s.Through(host, k3s.Cluster{})
	if err := b.Check(shop("shop")); err != nil || len(host.runs) != 0 {
		t.Errorf("Check: %v, after the commands %q on the host, want none", err, host.runs)
	}
	name := unique("through")
	deploy(t, b, shop(name))
	if err := b.Certificate(within(t, 2*time.Second), refOf(name), []string{name + ".example.test"}, func(orchestrator.Progress) {}); err == nil {
		t.Error("Certificate with none asked for succeeded")
	}
	if _, err := b.Nodes(within(t, time.Minute)); err != nil {
		t.Errorf("Nodes: %v", err)
	}
	if want := []string{"cat /etc/rancher/k3s/k3s.yaml"}; !slices.Equal(host.runs, want) {
		t.Errorf("the commands run on the host were %q, want %q", host.runs, want)
	}
	if len(host.dials) == 0 || slices.ContainsFunc(host.dials, func(addr string) bool { return addr != "127.0.0.1:6443" }) {
		t.Errorf("the addresses dialed through the host were %q, want the API's on the host, 127.0.0.1:6443", host.dials)
	}
	if got := applied(t, name); !slices.Equal(got, objectsOf(shop(name))) {
		t.Errorf("the cluster has %q, want %q", got, objectsOf(shop(name)))
	}
}

func TestAFailedRequestPrintsNothing(t *testing.T) {
	t.Parallel()
	out, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	stderr := os.Stderr
	os.Stderr = out
	defer func() { os.Stderr = stderr }()
	name := unique("quiet")
	cleared(t, nsFor(name))
	for n := 1; n <= 12; n++ {
		b, _ := failing(t, n)
		if err := b.Deploy(within(t, time.Minute), web(name, 1), func(orchestrator.Progress) {}); err == nil {
			t.Errorf("a deploy whose request %d failed succeeded", n)
		}
	}
	os.Stderr = stderr
	printed, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	if len(printed) != 0 {
		t.Errorf("the failed deploys printed:\n%s", printed)
	}
}

func TestAKubeconfigMakesTheBackendRunNothingAndReadNoFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ran := filepath.Join(dir, "ran")
	plugin := filepath.Join(dir, "plugin")
	credential := `{"apiVersion":"client.authentication.k8s.io/v1","kind":"ExecCredential","status":{"token":"t"}}`
	if err := os.WriteFile(plugin, []byte("#!/bin/sh\ntouch "+ran+"\necho '"+credential+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte(reader.BearerToken), 0o600); err != nil {
		t.Fatal(err)
	}
	own, err := clientcmd.Load(kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	user := own.AuthInfos[own.Contexts[own.CurrentContext].AuthInfo]
	keyFile, certFile := filepath.Join(dir, "key"), filepath.Join(dir, "cert")
	if err := os.WriteFile(keyFile, user.ClientKeyData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, user.ClientCertificateData, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*clientcmdapi.AuthInfo){
		"a command to run": func(u *clientcmdapi.AuthInfo) {
			u.Exec = &clientcmdapi.ExecConfig{APIVersion: "client.authentication.k8s.io/v1", Command: plugin, InteractiveMode: clientcmdapi.NeverExecInteractiveMode}
		},
		"a file to read a token from": func(u *clientcmdapi.AuthInfo) { u.TokenFile = token },
		"files of the client's key and certificate": func(u *clientcmdapi.AuthInfo) {
			u.ClientKey, u.ClientCertificate = keyFile, certFile
		},
	} {
		config := own.DeepCopy()
		u := config.AuthInfos[config.Contexts[config.CurrentContext].AuthInfo]
		u.ClientKeyData, u.ClientCertificateData = nil, nil
		change(u)
		text, err := clientcmd.Write(*config)
		if err != nil {
			t.Fatal(err)
		}
		host := &controlPlane{kubeconfig: string(text)}
		_, err = k3s.Through(host, k3s.Cluster{}).Running(within(t, 30*time.Second))
		if err == nil {
			t.Errorf("%s: the backend listed pods with a credential the kubeconfig doesn't hold", name)
		}
		if _, err := os.Stat(ran); err == nil {
			t.Fatalf("%s: the backend ran the kubeconfig's command on this machine", name)
		}
	}
}

func TestCallsAtOnceThroughOneHostReadTheKubeconfigOnce(t *testing.T) {
	t.Parallel()
	host := &controlPlane{kubeconfig: string(kubeconfig)}
	b := k3s.Through(host, k3s.Cluster{})
	var calls sync.WaitGroup
	for range 8 {
		calls.Go(func() {
			if _, err := b.Nodes(within(t, time.Minute)); err != nil {
				t.Errorf("Nodes: %v", err)
			}
		})
	}
	calls.Wait()
	host.mu.Lock()
	defer host.mu.Unlock()
	if len(host.runs) != 1 {
		t.Errorf("the kubeconfig was read %d times, want once", len(host.runs))
	}
}

func TestWithoutAHostEveryCallThatNeedsTheAPIFails(t *testing.T) {
	t.Parallel()
	b := k3s.Through(nil, k3s.Cluster{})
	ctx := within(t, time.Minute)
	_, nodes := b.Nodes(ctx)
	_, running := b.Running(ctx)
	for method, err := range map[string]error{
		"Deploy":      b.Deploy(ctx, shop("shop"), func(orchestrator.Progress) {}),
		"Certificate": b.Certificate(ctx, refOf("shop"), []string{"shop.example.test"}, func(orchestrator.Progress) {}),
		"Nodes":       nodes,
		"Running":     running,
	} {
		if want := "the cluster has no control plane to reach it through"; err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %q", method, err, want)
		}
	}
}

func secrets(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, line := range strings.Split(string(kubeconfig), "\n") {
		key, value, _ := strings.Cut(strings.TrimSpace(line), ": ")
		switch key {
		case "client-key-data", "client-certificate-data", "token", "password":
			out = append(out, value)
		}
	}
	if len(out) < 2 {
		t.Fatalf("the kubeconfig holds %d secrets, want its client's key and certificate", len(out))
	}
	return out
}

func TestTheKubeconfigIsInNoErrorAndNoFile(t *testing.T) {
	home := t.TempDir()
	for _, v := range []string{"HOME", "TMPDIR", "XDG_CACHE_HOME", "XDG_CONFIG_HOME", "KUBECACHEDIR"} {
		t.Setenv(v, home)
	}
	t.Chdir(home)
	name := unique("leak")
	cleared(t, nsFor(name))
	step := func(orchestrator.Progress) {}
	short := func() context.Context { return within(t, 4*time.Second) }
	garbled := strings.Replace(string(kubeconfig), "client-key-data: ", "client-key-data: !!", 1)
	if garbled == string(kubeconfig) {
		t.Fatal("the kubeconfig has no client-key-data")
	}
	errs := map[string]error{
		"no kubeconfig on the host":       k3s.Through(&controlPlane{}, k3s.Cluster{}).Deploy(short(), shop(name), step),
		"a kubeconfig that can't be read": k3s.Through(&controlPlane{kubeconfig: garbled}, k3s.Cluster{}).Deploy(short(), shop(name), step),
		"a kubeconfig cut short":          k3s.Through(&controlPlane{kubeconfig: string(kubeconfig[:len(kubeconfig)/2])}, k3s.Cluster{}).Deploy(short(), shop(name), step),
		"a host that connects nowhere":    k3s.Through(&controlPlane{kubeconfig: string(kubeconfig), broken: true}, k3s.Cluster{}).Deploy(short(), shop(name), step),
	}
	b := k3s.Through(&controlPlane{kubeconfig: string(kubeconfig)}, k3s.Cluster{})
	refused := web(name, 1)
	refused.Containers[0].Port = 70000
	errs["an object the API refuses"] = b.Deploy(short(), refused, step)
	errs["a rollout that isn't ready in time"] = b.Deploy(short(), shop(name), step)
	errs["a certificate that isn't issued in time"] = b.Certificate(short(), refOf(name), []string{name + ".example.test"}, func(orchestrator.Progress) {})
	lost := &controlPlane{kubeconfig: string(kubeconfig)}
	c := k3s.Through(lost, k3s.Cluster{})
	if _, err := c.Nodes(short()); err != nil {
		t.Fatal(err)
	}
	lost.mu.Lock()
	lost.kubeconfig, lost.broken = "", true
	lost.mu.Unlock()
	errs["a connection lost after it was made"] = c.Deploy(short(), shop(unique("lost")), step)

	for when, err := range errs {
		if err == nil {
			t.Errorf("%s: the call succeeded", when)
			continue
		}
		for _, secret := range secrets(t) {
			if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), secret[:24]) {
				t.Errorf("%s: the error holds a secret of the kubeconfig: %v", when, err)
			}
		}
	}
	for when, want := range map[string]string{
		"no kubeconfig on the host":       "reading the control plane's /etc/rancher/k3s/k3s.yaml: exit 1: cat: /etc/rancher/k3s/k3s.yaml: No such file or directory",
		"a kubeconfig that can't be read": "the control plane's /etc/rancher/k3s/k3s.yaml isn't a kubeconfig",
		"a kubeconfig cut short":          "the control plane's /etc/rancher/k3s/k3s.yaml isn't a kubeconfig",
	} {
		if err := errs[when]; err != nil && err.Error() != want {
			t.Errorf("%s: %v, want %q", when, err, want)
		}
	}
	var written []string
	fs.WalkDir(os.DirFS(home), ".", func(path string, d fs.DirEntry, err error) error {
		if path != "." {
			written = append(written, path)
		}
		return nil
	})
	if len(written) != 0 {
		t.Errorf("the calls wrote the files %q", written)
	}
}

func held(t *testing.T, app string) (release func()) {
	t.Helper()
	services := admin.CoreV1().Services(nsFor(app))
	patch := func(finalizers string) error {
		_, err := services.Patch(context.Background(), "web", types.MergePatchType, []byte(`{"metadata":{"finalizers":`+finalizers+`}}`), metav1.PatchOptions{})
		return err
	}
	if err := patch(`["example.test/held"]`); err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(func() { patch("null") })
	t.Cleanup(release)
	return release
}

func terminating(t *testing.T, namespace string) bool {
	t.Helper()
	ns, err := admin.CoreV1().Namespaces().Get(context.Background(), namespace, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return ns.DeletionTimestamp != nil
}

func remove(t *testing.T, b *k3s.Backend, app string) <-chan error {
	done := make(chan error, 1)
	go func() { done <- b.Remove(within(t, 2*time.Minute), refOf(app), func(orchestrator.Progress) {}) }()
	return done
}

func TestARemovalOfAnAppOfContainersReturnsOnceNothingOfItIsLeft(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name, other := unique("removed"), unique("kept")
	deploy(t, b, shop(name))
	deploy(t, b, shop(other))
	release := held(t, name)
	done := remove(t, b, name)
	blocked(t, done, 3*time.Second, "with an object of the app still there")
	if !terminating(t, nsFor(name)) {
		t.Error("the app's namespace isn't being deleted")
	}
	if _, ok := appNamed(t, b, name); !ok {
		t.Errorf("Apps lacks %s while it is being removed", name)
	}
	release()
	if err := returned(t, done); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	gone(t, name)
	if _, ok := appNamed(t, b, name); ok {
		t.Errorf("Apps has %s once it is removed", name)
	}
	if terminating(t, nsFor(other)) || !slices.Equal(applied(t, other), objectsOf(shop(other))) {
		t.Errorf("removing %s left of %s: %q", name, other, applied(t, other))
	}
}

func TestRemoveOfAnAppTheClusterDoesntHaveIsErrNoAppAndRemovesNothing(t *testing.T) {
	b := deployer(t)
	var told []orchestrator.Progress
	tell := func(p orchestrator.Progress) { told = append(told, p) }
	if err := b.Remove(within(t, time.Minute), refOf(unique("absent")), tell); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Remove of an app never deployed: %v, want ErrNoApp", err)
	}
	plain, other, partial := unique("plain"), unique("other"), unique("partial")
	for _, name := range []string{plain, other, partial} {
		cleared(t, nsFor(name))
	}
	createNamespace(t, nsFor(plain))
	otherNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsFor(other), Labels: map[string]string{
		"moostack.dev/project": projectOf(other), "moostack.dev/environment": environmentOf(other), appLabel: "shop",
	}}}
	if _, err := admin.CoreV1().Namespaces().Create(context.Background(), otherNS, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CoreV1().ConfigMaps(nsFor(other)).Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf("shop"), Labels: map[string]string{appLabel: "shop"}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	partialNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsFor(partial), Labels: map[string]string{
		"moostack.dev/project": projectOf(partial), "moostack.dev/environment": environmentOf(partial),
	}}}
	if _, err := admin.CoreV1().Namespaces().Create(context.Background(), partialNS, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CoreV1().ConfigMaps(nsFor(partial)).Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "kept"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{plain, other, partial} {
		if err := b.Remove(within(t, time.Minute), refOf(name), tell); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Remove of %s, which is no app: %v, want ErrNoApp", name, err)
		}
		if terminating(t, nsFor(name)) {
			t.Errorf("the namespace %s is being deleted", nsFor(name))
		}
	}
	for _, emptyRef := range []model.AppRef{
		{Project: "", Environment: "prod", Name: "web"},
		{Project: "acme", Environment: "", Name: "web"},
		{Project: "acme", Environment: "prod", Name: ""},
	} {
		if err := b.Remove(within(t, time.Minute), emptyRef, tell); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Remove of incomplete %+v: %v, want ErrNoApp", emptyRef, err)
		}
	}
	if err := b.Remove(within(t, time.Minute), model.AppRef{Project: "kube", Environment: "system", Name: "console"}, tell); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Remove of an app of a kube-* namespace: %v, want ErrNoApp", err)
	}
	for namespace, name := range map[string]string{nsFor(other): k3s.RecordOf("shop"), nsFor(partial): "kept"} {
		if _, err := admin.CoreV1().ConfigMaps(namespace).Get(context.Background(), name, metav1.GetOptions{}); err != nil {
			t.Errorf("the ConfigMap %s of %s after the removals: %v, want it left", name, namespace, err)
		}
	}
	if len(told) != 0 {
		t.Errorf("the removals of what is no app told %+v, want nothing", told)
	}
}

func TestARemovalThatFailsAtAnyRequestAndIsRunAgainEndsWithTheAppGone(t *testing.T) {
	t.Parallel()
	for how, answered := range map[string]bool{"the request never sent": false, "its answer lost": true} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			again := deployer(t)
			const batch = 4
			for base := 1; ; base += batch {
				if base > 100 {
					t.Fatal("a removal made more than 100 requests")
				}
				var reached atomic.Int32
				reached.Store(1000)
				var wg sync.WaitGroup
				for i := range batch {
					n := base + i
					wg.Go(func() {
						name := unique("crash")
						ns := nsFor(name)
						defer admin.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{})
						stop := kubelet(t, ns)
						if err := again.Deploy(within(t, 2*time.Minute), shop(name), func(orchestrator.Progress) {}); err != nil {
							stop()
							t.Errorf("Deploy: %v", err)
							return
						}
						stop()
						b, requests, lost := losingA(t, n, answered)
						err := b.Remove(within(t, 2*time.Minute), refOf(name), func(orchestrator.Progress) {})
						if path.Base(*lost) == "pods" && strings.HasPrefix(*lost, "GET ") && strings.Contains(*lost, "/namespaces/"+ns+"/") && err == nil {
							gone(t, name)
							return
						}
						if *requests < n {
							for cur := reached.Load(); int32(n) < cur && !reached.CompareAndSwap(cur, int32(n)); cur = reached.Load() {
							}
							if err != nil {
								t.Errorf("Remove with no request failed: %v", err)
								return
							}
							if n < 4 {
								t.Errorf("the removal made %d requests, too few to have removed anything", *requests)
							}
							gone(t, name)
							return
						}
						if err == nil {
							t.Errorf("Remove whose request %d failed succeeded", n)
						}
						err = again.Remove(within(t, 2*time.Minute), refOf(name), func(orchestrator.Progress) {})
						if err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
							t.Errorf("Remove again after request %d failed: %v", n, err)
							return
						}
						gone(t, name)
					})
				}
				wg.Wait()
				if reached.Load() < 1000 || t.Failed() {
					return
				}
			}
		})
	}
}

func TestARemovalInterruptedWhileItWaitsFailsWithTheCauseAndRunAgainFinishes(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("cutremoval")
	deploy(t, b, shop(name))
	release := held(t, name)
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	done := make(chan error, 1)
	go func() { done <- b.Remove(ctx, refOf(name), func(orchestrator.Progress) {}) }()
	blocked(t, done, 3*time.Second, "with an object of the app still there")
	cancel(cause)
	if err := returned(t, done); err == nil || err.Error() != cause.Error() {
		t.Errorf("Remove: %v, want the context's cause alone", err)
	}
	again := remove(t, b, name)
	blocked(t, again, 3*time.Second, "with an object of the app still there")
	release()
	if err := returned(t, again); err != nil {
		t.Errorf("Remove again: %v", err)
	}
	gone(t, name)
}

func TestARemovalThatIsntDoneInTimeSaysTheAppIsStillThere(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("slowremoval")
	deploy(t, b, shop(name))
	held(t, name)
	err := b.Remove(within(t, 4*time.Second), refOf(name), func(orchestrator.Progress) {})
	if want := "removing " + name + ": it is still there"; err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Errorf("Remove: %v, want prefix %q", err, want)
	}
}

func TestARemovalOnAnEndedContextFailsAndRemovesNothing(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("kept")
	deploy(t, b, shop(name))
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	cancel(cause)
	if err := b.Remove(ctx, refOf(name), func(orchestrator.Progress) {}); !errors.Is(err, cause) {
		t.Errorf("Remove on an ended context: %v, want its cause", err)
	}
	if got, want := applied(t, name), objectsOf(shop(name)); !slices.Equal(got, want) {
		t.Errorf("a removal on an ended context left %q of the app, want %q", got, want)
	}
}

func appNamed(t *testing.T, b *k3s.Backend, name string) (model.AppState, bool) {
	t.Helper()
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	if !slices.IsSortedFunc(apps, func(x, y model.AppState) int {
		return cmp.Or(strings.Compare(x.Project, y.Project), strings.Compare(x.Environment, y.Environment), strings.Compare(x.Name, y.Name))
	}) {
		t.Errorf("Apps isn't ordered by project, then environment, then name: %+v", apps)
	}
	i := slices.IndexFunc(apps, func(a model.AppState) bool { return a.Name == name })
	if i < 0 {
		return model.AppState{}, false
	}
	return apps[i], true
}

func TestAppsAreTheClustersAppsWithTheirReplicasImagesAndHosts(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("state")
	cleared(t, nsFor(name))
	if _, ok := appNamed(t, b, name); ok {
		t.Fatalf("Apps has %s before its deploy", name)
	}
	app := shop(name)
	app.Containers = append(app.Containers, model.Container{Name: "cron", Image: "example.test/worker:1", Replicas: 1})
	if err := b.Deploy(within(t, 3*time.Second), app, func(orchestrator.Progress) {}); err == nil {
		t.Fatal("Deploy succeeded with no pod ready")
	}
	want := model.AppState{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Ready: 0, Want: 4,
		Containers: []string{"cron", "web", "worker"},
		Images:     []string{"example.test/worker:1", "example.test/web:1"},
	}
	if got, _ := appNamed(t, b, name); !reflect.DeepEqual(got, want) {
		t.Errorf("the app with no pod ready is\n%+v, want\n%+v", got, want)
	}
	deploy(t, b, app)
	want.Ready = 4
	want.Hosts = []string{name + ".example.test"}
	if got, _ := appNamed(t, b, name); !reflect.DeepEqual(got, want) {
		t.Errorf("the app deployed is\n%+v, want\n%+v", got, want)
	}
	for _, own := range []string{"kube-system", "cert-manager", "default", "moostack-system"} {
		if _, ok := appNamed(t, b, own); ok {
			t.Errorf("Apps has %s, a namespace of the cluster's own", own)
		}
	}
	if err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, ok := appNamed(t, b, name); ok {
		t.Errorf("Apps has %s after its removal", name)
	}
}

func TestAppsListsContainersAndVolumesIncludingRetainedVolumes(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("appvols")
	cleared(t, nsFor(name))
	app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Containers: []model.Container{
		{Name: "web", Image: "example.test/web:1", Replicas: 1, Volumes: []model.Volume{{Name: "shared", Path: "/srv/shared"}}},
		{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "shared", Path: "/db/shared"}, {Name: "data", Path: "/data"}}},
	}}
	deploy(t, b, app)
	got, ok := appNamed(t, b, name)
	if !ok {
		t.Fatalf("Apps lacks %s", name)
	}
	if !slices.Equal(got.Containers, []string{"db", "web"}) || !slices.Equal(got.Volumes, []string{"data", "shared"}) {
		t.Errorf("got containers=%q volumes=%q, want [db web] and [data shared]", got.Containers, got.Volumes)
	}
	app.Containers = []model.Container{{Name: "web", Image: "example.test/web:2", Replicas: 1}}
	deploy(t, b, app)
	got, ok = appNamed(t, b, name)
	if !ok {
		t.Fatalf("Apps lacks %s after redeploy", name)
	}
	if !slices.Equal(got.Containers, []string{"web"}) || !slices.Equal(got.Volumes, []string{"data", "shared"}) {
		t.Errorf("after redeploy got containers=%q volumes=%q, want [web] and [data shared]", got.Containers, got.Volumes)
	}
}

func TestAnAppHasTheReplicasOfItsStatefulSetsAndDaemonSetsToo(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("sets")
	deploy(t, b, web(name, 1))
	own(t, name, statefulSet, daemonSet)
	want := model.AppState{Project: projectOf(name), Environment: environmentOf(name), Name: name, Ready: 4, Want: 4, Containers: []string{"agent", "db", "web"}, Images: []string{"example.test/web:1", "example.test/db", "example.test/agent"}}
	var got model.AppState
	for until := time.Now().Add(30 * time.Second); time.Now().Before(until); time.Sleep(200 * time.Millisecond) {
		var ok bool
		if got, ok = appNamed(t, b, name); !ok {
			t.Fatalf("Apps lacks %s", name)
		}
		if reflect.DeepEqual(got, want) {
			return
		}
	}
	t.Errorf("the app is\n%+v, want\n%+v", got, want)
}

func TestAppsAndRunningOnAnEndedContextFailWithItsCause(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	cancel(cause)
	if _, err := deployer(t).App(ctx, refOf("shop")); err == nil || err.Error() != cause.Error() {
		t.Errorf("App on an ended context: %v, want its cause alone", err)
	}
	if _, err := deployer(t).Apps(ctx); err == nil || err.Error() != cause.Error() {
		t.Errorf("Apps on an ended context: %v, want its cause alone", err)
	}
	if _, err := deployer(t).Running(ctx); err == nil || err.Error() != cause.Error() {
		t.Errorf("Running on an ended context: %v, want its cause alone", err)
	}
}

func TestOnlyANamespaceNamedAsItsLabelSaysIsAnApp(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name, other := unique("named"), unique("mislabelled")
	deploy(t, b, shop(name))
	cleared(t, other)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other, Labels: map[string]string{
		"moostack.dev/project": projectOf(name), "moostack.dev/environment": environmentOf(name), appLabel: name,
	}}}
	if _, err := admin.CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var got []model.AppState
	for _, a := range apps {
		if a.Name == name || a.Name == other {
			got = append(got, a)
		}
	}
	if len(got) != 1 || got[0].Name != name || got[0].Want != 3 {
		t.Errorf("of %s and the namespace %s labelled as it, Apps has %+v, want the app alone, once", name, other, got)
	}
	if err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Remove of an app Apps lists: %v", err)
	}
}

func TestAnAppsStateLeavesOutInitContainersRulesWithoutAHostAndCountsWhatIsntReady(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("parts")
	cleared(t, nsFor(name))
	createApp(t, refOf(name))
	own(t, name, `apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 0
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      initContainers: [{name: migrate, image: example.test/migrate}]
      containers: [{name: web, image: example.test/web}]`, daemonSet, `apiVersion: networking.k8s.io/v1
kind: Ingress
metadata: {name: web}
spec:
  rules:
    - host: `+name+`.example.test
      http: {paths: [{path: /, pathType: Prefix, backend: {service: {name: web, port: {number: 80}}}}]}
    - http: {paths: [{path: /any, pathType: Prefix, backend: {service: {name: web, port: {number: 80}}}}]}`)
	want := model.AppState{Project: projectOf(name), Environment: environmentOf(name), Name: name, Ready: 0, Want: 1, Containers: []string{"agent", "web"}, Images: []string{"example.test/web", "example.test/agent"}, Hosts: []string{name + ".example.test"}}
	var got model.AppState
	for until := time.Now().Add(30 * time.Second); time.Now().Before(until); time.Sleep(200 * time.Millisecond) {
		if got, _ = appNamed(t, b, name); reflect.DeepEqual(got, want) {
			return
		}
	}
	t.Errorf("the app is\n%+v, want\n%+v", got, want)
}

func cutting(t *testing.T, n int, cancel context.CancelCauseFunc, cause error) *k3s.Backend {
	t.Helper()
	requests := 0
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if requests++; requests == n {
				cancel(cause)
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAReadOfTheClustersStateWhoseContextEndsAtARequestFailsWithTheCause(t *testing.T) {
	t.Parallel()
	cause := errors.New("the operation lock is lost")
	appName := unique("cutapp")
	deploy(t, deployer(t), shop(appName))
	for name, read := range map[string]func(b *k3s.Backend, ctx context.Context) error{
		"App":     func(b *k3s.Backend, ctx context.Context) error { _, err := b.App(ctx, refOf(appName)); return err },
		"Apps":    func(b *k3s.Backend, ctx context.Context) error { _, err := b.Apps(ctx); return err },
		"Nodes":   func(b *k3s.Backend, ctx context.Context) error { _, err := b.Nodes(ctx); return err },
		"Running": func(b *k3s.Backend, ctx context.Context) error { _, err := b.Running(ctx); return err },
	} {
		for n := 1; n <= 11; n++ {
			if name != "Apps" && name != "App" && n > 1 {
				continue
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			if err := read(cutting(t, n, cancel, cause), ctx); err == nil || err.Error() != cause.Error() {
				t.Errorf("%s whose context ended at its request %d: %v, want the cause alone", name, n, err)
			}
		}
	}
}

func TestAppReadsSingleAppMatchingAppsAndRejectsAbsentOrMismatched(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("single")
	other := unique("sibling")
	appRef := refOf(name)

	if _, err := b.App(within(t, time.Minute), appRef); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Fatalf("App(absent) = %v, want ErrNoApp", err)
	}

	app := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name,
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
		},
		Cron: []model.Cron{
			{Name: "nightly", Schedule: "0 2 * * *", Image: "example.test/cron:1", Command: []string{"run"}, Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
		},
		Routes: []model.Route{
			{Name: "site", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
		VolumeSpecs: []model.VolumeSpec{
			{Name: "data", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
		},
	}
	deploy(t, b, app)
	deploy(t, b, shop(other))

	got, err := b.App(within(t, time.Minute), appRef)
	if err != nil {
		t.Fatalf("App(%s): %v", appRef, err)
	}
	want, ok := appNamed(t, b, name)
	if !ok {
		t.Fatalf("Apps missing %s", name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("App(%s) =\n%+v\nwant same as Apps:\n%+v", appRef, got, want)
	}
	if len(got.VolumeSpecs) != 1 || got.VolumeSpecs[0].Name != "data" || got.VolumeSpecs[0].Storage != "local" {
		t.Errorf("App.VolumeSpecs = %+v, want [data local]", got.VolumeSpecs)
	}

	collidingOwner := model.AppRef{Project: "col-" + name, Environment: "prod", Name: "web"}
	collidingNS := createApp(t, collidingOwner)
	cleared(t, collidingNS)
	if _, err := b.App(within(t, time.Minute), model.AppRef{Project: "col", Environment: name + "-prod", Name: "web"}); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("App(colliding labels) = %v, want ErrNoApp", err)
	}

	release := held(t, name)
	_ = b.Remove(within(t, 2*time.Second), appRef, func(orchestrator.Progress) {})
	gotTerm, err := b.App(within(t, time.Minute), appRef)
	if err != nil {
		t.Errorf("App(terminating) = %v, want AppState", err)
	} else if gotTerm.Ref() != appRef {
		t.Errorf("App(terminating).Ref() = %s, want %s", gotTerm.Ref(), appRef)
	}
	release()
	if err := b.Remove(within(t, time.Minute), appRef, func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
		t.Fatalf("Remove(%s): %v", appRef, err)
	}
	if _, err := b.App(within(t, time.Minute), appRef); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("App(after remove) = %v, want ErrNoApp", err)
	}
}

func TestAnOperationThatCantReadTheAppSaysItLookedForIt(t *testing.T) {
	t.Parallel()
	name := unique("unread")
	deploy(t, deployer(t), shop(name))
	for operation, call := range map[string]func(b *k3s.Backend, ctx context.Context) error{
		"App": func(b *k3s.Backend, ctx context.Context) error {
			_, err := b.App(ctx, refOf(name))
			return err
		},
		"Remove": func(b *k3s.Backend, ctx context.Context) error {
			return b.Remove(ctx, refOf(name), func(orchestrator.Progress) {})
		},
		"Certificate": func(b *k3s.Backend, ctx context.Context) error {
			return b.Certificate(ctx, refOf(name), []string{name + ".example.test"}, func(orchestrator.Progress) {})
		},
		"Logs": func(b *k3s.Backend, ctx context.Context) error {
			return b.Logs(ctx, refOf(name), orchestrator.LogOptions{Tail: 1}, io.Discard)
		},
	} {
		b, _ := failing(t, 1)
		err := call(b, within(t, time.Minute))
		if err == nil || !strings.HasPrefix(err.Error(), "looking for "+name+": ") || !strings.HasSuffix(err.Error(), "the connection is lost") {
			t.Errorf("%s whose first request failed: %v, want it to say it looked for the app, and why", operation, err)
		}
	}
	if terminating(t, nsFor(name)) {
		t.Error("an operation that couldn't read the app removed it")
	}
}

func TestADeployOfAnAppBeingRemovedIsRefusedUntilItIsGone(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	refused := func(t *testing.T, app model.App) {
		t.Helper()
		want := "the namespace " + nsOf(app.Ref()) + " is being removed; deploy " + app.Name + " once it is gone"
		if err := b.CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
			t.Errorf("CheckOnCluster of an app being removed: %v, want %q", err, want)
		}
		var steps []orchestrator.Step
		err := b.Deploy(within(t, time.Minute), app, starts(&steps))
		if err == nil || err.Error() != want {
			t.Errorf("Deploy of an app being removed: %v, want %q", err, want)
		}
		if slices.Contains(steps, orchestrator.WaitingForReady) {
			t.Errorf("the refused deploy told the steps %v", steps)
		}
	}
	t.Run("containers", func(t *testing.T) {
		name := unique("leaving")
		deploy(t, b, shop(name))
		release := held(t, name)
		if err := b.Remove(within(t, 3*time.Second), refOf(name), func(orchestrator.Progress) {}); err == nil {
			t.Fatal("Remove succeeded with an object of the app held")
		}
		changed := shop(name)
		changed.Containers = changed.Containers[:1]
		refused(t, changed)
		release()
		if err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
			t.Fatalf("Remove again: %v", err)
		}
		deploy(t, b, changed)
		if got, want := applied(t, name), objectsOf(changed); !slices.Equal(got, want) {
			t.Errorf("the app deployed after its removal has %q, want %q", got, want)
		}
	})
}

func asking(name, domain string) model.App {
	return model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: domain,
		Containers: []model.Container{
			{Name: "api", Image: "example.test/api:1", Port: 8080, Replicas: 1},
			{Name: "cache", Image: "example.test/cache:1", Port: 6379, Replicas: 1},
			{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1},
		},
		Routes: []model.Route{
			{Name: "api", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
			{Name: "site", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
}

func hostsOf(t *testing.T, b *k3s.Backend, name string) []string {
	t.Helper()
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range apps {
		if a.Name == name {
			return a.Hosts
		}
	}
	t.Fatalf("Apps lacks %s", name)
	return nil
}

func markedForADefaultHost(t *testing.T, app string) []string {
	t.Helper()
	ctx := context.Background()
	ns := nsFor(app)
	svcs, err := admin.CoreV1().Services(ns).List(ctx, metav1.ListOptions{LabelSelector: "moostack.dev/default-host"})
	if err != nil {
		t.Fatal(err)
	}
	if len(svcs.Items) > 0 {
		t.Errorf("Services in %s unexpectedly carry moostack.dev/default-host: %v", ns, svcs.Items[0].Name)
	}
	m, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf(app), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	if m.Labels["moostack.dev/default-hosts"] != "true" {
		if m.Data["default-hosts"] != "" {
			t.Errorf("record of %s has default-hosts data without moostack.dev/default-hosts=true label", app)
		}
		return nil
	}
	var records []struct {
		Route string `json:"route"`
	}
	if err := json.Unmarshal([]byte(m.Data["default-hosts"]), &records); err != nil {
		t.Fatalf("record of %s has malformed default-hosts JSON %q: %v", app, m.Data["default-hosts"], err)
	}
	names := make([]string, len(records))
	for i, r := range records {
		names[i] = r.Route
	}
	return names
}

func TestADeployUnderADomainServesEachContainerThatAsksAtItsDefaultHostAndWithoutOneAtNone(t *testing.T) {
	t.Parallel()
	name := unique("asking")
	b := deployer(t)
	objectsOfAll := []string{"Deployment.apps/api", "Deployment.apps/cache", "Deployment.apps/web", "Ingress.networking.k8s.io/site", "NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec", "Service/api", "Service/cache", "Service/web"}
	withHosts := slices.Sorted(slices.Values(append([]string{"Ingress.networking.k8s.io/api", "Ingress.networking.k8s.io/web"}, objectsOfAll...)))
	for _, c := range []struct {
		domain string
		hosts  []string
		want   []string
	}{
		{"", []string{name + ".example.test"}, objectsOfAll},
		{"c1.example.test", []string{name + "-api.c1.example.test", name + "-web.c1.example.test", name + ".example.test"}, withHosts},
		{"c1.example.test", []string{name + "-api.c1.example.test", name + "-web.c1.example.test", name + ".example.test"}, withHosts},
		{"c2.example.test", []string{name + "-api.c2.example.test", name + "-web.c2.example.test", name + ".example.test"}, withHosts},
		{"", []string{name + ".example.test"}, objectsOfAll},
	} {
		deploy(t, b, asking(name, c.domain))
		if got := applied(t, name); !slices.Equal(got, c.want) {
			t.Errorf("with the domain %q the cluster has %q, want %q", c.domain, got, c.want)
		}
		if got := record(t, name); !slices.Equal(got, c.want) {
			t.Errorf("with the domain %q the record lists %q, want %q", c.domain, got, c.want)
		}
		if got := hostsOf(t, b, name); !slices.Equal(got, c.hosts) {
			t.Errorf("with the domain %q the app's hosts are %q, want %q", c.domain, got, c.hosts)
		}
		if got := markedForADefaultHost(t, name); !slices.Equal(got, []string{"api", "web"}) {
			t.Errorf("with the domain %q the routes marked as asking for a default host are %q, want api and web", c.domain, got)
		}
	}
	withoutDefault := asking(name, "c1.example.test")
	withoutDefault.Routes = []model.Route{{Name: "site", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
	deploy(t, b, withoutDefault)
	if got := markedForADefaultHost(t, name); len(got) != 0 {
		t.Errorf("after dropping default-host routes, marked routes = %q, want none", got)
	}
	m, err := admin.CoreV1().ConfigMaps(nsFor(name)).Get(context.Background(), k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, has := m.Labels["moostack.dev/default-hosts"]; has {
		t.Errorf("record still carries moostack.dev/default-hosts label: %v", m.Labels)
	}
	if _, has := m.Data["default-hosts"]; has {
		t.Errorf("record still carries default-hosts data: %v", m.Data)
	}
}

func TestTheIngressOfADefaultHostKeepsItsCertificateInASecretOfItsOwn(t *testing.T) {
	t.Parallel()
	name := unique("ingress")
	deploy(t, deployer(t), asking(name, "c1.example.test"))
	ingresses := admin.NetworkingV1().Ingresses(nsFor(name))
	ctx := context.Background()
	own, err := ingresses.Get(ctx, "site", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if own.Spec.Rules[0].Host != name+".example.test" || own.Spec.TLS[0].SecretName != k3s.TLSSecret("site", name+".example.test") || len(own.Spec.Rules) != 1 || len(own.Spec.TLS) != 1 {
		t.Errorf("the Ingress of site's own host: %+v", own.Spec)
	}
	if own.Labels["moostack.dev/route"] != "site" || own.Labels["moostack.dev/container"] != "" {
		t.Errorf("the Ingress of site's labels = %v, want moostack.dev/route=site and no moostack.dev/container", own.Labels)
	}
	i, err := ingresses.Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	host := name + "-web.c1.example.test"
	backend := i.Spec.Rules[0].HTTP.Paths[0].Backend.Service
	if i.Annotations["cert-manager.io/cluster-issuer"] != "default" || *i.Spec.IngressClassName != "traefik" ||
		len(i.Spec.Rules) != 1 || i.Spec.Rules[0].Host != host || backend.Name != "web" || backend.Port.Number != 8080 ||
		len(i.Spec.TLS) != 1 || !slices.Equal(i.Spec.TLS[0].Hosts, []string{host}) || i.Spec.TLS[0].SecretName != "tls-web-default" ||
		i.Labels["moostack.dev/route"] != "web" || i.Labels["moostack.dev/default-host"] != "true" || i.Labels["moostack.dev/container"] != "" {
		t.Errorf("the Ingress of web's default host: %+v, %+v, %+v", i.Labels, i.Annotations, i.Spec)
	}
}

func TestCertificateWaitsForTheCertificateOfTheHostAskedForAmongAContainersTwo(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("twocerts")
	b := deployer(t)
	deploy(t, b, asking(name, "c1.example.test"))
	own, byDefault := name+".example.test", name+"-web.c1.example.test"
	issued := certificate(name, "True", "issued for another name")
	issued.SetName("tls-web-default")
	certs := objects.Resource(certificates).Namespace(nsFor(name))
	created, err := certs.Create(ctx, issued, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	err = b.Certificate(within(t, 3*time.Second), refOf(name), []string{byDefault}, func(orchestrator.Progress) {})
	if want := "it isn't asked for yet"; !uncertified(err, byDefault, want) {
		t.Errorf("Certificate of the default host, whose Certificate is issued for the names %q: %v, want %q", name+".example.test", err, want)
	}
	created.Object["spec"] = map[string]any{"dnsNames": []any{byDefault}}
	if _, err := certs.Update(ctx, created, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.Certificate(within(t, time.Minute), refOf(name), []string{byDefault}, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Certificate of the default host, whose certificate is issued: %v", err)
	}
	for _, host := range []string{own, name + "-cache.c1.example.test"} {
		err := b.Certificate(within(t, 3*time.Second), refOf(name), []string{host}, func(orchestrator.Progress) {})
		if want := "it isn't asked for yet"; !uncertified(err, host, want) {
			t.Errorf("Certificate of %q, which has none: %v, want %q", host, err, want)
		}
	}
}

func TestADefaultHostThatIsAnotherAppsIsRefusedWithNothingApplied(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	id := unique("taken")
	one := func(app, route string, hosts []string, asks bool) model.App {
		var routes []model.Route
		for i, h := range hosts {
			rName := route
			if i > 0 {
				rName = fmt.Sprintf("%s-%d", route, i)
			}
			routes = append(routes, model.Route{Name: rName, Host: h, Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
		}
		if asks {
			routes = append(routes, model.Route{Name: route, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
		}
		return model.App{
			Project: projectOf(app), Environment: environmentOf(app), Name: app, Domain: "c1.example.test",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
			Routes:     routes,
		}
	}
	ingress := "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: front}\nspec:\n  rules:\n    - host: " + id + "-own-web.c1.example.test\n      http: {paths: [{path: /, pathType: Prefix, backend: {service: {name: web, port: {number: 80}}}}]}"
	for why, c := range map[string]struct {
		there, refused  model.App
		want            string
		beside          string
		refusedNoDomain bool
	}{
		"the label of another app's route": {
			one(id+"-a", "b", nil, true), one(id, "a-b", nil, true),
			"route a-b: default host: " + id + "-a-b is the default host of " + refOf(id+"-a").String() + "'s b already; rename the app or the route", "", true,
		},
		"the host of another app's route": {
			one(id+"-holder", "web", []string{"other." + id + ".example.test", id + "-asker-web.c1.example.test"}, false), one(id+"-asker", "web", nil, true),
			"route web: default host: " + id + "-asker-web.c1.example.test is a host of " + refOf(id+"-holder").String() + " already; rename the app or the route", "", false,
		},
		"a host that is the default host of another app's route": {
			one(id+"-owner", "web", nil, true), one(id+"-squat", "web", []string{id + "-owner-web.c1.example.test"}, false),
			"route web: host: " + id + "-owner-web.c1.example.test is the default host of " + refOf(id+"-owner").String() + "'s web already; give another host", "", true,
		},
		"a custom host already served by another app": {
			one(id+"-first", "web", []string{"a." + id + ".example.test", "b." + id + ".example.test"}, false), one(id+"-second", "web", []string{"b." + id + ".example.test"}, false),
			"route web: host: b." + id + ".example.test is a host of " + refOf(id+"-first").String() + " already; give another host", "", true,
		},
		"a host of an Ingress that carries another app's label": {
			web(id+"-labelled", 1), one(id+"-own", "web", nil, true),
			"route web: default host: " + id + "-own-web.c1.example.test is a host of " + refOf(id+"-labelled").String() + " already; rename the app or the route", ingress, false,
		},
	} {
		deploy(t, b, c.there)
		if c.beside != "" {
			own(t, c.there.Name, c.beside)
		}
		cleared(t, nsOf(c.refused.Ref()))
		if err := b.CheckOnCluster(within(t, time.Minute), c.refused); err == nil || err.Error() != c.want {
			t.Errorf("CheckOnCluster of %s: %v, want %q", why, err, c.want)
		}
		var steps []orchestrator.Step
		if err := b.Deploy(within(t, time.Minute), c.refused, starts(&steps)); err == nil || err.Error() != c.want {
			t.Errorf("Deploy of %s: %v, want %q", why, err, c.want)
		}
		if len(steps) != 0 {
			t.Errorf("the refused deploy of %s told the steps %v", why, steps)
		}
		absent(t, c.refused.Name)
		if err := b.CheckOnCluster(within(t, time.Minute), c.there); err != nil {
			t.Errorf("CheckOnCluster of the app that has %s: %v", why, err)
		}
		withoutDomain := c.refused
		withoutDomain.Domain = ""
		err := b.CheckOnCluster(within(t, time.Minute), withoutDomain)
		if c.refusedNoDomain != (err != nil) {
			t.Errorf("CheckOnCluster of %s on a cluster without a domain: %v, want refused=%t", why, err, c.refusedNoDomain)
		}
	}
}

func TestOnlyARecordOfAnAppsOwnNamespaceMarkedTrueAsksForADefaultHost(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := deployer(t)
	id := unique("marks")
	app := model.App{
		Project: projectOf(id + "-shop"), Environment: environmentOf(id + "-shop"), Name: id + "-shop",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
		Routes:     []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	elsewhere := id + "-elsewhere"
	elseNS := nsFor(elsewhere)
	elsewhere2 := id + "-elsewhere2"
	elseNS2 := nsFor(elsewhere2)
	elsewhere3 := id + "-elsewhere3"
	elseNS3 := nsFor(elsewhere3)
	for _, ref := range []model.AppRef{refOf(elsewhere), refOf(elsewhere2), refOf(elsewhere3)} {
		createAppNamespace(t, ref)
		ns := nsOf(ref)
		t.Cleanup(func() { admin.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{}) })
	}
	defaultHostsVal := `[{"route":"web","paths":[{"path":"/","container":"web","port":8080}]}]`
	shopWebVal := `[{"route":"shop-web","paths":[{"path":"/","container":"web","port":8080}]}]`
	for name, entry := range map[string]struct {
		ns string
		cm *corev1.ConfigMap
	}{
		"as-the-app-itself": {elseNS, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf(app.Name), Labels: map[string]string{"moostack.dev/app": app.Name, "moostack.dev/default-hosts": "true"}}, Data: map[string]string{"default-hosts": defaultHostsVal}}},
		"as-another-app":    {elseNS2, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf(id), Labels: map[string]string{"moostack.dev/app": id, "moostack.dev/default-hosts": "true"}}, Data: map[string]string{"default-hosts": shopWebVal}}},
		"without-labels":    {elseNS, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "without-labels", Labels: map[string]string{"moostack.dev/default-hosts": "true"}}, Data: map[string]string{"default-hosts": defaultHostsVal}}},
		"marked-false":      {elseNS3, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf(elsewhere3), Labels: map[string]string{"moostack.dev/app": elsewhere3, "moostack.dev/default-hosts": "false"}}, Data: map[string]string{"default-hosts": defaultHostsVal}}},
	} {
		if _, err := admin.CoreV1().ConfigMaps(entry.ns).Create(ctx, entry.cm, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster beside ConfigMaps of another namespace marked for the app's label: %v", err)
	}
	labelled := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "front", Labels: map[string]string{"moostack.dev/app": elsewhere}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: app.Name + "-web.c1.example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(elseNS).Create(ctx, labelled, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	under := app
	under.Domain = "c1.example.test"
	err := b.CheckOnCluster(within(t, time.Minute), under)
	if want := "route web: default host: " + app.Name + "-web.c1.example.test is a host of " + refOf(elsewhere).String() + " already; rename the app or the route"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of a default host that an Ingress of another namespace, labelled as that app's, has a rule for: %v, want %q", err, want)
	}
	taker := model.App{
		Project: projectOf(id), Environment: environmentOf(id), Name: id,
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
		Routes:     []model.Route{{Name: "shop-web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	deploy(t, b, taker)
	err = b.CheckOnCluster(within(t, time.Minute), app)
	if want := "route web: default host: " + id + "-shop-web is the default host of " + refOf(id).String() + "'s shop-web already; rename the app or the route"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster beside an app whose route has the label: %v, want %q", err, want)
	}
	if _, err := admin.CoreV1().ConfigMaps(nsFor(id)).Patch(ctx, k3s.RecordOf(id), types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/default-hosts":"false"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster beside that app's record marked false: %v", err)
	}
}

func TestCheckOnClusterWhoseContextEndsAsItListsFailsWithTheCause(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			cancel(cause)
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.CheckOnCluster(ctx, asking(unique("cutcheck"), "c1.example.test")); err == nil || err.Error() != cause.Error() {
		t.Errorf("CheckOnCluster: %v, want the context's cause alone", err)
	}
}

func TestCheckOnClusterFailsWhenTheClusterCantBeRead(t *testing.T) {
	t.Parallel()
	for n, read := range []string{"listing the app namespaces: ", "listing the routes that ask for a default host: ", "listing the hosts that are served: "} {
		b, requests := failing(t, n+1)
		err := b.CheckOnCluster(within(t, time.Minute), asking(unique("unread"), "c1.example.test"))
		if err == nil || !strings.HasPrefix(err.Error(), read) {
			t.Errorf("CheckOnCluster whose request %d fails: %v after %d requests, want the failure of %q", n+1, err, *requests, read)
		}
	}
}

func TestCheckOnClusterFailsWhenTheNamespaceOrAnObjectOfTheAppsNameCantBeRead(t *testing.T) {
	t.Parallel()
	app := asking(unique("unread"), "")
	ns := nsOf(app.Ref())
	createAppNamespace(t, app.Ref())
	cleared(t, ns)
	for suffix, read := range map[string]string{
		"/namespaces/" + ns:               "reading namespace/" + ns + ": ",
		"/namespaces/" + ns + "/configmaps": "reading ConfigMap/" + k3s.RecordOf(app.Name) + ": ",
		"/deployments":                     "reading Deployment.apps/api: ",
	} {
		err := failingAt(t, http.MethodGet, suffix).CheckOnCluster(within(t, time.Minute), app)
		if err == nil || !strings.HasPrefix(err.Error(), read) {
			t.Errorf("CheckOnCluster whose read of %s fails: %v, want the failure of %q", suffix, err, read)
		}
	}
	if left := versions(t, ns, app.Name); len(left) != 0 {
		t.Errorf("the checks applied %v", left)
	}
}

func TestAnAppsHostIsListedOnceWhateverIngressesHaveARuleForIt(t *testing.T) {
	t.Parallel()
	name := unique("twice")
	b := deployer(t)
	deploy(t, b, shop(name))
	solver := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-x"},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: name + ".example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(nsFor(name)).Create(context.Background(), solver, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := hostsOf(t, b, name); !slices.Equal(got, []string{name + ".example.test"}) {
		t.Errorf("the app's hosts are %q, want its one host once", got)
	}
}

func TestTheCheckOnTheClusterTakesUnderASecondBeside500DefaultHosts(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	id := unique("many")
	ns := nsFor(id)
	createAppNamespace(t, refOf(id))
	t.Cleanup(func() {
		admin.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{})
		untilGone(t, ns)
	})
	app := asking(id+"-asker", "c1.example.test")
	path := networkingv1.PathTypePrefix
	made := 0
	var records []map[string]any
	for _, others := range []int{50, 500} {
		var wg sync.WaitGroup
		slots := make(chan struct{}, 16)
		for ; made < others; made++ {
			n := made
			route := fmt.Sprintf("c%d", n)
			records = append(records, map[string]any{
				"route": route,
				"paths": []map[string]any{{"path": "/", "container": route, "port": 80}},
			})
			wg.Go(func() {
				slots <- struct{}{}
				defer func() { <-slots }()
				labels := map[string]string{"moostack.dev/app": id, "moostack.dev/route": route, "moostack.dev/default-host": "true"}
				backend := networkingv1.IngressBackend{Service: &networkingv1.IngressServiceBackend{Name: route, Port: networkingv1.ServiceBackendPort{Number: 80}}}
				ingress := &networkingv1.Ingress{
					ObjectMeta: metav1.ObjectMeta{Name: route, Labels: labels},
					Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{
						Host:             id + "-" + route + ".c1.example.test",
						IngressRuleValue: networkingv1.IngressRuleValue{HTTP: &networkingv1.HTTPIngressRuleValue{Paths: []networkingv1.HTTPIngressPath{{Path: "/", PathType: &path, Backend: backend}}}},
					}}},
				}
				if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, ingress, metav1.CreateOptions{}); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if t.Failed() {
			return
		}
		raw, err := json.Marshal(records)
		if err != nil {
			t.Fatal(err)
		}
		recCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:   k3s.RecordOf(id),
				Labels: map[string]string{"moostack.dev/app": id, "moostack.dev/default-hosts": "true"},
			},
			Data: map[string]string{"objects": "", "default-hosts": string(raw)},
		}
		if others == 50 {
			if _, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, recCM, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		} else {
			if _, err := admin.CoreV1().ConfigMaps(ns).Update(ctx, recCM, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		var took []time.Duration
		for range 5 {
			start := time.Now()
			if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
				t.Fatalf("CheckOnCluster beside %d default hosts: %v", others, err)
			}
			took = append(took, time.Since(start))
		}
		slices.Sort(took)
		t.Logf("CheckOnCluster beside %d default hosts takes %s (%v)", others, took[2].Round(time.Millisecond), took)
		if took[2] > time.Second {
			t.Errorf("CheckOnCluster beside %d default hosts takes %s, want a second at most", others, took[2].Round(time.Millisecond))
		}
	}
}

func TestCheckOnClusterRefusesWhatCheckDoesAndFailsOnAnEndedContextAndWithoutAControlPlane(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	portless := model.App{
		Project: "acme", Environment: "main", Name: unique("portless"),
		Containers: []model.Container{{Name: "web", Image: "i", Replicas: 1}},
		Routes:     []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	err := b.CheckOnCluster(within(t, time.Minute), portless)
	var ve *model.ValidationError
	if err == nil || !errors.As(err, &ve) || ve.Field != model.FieldRoutePaths || ve.Target != "web" || ve.Item != "/" || err.Error() != "route web: paths: /: container web has no port" {
		t.Errorf("CheckOnCluster of a default host without a port: %v", err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	cancel(cause)
	if err := b.CheckOnCluster(ctx, asking(unique("ended"), "")); !errors.Is(err, cause) {
		t.Errorf("CheckOnCluster on an ended context: %v, want its cause", err)
	}
	err = k3s.Through(nil, k3s.Cluster{}).CheckOnCluster(within(t, time.Minute), asking("shop", ""))
	if want := "the cluster has no control plane to reach it through"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster without a control plane: %v, want %q", err, want)
	}
}

func TestNoTwoContainersOfAClusterShareADefaultHostsLabel(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	id := unique("p")
	const domain = "c1.example.test"
	apps := []string{id, id + "-a", id + "-a-b"}
	containers := []string{"b", "c", "a-b", "b-c", "a-b-c"}
	for _, app := range apps {
		cleared(t, nsFor(app))
		kubelet(t, nsFor(app))
	}
	defer func() {
		for _, app := range apps {
			if err := b.Remove(within(t, time.Minute), refOf(app), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("Remove of %s: %v", app, err)
			}
		}
	}()
	asked, own, served := map[string][]string{}, map[string][]string{}, map[string][]string{}
	rng := rand.New(rand.NewPCG(7, 15))
	t.Logf("the generator's seed is 7, 15")
	refusals := map[bool]int{}
	for range 60 {
		name := apps[rng.IntN(len(apps))]
		app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name}
		if rng.IntN(6) == 0 {
			if err := b.Remove(within(t, time.Minute), refOf(app.Name), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
				t.Fatalf("Remove: %v", err)
			}
			delete(asked, app.Name)
			delete(own, app.Name)
			delete(served, app.Name)
			continue
		}
		if rng.IntN(3) > 0 {
			app.Domain = domain
		}
		var labels, hosts, at []string
		for _, name := range containers {
			if rng.IntN(2) == 0 {
				continue
			}
			c := model.Container{Name: name, Image: "example.test/web:1", Port: 8080, Replicas: 1}
			switch rng.IntN(4) {
			case 0:
			case 1:
				other := apps[rng.IntN(len(apps))]
				if other == app.Name {
					break
				}
				h := other + "-" + containers[rng.IntN(len(containers))] + "." + domain
				if slices.Contains(hosts, h) {
					break
				}
				app.Routes = append(app.Routes, model.Route{Name: name, Host: h, Paths: []model.RoutePath{{Path: "/", Container: name}}})
				hosts = append(hosts, h)
				at = append(at, h)
			default:
				app.Routes = append(app.Routes, model.Route{Name: name, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: name}}})
				labels = append(labels, app.Name+"-"+name)
				if app.Domain != "" {
					at = append(at, app.Name+"-"+name+"."+domain)
				}
			}
			app.Containers = append(app.Containers, c)
		}
		if len(app.Containers) == 0 {
			continue
		}
		taken := false
		for _, label := range labels {
			taken = taken || app.Domain != "" && slices.Contains(hosts, label+"."+domain)
		}
		for other := range asked {
			if other == app.Name {
				continue
			}
			for _, label := range labels {
				taken = taken || slices.Contains(asked[other], label) || app.Domain != "" && slices.Contains(own[other], label+"."+domain)
			}
			for _, host := range hosts {
				taken = taken || slices.Contains(served[other], host) || app.Domain != "" && slices.Contains(asked[other], strings.TrimSuffix(host, "."+domain))
			}
		}
		checked := b.CheckOnCluster(within(t, time.Minute), app)
		err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
		if (err != nil) != taken || (checked != nil) != taken {
			t.Fatalf("with %v asked for and the hosts %v, %s under the domain %q asking for %q with the hosts %q: CheckOnCluster %v, Deploy %v, want a refusal: %t", asked, own, app.Name, app.Domain, labels, hosts, checked, err, taken)
		}
		refusals[taken]++
		if !taken {
			asked[app.Name], own[app.Name], served[app.Name] = labels, hosts, at
		}
		seen := map[string]string{}
		for _, name := range apps {
			for _, container := range markedForADefaultHost(t, name) {
				label := name + "-" + container
				if other, ok := seen[label]; ok {
					t.Fatalf("%s is the label of %s's %s and of a container of %s", label, name, container, other)
				}
				seen[label] = name
			}
		}
		if len(seen) != len(slices.Concat(slices.Collect(maps.Values(asked))...)) {
			t.Fatalf("the Services marked are for %v, want those of %v", seen, asked)
		}
	}
	if refusals[true] < 8 || refusals[false] < 8 {
		t.Errorf("%d of the deploys were refused and %d taken, too few of one to say anything", refusals[true], refusals[false])
	}
}

func ingressOf(t *testing.T, app, name string) (*networkingv1.Ingress, bool) {
	t.Helper()
	i, err := admin.NetworkingV1().Ingresses(nsFor(app)).Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return i, true
}

func underNoDomain(t *testing.T, b *k3s.Backend) {
	t.Cleanup(func() {
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
			t.Errorf("ServeDefaultHostsUnder without a domain: %v", err)
		}
	})
}

func TestADomainGivesMovesAndTakesTheDefaultHostsOfEveryAppWithoutADeploy(t *testing.T) {
	b := deployer(t)
	first, second, plain := unique("given"), unique("given"), unique("plain")
	deploy(t, b, asking(first, ""))
	deploy(t, b, asking(second, ""))
	deploy(t, b, shop(plain))
	underNoDomain(t, b)
	objectsOfAll := func(name string) []string {
		return []string{"Deployment.apps/api", "Deployment.apps/cache", "Deployment.apps/web", "Ingress.networking.k8s.io/site", "NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec", "Service/api", "Service/cache", "Service/web"}
	}
	withHosts := func(name string) []string {
		return slices.Sorted(slices.Values(append([]string{"Ingress.networking.k8s.io/api", "Ingress.networking.k8s.io/web"}, objectsOfAll(name)...)))
	}
	ofPlain := applied(t, plain)
	for _, domain := range []string{"c1.example.test", "c1.example.test", "c2.example.test", "", "c1.example.test", ""} {
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err != nil {
			t.Fatalf("ServeDefaultHostsUnder(%q): %v", domain, err)
		}
		for _, name := range []string{first, second} {
			want, hosts := objectsOfAll(name), []string{name + ".example.test"}
			if domain != "" {
				want, hosts = withHosts(name), []string{name + "-api." + domain, name + "-web." + domain, name + ".example.test"}
			}
			if got := applied(t, name); !slices.Equal(got, want) {
				t.Errorf("under the domain %q %s has %q, want %q", domain, name, got, want)
			}
			if got := record(t, name); !slices.Equal(got, want) {
				t.Errorf("under the domain %q the record of %s lists %q, want %q", domain, name, got, want)
			}
			if got := hostsOf(t, b, name); !slices.Equal(got, hosts) {
				t.Errorf("under the domain %q the hosts of %s are %q, want %q", domain, name, got, hosts)
			}
			if got := markedForADefaultHost(t, name); !slices.Equal(got, []string{"api", "web"}) {
				t.Errorf("under the domain %q the marked default-host routes of %s are %q, want api and web", domain, name, got)
			}
		}
		if got := applied(t, plain); !slices.Equal(got, ofPlain) {
			t.Errorf("under the domain %q the app that asks for no default host has %q, want %q", domain, got, ofPlain)
		}
		if got, want := hostsOf(t, b, plain), []string{plain + ".example.test"}; !slices.Equal(got, want) {
			t.Errorf("under the domain %q the hosts of the app that asks for none are %q, want %q", domain, got, want)
		}
	}
}

func TestTheIngressADomainGivesIsTheOneADeployUnderTheDomainApplies(t *testing.T) {
	b := deployer(t)
	name := unique("same")
	deploy(t, b, asking(name, ""))
	underNoDomain(t, b)
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Fatal(err)
	}
	given, ok := ingressOf(t, name, "web")
	if !ok {
		t.Fatal("the domain gave web no Ingress")
	}
	host := name + "-web.c1.example.test"
	backend := given.Spec.Rules[0].HTTP.Paths[0].Backend.Service
	if given.Annotations["cert-manager.io/cluster-issuer"] != "default" || *given.Spec.IngressClassName != "traefik" ||
		len(given.Spec.Rules) != 1 || given.Spec.Rules[0].Host != host || backend.Name != "web" || backend.Port.Number != 8080 ||
		len(given.Spec.TLS) != 1 || !slices.Equal(given.Spec.TLS[0].Hosts, []string{host}) || given.Spec.TLS[0].SecretName != "tls-web-default" ||
		given.Labels[appLabel] != name || given.Labels["moostack.dev/route"] != "web" || given.Labels["moostack.dev/default-host"] != "true" || given.Labels["moostack.dev/container"] != "" {
		t.Errorf("the Ingress of web's default host: %+v, %+v, %+v", given.Labels, given.Annotations, given.Spec)
	}
	deploy(t, b, asking(name, "c1.example.test"))
	deployed, _ := ingressOf(t, name, "web")
	if deployed == nil || deployed.ResourceVersion != given.ResourceVersion {
		t.Errorf("a deploy under the domain changed the Ingress the domain gave, from\n%+v\nto\n%+v", given, deployed)
	}
	other := unique("same")
	deploy(t, b, asking(other, "c1.example.test"))
	deployed, _ = ingressOf(t, other, "api")
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Fatal(err)
	}
	if given, _ := ingressOf(t, other, "api"); given == nil || deployed == nil || given.ResourceVersion != deployed.ResourceVersion {
		t.Errorf("the domain changed the Ingress a deploy under it applied, from\n%+v\nto\n%+v", deployed, given)
	}
}

func TestADomainUnderWhichADefaultHostIsServedAlreadyIsRefusedWithNothingChanged(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	id := unique("served")
	one := func(app, route, host string, asks bool) model.App {
		var routes []model.Route
		if host != "" {
			routes = append(routes, model.Route{Name: route, Host: host, Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
		}
		if asks {
			routes = append(routes, model.Route{Name: route, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
		}
		return model.App{
			Project: projectOf(app), Environment: environmentOf(app), Name: app,
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
			Routes:     routes,
		}
	}
	bystander, asker := one(id+"-a", "web", "", true), one(id+"-asker", "web", "", true)
	deploy(t, b, bystander)
	deploy(t, b, asker)
	underNoDomain(t, b)
	domain := id + ".example.test"
	taken := id + "-asker-web." + domain
	nothingGiven := func(why string) {
		t.Helper()
		for _, app := range []string{bystander.Name, asker.Name} {
			if _, ok := ingressOf(t, app, "web"); ok {
				t.Errorf("after the refusal of %s, %s has the Ingress of a default host", why, app)
			}
			if got := record(t, app); slices.Contains(got, "Ingress.networking.k8s.io/web") {
				t.Errorf("after the refusal of %s, the record of %s lists %q", why, app, got)
			}
		}
	}

	holder := one(id+"-holder", "web", taken, false)
	deploy(t, b, holder)
	err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain)
	if want := taken + ", the default host of " + asker.Name + "'s web, is a host of " + refOf(holder.Name).String() + " already; give that host up or rename the route"; err == nil || err.Error() != want {
		t.Errorf("ServeDefaultHostsUnder with the host another app has: %v, want %q", err, want)
	}
	nothingGiven("a host of another app")
	if err := <-remove(t, b, holder.Name); err != nil {
		t.Fatal(err)
	}

	own := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "front"},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: taken}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(nsFor(asker.Name)).Create(ctx, own, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	err = b.ServeDefaultHostsUnder(within(t, time.Minute), domain)
	if err == nil || !strings.Contains(err.Error(), taken+", the default host of "+asker.Name+"'s web, is a host of "+nsFor(asker.Name)+" already") {
		t.Errorf("ServeDefaultHostsUnder with the host an Ingress of the app itself has: %v", err)
	}
	nothingGiven("a host of the app's own")
	if err := admin.NetworkingV1().Ingresses(nsFor(asker.Name)).Delete(ctx, "front", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	long := strings.Repeat("a.", 126) + "a"
	err = b.ServeDefaultHostsUnder(within(t, time.Minute), long)
	if err == nil || !regexp.MustCompile(`^the default host of (\S+)'s (\S+): (\S+) under `+regexp.QuoteMeta(long)+` is longer than 253 characters`).MatchString(err.Error()) {
		t.Errorf("ServeDefaultHostsUnder with a domain that leaves no room for the label: %v", err)
	}
	nothingGiven("a host that is too long")
	for _, no := range []string{"C1.example.test", "c1.example.test\n---", "c1..example.test", "https://c1.example.test", strings.Repeat("a", 64) + ".example.test"} {
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), no); err == nil {
			t.Errorf("ServeDefaultHostsUnder(%q): no error", no)
		}
	}
	nothingGiven("what is no host name")

	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err != nil {
		t.Fatalf("ServeDefaultHostsUnder once nothing has the host: %v", err)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err != nil {
		t.Errorf("ServeDefaultHostsUnder of the domain that is given: %v", err)
	}
	if i, ok := ingressOf(t, asker.Name, "web"); !ok || i.Spec.Rules[0].Host != taken {
		t.Errorf("the Ingress of the default host is %+v, want one at %s", i, taken)
	}
	solver := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-x", Labels: map[string]string{"acme.cert-manager.io/http01-solver": "true"}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: taken}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(nsFor(asker.Name)).Create(ctx, solver, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err != nil {
		t.Errorf("ServeDefaultHostsUnder of the domain that is given, while a challenge for a default host is answered: %v", err)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
		t.Fatal(err)
	}
	if err := admin.NetworkingV1().Ingresses(nsFor(asker.Name)).Delete(ctx, solver.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	solver.ResourceVersion = ""
	if _, err := admin.NetworkingV1().Ingresses(nsFor(bystander.Name)).Create(ctx, solver, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	refusal := taken + ", the default host of " + asker.Name + "'s web, is a host of " + nsFor(bystander.Name) + " already; give that host up or rename the route"
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err == nil || err.Error() != refusal {
		t.Errorf("ServeDefaultHostsUnder with the host an Ingress of another app has, which carries the label of a challenge's: %v, want %q", err, refusal)
	}
	nothingGiven("a host of another app's Ingress with the label of a challenge's")
	under := asker
	under.Domain = domain
	if err := b.CheckOnCluster(within(t, time.Minute), under); err == nil || !strings.Contains(err.Error(), taken+" is a host of "+nsFor(bystander.Name)+" already") {
		t.Errorf("CheckOnCluster of the asking app under the domain: %v, want the refusal a domain gets", err)
	}
}

func TestADomainFailsWhenARequestForAnAppWhoseNamespaceIsThereAnswersNotFound(t *testing.T) {
	b := deployer(t)
	name := unique("status")
	ns := nsFor(name)
	deploy(t, b, asking(name, ""))
	underNoDomain(t, b)
	for _, part := range []string{"/ingresses/", "/configmaps/"} {
		config := rest.CopyConfig(adminConfig)
		var answered atomic.Int32
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodPatch && r.Method != http.MethodPut || !strings.Contains(r.URL.Path, "/namespaces/"+ns+part) {
					return rt.RoundTrip(r)
				}
				answered.Add(1)
				body := `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the server could not find the requested resource","reason":"NotFound","code":404}`
				return &http.Response{StatusCode: http.StatusNotFound, Status: "404 Not Found", Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})
		})
		faulty, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := faulty.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err == nil || answered.Load() == 0 {
			t.Errorf("ServeDefaultHostsUnder with %d requests under %s of the app's namespace answered 404: %v, want one answered so and an error", answered.Load(), part, err)
		}
		recordHasWhatIsApplied(t, name, "a request under "+part+" answered 404")
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
			t.Fatal(err)
		}
	}
}

func TestADomainThatIsRefusedOrFailsLeavesEveryDefaultHostUnderTheDomainBefore(t *testing.T) {
	b := deployer(t)
	name := unique("kept")
	deploy(t, b, asking(name, ""))
	underNoDomain(t, b)
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Fatal(err)
	}
	holder := model.App{
		Project: projectOf(name + "-holder"), Environment: environmentOf(name + "-holder"), Name: name + "-holder",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
		Routes:     []model.Route{{Name: "web", Host: name + "-web.c2.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	deploy(t, b, holder)
	hosts, listed := hostsOf(t, b, name), record(t, name)
	given, _ := ingressOf(t, name, "api")
	if given == nil || !slices.Contains(hosts, name+"-api.c1.example.test") {
		t.Fatalf("under the first domain the app's hosts are %q", hosts)
	}
	ended, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operator interrupted")
	cancel(cause)
	for why, err := range map[string]error{
		"a domain under which a default host is served": b.ServeDefaultHostsUnder(within(t, time.Minute), "c2.example.test"),
		"a domain that leaves no room for a label":      b.ServeDefaultHostsUnder(within(t, time.Minute), strings.Repeat("a.", 126)+"a"),
		"what is no host name":                          b.ServeDefaultHostsUnder(within(t, time.Minute), "C3.example.test"),
		"an ended context, with a domain":               b.ServeDefaultHostsUnder(ended, "c3.example.test"),
		"an ended context, without a domain":            b.ServeDefaultHostsUnder(ended, ""),
	} {
		if err == nil {
			t.Errorf("ServeDefaultHostsUnder with %s: no error", why)
		}
	}
	if got := hostsOf(t, b, name); !slices.Equal(got, hosts) {
		t.Errorf("after the refused calls the app's hosts are %q, want them as before, %q", got, hosts)
	}
	if got := record(t, name); !slices.Equal(got, listed) {
		t.Errorf("after the refused calls the record lists %q, want %q", got, listed)
	}
	if now, _ := ingressOf(t, name, "api"); now == nil || now.ResourceVersion != given.ResourceVersion {
		t.Errorf("the refused calls changed the Ingress of a default host from\n%+v\nto\n%+v", given, now)
	}
}

func TestOnlyARecordOfAnAppsOwnNamespaceMarkedTrueIsGivenADefaultHost(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	id := unique("gives")
	ns := nsFor(id)
	app := model.App{
		Project: projectOf(id), Environment: environmentOf(id), Name: id,
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
		Routes:     []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	deploy(t, b, app)
	offID := id + "-off"
	offApp := model.App{
		Project: projectOf(offID), Environment: environmentOf(offID), Name: offID,
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
		Routes:     []model.Route{{Name: "off", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	deploy(t, b, offApp)
	underNoDomain(t, b)
	if _, err := admin.CoreV1().ConfigMaps(nsFor(offID)).Patch(ctx, k3s.RecordOf(offID), types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/default-hosts":"false"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	elsewhere := id + "-elsewhere"
	elseNS := nsFor(elsewhere)
	createAppNamespace(t, refOf(elsewhere))
	t.Cleanup(func() { admin.CoreV1().Namespaces().Delete(ctx, elseNS, metav1.DeleteOptions{}) })
	raw := `[{"route":"off","paths":[{"path":"/","container":"web","port":8080}]}]`
	for name, cm := range map[string]*corev1.ConfigMap{
		"wrong-app":      {ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf(id), Labels: map[string]string{"moostack.dev/app": id, "moostack.dev/default-hosts": "true"}}, Data: map[string]string{"default-hosts": raw}},
		"without-labels": {ObjectMeta: metav1.ObjectMeta{Name: "without-labels", Labels: map[string]string{"moostack.dev/default-hosts": "true"}}, Data: map[string]string{"default-hosts": raw}},
		"wrong-name":     {ObjectMeta: metav1.ObjectMeta{Name: "other", Labels: map[string]string{"moostack.dev/app": elsewhere, "moostack.dev/default-hosts": "true"}}, Data: map[string]string{"default-hosts": raw}},
	} {
		if _, err := admin.CoreV1().ConfigMaps(elseNS).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	extra := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "other", Labels: map[string]string{"moostack.dev/app": id, "moostack.dev/default-hosts": "true"}},
		Data:       map[string]string{"default-hosts": `[{"route":"other","paths":[{"path":"/","container":"web","port":8080}]}]`},
	}
	if _, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, extra, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Fatal(err)
	}
	if _, ok := ingressOf(t, id, "other"); ok {
		t.Errorf("the app has the Ingress other from a non-record ConfigMap")
	}
	if list, err := admin.NetworkingV1().Ingresses(elseNS).List(ctx, metav1.ListOptions{}); err != nil || len(list.Items) != 0 {
		t.Errorf("a namespace whose ConfigMaps aren't its own record has the Ingresses %+v, %v", list.Items, err)
	}
	if _, ok := ingressOf(t, offID, "off"); ok {
		t.Error("an app whose record is marked false was given a default host")
	}
	if _, ok := ingressOf(t, id, "web"); !ok {
		t.Error("the route that asks was given no default host")
	}
}

func TestADomainPassesByAnAppThatIsBeingRemoved(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	going, staying := unique("going"), unique("staying")
	deploy(t, b, asking(going, ""))
	deploy(t, b, asking(staying, ""))
	underNoDomain(t, b)
	services := admin.CoreV1().Services(nsFor(going))
	if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(`{"metadata":{"finalizers":["example.test/held"]}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	letGo := func() {
		services.Patch(ctx, "web", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	}
	t.Cleanup(letGo)
	if err := b.Remove(within(t, 3*time.Second), refOf(going), func(orchestrator.Progress) {}); err == nil {
		t.Fatal("Remove succeeded with a Service of the app held")
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Errorf("ServeDefaultHostsUnder beside an app that is being removed: %v", err)
	}
	if _, ok := ingressOf(t, staying, "web"); !ok {
		t.Error("the app that stays was given no default host")
	}
	if _, ok := ingressOf(t, going, "web"); ok {
		t.Error("the app that is being removed was given a default host")
	}
	letGo()
	if err := b.Remove(within(t, time.Minute), refOf(going), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Remove again: %v", err)
	}
}

func TestADomainPassesByAnAppRemovedOnceTheContainersThatAskWereListed(t *testing.T) {
	b := deployer(t)
	id := unique("gap")
	going, staying := id+"-a-going", id+"-b-staying"
	deploy(t, b, asking(staying, ""))
	underNoDomain(t, b)
	for _, domain := range []string{"c1.example.test", ""} {
		deploy(t, b, asking(going, ""))
		if domain == "" {
			if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
				t.Fatal(err)
			}
		}
		var once sync.Once
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				res, err := rt.RoundTrip(r)
				if r.Method == http.MethodGet && r.URL.Path == "/api/v1/configmaps" {
					once.Do(func() {
						if err := deployer(t).Remove(within(t, 2*time.Minute), refOf(going), func(orchestrator.Progress) {}); err != nil {
							t.Errorf("Remove: %v", err)
						}
					})
				}
				return res, err
			})
		})
		racing, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := racing.ServeDefaultHostsUnder(within(t, 3*time.Minute), domain); err != nil {
			t.Errorf("ServeDefaultHostsUnder(%q) with an app removed once the containers that ask were listed: %v", domain, err)
		}
		if _, ok := ingressOf(t, staying, "web"); ok != (domain != "") {
			t.Errorf("after ServeDefaultHostsUnder(%q) the app that stays has the Ingress of a default host: %t", domain, ok)
		}
		gone(t, going)
	}
}

func TestServeDefaultHostsUnderFailsOnAnEndedContextWithoutAControlPlaneAndAtAnyRequestAndRunAgainFinishes(t *testing.T) {
	name := unique("failing")
	b := deployer(t)
	deploy(t, b, asking(name, ""))
	underNoDomain(t, b)
	ended, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operator interrupted")
	cancel(cause)
	if err := b.ServeDefaultHostsUnder(ended, "c1.example.test"); !errors.Is(err, cause) {
		t.Errorf("ServeDefaultHostsUnder on an ended context: %v, want its cause", err)
	}
	if err := k3s.Through(nil, theCluster()).ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err == nil {
		t.Error("ServeDefaultHostsUnder without a control plane: no error")
	}
	if err := k3s.Through(nil, theCluster()).ServeDefaultHostsUnder(within(t, time.Minute), "C1.example.test"); err == nil || !strings.Contains(err.Error(), "isn't a host name") {
		t.Errorf("ServeDefaultHostsUnder of what is no host name, without a control plane: %v, want the refusal of the name", err)
	}
	if _, ok := ingressOf(t, name, "web"); ok {
		t.Fatal("a call that failed gave a default host")
	}
	for _, answered := range []bool{false, true} {
		for _, domain := range []string{"c1.example.test", "c2.example.test", ""} {
			for n := 1; ; n++ {
				if n > 200 {
					t.Fatalf("ServeDefaultHostsUnder(%q) still fails with its first 200 requests answered", domain)
				}
				failingAt, requests := losing(t, n, answered)
				err := failingAt.ServeDefaultHostsUnder(within(t, time.Minute), domain)
				recordHasWhatIsApplied(t, name, fmt.Sprintf("ServeDefaultHostsUnder(%q) that failed at request %d, answered: %t", domain, n, answered))
				if *requests < n {
					if err != nil {
						t.Fatalf("ServeDefaultHostsUnder(%q) with every request answered: %v", domain, err)
					}
					break
				}
				if err == nil {
					t.Errorf("ServeDefaultHostsUnder(%q) whose request %d failed: no error", domain, n)
				}
			}
			want := []string{name + ".example.test"}
			if domain != "" {
				want = []string{name + "-api." + domain, name + "-web." + domain, name + ".example.test"}
			}
			if got := hostsOf(t, b, name); !slices.Equal(got, want) {
				t.Errorf("after ServeDefaultHostsUnder(%q) run until it succeeded the hosts are %q, want %q", domain, got, want)
			}
		}
	}
	before := []string{name + "-api.c1.example.test", name + "-web.c1.example.test", name + ".example.test"}
	for n := 1; ; n++ {
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
			t.Fatal(err)
		}
		failingAt, requests := failing(t, n)
		failingAt.ServeDefaultHostsUnder(within(t, time.Minute), "c2.example.test")
		if *requests < n {
			break
		}
		moved := hostsOf(t, b, name)
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
			t.Fatalf("ServeDefaultHostsUnder of the domain before, after a move that failed at request %d: %v", n, err)
		}
		if got := hostsOf(t, b, name); !slices.Equal(got, before) {
			t.Errorf("after a move that failed at request %d and left the hosts %q, the domain before given again leaves %q, want %q", n, moved, got, before)
		}
		recordHasWhatIsApplied(t, name, fmt.Sprintf("the domain before given again after a move that failed at request %d", n))
	}
	for n := 1; n <= 3; n++ {
		ctx, cancel := context.WithCancelCause(context.Background())
		err := cutting(t, n, cancel, cause).ServeDefaultHostsUnder(ctx, "c1.example.test")
		if err == nil || err.Error() != cause.Error() {
			t.Errorf("ServeDefaultHostsUnder whose context ends at its request %d: %v, want the context's cause alone", n, err)
		}
	}
}

func TestSequencesOfDomainsDeploysAndRemovalsMatchAModel(t *testing.T) {
	b := deployer(t)
	id := unique("m")
	domains := []string{"", "c1." + id + ".test", "c2." + id + ".test"}
	apps := []string{id, id + "-a", id + "-blog"}
	containers := []string{"b", "a-b", "web"}
	for _, app := range apps {
		cleared(t, nsFor(app))
		kubelet(t, nsFor(app))
	}
	underNoDomain(t, b)
	asked, own, under := map[string][]string{}, map[string][]string{}, map[string]string{}
	cluster := ""
	rng := rand.New(rand.NewPCG(7, 16))
	t.Logf("the generator's seed is 7, 16")
	refusals := map[bool]int{}
	for step := range 60 {
		switch name := apps[rng.IntN(len(apps))]; rng.IntN(5) {
		case 0:
			err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {})
			if err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
				t.Fatalf("step %d: Remove: %v", step, err)
			}
			delete(asked, name)
			delete(own, name)
			delete(under, name)
		case 1, 2:
			app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: cluster}
			var labels, hosts []string
			for _, container := range containers {
				c := model.Container{Name: container, Image: "example.test/web:1", Port: 8080, Replicas: 1}
				switch rng.IntN(3) {
				case 0:
					h := apps[rng.IntN(len(apps))] + "-" + containers[rng.IntN(len(containers))] + "." + domains[1+rng.IntN(2)]
					if slices.Contains(hosts, h) {
						break
					}
					app.Routes = append(app.Routes, model.Route{Name: container, Host: h, Paths: []model.RoutePath{{Path: "/", Container: container}}})
					hosts = append(hosts, h)
				case 1:
					app.Routes = append(app.Routes, model.Route{Name: container, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: container}}})
					labels = append(labels, name+"-"+container)
				}
				app.Containers = append(app.Containers, c)
			}
			if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err == nil {
				asked[name], own[name], under[name] = labels, hosts, cluster
			}
		default:
			domain := domains[rng.IntN(len(domains))]
			refused := false
			for _, labels := range asked {
				for _, label := range labels {
					for _, hosts := range own {
						refused = refused || domain != "" && slices.Contains(hosts, label+"."+domain)
					}
				}
			}
			err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain)
			if (err != nil) != refused {
				t.Fatalf("step %d: with %v asked for and the hosts %v, ServeDefaultHostsUnder(%q): %v, want a refusal: %t", step, asked, own, domain, err, refused)
			}
			refusals[refused]++
			if !refused {
				cluster = domain
				for name := range under {
					under[name] = domain
				}
			}
		}
		for name := range under {
			want := slices.Clone(own[name])
			for _, label := range asked[name] {
				if under[name] != "" {
					want = append(want, label+"."+under[name])
				}
			}
			slices.Sort(want)
			got := slices.Sorted(slices.Values(hostsOf(t, b, name)))
			if !slices.Equal(got, want) {
				t.Fatalf("step %d: under the domain %q %s is served at %q, the model has %q", step, cluster, name, got, want)
			}
			recordHasWhatIsApplied(t, name, fmt.Sprintf("step %d", step))
		}
	}
	if refusals[true] < 2 || refusals[false] < 10 {
		t.Errorf("%d domains were refused and %d taken, too few of one to say anything", refusals[true], refusals[false])
	}
}

func TestADomainIsGivenTo500DefaultHostsMovedAndTakenInFiveSecondsEach(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	id := unique("hosts")
	ns := nsFor(id)
	createApp(t, refOf(id))
	t.Cleanup(func() {
		admin.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{})
		untilGone(t, ns)
	})
	underNoDomain(t, b)
	made := 0
	var records []map[string]any
	for _, hosts := range []int{50, 500} {
		for ; made < hosts; made++ {
			route := fmt.Sprintf("c%d", made)
			records = append(records, map[string]any{
				"route": route,
				"paths": []map[string]any{{"path": "/", "container": route, "port": 80}},
			})
		}
		raw, err := json.Marshal(records)
		if err != nil {
			t.Fatal(err)
		}
		m, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf(id), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if m.Labels == nil {
			m.Labels = map[string]string{}
		}
		m.Labels["moostack.dev/default-hosts"] = "true"
		if m.Data == nil {
			m.Data = map[string]string{}
		}
		m.Data["default-hosts"] = string(raw)
		if _, err := admin.CoreV1().ConfigMaps(ns).Update(ctx, m, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		for _, domain := range []string{"c1.example.test", "c2.example.test", ""} {
			start := time.Now()
			if err := b.ServeDefaultHostsUnder(within(t, 2*time.Minute), domain); err != nil {
				t.Fatalf("ServeDefaultHostsUnder(%q) with %d default hosts: %v", domain, hosts, err)
			}
			took := time.Since(start)
			list, err := admin.NetworkingV1().Ingresses(ns).List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			want := hosts
			if domain == "" {
				want = 0
			}
			under := 0
			for _, i := range list.Items {
				if strings.HasSuffix(i.Spec.Rules[0].Host, "."+domain) {
					under++
				}
			}
			t.Logf("ServeDefaultHostsUnder(%q) with %d default hosts takes %s", domain, hosts, took.Round(time.Millisecond))
			if len(list.Items) != want || under != want {
				t.Errorf("after ServeDefaultHostsUnder(%q) the app has %d Ingresses, %d under the domain, want %d", domain, len(list.Items), under, want)
			}
			if took > 5*time.Second {
				t.Errorf("ServeDefaultHostsUnder(%q) with %d default hosts takes %s, want five seconds at most", domain, hosts, took.Round(time.Millisecond))
			}
		}
	}
}

func FuzzTheIngressOfADefaultHost(f *testing.F) {
	f.Add("shop", "web", 8080, "c1.example.com")
	f.Add("0", "null", 1, "true")
	f.Add("a--b", "1e3", 65535, "0x1f.0o7")
	f.Add(strings.Repeat("a", 30), strings.Repeat("b", 32), 80, "no")
	f.Fuzz(func(t *testing.T, app, route string, port int, domain string) {
		host, err := orchestrator.DefaultHostUnder(app, route, domain)
		if err != nil || model.CheckHost(app+"."+route) != nil || strings.Contains(app+route, ".") || port < 1 || port > 65535 {
			return
		}
		ref := model.AppRef{Project: "acme", Environment: "main", Name: app}
		obj := k3s.DefaultHostIngress(ref, route, route, port, host)
		if copied := obj.DeepCopy(); !reflect.DeepEqual(copied, obj) {
			t.Fatalf("DeepCopy of Ingress(%s/%s) diverged", app, route)
		}
		raw, err := obj.MarshalJSON()
		if err != nil {
			t.Fatalf("MarshalJSON of Ingress(%s/%s): %v", app, route, err)
		}
		var ingress networkingv1.Ingress
		if err := json.Unmarshal(raw, &ingress); err != nil {
			t.Fatalf("unmarshaling Ingress of %s's %s at %s: %v\n%s", app, route, host, err, raw)
		}
		m, spec := ingress.ObjectMeta, ingress.Spec
		if ingress.Kind != "Ingress" || m.Name != route || m.Namespace != "acme-main-"+app ||
			!maps.Equal(m.Labels, map[string]string{
				"app.kubernetes.io/managed-by": "moostack",
				"moostack.dev/project":         "acme",
				"moostack.dev/environment":     "main",
				"moostack.dev/app":             app,
				"moostack.dev/route":           route,
				"moostack.dev/default-host":    "true",
			}) ||
			!maps.Equal(m.Annotations, map[string]string{"cert-manager.io/cluster-issuer": "default"}) ||
			spec.IngressClassName == nil || *spec.IngressClassName != "traefik" || len(spec.TLS) != 1 || !slices.Equal(spec.TLS[0].Hosts, []string{host}) || spec.TLS[0].SecretName != "tls-"+route+"-default" ||
			len(spec.Rules) != 1 || spec.Rules[0].Host != host || spec.Rules[0].HTTP == nil || len(spec.Rules[0].HTTP.Paths) != 1 || spec.Rules[0].HTTP.Paths[0].Path != "/" ||
			spec.Rules[0].HTTP.Paths[0].Backend.Service == nil || spec.Rules[0].HTTP.Paths[0].Backend.Service.Name != route || spec.Rules[0].HTTP.Paths[0].Backend.Service.Port.Number != int32(port) {
			t.Fatalf("the Ingress of %s's %s at %s, port %d, reads back as %+v:\n%s", app, route, host, port, ingress, raw)
		}
	})
}

func inEnvironment(namespace string, app model.App) model.App {
	app.Project, app.Environment = projectOf(namespace), environmentOf(namespace)
	return app
}

func versions(t *testing.T, namespace, app string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for kind := range entries {
		list, err := objects.Resource(resources[kind]).Namespace(namespace).List(context.Background(), metav1.ListOptions{LabelSelector: appLabel + "=" + app})
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range list.Items {
			version := o.GetResourceVersion()
			if kind == "Deployment" {
				version = fmt.Sprint(o.GetGeneration())
			}
			out[kind+"/"+o.GetName()] = string(o.GetUID()) + " " + version
		}
	}
	return out
}

func TestTwoAppsOfOneEnvironmentRunBesideEachOtherAndEachIsDeployedAndRemovedAlone(t *testing.T) {
	t.Parallel()
	env := unique("shared")
	b := deployer(t)
	one, two := inEnvironment(env, shop("one")), inEnvironment(env, shop("two"))
	one.Routes[0].Host = "one." + env + ".example.test"
	two.Routes[0].Host = "two." + env + ".example.test"
	nsOne, nsTwo := nsOf(one.Ref()), nsOf(two.Ref())
	for _, app := range []model.App{one, two} {
		ns := nsOf(app.Ref())
		cleared(t, ns)
		kubelet(t, ns)
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", app.Name, err)
		}
	}
	ctx := context.Background()
	own := func(app model.App) []string {
		return []string{"ConfigMap/app-state", "Deployment/web", "Deployment/worker", "Ingress/web", "NetworkPolicy/app-default", "RoleBinding/moostack-server-exec", "Secret/" + k3s.ContainerSecretOf(app.Name, "web", app.Containers[0].Env), "Service/web"}
	}
	for _, app := range []model.App{one, two} {
		ns := nsOf(app.Ref())
		namespace, err := admin.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
		if want := map[string]string{"app.kubernetes.io/managed-by": "moostack", "pod-security.kubernetes.io/enforce": "baseline", "pod-security.kubernetes.io/enforce-version": "latest", "pod-security.kubernetes.io/warn": "baseline", "moostack.dev/project": app.Project, "moostack.dev/environment": app.Environment, appLabel: app.Name, "kubernetes.io/metadata.name": ns}; err != nil || !maps.Equal(namespace.Labels, want) {
			t.Fatalf("the namespace %s: %v, labels %v, want %v", ns, err, namespace.Labels, want)
		}
		if got := slices.Sorted(maps.Keys(versions(t, ns, app.Name))); !slices.Equal(got, own(app)) {
			t.Errorf("of %s the namespace has %q, want %q", app.Name, got, own(app))
		}
		m, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf(app.Name), metav1.GetOptions{})
		want := []string{"Deployment.apps/web", "Deployment.apps/worker", "Ingress.networking.k8s.io/web", "NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec", "Secret/" + k3s.ContainerSecretOf(app.Name, "web", app.Containers[0].Env), "Service/web"}
		if got := slices.Sorted(slices.Values(strings.Fields(m.Data["objects"]))); err != nil || !slices.Equal(got, want) {
			t.Errorf("the record of %s lists %q, %v, want its own objects alone, %q", app.Name, got, err, want)
		}
	}
	states := func() []string {
		t.Helper()
		apps, err := b.Apps(within(t, time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, a := range apps {
			if a.Project == one.Project && a.Environment == one.Environment {
				out = append(out, fmt.Sprintf("%s %d/%d %v", a.Name, a.Ready, a.Want, a.Hosts))
			}
		}
		return out
	}
	both := []string{"one 3/3 [one." + env + ".example.test]", "two 3/3 [two." + env + ".example.test]"}
	for deadline := time.Now().Add(30 * time.Second); !slices.Equal(states(), both); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("Apps has %q of the environment, want %q", states(), both)
		}
	}

	before := versions(t, nsTwo, "two")
	one.Containers = one.Containers[:1]
	if err := b.Deploy(within(t, time.Minute), one, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy of one without its worker: %v", err)
	}
	if got, want := slices.Sorted(maps.Keys(versions(t, nsOne, "one"))), slices.DeleteFunc(own(one), func(o string) bool { return o == "Deployment/worker" }); !slices.Equal(got, want) {
		t.Errorf("after a deploy without the worker the namespace has %q of one, want %q", got, want)
	}
	if after := versions(t, nsTwo, "two"); !maps.Equal(after, before) {
		t.Errorf("a deploy of one changed the objects of two from\n%v to\n%v", before, after)
	}

	if err := b.Remove(within(t, time.Minute), one.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove of one: %v", err)
	}
	if _, err := admin.CoreV1().Namespaces().Get(ctx, nsOne, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the removal of one left its namespace %s: %v", nsOne, err)
	}
	if after := versions(t, nsTwo, "two"); !maps.Equal(after, before) {
		t.Errorf("the removal of one changed the objects of two from\n%v to\n%v", before, after)
	}
	if got := states(); !slices.Equal(got, both[1:]) {
		t.Errorf("after the removal of one Apps has %q of the environment, want %q", got, both[1:])
	}
	envs, err := b.Environments(within(t, time.Minute))
	if err != nil || !slices.Contains(envs, model.EnvironmentRef{Project: one.Project, Name: one.Environment}) {
		t.Errorf("Environments after removing one of two apps: %v, %v; want %s/%s still listed", envs, err, one.Project, one.Environment)
	}
	for name, err := range map[string]error{
		"Remove":      b.Remove(within(t, time.Minute), one.Ref(), func(orchestrator.Progress) {}),
		"Logs":        b.Logs(within(t, time.Minute), one.Ref(), orchestrator.LogOptions{}, io.Discard),
		"Certificate": b.Certificate(within(t, time.Minute), one.Ref(), nil, func(orchestrator.Progress) {}),
	} {
		if !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("%s of one once it is removed: %v, want ErrNoApp", name, err)
		}
	}

	if err := b.Deploy(within(t, time.Minute), one, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy of one again: %v", err)
	}
	if after := versions(t, nsTwo, "two"); !maps.Equal(after, before) {
		t.Errorf("a deploy of one again changed the objects of two from\n%v to\n%v", before, after)
	}
	for _, app := range []model.App{two, one} {
		if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove of %s: %v", app.Name, err)
		}
	}
	if got := states(); len(got) != 0 {
		t.Errorf("with both removed Apps has %q of the environment", got)
	}
	if envs, err := b.Environments(within(t, time.Minute)); err != nil || slices.Contains(envs, model.EnvironmentRef{Project: one.Project, Name: one.Environment}) {
		t.Errorf("Environments after removing last app: %v, %v; want %s/%s gone", envs, err, one.Project, one.Environment)
	}
}

func TestAnAppDeployedToTwoEnvironmentsOfItsProjectIsTwoApps(t *testing.T) {
	t.Parallel()
	project := unique("twice")
	b := deployer(t)
	var apps []model.App
	for _, environment := range []string{"staging", "prod"} {
		app := web("web", 1)
		app.Project, app.Environment = project, environment
		app.Containers[0].Port = 80
		app.Routes = []model.Route{{Name: "web", Host: environment + "." + project + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
		ns := nsOf(app.Ref())
		cleared(t, ns)
		kubelet(t, ns)
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy to %s: %v", environment, err)
		}
		apps = append(apps, app)
	}
	listed := func() []string {
		t.Helper()
		all, err := b.Apps(within(t, time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, a := range all {
			if a.Project == project {
				out = append(out, fmt.Sprintf("%s %v", a.Ref(), a.Hosts))
			}
		}
		return out
	}
	both := []string{project + "/prod/web [prod." + project + ".example.test]", project + "/staging/web [staging." + project + ".example.test]"}
	if got := listed(); !slices.Equal(got, both) {
		t.Errorf("Apps has %q of the project, want %q, prod first", got, both)
	}
	before := versions(t, project+"-prod-web", "web")
	if err := b.Remove(within(t, time.Minute), apps[0].Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove from staging: %v", err)
	}
	if got := listed(); !slices.Equal(got, both[:1]) {
		t.Errorf("after the removal from staging Apps has %q of the project, want %q", got, both[:1])
	}
	if after := versions(t, project+"-prod-web", "web"); !maps.Equal(after, before) || len(before) == 0 {
		t.Errorf("the removal from staging changed the objects of prod from\n%v to\n%v", before, after)
	}
}

func TestADeployIsRefusedForANamespaceOfAnotherAppWithNothingApplied(t *testing.T) {
	t.Parallel()
	id := unique("clash")
	b := deployer(t)
	there := web("web", 1)
	there.Project, there.Environment = id+"-eu", "prod"
	ns := nsOf(there.Ref())
	cleared(t, ns)
	kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), there, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	before := versions(t, ns, "web")
	other := web("web", 1)
	other.Project, other.Environment = id, "eu-prod"
	want := orchestrator.AppTaken(there.Ref(), other.Ref()).Error()
	if err := b.CheckOnCluster(within(t, time.Minute), other); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of an app colliding with another app's namespace: %v, want %q", err, want)
	}
	var steps []orchestrator.Step
	err := b.Deploy(within(t, time.Minute), other, starts(&steps))
	if err == nil || err.Error() != want {
		t.Errorf("Deploy into the namespace of another app: %v, want %q", err, want)
	}
	if slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("the refused deploy told the steps %v", steps)
	}
	if after := versions(t, ns, "web"); !maps.Equal(after, before) {
		t.Errorf("the refused deploy changed the app that is there from\n%v to\n%v", before, after)
	}
	for name, err := range map[string]error{
		"Remove": b.Remove(within(t, time.Minute), other.Ref(), func(orchestrator.Progress) {}),
		"Logs":   b.Logs(within(t, time.Minute), other.Ref(), orchestrator.LogOptions{}, io.Discard),
	} {
		if !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("%s of the colliding app ref: %v, want ErrNoApp", name, err)
		}
	}
}

func TestAPodIsOfTheAppThatWhatControlsItIsOfWhateverItsOwnLabelsSay(t *testing.T) {
	t.Parallel()
	env := unique("owned")
	b := deployer(t)
	const sly = `apiVersion: apps/v1
kind: Deployment
metadata: {name: sly}
spec:
  selector: {matchLabels: {app: sly}}
  template:
    metadata: {labels: {app: sly, moostack.dev/app: other}}
    spec: {containers: [{name: sly, image: example.test/sly}]}`
	const old = `apiVersion: v1
kind: ReplicationController
metadata: {name: old}
spec:
  replicas: 1
  selector: {app: old}
  template:
    metadata: {labels: {app: old}}
    spec: {containers: [{name: old, image: example.test/old}]}`
	ownApp, shopApp := inEnvironment(env, web("own", 1)), inEnvironment(env, web("shop", 1))
	ownNS, shopNS := nsOf(ownApp.Ref()), nsOf(shopApp.Ref())
	for _, app := range []model.App{ownApp, shopApp} {
		ns := nsOf(app.Ref())
		cleared(t, ns)
		kubelet(t, ns)
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", app.Name, err)
		}
	}
	ownIn(t, ownNS, "own", deployment, sly, old)
	one := int32(1)
	tick := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "tick"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "tick"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "tick"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "tick", Image: "example.test/tick"}}},
			},
		},
	}
	if _, err := admin.AppsV1().Deployments(ownNS).Create(context.Background(), tick, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	podInNS(t, ownNS, "bare", "", container{name: "bare", image: "example.test/bare", state: running})

	ran := func() []string {
		t.Helper()
		all, err := backend(t).Running(within(t, time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range all {
			if strings.HasPrefix(r.ID, ownNS+"/") || strings.HasPrefix(r.ID, shopNS+"/") {
				out = append(out, r.Container+" of "+r.Ref().String())
			}
		}
		slices.Sort(out)
		return out
	}
	in := func(app string) string { return " of " + projectOf(env) + "/" + environmentOf(env) + "/" + app }
	want := []string{"bare of //", "extra" + in("own"), "extra" + in("own"), "old" + in("own"), "sly" + in("own"), "tick of //", "web" + in("own"), "web" + in("shop")}
	for deadline := time.Now().Add(time.Minute); !slices.Equal(ran(), want); time.Sleep(300 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the running containers of the namespaces are\n%q, want\n%q", ran(), want)
		}
	}

	for app, pods := range map[string][]string{"own": {"extra", "extra", "old", "sly", "web"}, "shop": {"web"}} {
		logged, kubelet := logging(t, nil)
		ref := refOf(env)
		ref.Name = app
		if err := logged.Logs(within(t, time.Minute), ref, orchestrator.LogOptions{Tail: 1}, io.Discard); err != nil {
			t.Errorf("Logs of %s: %v", app, err)
		}
		var asked []string
		for _, request := range kubelet.asked() {
			name, _, _ := strings.Cut(request, "/")
			part := strings.Split(name, "-")
			if part[0] == "old" {
				part = append(part, "")
			}
			asked = append(asked, strings.Join(part[:len(part)-2], "-"))
		}
		if !slices.Equal(asked, pods) {
			t.Errorf("Logs of %s read the logs of the pods of %q, want those of %q", app, asked, pods)
		}
	}
}

func TestSequencesOfDeploysAndRemovalsOfTwoAppsOfOneEnvironmentLeaveEachWhatItsOwnLastDeployHad(t *testing.T) {
	t.Parallel()
	env := unique("pairs")
	b := deployer(t)
	rng := rand.New(rand.NewPCG(11, 16))
	t.Logf("the generator's seed is 11, 16")
	containers := []string{"web", "api", "web-api"}
	for _, name := range []string{"shop", "shop-web"} {
		ns := nsOf(inEnvironment(env, model.App{Name: name}).Ref())
		cleared(t, ns)
		kubelet(t, ns)
	}
	has := map[string][]string{}
	last := map[string]map[string]string{}
	for step := range 24 {
		name := []string{"shop", "shop-web"}[rng.IntN(2)]
		other := map[string]string{"shop": "shop-web", "shop-web": "shop"}[name]
		app := inEnvironment(env, model.App{Name: name})
		ns := nsOf(app.Ref())
		otherNS := nsOf(inEnvironment(env, model.App{Name: other}).Ref())
		_, deployed := has[name]
		if rng.IntN(4) == 0 {
			err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {})
			if deployed && err != nil || !deployed && !errors.Is(err, orchestrator.ErrNoApp) {
				t.Fatalf("step %d: Remove of %s: %v, with the app there: %t", step, name, err, deployed)
			}
			delete(has, name)
		} else {
			var names []string
			for _, c := range containers {
				if rng.IntN(2) == 0 {
					names = append(names, c)
					app.Containers = append(app.Containers, model.Container{Name: c, Image: "example.test/" + c + ":1", Port: 80, Replicas: 1})
				}
			}
			if len(names) == 0 {
				continue
			}
			if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("step %d: Deploy of %s with %q: %v", step, name, names, err)
			}
			has[name] = names
		}
		var want []string
		if names, ok := has[name]; ok {
			want = append(want, "ConfigMap/app-state", "NetworkPolicy/app-default", "RoleBinding/moostack-server-exec")
			for _, c := range names {
				want = append(want, "Deployment/"+c, "Service/"+c)
			}
			slices.Sort(want)
		}
		now := versions(t, ns, name)
		if got := slices.Sorted(maps.Keys(now)); !slices.Equal(got, want) {
			t.Fatalf("step %d: of %s the namespace has %q, want %q", step, name, got, want)
		}
		last[name] = now
		if theirs := versions(t, otherNS, other); !maps.Equal(theirs, last[other]) {
			t.Fatalf("step %d: an operation on %s changed what the namespace has of %s from\n%v to\n%v", step, name, other, last[other], theirs)
		}
	}
	if len(has) == 0 {
		t.Log("the sequence ended with no app deployed")
	}
}

func TestTwoAppsOfOneEnvironmentWithOverlappingJoinedNamesDeployWithoutCollision(t *testing.T) {
	t.Parallel()
	env := unique("isolated")
	b := deployer(t)
	first := inEnvironment(env, web("shop", 1))
	first.Containers[0].Name = "web-api"
	second := inEnvironment(env, web("shop-web", 1))
	second.Containers[0].Name = "api"
	deploy(t, b, first)
	deploy(t, b, second)
	for _, app := range []model.App{first, second} {
		ns := nsOf(app.Ref())
		c := app.Containers[0].Name
		if _, err := admin.AppsV1().Deployments(ns).Get(context.Background(), c, metav1.GetOptions{}); err != nil {
			t.Errorf("Deployment %s in %s: %v", c, ns, err)
		}
	}
}

func TestARemovalDeletesTheClaimOfAVolumeTheAppNoLongerHas(t *testing.T) {
	t.Parallel()
	name := unique("kept")
	b := deployer(t)
	app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Containers: []model.Container{{
		Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}},
	}}}
	deploy(t, b, app)
	app.Containers[0].Volumes = nil
	deploy(t, b, app)
	if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if claim, err := admin.CoreV1().PersistentVolumeClaims(nsFor(name)).Get(context.Background(), "data", metav1.GetOptions{}); !apierrors.IsNotFound(err) && (err != nil || claim.DeletionTimestamp == nil) {
		t.Errorf("the claim of the volume the app had once, after its removal: %v, want it deleted", err)
	}
	gone(t, name)
}

func failingAt(t *testing.T, method, suffix string) *k3s.Backend {
	t.Helper()
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == method && strings.HasSuffix(r.URL.Path, suffix) {
				return nil, errors.New("the connection was lost")
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAnAppWhoseDefaultHostACertificateChallengeServesIsDeployedAgain(t *testing.T) {
	name := unique("challenged")
	b := deployer(t)
	app := asking(name, "c7.example.test")
	deploy(t, b, app)
	underNoDomain(t, b)
	class := "traefik"
	solver := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "cm-acme-http-solver-", Labels: map[string]string{"acme.cert-manager.io/http01-solver": "true"}},
		Spec:       networkingv1.IngressSpec{IngressClassName: &class, Rules: []networkingv1.IngressRule{{Host: name + "-web.c7.example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(nsFor(name)).Create(context.Background(), solver, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster of an app whose default host a certificate challenge of its namespace serves: %v", err)
	}
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy of that app: %v", err)
	}
}

func TestADomainLeavesNoIngressOfAnAppWhoseRecordIsGoneOnceTheIngressIsApplied(t *testing.T) {
	name := unique("late")
	ns := nsFor(name)
	deploy(t, deployer(t), asking(name, ""))
	underNoDomain(t, deployer(t))
	var once sync.Once
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			res, err := rt.RoundTrip(r)
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/ingresses/web") {
				once.Do(func() {
					if err := admin.CoreV1().ConfigMaps(ns).Delete(context.Background(), k3s.RecordOf(name), metav1.DeleteOptions{}); err != nil {
						t.Errorf("deleting the record: %v", err)
					}
				})
			}
			return res, err
		})
	})
	racing, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := racing.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Errorf("ServeDefaultHostsUnder with an app whose record went as its Ingresses were applied: %v", err)
	}
	for _, container := range []string{"api", "web"} {
		if _, ok := ingressOf(t, name, container); ok {
			t.Errorf("%s of the app without a record has the Ingress of a default host", container)
		}
	}
	if left := record(t, name); left != nil {
		t.Errorf("the app has a record again, which lists %q", left)
	}
}

func TestADomainLeavesAnIngressOfNoAppNamedAsADefaultHosts(t *testing.T) {
	name := unique("released")
	ns := nsFor(name)
	b := deployer(t)
	deploy(t, b, asking(name, ""))
	underNoDomain(t, b)
	ctx := context.Background()
	theirs := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "web"},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "theirs." + name + ".example.test"}}},
	}
	created, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, theirs, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.NetworkingV1().Ingresses(ns).Delete(ctx, theirs.Name, metav1.DeleteOptions{})
	err = b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test")
	if want := "ingress/" + theirs.Name + " isn't " + name + "'s; name it otherwise, or give " + name + "'s web no default host"; err == nil || err.Error() != want {
		t.Errorf("ServeDefaultHostsUnder: %v, want %q", err, want)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
		t.Errorf("ServeDefaultHostsUnder without a domain: %v", err)
	}
	now, err := admin.NetworkingV1().Ingresses(ns).Get(ctx, theirs.Name, metav1.GetOptions{})
	if err != nil || now.DeletionTimestamp != nil || now.ResourceVersion != created.ResourceVersion {
		t.Errorf("the Ingress of no app after the domains: %v, want it as it was", err)
	}
}

func TestAWorkloadThatAnObjectWithTheAppsLabelControlsIsWaitedForAndLogged(t *testing.T) {
	t.Parallel()
	env := unique("operated")
	b := deployer(t)
	ctx := context.Background()
	app := inEnvironment(env, web("one", 1))
	ns := nsOf(app.Ref())
	cleared(t, ns)
	stop := kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	stop()
	ownIn(t, ns, "one", customParent)
	made, err := objects.Resource(certificates).Namespace(ns).Get(ctx, "parent", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	one, yes := int32(1), true
	child := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "child", OwnerReferences: []metav1.OwnerReference{{APIVersion: "cert-manager.io/v1", Kind: "Certificate", Name: "parent", UID: made.GetUID(), Controller: &yes}}},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "child"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "child"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "child", Image: "example.test/child"}}},
			},
		},
	}
	if _, err := admin.AppsV1().Deployments(ns).Create(ctx, child, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	state := func() string {
		t.Helper()
		apps, err := b.Apps(within(t, time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range apps {
			if s.Ref() == app.Ref() {
				return fmt.Sprintf("%d/%d", s.Ready, s.Want)
			}
		}
		return "no app"
	}
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy with unplanned child Deployment not ready: %v, want nil", err)
	}
	if got := state(); got != "1/1" {
		t.Errorf("the app's replicas are %s, want 1/1", got)
	}
	kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy with the Deployment ready: %v", err)
	}
	if got := state(); got != "1/1" {
		t.Errorf("the app's replicas are %s, want 1/1", got)
	}
	logged, kubelet := logging(t, nil)
	if err := logged.Logs(within(t, time.Minute), app.Ref(), orchestrator.LogOptions{Tail: 1}, io.Discard); err != nil || len(kubelet.asked()) != 2 {
		t.Errorf("Logs: %v, read of %q, want the pods of the container and of the Deployment", err, kubelet.asked())
	}
	served := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "child", OwnerReferences: child.OwnerReferences},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: ns + ".example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, served, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	hosts := func(name string) []string {
		t.Helper()
		apps, err := b.Apps(within(t, time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range apps {
			if s.Project == app.Project && s.Environment == app.Environment && s.Name == name {
				return append([]string{fmt.Sprintf("%d/%d", s.Ready, s.Want)}, s.Hosts...)
			}
		}
		return nil
	}
	if got, want := hosts("one"), []string{"1/1"}; !slices.Equal(got, want) {
		t.Errorf("the app's replicas and hosts are %q, want %q", got, want)
	}
	atDefault := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "at-default", OwnerReferences: child.OwnerReferences},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "one-web." + env + ".example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, atDefault, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	asks := inEnvironment(env, model.App{
		Name: "one", Domain: env + ".example.test",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	})
	if err := b.CheckOnCluster(within(t, time.Minute), asks); err != nil {
		t.Errorf("CheckOnCluster of the app with a default host that an Ingress of its own object serves: %v", err)
	}
}

func TestAnAppWhoseDefaultHostAnIngressWithItsLabelServesIsNotRefused(t *testing.T) {
	t.Parallel()
	name := unique("switched")
	ns := nsFor(name)
	cleared(t, ns)
	createApp(t, refOf(name))
	ctx := context.Background()
	labelled := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{appLabel: name}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: name + "-web.c8.example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, labelled, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	defer admin.NetworkingV1().Ingresses(ns).Delete(ctx, "web", metav1.DeleteOptions{})
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), asking(name, "c8.example.test")); err != nil {
		t.Errorf("CheckOnCluster of an app whose default host an Ingress with its label serves: %v", err)
	}
}

func TestADomainPassesByAnAppWhoseRecordsNameAnotherAppsConfigMapHas(t *testing.T) {
	env := unique("norecord")
	ref := inEnvironment(env, model.App{Name: "shop"}).Ref()
	ns := nsOf(ref)
	cleared(t, ns)
	createAppNamespace(t, ref)
	b := deployer(t)
	underNoDomain(t, b)
	ctx := context.Background()
	theirs := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:   k3s.RecordOf("shop"),
			Labels: map[string]string{appLabel: "billing", "moostack.dev/default-hosts": "true"},
		},
		Data: map[string]string{
			"objects":       "theirs",
			"default-hosts": `[{"route":"web","paths":[{"path":"/","container":"web","port":80}]}]`,
		},
	}
	created, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, theirs, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, domain := range []string{"c1.example.test", ""} {
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err != nil {
			t.Errorf("ServeDefaultHostsUnder(%q): %v", domain, err)
		}
		if now, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, theirs.Name, metav1.GetOptions{}); err != nil || now.ResourceVersion != created.ResourceVersion {
			t.Errorf("after ServeDefaultHostsUnder(%q) the other app's ConfigMap: %v, want it as it was", domain, err)
		}
		if list, err := admin.NetworkingV1().Ingresses(ns).List(ctx, metav1.ListOptions{}); err != nil || len(list.Items) != 0 {
			t.Errorf("after ServeDefaultHostsUnder(%q) the namespace has %d Ingresses, %v, want none", domain, len(list.Items), err)
		}
	}
}

func TestADeployIsNotRefusedForAClaimMadeForTheAppThatIsBeingDeleted(t *testing.T) {
	t.Parallel()
	env := unique("claimgoing")
	b := deployer(t)
	ctx := context.Background()
	const set = `apiVersion: apps/v1
kind: StatefulSet
metadata: {name: db}
spec:
  serviceName: db
  replicas: 1
  selector: {matchLabels: {app: db}}
  template:
    metadata: {labels: {app: db}}
    spec: {containers: [{name: db, image: example.test/db, volumeMounts: [{name: data, mountPath: /data}]}]}
  volumeClaimTemplates:
    - metadata: {name: data}
      spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Mi}}}`
	app := inEnvironment(env, web("data", 1))
	ns := nsOf(app.Ref())
	cleared(t, ns)
	kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	ownIn(t, ns, "data", set)
	claims := admin.CoreV1().PersistentVolumeClaims(ns)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		if _, err := claims.Get(ctx, "data-db-0", metav1.GetOptions{}); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the StatefulSet made no claim")
		}
	}
	for n := range 2 {
		if _, err := claims.Patch(ctx, "data-db-0", types.MergePatchType, []byte(`{"metadata":{"finalizers":["example.test/held"]}}`), metav1.PatchOptions{}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			claims.Patch(ctx, "data-db-0", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		})
		if n == 0 {
			if err := claims.Delete(ctx, "data-db-0", metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Deploy %d with the claim being deleted: %v", n+1, err)
		}
	}
}

func replacingAt(t *testing.T, method, suffix string, replace func()) *k3s.Backend {
	t.Helper()
	var once sync.Once
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == method && strings.HasSuffix(r.URL.Path, suffix) {
				once.Do(replace)
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestADomainAndNoDomainLeaveAnIngressThatTookTheNameOfADefaultHostsSinceItWasRead(t *testing.T) {
	for domain, method := range map[string]string{"": http.MethodDelete, "c2.example.test": http.MethodPatch} {
		t.Run("under "+domain, func(t *testing.T) {
			env := unique("retaken")
			plain := deployer(t)
			underNoDomain(t, plain)
			asks := inEnvironment(env, asking("shop", ""))
			asks.Routes[1].Host = "shop." + env + ".example.test"
			ns := nsOf(asks.Ref())
			cleared(t, ns)
			kubelet(t, ns)
			if err := plain.Deploy(within(t, time.Minute), asks, func(orchestrator.Progress) {}); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := plain.Remove(within(t, time.Minute), asks.Ref(), func(orchestrator.Progress) {}); err != nil {
					t.Errorf("Remove: %v", err)
				}
			}()
			if err := plain.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			ingresses := admin.NetworkingV1().Ingresses(ns)
			const name = "web"
			var made *networkingv1.Ingress
			b := replacingAt(t, method, "/ingresses/"+name, func() {
				if err := ingresses.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
					t.Error(err)
				}
				var err error
				theirs := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "theirs." + env + ".example.test"}}}}
				if made, err = ingresses.Create(ctx, theirs, metav1.CreateOptions{}); err != nil {
					t.Error(err)
				}
			})
			defer ingresses.Delete(ctx, name, metav1.DeleteOptions{})
			if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); (err != nil) != (domain != "") {
				t.Errorf("ServeDefaultHostsUnder %q: %v", domain, err)
			}
			if made == nil {
				t.Fatal("it made no request for the Ingress")
			}
			now, err := ingresses.Get(ctx, name, metav1.GetOptions{})
			if err != nil || now.UID != made.UID || now.ResourceVersion != made.ResourceVersion {
				t.Errorf("the Ingress that took the name: %v, %+v; want it as it was made", err, now)
			}
		})
	}
}

func TestAFieldAnAppsFirstDeployGaveAnObjectAndALaterOneDoesntIsGone(t *testing.T) {
	t.Parallel()
	name := unique("fields")
	b := deployer(t)
	for _, env := range []map[string]model.Value{{"A": {Value: "b"}, "C": {Value: "d"}}, {"A": {Value: "b"}}} {
		app := web(name, 1)
		app.Containers[0].Env = env
		deploy(t, b, app)
	}
	now, err := admin.AppsV1().Deployments(nsFor(name)).Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil || !slices.Equal(now.Spec.Template.Spec.Containers[0].Env, []corev1.EnvVar{{Name: "A", Value: "b"}}) {
		t.Errorf("web's variables after the second deploy: %v, %v; want A alone", err, now.Spec.Template.Spec.Containers[0].Env)
	}
}

func TestTheStatusReadsWhatControlsTheObjectsOfANamespaceOnceForAllItsApps(t *testing.T) {
	t.Parallel()
	env := unique("counted")
	ctx := context.Background()
	var namespaces []string
	for _, app := range []string{"one", "two"} {
		ref := inEnvironment(env, model.App{Name: app}).Ref()
		ns := nsOf(ref)
		namespaces = append(namespaces, ns)
		cleared(t, ns)
		createApp(t, ref)
		above, err := admin.AppsV1().Deployments(ns).Create(ctx, &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "parent-" + app, Labels: map[string]string{appLabel: app}},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To(int32(0)),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"parent": app}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"parent": app}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.test/" + app + ":1"}}},
				},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		made := &networkingv1.Ingress{
			ObjectMeta: metav1.ObjectMeta{Name: "made-" + app, OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: above.Name, UID: above.UID, Controller: ptr.To(true)}}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: app + "." + env + ".example.test"}}},
		}
		if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, made, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	var gets atomic.Int32
	var lists atomic.Int32
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			for _, ns := range namespaces {
				if strings.Contains(r.URL.Path, "/namespaces/"+ns+"/") {
					gets.Add(1)
				}
			}
			if r.URL.Path == "/apis/apps/v1/deployments" {
				lists.Add(1)
			}
			return rt.RoundTrip(r)
		})
	})
	counting, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	apps, err := counting.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var hosts []string
	for _, a := range apps {
		if a.Project == projectOf(env) && a.Environment == environmentOf(env) {
			hosts = append(hosts, a.Name+": "+strings.Join(a.Hosts, ","))
		}
	}
	if want := []string{"one: one." + env + ".example.test", "two: two." + env + ".example.test"}; !slices.Equal(hosts, want) || gets.Load() != 0 || lists.Load() != 1 {
		t.Errorf("the status has %q with %d per-object reads and %d deployment lists, want %q with 0 per-object reads and 1 deployment list", hosts, gets.Load(), lists.Load(), want)
	}
}

func TestAWorkloadThatAnObjectKeptInNoNamespaceControlsIsNoAppsWhateverThatObjectsLabelSays(t *testing.T) {
	t.Parallel()
	env := unique("wide")
	ref := inEnvironment(env, model.App{Name: "one"}).Ref()
	ns := nsOf(ref)
	cleared(t, ns)
	ctx := context.Background()
	b := deployer(t)
	createApp(t, ref)
	issuers := objects.Resource(schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "clusterissuers"})
	parent := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer"}}
	parent.SetName(env)
	parent.SetLabels(map[string]string{appLabel: "one"})
	parent, err := issuers.Create(ctx, parent, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { issuers.Delete(ctx, env, metav1.DeleteOptions{}) })
	owners := []metav1.OwnerReference{{APIVersion: "cert-manager.io/v1", Kind: "ClusterIssuer", Name: env, UID: parent.GetUID(), Controller: ptr.To(true)}}
	served := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "child", OwnerReferences: owners},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: env + ".example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, served, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	child := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "child", OwnerReferences: owners},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "child"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "child"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "child", Image: "example.test/child"}}},
			},
		},
	}
	if _, err := admin.AppsV1().Deployments(ns).Create(ctx, child, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	labelled := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "own", Labels: map[string]string{appLabel: "one"}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "own." + env + ".example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, labelled, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, s := range apps {
		if s.Ref() != ref {
			continue
		}
		found = true
		if want := []string{"own." + env + ".example.test"}; !slices.Equal(s.Hosts, want) {
			t.Errorf("the status has the app's hosts %q, want %q: not the one of the Ingress that an object kept in no namespace controls", s.Hosts, want)
		}
		if s.Want != 0 || len(s.Images) != 0 {
			t.Errorf("the status has the app wanting %d replicas of %q, want none: not those of the Deployment that an object kept in no namespace controls", s.Want, s.Images)
		}
	}
	if !found {
		t.Error("the status lacks the app")
	}
	logged, kubelet := logging(t, nil)
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "child-pod", Namespace: ns, OwnerReferences: owners},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "child", Image: "example.test/child"}}},
	}
	createPod(t, p, corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status([]container{{name: "child", state: running}})})
	if err := logged.Logs(within(t, time.Minute), ref, orchestrator.LogOptions{Tail: 1}, io.Discard); !errors.Is(err, orchestrator.ErrNoReplicas) || len(kubelet.asked()) != 0 {
		t.Errorf("Logs for a pod controlled by a cluster-scoped object: %v, asked %q, want ErrNoReplicas and none", err, kubelet.asked())
	}
}

func TestAnObjectWithMoreAboveItThanAreReadHidesNoneOfTheAppsOwn(t *testing.T) {
	t.Parallel()
	env := unique("deep")
	ctx := context.Background()
	app := inEnvironment(env, web("one", 1))
	ns := nsOf(app.Ref())
	cleared(t, ns)
	createApp(t, app.Ref())
	ownIn(t, ns, "one", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: root}")
	maps := admin.CoreV1().ConfigMaps(ns)
	above, err := maps.Get(ctx, "root", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	under := func(o *corev1.ConfigMap) []metav1.OwnerReference {
		return []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: o.Name, UID: o.UID, Controller: ptr.To(true)}}
	}
	ownedPod := func(name string, owners []metav1.OwnerReference) {
		t.Helper()
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: owners},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.test/c"}}},
		}
		createPod(t, p, corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status([]container{{name: "c", state: running}})})
	}
	ownedPod("near", under(above))
	for n := range 8 {
		if above, err = maps.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprint("link-", n), OwnerReferences: under(above)}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if n == 6 {
			ownedPod("inside", under(above))
		}
	}
	ownedPod("far", under(above))
	ownedPod("later", under(above))
	logged, kubelet := logging(t, nil)
	if err := logged.Logs(within(t, time.Minute), app.Ref(), orchestrator.LogOptions{Tail: 1}, io.Discard); err != nil {
		t.Fatal(err)
	}
	want := []string{"inside/c tail=1 follow=false", "near/c tail=1 follow=false"}
	if got := kubelet.asked(); !slices.Equal(got, want) {
		t.Errorf("Logs read %q, want %q: those with the app's object at most eight above them", got, want)
	}
}

func TestADomainIsRefusedForAnIngressMadeSinceItReadThatNoneWasThere(t *testing.T) {
	env := unique("hostsince")
	plain := deployer(t)
	underNoDomain(t, plain)
	asks := inEnvironment(env, asking("shop", ""))
	asks.Routes[1].Host = "shop." + env + ".example.test"
	ns := nsOf(asks.Ref())
	cleared(t, ns)
	kubelet(t, ns)
	if err := plain.Deploy(within(t, time.Minute), asks, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := plain.Remove(within(t, time.Minute), asks.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Remove: %v", err)
		}
	}()
	ctx := context.Background()
	ingresses := admin.NetworkingV1().Ingresses(ns)
	const name = "api"
	var made *networkingv1.Ingress
	b := replacingAt(t, http.MethodPost, "/ingresses", func() {
		theirs := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "theirs." + env + ".example.test"}}}}
		var err error
		if made, err = ingresses.Create(ctx, theirs, metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
	})
	defer ingresses.Delete(ctx, name, metav1.DeleteOptions{})
	err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test")
	if want := "ingress/" + name + " isn't shop's; name it otherwise, or give shop's api no default host"; err == nil || !strings.HasSuffix(err.Error(), want) {
		t.Errorf("ServeDefaultHostsUnder: %v, want %q", err, want)
	}
	if made == nil {
		t.Fatal("the domain created no Ingress")
	}
	now, err := ingresses.Get(ctx, name, metav1.GetOptions{})
	if err != nil || now.UID != made.UID || now.ResourceVersion != made.ResourceVersion {
		t.Errorf("the Ingress made since: %v, %+v; want it as it was made", err, now)
	}
}

func TestAnAppIsRefusedForANamespaceBeingRemovedBeforeTheBuildAndByADeploy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	env := unique("going")
	app := inEnvironment(env, web("web", 1))
	ns := nsOf(app.Ref())
	createAppNamespace(t, app.Ref())
	held := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "held", Finalizers: []string{"example.test/held"}}}
	if _, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, held, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.CoreV1().ConfigMaps(ns).Patch(ctx, "held", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	if err := admin.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	want := "the namespace " + ns + " is being removed; deploy web once it is gone"
	b := deployer(t)
	if err := b.CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster: %v, want %q", err, want)
	}
	var steps []orchestrator.Step
	if err := b.Deploy(within(t, time.Minute), app, starts(&steps)); err == nil || err.Error() != want || slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("Deploy: %v, having told the steps %v; want %q and no wait", err, steps, want)
	}
	if left := versions(t, ns, "web"); len(left) != 0 {
		t.Errorf("the refused deploy applied %v", left)
	}
}

func TestCheckOnClusterWhoseContextEndsAsItReadsTheAppsNamespaceOrObjectsFailsWithTheCause(t *testing.T) {
	t.Parallel()
	app := web(unique("cutread"), 1)
	ns := nsOf(app.Ref())
	createAppNamespace(t, app.Ref())
	cleared(t, ns)
	for _, suffix := range []string{"/namespaces/" + ns, "/configmaps", "/deployments"} {
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("interrupted")
		reached := false
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, suffix) {
					reached = true
					cancel(cause)
				}
				return rt.RoundTrip(r)
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.CheckOnCluster(ctx, app); !reached || err == nil || err.Error() != cause.Error() {
			t.Errorf("CheckOnCluster cut off at its read of %s, reached: %t: %v, want the context's cause alone", suffix, reached, err)
		}
	}
}

func scheduled(name string, commands int) model.App {
	app := web(name, 1)
	for n := range commands {
		app.Cron = append(app.Cron, model.Cron{Name: fmt.Sprint("c", n), Image: "example.test/web:1", Schedule: "0 3 * * *", Command: []string{"tidy"}})
	}
	return app
}

func TestTheCheckOnTheClusterOfADeployedAppOf200ObjectsTakesUnderASecondAtTheClientsOwnLimits(t *testing.T) {
	ns := unique("many")
	app := scheduled(ns, 199)
	deploy(t, deployer(t), app)
	var requests atomic.Int64
	config := rest.CopyConfig(adminConfig)
	config.QPS, config.Burst = 0, 0
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			requests.Add(1)
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Fatal(err)
	}
	requests.Store(0)
	start := time.Now()
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Fatal(err)
	}
	if took, got := time.Since(start), requests.Load(); got > 10 || took > time.Second {
		t.Errorf("CheckOnCluster of a deployed app of 200 objects makes %d requests and takes %s, want at most 10 and a second", got, took.Round(time.Millisecond))
	}
	requests.Store(0)
	start = time.Now()
	if err := b.CheckOnCluster(within(t, time.Minute), scheduled(ns, 0)); err != nil {
		t.Fatal(err)
	}
	if took, got := time.Since(start), requests.Load(); got > 10 || took > time.Second {
		t.Errorf("CheckOnCluster of the app with one of its 200 objects left makes %d requests and takes %s, want at most 10 and a second", got, took.Round(time.Millisecond))
	}
}

func TestTheCheckOnTheClusterOfAnAppOf200ObjectsForANamespaceThatIsntThereTakesUnderASecondAtTheClientsOwnLimits(t *testing.T) {
	ns := unique("first")
	app := scheduled(ns, 199)
	var requests atomic.Int64
	config := rest.CopyConfig(adminConfig)
	config.QPS, config.Burst = 0, 0
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			requests.Add(1)
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Fatal(err)
	}
	requests.Store(0)
	start := time.Now()
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Fatal(err)
	}
	if took, got := time.Since(start), requests.Load(); got > 10 || took > time.Second {
		t.Errorf("CheckOnCluster of an app of 200 objects for a namespace that isn't there makes %d requests and takes %s, want at most 10 and a second", got, took.Round(time.Millisecond))
	}
	absent(t, ns)
}

func TestADeployWithoutAnObjectOfItsRecordThatIsBeingDeletedIsRefusedBeforeTheBuildAndByADeploy(t *testing.T) {
	t.Parallel()
	name := unique("dropleaving")
	b := deployer(t)
	deploy(t, b, shop(name))
	release := held(t, name)
	if err := admin.CoreV1().Services(nsFor(name)).Delete(context.Background(), "web", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	without := shop(name)
	without.Containers = without.Containers[1:]
	without.Routes = nil
	want := "service/web is being deleted; deploy " + name + " once it is gone"
	if err := b.CheckOnCluster(within(t, time.Minute), without); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of the app without the container whose Service is being deleted: %v, want %q", err, want)
	}
	var steps []orchestrator.Step
	if err := b.Deploy(within(t, time.Minute), without, starts(&steps)); err == nil || err.Error() != want || slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("Deploy of it: %v, having told the steps %v; want %q and no wait", err, steps, want)
	}
	release()
}

func TestAnAppWhoseRecordIsBeingDeletedIsRefusedBeforeTheBuildAndByADeploy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("recordgoing")
	b := deployer(t)
	app := web(name, 1)
	deploy(t, b, app)
	records := admin.CoreV1().ConfigMaps(nsFor(name))
	patch := func(finalizers string) {
		if _, err := records.Patch(ctx, k3s.RecordOf(name), types.MergePatchType, []byte(`{"metadata":{"finalizers":`+finalizers+`}}`), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`["example.test/held"]`)
	t.Cleanup(func() { patch("null") })
	if err := records.Delete(ctx, k3s.RecordOf(name), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	want := "configmap/" + k3s.RecordOf(name) + " is being deleted; deploy " + name + " once it is gone"
	if err := b.CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of an app whose record is being deleted: %v, want %q", err, want)
	}
	var steps []orchestrator.Step
	if err := b.Deploy(within(t, time.Minute), app, starts(&steps)); err == nil || err.Error() != want || slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("Deploy of it: %v, having told the steps %v; want %q and no wait", err, steps, want)
	}
}

func TestAnAppIsRefusedForAnObjectOfItsOwnThatIsBeingDeletedAndNotOfItsRecord(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	env := unique("adoptgoing")
	app := inEnvironment(env, web("one", 1))
	app.Containers[0].Env = map[string]model.Value{"A": {Value: "b", Secret: true}}
	ns := nsOf(app.Ref())
	createAppNamespace(t, app.Ref())
	cleared(t, ns)
	secrets := admin.CoreV1().Secrets(ns)
	wantSec := k3s.ContainerSecretOf("one", "web", app.Containers[0].Env)
	held := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: wantSec, Finalizers: []string{"example.test/held"}}}
	if _, err := secrets.Create(ctx, held, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		secrets.Patch(ctx, held.Name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	if err := secrets.Delete(ctx, held.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	want := "secret/" + wantSec + " is being deleted; deploy one once it is gone"
	b := deployer(t)
	if err := b.CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster: %v, want %q", err, want)
	}
	var steps []orchestrator.Step
	if err := b.Deploy(within(t, time.Minute), app, starts(&steps)); err == nil || err.Error() != want || slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("Deploy: %v, having told the steps %v; want %q and no wait", err, steps, want)
	}
	if left := versions(t, ns, "one"); len(left) != 0 {
		t.Errorf("the refused deploy applied %v", left)
	}
}

func TestCheckOnClusterInterruptedAsItReadsTheClustersKindsEndsAtOnceWithTheCause(t *testing.T) {
	name := unique("groups")
	ns := nsFor(name)
	createAppNamespace(t, refOf(name))
	cleared(t, ns)
	reached := false
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/api" && !reached {
				reached = true
				cancel(cause)
				select {
				case <-r.Context().Done():
				case <-time.After(4 * time.Second):
				}
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = b.CheckOnCluster(ctx, web(name, 1))
	if took := time.Since(start); !reached || err == nil || err.Error() != cause.Error() || took > 2*time.Second {
		t.Errorf("CheckOnCluster interrupted at its read of the cluster's kinds, reached: %t: %v after %s, want the cause at once", reached, err, took.Round(100*time.Millisecond))
	}
}

func TestAnAppIsCheckedAndDeployedWhereItMayReadObjectsByNameAndNotListThem(t *testing.T) {
	t.Parallel()
	for code, reason := range map[int]string{http.StatusForbidden: "Forbidden", http.StatusMethodNotAllowed: "MethodNotAllowed"} {
		readByName(t, code, reason)
	}
}

func readByName(t *testing.T, code int, reason string) {
	name := unique("unlisted")
	ns := nsFor(name)
	cleared(t, ns)
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/"+ns+"/configmaps") {
				body := fmt.Sprintf(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":%q,"code":%d,"message":"configmaps can't be listed"}`, reason, code)
				return &http.Response{StatusCode: code, Status: fmt.Sprint(code, " ", reason), Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	app := web(name, 1)
	kubelet(t, ns)
	for round := range 2 {
		if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
			t.Errorf("round %d: CheckOnCluster: %v", round, err)
		}
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("round %d: Deploy: %v", round, err)
		}
	}
}

func TestCheckOnClusterPassesAnAppWhoseRecordHoldsAKindThatCameKeptInNoNamespaceWhileItChecked(t *testing.T) {
	ctx := context.Background()
	name := unique("recordscope")
	ns := nsFor(name)
	app := web(name, 1)
	deploy(t, deployer(t), app)
	maps := admin.CoreV1().ConfigMaps(ns)
	record, err := maps.Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	record.Data["objects"] += "\nGizmo.recordscope.example.test/g"
	if _, err := maps.Update(ctx, record, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	gizmos := schema.GroupVersionResource{Group: "recordscope.example.test", Version: "v1", Resource: "gizmos"}
	t.Cleanup(func() { objects.Resource(crds).Delete(ctx, "gizmos.recordscope.example.test", metav1.DeleteOptions{}) })
	b := replacingAt(t, http.MethodGet, "/namespaces/"+ns+"/ingresses", func() {
		if _, err := objects.Resource(crds).Create(ctx, definition("recordscope.example.test", "Gizmo", "gizmos", "Cluster"), metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
		for range 100 {
			if _, err := objects.Resource(gizmos).List(ctx, metav1.ListOptions{}); err == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Error("the kind didn't come")
	})
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster: %v", err)
	}
}

func cutAtKinds(t *testing.T, nth int) (b *k3s.Backend, ctx context.Context, reached *bool) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	seen, hit := 0, false
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/api" {
				if seen++; seen == nth {
					hit = true
					cancel(errors.New("interrupted"))
					select {
					case <-r.Context().Done():
					case <-time.After(4 * time.Second):
					}
				}
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b, ctx, &hit
}

func addToRecord(t *testing.T, ns, app, entry string) {
	t.Helper()
	ctx := context.Background()
	maps := admin.CoreV1().ConfigMaps(ns)
	m, err := maps.Get(ctx, k3s.RecordOf(app), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(m.Data["objects"], entry) {
		m.Data["objects"] += "\n" + entry
		if _, err := maps.Update(ctx, m, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

func recordText(t *testing.T, ns, app string) string {
	t.Helper()
	m, err := admin.CoreV1().ConfigMaps(ns).Get(context.Background(), k3s.RecordOf(app), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "<none>"
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.ReplaceAll(m.Data["objects"], "\n", " ")
}

func TestADeployInterruptedAtEachReadOfTheKindsEndsAtOnceAndRunAgainFinishes(t *testing.T) {
	name := unique("kindsdep")
	ns := nsFor(name)
	app := web(name, 1)
	deploy(t, deployer(t), app)
	for nth := 1; nth <= 8; nth++ {
		addToRecord(t, ns, name, "Widget.kindsdep.example.test/w")
		b, ctx, reached := cutAtKinds(t, nth)
		start := time.Now()
		err := b.Deploy(ctx, app, func(orchestrator.Progress) {})
		took := time.Since(start)
		t.Logf("read %d: reached %t, err %v, took %s, record %q", nth, *reached, err, took.Round(100*time.Millisecond), recordText(t, ns, name))
		if !*reached {
			if err != nil {
				t.Errorf("read %d not reached: %v", nth, err)
			}
			continue
		}
		if err == nil || err.Error() != "interrupted" || took > 2*time.Second {
			t.Errorf("Deploy interrupted at its read %d of the cluster's kinds: %v after %s, want the cause at once", nth, err, took.Round(100*time.Millisecond))
		}
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("read %d: Deploy again on the same backend: %v", nth, err)
		}
		if r := recordText(t, ns, name); r != "NetworkPolicy.networking.k8s.io/app-default RoleBinding.rbac.authorization.k8s.io/moostack-server-exec Deployment.apps/web" {
			t.Errorf("read %d: the record after the deploy run again: %q", nth, r)
		}
	}
}

func TestADomainInterruptedAtEachReadOfTheKindsEndsAtOnceAndGivenAgainServes(t *testing.T) {
	name := unique("kindsdom")
	ns := nsFor(name)
	plain := deployer(t)
	deploy(t, plain, asking(name, ""))
	underNoDomain(t, plain)
	for nth := 1; nth <= 6; nth++ {
		addToRecord(t, ns, name, "Widget.kindsdom.example.test/w")
		if err := plain.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
			t.Fatal(err)
		}
		b, ctx, reached := cutAtKinds(t, nth)
		start := time.Now()
		err := b.ServeDefaultHostsUnder(ctx, "kinds.example.test")
		took := time.Since(start)
		t.Logf("read %d: reached %t, err %v, took %s, record %q", nth, *reached, err, took.Round(100*time.Millisecond), recordText(t, ns, name))
		if !*reached {
			if err != nil {
				t.Errorf("read %d not reached: %v", nth, err)
			}
			continue
		}
		if err == nil || err.Error() != "interrupted" || took > 2*time.Second {
			t.Errorf("ServeDefaultHostsUnder interrupted at its read %d of the cluster's kinds: %v after %s, want the cause at once", nth, err, took.Round(100*time.Millisecond))
		}
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "kinds.example.test"); err != nil {
			t.Errorf("read %d: ServeDefaultHostsUnder again on the same backend: %v", nth, err)
		}
		list, err := admin.NetworkingV1().Ingresses(ns).List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		hosts := 0
		for _, i := range list.Items {
			if i.Labels["moostack.dev/default-host"] == "true" {
				hosts++
			}
		}
		if hosts != 2 {
			t.Errorf("read %d: %d default hosts after the domain given again, want 2", nth, hosts)
		}
	}
}

func TestADeployWhoseRecordStartsToBeDeletedAsItWritesItIsRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("recordlate")
	ns := nsFor(name)
	deploy(t, deployer(t), web(name, 1))
	records := admin.CoreV1().ConfigMaps(ns)
	patch := func(finalizers string) {
		if _, err := records.Patch(ctx, k3s.RecordOf(name), types.MergePatchType, []byte(`{"metadata":{"finalizers":`+finalizers+`}}`), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`["example.test/held"]`)
	t.Cleanup(func() { patch("null") })
	b := replacingAt(t, http.MethodPatch, "/configmaps/"+k3s.RecordOf(name), func() {
		if err := records.Delete(ctx, k3s.RecordOf(name), metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
	})
	more := web(name, 1)
	more.Containers = append(more.Containers, model.Container{Name: "more", Image: "example.test/more:1", Replicas: 1})
	err := b.Deploy(within(t, time.Minute), more, func(orchestrator.Progress) {})
	if want := "recording " + name + "'s objects: configmap/" + k3s.RecordOf(name) + " is being deleted; deploy " + name + " once it is gone"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if _, err := admin.AppsV1().Deployments(ns).Get(ctx, "more", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the object the refused deploy added: %v, want none", err)
	}
}

func TestADeployWhoseObjectStartsToBeDeletedAsItWritesItIsRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("objectlate")
	deploy(t, deployer(t), withPort(name))
	services := admin.CoreV1().Services(nsFor(name))
	patch := func(finalizers string) {
		body := `{"metadata":{"finalizers":` + finalizers + `}}`
		if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`["example.test/held"]`)
	t.Cleanup(func() { patch("null") })
	b := replacingAt(t, http.MethodPatch, "/services/web", func() {
		if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
	})
	changed := changedPort(name)
	err := b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {})
	if want := "applying " + name + "'s objects: service/web is being deleted; deploy " + name + " once it is gone"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if now, err := services.Get(ctx, "web", metav1.GetOptions{}); err != nil || len(now.Spec.Ports) != 1 || now.Spec.Ports[0].Port != 8080 {
		t.Errorf("the object being deleted after the refused deploy: %v, with %+v; want it as it was", err, now.Spec.Ports)
	}
}

func TestADeployWhoseRecordStartsToBeDeletedAfterItFirstWroteItIsRefusedAtItsLastWrite(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("recordlast")
	app := withPort(name)
	deploy(t, deployer(t), app)
	records := admin.CoreV1().ConfigMaps(nsFor(name))
	patch := func(finalizers string) {
		body := `{"metadata":{"finalizers":` + finalizers + `}}`
		if _, err := records.Patch(ctx, k3s.RecordOf(name), types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`["example.test/held"]`)
	t.Cleanup(func() { patch("null") })
	b := replacingAt(t, http.MethodPatch, "/services/web", func() {
		if err := records.Delete(ctx, k3s.RecordOf(name), metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
	})
	err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
	if want := "recording " + name + "'s objects: configmap/" + k3s.RecordOf(name) + " is being deleted; deploy " + name + " once it is gone"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
}

func TestADeployOverARecordOfAKindTheClusterLostOrNoLongerListsDropsItsObjectsFromTheRecord(t *testing.T) {
	ctx := context.Background()
	name := unique("retired")
	ns := nsFor(name)
	crd := definition("retired.example.test", "Widget", "widgets", "Namespaced")
	if _, err := objects.Resource(crds).Create(ctx, crd, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { objects.Resource(crds).Delete(ctx, crd.GetName(), metav1.DeleteOptions{}) })
	served := func() error {
		_, err := admin.Discovery().ServerResourcesForGroupVersion("retired.example.test/v1")
		return err
	}
	for deadline := time.Now().Add(30 * time.Second); served() != nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the cluster doesn't serve the kind just defined")
		}
	}
	app := web(name, 1)
	knowing := deployer(t)
	deploy(t, knowing, app)
	const entry = "Widget.retired.example.test/w"
	kept := []string{"Deployment.apps/web", "NetworkPolicy.networking.k8s.io/app-default", "RoleBinding.rbac.authorization.k8s.io/moostack-server-exec"}
	addToRecord(t, ns, name, entry)
	if err := knowing.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Fatalf("CheckOnCluster over a record with an object of a kind the cluster has: %v", err)
	}
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/widgets") {
				return answer(r, http.StatusNotFound, "application/json", `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the kind is going","reason":"NotFound","code":404}`), nil
			}
			return rt.RoundTrip(r)
		})
	})
	going, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := going.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster over a record with an object of a kind that the cluster lists and whose objects it no longer does: %v", err)
	}
	if err := going.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy over that record: %v", err)
	}
	if got := record(t, name); !slices.Equal(got, kept) {
		t.Errorf("the record lists %q after that deploy, want %q", got, kept)
	}
	needing := scheduled(name, 1)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/"+ns+"/cronjobs") {
				return answer(r, http.StatusNotFound, "application/json", `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the kind is going","reason":"NotFound","code":404}`), nil
			}
			return rt.RoundTrip(r)
		})
	})
	lacking, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	var steps []orchestrator.Step
	for call, err := range map[string]error{
		"CheckOnCluster": lacking.CheckOnCluster(within(t, time.Minute), needing),
		"Deploy":         lacking.Deploy(within(t, time.Minute), needing, starts(&steps)),
	} {
		if want := "cronjob/c0: the kind is going"; err == nil || err.Error() != want {
			t.Errorf("%s with an object of a kind that the cluster lists and whose objects it no longer does: %v, want %q", call, err, want)
		}
	}
	if got := record(t, name); !slices.Equal(got, kept) || slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("the refused deploy left the record %q, having told the steps %v; want %q and no wait", got, steps, kept)
	}
	addToRecord(t, ns, name, entry)
	if err := objects.Resource(crds).Delete(ctx, crd.GetName(), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); served() == nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the cluster still serves the kind whose definition was deleted")
		}
	}
	if err := knowing.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster over a record with an object of a kind the cluster lost since the backend last read its kinds: %v", err)
	}
	if err := knowing.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy over that record: %v", err)
	}
	if got := record(t, name); !slices.Equal(got, kept) {
		t.Errorf("the record lists %q after the deploy over a kind the cluster lost, want %q", got, kept)
	}
}

func TestTheCheckOnTheClusterReadsTheClustersKindsOnceForARecordOf50ObjectsOfAKindThatIsGone(t *testing.T) {
	ctx := context.Background()
	name := unique("retired")
	ns := nsFor(name)
	app := web(name, 1)
	deploy(t, deployer(t), app)
	maps := admin.CoreV1().ConfigMaps(ns)
	record, err := maps.Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for n := range 50 {
		record.Data["objects"] += fmt.Sprintf("\nGizmo.retired.example.test/g%d", n)
	}
	if _, err := maps.Update(ctx, record, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	var kinds atomic.Int64
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/api" || r.URL.Path == "/apis" {
				kinds.Add(1)
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil || kinds.Load() > 10 {
		t.Errorf("CheckOnCluster of an app whose record holds 50 objects of a kind that is gone: %v, with %d reads of the cluster's kinds, want at most 10", err, kinds.Load())
	}
}

func TestADeployAppliesAnObjectThatAnotherChangesBesideItAtEachWriteAndOneChangedAndThenDeleted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for what, beside := range map[string]func(secrets func(body string), remove func(), patches, gets int){
		"changed before each of six writes": func(annotate func(string), _ func(), patches, _ int) {
			if patches > 0 && patches <= 6 {
				annotate(fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, patches))
			}
		},
		"changed before the first write and deleted before the next read but one": func(annotate func(string), remove func(), patches, gets int) {
			if patches == 1 && gets == 0 {
				annotate(`{"metadata":{"annotations":{"example.test/written":"1"}}}`)
			}
			if gets == 2 {
				remove()
			}
		},
	} {
		name := unique("beside")
		deploy(t, deployer(t), withPort(name))
		services := admin.CoreV1().Services(nsFor(name))
		annotate := func(body string) {
			if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
				t.Error(err)
			}
		}
		remove := func() {
			if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
		}
		var mu sync.Mutex
		patches, gets := 0, 0
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, "/services/web") {
					mu.Lock()
					switch r.Method {
					case http.MethodPatch:
						patches++
						beside(annotate, remove, patches, 0)
					case http.MethodGet:
						if patches > 0 {
							gets++
							beside(annotate, remove, 0, gets)
						}
					}
					mu.Unlock()
				}
				return rt.RoundTrip(r)
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		changed := changedPort(name)
		if err := b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Deploy over an object %s: %v", what, err)
		}
		if now, err := services.Get(ctx, "web", metav1.GetOptions{}); err != nil || len(now.Spec.Ports) != 1 || now.Spec.Ports[0].Port != 9090 || now.Labels[appLabel] != name {
			t.Errorf("the object %s, after the deploy: %v, %+v; want it the app's as applied", what, err, now)
		}
	}
}

func TestADeployIsRefusedForAnObjectThatKeptChangingAndThenStartedToBeDeleted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("changinggoing")
	deploy(t, deployer(t), withPort(name))
	services := admin.CoreV1().Services(nsFor(name))
	patch := func(body string) {
		if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`{"metadata":{"finalizers":["example.test/held"]}}`)
	t.Cleanup(func() { patch(`{"metadata":{"finalizers":null}}`) })
	var mu sync.Mutex
	patches := 0
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/services/web") {
				mu.Lock()
				if patches++; patches < 4 {
					patch(fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, patches))
				} else if patches == 4 {
					if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil {
						t.Error(err)
					}
				}
				mu.Unlock()
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	changed := changedPort(name)
	err = b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {})
	if want := "applying " + name + "'s objects: service/web is being deleted; deploy " + name + " once it is gone"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if now, err := services.Get(ctx, "web", metav1.GetOptions{}); err != nil || len(now.Spec.Ports) != 1 || now.Spec.Ports[0].Port != 8080 {
		t.Errorf("the object being deleted after the refused deploy: %v, with %+v; want it as it was", err, now.Spec.Ports)
	}
}

func besideEachRequest(t *testing.T, at func(method string, nth int), suffixes ...string) *k3s.Backend {
	t.Helper()
	var mu sync.Mutex
	seen := map[string]int{}
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if slices.ContainsFunc(suffixes, func(s string) bool { return strings.HasSuffix(r.URL.Path, s) }) {
				mu.Lock()
				seen[r.Method]++
				at(r.Method, seen[r.Method])
				mu.Unlock()
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestADeployIsRefusedForAnObjectMadeAnewAfterItKeptChangingAndOneAnotherKeepsMaking(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	changed := changedPort
	name := unique("anewlate")
	deploy(t, deployer(t), withPort(name))
	services := admin.CoreV1().Services(nsFor(name))
	var made *corev1.Service
	b := besideEachRequest(t, func(method string, nth int) {
		switch {
		case method != http.MethodPatch:
		case nth < 4:
			body := fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, nth)
			if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		case nth == 4:
			if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
			var err error
			if made, err = services.Create(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "web"}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "p7070", Port: 7070}}}}, metav1.CreateOptions{}); err != nil {
				t.Error(err)
			}
		}
	}, "/services/web")
	if err := b.Deploy(within(t, time.Minute), changed(name), func(orchestrator.Progress) {}); err == nil || made == nil {
		t.Fatalf("Deploy over an object made anew before its fourth write, reached: %t: %v, want an error", made != nil, err)
	}
	if now, err := services.Get(ctx, "web", metav1.GetOptions{}); err != nil || now.UID != made.UID || now.ResourceVersion != made.ResourceVersion {
		t.Errorf("the object that took the name: %v, %+v; want it as it was made", err, now)
	}

	name = unique("making")
	ns := nsFor(name)
	deploy(t, deployer(t), withPort(name))
	services = admin.CoreV1().Services(ns)
	b = besideEachRequest(t, func(method string, _ int) {
		switch method {
		case http.MethodGet:
			if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				t.Error(err)
			}
		case http.MethodPost:
			if _, err := services.Create(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "web"}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "p7070", Port: 7070}}}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
				t.Error(err)
			}
		}
	}, "/services/web", "/namespaces/"+ns+"/services")
	err := b.Deploy(within(t, time.Minute), changed(name), func(orchestrator.Progress) {})
	if want := "applying " + name + "'s objects: service/web: another keeps making it"; err == nil || err.Error() != want {
		t.Errorf("Deploy over an object that another deletes before each read and makes before each create: %v, want %q", err, want)
	}
}

func TestADeployOverAnObjectThatNeverStopsChangingEndsWithTheConflictAndLeavesIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("neverstill")
	deploy(t, deployer(t), withPort(name))
	services := admin.CoreV1().Services(nsFor(name))
	b := besideEachRequest(t, func(method string, nth int) {
		if method == http.MethodPatch {
			body := fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, nth)
			if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		}
	}, "/services/web")
	changed := changedPort(name)
	err := b.Deploy(within(t, 5*time.Second), changed, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "service/web: ") || !strings.Contains(err.Error(), "the object has been modified") && !strings.Contains(err.Error(), "context deadline") {
		t.Errorf("Deploy: %v, want the conflict, or the request that the deadline ended", err)
	}
	if now, err := services.Get(ctx, "web", metav1.GetOptions{}); err != nil || len(now.Spec.Ports) != 1 || now.Spec.Ports[0].Port != 8080 {
		t.Errorf("the object after the refused deploy: %v, with %+v; want it as it was", err, now.Spec.Ports)
	}
}

func TestADeployWhoseWriteGetsNoAnswerEndsNamingTheObjectAndTheCause(t *testing.T) {
	t.Parallel()
	name := unique("noanswer")
	deploy(t, deployer(t), withPort(name))
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/services/web") {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	changed := changedPort(name)
	err = b.Deploy(within(t, 4*time.Second), changed, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), "applying "+name+"'s objects: service/web: ") || !strings.Contains(err.Error(), "context deadline exceeded") {
		t.Errorf("Deploy whose write of an object gets no answer: %v, want the object and the request's failure", err)
	}
}

func TestADeployEndedByItsDeadlineBesideAnObjectThatKeepsChangingOrBeingMadeNamesTheObject(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("deadline")
	ns := nsFor(name)
	deploy(t, deployer(t), withPort(name))
	services := admin.CoreV1().Services(ns)
	changed := changedPort(name)
	var mu sync.Mutex
	patches := 0
	config := rest.CopyConfig(adminConfig)
	config.QPS, config.Burst = 0, 0
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/services/web") {
				mu.Lock()
				patches++
				body := fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, patches)
				mu.Unlock()
				if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil {
					t.Error(err)
				}
			}
			return rt.RoundTrip(r)
		})
	})
	limited, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		err := limited.Deploy(within(t, 4*time.Second), changed, func(orchestrator.Progress) {})
		if err == nil || !strings.Contains(err.Error(), "service/web: ") || !strings.Contains(err.Error(), "the object has been modified") && !strings.Contains(err.Error(), "context deadline") {
			t.Errorf("Deploy, at the client's own limits, over an object that never stops changing: %v, want the conflict, or the request that the deadline ended", err)
		}
	}
	making := besideEachRequest(t, func(method string, _ int) {
		switch method {
		case http.MethodGet:
			if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				t.Error(err)
			}
		case http.MethodPost:
			if _, err := services.Create(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "web"}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "p7070", Port: 7070}}}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
				t.Error(err)
			}
		}
	}, "/services/web", "/namespaces/"+ns+"/services")
	err = making.Deploy(within(t, time.Second), changed, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "service/web") {
		t.Errorf("Deploy ended by its deadline while another keeps making the object: %v, want the object named", err)
	}
}

func TestADeployIsRefusedForAnObjectMadeAnewWhileItWaitedToWriteItAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("anewwaiting")
	deploy(t, deployer(t), withPort(name))
	services := admin.CoreV1().Services(nsFor(name))
	var made *corev1.Service
	patches, gets := 0, 0
	b := besideEachRequest(t, func(method string, _ int) {
		switch {
		case method == http.MethodPatch:
			if patches++; patches == 1 {
				if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/written":"1"}}}`), metav1.PatchOptions{}); err != nil {
					t.Error(err)
				}
			}
		case method == http.MethodGet && patches > 0:
			if gets++; gets == 2 {
				if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil {
					t.Error(err)
				}
				restored := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{appLabel: name}}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "p7070", Port: 7070}}}}
				var err error
				if made, err = services.Create(ctx, restored, metav1.CreateOptions{}); err != nil {
					t.Error(err)
				}
			}
		}
	}, "/services/web")
	changed := changedPort(name)
	err := b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {})
	if made == nil {
		t.Fatalf("Deploy: %v; the object wasn't made anew between its read after the conflict and its next", err)
	}
	if err == nil || !strings.Contains(err.Error(), "service/web: ") || !strings.Contains(err.Error(), "the object has been modified") {
		t.Errorf("Deploy over an object of the app made anew after a conflict, before it was read again: %v, want the conflict", err)
	}
	if now, err := services.Get(ctx, "web", metav1.GetOptions{}); err != nil || now.UID != made.UID || len(now.Spec.Ports) != 1 || now.Spec.Ports[0].Port != 7070 {
		t.Errorf("the object that took the name: %v, %+v; want it as it was made", err, now)
	}
}

func TestADeployRefusedByTheClusterAfterAConflictNearItsDeadlineEndsWithTheRefusal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("refusedlate")
	ns := nsFor(name)
	cleared(t, ns)
	createAppNamespace(t, refOf(name))
	claims := admin.CoreV1().PersistentVolumeClaims(ns)
	shared := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data"},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
		},
	}
	if _, err := claims.Create(ctx, shared, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	patches := 0
	var left time.Duration
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/persistentvolumeclaims/"+shared.Name) {
				mu.Lock()
				patches++
				nth := patches
				mu.Unlock()
				at, _ := r.Context().Deadline()
				if nth == 1 {
					if _, err := claims.Patch(ctx, shared.Name, types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/written":"1"}}}`), metav1.PatchOptions{}); err != nil {
						t.Error(err)
					}
					time.Sleep(time.Until(at) - 800*time.Millisecond)
				}
				answer, err := rt.RoundTrip(r)
				if nth == 2 {
					mu.Lock()
					left = time.Until(at)
					mu.Unlock()
				}
				return answer, err
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Containers: []model.Container{{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}}}
	err = b.Deploy(within(t, 5*time.Second), app, func(orchestrator.Progress) {})
	mu.Lock()
	defer mu.Unlock()
	if patches != 2 || left <= 0 || left >= time.Second {
		t.Fatalf("Deploy: %v, after %d writes of the object, the second answered %v before the deadline; want two, the second in its last second", err, patches, left)
	}
	if err == nil || !strings.Contains(err.Error(), "persistentvolumeclaim/"+shared.Name+": ") || !strings.Contains(err.Error(), "immutable") || strings.Contains(err.Error(), "the object has been modified") {
		t.Errorf("Deploy that the cluster refused in its last second, after a conflict: %v, want the cluster's refusal of the claim's change", err)
	}
}

func answer(r *http.Request, code int, kind, body string) *http.Response {
	return &http.Response{
		StatusCode: code, Status: http.StatusText(code), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: http.Header{"Content-Type": []string{kind}}, Body: io.NopCloser(strings.NewReader(body)), Request: r,
	}
}

func TestADeployEndsWithWhatFollowedAConflictAtEachRequestAndBeforeItsLastSecond(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const forbidden = `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the operator may not","reason":"Forbidden","code":403}`
	cases := map[string]struct {
		method   string
		within   time.Duration
		answered func(r *http.Request) (*http.Response, error)
		dropped  bool
		late     bool
		conflict bool
		want     string
	}{
		"a read that got no answer, in its last second": {
			method: http.MethodGet, within: 5 * time.Second, want: "the line is cut",
			answered: func(*http.Request) (*http.Response, error) { return nil, errors.New("the line is cut") },
		},
		"its deadline while it waits to write again": {
			method: http.MethodGet, within: 5 * time.Second, late: true, conflict: true, want: "the object has been modified",
		},
		"a write that the cluster made and whose answer was lost, in its last second": {
			method: http.MethodPatch, within: 5 * time.Second, dropped: true, want: "unexpected EOF",
		},
		"an answer to the read after the conflict, in its last second": {
			method: http.MethodGet, within: 5 * time.Second, want: "the operator may not",
			answered: func(r *http.Request) (*http.Response, error) {
				return answer(r, http.StatusForbidden, "application/json", forbidden), nil
			},
		},
		"an answer that is no status to the next write, in its last second": {
			method: http.MethodPatch, within: 5 * time.Second, want: "service/web: ",
			answered: func(r *http.Request) (*http.Response, error) {
				return answer(r, http.StatusGatewayTimeout, "text/html", "<html>the gateway timed out</html>"), nil
			},
		},
		"no answer to the next write, a minute before its end": {
			method: http.MethodPatch, within: time.Minute, want: "the line is cut",
			answered: func(*http.Request) (*http.Response, error) { return nil, errors.New("the line is cut") },
		},
	}
	for what, c := range cases {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			name := unique("followed")
			deploy(t, deployer(t), withPort(name))
			services := admin.CoreV1().Services(nsFor(name))
			var mu sync.Mutex
			conflicted, followed := false, false
			config := rest.CopyConfig(adminConfig)
			config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
				return roundTripper(func(r *http.Request) (*http.Response, error) {
					if !strings.HasSuffix(r.URL.Path, "/services/web") {
						return rt.RoundTrip(r)
					}
					mu.Lock()
					first := r.Method == http.MethodPatch && !conflicted
					follows := conflicted && !followed && r.Method == c.method
					conflicted, followed = conflicted || first, followed || follows
					mu.Unlock()
					switch {
					case first:
						if _, err := services.Patch(ctx, "web", types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/written":"1"}}}`), metav1.PatchOptions{}); err != nil {
							t.Error(err)
						}
						if at, _ := r.Context().Deadline(); c.within < time.Minute {
							time.Sleep(time.Until(at) - 800*time.Millisecond)
						}
					case follows && c.late:
						at, _ := r.Context().Deadline()
						time.Sleep(time.Until(at) - 50*time.Millisecond)
					case follows && c.dropped:
						if answered, err := rt.RoundTrip(r); err != nil || answered.StatusCode != http.StatusOK {
							t.Errorf("the write whose answer is lost: %v, %+v", err, answered)
						} else {
							answered.Body.Close()
						}
						return nil, io.ErrUnexpectedEOF
					case follows:
						return c.answered(r)
					}
					return rt.RoundTrip(r)
				})
			})
			b, err := k3s.New(config)
			if err != nil {
				t.Fatal(err)
			}
			changed := changedPort(name)
			started := time.Now()
			err = b.Deploy(within(t, c.within), changed, func(orchestrator.Progress) {})
			mu.Lock()
			defer mu.Unlock()
			if !followed || !c.late && time.Since(started) >= c.within {
				t.Fatalf("Deploy: %v, after %v of %v, with the request after the conflict reached: %t", err, time.Since(started), c.within, followed)
			}
			if err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "the object has been modified") != c.conflict {
				t.Errorf("Deploy: %v, want %q, and the conflict: %t", err, c.want, c.conflict)
			}
			wantPorts := map[bool][]int32{false: {8080}, true: {8080, 9090}}[c.dropped]
			now, err := services.Get(ctx, "web", metav1.GetOptions{})
			var gotPorts []int32
			if err == nil {
				for _, p := range now.Spec.Ports {
					gotPorts = append(gotPorts, p.Port)
				}
				slices.Sort(gotPorts)
			}
			if err != nil || !slices.Equal(gotPorts, wantPorts) {
				t.Errorf("the object after the failed deploy: %v, with %+v; want ports %v", err, now.Spec.Ports, wantPorts)
			}
		})
	}
}

func TestSequencesOfAnothersWritesBesideADeploysNeverHaveItWriteWhatWasMadeAfterAConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(3, 29))
	t.Logf("the generator's seed is 3, 29")
	for sequence := range 16 {
		name := unique("besides")
		deploy(t, deployer(t), withPort(name))
		services := admin.CoreV1().Services(nsFor(name))
		var mu sync.Mutex
		conflicted := false
		after := map[types.UID]string{}
		var did []string
		acts := 0
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if !strings.HasSuffix(r.URL.Path, "/services/web") {
					return rt.RoundTrip(r)
				}
				mu.Lock()
				if acts < 6 {
					switch act := rng.IntN(5); act {
					case 0:
						acts++
						did = append(did, "changed before a "+r.Method)
						before, getErr := services.Get(ctx, "web", metav1.GetOptions{})
						body := fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, acts)
						if patched, err := services.Patch(ctx, "web", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
							t.Error(err)
						} else if err == nil && getErr == nil {
							if wantRV, tracked := after[patched.UID]; tracked && before.UID == patched.UID && before.ResourceVersion == wantRV {
								after[patched.UID] = patched.ResourceVersion
							}
						}
					case 1:
						acts++
						did = append(did, "deleted before a "+r.Method)
						if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
							t.Error(err)
						}
					case 2, 3:
						acts++
						labels := map[string]string{appLabel: name}
						if act == 3 {
							labels = nil
						}
						did = append(did, fmt.Sprintf("made anew with the labels %v before a %s", labels, r.Method))
						if err := services.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
							t.Error(err)
						}
						made, err := services.Create(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: labels}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "theirs", Port: 9090, TargetPort: intstr.FromInt32(7070)}}}}, metav1.CreateOptions{})
						if err != nil {
							t.Error(err)
						} else if conflicted {
							after[made.UID] = made.ResourceVersion
						}
					}
				}
				mu.Unlock()
				answered, err := rt.RoundTrip(r)
				if err == nil && r.Method == http.MethodPatch && answered.StatusCode == http.StatusConflict {
					mu.Lock()
					conflicted = true
					mu.Unlock()
				}
				return answered, err
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		changed := changedPort(name)
		err = b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {})
		mu.Lock()
		now, read := services.Get(ctx, "web", metav1.GetOptions{})
		switch version, made := after[now.UID]; {
		case read != nil && !apierrors.IsNotFound(read):
			t.Fatal(read)
		case read == nil && made && now.ResourceVersion != version:
			t.Errorf("sequence %d, %q: Deploy: %v; the object made after a conflict was written: %+v", sequence, did, err, now)
		case err == nil && (read != nil || len(now.Spec.Ports) != 1 || now.Spec.Ports[0].Port != 9090 || now.Spec.Ports[0].Name != "p9090" || now.Spec.Ports[0].TargetPort != intstr.FromString("app") || now.Labels[appLabel] != name):
			t.Errorf("sequence %d, %q: Deploy succeeded and the object isn't the app's as applied: %v, %+v", sequence, did, read, now)
		}
		mu.Unlock()
	}
}

func beforeTheDelete(t *testing.T, name string, do func()) *k3s.Backend {
	t.Helper()
	config := rest.CopyConfig(adminConfig)
	done := false
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/namespaces/"+name) && !done {
				done = true
				do()
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func untilGone(t *testing.T, name string) {
	t.Helper()
	for start := time.Now(); time.Since(start) < time.Minute; time.Sleep(5 * time.Millisecond) {
		if _, err := admin.CoreV1().Namespaces().Get(context.Background(), name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
			return
		}
	}
	t.Fatalf("the namespace %s is still there a minute on", name)
}

func TestARemovalLeavesANamespaceMadeAnewSinceItReadItsOwn(t *testing.T) {
	t.Parallel()
	t.Run("before the delete", func(t *testing.T) {
		name := unique("replaced")
		ns := nsFor(name)
		cleared(t, ns)
		createApp(t, refOf(name))
		b := beforeTheDelete(t, ns, func() {
			if err := admin.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
			untilGone(t, ns)
			createApp(t, refOf(name))
		})
		if err := b.Remove(within(t, 2*time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Remove of one gone and made anew before its delete: %v", err)
		}
		if terminating(t, ns) {
			t.Error("the namespace made anew is being deleted")
		}
	})
	t.Run("while it waits", func(t *testing.T) {
		name := unique("anew")
		ns := nsFor(name)
		deploy(t, deployer(t), shop(name))
		release := held(t, name)
		done := remove(t, deployer(t), name)
		blocked(t, done, 3*time.Second, "with an object of the app still there")
		release()
		untilGone(t, ns)
		createApp(t, refOf(name))
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Remove: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("the removal still waits 20 seconds after its namespace was gone and one was made anew")
		}
		if terminating(t, ns) {
			t.Error("the namespace made anew is being deleted")
		}
	})
}

func TestARemovalHeldByAnAPIThatDoesntAnswerTellsWhatTheClusterSaysOfIt(t *testing.T) {
	b := deployer(t)
	name := unique("stuck")
	ns := nsFor(name)
	cleared(t, ns)
	createApp(t, refOf(name))
	service := []byte(`{"apiVersion":"apiregistration.k8s.io/v1","kind":"APIService","metadata":{"name":"v1.unanswered.example.test"},"spec":{"group":"unanswered.example.test","version":"v1","groupPriorityMinimum":100,"versionPriority":100,"insecureSkipTLSVerify":true,"service":{"name":"none","namespace":"default"}}}`)
	client := admin.CoreV1().RESTClient()
	if err := client.Post().AbsPath("/apis/apiregistration.k8s.io/v1/apiservices").Body(service).Do(context.Background()).Error(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client.Delete().AbsPath("/apis/apiregistration.k8s.io/v1/apiservices/v1.unanswered.example.test").Do(context.Background())
	})
	var mu sync.Mutex
	var states []string
	err := b.Remove(within(t, 12*time.Second), refOf(name), func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		if p.Item == "" && p.State != "" {
			states = append(states, p.State)
		}
	})
	mu.Lock()
	defer mu.Unlock()
	want := "removing " + name + ": it is still there: "
	if err == nil || !strings.HasPrefix(err.Error(), want) || !strings.Contains(err.Error(), "unanswered.example.test") {
		t.Errorf("Remove: %v, want %q and then what the cluster says holds the namespace, with the API unanswered.example.test", err, want)
	}
	if len(states) == 0 || !strings.HasPrefix(states[len(states)-1], "discovery failed for unanswered.example.test/v1") {
		t.Errorf("the removal told the states %q, want the last to start with the API whose discovery failed, unanswered.example.test/v1", states)
	}
}

func TestANamespaceOfTheClustersOwnThatCarriesAnAppsLabelsIsNoApp(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	env := unique("own")
	ref := model.AppRef{Project: "kube", Environment: env, Name: "web"}
	ns := nsOf(ref)
	cleared(t, ns)
	createApp(t, ref)
	var told []orchestrator.Progress
	if err := b.Remove(within(t, time.Minute), ref, func(p orchestrator.Progress) { told = append(told, p) }); !errors.Is(err, orchestrator.ErrNoApp) || len(told) != 0 {
		t.Errorf("Remove of the app recorded in %s: %v, after it told %+v; want ErrNoApp and nothing told", ns, err, told)
	}
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range apps {
		if a.Ref() == ref {
			t.Errorf("Apps lists %s, recorded in a namespace of the cluster's own", a.Ref())
		}
	}
	if terminating(t, ns) {
		t.Errorf("the namespace %s is being deleted", ns)
	}
	namespaces := admin.CoreV1().Namespaces()
	if _, err := namespaces.Get(context.Background(), "cert-manager", metav1.GetOptions{}); apierrors.IsNotFound(err) {
		createNamespace(t, "cert-manager")
	}
	if _, err := namespaces.Patch(context.Background(), "cert-manager", types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/project":"cert","moostack.dev/environment":"manager","moostack.dev/app":"web"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		namespaces.Patch(context.Background(), "cert-manager", types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/project":null,"moostack.dev/environment":null,"moostack.dev/app":null}}}`), metav1.PatchOptions{})
	})
	if _, err := namespaces.Patch(context.Background(), "moostack-system", types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/project":"moostack","moostack.dev/environment":"system","moostack.dev/app":"web"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		namespaces.Patch(context.Background(), "moostack-system", types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/project":null,"moostack.dev/environment":null,"moostack.dev/app":null}}}`), metav1.PatchOptions{})
	})
	sysRef := model.AppRef{Project: "moostack", Environment: "system", Name: unique("sys")}
	sysNS := nsOf(sysRef)
	cleared(t, sysNS)
	createApp(t, sysRef)
	if listed, err := b.Environments(within(t, time.Minute)); err != nil ||
		slices.Contains(listed, model.EnvironmentRef{Project: "cert", Name: "manager"}) ||
		slices.Contains(listed, model.EnvironmentRef{Project: "kube", Name: env}) ||
		slices.Contains(listed, model.EnvironmentRef{Project: "moostack", Name: "system"}) {
		t.Errorf("Environments lists a cluster-owned namespace (%s, %s, cert-manager, or moostack-system): %v, %v", ns, sysNS, listed, err)
	}
	for _, r := range []model.AppRef{ref, sysRef} {
		if err := b.Remove(within(t, time.Minute), r, func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Remove(%s): %v, want ErrNoApp", r, err)
		}
		for _, read := range []func() error{
			func() error { return b.Logs(within(t, time.Minute), r, orchestrator.LogOptions{Tail: 1}, io.Discard) },
			func() error {
				return b.Certificate(within(t, time.Minute), r, []string{"web.example.test"}, func(orchestrator.Progress) {})
			},
			func() error {
				return b.Exec(within(t, time.Minute), r, orchestrator.ExecOptions{Command: []string{"true"}})
			},
		} {
			if err := read(); !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("the logs or the certificate of the app recorded in %s: %v, want ErrNoApp", nsOf(r), err)
			}
		}
	}
}

func TestDeployAppliesNetworkPolicyBeforeWorkloadsAndRecordsIt(t *testing.T) {
	name := unique("netpol")
	ns := nsFor(name)
	cleared(t, ns)

	n1 := unique("npnode1")
	n2 := unique("npnode2")
	registers(t, n1, "10.0.9.10", "198.51.100.20")
	registers(t, n2, "10.0.9.11")
	t.Cleanup(func() {
		admin.CoreV1().Nodes().Delete(context.Background(), n1, metav1.DeleteOptions{})
		admin.CoreV1().Nodes().Delete(context.Background(), n2, metav1.DeleteOptions{})
	})

	var mu sync.Mutex
	var applied []string
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if (r.Method == http.MethodPost || r.Method == http.MethodPatch) && strings.Contains(r.URL.Path, "/namespaces/"+ns+"/") {
				mu.Lock()
				applied = append(applied, r.Method+" "+r.URL.Path)
				mu.Unlock()
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	app := model.App{
		Project:     projectOf(name),
		Environment: environmentOf(name),
		Name:        name,
		Containers:  []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
		Cron:        []model.Cron{{Name: "nightly", Image: "example.test/cron:1", Schedule: "0 3 * * *"}},
	}
	kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}

	npIdx, depIdx, cronIdx := -1, -1, -1
	for i, call := range applied {
		switch {
		case npIdx < 0 && strings.Contains(call, "/networkpolicies"):
			npIdx = i
		case depIdx < 0 && strings.Contains(call, "/deployments"):
			depIdx = i
		case cronIdx < 0 && strings.Contains(call, "/cronjobs"):
			cronIdx = i
		}
	}
	if npIdx < 0 || depIdx < 0 || cronIdx < 0 || npIdx >= depIdx || npIdx >= cronIdx {
		t.Fatalf("apply order violated (np=%d, deploy=%d, cron=%d):\n%s", npIdx, depIdx, cronIdx, strings.Join(applied, "\n"))
	}

	cm, err := admin.CoreV1().ConfigMaps(ns).Get(context.Background(), k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading record: %v", err)
	}
	if want := "NetworkPolicy.networking.k8s.io/app-default"; !slices.Contains(strings.Split(cm.Data["objects"], "\n"), want) {
		t.Errorf("record objects %q lacks %s", cm.Data["objects"], want)
	}

	readExcept := func() []string {
		t.Helper()
		np, err := admin.NetworkingV1().NetworkPolicies(ns).Get(context.Background(), "app-default", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("reading NetworkPolicy: %v", err)
		}
		if np.Labels[appLabel] != name {
			t.Errorf("NetworkPolicy label = %v, want %s=%s", np.Labels, appLabel, name)
		}
		if len(np.Spec.Ingress) != 2 || len(np.Spec.Egress) != 3 {
			t.Errorf("NetworkPolicy rules = %d ingress / %d egress, want 2 / 3", len(np.Spec.Ingress), len(np.Spec.Egress))
		}
		for _, e := range np.Spec.Egress {
			for _, to := range e.To {
				if to.IPBlock != nil {
					return to.IPBlock.Except
				}
			}
		}
		t.Fatalf("NetworkPolicy lacks ipBlock egress rule")
		return nil
	}
	except := readExcept()
	for _, want := range []string{"10.42.0.0/16", "10.43.0.0/16", "169.254.0.0/16", "10.0.9.10/32", "10.0.9.11/32", "198.51.100.20/32"} {
		if !slices.Contains(except, want) {
			t.Errorf("NetworkPolicy except %v missing %s", except, want)
		}
	}

	if err := admin.CoreV1().Nodes().Delete(context.Background(), n2, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("redeploy after node delete: %v", err)
	}
	except = readExcept()
	if slices.Contains(except, "10.0.9.11/32") || !slices.Contains(except, "10.0.9.10/32") {
		t.Errorf("after node removal + redeploy, except = %v, want 10.0.9.10/32 kept and 10.0.9.11/32 removed", except)
	}

	dep, err := admin.AppsV1().Deployments(ns).Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if dep.Spec.Template.Spec.AutomountServiceAccountToken == nil || *dep.Spec.Template.Spec.AutomountServiceAccountToken {
		t.Errorf("Deployment automountServiceAccountToken = %v, want false", dep.Spec.Template.Spec.AutomountServiceAccountToken)
	}
	cj, err := admin.BatchV1().CronJobs(ns).Get(context.Background(), "nightly", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cj.Spec.JobTemplate.Spec.Template.Spec.AutomountServiceAccountToken == nil || *cj.Spec.JobTemplate.Spec.Template.Spec.AutomountServiceAccountToken {
		t.Errorf("CronJob automountServiceAccountToken = %v, want false", cj.Spec.JobTemplate.Spec.Template.Spec.AutomountServiceAccountToken)
	}
}

func TestDeployAbortsBeforeWorkloadsOnNetworkPolicyFailureAndNodesListError(t *testing.T) {
	t.Parallel()
	for name, failPath := range map[string]string{
		"networkpolicy apply fails": "/networkpolicies/",
		"nodes list fails":          "/api/v1/nodes",
	} {
		t.Run(name, func(t *testing.T) {
			appName := unique("npabort")
			ns := nsFor(appName)
			cleared(t, ns)
			config := rest.CopyConfig(adminConfig)
			config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
				return roundTripper(func(r *http.Request) (*http.Response, error) {
					if strings.Contains(r.URL.Path, failPath) && (failPath == "/api/v1/nodes" || r.Method == http.MethodPatch || r.Method == http.MethodPost) {
						return &http.Response{
							StatusCode: http.StatusInternalServerError,
							Header:     http.Header{"Content-Type": {"application/json"}},
							Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","apiVersion":"v1","status":"Failure","message":"injected failure","code":500}`)),
						}, nil
					}
					return rt.RoundTrip(r)
				})
			})
			b, err := k3s.New(config)
			if err != nil {
				t.Fatal(err)
			}
			app := model.App{
				Project:     projectOf(appName),
				Environment: environmentOf(appName),
				Name:        appName,
				Containers:  []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
				Cron:        []model.Cron{{Name: "nightly", Image: "example.test/cron:1", Schedule: "0 3 * * *"}},
			}
			if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err == nil {
				t.Fatalf("Deploy succeeded despite injected %s failure", name)
			}
			deps, err := admin.AppsV1().Deployments(ns).List(context.Background(), metav1.ListOptions{})
			if err == nil && len(deps.Items) != 0 {
				t.Errorf("Deploy created Deployment(s) %v after %s", deps.Items, name)
			}
			cjs, err := admin.BatchV1().CronJobs(ns).List(context.Background(), metav1.ListOptions{})
			if err == nil && len(cjs.Items) != 0 {
				t.Errorf("Deploy created CronJob(s) %v after %s", cjs.Items, name)
			}
		})
	}
}

func TestARemovalWhoseDeleteIsRefusedAsAConflictWithItsNamespaceStillThereFails(t *testing.T) {
	t.Parallel()
	name := unique("refused")
	ns := nsFor(name)
	cleared(t, ns)
	createApp(t, refOf(name))
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodDelete {
				return rt.RoundTrip(r)
			}
			body := `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"admission webhook \"keeper.example.test\" denied the request: kept","reason":"Conflict","code":409}`
			return &http.Response{StatusCode: http.StatusConflict, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	err = b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {})
	if want := "removing " + name + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || !strings.Contains(err.Error(), "keeper.example.test") {
		t.Errorf("Remove whose delete a webhook refused as a conflict: %v, want %q and then the refusal", err, want)
	}
	if terminating(t, ns) {
		t.Error("the namespace is being deleted")
	}
}

func TestARemovalWhoseNamespaceHasAFinalizerOfItsOwnSaysSo(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("ownfinalizer")
	ns := nsFor(name)
	cleared(t, ns)
	createApp(t, refOf(name))
	namespaces := admin.CoreV1().Namespaces()
	if _, err := namespaces.Patch(context.Background(), ns, types.MergePatchType, []byte(`{"metadata":{"finalizers":["example.test/kept"]}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		namespaces.Patch(context.Background(), ns, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	err := b.Remove(within(t, 4*time.Second), refOf(name), func(orchestrator.Progress) {})
	if want := "removing " + name + ": it is still there: its finalizer example.test/kept"; err == nil || err.Error() != want {
		t.Errorf("Remove: %v, want %q", err, want)
	}
}

func TestARemovalDeletesItsNamespaceOnlyAsItReadItAndTakesNoRefusalForGone(t *testing.T) {
	t.Parallel()
	t.Run("the labels taken off before the delete", func(t *testing.T) {
		name := unique("unlabelled")
		ns := nsFor(name)
		cleared(t, ns)
		createApp(t, refOf(name))
		b := beforeTheDelete(t, ns, func() {
			patch := []byte(`{"metadata":{"labels":{"moostack.dev/project":null,"moostack.dev/environment":null,"moostack.dev/app":null}}}`)
			if _, err := admin.CoreV1().Namespaces().Patch(context.Background(), ns, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		})
		var told []orchestrator.Progress
		if err := b.Remove(within(t, time.Minute), refOf(name), func(p orchestrator.Progress) { told = append(told, p) }); !errors.Is(err, orchestrator.ErrNoApp) || len(told) != 0 {
			t.Errorf("Remove of a namespace whose labels were taken off before its delete: %v, after it told %+v; want ErrNoApp and nothing told", err, told)
		}
		if terminating(t, ns) {
			t.Error("the namespace without the labels is being deleted")
		}
	})
	t.Run("the namespace changed otherwise before the delete", func(t *testing.T) {
		name := unique("annotated")
		ns := nsFor(name)
		cleared(t, ns)
		createApp(t, refOf(name))
		b := beforeTheDelete(t, ns, func() {
			if _, err := admin.CoreV1().Namespaces().Patch(context.Background(), ns, types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/note":"changed"}}}`), metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		})
		if err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Remove of a namespace annotated before its delete: %v", err)
		}
		gone(t, name)
	})
	t.Run("the namespace changed before every delete", func(t *testing.T) {
		name := unique("restless")
		ns := nsFor(name)
		cleared(t, ns)
		createApp(t, refOf(name))
		deletes := 0
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodDelete {
					deletes++
					patch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{"example.test/note":"%d"}}}`, deletes))
					if _, err := admin.CoreV1().Namespaces().Patch(context.Background(), ns, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
						t.Error(err)
					}
				}
				return rt.RoundTrip(r)
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		var told []orchestrator.Progress
		err = b.Remove(within(t, time.Minute), refOf(name), func(p orchestrator.Progress) { told = append(told, p) })
		if want := "removing " + name + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || deletes != 5 || !slices.Equal(told, []orchestrator.Progress{{Step: orchestrator.Removing}}) {
			t.Errorf("Remove of a namespace changed before every delete: %v, after %d deletes and telling %+v; want %q and the refusal after 5, and its step alone told", err, deletes, told, want)
		}
		if terminating(t, ns) {
			t.Error("the namespace is being deleted")
		}
	})
	t.Run("a delete refused by a webhook as not found, with the namespace there", func(t *testing.T) {
		name := unique("notfound")
		ns := nsFor(name)
		cleared(t, ns)
		createApp(t, refOf(name))
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodDelete {
					return rt.RoundTrip(r)
				}
				body := `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"admission webhook \"keeper.example.test\" denied the request: kept","reason":"NotFound","code":404}`
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		var told []orchestrator.Progress
		err = b.Remove(within(t, time.Minute), refOf(name), func(p orchestrator.Progress) { told = append(told, p) })
		if want := "removing " + name + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || !strings.Contains(err.Error(), "keeper.example.test") || !slices.Equal(told, []orchestrator.Progress{{Step: orchestrator.Removing}}) {
			t.Errorf("Remove whose delete was refused as not found: %v, after it told %+v; want %q, then the refusal, and its step alone told", err, told, want)
		}
		if terminating(t, ns) {
			t.Error("the namespace is being deleted")
		}
	})
}

func TestARemovalResumesAfterTheRecordIsGoneWhileItsNamespaceTerminates(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("resume")
	ns := nsFor(name)
	deploy(t, b, shop(name))
	release := held(t, name)
	if err := b.Remove(within(t, 4*time.Second), refOf(name), func(orchestrator.Progress) {}); err == nil {
		t.Fatal("Remove succeeded with Service held")
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if _, err := admin.CoreV1().ConfigMaps(ns).Get(context.Background(), k3s.RecordOf(name), metav1.GetOptions{}); apierrors.IsNotFound(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Kubernetes did not delete the app record ConfigMap while the namespace terminated")
		}
	}
	if _, ok := appNamed(t, b, name); !ok {
		t.Errorf("Apps lacks %s while its namespace is terminating after its record was deleted", name)
	}
	if envs, err := b.Environments(within(t, time.Minute)); err != nil || !slices.Contains(envs, model.EnvironmentRef{Project: projectOf(name), Name: environmentOf(name)}) {
		t.Errorf("Environments lacks %s/%s while its namespace is terminating: %v, %v", projectOf(name), environmentOf(name), envs, err)
	}
	again := remove(t, b, name)
	blocked(t, again, 2*time.Second, "with Service still held")
	release()
	if err := returned(t, again); err != nil {
		t.Fatalf("Remove retry after record deleted: %v", err)
	}
	gone(t, name)
}

func TestMultipleRoutesAndPathsApplyReorderDropWaitCertificatesAndRemoveCleanly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("mhost")
	ns := nsFor(name)
	cleared(t, ns)
	b := deployer(t)
	h1, h2, h3 := "a."+name+".example.test", "b."+name+".example.test", "c."+name+".example.test"
	app := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
		Containers: []model.Container{
			{
				Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1,
				Healthcheck: &model.Healthcheck{Path: "/up", Host: h2},
			},
			{Name: "api", Image: "example.test/api:1", Port: 8080, Replicas: 1},
		},
		Routes: []model.Route{
			{Name: "site1", Host: h1, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "site2", Host: h2, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "web", DefaultHost: true, Paths: []model.RoutePath{
				{Path: "/api", Container: "api"},
				{Path: "/", Container: "web"},
			}},
		},
	}
	kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy multi-route app: %v", err)
	}
	hDef := name + "-web.c1.example.test"
	if got, want := hostsOf(t, b, name), []string{h1, h2, hDef}; !slices.Equal(got, want) {
		t.Fatalf("Apps hosts = %v, want %v", got, want)
	}
	ing1, err := admin.NetworkingV1().Ingresses(ns).Get(ctx, "site1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get site1 ingress: %v", err)
	}
	s1, s2, s3 := k3s.TLSSecret("site1", h1), k3s.TLSSecret("site2", h2), k3s.TLSSecret("site3", h3)
	sDef := "tls-web-default"
	if len(ing1.Spec.TLS) != 1 || ing1.Spec.TLS[0].SecretName != s1 || ing1.Labels["moostack.dev/route"] != "site1" || ing1.Labels["moostack.dev/container"] != "" {
		t.Fatalf("site1 ingress = labels:%v tls:%+v", ing1.Labels, ing1.Spec.TLS)
	}
	ingDef, err := admin.NetworkingV1().Ingresses(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get web ingress: %v", err)
	}
	if paths := ingDef.Spec.Rules[0].HTTP.Paths; len(paths) != 2 || paths[0].Path != "/" || paths[0].Backend.Service.Name != "web" || paths[1].Path != "/api" || paths[1].Backend.Service.Name != "api" {
		t.Fatalf("web paths = %+v, want [/ -> web, /api -> api]", paths)
	}
	secrets := admin.CoreV1().Secrets(ns)
	for _, s := range []string{s1, s2, sDef} {
		if _, err := secrets.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name: s, Annotations: map[string]string{"cert-manager.io/certificate-name": s},
		}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	app.Routes = []model.Route{
		{Name: "site2", Host: h2, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		{Name: "site3", Host: h3, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}, {Path: "/api", Container: "api"}}},
	}
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy dropping site1: %v", err)
	}
	if _, err := secrets.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: s3, Annotations: map[string]string{"cert-manager.io/certificate-name": s3},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := secrets.Patch(ctx, s1, types.MergePatchType, []byte(`{"metadata":{"finalizers":["example.test/held"]}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		secrets.Patch(ctx, s1, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	if err := secrets.Delete(ctx, s1, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	app.Routes = []model.Route{
		{Name: "site2", Host: h2, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		{Name: "api", Host: h3, Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
		{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Fatalf("CheckOnCluster while dropped-route secret is terminating: %v", err)
	}
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy moving h3 while dropped-route secret is terminating: %v", err)
	}
	if _, err := secrets.Patch(ctx, s1, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	s3Api := k3s.TLSSecret("api", h3)
	if _, err := secrets.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: s3Api, Annotations: map[string]string{"cert-manager.io/certificate-name": s3Api},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove multi-route app: %v", err)
	}
	gone(t, name)
}

func TestCronOnlyAndMixedTransitionLifecycleOnLiveCluster(t *testing.T) {
	t.Parallel()
	b, name := deployer(t), unique("cronlife")
	ns := nsFor(name)
	ctx := within(t, 2*time.Minute)

	cronOnly := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name,
		Cron: []model.Cron{
			{Name: "zeta", Image: "example.test/zeta:1", Schedule: "0 4 * * *", Volumes: []model.Volume{{Name: "backups", Path: "/backups"}}},
			{Name: "alpha", Image: "example.test/alpha:1", Schedule: "0 3 * * *", Command: []string{"run"}, Env: map[string]model.Value{"TOKEN": {Value: "s3cr3t", Secret: true}}},
		},
	}
	var steps []orchestrator.Step
	if err := b.Deploy(ctx, cronOnly, starts(&steps)); err != nil {
		t.Fatalf("Deploy(cronOnly): %v", err)
	}
	if !slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("Deploy(cronOnly) steps = %v, want WaitingForReady", steps)
	}
	jobs, err := admin.BatchV1().Jobs(ns).List(ctx, metav1.ListOptions{})
	if err != nil || len(jobs.Items) != 0 {
		t.Errorf("Jobs after Deploy(cronOnly) = %d, %v; want 0", len(jobs.Items), err)
	}
	findApp := func() model.AppState {
		t.Helper()
		apps, err := b.Apps(ctx)
		if err != nil {
			t.Fatalf("Apps: %v", err)
		}
		for _, a := range apps {
			if a.Ref() == cronOnly.Ref() {
				return a
			}
		}
		t.Fatalf("app %s not found in Apps: %+v", name, apps)
		return model.AppState{}
	}
	st := findApp()
	if st.Want != 0 || st.Ready != 0 || len(st.Containers) != 0 || !slices.Equal(st.Cron, []string{"alpha", "zeta"}) || !slices.Equal(st.Volumes, []string{"backups"}) {
		t.Errorf("Apps(cronOnly) = %+v", st)
	}
	if imgs := slices.Sorted(slices.Values(st.Images)); !slices.Equal(imgs, []string{"example.test/alpha:1", "example.test/zeta:1"}) {
		t.Errorf("Apps(cronOnly).Images = %q", st.Images)
	}
	if err := b.Logs(ctx, cronOnly.Ref(), orchestrator.LogOptions{}, io.Discard); !errors.Is(err, orchestrator.ErrNoReplicas) {
		t.Errorf("Logs(cronOnly) = %v, want ErrNoReplicas", err)
	}
	cronSecName := k3s.CronSecretOf(name, "alpha", cronOnly.Cron[1].Env)
	sec, err := admin.CoreV1().Secrets(ns).Get(ctx, cronSecName, metav1.GetOptions{})
	if err != nil || sec.Immutable == nil || !*sec.Immutable || string(sec.Data["TOKEN"]) != "s3cr3t" || len(sec.Data) != 1 {
		t.Errorf("Secret(cronOnly) = %v, immutable=%v, data=%q, want TOKEN=s3cr3t", err, sec.Immutable, sec.Data)
	}

	mixed := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
		Containers: []model.Container{{
			Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1,
			Env:     map[string]model.Value{"KEY1": {Value: "v1", Secret: true}},
			Volumes: []model.Volume{{Name: "backups", Path: "/backups"}},
		}},
		Cron:   []model.Cron{{Name: "alpha", Image: "example.test/alpha:1", Schedule: "0 3 * * *"}},
		Routes: []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	deploy(t, b, mixed)
	st = findApp()
	if st.Want != 1 || !slices.Equal(st.Containers, []string{"web"}) || !slices.Equal(st.Cron, []string{"alpha"}) || !slices.Equal(st.Volumes, []string{"backups"}) {
		t.Errorf("Apps(mixed) = %+v", st)
	}
	if _, err := admin.CoreV1().Secrets(ns).Get(ctx, cronSecName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("old cron Secret %s after transition = %v, want NotFound", cronSecName, err)
	}
	webSecName := k3s.ContainerSecretOf(name, "web", mixed.Containers[0].Env)
	sec, err = admin.CoreV1().Secrets(ns).Get(ctx, webSecName, metav1.GetOptions{})
	if err != nil || sec.Immutable == nil || !*sec.Immutable || string(sec.Data["KEY1"]) != "v1" || len(sec.Data) != 1 {
		t.Errorf("Secret(mixed) = %v, immutable=%v, data=%q, want only KEY1=v1", err, sec.Immutable, sec.Data)
	}
	dep, err := admin.AppsV1().Deployments(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil || len(dep.Spec.Template.Annotations) != 0 {
		t.Errorf("Deployment(mixed) annotations = %v, %v, want none", err, dep.Spec.Template.Annotations)
	}
	if ref := dep.Spec.Template.Spec.Containers[0].Env[0].ValueFrom.SecretKeyRef; ref.Name != webSecName || ref.Key != "KEY1" {
		t.Errorf("Deployment(mixed) secretKeyRef = %+v, want %s/KEY1", ref, webSecName)
	}

	mixedNoSec := mixed
	mixedNoSec.Containers = []model.Container{{
		Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1,
		Volumes: []model.Volume{{Name: "backups", Path: "/backups"}},
	}}
	deploy(t, b, mixedNoSec)
	if _, err := admin.CoreV1().Secrets(ns).Get(ctx, webSecName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("Secret after dropping all secrets = %v, want NotFound", err)
	}
	dep, err = admin.AppsV1().Deployments(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil || len(dep.Spec.Template.Annotations) != 0 {
		t.Errorf("Deployment after dropping all secrets has annotations: %v, %v", err, dep.Spec.Template.Annotations)
	}

	mixedEmptySec := mixed
	mixedEmptySec.Containers = []model.Container{{
		Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1,
		Env:     map[string]model.Value{"EMPTY": {Value: "", Secret: true}},
		Volumes: []model.Volume{{Name: "backups", Path: "/backups"}},
	}}
	deploy(t, b, mixedEmptySec)
	emptySecName := k3s.ContainerSecretOf(name, "web", mixedEmptySec.Containers[0].Env)
	sec, err = admin.CoreV1().Secrets(ns).Get(ctx, emptySecName, metav1.GetOptions{})
	if err != nil || sec.Immutable == nil || !*sec.Immutable || len(sec.Data) != 1 || string(sec.Data["EMPTY"]) != "" {
		t.Errorf("Secret(empty value) = %v, immutable=%v, data=%q, want EMPTY=''", err, sec.Immutable, sec.Data)
	}

	backToCron := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name,
		Cron: []model.Cron{{Name: "alpha", Image: "example.test/alpha:1", Schedule: "0 3 * * *"}},
	}
	if err := b.Deploy(ctx, backToCron, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy(mixed -> cronOnly): %v", err)
	}
	if _, err := admin.CoreV1().Secrets(ns).Get(ctx, emptySecName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("Secret after mixed -> cronOnly (no secrets) = %v, want NotFound", err)
	}
	st = findApp()
	if st.Want != 0 || st.Ready != 0 || len(st.Containers) != 0 || !slices.Equal(st.Cron, []string{"alpha"}) || !slices.Equal(st.Volumes, []string{"backups"}) || len(st.Hosts) != 0 {
		t.Errorf("Apps(mixed -> cronOnly) = %+v", st)
	}
	cm, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, "app-state", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get record: %v", err)
	}
	if cm.Labels["moostack.dev/default-hosts"] != "" || cm.Data["default-hosts"] != "" {
		t.Errorf("record still has default-hosts after mixed -> cronOnly: labels=%v data=%v", cm.Labels, cm.Data)
	}

	if err := b.Remove(ctx, cronOnly.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove(cronOnly): %v", err)
	}
	gone(t, name)
}

func TestRedeployRepairsAppsOwnCorruptedDefaultHostsRecord(t *testing.T) {
	b := deployer(t)
	ctx := within(t, 2*time.Minute)
	name := unique("repair")
	other := unique("other")
	shop := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	t.Cleanup(func() {
		_ = b.Remove(context.Background(), shop.Ref(), func(orchestrator.Progress) {})
	})
	deploy(t, b, shop)

	ns := nsFor(name)
	if _, err := admin.CoreV1().ConfigMaps(ns).Patch(ctx, k3s.RecordOf(name), types.MergePatchType, []byte(`{"data":{"default-hosts":"{not-json"}}`), metav1.PatchOptions{}); err != nil {
		t.Fatalf("corrupting %s record: %v", name, err)
	}

	otherApp := model.App{
		Project: projectOf(other), Environment: environmentOf(other), Name: other, Domain: "c1.example.test",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	if err := b.CheckOnCluster(ctx, otherApp); err == nil || !strings.Contains(err.Error(), "reading the default hosts of "+shop.Ref().String()) {
		t.Errorf("CheckOnCluster(otherApp) with corrupted %s record = %v, want error naming %s", name, err, shop.Ref())
	}
	if err := b.ServeDefaultHostsUnder(ctx, "c2.example.test"); err == nil || !strings.Contains(err.Error(), "reading the default hosts of "+shop.Ref().String()) {
		t.Errorf("ServeDefaultHostsUnder with corrupted %s record = %v, want error naming %s", name, err, shop.Ref())
	}

	if err := b.CheckOnCluster(ctx, shop); err != nil {
		t.Fatalf("CheckOnCluster(shop) on its own corrupted record: %v", err)
	}
	deploy(t, b, shop)
	cm, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const wantRecord = `[{"route":"site","paths":[{"path":"/","container":"web","port":80}]}]`
	if cm.Data["default-hosts"] != wantRecord {
		t.Errorf("repaired default-hosts = %q, want %q", cm.Data["default-hosts"], wantRecord)
	}
	if err := b.CheckOnCluster(ctx, otherApp); err != nil {
		t.Errorf("CheckOnCluster(otherApp) after repair: %v", err)
	}

	if _, err := admin.CoreV1().ConfigMaps(ns).Patch(ctx, k3s.RecordOf(name), types.MergePatchType, []byte(`{"data":{"default-hosts":"[]"}}`), metav1.PatchOptions{}); err != nil {
		t.Fatalf("corrupting %s record a second time: %v", name, err)
	}
	noDefault := shop
	noDefault.Routes = nil
	deploy(t, b, noDefault)
	cm, err = admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := cm.Labels["moostack.dev/default-hosts"]; got != "" {
		t.Errorf("moostack.dev/default-hosts label after dropping default_host route = %q, want removed", got)
	}
	if err := b.ServeDefaultHostsUnder(ctx, "c2.example.test"); err != nil {
		t.Errorf("ServeDefaultHostsUnder after dropping default_host route: %v", err)
	}
}

func TestCheckOnClusterAndDeployRefuseConsoleHostAndACMEChallengePath(t *testing.T) {
	b := deployer(t)
	ctx := within(t, 2*time.Minute)
	domain := unique("dom") + ".example.test"
	name := unique("claim")

	consoleClaim := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: domain,
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: "site", Host: "console." + domain, Paths: []model.RoutePath{{Path: "/console", Container: "web"}}}},
	}
	wantConsole := "console." + domain + " is a host of the cluster's console already; give another host"
	if err := b.CheckOnCluster(ctx, consoleClaim); err == nil || !strings.Contains(err.Error(), wantConsole) {
		t.Errorf("CheckOnCluster(console.%s) = %v, want %q", domain, err, wantConsole)
	}
	if err := b.Deploy(ctx, consoleClaim, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), wantConsole) {
		t.Errorf("Deploy(console.%s) = %v, want %q", domain, err, wantConsole)
	}

	otherDomainClaim := consoleClaim
	otherDomainClaim.Domain = ""
	if err := b.CheckOnCluster(ctx, otherDomainClaim); err != nil {
		t.Errorf("CheckOnCluster(console host without cluster domain) = %v, want nil", err)
	}
	t.Cleanup(func() {
		_ = b.Remove(context.Background(), otherDomainClaim.Ref(), func(orchestrator.Progress) {})
	})
	deploy(t, b, otherDomainClaim)
	wantReverse := "console." + domain + ", the console's host, is a host of " + otherDomainClaim.Ref().String() + " already"
	if err := b.ServeDefaultHostsUnder(ctx, domain); err == nil || !strings.Contains(err.Error(), wantReverse) {
		t.Errorf("ServeDefaultHostsUnder(%q) while app serves console host = %v, want %q", domain, err, wantReverse)
	}

	acmeClaim := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name,
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: "site", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/.well-known/acme-challenge", Container: "web"}}}},
	}
	if err := b.Check(acmeClaim); err == nil || !strings.Contains(err.Error(), "reserved for certificate validation") {
		t.Errorf("Check(/.well-known/acme-challenge) = %v, want reserved path refusal", err)
	}
}

func TestImmutablePerWorkloadSecretsIdempotentSelectiveRollAndTamperRefusal(t *testing.T) {
	t.Parallel()
	b, name := deployer(t), unique("immsec")
	ns := nsFor(name)
	ctx := within(t, 2*time.Minute)

	app := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name,
		Containers: []model.Container{
			{
				Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1,
				PreStart: &model.Command{Command: []string{"migrate"}},
				Env:      map[string]model.Value{"TOKEN": {Value: "web-v1", Secret: true}},
			},
			{
				Name: "api", Image: "example.test/api:1", Port: 9000, Replicas: 1,
				Env: map[string]model.Value{"TOKEN": {Value: "api-v1", Secret: true}},
			},
		},
		Cron: []model.Cron{
			{
				Name: "nightly", Image: "example.test/cron:1", Schedule: "0 3 * * *",
				Env: map[string]model.Value{"TOKEN": {Value: "cron-v1", Secret: true}},
			},
		},
	}
	deploy(t, b, app)

	webSec1 := k3s.ContainerSecretOf(name, "web", app.Containers[0].Env)
	apiSec1 := k3s.ContainerSecretOf(name, "api", app.Containers[1].Env)
	cronSec1 := k3s.CronSecretOf(name, "nightly", app.Cron[0].Env)

	secrets := admin.CoreV1().Secrets(ns)
	getSec := func(secName string) *corev1.Secret {
		t.Helper()
		s, err := secrets.Get(ctx, secName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get secret %s: %v", secName, err)
		}
		if s.Immutable == nil || !*s.Immutable {
			t.Errorf("secret %s immutable = %v, want true", secName, s.Immutable)
		}
		return s
	}
	sWeb1 := getSec(webSec1)
	sAPI1 := getSec(apiSec1)
	sCron1 := getSec(cronSec1)

	webDep1, err := admin.AppsV1().Deployments(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	apiDep1, err := admin.AppsV1().Deployments(ns).Get(ctx, "api", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if ref := webDep1.Spec.Template.Spec.InitContainers[0].Env[0].ValueFrom.SecretKeyRef; ref.Name != webSec1 || ref.Key != "TOKEN" {
		t.Errorf("web pre-start secretKeyRef = %+v, want %s/TOKEN", ref, webSec1)
	}

	if err := b.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("idempotent redeploy: %v", err)
	}
	if s := getSec(webSec1); s.UID != sWeb1.UID || s.ResourceVersion != sWeb1.ResourceVersion {
		t.Errorf("unchanged web Secret mutated on redeploy: %s/%s -> %s/%s", sWeb1.UID, sWeb1.ResourceVersion, s.UID, s.ResourceVersion)
	}
	if s := getSec(apiSec1); s.UID != sAPI1.UID || s.ResourceVersion != sAPI1.ResourceVersion {
		t.Errorf("unchanged api Secret mutated on redeploy: %s/%s -> %s/%s", sAPI1.UID, sAPI1.ResourceVersion, s.UID, s.ResourceVersion)
	}
	if s := getSec(cronSec1); s.UID != sCron1.UID || s.ResourceVersion != sCron1.ResourceVersion {
		t.Errorf("unchanged cron Secret mutated on redeploy: %s/%s -> %s/%s", sCron1.UID, sCron1.ResourceVersion, s.UID, s.ResourceVersion)
	}

	rotated := app
	rotated.Containers = slices.Clone(app.Containers)
	rotated.Containers[0].Env = map[string]model.Value{"TOKEN": {Value: "web-v2", Secret: true}}
	if err := b.Deploy(ctx, rotated, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("selective secret rotation deploy: %v", err)
	}
	webSec2 := k3s.ContainerSecretOf(name, "web", rotated.Containers[0].Env)
	if webSec2 == webSec1 {
		t.Fatalf("rotated web Secret name stayed %s", webSec1)
	}
	if s := getSec(webSec2); string(s.Data["TOKEN"]) != "web-v2" {
		t.Errorf("rotated web Secret data = %q, want web-v2", s.Data)
	}
	if _, err := secrets.Get(ctx, webSec1, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("old web Secret %s after rotation = %v, want NotFound", webSec1, err)
	}
	if s := getSec(apiSec1); s.UID != sAPI1.UID {
		t.Errorf("unrelated api Secret UID changed: %s -> %s", sAPI1.UID, s.UID)
	}
	if s := getSec(cronSec1); s.UID != sCron1.UID {
		t.Errorf("unrelated cron Secret UID changed: %s -> %s", sCron1.UID, s.UID)
	}
	webDep2, err := admin.AppsV1().Deployments(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	apiDep2, err := admin.AppsV1().Deployments(ns).Get(ctx, "api", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if webDep2.Generation <= webDep1.Generation {
		t.Errorf("rotated web Deployment generation = %d, want > %d", webDep2.Generation, webDep1.Generation)
	}
	if apiDep2.Generation != apiDep1.Generation {
		t.Errorf("unrelated api Deployment generation changed: %d -> %d", apiDep1.Generation, apiDep2.Generation)
	}

	cronRotated := rotated
	cronRotated.Cron = slices.Clone(rotated.Cron)
	cronRotated.Cron[0].Env = map[string]model.Value{"TOKEN": {Value: "cron-v2", Secret: true}}
	if err := b.Deploy(ctx, cronRotated, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("cron-only secret rotation deploy: %v", err)
	}
	cronSec2 := k3s.CronSecretOf(name, "nightly", cronRotated.Cron[0].Env)
	if cronSec2 == cronSec1 {
		t.Fatalf("rotated cron Secret name stayed %s", cronSec1)
	}
	if s := getSec(cronSec2); string(s.Data["TOKEN"]) != "cron-v2" {
		t.Errorf("rotated cron Secret data = %q, want cron-v2", s.Data)
	}
	if _, err := secrets.Get(ctx, cronSec1, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("old cron Secret %s after cron rotation = %v, want NotFound", cronSec1, err)
	}
	webDepAfterCron, err := admin.AppsV1().Deployments(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	apiDepAfterCron, err := admin.AppsV1().Deployments(ns).Get(ctx, "api", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if webDepAfterCron.Generation != webDep2.Generation || apiDepAfterCron.Generation != apiDep2.Generation {
		t.Errorf("cron secret rotation changed Deployment generations: web %d->%d, api %d->%d", webDep2.Generation, webDepAfterCron.Generation, apiDep2.Generation, apiDepAfterCron.Generation)
	}

	next := cronRotated
	next.Containers = slices.Clone(cronRotated.Containers)
	next.Containers[0].Env = map[string]model.Value{"TOKEN": {Value: "web-v3-secret-sentinel", Secret: true}}
	next.Containers[1].Env = map[string]model.Value{"TOKEN": {Value: "api-v2", Secret: true}}
	webSec3 := k3s.ContainerSecretOf(name, "web", next.Containers[0].Env)
	apiSec2 := k3s.ContainerSecretOf(name, "api", next.Containers[1].Env)

	recordBefore := recordText(t, ns, name)
	for kind, pre := range map[string]*corev1.Secret{
		"mismatched immutable data": {
			ObjectMeta: metav1.ObjectMeta{Name: webSec3, Labels: map[string]string{appLabel: name}},
			Immutable:  ptr.To(true),
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"TOKEN": []byte("tampered-sentinel")},
		},
		"unowned immutable secret": {
			ObjectMeta: metav1.ObjectMeta{Name: webSec3},
			Immutable:  ptr.To(true),
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"TOKEN": []byte("web-v3-secret-sentinel")},
		},
		"mutable owned secret": {
			ObjectMeta: metav1.ObjectMeta{Name: webSec3, Labels: map[string]string{appLabel: name}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"TOKEN": []byte("web-v3-secret-sentinel")},
		},
	} {
		created, err := secrets.Create(ctx, pre, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("create %s: %v", kind, err)
		}
		if err := b.CheckOnCluster(ctx, next); err == nil {
			t.Fatalf("CheckOnCluster succeeded over %s", kind)
		}
		err = b.Deploy(ctx, next, func(orchestrator.Progress) {})
		if err == nil {
			t.Fatalf("Deploy succeeded over %s", kind)
		}
		if strings.Contains(err.Error(), "web-v3-secret-sentinel") || strings.Contains(err.Error(), "tampered-sentinel") {
			t.Errorf("Deploy error for %s leaked secret value: %v", kind, err)
		}
		if gotRec := recordText(t, ns, name); gotRec != recordBefore {
			t.Errorf("refused Deploy over %s modified record: %q, want %q", kind, gotRec, recordBefore)
		}
		if _, serr := secrets.Get(ctx, apiSec2, metav1.GetOptions{}); !apierrors.IsNotFound(serr) {
			t.Errorf("refused Deploy over %s created sibling Secret/%s: %v", kind, apiSec2, serr)
		}
		got, gerr := secrets.Get(ctx, webSec3, metav1.GetOptions{})
		if gerr != nil || got.UID != created.UID || got.ResourceVersion != created.ResourceVersion {
			t.Errorf("refused Deploy over %s mutated existing secret: %v, %+v", kind, gerr, got)
		}
		if err := secrets.Delete(ctx, webSec3, metav1.DeleteOptions{}); err != nil {
			t.Fatalf("cleanup %s: %v", kind, err)
		}
	}

	unowned, err := secrets.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: webSec3},
		Immutable:  ptr.To(true),
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"TOKEN": []byte("foreign")},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create unowned secret: %v", err)
	}
	addToRecord(t, ns, name, "Secret/"+webSec3)
	v4 := cronRotated
	v4.Containers = slices.Clone(cronRotated.Containers)
	v4.Containers[0].Env = map[string]model.Value{"TOKEN": {Value: "web-v4", Secret: true}}
	if err := b.Deploy(ctx, v4, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy v4 with unowned Secret recorded: %v", err)
	}
	if got, gerr := secrets.Get(ctx, webSec3, metav1.GetOptions{}); gerr != nil || got.UID != unowned.UID {
		t.Errorf("pruning deleted or replaced unowned Secret/%s: %v, %+v", webSec3, gerr, got)
	}
}

func TestSameRouteNameTransitionsBetweenDefaultHostAndCustomHost(t *testing.T) {
	b := deployer(t)
	ctx := within(t, 2*time.Minute)
	name := unique("switchroute")
	ns := nsFor(name)
	customHost := name + ".custom.example.test"

	app := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
		Routes:     []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	deploy(t, b, app)
	ing, err := admin.NetworkingV1().Ingresses(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get default-host ingress/web: %v", err)
	}
	if ing.Labels["moostack.dev/default-host"] != "true" || ing.Spec.TLS[0].SecretName != "tls-web-default" {
		t.Fatalf("initial default-host ingress/web = labels:%v tls:%+v", ing.Labels, ing.Spec.TLS)
	}

	app.Routes = []model.Route{{Name: "web", Host: customHost, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
	deploy(t, b, app)
	ing, err = admin.NetworkingV1().Ingresses(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get custom-host ingress/web: %v", err)
	}
	if _, has := ing.Labels["moostack.dev/default-host"]; has {
		t.Fatalf("custom-host ingress/web still carries moostack.dev/default-host: %v", ing.Labels)
	}
	if ing.Spec.Rules[0].Host != customHost || ing.Spec.TLS[0].SecretName != k3s.TLSSecret("web", customHost) {
		t.Fatalf("custom-host ingress/web spec = %+v", ing.Spec)
	}

	if err := b.ServeDefaultHostsUnder(ctx, ""); err != nil {
		t.Fatalf("ServeDefaultHostsUnder(\"\"): %v", err)
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Get(ctx, "web", metav1.GetOptions{}); err != nil {
		t.Fatalf("ServeDefaultHostsUnder(\"\") deleted custom-host ingress/web: %v", err)
	}

	app.Routes = []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
	deploy(t, b, app)
	ing, err = admin.NetworkingV1().Ingresses(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get restored default-host ingress/web: %v", err)
	}
	if ing.Labels["moostack.dev/default-host"] != "true" || ing.Spec.TLS[0].SecretName != "tls-web-default" {
		t.Fatalf("restored default-host ingress/web = labels:%v tls:%+v", ing.Labels, ing.Spec.TLS)
	}
}
