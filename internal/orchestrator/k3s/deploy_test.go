package k3s_test

import (
	"bytes"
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

	"gopkg.in/yaml.v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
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
	helmCharts     = schema.GroupVersionResource{Group: "helm.cattle.io", Version: "v1", Resource: "helmcharts"}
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
		"metadata":   map[string]any{"name": "moostack"},
		"status":     map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
	}}
}

func readyForApps(ctx context.Context) error {
	for _, d := range []*unstructured.Unstructured{
		definition("cert-manager.io", "ClusterIssuer", "clusterissuers", "Cluster"),
		definition("cert-manager.io", "Certificate", "certificates", "Namespaced"),
		definition("acme.cert-manager.io", "Challenge", "challenges", "Namespaced"),
	} {
		if _, err := objects.Resource(crds).Create(ctx, d, metav1.CreateOptions{}); err != nil {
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
    spec: {containers: [{name: traefik, image: example.test/traefik}]}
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

func servicesRun(ctx context.Context) error {
	node, err := admin.CoreV1().Nodes().Get(ctx, "kubeletless", metav1.GetOptions{})
	if err != nil {
		return err
	}
	now := metav1.Now()
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady", LastHeartbeatTime: now, LastTransitionTime: node.CreationTimestamp}}
	if _, err := admin.CoreV1().Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{}); err != nil && !apierrors.IsConflict(err) {
		return err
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
	"Namespace":   {Version: "v1", Resource: "namespaces"},
	"Node":        {Version: "v1", Resource: "nodes"},
	"Pod":         {Version: "v1", Resource: "pods"},
	"Secret":      {Version: "v1", Resource: "secrets"},
	"Service":     {Version: "v1", Resource: "services"},
	"ConfigMap":   {Version: "v1", Resource: "configmaps"},
	"Deployment":  {Group: "apps", Version: "v1", Resource: "deployments"},
	"StatefulSet": {Group: "apps", Version: "v1", Resource: "statefulsets"},
	"DaemonSet":   {Group: "apps", Version: "v1", Resource: "daemonsets"},
	"Ingress":     {Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"},
	"HelmChart":   helmCharts,
	"Job":         {Group: "batch", Version: "v1", Resource: "jobs"},
	"Certificate": certificates,
}

func create(ctx context.Context, manifests string) error {
	dec := yamlDecoder(manifests)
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
			case <-time.After(100 * time.Millisecond):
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

func helm(t *testing.T, app string, phase corev1.PodPhase) (stop func()) {
	selector := "job-name in (helm-install-" + chartNamed(app) + ",helm-delete-" + chartNamed(app) + ")"
	return keep(t, func(ctx context.Context) error { return setPods(ctx, "kube-system", selector, has(phase)) })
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

func chartNamed(name string) string { return name + "-" + name }

func relative(app, entry string) string {
	kind, name, _ := strings.Cut(entry, "/")
	if name == app+".secrets" {
		return kind + "/" + app
	}
	return kind + "/" + strings.TrimPrefix(name, app+"-")
}

func cleared(t *testing.T, app string) {
	t.Cleanup(func() {
		ctx := context.Background()
		charts := objects.Resource(helmCharts).Namespace("kube-system")
		charts.Patch(ctx, chartNamed(app), types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		charts.Delete(ctx, chartNamed(app), metav1.DeleteOptions{})
		admin.CoreV1().Namespaces().Delete(ctx, app, metav1.DeleteOptions{})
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
	cleared(t, app.Name)
	kubelet(t, app.Name)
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
			{Name: "web", Image: "example.test/web:1", Port: 8080, Host: name + ".example.test", Replicas: 2, Env: map[string]model.Value{"HELLO": {Secret: "GREETING"}, "LEVEL": {Value: "info"}}},
			{Name: "worker", Image: "example.test/worker:1", Command: []string{"work"}, Replicas: 1},
		},
		Secrets: map[string]string{"GREETING": "hi"},
	}
}

var entries = map[string]string{
	"Secret":      "Secret",
	"Service":     "Service",
	"ConfigMap":   "ConfigMap",
	"Deployment":  "Deployment.apps",
	"StatefulSet": "StatefulSet.apps",
	"DaemonSet":   "DaemonSet.apps",
	"Ingress":     "Ingress.networking.k8s.io",
}

func applied(t *testing.T, namespace string) []string {
	t.Helper()
	var names []string
	for kind, entry := range entries {
		list, err := objects.Resource(resources[kind]).Namespace(namespace).List(context.Background(), metav1.ListOptions{LabelSelector: appLabel + "=" + namespace})
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range list.Items {
			if kind == "ConfigMap" && o.GetName() == k3s.RecordOf(namespace) || o.GetDeletionTimestamp() != nil {
				continue
			}
			names = append(names, relative(namespace, entry+"/"+o.GetName()))
		}
	}
	slices.Sort(names)
	return names
}

func record(t *testing.T, app string) []string {
	t.Helper()
	m, err := admin.CoreV1().ConfigMaps(app).Get(context.Background(), k3s.RecordOf(app), metav1.GetOptions{})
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
	for i, entry := range names {
		names[i] = relative(app, entry)
	}
	slices.Sort(names)
	return names
}

func TestADeployAppliesTheAppsObjectsAndRecordsThem(t *testing.T) {
	name := unique("applied")
	steps := deploy(t, deployer(t), shop(name))
	if !slices.Equal(steps, []orchestrator.Step{orchestrator.Applying, orchestrator.WaitingForReady}) {
		t.Errorf("the steps told were %v, want Applying, then WaitingForReady", steps)
	}
	want := []string{"Deployment.apps/web", "Deployment.apps/worker", "Ingress.networking.k8s.io/web", "Secret/" + name, "Service/web"}
	if got := applied(t, name); !slices.Equal(got, want) {
		t.Errorf("the cluster has %q, want %q", got, want)
	}
	if got := record(t, name); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}
	ctx := context.Background()
	ns, err := admin.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
	if want := map[string]string{"moostack.dev/project": projectOf(name), "moostack.dev/environment": environmentOf(name), "kubernetes.io/metadata.name": name}; err != nil || !maps.Equal(ns.Labels, want) {
		t.Errorf("the namespace: %v, labels %v, want those of its project and its environment alone, %v", err, ns.Labels, want)
	}
	web, err := admin.AppsV1().Deployments(name).Get(ctx, name+"-web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if c := web.Spec.Template.Spec.Containers[0]; *web.Spec.Replicas != 2 || c.Image != "example.test/web:1" || c.Ports[0].ContainerPort != 8080 ||
		len(c.Env) != 2 || c.Env[0].Name != "HELLO" || c.Env[0].ValueFrom.SecretKeyRef.Name != k3s.SecretOf(name) || c.Env[0].ValueFrom.SecretKeyRef.Key != "GREETING" || c.Env[1] != (corev1.EnvVar{Name: "LEVEL", Value: "info"}) {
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
	secret, err := admin.CoreV1().Secrets(name).Get(ctx, k3s.SecretOf(name), metav1.GetOptions{})
	if err != nil || string(secret.Data["GREETING"]) != "hi" {
		t.Errorf("the Secret: %v, %q", err, secret.Data)
	}
	ingress, err := admin.NetworkingV1().Ingresses(name).Get(ctx, name+"-web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if ingress.Annotations["cert-manager.io/cluster-issuer"] != "moostack" || ingress.Spec.Rules[0].Host != name+".example.test" || ingress.Spec.TLS[0].SecretName != name+"-web-tls" {
		t.Errorf("the Ingress: %+v, %+v", ingress.Annotations, ingress.Spec)
	}
}

func TestADeployDeletesWhatTheLastAppliedAndThisOneDoesnt(t *testing.T) {
	name := unique("trimmed")
	b := deployer(t)
	app := shop(name)
	deploy(t, b, app)
	app.Containers = app.Containers[1:]
	app.Secrets = nil
	deploy(t, b, app)
	want := []string{"Deployment.apps/worker"}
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
	b := deployer(t)
	app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Containers: []model.Container{{
		Name: "db", Image: "example.test/db:1", Replicas: 1,
		Volumes: []model.Volume{{Name: "data", Path: "/data"}},
		Cron:    []model.Cron{{Name: "tidy", Schedule: "0 3 * * *", Command: model.Command{Command: []string{"tidy"}, User: &model.User{ID: 33}}}},
	}}}
	deploy(t, b, app)
	ctx := context.Background()
	db, err := admin.AppsV1().Deployments(name).Get(ctx, name+"-db", metav1.GetOptions{})
	if err != nil || db.Spec.Strategy.Type != "Recreate" || db.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != name+"-db-data" {
		t.Errorf("db's Deployment: %v, %+v, want it recreated, with its volume's claim", err, db.Spec)
	}
	job, err := admin.BatchV1().CronJobs(name).Get(ctx, name+"-db-tidy", metav1.GetOptions{})
	if err != nil || job.Spec.Schedule != "0 3 * * *" || *job.Spec.JobTemplate.Spec.Template.Spec.Containers[0].SecurityContext.RunAsUser != 33 {
		t.Errorf("the CronJob of db's scheduled command: %v, %+v", err, job.Spec)
	}
	want := []string{"CronJob.batch/db-tidy", "Deployment.apps/db", "PersistentVolumeClaim/db-data"}
	if got := record(t, name); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}

	app.Containers[0].Volumes, app.Containers[0].Cron = nil, nil
	deploy(t, b, app)
	if claim, err := admin.CoreV1().PersistentVolumeClaims(name).Get(ctx, name+"-db-data", metav1.GetOptions{}); err != nil || claim.DeletionTimestamp != nil {
		t.Errorf("the claim of a volume the app no longer has: %v, deleted at %v, want it left", err, claim.DeletionTimestamp)
	}
	if _, err := admin.BatchV1().CronJobs(name).Get(ctx, name+"-db-tidy", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the CronJob of a scheduled command the app no longer has: %v, want it deleted", err)
	}
	if got, want := record(t, name), []string{"Deployment.apps/db", "PersistentVolumeClaim/db-data"}; !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}

	app.Containers[0].Volumes = []model.Volume{{Name: "data", Path: "/data"}}
	deploy(t, b, app)
	if claim, err := admin.CoreV1().PersistentVolumeClaims(name).Get(ctx, name+"-db-data", metav1.GetOptions{}); err != nil || claim.DeletionTimestamp != nil {
		t.Errorf("the claim of a volume the app has again: %v, deleted at %v", err, claim.DeletionTimestamp)
	}
}

func TestADeployTakesOverWhatAnotherManagerSet(t *testing.T) {
	name := unique("forced")
	b := deployer(t)
	deploy(t, b, shop(name))
	scale := []byte(`{"apiVersion":"apps/v1","kind":"Deployment","spec":{"replicas":5}}`)
	if _, err := admin.AppsV1().Deployments(name).Patch(context.Background(), name+"-web", types.ApplyPatchType, scale, metav1.PatchOptions{FieldManager: "other", Force: new(true)}); err != nil {
		t.Fatal(err)
	}
	deploy(t, b, shop(name))
	web, err := admin.AppsV1().Deployments(name).Get(context.Background(), name+"-web", metav1.GetOptions{})
	if err != nil || *web.Spec.Replicas != 2 {
		t.Errorf("web has %d replicas after a deploy over another manager's 5, %v, want 2", *web.Spec.Replicas, err)
	}
}

func TestADeployDeletesAnObjectWhoseNameDiffersFromOneKeptOnlyInCaseOrHasASpace(t *testing.T) {
	name := unique("names")
	b := deployer(t)
	role := func(n string) string {
		return "apiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata: {name: \"" + n + "\"}\nrules: []"
	}
	roles := func() []string {
		list, err := admin.RbacV1().Roles(name).List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, r := range list.Items {
			names = append(names, r.Name)
		}
		slices.Sort(names)
		return names
	}
	deploy(t, b, manifestsOf(t, name, role("Reader"), role("reader"), role("read pods"), role("read")))
	if got, want := roles(), []string{"Reader", "read", "read pods", "reader"}; !slices.Equal(got, want) {
		t.Fatalf("the app's Roles are %q, want %q", got, want)
	}
	m, err := admin.CoreV1().ConfigMaps(name).Get(context.Background(), k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := m.Data["objects"], "Role.rbac.authorization.k8s.io/Reader\nRole.rbac.authorization.k8s.io/reader\nRole.rbac.authorization.k8s.io/read pods\nRole.rbac.authorization.k8s.io/read"; got != want {
		t.Errorf("the record holds %q, want %q", got, want)
	}
	deploy(t, b, manifestsOf(t, name, role("Reader"), role("read")))
	if got, want := roles(), []string{"Reader", "read"}; !slices.Equal(got, want) {
		t.Errorf("the app's Roles after a deploy without two of them are %q, want %q", got, want)
	}
}

func manifestsOf(t *testing.T, name string, manifests ...string) model.App {
	t.Helper()
	return model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Manifests: files(t, t.TempDir(), map[string]string{"app.yaml": strings.Join(manifests, "\n---\n")})}
}

const (
	configMap  = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings}\ndata: {a: b}"
	deployment = `apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec: {containers: [{name: web, image: example.test/web}]}`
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
	daemonSet = `apiVersion: apps/v1
kind: DaemonSet
metadata: {name: agent}
spec:
  selector: {matchLabels: {app: agent}}
  template:
    metadata: {labels: {app: agent}}
    spec: {containers: [{name: agent, image: example.test/agent}]}`
)

func TestADeployOfManifestsAppliesThemInTheAppsNamespace(t *testing.T) {
	name := unique("manifests")
	merged := "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: merged-" + name + ", <<: {namespace: kube-public}}"
	deploy(t, deployer(t), manifestsOf(t, name, configMap, deployment, merged))
	if _, err := admin.CoreV1().ConfigMaps("kube-public").Get(context.Background(), "merged-"+name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the app's ConfigMap in another namespace: %v, want none there", err)
	}
	want := []string{"ConfigMap/merged-" + name, "ConfigMap/settings", "Deployment.apps/web"}
	if got := applied(t, name); !slices.Equal(got, want) {
		t.Errorf("the cluster has %q, want %q", got, want)
	}
	if got := record(t, name); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}
}

func absent(t *testing.T, name string) {
	t.Helper()
	if _, err := admin.CoreV1().Namespaces().Get(context.Background(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the cluster has the namespace %s: %v, want nothing applied", name, err)
	}
}

func gone(t *testing.T, name string) {
	t.Helper()
	ns, err := admin.CoreV1().Namespaces().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil || ns.DeletionTimestamp != nil || ns.Labels["moostack.dev/project"] != projectOf(name) || ns.Labels["moostack.dev/environment"] != environmentOf(name) {
		t.Errorf("the namespace of %s once the app is removed: %v, %+v; want it kept as its environment's", name, err, ns.ObjectMeta)
	}
	if left := applied(t, name); len(left) != 0 {
		t.Errorf("the removal of %s left %q", name, left)
	}
	if left := record(t, name); left != nil {
		t.Errorf("the removal of %s left its record, which lists %q", name, left)
	}
	pods, err := admin.CoreV1().Pods(name).List(context.Background(), metav1.ListOptions{LabelSelector: appLabel + "=" + name})
	if err != nil || len(pods.Items) != 0 {
		t.Errorf("the removal of %s left %d pods of it, %v", name, len(pods.Items), err)
	}
}

func TestADeployRefusesAKindThatIsntKeptInANamespaceWithNothingApplied(t *testing.T) {
	name := unique("unscoped")
	cleared(t, name)
	app := manifestsOf(t, name, configMap, "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata: {name: "+name+"}")
	want := "clusterrole/" + name + " isn't in a namespace; an app's manifests hold only objects of its namespace"
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster: %v, want %q", err, want)
	}
	var steps []orchestrator.Step
	err := deployer(t).Deploy(within(t, time.Minute), app, starts(&steps))
	if err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	absent(t, name)
	if _, err := admin.RbacV1().ClusterRoles().Get(context.Background(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the ClusterRole: %v, want none", err)
	}
	if slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("the steps told were %v, want no wait for a refused app", steps)
	}
}

func TestADeployRefusesAKindTheClusterDoesntHaveWithNothingApplied(t *testing.T) {
	name := unique("unknown")
	cleared(t, name)
	app := manifestsOf(t, name, configMap, "apiVersion: example.test/v1\nkind: Widget\nmetadata: {name: w}")
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err == nil || !strings.Contains(err.Error(), "widget/w: no matches for kind \"Widget\"") {
		t.Errorf("CheckOnCluster: %v, want the kind refused", err)
	}
	old := manifestsOf(t, name, configMap, "apiVersion: apps/v9\nkind: Deployment\nmetadata: {name: w}")
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), old); err == nil || !strings.Contains(err.Error(), "deployment/w: no matches for kind \"Deployment\" in version \"apps/v9\"") {
		t.Errorf("CheckOnCluster of a version of a kind that the cluster doesn't have: %v, want it refused", err)
	}
	var steps []orchestrator.Step
	err := deployer(t).Deploy(within(t, time.Minute), app, starts(&steps))
	if err == nil || !strings.Contains(err.Error(), "widget/w: no matches for kind \"Widget\"") || slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("Deploy: %v, having told the steps %v, want the kind refused and no wait", err, steps)
	}
	absent(t, name)
}

func TestADeployLeavesARecordedKindTheClusterNoLongerHasAndWhatIsntTheAppsToDelete(t *testing.T) {
	name := unique("stale")
	b := deployer(t)
	deploy(t, b, manifestsOf(t, name, configMap, deployment))
	ctx := context.Background()
	records := admin.CoreV1().ConfigMaps(name)
	m, err := records.Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	m.Data["objects"] = "configmap/settings\ndeployment/web\nWidget.example.test/gone\nDeployment.apps/\nNamespace/" + name
	if _, err := records.Update(ctx, m, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	deploy(t, b, manifestsOf(t, name, configMap, deployment))
	both := []string{"ConfigMap/settings", "Deployment.apps/web"}
	if got := applied(t, name); !slices.Equal(got, both) {
		t.Errorf("the cluster has %q after a deploy over a record that names the app's objects as kubectl does, want %q", got, both)
	}
	if got := record(t, name); !slices.Equal(got, both) {
		t.Errorf("the record lists %q, want %q", got, both)
	}
	m, err = records.Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	m.Data["objects"] = "configmap/settings\ndeployment/web"
	if _, err := records.Update(ctx, m, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	deploy(t, b, manifestsOf(t, name, deployment))
	want := []string{"Deployment.apps/web"}
	if got := applied(t, name); !slices.Equal(got, want) {
		t.Errorf("the cluster has %q, want %q", got, want)
	}
	if got := record(t, name); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}
	if ns, err := admin.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{}); err != nil || ns.DeletionTimestamp != nil {
		t.Errorf("the app's namespace, which its record listed: %v, deleted at %v", err, ns.DeletionTimestamp)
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
	for kind, manifest := range map[string]string{"Deployment": deployment, "StatefulSet": statefulSet, "DaemonSet": daemonSet} {
		t.Run(kind, func(t *testing.T) {
			name := unique("waits")
			cleared(t, name)
			b := deployer(t)
			start := func(app model.App) <-chan error {
				done := make(chan error, 1)
				go func() { done <- b.Deploy(within(t, 2*time.Minute), app, func(orchestrator.Progress) {}) }()
				return done
			}
			done := start(manifestsOf(t, name, manifest))
			blocked(t, done, 4*time.Second, "with none of its pods ready")
			stop := kubelet(t, name)
			if err := returned(t, done); err != nil {
				t.Fatalf("Deploy: %v", err)
			}
			stop()

			done = start(manifestsOf(t, name, strings.ReplaceAll(manifest, "image: example.test/", "image: example.test/new-")))
			blocked(t, done, 4*time.Second, "with the pods of the changed app not ready")
			kubelet(t, name)
			if err := returned(t, done); err != nil {
				t.Fatalf("Deploy of the changed app: %v", err)
			}
			pods, err := admin.CoreV1().Pods(name).List(context.Background(), metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range pods.Items {
				if p.DeletionTimestamp == nil && !strings.HasPrefix(p.Spec.Containers[0].Image, "example.test/new-") {
					t.Errorf("the pod %s runs %s once the changed app's deploy returned", p.Name, p.Spec.Containers[0].Image)
				}
			}
		})
	}
}

func TestADeployThatIsntReadyInTimeFailsWithTheAppsPodsAndLastEvents(t *testing.T) {
	t.Parallel()
	name := unique("never")
	cleared(t, name)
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
	if want := name + " isn't ready: deployment " + name + "-web: 0 of 2 replicas are updated and available"; lines[0] != want {
		t.Errorf("the error starts with %q, want %q", lines[0], want)
	}
	pods, events := 0, 0
	for _, line := range lines[1:] {
		switch {
		case strings.HasPrefix(line, "pod "+name+"-web-") && strings.HasSuffix(line, " on no node: Pending"):
			pods++
		case strings.HasPrefix(line, "Normal deployment/"+name+"-web: Scaled up replica set"), strings.HasPrefix(line, "Normal replicaset/"+name+"-web-"):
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
	cleared(t, name)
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
			ObjectMeta:     metav1.ObjectMeta{Name: fmt.Sprintf("old-%d", i), Namespace: name},
			InvolvedObject: corev1.ObjectReference{Kind: "Deployment", APIVersion: "apps/v1", Name: name + "-web", Namespace: name},
			Reason:         "Pulled", Message: "an event\x1b[2J of half an hour ago\x07", Type: "Normal",
			FirstTimestamp: old, LastTimestamp: old,
		}
		if _, err := admin.CoreV1().Events(name).Create(context.Background(), e, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	soon := metav1.NewTime(time.Now().Add(time.Minute))
	for i, about := range []corev1.ObjectReference{
		{Kind: "PersistentVolumeClaim", APIVersion: "v1", Name: "other-db-data"},
		{Kind: "Ingress", APIVersion: "networking.k8s.io/v1", Name: "other-web"},
		{Kind: "Pod", APIVersion: "v1", Name: "other-web-5d4f8c7b9-abcde"},
	} {
		for n := range 6 {
			about.Namespace = name
			e := &corev1.Event{
				ObjectMeta:     metav1.ObjectMeta{Name: fmt.Sprintf("other-%d-%d", i, n), Namespace: name},
				InvolvedObject: about, Reason: "Failed", Message: "an event of a neighbour", Type: "Warning",
				FirstTimestamp: soon, LastTimestamp: soon,
			}
			if _, err := admin.CoreV1().Events(name).Create(context.Background(), e, metav1.CreateOptions{}); err != nil {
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
	if !strings.Contains(err.Error(), "Normal deployment/"+name+"-web: an event[2J of half an hour ago\n") || strings.ContainsAny(err.Error(), "\x1b\x07") {
		t.Errorf("the error holds an event's message with its control characters:\n%q", err)
	}
	if strings.Contains(err.Error(), "of a neighbour") {
		t.Errorf("the error holds events of what isn't the app's:\n%v", err)
	}
	err = failingAt(t, http.MethodGet, "/replicationcontrollers").Deploy(within(t, 8*time.Second), app, func(orchestrator.Progress) {})
	if err == nil || strings.Contains(err.Error(), "of a neighbour") || !strings.Contains(err.Error(), "Normal deployment/"+name+"-web: an event[2J of half an hour ago\n") {
		t.Errorf("Deploy that can't list what controls the pods: %v, want the app's events alone", err)
	}
}

func TestADeployRefusesAnAppWhoseNamespaceIsThereAndIsntItsEnvironments(t *testing.T) {
	name := unique("theirs")
	createNamespace(t, name)
	cleared(t, name)
	app := shop(name)
	want := "the cluster has a namespace " + name + " that isn't the one of " + app.Project + "'s environment " + app.Environment + "; name the project or the environment otherwise"
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster: %v, want %q", err, want)
	}
	err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
	if err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	ns, err := admin.CoreV1().Namespaces().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil || len(ns.Labels) != 1 {
		t.Errorf("the namespace after the refused deploy: %v, labelled %v, want it as it was", err, ns.Labels)
	}
	if got := applied(t, name); len(got) != 0 || record(t, name) != nil {
		t.Errorf("the refused deploy applied %q and the record %q", got, record(t, name))
	}
}

func TestADeployWhoseRolloutExceedsItsDeadlineFailsAtOnce(t *testing.T) {
	t.Parallel()
	name := unique("deadline")
	cleared(t, name)
	app := manifestsOf(t, name, strings.Replace(deployment, "spec:\n", "spec:\n  progressDeadlineSeconds: 2\n", 1))
	start := time.Now()
	err := deployer(t).Deploy(within(t, 2*time.Minute), app, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), name+" isn't ready: deployment web exceeded its progress deadline\npod web-") {
		t.Errorf("Deploy: %v, want the progress deadline exceeded, and the pods", err)
	}
	if took := time.Since(start); took > time.Minute {
		t.Errorf("the deploy failed after %s, want soon after the 2 seconds of the deadline", took)
	}
}

func TestAnAppsWorkloadThatIsntRolledIsRefusedToWaitFor(t *testing.T) {
	name := unique("ondelete")
	cleared(t, name)
	app := manifestsOf(t, name, strings.Replace(daemonSet, "spec:\n", "spec:\n  updateStrategy: {type: OnDelete}\n", 1))
	err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
	if want := name + " isn't ready: daemonset agent: a rollout is waited for only with the update strategy RollingUpdate"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
}

func chartOf(t *testing.T, name, value string) model.App {
	t.Helper()
	return model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Images: map[string]string{"web": "example.test/" + name + ":1"}, Chart: files(t, t.TempDir()+"/chart", map[string]string{
		"Chart.yaml":         "apiVersion: v2\nname: web\nversion: 0.1.0\n",
		"templates/cm.yaml":  "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\ndata: {value: " + value + "}\n",
		"templates/NOTES.md": "x",
	})}
}

func installJob(t *testing.T, app string) string {
	t.Helper()
	job, err := admin.BatchV1().Jobs("kube-system").Get(context.Background(), "helm-install-"+chartNamed(app), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return string(job.UID)
}

func TestADeployOfAChartWaitsForItsInstallAndAnUnchangedChartForNoNewOne(t *testing.T) {
	name := unique("chart")
	cleared(t, name)
	b := deployer(t)
	start := func(app model.App) <-chan error {
		done := make(chan error, 1)
		go func() { done <- b.Deploy(within(t, 2*time.Minute), app, func(orchestrator.Progress) {}) }()
		return done
	}
	app := chartOf(t, name, "one")
	done := start(app)
	blocked(t, done, 4*time.Second, "with the chart's install not ended")
	stop := helm(t, name, corev1.PodSucceeded)
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	chart, err := objects.Resource(helmCharts).Namespace("kube-system").Get(context.Background(), chartNamed(name), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	spec := chart.Object["spec"].(map[string]any)
	if chart.GetLabels()[appLabel] != name || spec["targetNamespace"] != name || spec["valuesContent"] != "images:\n    web: example.test/"+name+":1\n" || spec["chartContent"] == "" {
		t.Errorf("the HelmChart: labels %v, spec %v", chart.GetLabels(), spec)
	}
	if got := record(t, name); len(got) != 0 {
		t.Errorf("the record of an app of a chart lists %q, want nothing", got)
	}
	first := installJob(t, name)

	if err := returned(t, start(app)); err != nil {
		t.Fatalf("Deploy of the unchanged chart: %v", err)
	}
	if again := installJob(t, name); again != first {
		t.Errorf("the unchanged chart was installed again, by the job %s after %s", again, first)
	}
	stop()

	done = start(chartOf(t, name, "two"))
	blocked(t, done, 4*time.Second, "with the changed chart's install not ended")
	helm(t, name, corev1.PodSucceeded)
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy of the changed chart: %v", err)
	}
	if changed := installJob(t, name); changed == first {
		t.Error("the changed chart's deploy returned with the install job of the chart before")
	}

	deploy(t, b, shop(name))
	if _, err := objects.Resource(helmCharts).Namespace("kube-system").Get(context.Background(), chartNamed(name), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the HelmChart after a deploy of the app without its chart: %v, want it gone", err)
	}
}

func TestADeployOfAChartWhoseInstallFailsThreeTimesFails(t *testing.T) {
	t.Parallel()
	name := unique("badchart")
	cleared(t, name)
	helm(t, name, corev1.PodFailed)
	err := deployer(t).Deploy(within(t, 3*time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), name+" isn't ready: its chart's install failed:\n") {
		t.Errorf("Deploy: %v, want the chart's install failed", err)
	}
	job, err := admin.BatchV1().Jobs("kube-system").Get(context.Background(), "helm-install-"+chartNamed(name), metav1.GetOptions{})
	if err != nil || job.Status.Failed != 3 {
		t.Errorf("the deploy failed with %d failed pods of the install, %v, want 3", job.Status.Failed, err)
	}
}

func TestADeployOfAChartThatIsntInstalledInTimeFails(t *testing.T) {
	t.Parallel()
	name := unique("slowchart")
	cleared(t, name)
	err := deployer(t).Deploy(within(t, 5*time.Second), chartOf(t, name, "one"), func(orchestrator.Progress) {})
	if want := name + " isn't ready: its chart isn't installed yet"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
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
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	notReady := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer", "metadata": map[string]any{"name": "moostack"},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "False"}}},
	}}

	b := deployer(t)
	name := unique("early")
	cleared(t, name)
	refused := notReady.DeepCopy()
	unstructured.SetNestedSlice(refused.Object, []any{map[string]any{"type": "Ready", "status": "False",
		"message": "Failed to register ACME account: x509: certificate signed by unknown authority"}}, "status", "conditions")
	for _, c := range []struct {
		state string
		make  func()
		want  string
	}{
		{"absent", func() {}, "the issuer moostack"},
		{"not ready", func() { issuers.Create(ctx, notReady, metav1.CreateOptions{}) }, "the issuer moostack"},
		{"not ready for a reason it gives", func() {
			issuers.Delete(ctx, "moostack", metav1.DeleteOptions{})
			issuers.Create(ctx, refused, metav1.CreateOptions{})
		}, "the issuer moostack (Failed to register ACME account: x509: certificate signed by unknown authority)"},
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
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	kubelet(t, name)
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
	if want := "the cluster isn't ready for apps: still waiting for the issuer moostack, cert-manager's webhook, Traefik, Traefik's ports"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	absent(t, name)
}

func certificate(app, status, message string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
		"metadata": map[string]any{"name": app + "-web-tls", "namespace": app},
		"spec":     map[string]any{"dnsNames": []any{app + ".example.test"}},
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
	b := deployer(t)
	deploy(t, b, shop(name))

	host := name + ".example.test"
	err := b.Certificate(within(t, 3*time.Second), refOf(name), []string{host}, func(orchestrator.Progress) {})
	if want := "it isn't asked for yet"; !uncertified(err, host, want) {
		t.Errorf("Certificate with none asked for: %v, want %q", err, want)
	}
	certs := objects.Resource(certificates).Namespace(name)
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
	current, err := certs.Get(ctx, name+"-web-tls", metav1.GetOptions{})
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
	certs := objects.Resource(certificates).Namespace(name)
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
	cleared(t, name)
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/"+name+"/deployments") {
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
	if err == nil || !strings.HasPrefix(err.Error(), name+" isn't ready: its workloads weren't read in time\npod "+name+"-web-") {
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
	b := deployer(t)
	there := unique("there")
	deploy(t, b, shop(there))
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	cancel(cause)
	name := unique("ended")
	cleared(t, name)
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
	cleared(t, name)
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
	name := unique("cut")
	cleared(t, name)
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
	t.Parallel()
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
		if took := time.Since(start); err == nil || took < 50*time.Second {
			t.Errorf("Nodes: %v after %s, want a failure after the minute a request has", err, took)
		}
	case <-time.After(90 * time.Second):
		t.Error("a call to an API that never answers hasn't failed after 90 seconds")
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
	make(id+"-g", nil, false, status(corev1.ConditionUnknown, "amd64", "10.0.0.4", "2Gi"))
	make(id+"-m", map[string]string{"node-role.kubernetes.io/control-plane": "false"}, false, corev1.NodeStatus{})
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
		{Name: id + "-a", Address: "10.0.0.3", Architecture: "arm64", Version: "v1.37.2+k3s1", MemoryMiB: 1967, Ready: "no, cordoned"},
		{Name: id + "-g", Address: "10.0.0.4", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 2048, Ready: "no"},
		{Name: id + "-m", Ready: "?"},
		{Name: id + "-z", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, ControlPlane: true, Ready: "yes"},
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
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			*requests++
			if *requests == n {
				*lost = r.Method + " " + r.URL.Path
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
	var names []string
	if len(app.Secrets) > 0 {
		names = append(names, "Secret/"+app.Name)
	}
	for _, c := range app.Containers {
		names = append(names, "Deployment.apps/"+c.Name)
		if c.Port != 0 {
			names = append(names, "Service/"+c.Name)
		}
		if c.Host != "" {
			names = append(names, "Ingress.networking.k8s.io/"+c.Name)
		}
	}
	slices.Sort(names)
	return names
}

func TestADeployThatFailsAtAnyRequestLosesNoObjectFromTheRecordAndADeployAgainFinishes(t *testing.T) {
	t.Parallel()
	for name, answered := range map[string]bool{"the request never sent": false, "its answer lost": true} {
		t.Run(name, func(t *testing.T) { deployFailingAtEachRequest(t, answered) })
	}
}

func deployFailingAtEachRequest(t *testing.T, answered bool) {
	name := unique("crash")
	first := shop(name)
	deploy(t, deployer(t), first)
	second := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Containers: []model.Container{
		{Name: "api", Image: "example.test/api:1", Port: 9000, Host: "api." + name + ".example.test", Replicas: 1},
		{Name: "worker", Image: "example.test/worker:2", Replicas: 1},
	}}
	for n := 1; ; n++ {
		if n > 200 {
			t.Fatal("a deploy made more than 200 requests")
		}
		b, requests, lost := losingA(t, n, answered)
		err := b.Deploy(within(t, time.Minute), second, func(orchestrator.Progress) {})
		when := fmt.Sprintf("after a deploy whose request %d failed", n)
		recordHasWhatIsApplied(t, name, when)
		if *requests < n {
			if err != nil {
				t.Fatalf("Deploy with no request failed: %v", err)
			}
			if n < 10 {
				t.Errorf("the deploy made %d requests, too few to have applied anything", *requests)
			}
			break
		}
		if err == nil {
			replicas := slices.ContainsFunc([]string{"pods", "replicasets", "events"}, func(kind string) bool {
				return strings.HasPrefix(*lost, "GET ") && strings.HasSuffix(*lost, "/namespaces/"+name+"/"+kind)
			})
			if got, want := applied(t, name), objectsOf(second); !replicas || !slices.Equal(got, want) {
				t.Errorf("%s, %s, the deploy succeeded, and the cluster has %q, want %q", when, *lost, got, want)
			}
		}
		deploy(t, deployer(t), first)
		if got, want := applied(t, name), objectsOf(first); !slices.Equal(got, want) {
			t.Fatalf("%s and a deploy of the app before: the cluster has %q, want %q", when, got, want)
		}
	}
	if got, want := applied(t, name), objectsOf(second); !slices.Equal(got, want) {
		t.Errorf("the cluster has %q, want %q", got, want)
	}
	if got, want := record(t, name), objectsOf(second); !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}
}

func TestSequencesOfDeploysMatchAModel(t *testing.T) {
	t.Parallel()
	for seed := range uint64(4) {
		rng := rand.New(rand.NewPCG(seed, 4))
		name := unique("model")
		cleared(t, name)
		kubelet(t, name)
		var history []string
		for range 6 {
			app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name}
			for _, c := range []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 8080, Host: name + ".example.test", Replicas: 1},
				{Name: "api", Image: "example.test/api:1", Port: 9000, Replicas: 1},
				{Name: "worker", Image: "example.test/worker:1", Replicas: 1},
			} {
				if rng.IntN(2) == 0 {
					c.Image = fmt.Sprintf("%s-%d", c.Image, rng.IntN(3))
					app.Containers = append(app.Containers, c)
				}
			}
			if len(app.Containers) == 0 {
				app.Containers = []model.Container{{Name: "worker", Image: "example.test/worker:1", Replicas: 1}}
			}
			if rng.IntN(2) == 0 {
				app.Secrets = map[string]string{"A": fmt.Sprint(rng.IntN(3))}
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
	out, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	stderr := os.Stderr
	os.Stderr = out
	defer func() { os.Stderr = stderr }()
	name := unique("quiet")
	cleared(t, name)
	for n := 1; n <= 12; n++ {
		b, _ := failing(t, n)
		if err := b.Deploy(within(t, time.Minute), manifestsOf(t, name, configMap), func(orchestrator.Progress) {}); err == nil {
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
	cleared(t, name)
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
	errs["a kind that isn't kept in a namespace"] = b.Deploy(short(), manifestsOf(t, name, "apiVersion: v1\nkind: Namespace\nmetadata: {name: "+name+"}"), step)
	errs["an object the API refuses"] = b.Deploy(short(), manifestsOf(t, name, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\ndata: {a: [b]}"), step)
	errs["a rollout that isn't ready in time"] = b.Deploy(short(), shop(name), step)
	errs["a chart that isn't installed in time"] = b.Deploy(short(), chartOf(t, name, "one"), step)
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
	services := admin.CoreV1().Services(app)
	patch := func(finalizers string) error {
		_, err := services.Patch(context.Background(), app+"-web", types.MergePatchType, []byte(`{"metadata":{"finalizers":`+finalizers+`}}`), metav1.PatchOptions{})
		return err
	}
	if err := patch(`["example.test/held"]`); err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(func() { patch("null") })
	t.Cleanup(release)
	return release
}

func charts(t *testing.T, app string) []string {
	t.Helper()
	list, err := objects.Resource(helmCharts).Namespace("kube-system").List(context.Background(), metav1.ListOptions{LabelSelector: appLabel + "=" + app})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, c := range list.Items {
		names = append(names, c.GetName())
	}
	return names
}

func terminating(t *testing.T, name string) bool {
	t.Helper()
	ns, err := admin.CoreV1().Namespaces().Get(context.Background(), name, metav1.GetOptions{})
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
	if terminating(t, name) {
		t.Error("the app's namespace is being deleted")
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
	if terminating(t, other) || !slices.Equal(applied(t, other), objectsOf(shop(other))) {
		t.Errorf("removing %s left of %s: %q", name, other, applied(t, other))
	}
}

func TestARemovalOfAnAppOfAChartRemovesItsChartAndThenItsRecord(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("unchart")
	cleared(t, name)
	stop := helm(t, name, corev1.PodSucceeded)
	if err := b.Deploy(within(t, 2*time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	stop()
	done := remove(t, b, name)
	blocked(t, done, 4*time.Second, "with the chart's uninstall not ended")
	if record(t, name) == nil {
		t.Error("the app's record is gone with its chart still installed")
	}
	helm(t, name, corev1.PodSucceeded)
	if err := returned(t, done); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	gone(t, name)
	if left := charts(t, name); len(left) != 0 {
		t.Errorf("the removal left the HelmCharts %q", left)
	}
}

func TestARemovalOfAnAppOfManifestsLeavesNothing(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("unmanifest")
	deploy(t, b, manifestsOf(t, name, deployment, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings}\n"))
	if err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	gone(t, name)
}

func TestRemoveOfAnAppTheClusterDoesntHaveIsErrNoAppAndRemovesNothing(t *testing.T) {
	b := deployer(t)
	var told []orchestrator.Progress
	tell := func(p orchestrator.Progress) { told = append(told, p) }
	if err := b.Remove(within(t, time.Minute), refOf(unique("absent")), tell); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Remove of an app never deployed: %v, want ErrNoApp", err)
	}
	plain, other, unlabelled := unique("plain"), unique("other"), unique("unlabelled")
	for _, name := range []string{plain, other, unlabelled} {
		cleared(t, name)
	}
	createNamespace(t, plain)
	createApp(t, other, "shop")
	createEnvironment(t, unlabelled)
	stray := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf(unlabelled)}, Data: map[string]string{"objects": "ConfigMap/kept"}}
	for _, m := range []*corev1.ConfigMap{stray, {ObjectMeta: metav1.ObjectMeta{Name: "kept"}}} {
		if _, err := admin.CoreV1().ConfigMaps(unlabelled).Create(context.Background(), m, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	labels := map[string]any{"moostack.dev/project": projectOf(plain), "moostack.dev/environment": environmentOf(plain), appLabel: plain}
	chart := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "helm.cattle.io/v1",
		"kind":       "HelmChart",
		"metadata":   map[string]any{"name": chartNamed(plain), "namespace": "kube-system", "labels": labels},
		"spec":       map[string]any{"chart": "none", "targetNamespace": plain},
	}}
	if _, err := objects.Resource(helmCharts).Namespace("kube-system").Create(context.Background(), chart, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{plain, other, unlabelled} {
		if err := b.Remove(within(t, time.Minute), refOf(name), tell); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Remove of %s, which is no app: %v, want ErrNoApp", name, err)
		}
		if terminating(t, name) {
			t.Errorf("the namespace %s is being deleted", name)
		}
	}
	if err := b.Remove(within(t, time.Minute), model.AppRef{Project: "kube", Environment: "system", Name: "console"}, tell); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Remove of an app of the namespace kube-system: %v, want ErrNoApp", err)
	}
	if left := charts(t, plain); len(left) != 1 {
		t.Errorf("the HelmCharts labelled as %s's are %q, want the one left", plain, left)
	}
	for namespace, name := range map[string]string{other: k3s.RecordOf("shop"), unlabelled: "kept"} {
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
	for kind, app := range map[string]func(t *testing.T, name string) model.App{
		"containers": func(_ *testing.T, name string) model.App { return shop(name) },
		"chart":      func(t *testing.T, name string) model.App { return chartOf(t, name, "one") },
	} {
		for how, answered := range map[string]bool{"the request never sent": false, "its answer lost": true} {
			t.Run(kind+", "+how, func(t *testing.T) {
				t.Parallel()
				for n := 1; ; n++ {
					if n > 100 {
						t.Fatal("a removal made more than 100 requests")
					}
					name := unique("crash")
					cleared(t, name)
					kubelet(t, name)
					helm(t, name, corev1.PodSucceeded)
					if err := deployer(t).Deploy(within(t, 2*time.Minute), app(t, name), func(orchestrator.Progress) {}); err != nil {
						t.Fatalf("Deploy: %v", err)
					}
					b, requests, lost := losingA(t, n, answered)
					err := b.Remove(within(t, 2*time.Minute), refOf(name), func(orchestrator.Progress) {})
					read := slices.Contains([]string{"pods", "deployments", "replicasets", "statefulsets", "daemonsets", "cronjobs", "jobs", "replicationcontrollers"}, path.Base(*lost))
					if read && strings.HasPrefix(*lost, "GET ") && strings.Contains(*lost, "/namespaces/"+name+"/") && err == nil {
						gone(t, name)
						continue
					}
					if *requests < n {
						if err != nil {
							t.Fatalf("Remove with no request failed: %v", err)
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
					before := len(charts(t, name))
					err = deployer(t).Remove(within(t, 2*time.Minute), refOf(name), func(orchestrator.Progress) {})
					if err != nil && !(errors.Is(err, orchestrator.ErrNoApp) && before == 0) {
						t.Fatalf("Remove again after request %d failed: %v, with %d charts of the app left", n, err, before)
					}
					gone(t, name)
					if left := charts(t, name); len(left) != 0 {
						t.Errorf("after request %d failed and a removal again, the HelmCharts %q are left", n, left)
					}
				}
			})
		}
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
	if want := "removing " + name + ": it is still there"; err == nil || err.Error() != want {
		t.Errorf("Remove: %v, want %q", err, want)
	}
}

func TestARemovalOnAnEndedContextFailsAndRemovesNothing(t *testing.T) {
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
	cleared(t, name)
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
		Images: []string{"example.test/worker:1", "example.test/web:1"},
		Hosts:  []string{name + ".example.test"},
	}
	if got, _ := appNamed(t, b, name); !reflect.DeepEqual(got, want) {
		t.Errorf("the app with no pod ready is\n%+v, want\n%+v", got, want)
	}
	deploy(t, b, app)
	want.Ready = 4
	if got, _ := appNamed(t, b, name); !reflect.DeepEqual(got, want) {
		t.Errorf("the app deployed is\n%+v, want\n%+v", got, want)
	}
	for _, own := range []string{"kube-system", "cert-manager", "default"} {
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

func TestAnAppOfManifestsHasTheReplicasOfItsStatefulSetsAndDaemonSetsToo(t *testing.T) {
	b := deployer(t)
	name := unique("sets")
	deploy(t, b, manifestsOf(t, name, deployment, statefulSet, daemonSet))
	got, ok := appNamed(t, b, name)
	if !ok {
		t.Fatalf("Apps lacks %s", name)
	}
	want := model.AppState{Project: projectOf(name), Environment: environmentOf(name), Name: name, Ready: 5, Want: 5, Images: []string{"example.test/web", "example.test/db", "example.test/agent"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the app is\n%+v, want\n%+v", got, want)
	}
}

func TestAppsAndRunningOnAnEndedContextFailWithItsCause(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	cancel(cause)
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
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other, Labels: map[string]string{appLabel: name}}}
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
	cleared(t, name)
	app := manifestsOf(t, name, `apiVersion: apps/v1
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
	if err := b.Deploy(within(t, 3*time.Second), app, func(orchestrator.Progress) {}); err == nil {
		t.Fatal("Deploy succeeded with no pod ready")
	}
	want := model.AppState{Project: projectOf(name), Environment: environmentOf(name), Name: name, Ready: 0, Want: 1, Images: []string{"example.test/web", "example.test/agent"}, Hosts: []string{name + ".example.test"}}
	if got, _ := appNamed(t, b, name); !reflect.DeepEqual(got, want) {
		t.Errorf("the app is\n%+v, want\n%+v", got, want)
	}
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
	cause := errors.New("the operation lock is lost")
	for name, read := range map[string]func(b *k3s.Backend, ctx context.Context) error{
		"Apps":    func(b *k3s.Backend, ctx context.Context) error { _, err := b.Apps(ctx); return err },
		"Nodes":   func(b *k3s.Backend, ctx context.Context) error { _, err := b.Nodes(ctx); return err },
		"Running": func(b *k3s.Backend, ctx context.Context) error { _, err := b.Running(ctx); return err },
	} {
		for n := 1; n <= 2; n++ {
			if name != "Apps" && n > 1 {
				continue
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			if err := read(cutting(t, n, cancel, cause), ctx); err == nil || err.Error() != cause.Error() {
				t.Errorf("%s whose context ended at its request %d: %v, want the cause alone", name, n, err)
			}
		}
	}
}

func TestARemovalWhoseChartIsntGoneInTimeSaysSoAndLeavesTheNamespace(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("heldchart")
	cleared(t, name)
	stop := helm(t, name, corev1.PodSucceeded)
	if err := b.Deploy(within(t, 2*time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	stop()
	err := b.Remove(within(t, 4*time.Second), refOf(name), func(orchestrator.Progress) {})
	if want := "removing " + name + "'s chart: it is still there"; err == nil || err.Error() != want {
		t.Errorf("Remove: %v, want %q", err, want)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	done := make(chan error, 1)
	go func() { done <- b.Remove(ctx, refOf(name), func(orchestrator.Progress) {}) }()
	blocked(t, done, 3*time.Second, "with the chart's uninstall not ended")
	cancel(cause)
	if err := returned(t, done); err == nil || err.Error() != cause.Error() {
		t.Errorf("Remove interrupted while it waits for the chart: %v, want the cause alone", err)
	}
	if terminating(t, name) {
		t.Error("the app's namespace is being deleted with its chart still installed")
	}
}

func TestAnOperationThatCantReadTheAppSaysItLookedForIt(t *testing.T) {
	name := unique("unread")
	deploy(t, deployer(t), shop(name))
	for operation, call := range map[string]func(b *k3s.Backend, ctx context.Context) error{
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
	if terminating(t, name) {
		t.Error("an operation that couldn't read the app removed it")
	}
}

func TestADeployOfAnAppBeingRemovedIsRefusedUntilItIsGone(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	refused := func(t *testing.T, app model.App) {
		t.Helper()
		want := app.Name + " is being removed; remove it again, then deploy it"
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
		before := record(t, name)
		changed := shop(name)
		changed.Containers = changed.Containers[:1]
		refused(t, changed)
		if got := record(t, name); !slices.Equal(got, before) {
			t.Errorf("the refused deploy changed the record from %q to %q", before, got)
		}
		release()
		if err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
			t.Fatalf("Remove again: %v", err)
		}
		deploy(t, b, changed)
		if got, want := applied(t, name), objectsOf(changed); !slices.Equal(got, want) {
			t.Errorf("the app deployed after its removal has %q, want %q", got, want)
		}
	})
	t.Run("its chart alone", func(t *testing.T) {
		name := unique("leavingchart")
		cleared(t, name)
		stop := helm(t, name, corev1.PodSucceeded)
		app := chartOf(t, name, "one")
		if err := b.Deploy(within(t, 2*time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		kept := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "kept"}}
		if _, err := admin.CoreV1().ConfigMaps(name).Create(context.Background(), kept, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		first := installJob(t, name)
		stop()
		err := b.Deploy(within(t, 3*time.Second), shop(name), func(orchestrator.Progress) {})
		if want := "removing " + name + "'s chart: it is still there"; err == nil || err.Error() != want {
			t.Fatalf("Deploy of the app without its chart, with the uninstall not ended: %v, want %q", err, want)
		}
		err = b.Deploy(within(t, 3*time.Second), app, func(orchestrator.Progress) {})
		if want := name + "'s chart of before is still being uninstalled"; err == nil || err.Error() != want {
			t.Errorf("Deploy of the chart with the one before not uninstalled in time: %v, want %q", err, want)
		}
		done := make(chan error, 1)
		go func() { done <- b.Deploy(within(t, 2*time.Minute), app, func(orchestrator.Progress) {}) }()
		blocked(t, done, 3*time.Second, "with the chart of before still being uninstalled")
		helm(t, name, corev1.PodSucceeded)
		if err := returned(t, done); err != nil {
			t.Fatalf("Deploy of the chart once the one before is uninstalled: %v", err)
		}
		chart, err := objects.Resource(helmCharts).Namespace("kube-system").Get(context.Background(), chartNamed(name), metav1.GetOptions{})
		if err != nil || chart.GetDeletionTimestamp() != nil {
			t.Errorf("the HelmChart after the deploy: %v, deleted at %v, want a new one", err, chart.GetDeletionTimestamp())
		}
		if again := installJob(t, name); again == first {
			t.Error("the deploy returned on the install job of the chart before")
		}
		if _, err := admin.CoreV1().ConfigMaps(name).Get(context.Background(), "kept", metav1.GetOptions{}); err != nil || terminating(t, name) {
			t.Errorf("what the namespace held is gone, or the namespace is being deleted: %v", err)
		}
	})
}

func asking(name, domain string) model.App {
	return model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: domain, Containers: []model.Container{
		{Name: "api", Image: "example.test/api:1", Port: 8080, DefaultHost: true, Replicas: 1},
		{Name: "cache", Image: "example.test/cache:1", Port: 6379, Replicas: 1},
		{Name: "web", Image: "example.test/web:1", Port: 8080, Host: name + ".example.test", DefaultHost: true, Replicas: 1},
	}}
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

func markedForADefaultHost(t *testing.T, namespace string) []string {
	t.Helper()
	list, err := admin.CoreV1().Services(namespace).List(context.Background(), metav1.ListOptions{LabelSelector: "moostack.dev/default-host=true"})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, s := range list.Items {
		names = append(names, strings.TrimPrefix(s.Name, namespace+"-"))
	}
	return names
}

func TestADeployUnderADomainServesEachContainerThatAsksAtItsDefaultHostAndWithoutOneAtNone(t *testing.T) {
	name := unique("asking")
	b := deployer(t)
	objectsOfAll := []string{"Deployment.apps/api", "Deployment.apps/cache", "Deployment.apps/web", "Ingress.networking.k8s.io/web", "Service/api", "Service/cache", "Service/web"}
	withHosts := slices.Sorted(slices.Values(append([]string{"Ingress.networking.k8s.io/api.default-host", "Ingress.networking.k8s.io/web.default-host"}, objectsOfAll...)))
	for _, c := range []struct {
		domain string
		hosts  []string
		want   []string
	}{
		{"", []string{name + ".example.test"}, objectsOfAll},
		{"c1.example.test", []string{name + "-api.c1.example.test", name + ".example.test", name + "-web.c1.example.test"}, withHosts},
		{"c1.example.test", []string{name + "-api.c1.example.test", name + ".example.test", name + "-web.c1.example.test"}, withHosts},
		{"c2.example.test", []string{name + "-api.c2.example.test", name + ".example.test", name + "-web.c2.example.test"}, withHosts},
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
			t.Errorf("with the domain %q the Services marked as asking for a default host are %q, want api and web", c.domain, got)
		}
	}
}

func TestTheIngressOfADefaultHostKeepsItsCertificateInASecretOfItsOwn(t *testing.T) {
	name := unique("ingress")
	deploy(t, deployer(t), asking(name, "c1.example.test"))
	ingresses := admin.NetworkingV1().Ingresses(name)
	ctx := context.Background()
	own, err := ingresses.Get(ctx, name+"-web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if own.Spec.Rules[0].Host != name+".example.test" || own.Spec.TLS[0].SecretName != name+"-web-tls" || len(own.Spec.Rules) != 1 || len(own.Spec.TLS) != 1 {
		t.Errorf("the Ingress of web's own host: %+v", own.Spec)
	}
	i, err := ingresses.Get(ctx, name+"-web.default-host", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	host := name + "-web.c1.example.test"
	backend := i.Spec.Rules[0].HTTP.Paths[0].Backend.Service
	if i.Annotations["cert-manager.io/cluster-issuer"] != "moostack" || *i.Spec.IngressClassName != "traefik" ||
		len(i.Spec.Rules) != 1 || i.Spec.Rules[0].Host != host || backend.Name != name+"-web" || backend.Port.Number != 8080 ||
		len(i.Spec.TLS) != 1 || !slices.Equal(i.Spec.TLS[0].Hosts, []string{host}) || i.Spec.TLS[0].SecretName != name+"-web.default-host-tls" {
		t.Errorf("the Ingress of web's default host: %+v, %+v", i.Annotations, i.Spec)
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
	issued.SetName(name + "-web.default-host-tls")
	certs := objects.Resource(certificates).Namespace(name)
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
	one := func(app, container, host string, asks bool) model.App {
		return model.App{Project: projectOf(app), Environment: environmentOf(app), Name: app, Domain: "c1.example.test", Containers: []model.Container{{Name: container, Image: "example.test/web:1", Port: 8080, Host: host, DefaultHost: asks, Replicas: 1}}}
	}
	ingress := "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: front}\nspec:\n  rules:\n    - host: " + id + "-own-web.c1.example.test\n      http: {paths: [{path: /, pathType: Prefix, backend: {service: {name: web, port: {number: 80}}}}]}"
	for why, c := range map[string]struct {
		there, refused model.App
		want           string
	}{
		"the label of another app's container": {
			one(id+"-a", "b", "", true), one(id, "a-b", "", true),
			"containers: a-b: default_host: " + id + "-a-b is the default host of " + refOf(id+"-a").String() + "'s b already; rename the app or the container",
		},
		"the host of another app's container": {
			one(id+"-holder", "web", id+"-asker-web.c1.example.test", false), one(id+"-asker", "web", "", true),
			"containers: web: default_host: " + id + "-asker-web.c1.example.test is a host of " + refOf(id+"-holder").String() + " already; rename the app or the container",
		},
		"a host that is the default host of another app's container": {
			one(id+"-owner", "web", "", true), one(id+"-squat", "web", id+"-owner-web.c1.example.test", false),
			"containers: web: host: " + id + "-owner-web.c1.example.test is the default host of " + refOf(id+"-owner").String() + "'s web already; give another host",
		},
		"a host of another app's own manifests": {
			manifestsOf(t, id+"-manifests", ingress), one(id+"-own", "web", "", true),
			"containers: web: default_host: " + id + "-own-web.c1.example.test is a host of " + refOf(id+"-manifests").String() + " already; rename the app or the container",
		},
	} {
		deploy(t, b, c.there)
		cleared(t, c.refused.Name)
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
		if labelled := strings.Contains(c.want, "default_host: ") && strings.Contains(c.want, "is the default host of"); labelled != (err != nil) {
			t.Errorf("CheckOnCluster of %s on a cluster without a domain: %v, want a refusal only of a label", why, err)
		}
	}
}

func TestOnlyAServiceOfAnAppsOwnNamespaceMarkedTrueAsksForADefaultHost(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	id := unique("marks")
	app := model.App{Project: projectOf(id + "-shop"), Environment: environmentOf(id + "-shop"), Name: id + "-shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, DefaultHost: true, Replicas: 1}}}
	elsewhere := id + "-elsewhere"
	createEnvironment(t, elsewhere)
	t.Cleanup(func() { admin.CoreV1().Namespaces().Delete(ctx, elsewhere, metav1.DeleteOptions{}) })
	for name, labels := range map[string]map[string]string{
		"as-the-app-itself": {"moostack.dev/app": app.Name, "moostack.dev/container": "web", "moostack.dev/default-host": "true"},
		"as-another-app":    {"moostack.dev/app": id, "moostack.dev/container": "shop-web", "moostack.dev/default-host": "true"},
		"without-labels":    {"moostack.dev/default-host": "true"},
		"marked-false":      {"moostack.dev/app": elsewhere, "moostack.dev/container": "x", "moostack.dev/default-host": "false"},
	} {
		service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}}
		if _, err := admin.CoreV1().Services(elsewhere).Create(ctx, service, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster beside Services of another namespace marked for the app's label: %v", err)
	}
	labelled := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "front", Labels: map[string]string{"moostack.dev/app": "payments"}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: app.Name + "-web.c1.example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(elsewhere).Create(ctx, labelled, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	under := app
	under.Domain = "c1.example.test"
	err := b.CheckOnCluster(within(t, time.Minute), under)
	if want := "containers: web: default_host: " + app.Name + "-web.c1.example.test is a host of " + projectOf(elsewhere) + "/" + environmentOf(elsewhere) + "/payments already; rename the app or the container"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of a default host that an Ingress of another namespace, labelled as another app's, has a rule for: %v, want %q", err, want)
	}
	taker := model.App{Project: projectOf(id), Environment: environmentOf(id), Name: id, Containers: []model.Container{{Name: "shop-web", Image: "example.test/web:1", Port: 8080, DefaultHost: true, Replicas: 1}}}
	deploy(t, b, taker)
	err = b.CheckOnCluster(within(t, time.Minute), app)
	if want := "containers: web: default_host: " + id + "-shop-web is the default host of " + refOf(id).String() + "'s shop-web already; rename the app or the container"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster beside an app whose container has the label: %v, want %q", err, want)
	}
	if _, err := admin.CoreV1().Services(id).Patch(ctx, id+"-shop-web", types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/default-host":"false"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster beside that app's Service marked false: %v", err)
	}
}

func TestCheckOnClusterWhoseContextEndsAsItListsFailsWithTheCause(t *testing.T) {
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
	for n, read := range []string{"listing the environments: ", "listing the containers that ask for a default host: ", "listing the hosts that are served: "} {
		b, requests := failing(t, n+1)
		err := b.CheckOnCluster(within(t, time.Minute), asking(unique("unread"), "c1.example.test"))
		if err == nil || !strings.HasPrefix(err.Error(), read) {
			t.Errorf("CheckOnCluster whose request %d fails: %v after %d requests, want the failure of %q", n+1, err, *requests, read)
		}
	}
}

func TestCheckOnClusterFailsWhenTheNamespaceOrAnObjectOfTheAppsNameCantBeRead(t *testing.T) {
	app := asking(unique("unread"), "")
	createEnvironment(t, app.Name)
	cleared(t, app.Name)
	for suffix, read := range map[string]string{
		"/namespaces/" + app.Name: "reading namespace/" + app.Name + ": ",
		"/configmaps":             "reading ConfigMap/" + k3s.RecordOf(app.Name) + ": ",
		"/deployments":            "reading Deployment.apps/" + app.Name + "-api: ",
	} {
		err := failingAt(t, http.MethodGet, suffix).CheckOnCluster(within(t, time.Minute), app)
		if err == nil || !strings.HasPrefix(err.Error(), read) {
			t.Errorf("CheckOnCluster whose read of %s fails: %v, want the failure of %q", suffix, err, read)
		}
	}
	if left := versions(t, app.Name, app.Name); len(left) != 0 {
		t.Errorf("the checks applied %v", left)
	}
}

func TestAnAppsHostIsListedOnceWhateverIngressesHaveARuleForIt(t *testing.T) {
	name := unique("twice")
	b := deployer(t)
	deploy(t, b, shop(name))
	solver := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-x"},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: name + ".example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(name).Create(context.Background(), solver, metav1.CreateOptions{}); err != nil {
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
	createEnvironment(t, id)
	t.Cleanup(func() {
		admin.CoreV1().Namespaces().Delete(ctx, id, metav1.DeleteOptions{})
		untilGone(t, id)
	})
	app := asking(id+"-asker", "c1.example.test")
	path := networkingv1.PathTypePrefix
	made := 0
	for _, others := range []int{50, 500} {
		for ; made < others; made++ {
			container := fmt.Sprintf("c%d", made)
			labels := map[string]string{"moostack.dev/app": id, "moostack.dev/container": container, "moostack.dev/default-host": "true"}
			service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: id + "-" + container, Labels: labels}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}}
			if _, err := admin.CoreV1().Services(id).Create(ctx, service, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			backend := networkingv1.IngressBackend{Service: &networkingv1.IngressServiceBackend{Name: container, Port: networkingv1.ServiceBackendPort{Number: 80}}}
			ingress := &networkingv1.Ingress{
				ObjectMeta: metav1.ObjectMeta{Name: container + ".default-host", Labels: labels},
				Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{
					Host:             id + "-" + container + ".c1.example.test",
					IngressRuleValue: networkingv1.IngressRuleValue{HTTP: &networkingv1.HTTPIngressRuleValue{Paths: []networkingv1.HTTPIngressPath{{Path: "/", PathType: &path, Backend: backend}}}},
				}}},
			}
			if _, err := admin.NetworkingV1().Ingresses(id).Create(ctx, ingress, metav1.CreateOptions{}); err != nil {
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
	b := deployer(t)
	portless := model.App{Project: "acme", Environment: "main", Name: unique("portless"), Containers: []model.Container{{Name: "web", Image: "i", DefaultHost: true}}}
	if err := b.CheckOnCluster(within(t, time.Minute), portless); err == nil || err.Error() != "containers: web: default_host: the container has no port" {
		t.Errorf("CheckOnCluster of a default host without a port: %v", err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	cancel(cause)
	if err := b.CheckOnCluster(ctx, asking(unique("ended"), "")); !errors.Is(err, cause) {
		t.Errorf("CheckOnCluster on an ended context: %v, want its cause", err)
	}
	err := k3s.Through(nil, k3s.Cluster{}).CheckOnCluster(within(t, time.Minute), asking("shop", ""))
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
		cleared(t, app)
		kubelet(t, app)
	}
	defer func() {
		for _, app := range apps {
			if err := b.Remove(within(t, time.Minute), refOf(app), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("Remove of %s: %v", app, err)
			}
		}
	}()
	asked, own := map[string][]string{}, map[string][]string{}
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
			continue
		}
		if rng.IntN(3) > 0 {
			app.Domain = domain
		}
		var labels, hosts []string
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
				c.Host = other + "-" + containers[rng.IntN(len(containers))] + "." + domain
				if slices.Contains(hosts, c.Host) {
					c.Host = ""
					break
				}
				hosts = append(hosts, c.Host)
			default:
				c.DefaultHost = true
				labels = append(labels, app.Name+"-"+name)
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
				taken = taken || app.Domain != "" && slices.Contains(asked[other], strings.TrimSuffix(host, "."+domain))
			}
		}
		checked := b.CheckOnCluster(within(t, time.Minute), app)
		err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
		if (err != nil) != taken || (checked != nil) != taken {
			t.Fatalf("with %v asked for and the hosts %v, %s under the domain %q asking for %q with the hosts %q: CheckOnCluster %v, Deploy %v, want a refusal: %t", asked, own, app.Name, app.Domain, labels, hosts, checked, err, taken)
		}
		refusals[taken]++
		if !taken {
			asked[app.Name], own[app.Name] = labels, hosts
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

func ingressOf(t *testing.T, namespace, name string) (*networkingv1.Ingress, bool) {
	t.Helper()
	i, err := admin.NetworkingV1().Ingresses(namespace).Get(context.Background(), namespace+"-"+name, metav1.GetOptions{})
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
	objectsOfAll := []string{"Deployment.apps/api", "Deployment.apps/cache", "Deployment.apps/web", "Ingress.networking.k8s.io/web", "Service/api", "Service/cache", "Service/web"}
	withHosts := slices.Sorted(slices.Values(append([]string{"Ingress.networking.k8s.io/api.default-host", "Ingress.networking.k8s.io/web.default-host"}, objectsOfAll...)))
	ofPlain := applied(t, plain)
	for _, domain := range []string{"c1.example.test", "c1.example.test", "c2.example.test", "", "c1.example.test", ""} {
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err != nil {
			t.Fatalf("ServeDefaultHostsUnder(%q): %v", domain, err)
		}
		for _, name := range []string{first, second} {
			want, hosts := objectsOfAll, []string{name + ".example.test"}
			if domain != "" {
				want, hosts = withHosts, []string{name + "-api." + domain, name + ".example.test", name + "-web." + domain}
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
	given, ok := ingressOf(t, name, "web.default-host")
	if !ok {
		t.Fatal("the domain gave web no Ingress")
	}
	host := name + "-web.c1.example.test"
	backend := given.Spec.Rules[0].HTTP.Paths[0].Backend.Service
	if given.Annotations["cert-manager.io/cluster-issuer"] != "moostack" || *given.Spec.IngressClassName != "traefik" ||
		len(given.Spec.Rules) != 1 || given.Spec.Rules[0].Host != host || backend.Name != name+"-web" || backend.Port.Number != 8080 ||
		len(given.Spec.TLS) != 1 || !slices.Equal(given.Spec.TLS[0].Hosts, []string{host}) || given.Spec.TLS[0].SecretName != name+"-web.default-host-tls" ||
		given.Labels[appLabel] != name || given.Labels["moostack.dev/container"] != "web" {
		t.Errorf("the Ingress of web's default host: %+v, %+v, %+v", given.Labels, given.Annotations, given.Spec)
	}
	deploy(t, b, asking(name, "c1.example.test"))
	deployed, _ := ingressOf(t, name, "web.default-host")
	if deployed == nil || deployed.ResourceVersion != given.ResourceVersion {
		t.Errorf("a deploy under the domain changed the Ingress the domain gave, from\n%+v\nto\n%+v", given, deployed)
	}
	other := unique("same")
	deploy(t, b, asking(other, "c1.example.test"))
	deployed, _ = ingressOf(t, other, "api.default-host")
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Fatal(err)
	}
	if given, _ := ingressOf(t, other, "api.default-host"); given == nil || deployed == nil || given.ResourceVersion != deployed.ResourceVersion {
		t.Errorf("the domain changed the Ingress a deploy under it applied, from\n%+v\nto\n%+v", deployed, given)
	}
}

func TestADomainUnderWhichADefaultHostIsServedAlreadyIsRefusedWithNothingChanged(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	id := unique("served")
	one := func(app, container, host string, asks bool) model.App {
		return model.App{Project: projectOf(app), Environment: environmentOf(app), Name: app, Containers: []model.Container{{Name: container, Image: "example.test/web:1", Port: 8080, Host: host, DefaultHost: asks, Replicas: 1}}}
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
			if _, ok := ingressOf(t, app, "web.default-host"); ok {
				t.Errorf("after the refusal of %s, %s has the Ingress of a default host", why, app)
			}
			if got := record(t, app); slices.Contains(got, "Ingress.networking.k8s.io/web.default-host") {
				t.Errorf("after the refusal of %s, the record of %s lists %q", why, app, got)
			}
		}
	}

	holder := one(id+"-holder", "web", taken, false)
	deploy(t, b, holder)
	err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain)
	if want := taken + ", the default host of " + asker.Name + "'s web, is a host of " + refOf(holder.Name).String() + " already; give that host up or rename the container"; err == nil || err.Error() != want {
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
	if _, err := admin.NetworkingV1().Ingresses(asker.Name).Create(ctx, own, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	err = b.ServeDefaultHostsUnder(within(t, time.Minute), domain)
	if err == nil || !strings.Contains(err.Error(), taken+", the default host of "+asker.Name+"'s web, is a host of "+asker.Name+" already") {
		t.Errorf("ServeDefaultHostsUnder with the host an Ingress of the app itself has: %v", err)
	}
	nothingGiven("a host of the app's own")
	if err := admin.NetworkingV1().Ingresses(asker.Name).Delete(ctx, "front", metav1.DeleteOptions{}); err != nil {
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
	if i, ok := ingressOf(t, asker.Name, "web.default-host"); !ok || i.Spec.Rules[0].Host != taken {
		t.Errorf("the Ingress of the default host is %+v, want one at %s", i, taken)
	}
	solver := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "cm-acme-http-solver-x", Labels: map[string]string{"acme.cert-manager.io/http01-solver": "true"}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: taken}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(asker.Name).Create(ctx, solver, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err != nil {
		t.Errorf("ServeDefaultHostsUnder of the domain that is given, while a challenge for a default host is answered: %v", err)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
		t.Fatal(err)
	}
	if err := admin.NetworkingV1().Ingresses(asker.Name).Delete(ctx, solver.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	solver.ResourceVersion = ""
	if _, err := admin.NetworkingV1().Ingresses(bystander.Name).Create(ctx, solver, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	refusal := taken + ", the default host of " + asker.Name + "'s web, is a host of " + bystander.Name + " already; give that host up or rename the container"
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), domain); err == nil || err.Error() != refusal {
		t.Errorf("ServeDefaultHostsUnder with the host an Ingress of another app has, which carries the label of a challenge's: %v, want %q", err, refusal)
	}
	nothingGiven("a host of another app's Ingress with the label of a challenge's")
	under := asker
	under.Domain = domain
	if err := b.CheckOnCluster(within(t, time.Minute), under); err == nil || !strings.Contains(err.Error(), taken+" is a host of "+bystander.Name+" already") {
		t.Errorf("CheckOnCluster of the asking app under the domain: %v, want the refusal a domain gets", err)
	}
}

func TestADomainFailsWhenARequestForAnAppWhoseNamespaceIsThereAnswersNotFound(t *testing.T) {
	b := deployer(t)
	name := unique("status")
	deploy(t, b, asking(name, ""))
	underNoDomain(t, b)
	for _, part := range []string{"/ingresses/", "/configmaps/"} {
		config := rest.CopyConfig(adminConfig)
		answered := 0
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodPatch && r.Method != http.MethodPut || !strings.Contains(r.URL.Path, "/namespaces/"+name+part) {
					return rt.RoundTrip(r)
				}
				answered++
				body := `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the server could not find the requested resource","reason":"NotFound","code":404}`
				return &http.Response{StatusCode: http.StatusNotFound, Status: "404 Not Found", Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})
		})
		faulty, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := faulty.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err == nil || answered == 0 {
			t.Errorf("ServeDefaultHostsUnder with %d requests under %s of the app's namespace answered 404: %v, want one answered so and an error", answered, part, err)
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
	holder := model.App{Project: projectOf(name + "-holder"), Environment: environmentOf(name + "-holder"), Name: name + "-holder", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Host: name + "-web.c2.example.test", Replicas: 1}}}
	deploy(t, b, holder)
	hosts, listed := hostsOf(t, b, name), record(t, name)
	given, _ := ingressOf(t, name, "api.default-host")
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
	if now, _ := ingressOf(t, name, "api.default-host"); now == nil || now.ResourceVersion != given.ResourceVersion {
		t.Errorf("the refused calls changed the Ingress of a default host from\n%+v\nto\n%+v", given, now)
	}
}

func TestOnlyAServiceOfAnAppsOwnNamespaceMarkedTrueIsGivenADefaultHost(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	id := unique("gives")
	app := model.App{Project: projectOf(id), Environment: environmentOf(id), Name: id, Containers: []model.Container{
		{Name: "web", Image: "example.test/web:1", Port: 8080, DefaultHost: true, Replicas: 1},
		{Name: "off", Image: "example.test/web:1", Port: 8080, DefaultHost: true, Replicas: 1},
	}}
	deploy(t, b, app)
	underNoDomain(t, b)
	if _, err := admin.CoreV1().Services(id).Patch(ctx, id+"-off", types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/default-host":"false"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	elsewhere := id + "-elsewhere"
	createEnvironment(t, elsewhere)
	t.Cleanup(func() { admin.CoreV1().Namespaces().Delete(ctx, elsewhere, metav1.DeleteOptions{}) })
	for name, labels := range map[string]map[string]string{
		"off":            {"moostack.dev/app": id, "moostack.dev/container": "off", "moostack.dev/default-host": "true"},
		"without-labels": {"moostack.dev/default-host": "true"},
		"no-container":   {"moostack.dev/app": elsewhere, "moostack.dev/default-host": "true"},
	} {
		service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}}
		if _, err := admin.CoreV1().Services(elsewhere).Create(ctx, service, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for name, service := range map[string]corev1.ServiceSpec{"noport": {ClusterIP: "None"}, "x": {Ports: []corev1.ServicePort{{Port: 80}}}} {
		labels := map[string]string{"moostack.dev/app": id, "moostack.dev/container": strings.Replace(name, "x", "other", 1), "moostack.dev/default-host": "true"}
		if _, err := admin.CoreV1().Services(id).Create(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: id + "-" + name, Labels: labels}, Spec: service}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"noport.default-host", "x.default-host", "other.default-host"} {
		if _, ok := ingressOf(t, id, name); ok {
			t.Errorf("the app has the Ingress %s, of a Service without a port or one that is no container's", name)
		}
	}
	if list, err := admin.NetworkingV1().Ingresses(elsewhere).List(ctx, metav1.ListOptions{}); err != nil || len(list.Items) != 0 {
		t.Errorf("a namespace whose Services aren't a container's asking has the Ingresses %+v, %v", list.Items, err)
	}
	if _, ok := ingressOf(t, id, "off.default-host"); ok {
		t.Error("a container whose Service is marked false was given a default host")
	}
	if _, ok := ingressOf(t, id, "web.default-host"); !ok {
		t.Error("the container that asks was given no default host")
	}
}

func TestADomainPassesByAnAppThatIsBeingRemoved(t *testing.T) {
	ctx := context.Background()
	b := deployer(t)
	going, staying := unique("going"), unique("staying")
	deploy(t, b, asking(going, ""))
	deploy(t, b, asking(staying, ""))
	underNoDomain(t, b)
	services := admin.CoreV1().Services(going)
	if _, err := services.Patch(ctx, going+"-web", types.MergePatchType, []byte(`{"metadata":{"finalizers":["example.test/held"]}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	letGo := func() {
		services.Patch(ctx, going+"-web", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	}
	t.Cleanup(letGo)
	if err := b.Remove(within(t, 3*time.Second), refOf(going), func(orchestrator.Progress) {}); err == nil {
		t.Fatal("Remove succeeded with a Service of the app held")
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Errorf("ServeDefaultHostsUnder beside an app that is being removed: %v", err)
	}
	if _, ok := ingressOf(t, staying, "web.default-host"); !ok {
		t.Error("the app that stays was given no default host")
	}
	if _, ok := ingressOf(t, going, "web.default-host"); ok {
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
				if strings.HasSuffix(r.URL.Path, "/services") {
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
		if _, ok := ingressOf(t, staying, "web.default-host"); ok != (domain != "") {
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
	if _, ok := ingressOf(t, name, "web.default-host"); ok {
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
				want = []string{name + "-api." + domain, name + ".example.test", name + "-web." + domain}
			}
			if got := hostsOf(t, b, name); !slices.Equal(got, want) {
				t.Errorf("after ServeDefaultHostsUnder(%q) run until it succeeded the hosts are %q, want %q", domain, got, want)
			}
		}
	}
	before := []string{name + "-api.c1.example.test", name + ".example.test", name + "-web.c1.example.test"}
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
		cleared(t, app)
		kubelet(t, app)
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
					c.Host = apps[rng.IntN(len(apps))] + "-" + containers[rng.IntN(len(containers))] + "." + domains[1+rng.IntN(2)]
					if slices.Contains(hosts, c.Host) {
						c.Host = ""
						break
					}
					hosts = append(hosts, c.Host)
				case 1:
					c.DefaultHost = true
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
	createApp(t, id, id)
	t.Cleanup(func() {
		admin.CoreV1().Namespaces().Delete(ctx, id, metav1.DeleteOptions{})
		untilGone(t, id)
	})
	underNoDomain(t, b)
	made := 0
	for _, hosts := range []int{50, 500} {
		for ; made < hosts; made++ {
			container := fmt.Sprintf("c%d", made)
			labels := map[string]string{"moostack.dev/app": id, "moostack.dev/container": container, "moostack.dev/default-host": "true"}
			service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: id + "-" + container, Labels: labels}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}}
			if _, err := admin.CoreV1().Services(id).Create(ctx, service, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		for _, domain := range []string{"c1.example.test", "c2.example.test", ""} {
			start := time.Now()
			if err := b.ServeDefaultHostsUnder(within(t, 2*time.Minute), domain); err != nil {
				t.Fatalf("ServeDefaultHostsUnder(%q) with %d default hosts: %v", domain, hosts, err)
			}
			took := time.Since(start)
			list, err := admin.NetworkingV1().Ingresses(id).List(ctx, metav1.ListOptions{})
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
	f.Fuzz(func(t *testing.T, app, container string, port int, domain string) {
		host, err := orchestrator.DefaultHostUnder(app, container, domain)
		if err != nil || orchestrator.CheckHost(app+"."+container) != nil || strings.Contains(app+container, ".") || port < 1 || port > 65535 {
			return
		}
		text := k3s.DefaultHostIngress("acme-main", app, container, port, host)
		documents := yaml.NewDecoder(strings.NewReader(text))
		var ingress struct {
			Kind     string
			Metadata struct {
				Name, Namespace string
				Labels          map[string]string
				Annotations     map[string]string
			}
			Spec struct {
				IngressClassName string `yaml:"ingressClassName"`
				TLS              []struct {
					Hosts      []string
					SecretName string `yaml:"secretName"`
				}
				Rules []struct {
					Host string
					HTTP struct {
						Paths []struct {
							Path    string
							Backend struct {
								Service struct {
									Name string
									Port struct{ Number int }
								}
							}
						}
					}
				}
			}
		}
		if err := documents.Decode(&ingress); err != nil {
			t.Fatalf("the Ingress of %s's %s at %s isn't YAML: %v\n%s", app, container, host, err, text)
		}
		if err := documents.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			t.Fatalf("the Ingress of %s's %s at %s is followed by another document (%v):\n%s", app, container, host, err, text)
		}
		m, spec := ingress.Metadata, ingress.Spec
		if ingress.Kind != "Ingress" || m.Name != app+"-"+container+".default-host" || m.Namespace != "acme-main" ||
			!maps.Equal(m.Labels, map[string]string{"moostack.dev/app": app, "moostack.dev/container": container}) ||
			!maps.Equal(m.Annotations, map[string]string{"cert-manager.io/cluster-issuer": "moostack"}) ||
			spec.IngressClassName != "traefik" || len(spec.TLS) != 1 || !slices.Equal(spec.TLS[0].Hosts, []string{host}) || spec.TLS[0].SecretName != app+"-"+container+".default-host-tls" ||
			len(spec.Rules) != 1 || spec.Rules[0].Host != host || len(spec.Rules[0].HTTP.Paths) != 1 || spec.Rules[0].HTTP.Paths[0].Path != "/" ||
			spec.Rules[0].HTTP.Paths[0].Backend.Service.Name != app+"-"+container || spec.Rules[0].HTTP.Paths[0].Backend.Service.Port.Number != port {
			t.Fatalf("the Ingress of %s's %s at %s, port %d, reads back as %+v:\n%s", app, container, host, port, ingress, text)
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
	ns := unique("shared")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	one, two := inEnvironment(ns, shop("one")), inEnvironment(ns, shop("two"))
	for _, app := range []model.App{one, two} {
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", app.Name, err)
		}
	}
	ctx := context.Background()
	namespace, err := admin.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if want := map[string]string{"moostack.dev/project": projectOf(ns), "moostack.dev/environment": environmentOf(ns), "kubernetes.io/metadata.name": ns}; err != nil || !maps.Equal(namespace.Labels, want) {
		t.Fatalf("the namespace: %v, labels %v, want those of the project and the environment alone", err, namespace.Labels)
	}
	own := func(name string) []string {
		return []string{"ConfigMap/" + name + ".objects", "Deployment/" + name + "-web", "Deployment/" + name + "-worker", "Ingress/" + name + "-web", "Secret/" + name + ".secrets", "Service/" + name + "-web"}
	}
	for _, name := range []string{"one", "two"} {
		if got := slices.Sorted(maps.Keys(versions(t, ns, name))); !slices.Equal(got, own(name)) {
			t.Errorf("of %s the namespace has %q, want %q", name, got, own(name))
		}
		m, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
		want := []string{"Deployment.apps/" + name + "-web", "Deployment.apps/" + name + "-worker", "Ingress.networking.k8s.io/" + name + "-web", "Secret/" + name + ".secrets", "Service/" + name + "-web"}
		if got := slices.Sorted(slices.Values(strings.Fields(m.Data["objects"]))); err != nil || !slices.Equal(got, want) {
			t.Errorf("the record of %s lists %q, %v, want its own objects alone, %q", name, got, err, want)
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
	both := []string{"one 3/3 [one.example.test]", "two 3/3 [two.example.test]"}
	for deadline := time.Now().Add(30 * time.Second); !slices.Equal(states(), both); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("Apps has %q of the environment, want %q", states(), both)
		}
	}

	before := versions(t, ns, "two")
	one.Containers = one.Containers[:1]
	if err := b.Deploy(within(t, time.Minute), one, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy of one without its worker: %v", err)
	}
	if got, want := slices.Sorted(maps.Keys(versions(t, ns, "one"))), slices.DeleteFunc(own("one"), func(o string) bool { return o == "Deployment/one-worker" }); !slices.Equal(got, want) {
		t.Errorf("after a deploy without the worker the namespace has %q of one, want %q", got, want)
	}
	if after := versions(t, ns, "two"); !maps.Equal(after, before) {
		t.Errorf("a deploy of one changed the objects of two from\n%v to\n%v", before, after)
	}

	if err := b.Remove(within(t, time.Minute), one.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove of one: %v", err)
	}
	if left := versions(t, ns, "one"); len(left) != 0 {
		t.Errorf("the removal of one left %v", left)
	}
	if after := versions(t, ns, "two"); !maps.Equal(after, before) {
		t.Errorf("the removal of one changed the objects of two from\n%v to\n%v", before, after)
	}
	if got := states(); !slices.Equal(got, both[1:]) {
		t.Errorf("after the removal of one Apps has %q of the environment, want %q", got, both[1:])
	}
	if terminating(t, ns) {
		t.Error("the removal of one deletes the namespace")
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
	if after := versions(t, ns, "two"); !maps.Equal(after, before) {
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
	left, err := admin.CoreV1().ConfigMaps(ns).List(ctx, metav1.ListOptions{LabelSelector: appLabel})
	if err != nil || len(left.Items) != 0 || terminating(t, ns) {
		t.Errorf("with both removed the namespace has %d ConfigMaps of an app, %v, and is being deleted: %t; want it kept, empty", len(left.Items), err, terminating(t, ns))
	}
}

func TestAnAppDeployedToTwoEnvironmentsOfItsProjectIsTwoApps(t *testing.T) {
	t.Parallel()
	project := unique("twice")
	b := deployer(t)
	var apps []model.App
	for _, environment := range []string{"staging", "prod"} {
		ns := project + "-" + environment
		cleared(t, ns)
		kubelet(t, ns)
		app := web("web", 1)
		app.Project, app.Environment = project, environment
		app.Containers[0].Port, app.Containers[0].Host = 80, environment+"."+project+".example.test"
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
	before := versions(t, project+"-prod", "web")
	if err := b.Remove(within(t, time.Minute), apps[0].Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove from staging: %v", err)
	}
	if got := listed(); !slices.Equal(got, both[:1]) {
		t.Errorf("after the removal from staging Apps has %q of the project, want %q", got, both[:1])
	}
	if after := versions(t, project+"-prod", "web"); !maps.Equal(after, before) || len(before) == 0 {
		t.Errorf("the removal from staging changed the objects of prod from\n%v to\n%v", before, after)
	}
}

func TestADeployIsRefusedForANamespaceOfAnotherProjectAndEnvironmentWithNothingApplied(t *testing.T) {
	id := unique("clash")
	ns := id + "-eu-prod"
	cleared(t, ns)
	b := deployer(t)
	there := web("web", 1)
	there.Project, there.Environment = id+"-eu", "prod"
	kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), there, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	before := versions(t, ns, "web")
	other := web("api", 1)
	other.Project, other.Environment = id, "eu-prod"
	want := "the cluster has " + id + "-eu's environment prod, named as " + id + "'s environment eu-prod is; name the project or the environment otherwise"
	if err := b.CheckOnCluster(within(t, time.Minute), other); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of an app for the namespace of another project and environment: %v, want %q", err, want)
	}
	var steps []orchestrator.Step
	err := b.Deploy(within(t, time.Minute), other, starts(&steps))
	if err == nil || err.Error() != want {
		t.Errorf("Deploy into the namespace of another project and environment: %v, want %q", err, want)
	}
	if left := versions(t, ns, "api"); len(left) != 0 || slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("the refused deploy applied %v and told the steps %v", left, steps)
	}
	if after := versions(t, ns, "web"); !maps.Equal(after, before) {
		t.Errorf("the refused deploy changed the app that is there from\n%v to\n%v", before, after)
	}
	for name, err := range map[string]error{
		"Remove": b.Remove(within(t, time.Minute), other.Ref(), func(orchestrator.Progress) {}),
		"Logs":   b.Logs(within(t, time.Minute), model.AppRef{Project: id, Environment: "eu-prod", Name: "web"}, orchestrator.LogOptions{}, io.Discard),
	} {
		if !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("%s of an app of the other project and environment: %v, want ErrNoApp", name, err)
		}
	}
}

func TestAPodIsOfTheAppThatWhatControlsItIsOfWhateverItsOwnLabelsSay(t *testing.T) {
	ns := unique("owned")
	cleared(t, ns)
	kubelet(t, ns)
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
	for _, app := range []model.App{inEnvironment(ns, manifestsOf(t, "own", deployment, sly, old)), inEnvironment(ns, web("shop", 1))} {
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", app.Name, err)
		}
	}
	createApp(t, ns, "charted")
	one := int32(1)
	tick := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "tick", Annotations: map[string]string{"meta.helm.sh/release-name": ns + "-charted", "meta.helm.sh/release-namespace": ns}},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "tick"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "tick"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "tick", Image: "example.test/tick"}}},
			},
		},
	}
	if _, err := admin.AppsV1().Deployments(ns).Create(context.Background(), tick, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	pod(t, ns, "bare", "", container{name: "bare", image: "example.test/bare", state: running})

	ran := func() []string {
		t.Helper()
		all, err := backend(t).Running(within(t, time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range all {
			if strings.HasPrefix(r.ID, ns+"/") {
				out = append(out, r.Container+" of "+r.Ref().String())
			}
		}
		slices.Sort(out)
		return out
	}
	in := func(app string) string { return " of " + projectOf(ns) + "/" + environmentOf(ns) + "/" + app }
	want := []string{"bare of //", "old" + in("own"), "sly" + in("own"), "tick" + in("charted"), "web" + in("own"), "web" + in("own"), "web" + in("shop")}
	for deadline := time.Now().Add(time.Minute); !slices.Equal(ran(), want); time.Sleep(300 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the running containers of the namespace are\n%q, want\n%q", ran(), want)
		}
	}

	for app, pods := range map[string][]string{"own": {"old", "sly", "web", "web"}, "shop": {"shop-web"}, "charted": {"tick"}} {
		logged, kubelet := logging(t, nil)
		ref := refOf(ns)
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

func TestADeployOfAChartIsRefusedForAHelmChartOfAnotherAppWithNothingApplied(t *testing.T) {
	id := unique("chartclash")
	theirs := map[string]any{"moostack.dev/project": id, "moostack.dev/environment": "prod-web", appLabel: "api"}
	there := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "helm.cattle.io/v1",
		"kind":       "HelmChart",
		"metadata":   map[string]any{"name": id + "-prod-web-api", "namespace": "kube-system", "labels": theirs, "finalizers": []any{"example.test/kept"}},
		"spec":       map[string]any{"chart": "none", "targetNamespace": id + "-prod-web"},
	}}
	charts := objects.Resource(helmCharts).Namespace("kube-system")
	if _, err := charts.Create(context.Background(), there, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		charts.Patch(context.Background(), there.GetName(), types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		charts.Delete(context.Background(), there.GetName(), metav1.DeleteOptions{})
	})
	cleared(t, id+"-prod")
	app := chartOf(t, "web-api", "one")
	app.Project, app.Environment = id, "prod"
	want := "the cluster has a chart " + id + "-prod-web-api that isn't the one of " + id + "/prod/web-api; name the project, the environment or the app otherwise"
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of a chart named as another app's: %v, want %q", err, want)
	}
	absent(t, id+"-prod")
	var steps []orchestrator.Step
	err := deployer(t).Deploy(within(t, time.Minute), app, starts(&steps))
	if err == nil || err.Error() != want {
		t.Errorf("Deploy of a chart named as another app's: %v, want %q", err, want)
	}
	absent(t, id+"-prod")
	if slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("the steps told were %v, want no wait for a refused app", steps)
	}
	now, err := charts.Get(context.Background(), there.GetName(), metav1.GetOptions{})
	if err != nil || now.GetDeletionTimestamp() != nil || !maps.Equal(now.GetLabels(), map[string]string{"moostack.dev/project": id, "moostack.dev/environment": "prod-web", appLabel: "api"}) ||
		now.GetGeneration() != 1 {
		t.Errorf("the HelmChart of the other app after the refused deploy: %v, %+v; want it as it was", err, now)
	}
}

func TestARemovalDeletesTheCertificatesSecretsAndTheClaimsOfTheAppsStatefulSetsAndNoOther(t *testing.T) {
	t.Parallel()
	ns := unique("leftovers")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	ctx := context.Background()
	const withClaims = `apiVersion: apps/v1
kind: StatefulSet
metadata: {name: db}
spec:
  serviceName: db
  replicas: 2
  selector: {matchLabels: {app: db}}
  template:
    metadata: {labels: {app: db}}
    spec: {containers: [{name: db, image: example.test/db, volumeMounts: [{name: data, mountPath: /data}]}]}
  volumeClaimTemplates:
    - metadata: {name: data}
      spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Mi}}}`
	const ingress = `apiVersion: networking.k8s.io/v1
kind: Ingress
metadata: {name: front}
spec:
  tls: [{hosts: [front.example.test], secretName: brought}]
  rules: [{host: front.example.test}]`
	const wide = `apiVersion: networking.k8s.io/v1
kind: Ingress
metadata: {name: %s}
spec:
  tls: [{hosts: [%[1]s.wide.example.test], secretName: wildcard}, {hosts: [%[1]s.example.test]}]
  rules: [{host: %[1]s.wide.example.test}]`
	going := []model.App{inEnvironment(ns, shop("shop")), inEnvironment(ns, manifestsOf(t, "data", withClaims, ingress, fmt.Sprintf(wide, "one")))}
	staying := inEnvironment(ns, shop("blog"))
	for _, app := range append(going, staying, inEnvironment(ns, manifestsOf(t, "keeps", fmt.Sprintf(wide, "two")))) {
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", app.Name, err)
		}
	}
	issued := map[string]string{"cert-manager.io/certificate-name": "x"}
	for name, annotations := range map[string]map[string]string{"shop-web-tls": issued, "blog-web-tls": issued, "wildcard": issued, "brought": nil} {
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: annotations}}
		if _, err := admin.CoreV1().Secrets(ns).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	claims := admin.CoreV1().PersistentVolumeClaims(ns)
	stray := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-db-old"},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Mi")}},
		},
	}
	if _, err := claims.Create(ctx, stray, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	named := func() []string {
		t.Helper()
		var names []string
		list, err := claims.List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range list.Items {
			if c.DeletionTimestamp == nil {
				names = append(names, "claim/"+c.Name)
			}
		}
		secrets, err := admin.CoreV1().Secrets(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range secrets.Items {
			names = append(names, "secret/"+s.Name)
		}
		slices.Sort(names)
		return names
	}
	all := []string{"claim/data-db-0", "claim/data-db-1", "claim/data-db-old", "secret/blog-web-tls", "secret/blog.secrets", "secret/brought", "secret/shop-web-tls", "secret/shop.secrets", "secret/wildcard"}
	for deadline := time.Now().Add(30 * time.Second); !slices.Equal(named(), all); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("before the removals the namespace has %q, want %q", named(), all)
		}
	}
	before := versions(t, ns, "blog")
	for _, app := range going {
		if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove of %s: %v", app.Name, err)
		}
	}
	if got, want := named(), []string{"claim/data-db-old", "secret/blog-web-tls", "secret/blog.secrets", "secret/brought", "secret/wildcard"}; !slices.Equal(got, want) {
		t.Errorf("after the removals the namespace has %q, want %q", got, want)
	}
	if after := versions(t, ns, "blog"); !maps.Equal(after, before) {
		t.Errorf("the removals changed the objects of blog from\n%v to\n%v", before, after)
	}
}

func TestSequencesOfDeploysAndRemovalsOfTwoAppsOfOneEnvironmentLeaveEachWhatItsOwnLastDeployHad(t *testing.T) {
	t.Parallel()
	ns := unique("pairs")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	rng := rand.New(rand.NewPCG(11, 16))
	t.Logf("the generator's seed is 11, 16")
	containers := []string{"web", "api", "web-api"}
	has := map[string][]string{}
	last := map[string]map[string]string{}
	for step := range 24 {
		name := []string{"shop", "shop-web"}[rng.IntN(2)]
		other := map[string]string{"shop": "shop-web", "shop-web": "shop"}[name]
		app := inEnvironment(ns, model.App{Name: name})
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
				if rng.IntN(2) == 0 && !(name == "shop-web" && c == "api") {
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
			want = append(want, "ConfigMap/"+name+".objects")
			for _, c := range names {
				want = append(want, "Deployment/"+name+"-"+c, "Service/"+name+"-"+c)
			}
			slices.Sort(want)
		}
		now := versions(t, ns, name)
		if got := slices.Sorted(maps.Keys(now)); !slices.Equal(got, want) {
			t.Fatalf("step %d: of %s the namespace has %q, want %q", step, name, got, want)
		}
		last[name] = now
		if theirs := versions(t, ns, other); !maps.Equal(theirs, last[other]) {
			t.Fatalf("step %d: an operation on %s changed what the namespace has of %s from\n%v to\n%v", step, name, other, last[other], theirs)
		}
	}
	if len(has) == 0 {
		t.Log("the sequence ended with no app deployed")
	}
}

func TestADeployIsRefusedForAnObjectOfAnotherAppOfItsEnvironmentWithNothingApplied(t *testing.T) {
	ns := unique("taken")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	ctx := context.Background()
	owners := []model.App{inEnvironment(ns, manifestsOf(t, "one", configMap)), inEnvironment(ns, web("shop", 1))}
	owners[1].Containers[0].Name = "web-api"
	for _, app := range owners {
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", app.Name, err)
		}
	}
	released := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "released", Annotations: map[string]string{"meta.helm.sh/release-name": ns + "-charted", "meta.helm.sh/release-namespace": ns}}}
	if _, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, released, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	joined := inEnvironment(ns, web("shop-web", 1))
	joined.Containers[0].Name = "api"
	before := map[string]map[string]string{"one": versions(t, ns, "one"), "shop": versions(t, ns, "shop")}
	for _, c := range []struct {
		app  model.App
		want string
	}{
		{inEnvironment(ns, manifestsOf(t, "two", deployment, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings}\ndata: {a: c}")), "configmap/settings is one's; name two's otherwise"},
		{inEnvironment(ns, manifestsOf(t, "two", deployment, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: released}")), "configmap/released is charted's; name two's otherwise"},
		{joined, "deployment/shop-web-api is shop's; name shop-web's otherwise"},
	} {
		if err := b.CheckOnCluster(within(t, time.Minute), c.app); err == nil || err.Error() != c.want {
			t.Errorf("CheckOnCluster of %s with an object of another app: %v, want %q", c.app.Name, err, c.want)
		}
		var steps []orchestrator.Step
		err := b.Deploy(within(t, time.Minute), c.app, starts(&steps))
		if err == nil || err.Error() != c.want {
			t.Errorf("Deploy of %s with an object of another app: %v, want %q", c.app.Name, err, c.want)
		}
		if slices.Contains(steps, orchestrator.WaitingForReady) {
			t.Errorf("the steps told for %s were %v, want no wait for a refused app", c.app.Name, steps)
		}
		if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf(c.app.Name), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("the record of %s after its refused deploy: %v, want none", c.app.Name, err)
		}
		if left := versions(t, ns, c.app.Name); len(left) != 0 {
			t.Errorf("the refused deploy of %s applied %v", c.app.Name, left)
		}
	}
	for app, was := range before {
		if now := versions(t, ns, app); !maps.Equal(now, was) {
			t.Errorf("the refused deploys changed the objects of %s from\n%v to\n%v", app, was, now)
		}
	}
	for _, owner := range owners {
		if err := b.CheckOnCluster(within(t, time.Minute), owner); err != nil {
			t.Errorf("CheckOnCluster of %s, whose objects are its own: %v", owner.Name, err)
		}
	}
	if now, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, "released", metav1.GetOptions{}); err != nil || len(now.Labels) != 0 {
		t.Errorf("the ConfigMap of the chart's release after the refused deploy: %v, labelled %v; want it as it was", err, now.Labels)
	}
}

func TestADeployAndARemovalLeaveAnObjectOfTheAppsRecordThatIsAnotherApps(t *testing.T) {
	ns := unique("relabelled")
	cleared(t, ns)
	b := deployer(t)
	ctx := context.Background()
	const extra = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: extra}"
	app := inEnvironment(ns, manifestsOf(t, "one", configMap, extra))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	others := func(name string) {
		t.Helper()
		patch := []byte(`{"metadata":{"labels":{"` + appLabel + `":"two"}}}`)
		if _, err := admin.CoreV1().ConfigMaps(ns).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	others("extra")
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "one", configMap)), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy without the object that is another app's: %v", err)
	}
	others("settings")
	if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	for _, name := range []string{"extra", "settings"} {
		if m, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{}); err != nil || m.DeletionTimestamp != nil {
			t.Errorf("the ConfigMap %s of another app: %v, want it left", name, err)
		}
	}
	if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("one"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the record of the app removed: %v, want none", err)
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
	if claim, err := admin.CoreV1().PersistentVolumeClaims(name).Get(context.Background(), name+"-db-data", metav1.GetOptions{}); !apierrors.IsNotFound(err) && (err != nil || claim.DeletionTimestamp == nil) {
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

func TestAFirstDeployOfAChartThatFailsLeavesNoChartWithoutARecord(t *testing.T) {
	charts := objects.Resource(helmCharts).Namespace("kube-system")
	name := unique("norecord")
	cleared(t, name)
	if err := failingAt(t, http.MethodPost, "/configmaps").Deploy(within(t, time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {}); err == nil {
		t.Fatal("Deploy whose record can't be written: no error")
	}
	if _, err := charts.Get(context.Background(), chartNamed(name), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the HelmChart after a deploy whose record couldn't be written: %v, want none", err)
	}
	name = unique("nochart")
	cleared(t, name)
	if err := failingAt(t, http.MethodPost, "/helmcharts").Deploy(within(t, time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {}); err == nil {
		t.Fatal("Deploy whose chart can't be applied: no error")
	}
	if err := deployer(t).Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Remove after a deploy whose chart couldn't be applied: %v", err)
	}
	gone(t, name)
}

func TestADeployOfAChartWhoseHelmChartCarriesALabelOfAnothersIsTaken(t *testing.T) {
	name := unique("teamed")
	b := deployer(t)
	charted(t, b, name)
	charts := objects.Resource(helmCharts).Namespace("kube-system")
	if _, err := charts.Patch(context.Background(), chartNamed(name), types.MergePatchType, []byte(`{"metadata":{"labels":{"team":"ops"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	helm(t, name, corev1.PodSucceeded)
	if err := b.Deploy(within(t, 2*time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy over the app's HelmChart with a label of another's: %v", err)
	}
	if now, err := charts.Get(context.Background(), chartNamed(name), metav1.GetOptions{}); err != nil || now.GetLabels()["team"] != "ops" {
		t.Errorf("the HelmChart after the deploy: %v, labelled %v; want the label kept", err, now.GetLabels())
	}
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
	if _, err := admin.NetworkingV1().Ingresses(name).Create(context.Background(), solver, metav1.CreateOptions{}); err != nil {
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
	deploy(t, deployer(t), asking(name, ""))
	underNoDomain(t, deployer(t))
	var once sync.Once
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			res, err := rt.RoundTrip(r)
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/ingresses/"+name+"-web.default-host") {
				once.Do(func() {
					if err := admin.CoreV1().ConfigMaps(name).Delete(context.Background(), k3s.RecordOf(name), metav1.DeleteOptions{}); err != nil {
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
		if _, ok := ingressOf(t, name, container+".default-host"); ok {
			t.Errorf("%s of the app without a record has the Ingress of a default host", container)
		}
	}
	if left := record(t, name); left != nil {
		t.Errorf("the app has a record again, which lists %q", left)
	}
}

func TestADeployIsRefusedForAConfigMapOfAnotherAppNamedAsItsRecord(t *testing.T) {
	ns := unique("squatted")
	cleared(t, ns)
	b := deployer(t)
	theirs := "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: " + k3s.RecordOf("shop") + "}\ndata: {objects: Secret/billing.secrets}"
	billing := inEnvironment(ns, manifestsOf(t, "billing", theirs))
	billing.Secrets = map[string]string{"KEY": "value"}
	if err := b.Deploy(within(t, time.Minute), billing, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	before := versions(t, ns, "billing")
	want := "configmap/shop.objects is billing's; name shop's otherwise"
	if err := b.CheckOnCluster(within(t, time.Minute), inEnvironment(ns, web("shop", 1))); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of an app whose record's name another app's ConfigMap has: %v, want %q", err, want)
	}
	err := b.Deploy(within(t, time.Minute), inEnvironment(ns, web("shop", 1)), func(orchestrator.Progress) {})
	if err == nil || err.Error() != want {
		t.Errorf("Deploy of an app whose record's name another app's ConfigMap has: %v, want %q", err, want)
	}
	if after := versions(t, ns, "billing"); !maps.Equal(after, before) {
		t.Errorf("the refused deploy changed the objects of billing from\n%v to\n%v", before, after)
	}
	if left := versions(t, ns, "shop"); len(left) != 0 {
		t.Errorf("the refused deploy applied %v", left)
	}
	ref := refOf(ns)
	ref.Name = "shop"
	if err := b.Remove(within(t, time.Minute), ref, func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Remove of the app that was refused: %v, want ErrNoApp", err)
	}
}

func TestADomainIsRefusedForAnIngressOfAnotherAppNamedAsADefaultHostsAndNoDomainLeavesIt(t *testing.T) {
	ns := unique("named")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	underNoDomain(t, b)
	theirs := "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: shop-web.default-host}\nspec:\n  rules: [{host: theirs.example.test}]"
	other := inEnvironment(ns, manifestsOf(t, "other", theirs))
	asks := inEnvironment(ns, asking("shop", ""))
	for _, app := range []model.App{asks, other} {
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", app.Name, err)
		}
	}
	defer func() {
		if err := b.Remove(within(t, time.Minute), other.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Remove: %v", err)
		}
	}()
	before := versions(t, ns, "other")
	err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test")
	if want := "ingress/shop-web.default-host is other's; name it otherwise, or give shop's web no default host"; err == nil || err.Error() != want {
		t.Errorf("ServeDefaultHostsUnder: %v, want %q", err, want)
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Get(context.Background(), "shop-api.default-host", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the Ingress of api's default host after the refused domain: %v, want none", err)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
		t.Errorf("ServeDefaultHostsUnder without a domain: %v", err)
	}
	if after := versions(t, ns, "other"); !maps.Equal(after, before) || len(before) == 0 {
		t.Errorf("the domains changed the objects of the other app from\n%v to\n%v", before, after)
	}
}

func TestARemovalRunAgainLeavesACertificatesSecretAnotherAppsIngressNamesSinceTheFirst(t *testing.T) {
	t.Parallel()
	ns := unique("retried")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	ctx := context.Background()
	going := inEnvironment(ns, shop("shop"))
	if err := b.Deploy(within(t, time.Minute), going, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "shop-web-tls", Annotations: map[string]string{"cert-manager.io/certificate-name": "x"}}}
	if _, err := admin.CoreV1().Secrets(ns).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := failingAt(t, http.MethodDelete, "/deployments/shop-web").Remove(within(t, time.Minute), going.Ref(), func(orchestrator.Progress) {}); err == nil {
		t.Fatal("Remove whose deletions fail: no error")
	}
	m, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("shop"), metav1.GetOptions{})
	if err != nil || !strings.Contains(m.Data["objects"], "Secret/shop-web-tls") {
		t.Fatalf("the record after the failed removal: %v, %q; want it to list the certificate's Secret", err, m.Data["objects"])
	}
	const uses = "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: uses}\nspec:\n  tls: [{hosts: [uses.example.test], secretName: shop-web-tls}]\n  rules: [{host: uses.example.test}]"
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "other", uses)), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := b.Remove(within(t, time.Minute), going.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove again: %v", err)
	}
	if s, err := admin.CoreV1().Secrets(ns).Get(ctx, "shop-web-tls", metav1.GetOptions{}); err != nil || s.DeletionTimestamp != nil {
		t.Errorf("the Secret another app's Ingress names since: %v, want it left", err)
	}
	if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("shop"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the record of the app removed: %v, want none", err)
	}
}

func TestARemovalDeletesWhatWasMadeForObjectsAnEarlierDeployDropped(t *testing.T) {
	ns := unique("dropped")
	cleared(t, ns)
	kubelet(t, ns)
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
	const ingress = "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: front}\nspec:\n  tls: [{hosts: [front.example.test], secretName: front-tls}]\n  rules: [{host: front.example.test}]"
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "data", configMap, set, ingress)), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "front-tls", Annotations: map[string]string{"cert-manager.io/certificate-name": "x"}}}
	if _, err := admin.CoreV1().Secrets(ns).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	made := func() (claim, secret bool) {
		t.Helper()
		c, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data-db-0", metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
		s, err2 := admin.CoreV1().Secrets(ns).Get(ctx, "front-tls", metav1.GetOptions{})
		if err2 != nil && !apierrors.IsNotFound(err2) {
			t.Fatal(err2)
		}
		return err == nil && c.DeletionTimestamp == nil, err2 == nil && s.DeletionTimestamp == nil
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		if claim, _ := made(); claim {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the StatefulSet made no claim")
		}
	}
	app := inEnvironment(ns, manifestsOf(t, "data", configMap))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if claim, secret := made(); !claim || !secret {
		t.Errorf("after the deploy without the StatefulSet and the Ingress the claim is there: %t, and the certificate's Secret: %t; want both left", claim, secret)
	}
	if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if claim, secret := made(); claim || secret {
		t.Errorf("after the removal the claim is there: %t, and the certificate's Secret: %t; want both deleted", claim, secret)
	}
}

func TestARemovalDoesntWaitForAPodOfTheAppThatNothingDeletes(t *testing.T) {
	t.Parallel()
	ns := unique("staying")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	app := inEnvironment(ns, web("shop", 1))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	pod(t, ns, "bare", "shop", container{name: "bare", image: "example.test/bare", state: running})
	start := time.Now()
	var told []string
	if err := b.Remove(within(t, 2*time.Minute), app.Ref(), func(p orchestrator.Progress) { told = append(told, p.Item) }); err != nil {
		t.Errorf("Remove of an app with a pod that nothing deletes: %v", err)
	}
	if slices.Contains(told, "pod/bare") || !slices.Contains(told, "web") {
		t.Errorf("the removal told the items %q, want web and not the pod it leaves", told)
	}
	if took := time.Since(start); took > time.Minute {
		t.Errorf("the removal took %s", took)
	}
	if p, err := admin.CoreV1().Pods(ns).Get(context.Background(), "bare", metav1.GetOptions{}); err != nil || p.DeletionTimestamp != nil {
		t.Errorf("the pod that isn't of the app's record: %v, want it left", err)
	}
}

func TestADeployDropsFromItsRecordAClaimThatIsAnotherApps(t *testing.T) {
	t.Parallel()
	name := unique("handed")
	b := deployer(t)
	app := model.App{Project: projectOf(name), Environment: environmentOf(name), Name: name, Containers: []model.Container{{
		Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}},
	}}}
	deploy(t, b, app)
	patch := []byte(`{"metadata":{"labels":{"` + appLabel + `":"other"}}}`)
	if _, err := admin.CoreV1().PersistentVolumeClaims(name).Patch(context.Background(), name+"-db-data", types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	app.Containers[0].Volumes = nil
	deploy(t, b, app)
	if got, want := record(t, name), []string{"Deployment.apps/db"}; !slices.Equal(got, want) {
		t.Errorf("the record lists %q, want %q", got, want)
	}
	if claim, err := admin.CoreV1().PersistentVolumeClaims(name).Get(context.Background(), name+"-db-data", metav1.GetOptions{}); err != nil || claim.DeletionTimestamp != nil {
		t.Errorf("the claim that is another app's: %v, want it left", err)
	}
}

func TestADeployUnchangedLeavesACertificatesSecretThatCarriesTheAppsLabel(t *testing.T) {
	t.Parallel()
	name := unique("issued")
	b := deployer(t)
	deploy(t, b, shop(name))
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: name + "-web-tls", Labels: map[string]string{appLabel: name}, Annotations: map[string]string{"cert-manager.io/certificate-name": "x"},
	}}
	created, err := admin.CoreV1().Secrets(name).Create(context.Background(), secret, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		deploy(t, b, shop(name))
		now, err := admin.CoreV1().Secrets(name).Get(context.Background(), secret.Name, metav1.GetOptions{})
		if err != nil || now.UID != created.UID || now.DeletionTimestamp != nil {
			t.Fatalf("the certificate's Secret after a deploy unchanged: %v, want it left", err)
		}
	}
	if err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CoreV1().Secrets(name).Get(context.Background(), secret.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the certificate's Secret after the removal: %v, want none", err)
	}
}

func TestARemovalLeavesAClaimThatAnotherAppsStatefulSetHasTaken(t *testing.T) {
	t.Parallel()
	ns := unique("adopted")
	cleared(t, ns)
	kubelet(t, ns)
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
	claimed := func() *corev1.PersistentVolumeClaim {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
			c, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data-db-0", metav1.GetOptions{})
			if err == nil {
				return c
			}
			if time.Now().After(deadline) {
				t.Fatalf("the StatefulSet's claim: %v", err)
			}
		}
	}
	first := inEnvironment(ns, manifestsOf(t, "first", configMap, set))
	if err := b.Deploy(within(t, time.Minute), first, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	made := claimed()
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "first", configMap)), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "second", set)), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := b.Remove(within(t, time.Minute), first.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if now := claimed(); now.UID != made.UID || now.DeletionTimestamp != nil {
		t.Errorf("the claim another app's StatefulSet has taken, after the removal of the app it was made for: deleted at %v, want it left", now.DeletionTimestamp)
	}
}

func TestADomainLeavesAnIngressOfNoAppNamedAsADefaultHosts(t *testing.T) {
	name := unique("released")
	b := deployer(t)
	deploy(t, b, asking(name, ""))
	underNoDomain(t, b)
	ctx := context.Background()
	theirs := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-web.default-host", Annotations: map[string]string{"meta.helm.sh/release-name": "theirs"}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "theirs.example.test"}}},
	}
	created, err := admin.NetworkingV1().Ingresses(name).Create(ctx, theirs, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.NetworkingV1().Ingresses(name).Delete(ctx, theirs.Name, metav1.DeleteOptions{})
	err = b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test")
	if want := "ingress/" + theirs.Name + " isn't " + name + "'s; name it otherwise, or give " + name + "'s web no default host"; err == nil || err.Error() != want {
		t.Errorf("ServeDefaultHostsUnder: %v, want %q", err, want)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
		t.Errorf("ServeDefaultHostsUnder without a domain: %v", err)
	}
	now, err := admin.NetworkingV1().Ingresses(name).Get(ctx, theirs.Name, metav1.GetOptions{})
	if err != nil || now.DeletionTimestamp != nil || now.ResourceVersion != created.ResourceVersion {
		t.Errorf("the Ingress of no app after the domains: %v, want it as it was", err)
	}
}

func TestARemovalDeletesTheSecretOfADefaultHostsCertificateIssuedBeforeTheDomainWasTaken(t *testing.T) {
	name := unique("cleared")
	b := deployer(t)
	deploy(t, b, asking(name, ""))
	underNoDomain(t, b)
	ctx := context.Background()
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "c1.example.test"); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name + "-web.default-host-tls", Annotations: map[string]string{"cert-manager.io/certificate-name": "x"}}}
	if _, err := admin.CoreV1().Secrets(name).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
		t.Fatal(err)
	}
	if err := b.Remove(within(t, time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CoreV1().Secrets(name).Get(ctx, secret.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the Secret of the default host's certificate after the removal: %v, want none", err)
	}
}

func TestACertificatesSecretWithTheAppsLabelThatAnotherAppsIngressNamesIsLeftByADeployAndARemoval(t *testing.T) {
	t.Parallel()
	ns := unique("wildcard")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	ctx := context.Background()
	first := inEnvironment(ns, shop("shop"))
	if err := b.Deploy(within(t, time.Minute), first, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: "shop-web-tls", Labels: map[string]string{appLabel: "shop"}, Annotations: map[string]string{"cert-manager.io/certificate-name": "x"},
	}}
	created, err := admin.CoreV1().Secrets(ns).Create(ctx, secret, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Deploy(within(t, time.Minute), first, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	const uses = "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: uses}\nspec:\n  tls: [{hosts: [uses.example.test], secretName: shop-web-tls}]\n  rules: [{host: uses.example.test}]"
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "other", uses)), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	left := func(after string) {
		t.Helper()
		now, err := admin.CoreV1().Secrets(ns).Get(ctx, secret.Name, metav1.GetOptions{})
		if err != nil || now.UID != created.UID || now.DeletionTimestamp != nil {
			t.Errorf("the Secret another app's Ingress names, after %s: %v, want it left", after, err)
		}
	}
	first.Containers[0].Host = ""
	if err := b.Deploy(within(t, time.Minute), first, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	left("a deploy without the app's Ingress")
	if err := b.Remove(within(t, time.Minute), first.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	left("the app's removal")
}

func TestADeployIsRefusedForAnObjectOfAHelmReleaseThatIsNoApps(t *testing.T) {
	ns := unique("foreign")
	cleared(t, ns)
	createEnvironment(t, ns)
	ctx := context.Background()
	theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Annotations: map[string]string{"meta.helm.sh/release-name": "theirs"}}, Data: map[string]string{"a": "theirs"}}
	created, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, theirs, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	err = deployer(t).Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "one", configMap)), func(orchestrator.Progress) {})
	if want := "configmap/settings is of the Helm release theirs; name one's otherwise"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	now, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, "settings", metav1.GetOptions{})
	if err != nil || now.ResourceVersion != created.ResourceVersion {
		t.Errorf("the release's ConfigMap after the refused deploy: %v, want it as it was", err)
	}
	if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("one"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the record of the app after its refused deploy: %v, want none", err)
	}
}

func TestAWorkloadThatAnObjectOfTheAppsRecordControlsIsWaitedForCountedAndLogged(t *testing.T) {
	ns := unique("operated")
	cleared(t, ns)
	b := deployer(t)
	ctx := context.Background()
	const parent = "apiVersion: helm.cattle.io/v1\nkind: HelmChartConfig\nmetadata: {name: parent}\nspec: {}"
	app := inEnvironment(ns, manifestsOf(t, "one", parent))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	configs := schema.GroupVersionResource{Group: "helm.cattle.io", Version: "v1", Resource: "helmchartconfigs"}
	made, err := objects.Resource(configs).Namespace(ns).Get(ctx, "parent", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	one, yes := int32(1), true
	child := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "child", OwnerReferences: []metav1.OwnerReference{{APIVersion: "helm.cattle.io/v1", Kind: "HelmChartConfig", Name: "parent", UID: made.GetUID(), Controller: &yes}}},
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
	if err := b.Deploy(within(t, 6*time.Second), app, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), "one isn't ready: deployment child") ||
		!strings.Contains(err.Error(), "\npod child-") || !strings.Contains(err.Error(), "deployment/child: Scaled up replica set") {
		t.Errorf("Deploy with the Deployment not ready: %v, want it waited for, and listed with its pod and its events", err)
	}
	if got := state(); got != "0/1" {
		t.Errorf("the app's replicas are %s, want 0/1", got)
	}
	kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy with the Deployment ready: %v", err)
	}
	if got := state(); got != "1/1" {
		t.Errorf("the app's replicas are %s, want 1/1", got)
	}
	logged, kubelet := logging(t, nil)
	if err := logged.Logs(within(t, time.Minute), app.Ref(), orchestrator.LogOptions{Tail: 1}, io.Discard); err != nil || len(kubelet.asked()) != 1 {
		t.Errorf("Logs: %v, read of %q, want the Deployment's pod", err, kubelet.asked())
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
	if got, want := hosts("one"), []string{"1/1", ns + ".example.test"}; !slices.Equal(got, want) {
		t.Errorf("the app's replicas and hosts are %q, want %q", got, want)
	}
	atDefault := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "at-default", OwnerReferences: child.OwnerReferences},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "one-web.c6.example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, atDefault, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	asks := inEnvironment(ns, model.App{Name: "one", Domain: "c6.example.test", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, DefaultHost: true, Replicas: 1}}})
	if err := b.CheckOnCluster(within(t, time.Minute), asks); err != nil {
		t.Errorf("CheckOnCluster of the app with a default host that an Ingress of its own object serves: %v", err)
	}
	if err := admin.NetworkingV1().Ingresses(ns).Delete(ctx, "at-default", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	createApp(t, ns, "stale")
	stale, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("stale"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stale.Data = map[string]string{"objects": "HelmChartConfig.helm.cattle.io/parent"}
	if _, err := admin.CoreV1().ConfigMaps(ns).Update(ctx, stale, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if got, want := hosts("stale"), []string{"0/0"}; !slices.Equal(got, want) {
		t.Errorf("the replicas and hosts of the app whose record names another's object are %q, want %q", got, want)
	}
	ref := app.Ref()
	ref.Name = "stale"
	if err := b.Remove(within(t, time.Minute), ref, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Remove of that app: %v", err)
	}
	if got, want := hosts("one"), []string{"1/1", ns + ".example.test"}; !slices.Equal(got, want) {
		t.Errorf("after that app's removal the first app's replicas and hosts are %q, want %q", got, want)
	}
}

func TestAnAppWhoseDefaultHostAnIngressOfItsOwnChartServesIsNotRefused(t *testing.T) {
	name := unique("switched")
	cleared(t, name)
	createApp(t, name, name)
	ctx := context.Background()
	charted := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Annotations: map[string]string{"meta.helm.sh/release-name": chartNamed(name), "meta.helm.sh/release-namespace": name}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: name + "-web.c8.example.test"}}},
	}
	if _, err := admin.NetworkingV1().Ingresses(name).Create(ctx, charted, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	defer admin.NetworkingV1().Ingresses(name).Delete(ctx, "web", metav1.DeleteOptions{})
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), asking(name, "c8.example.test")); err != nil {
		t.Errorf("CheckOnCluster of an app whose default host its own chart's Ingress serves: %v", err)
	}
}

func TestADeployAndARemovalLeaveAnObjectOfTheAppsRecordThatAHelmReleaseHasSinceMade(t *testing.T) {
	ns := unique("replaced")
	cleared(t, ns)
	b := deployer(t)
	ctx := context.Background()
	const extra = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: extra}"
	app := inEnvironment(ns, manifestsOf(t, "one", configMap, extra))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	uids := map[string]types.UID{}
	for _, name := range []string{"settings", "extra"} {
		if err := admin.CoreV1().ConfigMaps(ns).Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{"meta.helm.sh/release-name": "theirs"}}}
		made, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, theirs, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		uids[name] = made.UID
	}
	const other = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: other}"
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "one", other)), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy without the two: %v", err)
	}
	m, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("one"), metav1.GetOptions{})
	if err != nil || m.Data["objects"] != "ConfigMap/other" {
		t.Errorf("the record after the deploy: %v, %q; want the app's one object", err, m.Data["objects"])
	}
	m.Data["objects"] = "ConfigMap/other\nConfigMap/settings\nConfigMap/extra"
	if _, err := admin.CoreV1().ConfigMaps(ns).Update(ctx, m, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	for name, uid := range uids {
		if now, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{}); err != nil || now.UID != uid || now.DeletionTimestamp != nil {
			t.Errorf("the release's ConfigMap %s: %v, want it left", name, err)
		}
	}
	if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, "other", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the app's own ConfigMap after the removal: %v, want none", err)
	}
}

func TestARemovalDeletesTheClaimsOfAStatefulSetThatAnObjectOfTheAppsRecordControls(t *testing.T) {
	t.Parallel()
	ns := unique("operatedset")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	ctx := context.Background()
	const parent = "apiVersion: helm.cattle.io/v1\nkind: HelmChartConfig\nmetadata: {name: parent}\nspec: {}"
	app := inEnvironment(ns, manifestsOf(t, "one", parent))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	configs := schema.GroupVersionResource{Group: "helm.cattle.io", Version: "v1", Resource: "helmchartconfigs"}
	made, err := objects.Resource(configs).Namespace(ns).Get(ctx, "parent", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	one, yes := int32(1), true
	child := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "db", OwnerReferences: []metav1.OwnerReference{{APIVersion: "helm.cattle.io/v1", Kind: "HelmChartConfig", Name: "parent", UID: made.GetUID(), Controller: &yes}}},
		Spec: appsv1.StatefulSetSpec{
			ServiceName: "db", Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "db"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "db"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "db", Image: "example.test/db", VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}}}},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data"},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Mi")}},
				},
			}},
		},
	}
	if _, err := admin.AppsV1().StatefulSets(ns).Create(ctx, child, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	claims := admin.CoreV1().PersistentVolumeClaims(ns)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		if _, err := claims.Get(ctx, "data-db-0", metav1.GetOptions{}); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the StatefulSet made no claim")
		}
	}
	if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if c, err := claims.Get(ctx, "data-db-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) && (err != nil || c.DeletionTimestamp == nil) {
		t.Errorf("the claim of the StatefulSet after the removal: %v, want it deleted", err)
	}
}

func TestADomainPassesByAnAppWhoseRecordsNameAnotherAppsConfigMapHas(t *testing.T) {
	ns := unique("norecord")
	cleared(t, ns)
	createEnvironment(t, ns)
	b := deployer(t)
	underNoDomain(t, b)
	ctx := context.Background()
	labels := map[string]string{appLabel: "shop", "moostack.dev/container": "web", "moostack.dev/default-host": "true"}
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "shop-web", Labels: labels}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}}}
	if _, err := admin.CoreV1().Services(ns).Create(ctx, service, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	defer admin.CoreV1().Services(ns).Delete(ctx, "shop-web", metav1.DeleteOptions{})
	theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf("shop"), Labels: map[string]string{appLabel: "billing"}}, Data: map[string]string{"objects": "theirs"}}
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
	ns := unique("claimgoing")
	cleared(t, ns)
	kubelet(t, ns)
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
	app := inEnvironment(ns, manifestsOf(t, "data", set))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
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

func TestEachOperationOnAnObjectOfTheAppsRecordHoldsForEachOwnerOfIt(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	ctx := context.Background()
	const other = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: other}"
	owners := map[string]struct {
		labels, annotations map[string]string
		applied             string
		pruned, removed     bool
		recorded            bool
		under               int
	}{
		"another app's":                      {labels: map[string]string{appLabel: "two"}, applied: "configmap/settings is two's; name one's otherwise", pruned: true, removed: true},
		"a Helm release's":                   {annotations: map[string]string{"meta.helm.sh/release-name": "theirs"}, applied: "configmap/settings is of the Helm release theirs; name one's otherwise", pruned: true, removed: true},
		"nobody's":                           {pruned: true, recorded: true},
		"what another app's object controls": {labels: map[string]string{appLabel: "two"}, under: 1, applied: "configmap/settings is two's; name one's otherwise", pruned: true, removed: true},
		"what an object that another app's controls controls": {labels: map[string]string{appLabel: "two"}, under: 2, applied: "configmap/settings is two's; name one's otherwise", pruned: true, removed: true},
		"what an object of a Helm release controls":           {annotations: map[string]string{"meta.helm.sh/release-name": "theirs"}, under: 1, applied: "configmap/settings is of the Helm release theirs; name one's otherwise", pruned: true, removed: true},
	}
	for whose, c := range owners {
		for _, operation := range []string{"a check with it", "a deploy with it", "a deploy without it", "a removal"} {
			t.Run(operation+" on "+whose, func(t *testing.T) {
				ns := unique("table")
				cleared(t, ns)
				app := inEnvironment(ns, manifestsOf(t, "one", configMap, other))
				if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				maps := admin.CoreV1().ConfigMaps(ns)
				if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: c.labels, Annotations: c.annotations}, Data: map[string]string{"a": "theirs"}}
				for n := range c.under {
					above := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprint("above-", n), Labels: theirs.Labels, Annotations: theirs.Annotations, OwnerReferences: theirs.OwnerReferences}}
					above, err := maps.Create(ctx, above, metav1.CreateOptions{})
					if err != nil {
						t.Fatal(err)
					}
					theirs.Labels, theirs.Annotations = nil, nil
					theirs.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: above.Name, UID: above.UID, Controller: ptr.To(true)}}
				}
				made, err := maps.Create(ctx, theirs, metav1.CreateOptions{})
				if err != nil {
					t.Fatal(err)
				}
				left := true
				switch operation {
				case "a check with it":
					err := b.CheckOnCluster(within(t, time.Minute), app)
					if c.applied == "" && err != nil || c.applied != "" && (err == nil || err.Error() != c.applied) {
						t.Errorf("CheckOnCluster: %v, want %q", err, c.applied)
					}
				case "a deploy with it":
					err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
					if c.applied == "" && err != nil || c.applied != "" && (err == nil || err.Error() != c.applied) {
						t.Errorf("Deploy: %v, want %q", err, c.applied)
					}
					now, err := maps.Get(ctx, "settings", metav1.GetOptions{})
					if taken := err == nil && now.Labels[appLabel] == "one" && now.Data["a"] == "b"; taken != (c.applied == "") {
						t.Errorf("the object is the app's as applied: %t, %v", taken, err)
					}
					return
				case "a deploy without it":
					if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "one", other)), func(orchestrator.Progress) {}); err != nil {
						t.Fatalf("Deploy: %v", err)
					}
					record, err := maps.Get(ctx, k3s.RecordOf("one"), metav1.GetOptions{})
					if err != nil || strings.Contains(record.Data["objects"], "ConfigMap/settings") != c.recorded {
						t.Errorf("the record lists %q, %v; want the object in it: %t", record.Data["objects"], err, c.recorded)
					}
					left = c.pruned
				case "a removal":
					if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
						t.Fatalf("Remove: %v", err)
					}
					left = c.removed
				}
				now, err := maps.Get(ctx, "settings", metav1.GetOptions{})
				if is := err == nil && now.UID == made.UID && now.ResourceVersion == made.ResourceVersion; is != left {
					t.Errorf("the object is left as it was: %t, %v; want %t", is, err, left)
				}
			})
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

func TestAnObjectThatTookTheNameOfOneOfTheAppsSinceItWasReadIsLeft(t *testing.T) {
	ctx := context.Background()
	const other = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: other}"
	cases := map[string]struct {
		method, object string
		run            func(b *k3s.Backend, app model.App) error
		fails          bool
	}{
		"by a removal": {method: http.MethodDelete, object: "settings", run: func(b *k3s.Backend, app model.App) error {
			return b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {})
		}},
		"by a removal, as the record": {method: http.MethodDelete, object: k3s.RecordOf("one"), run: func(b *k3s.Backend, app model.App) error {
			return b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {})
		}},
		"by a deploy without it": {method: http.MethodDelete, object: "settings", run: func(b *k3s.Backend, app model.App) error {
			app.Manifests = manifestsOf(t, "one", other).Manifests
			return b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
		}},
		"by a deploy with it": {method: http.MethodPatch, object: "settings", fails: true, run: func(b *k3s.Backend, app model.App) error {
			return b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
		}},
		"by a deploy, as the record": {method: http.MethodPatch, object: k3s.RecordOf("one"), fails: true, run: func(b *k3s.Backend, app model.App) error {
			return b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
		}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			ns := unique("replaced")
			cleared(t, ns)
			app := inEnvironment(ns, manifestsOf(t, "one", configMap, other))
			if err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
				t.Fatal(err)
			}
			maps := admin.CoreV1().ConfigMaps(ns)
			var made *corev1.ConfigMap
			b := replacingAt(t, c.method, "/configmaps/"+c.object, func() {
				if err := maps.Delete(ctx, c.object, metav1.DeleteOptions{}); err != nil {
					t.Error(err)
				}
				var err error
				if made, err = maps.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: c.object}, Data: map[string]string{"a": "theirs"}}, metav1.CreateOptions{}); err != nil {
					t.Error(err)
				}
			})
			if err := c.run(b, app); (err != nil) != c.fails {
				t.Errorf("it returned %v, want an error: %t", err, c.fails)
			}
			if made == nil {
				t.Fatal("it made no request for the object")
			}
			now, err := maps.Get(ctx, c.object, metav1.GetOptions{})
			if err != nil || now.UID != made.UID || now.ResourceVersion != made.ResourceVersion {
				t.Errorf("the object that took the name: %v, %+v; want it as it was made", err, now)
			}
		})
	}
}

func TestADomainAndNoDomainLeaveAnIngressThatTookTheNameOfADefaultHostsSinceItWasRead(t *testing.T) {
	for domain, method := range map[string]string{"": http.MethodDelete, "c2.example.test": http.MethodPatch} {
		t.Run("under "+domain, func(t *testing.T) {
			ns := unique("retaken")
			cleared(t, ns)
			kubelet(t, ns)
			plain := deployer(t)
			underNoDomain(t, plain)
			asks := inEnvironment(ns, asking("shop", ""))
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
			const name = "shop-web.default-host"
			var made *networkingv1.Ingress
			b := replacingAt(t, method, "/ingresses/"+name, func() {
				if err := ingresses.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
					t.Error(err)
				}
				var err error
				theirs := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "theirs.example.test"}}}}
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

func TestADeployOfManifestsAfterAChartMakesAnObjectTheUninstallDeleted(t *testing.T) {
	t.Parallel()
	name := unique("switched")
	cleared(t, name)
	helm(t, name, corev1.PodSucceeded)
	if err := deployer(t).Deploy(within(t, 2*time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy of the chart: %v", err)
	}
	ctx := context.Background()
	maps := admin.CoreV1().ConfigMaps(name)
	charted := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Annotations: map[string]string{"meta.helm.sh/release-name": chartNamed(name), "meta.helm.sh/release-namespace": name}}}
	if _, err := maps.Create(ctx, charted, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	b := replacingAt(t, http.MethodDelete, "/helmcharts/"+chartNamed(name), func() {
		if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
	})
	if err := b.Deploy(within(t, 2*time.Minute), manifestsOf(t, name, configMap), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy of the manifests: %v", err)
	}
	now, err := maps.Get(ctx, "settings", metav1.GetOptions{})
	if err != nil || now.Labels[appLabel] != name || now.Data["a"] != "b" {
		t.Errorf("the ConfigMap after the deploy of the manifests: %v, %+v; want the app's, as applied", err, now)
	}
}

func TestADeployHoldsForAnObjectMadeSinceItReadThatNoneWasThere(t *testing.T) {
	const other = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: other}"
	for whose, refused := range map[string]string{"two": "applying one's objects: configmap/settings is two's; name one's otherwise", "": ""} {
		t.Run("of "+whose, func(t *testing.T) {
			ns := unique("since")
			cleared(t, ns)
			if err := deployer(t).Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "one", other)), func(orchestrator.Progress) {}); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			maps := admin.CoreV1().ConfigMaps(ns)
			var made *corev1.ConfigMap
			b := replacingAt(t, http.MethodPost, "/configmaps", func() {
				theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings"}, Data: map[string]string{"a": "theirs"}}
				if whose != "" {
					theirs.Labels = map[string]string{appLabel: whose}
				}
				var err error
				if made, err = maps.Create(ctx, theirs, metav1.CreateOptions{}); err != nil {
					t.Error(err)
				}
			})
			err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "one", configMap, other)), func(orchestrator.Progress) {})
			if refused == "" && err != nil || refused != "" && (err == nil || err.Error() != refused) {
				t.Errorf("Deploy: %v, want %q", err, refused)
			}
			if made == nil {
				t.Fatal("the deploy created no ConfigMap")
			}
			now, err := maps.Get(ctx, "settings", metav1.GetOptions{})
			if err != nil || now.UID != made.UID || (now.ResourceVersion == made.ResourceVersion) != (refused != "") || refused == "" && (now.Labels[appLabel] != "one" || now.Data["a"] != "b") {
				t.Errorf("the ConfigMap made since: %v, %+v; want another app's as it was made, and nobody's taken as applied", err, now)
			}
		})
	}
}

func TestAFieldAnAppsFirstDeployGaveAnObjectAndALaterOneDoesntIsGone(t *testing.T) {
	name := unique("fields")
	cleared(t, name)
	b := deployer(t)
	for _, data := range []string{"{a: b, c: d}", "{a: b}"} {
		app := manifestsOf(t, name, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings}\ndata: "+data)
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
	}
	now, err := admin.CoreV1().ConfigMaps(name).Get(context.Background(), "settings", metav1.GetOptions{})
	if err != nil || !maps.Equal(now.Data, map[string]string{"a": "b"}) {
		t.Errorf("the ConfigMap after the second deploy: %v, %v; want a alone", err, now.Data)
	}
}

func TestARemovalLeavesAHelmChartThatTookTheNameOfTheAppsSinceItWasListed(t *testing.T) {
	t.Parallel()
	name := unique("rechart")
	cleared(t, name)
	helm(t, name, corev1.PodSucceeded)
	if err := deployer(t).Deploy(within(t, 2*time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	ctx := context.Background()
	charts := objects.Resource(helmCharts).Namespace("kube-system")
	unheld := func() {
		if _, err := charts.Patch(ctx, chartNamed(name), types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
		if err := charts.Delete(ctx, chartNamed(name), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	t.Cleanup(unheld)
	var made *unstructured.Unstructured
	b := replacingAt(t, http.MethodDelete, "/helmcharts/"+chartNamed(name), func() {
		was, err := charts.Get(ctx, chartNamed(name), metav1.GetOptions{})
		if err != nil {
			t.Error(err)
			return
		}
		unheld()
		anew := &unstructured.Unstructured{Object: map[string]any{"apiVersion": was.GetAPIVersion(), "kind": was.GetKind(), "spec": was.Object["spec"]}}
		anew.SetName(was.GetName())
		anew.SetLabels(was.GetLabels())
		err = retry(ctx, func() error {
			made, err = charts.Create(ctx, anew, metav1.CreateOptions{})
			return err
		})
		if err != nil {
			t.Error(err)
		}
	})
	if err := b.Remove(within(t, 2*time.Minute), refOf(name), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Remove: %v", err)
	}
	if made == nil {
		t.Fatal("the removal deleted no HelmChart")
	}
	if now, err := charts.Get(ctx, chartNamed(name), metav1.GetOptions{}); err != nil || now.GetUID() != made.GetUID() || now.GetDeletionTimestamp() != nil {
		t.Errorf("the HelmChart that took the name: %v; want it as it was made", err)
	}
}

func TestTheStatusReadsWhatControlsTheObjectsOfANamespaceOnceForAllItsApps(t *testing.T) {
	ns := unique("counted")
	cleared(t, ns)
	ctx := context.Background()
	b := deployer(t)
	for _, app := range []string{"one", "two"} {
		parent := "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: parent-" + app + "}"
		if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, app, parent)), func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		above, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, "parent-"+app, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		made := &networkingv1.Ingress{
			ObjectMeta: metav1.ObjectMeta{Name: "made-" + app, OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: above.Name, UID: above.UID, Controller: ptr.To(true)}}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: app + "." + ns + ".example.test"}}},
		}
		if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, made, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	var reads atomic.Int32
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/namespaces/"+ns+"/configmaps/parent-") {
				reads.Add(1)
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
		if a.Project == projectOf(ns) && a.Environment == environmentOf(ns) {
			hosts = append(hosts, a.Name+": "+strings.Join(a.Hosts, ","))
		}
	}
	if want := []string{"one: one." + ns + ".example.test", "two: two." + ns + ".example.test"}; !slices.Equal(hosts, want) || reads.Load() != 2 {
		t.Errorf("the status has %q with %d reads of what controls the Ingresses, want %q with one read of each of the two", hosts, reads.Load(), want)
	}
}

func TestAFirstDeployOfAChartIsRefusedForAHelmChartMadeSinceItReadThatNoneWasThere(t *testing.T) {
	name := unique("chartsince")
	cleared(t, name)
	ctx := context.Background()
	charts := objects.Resource(helmCharts).Namespace("kube-system")
	t.Cleanup(func() {
		charts.Patch(ctx, chartNamed(name), types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		charts.Delete(ctx, chartNamed(name), metav1.DeleteOptions{})
	})
	var made *unstructured.Unstructured
	b := replacingAt(t, http.MethodPost, "/helmcharts", func() {
		theirs := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "helm.cattle.io/v1", "kind": "HelmChart", "spec": map[string]any{"chart": "theirs", "targetNamespace": name}}}
		theirs.SetName(chartNamed(name))
		var err error
		if made, err = charts.Create(ctx, theirs, metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
	})
	err := b.Deploy(within(t, time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {})
	if want := "the cluster has a chart " + chartNamed(name) + " that isn't the one of " + refOf(name).String() + "; name the project, the environment or the app otherwise"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if made == nil {
		t.Fatal("the deploy created no HelmChart")
	}
	now, err := charts.Get(ctx, chartNamed(name), metav1.GetOptions{})
	if err != nil || now.GetUID() != made.GetUID() || now.GetLabels()[appLabel] != "" {
		t.Errorf("the HelmChart made since: %v, %v; want it as it was made", err, now)
	}
	spec, _, _ := unstructured.NestedString(now.Object, "spec", "chart")
	if spec != "theirs" {
		t.Errorf("the HelmChart made since has the chart %q, want theirs", spec)
	}
}

func TestAWorkloadThatAnObjectOfTheAppsChartKeptInNoNamespaceControlsIsTheApps(t *testing.T) {
	ns := unique("wide")
	cleared(t, ns)
	ctx := context.Background()
	b := deployer(t)
	app := inEnvironment(ns, manifestsOf(t, "one", configMap))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	issuers := objects.Resource(schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "clusterissuers"})
	parent := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer"}}
	parent.SetName(ns)
	parent.SetAnnotations(map[string]string{"meta.helm.sh/release-name": ns + "-one", "meta.helm.sh/release-namespace": ns})
	parent.SetLabels(map[string]string{appLabel: "two"})
	parent, err := issuers.Create(ctx, parent, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { issuers.Delete(ctx, ns, metav1.DeleteOptions{}) })
	child := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "child", OwnerReferences: []metav1.OwnerReference{{APIVersion: "cert-manager.io/v1", Kind: "ClusterIssuer", Name: ns, UID: parent.GetUID(), Controller: ptr.To(true)}}},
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
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range apps {
		if s.Ref() == app.Ref() && s.Want != 1 {
			t.Errorf("the status has the app wanting %d replicas, want the one of the Deployment", s.Want)
		}
	}
	if err := b.Deploy(within(t, 6*time.Second), app, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), "one isn't ready: deployment child") {
		t.Errorf("Deploy with the Deployment not ready: %v, want it waited for", err)
	}
}

func TestAnObjectWithMoreAboveItThanAreReadHidesNoneOfTheAppsOwn(t *testing.T) {
	ns := unique("deep")
	cleared(t, ns)
	ctx := context.Background()
	b := deployer(t)
	app := inEnvironment(ns, manifestsOf(t, "one", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: root}"))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	maps := admin.CoreV1().ConfigMaps(ns)
	above, err := maps.Get(ctx, "root", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	under := func(o *corev1.ConfigMap) []metav1.OwnerReference {
		return []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: o.Name, UID: o.UID, Controller: ptr.To(true)}}
	}
	ingress := func(name string, owners []metav1.OwnerReference) {
		t.Helper()
		i := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Name: name, OwnerReferences: owners}, Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: name + "." + ns + ".example.test"}}}}
		if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, i, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	ingress("near", under(above))
	for n := range 8 {
		if above, err = maps.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprint("link-", n), OwnerReferences: under(above)}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if n == 6 {
			ingress("inside", under(above))
		}
	}
	ingress("far", under(above))
	ingress("later", under(above))
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range apps {
		want := []string{"inside." + ns + ".example.test", "near." + ns + ".example.test"}
		if s.Ref() == app.Ref() && !slices.Equal(s.Hosts, want) {
			t.Errorf("the status has the app's hosts %q, want %q: those with the app's object at most eight above them", s.Hosts, want)
		}
	}
}

func TestADomainIsRefusedForAnIngressMadeSinceItReadThatNoneWasThere(t *testing.T) {
	ns := unique("hostsince")
	cleared(t, ns)
	kubelet(t, ns)
	plain := deployer(t)
	underNoDomain(t, plain)
	asks := inEnvironment(ns, asking("shop", ""))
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
	const name = "shop-api.default-host"
	var made *networkingv1.Ingress
	b := replacingAt(t, http.MethodPost, "/ingresses", func() {
		theirs := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "theirs.example.test"}}}}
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

func TestAnObjectOfAReleaseOfAnotherNamespaceNamedAsAnAppsChartsIsntTheApps(t *testing.T) {
	ns := unique("crossed")
	cleared(t, ns)
	ctx := context.Background()
	b := deployer(t)
	app := inEnvironment(ns, manifestsOf(t, "one", configMap))
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	for name, of := range map[string]string{"own": ns, "theirs": ns + "-eu", "unsaid": ""} {
		i := &networkingv1.Ingress{
			ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{"meta.helm.sh/release-name": ns + "-one"}},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: name + "." + ns + ".example.test"}}},
		}
		if of != "" {
			i.Annotations["meta.helm.sh/release-namespace"] = of
		}
		if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, i, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range apps {
		if want := []string{"own." + ns + ".example.test"}; s.Ref() == app.Ref() && !slices.Equal(s.Hosts, want) {
			t.Errorf("the status has the app's hosts %q, want %q: the one of the release of its namespace", s.Hosts, want)
		}
	}
	theirs := "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: theirs}\nspec:\n  rules: [{host: mine.example.test}]"
	err = b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "one", configMap, theirs)), func(orchestrator.Progress) {})
	if want := "ingress/theirs is of the Helm release " + ns + "-one; name one's otherwise"; err == nil || err.Error() != want {
		t.Errorf("Deploy with an Ingress named as the other release's: %v, want %q", err, want)
	}
}

func TestAnAppWhoseNamesJoinAsThoseOfAnotherOfItsNamespaceIsRefusedWithNothingChangedAndNoOtherIs(t *testing.T) {
	t.Parallel()
	ns := unique("joins")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	parts := []string{"a", "b", "a-b", "b-a", "a-a", "b-a-b"}
	rng := rand.New(rand.NewPCG(18, 1))
	pick := func() string { return parts[rng.IntN(len(parts))] }
	one := func(app, container string) model.App {
		a := inEnvironment(ns, web(app, 1))
		a.Containers[0].Name = container
		return a
	}
	runs := map[string]string{}
	owner := func(app, container string) string {
		for other, theirs := range runs {
			if other != app && other+"-"+theirs == app+"-"+container {
				return other
			}
		}
		return ""
	}
	all := func() map[string]map[string]string {
		t.Helper()
		out := map[string]map[string]string{}
		for app := range runs {
			out[app] = versions(t, ns, app)
		}
		return out
	}
	refusal := func(app, container, owner string) string {
		return "deployment/" + app + "-" + container + " is " + owner + "'s; name " + app + "'s otherwise"
	}
	names := func() (app, container string) {
		if app, container = pick(), pick(); len(runs) == 0 || rng.IntN(2) == 0 {
			return app, container
		}
		there := slices.Sorted(maps.Keys(runs))[rng.IntN(len(runs))]
		joined := strings.Split(there+"-"+runs[there], "-")
		at := 1 + rng.IntN(len(joined)-1)
		if at == strings.Count(there, "-")+1 {
			at = 1 + at%(len(joined)-1)
		}
		return strings.Join(joined[:at], "-"), strings.Join(joined[at:], "-")
	}
	refused := map[bool]int{}
	for step := range 14 {
		app, container := names()
		before := all()
		theirs := owner(app, container)
		err := b.Deploy(within(t, time.Minute), one(app, container), func(orchestrator.Progress) {})
		if theirs == "" && err != nil || theirs != "" && (err == nil || err.Error() != refusal(app, container, theirs)) {
			t.Fatalf("step %d: Deploy of %s's %s beside %v: %v, with the name another's: %q", step, app, container, runs, err, theirs)
		}
		refused[theirs != ""]++
		if theirs == "" {
			runs[app] = container
			continue
		}
		if after := all(); !reflect.DeepEqual(after, before) {
			t.Fatalf("step %d: the refused deploy of %s's %s changed the namespace's objects from\n%v to\n%v", step, app, container, before, after)
		}
	}
	if refused[true] < 2 || refused[false] < 4 {
		t.Fatalf("%d deploys were refused and %d taken, too few of one to say anything; the apps are %v", refused[true], refused[false], runs)
	}
	before := all()
	checked := map[bool]int{}
	for n := range 300 {
		app, container := names()
		theirs := owner(app, container)
		err := b.CheckOnCluster(within(t, time.Minute), one(app, container))
		if theirs == "" && err != nil || theirs != "" && (err == nil || err.Error() != refusal(app, container, theirs)) {
			t.Fatalf("check %d: CheckOnCluster of %s's %s beside %v: %v, with the name another's: %q", n, app, container, runs, err, theirs)
		}
		checked[theirs != ""]++
	}
	if checked[true] < 20 || checked[false] < 100 {
		t.Errorf("%d checks were refused and %d passed, too few of one to say anything", checked[true], checked[false])
	}
	if after := all(); !reflect.DeepEqual(after, before) {
		t.Errorf("the checks changed the namespace's objects from\n%v to\n%v", before, after)
	}
	records, err := admin.CoreV1().ConfigMaps(ns).List(context.Background(), metav1.ListOptions{LabelSelector: appLabel})
	if err != nil || len(records.Items) != len(runs) {
		t.Errorf("after the checks the namespace has %d ConfigMaps of an app, %v, want the records of the %d apps deployed", len(records.Items), err, len(runs))
	}
}

func TestCheckOnClusterPassesAKindTheClusterDoesntHaveWhileItsOwnServicesAreMissing(t *testing.T) {
	ctx := context.Background()
	issuers := objects.Resource(clusterIssuers)
	t.Cleanup(func() {
		if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Errorf("restoring the issuer: %v", err)
		}
	})
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	name := unique("early")
	app := manifestsOf(t, name, configMap, "apiVersion: example.test/v1\nkind: Widget\nmetadata: {name: w}")
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster of a kind the cluster doesn't have, while it has no issuer yet: %v", err)
	}
	if err := failingAt(t, http.MethodGet, "/customresourcedefinitions").CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster of a kind of a group the cluster doesn't serve, where the definitions can't be read: %v", err)
	}
	defined := manifestsOf(t, name, configMap, "apiVersion: cert-manager.io/v1\nkind: Widget\nmetadata: {name: w}")
	if err := failingAt(t, http.MethodGet, "/customresourcedefinitions").CheckOnCluster(within(t, time.Minute), defined); err == nil || !strings.HasPrefix(err.Error(), "reading the cluster's kinds: ") {
		t.Errorf("CheckOnCluster of a kind that a group the cluster serves doesn't have, whose read of the cluster's definitions fails: %v, want the failure of that read", err)
	}
	many := []string{configMap}
	for n := range 50 {
		many = append(many, fmt.Sprintf("apiVersion: example.test/v1\nkind: Widget\nmetadata: {name: w%d}", n))
	}
	createEnvironment(t, name+"-many")
	cleared(t, name+"-many")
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
	counted, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := counted.CheckOnCluster(within(t, time.Minute), manifestsOf(t, name+"-many", many...)); err != nil || kinds.Load() > 10 {
		t.Errorf("CheckOnCluster of 50 objects of one kind the cluster doesn't have yet: %v, with %d reads of the cluster's kinds, want at most 10", err, kinds.Load())
	}
	other := manifestsOf(t, name, configMap, "apiVersion: cert-manager.io/v99\nkind: ClusterIssuer\nmetadata: {name: i}")
	if err, want := deployer(t).CheckOnCluster(within(t, time.Minute), other), "clusterissuer/i isn't in a namespace; an app's manifests hold only objects of its namespace"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster, for a namespace that isn't there, of a version the cluster doesn't have of a kind it keeps in no namespace: %v, want %q", err, want)
	}
	for kind, manifest := range map[string]string{
		"a version of a kind that the cluster has": "apiVersion: apps/v9\nkind: Deployment\nmetadata: {name: w}",
		"a kind of a group that the cluster has":   "apiVersion: apps/v1\nkind: Widget\nmetadata: {name: w}",
	} {
		if err := deployer(t).CheckOnCluster(within(t, time.Minute), manifestsOf(t, name, manifest)); err == nil || !strings.Contains(err.Error(), "/w: no matches for kind") {
			t.Errorf("CheckOnCluster of %s but not so, while the cluster has no issuer yet: %v, want it refused", kind, err)
		}
	}
	unscoped := manifestsOf(t, name, "apiVersion: example.test/v1\nkind: Widget\nmetadata: {name: w}", "apiVersion: v1\nkind: Namespace\nmetadata: {name: "+name+"-other}")
	if err, want := deployer(t).CheckOnCluster(within(t, time.Minute), unscoped), "namespace/"+name+"-other isn't in a namespace; an app's manifests hold only objects of its namespace"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of a kind kept in no namespace after one the cluster doesn't have, while it has no issuer yet: %v, want %q", err, want)
	}
	absent(t, name)
}

func TestAnAppIsRefusedForANamespaceBeingRemovedBeforeTheBuildAndByADeploy(t *testing.T) {
	ctx := context.Background()
	ns := unique("going")
	createEnvironment(t, ns)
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
	app := inEnvironment(ns, web("web", 1))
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
	app := web(unique("cutread"), 1)
	createEnvironment(t, app.Name)
	cleared(t, app.Name)
	for _, suffix := range []string{"/namespaces/" + app.Name, "/configmaps", "/deployments"} {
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

func TestARefusalForAHelmReleasesObjectNamesTheReleaseWithoutItsControlCharacters(t *testing.T) {
	ns := unique("escaped")
	createEnvironment(t, ns)
	cleared(t, ns)
	theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Annotations: map[string]string{"meta.helm.sh/release-name": "\tthe\x1b[2J\nirs\r"}}}
	if _, err := admin.CoreV1().ConfigMaps(ns).Create(context.Background(), theirs, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	app := inEnvironment(ns, manifestsOf(t, "one", configMap))
	want := "configmap/settings is of the Helm release the[2Jirs; name one's otherwise"
	b := deployer(t)
	for call, err := range map[string]error{
		"CheckOnCluster": b.CheckOnCluster(within(t, time.Minute), app),
		"Deploy":         b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}),
	} {
		if err == nil || err.Error() != want {
			t.Errorf("%s: %q, want %q", call, err, want)
		}
	}
}

func TestTheCheckOnTheClusterOfADeployedAppOf200ObjectsTakesUnderASecondAtTheClientsOwnLimits(t *testing.T) {
	ns := unique("many")
	var manifests []string
	for n := range 200 {
		manifests = append(manifests, fmt.Sprintf("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c%d}", n))
	}
	app := manifestsOf(t, ns, manifests...)
	cleared(t, ns)
	if err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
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
	if err := b.CheckOnCluster(within(t, time.Minute), manifestsOf(t, ns, manifests[0])); err != nil {
		t.Fatal(err)
	}
	if took, got := time.Since(start), requests.Load(); got > 10 || took > time.Second {
		t.Errorf("CheckOnCluster of the app with one of its 200 objects left makes %d requests and takes %s, want at most 10 and a second", got, took.Round(time.Millisecond))
	}
}

func TestTheCheckOnTheClusterOfAnAppOf200ObjectsForANamespaceThatIsntThereTakesUnderASecondAtTheClientsOwnLimits(t *testing.T) {
	ns := unique("first")
	var manifests []string
	for n := range 200 {
		manifests = append(manifests, fmt.Sprintf("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: c%d}", n))
	}
	app := manifestsOf(t, ns, manifests...)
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

func TestAnAppIsRefusedForAVolumeOrAScheduledCommandWhoseNameJoinsAsAnotherAppsWithNothingApplied(t *testing.T) {
	t.Parallel()
	ns := unique("joinedmore")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	nightly := func(name string) []model.Cron {
		return []model.Cron{{Name: name, Schedule: "0 3 * * *", Command: model.Command{Command: []string{"run"}}}}
	}
	there := inEnvironment(ns, web("shop", 1))
	there.Containers[0].Volumes, there.Containers[0].Cron = []model.Volume{{Name: "api-data", Path: "/data"}}, nightly("api-nightly")
	if err := b.Deploy(within(t, time.Minute), there, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	before := versions(t, ns, "shop")
	volume, scheduled, neither := inEnvironment(ns, web("shop-web", 1)), inEnvironment(ns, web("shop-web", 1)), inEnvironment(ns, web("shop-web", 1))
	volume.Containers[0].Name, volume.Containers[0].Volumes = "api", []model.Volume{{Name: "data", Path: "/data"}}
	scheduled.Containers[0].Name, scheduled.Containers[0].Cron = "api", nightly("nightly")
	neither.Containers[0].Name, neither.Containers[0].Volumes, neither.Containers[0].Cron = "api", []model.Volume{{Name: "nightly", Path: "/data"}}, nightly("data")
	for want, app := range map[string]model.App{
		"persistentvolumeclaim/shop-web-api-data is shop's; name shop-web's otherwise": volume,
		"cronjob/shop-web-api-nightly is shop's; name shop-web's otherwise":            scheduled,
	} {
		for call, err := range map[string]error{
			"CheckOnCluster": b.CheckOnCluster(within(t, time.Minute), app),
			"Deploy":         b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}),
		} {
			if err == nil || err.Error() != want {
				t.Errorf("%s: %v, want %q", call, err, want)
			}
		}
		if left := versions(t, ns, "shop-web"); len(left) != 0 {
			t.Errorf("the deploy refused with %q applied %v", want, left)
		}
	}
	if after := versions(t, ns, "shop"); !maps.Equal(after, before) {
		t.Errorf("the refused deploys changed the objects of shop from\n%v to\n%v", before, after)
	}
	if err := b.CheckOnCluster(within(t, time.Minute), neither); err != nil {
		t.Errorf("CheckOnCluster of an app whose volume is named as another app's scheduled command, and the reverse: %v", err)
	}
	for _, container := range []string{"data", "nightly"} {
		other := inEnvironment(ns, web("shop-web-api", 1))
		other.Containers[0].Name = container
		for call, err := range map[string]error{
			"CheckOnCluster": b.CheckOnCluster(within(t, time.Minute), other),
			"Deploy":         b.Deploy(within(t, time.Minute), other, func(orchestrator.Progress) {}),
		} {
			if err != nil {
				t.Errorf("%s of an app whose container is named as another app's volume or scheduled command, %s: %v", call, container, err)
			}
		}
	}
	there.Containers[0].Volumes = nil
	if err := b.Deploy(within(t, time.Minute), there, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy of shop without its volume: %v", err)
	}
	if err, want := b.CheckOnCluster(within(t, time.Minute), volume), "persistentvolumeclaim/shop-web-api-data is shop's; name shop-web's otherwise"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of an app whose volume's name joins as that of a volume another app has dropped: %v, want %q", err, want)
	}
}

func TestADeployWithoutAnObjectOfItsRecordThatIsBeingDeletedIsRefusedBeforeTheBuildAndByADeploy(t *testing.T) {
	name := unique("dropleaving")
	b := deployer(t)
	deploy(t, b, shop(name))
	release := held(t, name)
	if err := admin.CoreV1().Services(name).Delete(context.Background(), name+"-web", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	without := shop(name)
	without.Containers = without.Containers[1:]
	want := name + " is being removed; remove it again, then deploy it"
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
	ctx := context.Background()
	name := unique("recordgoing")
	b := deployer(t)
	app := web(name, 1)
	deploy(t, b, app)
	records := admin.CoreV1().ConfigMaps(name)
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
	want := name + " is being removed; remove it again, then deploy it"
	if err := b.CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of an app whose record is being deleted: %v, want %q", err, want)
	}
	var steps []orchestrator.Step
	if err := b.Deploy(within(t, time.Minute), app, starts(&steps)); err == nil || err.Error() != want || slices.Contains(steps, orchestrator.WaitingForReady) {
		t.Errorf("Deploy of it: %v, having told the steps %v; want %q and no wait", err, steps, want)
	}
}

func TestADeployIsRefusedForAnObjectAnotherAppMadeWhileItToldThatItAppliesWithNoRecordWritten(t *testing.T) {
	ctx := context.Background()
	ns := unique("midstep")
	createEnvironment(t, ns)
	cleared(t, ns)
	two := inEnvironment(ns, manifestsOf(t, "two", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: own}", configMap))
	err := deployer(t).Deploy(within(t, time.Minute), two, func(p orchestrator.Progress) {
		if p.Step != orchestrator.Applying {
			return
		}
		theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: map[string]string{appLabel: "one"}}}
		if _, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, theirs, metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
	})
	if want := "configmap/settings is one's; name two's otherwise"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("two"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the record of the refused app: %v, want none", err)
	}
	if left := versions(t, ns, "two"); len(left) != 0 {
		t.Errorf("the refused deploy applied %v", left)
	}
}

func TestARefusalForAnObjectOfAnAppsChartsReleaseNamesTheAppWithoutControlCharacters(t *testing.T) {
	ns := unique("escapedapp")
	createEnvironment(t, ns)
	cleared(t, ns)
	theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Annotations: map[string]string{
		"meta.helm.sh/release-name": ns + "-ev\x1b[2J\til\n", "meta.helm.sh/release-namespace": ns,
	}}}
	if _, err := admin.CoreV1().ConfigMaps(ns).Create(context.Background(), theirs, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	app := inEnvironment(ns, manifestsOf(t, "one", configMap))
	want := "configmap/settings is ev[2Jil's; name one's otherwise"
	b := deployer(t)
	for call, err := range map[string]error{
		"CheckOnCluster": b.CheckOnCluster(within(t, time.Minute), app),
		"Deploy":         b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}),
	} {
		if err == nil || err.Error() != want {
			t.Errorf("%s: %q, want %q", call, err, want)
		}
	}
}

func TestCheckOnClusterOfAChartPassesWhileTheClusterHasNoKindForItAndOneOfItsOwnServicesIsMissing(t *testing.T) {
	ctx := context.Background()
	issuers := objects.Resource(clusterIssuers)
	t.Cleanup(func() {
		if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Errorf("restoring the issuer: %v", err)
		}
	})
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if strings.HasPrefix(r.URL.Path, "/apis/helm.cattle.io") {
				return &http.Response{StatusCode: http.StatusNotFound, Status: "404 Not Found", Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)), Request: r}, nil
			}
			res, err := rt.RoundTrip(r)
			if err != nil || r.URL.Path != "/apis" {
				return res, err
			}
			body, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil {
				return nil, err
			}
			var groups map[string]any
			if err := yaml.Unmarshal(body, &groups); err != nil {
				return nil, err
			}
			list, _ := groups["groups"].([]any)
			groups["groups"] = slices.DeleteFunc(list, func(g any) bool { m, _ := g.(map[string]any); return m["name"] == "helm.cattle.io" })
			if items, ok := groups["items"].([]any); ok {
				groups["items"] = slices.DeleteFunc(items, func(g any) bool {
					m, _ := g.(map[string]any)
					meta, _ := m["metadata"].(map[string]any)
					return meta["name"] == "helm.cattle.io"
				})
			}
			out, err := json.Marshal(groups)
			if err != nil {
				return nil, err
			}
			res.Body, res.ContentLength = io.NopCloser(strings.NewReader(string(out))), int64(len(out))
			res.Header.Del("Content-Length")
			return res, nil
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	name := unique("earlychart")
	if err := b.CheckOnCluster(within(t, time.Minute), chartOf(t, name, "one")); err != nil {
		t.Errorf("CheckOnCluster of a chart while the cluster has no kind for it and no issuer yet: %v", err)
	}
	if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	err = b.CheckOnCluster(within(t, time.Minute), chartOf(t, name, "one"))
	if err == nil || !strings.Contains(err.Error(), `no matches for kind "HelmChart"`) {
		t.Errorf("CheckOnCluster of a chart while the cluster has no kind for it, with its issuer there: %v, want the kind refused", err)
	}
	absent(t, name)
}

func TestADeployIsRefusedForAnObjectOfANamespaceMadeSinceItReadThatNoneWasThereWithNoRecordWritten(t *testing.T) {
	ctx := context.Background()
	ns := unique("latens")
	cleared(t, ns)
	b := replacingAt(t, http.MethodPost, "/namespaces", func() {
		createEnvironment(t, ns)
		theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: map[string]string{appLabel: "one"}}}
		if _, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, theirs, metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
	})
	two := inEnvironment(ns, manifestsOf(t, "two", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: own}", configMap))
	err := b.Deploy(within(t, time.Minute), two, func(orchestrator.Progress) {})
	if want := "configmap/settings is one's; name two's otherwise"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("two"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the record of the refused app: %v, want none", err)
	}
	if left := versions(t, ns, "two"); len(left) != 0 {
		t.Errorf("the refused deploy applied %v", left)
	}
	free := inEnvironment(unique("freshns"), manifestsOf(t, "two", configMap))
	cleared(t, free.Project+"-"+free.Environment)
	if err := b.Deploy(within(t, time.Minute), free, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy into a namespace that isn't there, and that nobody makes meanwhile: %v", err)
	}
}

func TestAnAppIsRefusedForAnObjectOfItsOwnThatIsBeingDeletedAndNotOfItsRecord(t *testing.T) {
	ctx := context.Background()
	ns := unique("adoptgoing")
	createEnvironment(t, ns)
	cleared(t, ns)
	maps := admin.CoreV1().ConfigMaps(ns)
	held := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Finalizers: []string{"example.test/held"}}}
	if _, err := maps.Create(ctx, held, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		maps.Patch(ctx, "settings", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	app := inEnvironment(ns, manifestsOf(t, "one", configMap))
	want := "configmap/settings is being deleted; deploy one once it is gone"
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

func TestCheckOnClusterRefusesAKindKeptInNoNamespaceThatTheClusterCameToHaveWhileItChecked(t *testing.T) {
	ctx := context.Background()
	issuers := objects.Resource(clusterIssuers)
	t.Cleanup(func() {
		if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Errorf("restoring the issuer: %v", err)
		}
	})
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	ns := unique("latescope")
	createEnvironment(t, ns)
	cleared(t, ns)
	gadgets := schema.GroupVersionResource{Group: "late.example.test", Version: "v1", Resource: "gadgets"}
	t.Cleanup(func() { objects.Resource(crds).Delete(ctx, "gadgets.late.example.test", metav1.DeleteOptions{}) })
	b := replacingAt(t, http.MethodGet, "/clusterissuers/moostack", func() {
		if _, err := objects.Resource(crds).Create(ctx, definition("late.example.test", "Gadget", "gadgets", "Cluster"), metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
		for range 100 {
			if _, err := objects.Resource(gadgets).List(ctx, metav1.ListOptions{}); err == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Error("the kind didn't come")
	})
	app := manifestsOf(t, ns, configMap, "apiVersion: late.example.test/v1\nkind: Gadget\nmetadata: {name: g}")
	want := "gadget/g isn't in a namespace; an app's manifests hold only objects of its namespace"
	if err := b.CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster: %v, want %q", err, want)
	}
}

func TestCheckOnClusterInterruptedOrFailingAsItReadsTheClustersKindsEndsAtOnceWithTheCauseOrTheFailure(t *testing.T) {
	ns := unique("groups")
	createEnvironment(t, ns)
	cleared(t, ns)
	app := manifestsOf(t, ns, configMap, "apiVersion: example.test/v1\nkind: Widget\nmetadata: {name: w}")
	reading := func(nth int, at func(r *http.Request) error) *k3s.Backend {
		t.Helper()
		seen := 0
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/api" {
					if seen++; seen == nth {
						if err := at(r); err != nil {
							return nil, err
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
		return b
	}
	for nth := 1; nth <= 3; nth++ {
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("interrupted")
		reached := false
		start := time.Now()
		err := reading(nth, func(r *http.Request) error {
			reached = true
			cancel(cause)
			select {
			case <-r.Context().Done():
			case <-time.After(4 * time.Second):
			}
			return nil
		}).CheckOnCluster(ctx, app)
		if took := time.Since(start); !reached || err == nil || err.Error() != cause.Error() || took > 2*time.Second {
			t.Errorf("CheckOnCluster interrupted at its read %d of the cluster's kinds, reached: %t: %v after %s, want the cause at once", nth, reached, err, took.Round(100*time.Millisecond))
		}
	}
	err := reading(3, func(*http.Request) error { return errors.New("the connection was lost") }).CheckOnCluster(within(t, time.Minute), app)
	if err == nil || !strings.HasPrefix(err.Error(), "reading the cluster's kinds: ") {
		t.Errorf("CheckOnCluster whose read of the cluster's groups fails: %v, want the failure of that read", err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	start := time.Now()
	err = reading(1, func(r *http.Request) error {
		cancel(cause)
		select {
		case <-r.Context().Done():
		case <-time.After(4 * time.Second):
		}
		return nil
	}).CheckOnCluster(ctx, chartOf(t, unique("cutchart"), "one"))
	if took := time.Since(start); err == nil || err.Error() != cause.Error() || took > 2*time.Second {
		t.Errorf("CheckOnCluster of a chart interrupted at its first read of the cluster's kinds: %v after %s, want the cause at once", err, took.Round(100*time.Millisecond))
	}
}

func TestCheckOnClusterOfADeployedAppPassesAKindTheClusterDoesntHaveWhileOneOfItsOwnServicesIsMissing(t *testing.T) {
	ctx := context.Background()
	name := unique("earlyagain")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	issuers := objects.Resource(clusterIssuers)
	t.Cleanup(func() {
		if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Errorf("restoring the issuer: %v", err)
		}
	})
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	app := manifestsOf(t, name, configMap, "apiVersion: example.test/v1\nkind: Widget\nmetadata: {name: w}")
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster of a deployed app with a kind the cluster doesn't have, while it has no issuer: %v", err)
	}
}

func TestAnAppIsRefusedForACertificatesSecretOfItsManifestsThatIsBeingDeleted(t *testing.T) {
	ctx := context.Background()
	ns := unique("certgoing")
	cleared(t, ns)
	const site = `apiVersion: networking.k8s.io/v1
kind: Ingress
metadata: {name: site}
spec:
  tls: [{hosts: [site.example.test], secretName: site-tls}]
  rules: [{host: site.example.test}]`
	app := inEnvironment(ns, manifestsOf(t, "one", site, "apiVersion: v1\nkind: Secret\nmetadata: {name: site-tls}\nstringData: {tls.crt: mine}"))
	b := deployer(t)
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	secrets := admin.CoreV1().Secrets(ns)
	patch := func(body string) {
		if _, err := secrets.Patch(ctx, "site-tls", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`{"metadata":{"finalizers":["example.test/held"],"annotations":{"cert-manager.io/certificate-name":"site-tls"}}}`)
	t.Cleanup(func() { patch(`{"metadata":{"finalizers":null}}`) })
	if err := secrets.Delete(ctx, "site-tls", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	want := "one is being removed; remove it again, then deploy it"
	if err := b.CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of an app whose manifests hold a certificate's Secret that is being deleted: %v, want %q", err, want)
	}
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err == nil || err.Error() != want {
		t.Errorf("Deploy of it: %v, want %q", err, want)
	}
	without := inEnvironment(ns, manifestsOf(t, "one", site))
	if err := b.CheckOnCluster(within(t, time.Minute), without); err != nil {
		t.Errorf("CheckOnCluster of the app without the Secret in its manifests, which then is one made for it: %v", err)
	}
}

func TestAnAppIsCheckedAndDeployedWhereItMayReadObjectsByNameAndNotListThem(t *testing.T) {
	for code, reason := range map[int]string{http.StatusForbidden: "Forbidden", http.StatusMethodNotAllowed: "MethodNotAllowed"} {
		readByName(t, code, reason)
	}
}

func readByName(t *testing.T, code int, reason string) {
	name := unique("unlisted")
	cleared(t, name)
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/"+name+"/configmaps") {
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
	app := manifestsOf(t, name, configMap, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: other}")
	for round := range 2 {
		if err := b.CheckOnCluster(within(t, time.Minute), app); err != nil {
			t.Errorf("round %d: CheckOnCluster: %v", round, err)
		}
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("round %d: Deploy: %v", round, err)
		}
	}
	theirs := inEnvironment(name, manifestsOf(t, "two", configMap))
	if err, want := b.CheckOnCluster(within(t, time.Minute), theirs), "configmap/settings is "+name+"'s; name two's otherwise"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of another app for an object of the first, read by name: %v, want %q", err, want)
	}
}

func TestCheckOnClusterPassesAKindThatAGroupTheClusterDefinesInPartDoesntHaveYetWhileAServiceIsMissing(t *testing.T) {
	ctx := context.Background()
	if _, err := objects.Resource(crds).Create(ctx, definition("partial.example.test", "Ready", "readies", "Namespaced"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { objects.Resource(crds).Delete(ctx, "readies.partial.example.test", metav1.DeleteOptions{}) })
	readies := schema.GroupVersionResource{Group: "partial.example.test", Version: "v1", Resource: "readies"}
	if err := retry(within(t, time.Minute), func() error {
		_, err := objects.Resource(readies).List(ctx, metav1.ListOptions{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	name := unique("partial")
	app := manifestsOf(t, name, configMap, "apiVersion: partial.example.test/v1\nkind: Pending\nmetadata: {name: p}")
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err == nil || !strings.Contains(err.Error(), `pending/p: no matches for kind "Pending"`) {
		t.Errorf("CheckOnCluster of a kind its group doesn't have, with every service of the cluster there: %v, want it refused", err)
	}
	issuers := objects.Resource(clusterIssuers)
	t.Cleanup(func() {
		if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Errorf("restoring the issuer: %v", err)
		}
	})
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := deployer(t).CheckOnCluster(within(t, time.Minute), app); err != nil {
		t.Errorf("CheckOnCluster of a kind that a group the cluster defines another kind of doesn't have yet, while the cluster has no issuer: %v", err)
	}
	absent(t, name)
}

func TestAnAppIsCheckedAndDeployedWithoutAnObjectOfItsRecordThatIsAnotherAppsNowAndIsBeingDeleted(t *testing.T) {
	ctx := context.Background()
	ns := unique("theirsgoing")
	cleared(t, ns)
	const other = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: other}"
	both := inEnvironment(ns, manifestsOf(t, "one", configMap, other))
	b := deployer(t)
	if err := b.Deploy(within(t, time.Minute), both, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	maps := admin.CoreV1().ConfigMaps(ns)
	patch := func(body string) {
		if _, err := maps.Patch(ctx, "other", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`{"metadata":{"labels":{"` + appLabel + `":"two"},"finalizers":["example.test/held"]}}`)
	t.Cleanup(func() { patch(`{"metadata":{"finalizers":null}}`) })
	if err := maps.Delete(ctx, "other", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	one := inEnvironment(ns, manifestsOf(t, "one", configMap))
	if err := b.CheckOnCluster(within(t, time.Minute), one); err != nil {
		t.Errorf("CheckOnCluster: %v", err)
	}
	if err := b.Deploy(within(t, time.Minute), one, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy: %v", err)
	}
	if err, want := b.CheckOnCluster(within(t, time.Minute), both), "configmap/other is two's; name one's otherwise"; err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of the app with the object: %v, want %q", err, want)
	}
}

func TestCheckOnClusterPassesAnAppWhoseRecordHoldsAKindThatCameKeptInNoNamespaceWhileItChecked(t *testing.T) {
	ctx := context.Background()
	ns := unique("recordscope")
	cleared(t, ns)
	app := manifestsOf(t, ns, configMap)
	if err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	maps := admin.CoreV1().ConfigMaps(ns)
	record, err := maps.Get(ctx, k3s.RecordOf(ns), metav1.GetOptions{})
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
	ns := unique("p7dep")
	cleared(t, ns)
	app := manifestsOf(t, ns, configMap)
	if err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	for nth := 1; nth <= 8; nth++ {
		addToRecord(t, ns, ns, "Widget.p7dep.example.test/w")
		b, ctx, reached := cutAtKinds(t, nth)
		start := time.Now()
		err := b.Deploy(ctx, app, func(orchestrator.Progress) {})
		took := time.Since(start)
		t.Logf("read %d: reached %t, err %v, took %s, record %q", nth, *reached, err, took.Round(100*time.Millisecond), recordText(t, ns, ns))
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
		if r := recordText(t, ns, ns); r != "ConfigMap/settings" {
			t.Errorf("read %d: the record after the deploy run again: %q", nth, r)
		}
	}
}

func TestARemovalInterruptedAtEachReadOfTheKindsEndsAtOnceAndRunAgainFinishes(t *testing.T) {
	t.Parallel()
	for nth := 1; nth <= 6; nth++ {
		ns := unique("p7rem")
		cleared(t, ns)
		app := manifestsOf(t, ns, configMap)
		if err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		addToRecord(t, ns, ns, "Widget.p7rem.example.test/w")
		b, ctx, reached := cutAtKinds(t, nth)
		start := time.Now()
		err := b.Remove(ctx, app.Ref(), func(orchestrator.Progress) {})
		took := time.Since(start)
		t.Logf("read %d: reached %t, err %v, took %s, record %q", nth, *reached, err, took.Round(100*time.Millisecond), recordText(t, ns, ns))
		if !*reached {
			if err != nil {
				t.Errorf("read %d not reached: %v", nth, err)
			}
			continue
		}
		if err == nil || err.Error() != "interrupted" || took > 2*time.Second {
			t.Errorf("Remove interrupted at its read %d of the cluster's kinds: %v after %s, want the cause at once", nth, err, took.Round(100*time.Millisecond))
		}
		if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("read %d: Remove again on the same backend: %v", nth, err)
		}
		if r := recordText(t, ns, ns); r != "<none>" {
			t.Errorf("read %d: the record after the removal run again: %q", nth, r)
		}
		if _, err := admin.CoreV1().ConfigMaps(ns).Get(context.Background(), "settings", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("read %d: the app's ConfigMap after the removal run again: %v, want it gone", nth, err)
		}
	}
}

func TestADomainInterruptedAtEachReadOfTheKindsEndsAtOnceAndGivenAgainServes(t *testing.T) {
	name := unique("p7dom")
	plain := deployer(t)
	deploy(t, plain, asking(name, ""))
	underNoDomain(t, plain)
	for nth := 1; nth <= 6; nth++ {
		addToRecord(t, name, name, "Widget.p7dom.example.test/w")
		if err := plain.ServeDefaultHostsUnder(within(t, time.Minute), ""); err != nil {
			t.Fatal(err)
		}
		b, ctx, reached := cutAtKinds(t, nth)
		start := time.Now()
		err := b.ServeDefaultHostsUnder(ctx, "p7.example.test")
		took := time.Since(start)
		t.Logf("read %d: reached %t, err %v, took %s, record %q", nth, *reached, err, took.Round(100*time.Millisecond), recordText(t, name, name))
		if !*reached {
			if err != nil {
				t.Errorf("read %d not reached: %v", nth, err)
			}
			continue
		}
		if err == nil || err.Error() != "interrupted" || took > 2*time.Second {
			t.Errorf("ServeDefaultHostsUnder interrupted at its read %d of the cluster's kinds: %v after %s, want the cause at once", nth, err, took.Round(100*time.Millisecond))
		}
		if err := b.ServeDefaultHostsUnder(within(t, time.Minute), "p7.example.test"); err != nil {
			t.Errorf("read %d: ServeDefaultHostsUnder again on the same backend: %v", nth, err)
		}
		list, err := admin.NetworkingV1().Ingresses(name).List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		hosts := 0
		for _, i := range list.Items {
			if strings.HasSuffix(i.Name, ".default-host") {
				hosts++
			}
		}
		if hosts != 2 {
			t.Errorf("read %d: %d default hosts after the domain given again, want 2", nth, hosts)
		}
	}
}

func TestAppsInterruptedAtTheReadOfTheKindsForAnOwnerEndsAtOnceAndReadAgainLists(t *testing.T) {
	ctx := context.Background()
	ns := unique("p7apps")
	cleared(t, ns)
	app := manifestsOf(t, ns, configMap)
	if err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	settings, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, "settings", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	owned := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "owned", OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "settings", UID: settings.UID, Controller: ptr.To(true)}}},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"p7": "owned"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"p7": "owned"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.test/owned:1"}}}},
		},
	}
	if _, err := admin.AppsV1().Deployments(ns).Create(ctx, owned, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	b, cut, reached := cutAtKinds(t, 1)
	start := time.Now()
	_, err = b.Apps(cut)
	took := time.Since(start)
	t.Logf("Apps: reached %t, err %v, took %s", *reached, err, took.Round(100*time.Millisecond))
	if !*reached || err == nil || err.Error() != "interrupted" || took > 2*time.Second {
		t.Errorf("Apps interrupted at its read of the cluster's kinds: reached %t, %v after %s, want the cause at once", *reached, err, took.Round(100*time.Millisecond))
	}
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatalf("Apps again on the same backend: %v", err)
	}
	found := false
	for _, s := range apps {
		if s.Name == ns {
			found = true
			t.Logf("the app: %+v", s)
			if len(s.Images) != 1 || s.Images[0] != "example.test/owned:1" {
				t.Errorf("the app's images %v, want that of the Deployment its ConfigMap controls", s.Images)
			}
		}
	}
	if !found {
		t.Errorf("Apps again doesn't list %s", ns)
	}
}

func TestADeployWhoseRecordStartsToBeDeletedAsItWritesItIsRefused(t *testing.T) {
	ctx := context.Background()
	name := unique("recordlate")
	app := manifestsOf(t, name, configMap)
	deploy(t, deployer(t), app)
	records := admin.CoreV1().ConfigMaps(name)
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
	more := manifestsOf(t, name, configMap, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: more}")
	err := b.Deploy(within(t, time.Minute), more, func(orchestrator.Progress) {})
	if want := "recording " + name + "'s objects: " + name + " is being removed; remove it again, then deploy it"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if _, err := admin.CoreV1().ConfigMaps(name).Get(ctx, "more", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the object the refused deploy added: %v, want none", err)
	}
}

func TestAnAppIsRefusedForAClaimThatAnotherAppsStatefulSetKeepsItsVolumeIn(t *testing.T) {
	ctx := context.Background()
	ns := unique("claimed")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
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
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "first", set)), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	claims := admin.CoreV1().PersistentVolumeClaims(ns)
	var made *corev1.PersistentVolumeClaim
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		c, err := claims.Get(ctx, "data-db-0", metav1.GetOptions{})
		if err == nil {
			made = c
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the StatefulSet's claim: %v", err)
		}
	}
	if made.Labels[appLabel] != "" || metav1.GetControllerOf(made) != nil {
		t.Fatalf("the StatefulSet's claim carries the labels %v and the owners %v, want it without an app's label and without a controller", made.Labels, made.OwnerReferences)
	}
	const claim = "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata: {name: data-db-0}\nspec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Mi}}}"
	second := inEnvironment(ns, manifestsOf(t, "second", claim))
	want := "persistentvolumeclaim/data-db-0 is first's; name second's otherwise"
	for call, err := range map[string]error{
		"CheckOnCluster": b.CheckOnCluster(within(t, time.Minute), second),
		"Deploy":         b.Deploy(within(t, time.Minute), second, func(orchestrator.Progress) {}),
	} {
		if err == nil || err.Error() != want {
			t.Errorf("%s of an app whose manifests name the claim of another app's StatefulSet: %v, want %q", call, err, want)
		}
	}
	if now, err := claims.Get(ctx, "data-db-0", metav1.GetOptions{}); err != nil || now.UID != made.UID || now.Labels[appLabel] != "" {
		t.Errorf("the claim after the refusals: %v, labelled %v; want it as it was", err, now.Labels)
	}
	loose := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-db-00"},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Mi")}},
		},
	}
	if _, err := claims.Create(ctx, loose, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	other := inEnvironment(ns, manifestsOf(t, "second", strings.Replace(claim, "data-db-0", "data-db-00", 1)))
	if err := b.CheckOnCluster(within(t, time.Minute), other); err != nil {
		t.Errorf("CheckOnCluster of an app whose manifests name a claim that is no StatefulSet's: %v", err)
	}
}

func TestAnAppIsDeployedAgainWithAClaimOfItsOwnThatAnotherAppsStatefulSetCameToName(t *testing.T) {
	ns := unique("ownclaim")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	second := inEnvironment(ns, manifestsOf(t, "second", claimOfDB))
	for _, app := range []model.App{second, inEnvironment(ns, manifestsOf(t, "first", setDB))} {
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", app.Name, err)
		}
	}
	for call, err := range map[string]error{
		"CheckOnCluster": b.CheckOnCluster(within(t, time.Minute), second),
		"Deploy":         b.Deploy(within(t, time.Minute), second, func(orchestrator.Progress) {}),
	} {
		if err != nil {
			t.Errorf("%s of the app whose claim carries its label, once another app's StatefulSet names it: %v", call, err)
		}
	}
}

func TestARemovalOfAnAppWhoseRecordIsBeingDeletedRemovesWhatWasMadeForItSinceItsDeploy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ns := unique("removegoing")
	cleared(t, ns)
	kubelet(t, ns)
	b := deployer(t)
	app := manifestsOf(t, ns, setDB)
	if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		if _, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data-db-0", metav1.GetOptions{}); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the StatefulSet's claim: %v", err)
		}
	}
	records := admin.CoreV1().ConfigMaps(ns)
	patch := func(finalizers string) {
		body := `{"metadata":{"finalizers":` + finalizers + `}}`
		if _, err := records.Patch(ctx, k3s.RecordOf(ns), types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`["example.test/held"]`)
	t.Cleanup(func() { patch("null") })
	if err := records.Delete(ctx, k3s.RecordOf(ns), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.Remove(within(t, 90*time.Second), app.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Remove: %v", err)
	}
	if _, err := admin.AppsV1().StatefulSets(ns).Get(ctx, "db", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the StatefulSet after the removal: %v, want it gone", err)
	}
	if _, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data-db-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the StatefulSet's claim after the removal: %v, want it gone", err)
	}
}

func TestADeployWhoseObjectStartsToBeDeletedAsItWritesItIsRefused(t *testing.T) {
	ctx := context.Background()
	name := unique("objectlate")
	app := manifestsOf(t, name, configMap)
	deploy(t, deployer(t), app)
	maps := admin.CoreV1().ConfigMaps(name)
	patch := func(finalizers string) {
		body := `{"metadata":{"finalizers":` + finalizers + `}}`
		if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`["example.test/held"]`)
	t.Cleanup(func() { patch("null") })
	b := replacingAt(t, http.MethodPatch, "/configmaps/settings", func() {
		if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
	})
	changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
	err := b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {})
	if want := "applying " + name + "'s objects: configmap/settings is being deleted; deploy " + name + " once it is gone"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if now, err := maps.Get(ctx, "settings", metav1.GetOptions{}); err != nil || now.Data["a"] != "b" {
		t.Errorf("the object being deleted after the refused deploy: %v, with %v; want it as it was", err, now.Data)
	}
}

const claimOfDB = "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata: {name: data-db-0}\nspec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Mi}}}"

const setDB = `apiVersion: apps/v1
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

func TestADeployWhoseRecordStartsToBeDeletedAfterItFirstWroteItIsRefusedAtItsLastWrite(t *testing.T) {
	ctx := context.Background()
	name := unique("recordlast")
	app := manifestsOf(t, name, configMap)
	deploy(t, deployer(t), app)
	records := admin.CoreV1().ConfigMaps(name)
	patch := func(finalizers string) {
		body := `{"metadata":{"finalizers":` + finalizers + `}}`
		if _, err := records.Patch(ctx, k3s.RecordOf(name), types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	}
	patch(`["example.test/held"]`)
	t.Cleanup(func() { patch("null") })
	b := replacingAt(t, http.MethodPatch, "/configmaps/settings", func() {
		if err := records.Delete(ctx, k3s.RecordOf(name), metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
	})
	err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
	if want := "recording " + name + "'s objects: " + name + " is being removed; remove it again, then deploy it"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
}

func TestCheckOnClusterForANamespaceThatIsntThereRefusesAKindKeptInNoNamespaceThatCameWhileItChecked(t *testing.T) {
	ctx := context.Background()
	issuers := objects.Resource(clusterIssuers)
	t.Cleanup(func() {
		if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Errorf("restoring the issuer: %v", err)
		}
	})
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	ns := unique("freshscope")
	gadgets := schema.GroupVersionResource{Group: "fresh.example.test", Version: "v1", Resource: "gadgets"}
	t.Cleanup(func() { objects.Resource(crds).Delete(ctx, "gadgets.fresh.example.test", metav1.DeleteOptions{}) })
	b := replacingAt(t, http.MethodGet, "/clusterissuers/moostack", func() {
		if _, err := objects.Resource(crds).Create(ctx, definition("fresh.example.test", "Gadget", "gadgets", "Cluster"), metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
		for range 100 {
			if _, err := objects.Resource(gadgets).List(ctx, metav1.ListOptions{}); err == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Error("the kind didn't come")
	})
	app := manifestsOf(t, ns, configMap, "apiVersion: fresh.example.test/v1\nkind: Gadget\nmetadata: {name: g}", "apiVersion: fresh.example.test/v1\nkind: Gadget\nmetadata: {name: h}")
	want := "gadget/g isn't in a namespace; an app's manifests hold only objects of its namespace"
	if err := b.CheckOnCluster(within(t, time.Minute), app); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster: %v, want %q", err, want)
	}
	absent(t, ns)
}

func TestTheCheckOnTheClusterReadsTheClustersKindsOnceForARecordOf50ObjectsOfAKindThatIsGone(t *testing.T) {
	ctx := context.Background()
	ns := unique("retired")
	cleared(t, ns)
	app := manifestsOf(t, ns, configMap)
	if err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	maps := admin.CoreV1().ConfigMaps(ns)
	record, err := maps.Get(ctx, k3s.RecordOf(ns), metav1.GetOptions{})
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
	ctx := context.Background()
	for what, beside := range map[string]func(maps func(body string), remove func(), patches, gets int){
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
		deploy(t, deployer(t), manifestsOf(t, name, configMap))
		maps := admin.CoreV1().ConfigMaps(name)
		annotate := func(body string) {
			if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
				t.Error(err)
			}
		}
		remove := func() {
			if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
		}
		var mu sync.Mutex
		patches, gets := 0, 0
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, "/configmaps/settings") {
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
		changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
		if err := b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Deploy over an object %s: %v", what, err)
		}
		if now, err := maps.Get(ctx, "settings", metav1.GetOptions{}); err != nil || now.Data["a"] != "c" || now.Labels[appLabel] != name {
			t.Errorf("the object %s, after the deploy: %v, %+v; want it the app's as applied", what, err, now)
		}
	}
}

func TestADeployIsRefusedForAnObjectThatKeptChangingAndThenStartedToBeDeleted(t *testing.T) {
	ctx := context.Background()
	name := unique("changinggoing")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	maps := admin.CoreV1().ConfigMaps(name)
	patch := func(body string) {
		if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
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
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/configmaps/settings") {
				mu.Lock()
				if patches++; patches < 4 {
					patch(fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, patches))
				} else if patches == 4 {
					if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil {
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
	changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
	err = b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {})
	if want := "applying " + name + "'s objects: configmap/settings is being deleted; deploy " + name + " once it is gone"; err == nil || err.Error() != want {
		t.Errorf("Deploy: %v, want %q", err, want)
	}
	if now, err := maps.Get(ctx, "settings", metav1.GetOptions{}); err != nil || now.Data["a"] != "b" {
		t.Errorf("the object being deleted after the refused deploy: %v, with %v; want it as it was", err, now.Data)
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
	ctx := context.Background()
	changed := func(name string) model.App {
		return manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
	}
	name := unique("anewlate")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	maps := admin.CoreV1().ConfigMaps(name)
	var made *corev1.ConfigMap
	b := besideEachRequest(t, func(method string, nth int) {
		switch {
		case method != http.MethodPatch:
		case nth < 4:
			body := fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, nth)
			if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		case nth == 4:
			if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
			var err error
			if made, err = maps.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings"}, Data: map[string]string{"a": "theirs"}}, metav1.CreateOptions{}); err != nil {
				t.Error(err)
			}
		}
	}, "/configmaps/settings")
	if err := b.Deploy(within(t, time.Minute), changed(name), func(orchestrator.Progress) {}); err == nil || made == nil {
		t.Fatalf("Deploy over an object made anew before its fourth write, reached: %t: %v, want an error", made != nil, err)
	}
	if now, err := maps.Get(ctx, "settings", metav1.GetOptions{}); err != nil || now.UID != made.UID || now.ResourceVersion != made.ResourceVersion {
		t.Errorf("the object that took the name: %v, %+v; want it as it was made", err, now)
	}

	name = unique("making")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	maps = admin.CoreV1().ConfigMaps(name)
	b = besideEachRequest(t, func(method string, _ int) {
		switch method {
		case http.MethodGet:
			if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				t.Error(err)
			}
		case http.MethodPost:
			if _, err := maps.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings"}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
				t.Error(err)
			}
		}
	}, "/configmaps/settings", "/namespaces/"+name+"/configmaps")
	err := b.Deploy(within(t, time.Minute), changed(name), func(orchestrator.Progress) {})
	if want := "applying " + name + "'s objects: configmap/settings: another keeps making it"; err == nil || err.Error() != want {
		t.Errorf("Deploy over an object that another deletes before each read and makes before each create: %v, want %q", err, want)
	}
}

func TestADeployWithAVersionInItsManifestIsRefusedOnceTheObjectChangedSince(t *testing.T) {
	ctx := context.Background()
	name := unique("versioned")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	maps := admin.CoreV1().ConfigMaps(name)
	first, err := maps.Get(ctx, "settings", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(`{"data":{"a":"newer"}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	stale := manifestsOf(t, name, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings, resourceVersion: \""+first.ResourceVersion+"\"}\ndata: {a: c}")
	err = deployer(t).Deploy(within(t, time.Minute), stale, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "configmap/settings: ") || !strings.Contains(err.Error(), "the object has been modified") {
		t.Errorf("Deploy of a manifest with the version of before a change: %v, want the conflict", err)
	}
	now, err := maps.Get(ctx, "settings", metav1.GetOptions{})
	if err != nil || now.Data["a"] != "newer" {
		t.Errorf("the object after the refused deploy: %v, with %v; want the newer data", err, now.Data)
	}
	current := manifestsOf(t, name, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings, resourceVersion: \""+now.ResourceVersion+"\"}\ndata: {a: c}")
	if err := deployer(t).Deploy(within(t, time.Minute), current, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy of a manifest with the object's version: %v", err)
	}
}

func TestADeployOverAnObjectThatNeverStopsChangingEndsWithTheConflictAndLeavesIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("neverstill")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	maps := admin.CoreV1().ConfigMaps(name)
	b := besideEachRequest(t, func(method string, nth int) {
		if method == http.MethodPatch {
			body := fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, nth)
			if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		}
	}, "/configmaps/settings")
	changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
	err := b.Deploy(within(t, 5*time.Second), changed, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "configmap/settings: ") || !strings.Contains(err.Error(), "the object has been modified") && !strings.Contains(err.Error(), "context deadline") {
		t.Errorf("Deploy: %v, want the conflict, or the request that the deadline ended", err)
	}
	if now, err := maps.Get(ctx, "settings", metav1.GetOptions{}); err != nil || now.Data["a"] != "b" {
		t.Errorf("the object after the refused deploy: %v, with %v; want it as it was", err, now.Data)
	}
}

func TestADeployWhoseWriteGetsNoAnswerEndsNamingTheObjectAndTheCause(t *testing.T) {
	t.Parallel()
	name := unique("noanswer")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/configmaps/settings") {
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
	changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
	err = b.Deploy(within(t, 4*time.Second), changed, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), "applying "+name+"'s objects: configmap/settings: ") || !strings.Contains(err.Error(), "context deadline exceeded") {
		t.Errorf("Deploy whose write of an object gets no answer: %v, want the object and the request's failure", err)
	}
}

func TestADeployWithAVersionThatIsNoTextInItsManifestIsRefusedAsTheClusterRefusesIt(t *testing.T) {
	name := unique("numbered")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	numbered := manifestsOf(t, name, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings, resourceVersion: 5}\ndata: {a: c}")
	err := deployer(t).Deploy(within(t, time.Minute), numbered, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "configmap/settings: ") || !strings.Contains(err.Error(), "resourceVersion") {
		t.Errorf("Deploy of a manifest whose version is a number: %v, want the cluster's refusal of it", err)
	}
	if now, err := admin.CoreV1().ConfigMaps(name).Get(context.Background(), "settings", metav1.GetOptions{}); err != nil || now.Data["a"] != "b" {
		t.Errorf("the object after the refused deploy: %v, with %v; want it as it was", err, now.Data)
	}
}

func TestADeployEndedByItsDeadlineBesideAnObjectThatKeepsChangingOrBeingMadeNamesTheObject(t *testing.T) {
	ctx := context.Background()
	name := unique("deadline")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	maps := admin.CoreV1().ConfigMaps(name)
	changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
	var mu sync.Mutex
	patches := 0
	config := rest.CopyConfig(adminConfig)
	config.QPS, config.Burst = 0, 0
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/configmaps/settings") {
				mu.Lock()
				patches++
				body := fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, patches)
				mu.Unlock()
				if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil {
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
		if err == nil || !strings.Contains(err.Error(), "configmap/settings: ") || !strings.Contains(err.Error(), "the object has been modified") && !strings.Contains(err.Error(), "context deadline") {
			t.Errorf("Deploy, at the client's own limits, over an object that never stops changing: %v, want the conflict, or the request that the deadline ended", err)
		}
	}
	making := besideEachRequest(t, func(method string, _ int) {
		switch method {
		case http.MethodGet:
			if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				t.Error(err)
			}
		case http.MethodPost:
			if _, err := maps.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings"}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
				t.Error(err)
			}
		}
	}, "/configmaps/settings", "/namespaces/"+name+"/configmaps")
	err = making.Deploy(within(t, 250*time.Millisecond), changed, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "configmap/settings") {
		t.Errorf("Deploy ended by its deadline while another keeps making the object: %v, want the object named", err)
	}
}

func TestAnAppIsRefusedForASecretThatAnotherAppsCertificateIssues(t *testing.T) {
	ctx := context.Background()
	const ingress = "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: front}\nspec:\n  tls: [{hosts: [front.example.test], secretName: front-tls}]\n  rules: [{host: front.example.test}]"
	secretOf := func(name string) string {
		return "apiVersion: v1\nkind: Secret\nmetadata: {name: " + name + "}\nstringData: {tls.crt: ours}"
	}
	served := func(t *testing.T, b *k3s.Backend, ns string) (issue func(certificate, into, secret string)) {
		t.Helper()
		cleared(t, ns)
		kubelet(t, ns)
		if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "first", ingress)), func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		front, err := admin.NetworkingV1().Ingresses(ns).Get(ctx, "front", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return func(certificate, into, secret string) {
			c := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
				"metadata": map[string]any{"name": certificate},
				"spec":     map[string]any{"secretName": into, "dnsNames": []any{"front.example.test"}},
			}}
			c.SetOwnerReferences([]metav1.OwnerReference{*metav1.NewControllerRef(front, networkingv1.SchemeGroupVersion.WithKind("Ingress"))})
			if _, err := objects.Resource(certificates).Namespace(ns).Create(ctx, c, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
				t.Error(err)
			}
			issued := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: secret, Annotations: map[string]string{"cert-manager.io/certificate-name": certificate}},
				Data:       map[string][]byte{"tls.crt": []byte("theirs")},
			}
			if _, err := admin.CoreV1().Secrets(ns).Create(ctx, issued, metav1.CreateOptions{}); err != nil {
				t.Error(err)
			}
		}
	}
	theirs := func(t *testing.T, ns, secret string) {
		t.Helper()
		now, err := admin.CoreV1().Secrets(ns).Get(ctx, secret, metav1.GetOptions{})
		if err != nil || string(now.Data["tls.crt"]) != "theirs" || now.Labels[appLabel] != "" {
			t.Errorf("the certificate's Secret %s after the refusal: %v, labelled %v, with %q; want it as it was issued", secret, err, now.Labels, now.Data["tls.crt"])
		}
	}
	const want = "secret/front-tls is first's; name second's otherwise"

	ns := unique("issued")
	b := deployer(t)
	issue := served(t, b, ns)
	issue("front-tls", "front-tls", "front-tls")
	second := inEnvironment(ns, manifestsOf(t, "second", secretOf("front-tls")))
	for call, err := range map[string]error{
		"CheckOnCluster": b.CheckOnCluster(within(t, time.Minute), second),
		"Deploy":         b.Deploy(within(t, time.Minute), second, func(orchestrator.Progress) {}),
	} {
		if err == nil || err.Error() != want {
			t.Errorf("%s of an app whose manifests name the Secret of another app's certificate: %v, want %q", call, err, want)
		}
	}
	theirs(t, ns, "front-tls")
	if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("second"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the record of the refused app: %v, want none", err)
	}

	issue("front-tls", "front-tls", "copied")
	issue("gone", "gone-tls", "gone-tls")
	if err := objects.Resource(certificates).Namespace(ns).Delete(ctx, "gone", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	loose := inEnvironment(ns, manifestsOf(t, "second", secretOf("copied"), secretOf("gone-tls")))
	if err := b.CheckOnCluster(within(t, time.Minute), loose); err != nil {
		t.Errorf("CheckOnCluster of an app whose manifests name a Secret that a certificate issuing into another names, and one whose certificate is gone: %v", err)
	}
	if err := b.Deploy(within(t, time.Minute), loose, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy of an app whose manifests name a Secret that a certificate issuing into another names, and one whose certificate is gone: %v", err)
	}
	if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "first", ingress, secretOf("front-tls"))), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy of the app whose certificate issues the Secret, with the Secret in its manifests: %v", err)
	}

	ns = unique("issuedlate")
	issue = served(t, deployer(t), ns)
	late := besideEachRequest(t, func(method string, nth int) {
		if method == http.MethodGet && nth == 1 {
			issue("front-tls", "front-tls", "front-tls")
		}
	}, "/namespaces/"+ns+"/secrets/front-tls")
	err := late.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "second", secretOf("front-tls"))), func(orchestrator.Progress) {})
	if lateWant := "applying second's objects: " + want; err == nil || err.Error() != lateWant {
		t.Errorf("Deploy of an app whose Secret another app's certificate issued since it was checked: %v, want %q", err, lateWant)
	}
	theirs(t, ns, "front-tls")
}

func TestADeployIsRefusedForAnObjectMadeAnewWhileItWaitedToWriteItAgain(t *testing.T) {
	ctx := context.Background()
	name := unique("anewwaiting")
	deploy(t, deployer(t), manifestsOf(t, name, configMap))
	maps := admin.CoreV1().ConfigMaps(name)
	var made *corev1.ConfigMap
	patches, gets := 0, 0
	b := besideEachRequest(t, func(method string, _ int) {
		switch {
		case method == http.MethodPatch:
			if patches++; patches == 1 {
				if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/written":"1"}}}`), metav1.PatchOptions{}); err != nil {
					t.Error(err)
				}
			}
		case method == http.MethodGet && patches > 0:
			if gets++; gets == 2 {
				if err := maps.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil {
					t.Error(err)
				}
				restored := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: map[string]string{appLabel: name}}, Data: map[string]string{"a": "restored"}}
				var err error
				if made, err = maps.Create(ctx, restored, metav1.CreateOptions{}); err != nil {
					t.Error(err)
				}
			}
		}
	}, "/configmaps/settings")
	changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
	err := b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {})
	if made == nil {
		t.Fatalf("Deploy: %v; the object wasn't made anew between its read after the conflict and its next", err)
	}
	if err == nil || !strings.Contains(err.Error(), "configmap/settings: ") || !strings.Contains(err.Error(), "the object has been modified") {
		t.Errorf("Deploy over an object of the app made anew after a conflict, before it was read again: %v, want the conflict", err)
	}
	if now, err := maps.Get(ctx, "settings", metav1.GetOptions{}); err != nil || now.UID != made.UID || now.Data["a"] != "restored" {
		t.Errorf("the object that took the name: %v, %+v; want it as it was made", err, now)
	}
}

func TestADeployRefusedByTheClusterAfterAConflictNearItsDeadlineEndsWithTheRefusal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("refusedlate")
	const fixed = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings}\nimmutable: true\ndata: {a: b}"
	deploy(t, deployer(t), manifestsOf(t, name, fixed))
	maps := admin.CoreV1().ConfigMaps(name)
	var mu sync.Mutex
	patches := 0
	var left time.Duration
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/configmaps/settings") {
				mu.Lock()
				patches++
				nth := patches
				mu.Unlock()
				at, _ := r.Context().Deadline()
				if nth == 1 {
					if _, err := maps.Patch(ctx, "settings", types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/written":"1"}}}`), metav1.PatchOptions{}); err != nil {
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
	changed := manifestsOf(t, name, strings.Replace(fixed, "a: b", "a: c", 1))
	err = b.Deploy(within(t, 5*time.Second), changed, func(orchestrator.Progress) {})
	mu.Lock()
	defer mu.Unlock()
	if patches != 2 || left <= 0 || left >= time.Second {
		t.Fatalf("Deploy: %v, after %d writes of the object, the second answered %v before the deadline; want two, the second in its last second", err, patches, left)
	}
	if err == nil || !strings.Contains(err.Error(), "configmap/settings: ") || !strings.Contains(err.Error(), "immutable") || strings.Contains(err.Error(), "the object has been modified") {
		t.Errorf("Deploy that the cluster refused in its last second, after a conflict: %v, want the cluster's refusal of the immutable object", err)
	}
}

func certificateInto(t *testing.T, ns, name, secret string, labels, annotations map[string]string) {
	t.Helper()
	c := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cert-manager.io/v1", "kind": "Certificate",
		"metadata": map[string]any{"name": name},
		"spec":     map[string]any{"secretName": secret},
	}}
	c.SetLabels(labels)
	c.SetAnnotations(annotations)
	if _, err := objects.Resource(certificates).Namespace(ns).Create(context.Background(), c, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func setOf(t *testing.T, ns, app string) {
	t.Helper()
	set := decode(t, setDB)[0]
	set.SetLabels(map[string]string{appLabel: app})
	if _, err := objects.Resource(resources["StatefulSet"]).Namespace(ns).Create(context.Background(), set, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestEachOperationOnAnObjectOfTheAppsRecordHoldsForEachUserOfIt(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	ctx := context.Background()
	const other = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: other}"
	const secret = "apiVersion: v1\nkind: Secret\nmetadata: {name: kept-tls}\nstringData: {tls.crt: ours}"
	const issued = "cert-manager.io/certificate-name"
	certificate := func(into string, labels, annotations map[string]string) func(*testing.T, string) {
		return func(t *testing.T, ns string) { certificateInto(t, ns, "kept", into, labels, annotations) }
	}
	two := map[string]string{appLabel: "two"}
	users := map[string]struct {
		manifest, kind, name string
		annotations          map[string]string
		used                 func(t *testing.T, ns string)
		applied              string
		pruned, removed      bool
		recorded             bool
	}{
		"a Secret that another app's certificate issues": {
			manifest: secret, kind: "Secret", name: "kept-tls", annotations: map[string]string{issued: "kept"}, used: certificate("kept-tls", two, nil),
			applied: "secret/kept-tls is two's; name one's otherwise", pruned: true, removed: true,
		},
		"a Secret that a Helm release's certificate issues": {
			manifest: secret, kind: "Secret", name: "kept-tls", annotations: map[string]string{issued: "kept"},
			used:    certificate("kept-tls", nil, map[string]string{"meta.helm.sh/release-name": "theirs"}),
			applied: "secret/kept-tls is of the Helm release theirs; name one's otherwise", pruned: true, removed: true,
		},
		"a Secret that nobody's certificate issues": {
			manifest: secret, kind: "Secret", name: "kept-tls", annotations: map[string]string{issued: "kept"}, used: certificate("kept-tls", nil, nil),
			pruned: true, recorded: true,
		},
		"a Secret that the app's own certificate issues": {
			manifest: secret, kind: "Secret", name: "kept-tls", annotations: map[string]string{issued: "kept"}, used: certificate("kept-tls", map[string]string{appLabel: "one"}, nil),
			pruned: true, recorded: true,
		},
		"a Secret that names a certificate of another app that issues another": {
			manifest: secret, kind: "Secret", name: "kept-tls", annotations: map[string]string{issued: "kept"}, used: certificate("other-tls", two, nil),
			pruned: true, recorded: true,
		},
		"a Secret that names a certificate that isn't there": {
			manifest: secret, kind: "Secret", name: "kept-tls", annotations: map[string]string{issued: "kept"},
			pruned: true, recorded: true,
		},
		"a Secret that names what is no certificate's name": {
			manifest: secret, kind: "Secret", name: "kept-tls", annotations: map[string]string{issued: "a/\x1b[31mb"},
			pruned: true, recorded: true,
		},
		"a Secret that names no certificate": {
			manifest: secret, kind: "Secret", name: "kept-tls",
			pruned: true, recorded: true,
		},
		"a claim that another app's StatefulSet keeps its volume in": {
			manifest: claimOfDB, kind: "PersistentVolumeClaim", name: "data-db-0", used: func(t *testing.T, ns string) { setOf(t, ns, "two") },
			applied: "persistentvolumeclaim/data-db-0 is two's; name one's otherwise", pruned: true, removed: true, recorded: true,
		},
	}
	for whose, c := range users {
		for _, operation := range []string{"a check with it", "a deploy with it", "a deploy without it", "a removal"} {
			t.Run(operation+" on "+whose, func(t *testing.T) {
				ns := unique("used")
				cleared(t, ns)
				app := inEnvironment(ns, manifestsOf(t, "one", c.manifest, other))
				if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				resource := resources[c.kind]
				if c.kind == "PersistentVolumeClaim" {
					resource = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
				}
				kept := objects.Resource(resource).Namespace(ns)
				unlabelled, err := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]any{appLabel: nil}, "annotations": c.annotations}})
				if err != nil {
					t.Fatal(err)
				}
				made, err := kept.Patch(ctx, c.name, types.MergePatchType, unlabelled, metav1.PatchOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if c.used != nil {
					c.used(t, ns)
				}
				left := true
				switch operation {
				case "a check with it":
					err := b.CheckOnCluster(within(t, time.Minute), app)
					if c.applied == "" && err != nil || c.applied != "" && (err == nil || err.Error() != c.applied) {
						t.Errorf("CheckOnCluster: %v, want %q", err, c.applied)
					}
				case "a deploy with it":
					err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {})
					if c.applied == "" && err != nil || c.applied != "" && (err == nil || err.Error() != c.applied) {
						t.Errorf("Deploy: %v, want %q", err, c.applied)
					}
					now, err := kept.Get(ctx, c.name, metav1.GetOptions{})
					if taken := err == nil && now.GetLabels()[appLabel] == "one"; taken != (c.applied == "") {
						t.Errorf("the object is the app's as applied: %t, %v", taken, err)
					}
					left = c.applied != ""
				case "a deploy without it":
					if err := b.Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "one", other)), func(orchestrator.Progress) {}); err != nil {
						t.Fatalf("Deploy: %v", err)
					}
					record, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf("one"), metav1.GetOptions{})
					if err != nil || strings.Contains(record.Data["objects"], c.kind+"/"+c.name) != c.recorded {
						t.Errorf("the record lists %q, %v; want the object in it: %t", record.Data["objects"], err, c.recorded)
					}
					left = c.pruned
				case "a removal":
					if err := b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {}); err != nil {
						t.Fatalf("Remove: %v", err)
					}
					left = c.removed
				}
				now, err := kept.Get(ctx, c.name, metav1.GetOptions{})
				if is := err == nil && now.GetDeletionTimestamp() == nil && now.GetUID() == made.GetUID() && now.GetLabels()[appLabel] == ""; is != left {
					t.Errorf("the object is left as it was: %t, %v; want %t", is, err, left)
				}
			})
		}
	}
}

func TestAnAppIsRefusedAtTheWriteForAClaimThatAnotherAppsStatefulSetTookSinceItWasCheckedAndIsDeployedWithoutIt(t *testing.T) {
	ctx := context.Background()
	ns := unique("claimedlate")
	cleared(t, ns)
	kubelet(t, ns)
	claims := admin.CoreV1().PersistentVolumeClaims(ns)
	if err := deployer(t).Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "first", configMap)), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	late := besideEachRequest(t, func(method string, nth int) {
		if method != http.MethodGet || nth != 1 {
			return
		}
		setOf(t, ns, "first")
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			if _, err := claims.Get(ctx, "data-db-0", metav1.GetOptions{}); err == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Error("the StatefulSet made no claim")
				return
			}
		}
	}, "/namespaces/"+ns+"/persistentvolumeclaims/data-db-0")
	second := inEnvironment(ns, manifestsOf(t, "second", configMap2, claimOfDB))
	err := late.Deploy(within(t, time.Minute), second, func(orchestrator.Progress) {})
	if want := "applying second's objects: persistentvolumeclaim/data-db-0 is first's; name second's otherwise"; err == nil || err.Error() != want {
		t.Fatalf("Deploy of an app whose claim another app's StatefulSet took since it was checked: %v, want %q", err, want)
	}
	if now, err := claims.Get(ctx, "data-db-0", metav1.GetOptions{}); err != nil || now.Labels[appLabel] != "" {
		t.Errorf("the claim after the refusal: %v, labelled %v; want it without an app's label", err, now.Labels)
	}

	if _, err := claims.Patch(ctx, "data-db-0", types.MergePatchType, []byte(`{"metadata":{"finalizers":["example.test/held"]}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		claims.Patch(ctx, "data-db-0", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	if err := claims.Delete(ctx, "data-db-0", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	without := inEnvironment(ns, manifestsOf(t, "second", configMap2))
	b := deployer(t)
	if err := b.CheckOnCluster(within(t, time.Minute), without); err != nil {
		t.Errorf("CheckOnCluster of the app without the claim, while the other app's claim is being deleted: %v", err)
	}
	if err := b.Deploy(within(t, time.Minute), without, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy of the app without the claim, while the other app's claim is being deleted: %v", err)
	}
	if now, err := claims.Get(ctx, "data-db-0", metav1.GetOptions{}); err != nil || now.Labels[appLabel] != "" {
		t.Errorf("the claim after the deploy without it: %v, labelled %v; want it there without an app's label", err, now.Labels)
	}
}

const configMap2 = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings2}\ndata: {a: b}"

func TestAnAppIsRefusedForASecretWhoseCertificateCantBeReadAndTheSecretIsLeft(t *testing.T) {
	ctx := context.Background()
	ns := unique("unread")
	cleared(t, ns)
	if err := deployer(t).Deploy(within(t, time.Minute), inEnvironment(ns, manifestsOf(t, "first", configMap)), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	certificateInto(t, ns, "front", "front-tls", map[string]string{appLabel: "first"}, nil)
	issued := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "front-tls", Annotations: map[string]string{"cert-manager.io/certificate-name": "front"}},
		Data:       map[string][]byte{"tls.crt": []byte("theirs")},
	}
	if _, err := admin.CoreV1().Secrets(ns).Create(ctx, issued, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/certificates/front") {
				return answer(r, http.StatusInternalServerError, "application/json", `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the store is down","reason":"InternalError","code":500}`), nil
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	second := inEnvironment(ns, manifestsOf(t, "second", "apiVersion: v1\nkind: Secret\nmetadata: {name: front-tls}\nstringData: {tls.crt: ours}"))
	for call, err := range map[string]error{
		"CheckOnCluster": b.CheckOnCluster(within(t, time.Minute), second),
		"Deploy":         b.Deploy(within(t, time.Minute), second, func(orchestrator.Progress) {}),
	} {
		if err == nil || !strings.Contains(err.Error(), "reading certificate/front: ") || !strings.Contains(err.Error(), "the store is down") {
			t.Errorf("%s of an app that names a Secret whose certificate can't be read: %v, want the failed read", call, err)
		}
	}
	if now, err := admin.CoreV1().Secrets(ns).Get(ctx, "front-tls", metav1.GetOptions{}); err != nil || string(now.Data["tls.crt"]) != "theirs" || now.Labels[appLabel] != "" {
		t.Errorf("the Secret after the failed reads: %v, labelled %v; want it as it was issued", err, now.Labels)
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
			method: http.MethodPatch, within: 5 * time.Second, want: "configmap/settings: ",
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
			name := unique("followed")
			deploy(t, deployer(t), manifestsOf(t, name, configMap))
			settings := admin.CoreV1().ConfigMaps(name)
			var mu sync.Mutex
			conflicted, followed := false, false
			config := rest.CopyConfig(adminConfig)
			config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
				return roundTripper(func(r *http.Request) (*http.Response, error) {
					if !strings.HasSuffix(r.URL.Path, "/configmaps/settings") {
						return rt.RoundTrip(r)
					}
					mu.Lock()
					first := r.Method == http.MethodPatch && !conflicted
					follows := conflicted && !followed && r.Method == c.method
					conflicted, followed = conflicted || first, followed || follows
					mu.Unlock()
					switch {
					case first:
						if _, err := settings.Patch(ctx, "settings", types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/written":"1"}}}`), metav1.PatchOptions{}); err != nil {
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
			changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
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
			data := map[bool]string{false: "b", true: "c"}[c.dropped]
			if now, err := settings.Get(ctx, "settings", metav1.GetOptions{}); err != nil || now.Data["a"] != data {
				t.Errorf("the object after the failed deploy: %v, with %v; want a: %s", err, now.Data, data)
			}
		})
	}
}

func TestSequencesOfTwoAppsOperationsLeaveTheSecretThatOnesCertificateIssues(t *testing.T) {
	ctx := context.Background()
	ns := unique("issuedpairs")
	cleared(t, ns)
	b := deployer(t)
	const certificate = "apiVersion: cert-manager.io/v1\nkind: Certificate\nmetadata: {name: front}\nspec: {secretName: front-tls}"
	const secret = "apiVersion: v1\nkind: Secret\nmetadata: {name: front-tls}\nstringData: {tls.crt: ours}"
	first := inEnvironment(ns, manifestsOf(t, "first", configMap, certificate))
	if err := b.Deploy(within(t, time.Minute), first, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	secrets := admin.CoreV1().Secrets(ns)
	issued, err := secrets.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "front-tls", Annotations: map[string]string{"cert-manager.io/certificate-name": "front"}},
		Data:       map[string][]byte{"tls.crt": []byte("theirs")},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	with := inEnvironment(ns, manifestsOf(t, "second", configMap2, secret))
	without := inEnvironment(ns, manifestsOf(t, "second", configMap2))
	const refusal = "secret/front-tls is first's; name second's otherwise"
	rng := rand.New(rand.NewPCG(7, 18))
	t.Logf("the generator's seed is 7, 18")
	deployed := false
	for step := range 24 {
		var did string
		var err error
		switch rng.IntN(5) {
		case 0:
			did = "CheckOnCluster of second with the Secret"
			if err = b.CheckOnCluster(within(t, time.Minute), with); err == nil || err.Error() != refusal {
				t.Fatalf("step %d: %s: %v, want %q", step, did, err, refusal)
			}
		case 1:
			did = "Deploy of second with the Secret"
			if err = b.Deploy(within(t, time.Minute), with, func(orchestrator.Progress) {}); err == nil || err.Error() != refusal {
				t.Fatalf("step %d: %s: %v, want %q", step, did, err, refusal)
			}
		case 2:
			did = "Deploy of second without the Secret"
			if err = b.Deploy(within(t, time.Minute), without, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("step %d: %s: %v", step, did, err)
			}
			deployed = true
		case 3:
			did = "Remove of second"
			if err = b.Remove(within(t, time.Minute), with.Ref(), func(orchestrator.Progress) {}); deployed && err != nil || !deployed && !errors.Is(err, orchestrator.ErrNoApp) {
				t.Fatalf("step %d: %s, deployed: %t: %v", step, did, deployed, err)
			}
			deployed = false
		case 4:
			did = "Deploy of first"
			if err = b.Deploy(within(t, time.Minute), first, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("step %d: %s: %v", step, did, err)
			}
		}
		now, err := secrets.Get(ctx, "front-tls", metav1.GetOptions{})
		if err != nil || now.UID != issued.UID || now.ResourceVersion != issued.ResourceVersion {
			t.Fatalf("step %d: after %s the Secret of first's certificate: %v, %+v; want it as it was issued", step, did, err, now)
		}
	}
}

func TestSequencesOfAnothersWritesBesideADeploysNeverHaveItWriteWhatWasMadeAfterAConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(3, 29))
	t.Logf("the generator's seed is 3, 29")
	for sequence := range 16 {
		name := unique("besides")
		deploy(t, deployer(t), manifestsOf(t, name, configMap))
		settings := admin.CoreV1().ConfigMaps(name)
		var mu sync.Mutex
		conflicted := false
		after := map[types.UID]string{}
		var did []string
		acts := 0
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if !strings.HasSuffix(r.URL.Path, "/configmaps/settings") {
					return rt.RoundTrip(r)
				}
				mu.Lock()
				if acts < 6 {
					switch act := rng.IntN(5); act {
					case 0:
						acts++
						did = append(did, "changed before a "+r.Method)
						body := fmt.Sprintf(`{"metadata":{"annotations":{"example.test/written":"%d"}}}`, acts)
						if _, err := settings.Patch(ctx, "settings", types.MergePatchType, []byte(body), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
							t.Error(err)
						}
					case 1:
						acts++
						did = append(did, "deleted before a "+r.Method)
						if err := settings.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
							t.Error(err)
						}
					case 2, 3:
						acts++
						labels := map[string]string{appLabel: name}
						if act == 3 {
							labels = nil
						}
						did = append(did, fmt.Sprintf("made anew with the labels %v before a %s", labels, r.Method))
						if err := settings.Delete(ctx, "settings", metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
							t.Error(err)
						}
						made, err := settings.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: labels}, Data: map[string]string{"a": "theirs"}}, metav1.CreateOptions{})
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
		changed := manifestsOf(t, name, strings.Replace(configMap, "a: b", "a: c", 1))
		err = b.Deploy(within(t, time.Minute), changed, func(orchestrator.Progress) {})
		mu.Lock()
		now, read := settings.Get(ctx, "settings", metav1.GetOptions{})
		switch version, made := after[now.UID]; {
		case read != nil && !apierrors.IsNotFound(read):
			t.Fatal(read)
		case read == nil && made && now.ResourceVersion != version:
			t.Errorf("sequence %d, %q: Deploy: %v; the object made after a conflict was written: %+v", sequence, did, err, now)
		case err == nil && (read != nil || now.Data["a"] != "c" || now.Labels[appLabel] != name):
			t.Errorf("sequence %d, %q: Deploy succeeded and the object isn't the app's as applied: %v, %+v", sequence, did, read, now)
		}
		mu.Unlock()
	}
}

func TestARemovalLeavesASecretThatTheAppsIngressNamesAndAnotherAppsCertificateIssues(t *testing.T) {
	ctx := context.Background()
	ns := unique("madeforother")
	cleared(t, ns)
	b := deployer(t)
	const ingress = "apiVersion: networking.k8s.io/v1\nkind: Ingress\nmetadata: {name: front}\nspec:\n  tls: [{hosts: [front.example.test], secretName: front-tls}]\n  rules: [{host: front.example.test}]"
	with := inEnvironment(ns, manifestsOf(t, "one", configMap, ingress))
	if err := b.Deploy(within(t, time.Minute), with, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	certificateInto(t, ns, "front", "front-tls", map[string]string{appLabel: "two"}, nil)
	issued, err := admin.CoreV1().Secrets(ns).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "front-tls", Annotations: map[string]string{"cert-manager.io/certificate-name": "front"}},
		Data:       map[string][]byte{"tls.crt": []byte("theirs")},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, app := range []model.App{with, inEnvironment(ns, manifestsOf(t, "one", configMap)), with} {
		if err := b.Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Remove(within(t, time.Minute), with.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if now, err := admin.CoreV1().Secrets(ns).Get(ctx, "front-tls", metav1.GetOptions{}); err != nil || now.UID != issued.UID || now.ResourceVersion != issued.ResourceVersion {
		t.Errorf("the Secret that another app's certificate issues, after the removal of the app whose Ingress names it: %v, %+v; want it as it was issued", err, now)
	}
}

func TestARemovalThatCantReadTheCertificateOfASecretOfItsRecordRemovesNothing(t *testing.T) {
	ctx := context.Background()
	ns := unique("unreadremoval")
	cleared(t, ns)
	app := inEnvironment(ns, manifestsOf(t, "one", configMap, "apiVersion: v1\nkind: Secret\nmetadata: {name: front-tls}\nstringData: {tls.crt: ours}"))
	if err := deployer(t).Deploy(within(t, time.Minute), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	unlabelled := `{"metadata":{"labels":{"` + appLabel + `":null},"annotations":{"cert-manager.io/certificate-name":"front"}}}`
	if _, err := admin.CoreV1().Secrets(ns).Patch(ctx, "front-tls", types.MergePatchType, []byte(unlabelled), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	certificateInto(t, ns, "front", "front-tls", map[string]string{appLabel: "two"}, nil)
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/certificates/front") {
				return answer(r, http.StatusInternalServerError, "application/json", `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the store is down","reason":"InternalError","code":500}`), nil
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	err = b.Remove(within(t, time.Minute), app.Ref(), func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "reading certificate/front: ") || !strings.Contains(err.Error(), "the store is down") {
		t.Errorf("Remove of an app whose record has a Secret whose certificate can't be read: %v, want the failed read", err)
	}
	if _, err := admin.CoreV1().Secrets(ns).Get(ctx, "front-tls", metav1.GetOptions{}); err != nil {
		t.Errorf("the Secret after the failed removal: %v, want it there", err)
	}
	if _, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, "settings", metav1.GetOptions{}); err != nil {
		t.Errorf("the app's ConfigMap after the failed removal: %v, want it there", err)
	}
}

func TestARecordThatNamesKindsInLowerCaseIsJudgedAsOneThatNamesThemAsTheClusterDoes(t *testing.T) {
	ctx := context.Background()
	name := unique("lowercase")
	const secret = "apiVersion: v1\nkind: Secret\nmetadata: {name: kept-tls}\nstringData: {tls.crt: ours}"
	deploy(t, deployer(t), manifestsOf(t, name, configMap, secret, claimOfDB))
	unlabelled := `{"metadata":{"labels":{"` + appLabel + `":null},"annotations":{"cert-manager.io/certificate-name":"kept"}}}`
	issued, err := admin.CoreV1().Secrets(name).Patch(ctx, "kept-tls", types.MergePatchType, []byte(unlabelled), metav1.PatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	certificateInto(t, name, "kept", "kept-tls", map[string]string{appLabel: "two"}, nil)
	records := admin.CoreV1().ConfigMaps(name)
	lower := func() {
		t.Helper()
		m, err := records.Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		m.Data["objects"] = "configmap/settings\nsecret/kept-tls\npersistentvolumeclaim/data-db-0\nSecret/a/\x1b[31mb\nSecret/.."
		if _, err := records.Update(ctx, m, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	left := func(after string) {
		t.Helper()
		if now, err := admin.CoreV1().Secrets(name).Get(ctx, "kept-tls", metav1.GetOptions{}); err != nil || now.UID != issued.UID || now.ResourceVersion != issued.ResourceVersion {
			t.Errorf("the Secret that another app's certificate issues, after %s: %v, %+v; want it as it was issued", after, err, now)
		}
	}
	lower()
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/certificates/kept") {
				return answer(r, http.StatusInternalServerError, "application/json", `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the store is down","reason":"InternalError","code":500}`), nil
			}
			return rt.RoundTrip(r)
		})
	})
	failing, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	without := manifestsOf(t, name, configMap)
	if err := failing.CheckOnCluster(within(t, time.Minute), without); err == nil || !strings.Contains(err.Error(), "reading certificate/kept: ") {
		t.Errorf("CheckOnCluster over a record that names the Secret in lower case, with its certificate unread: %v, want the failed read", err)
	}
	b := deployer(t)
	if err := b.Deploy(within(t, time.Minute), without, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	left("the deploy without it")
	if got, want := record(t, name), []string{"ConfigMap/settings", "PersistentVolumeClaim/data-db-0"}; !slices.Equal(got, want) {
		t.Errorf("the record lists %q after the deploy without the Secret and the claim, want %q", got, want)
	}
	if c, err := admin.CoreV1().PersistentVolumeClaims(name).Get(ctx, "data-db-0", metav1.GetOptions{}); err != nil || c.DeletionTimestamp != nil {
		t.Errorf("the app's claim after the deploy without it: %v, %+v; want it left", err, c)
	}
	lower()
	if err := b.Remove(within(t, time.Minute), without.Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	left("the removal")
	if c, err := admin.CoreV1().PersistentVolumeClaims(name).Get(ctx, "data-db-0", metav1.GetOptions{}); err == nil && c.DeletionTimestamp == nil {
		t.Errorf("the app's claim after the removal is still there, want it deleted")
	}
}

func TestADeployWithoutTheObjectsOfAKindThatTheClusterLostSinceItWasCheckedIsDeployedAndOneWithThemRefused(t *testing.T) {
	ctx := context.Background()
	name := unique("retired")
	crd := definition("retired.example.test", "Widget", "widgets", "Namespaced")
	if _, err := objects.Resource(crds).Create(ctx, crd, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { objects.Resource(crds).Delete(ctx, crd.GetName(), metav1.DeleteOptions{}) })
	const widget = "apiVersion: retired.example.test/v1\nkind: Widget\nmetadata: {name: w}"
	with, without := manifestsOf(t, name, configMap, widget), manifestsOf(t, name, configMap)
	cleared(t, name)
	kubelet(t, name)
	dropping, keeping, first := deployer(t), deployer(t), deployer(t)
	elsewhere := manifestsOf(t, unique("retiredfirst"), configMap, widget)
	cleared(t, elsewhere.Name)
	served := func() error {
		_, err := admin.Discovery().ServerResourcesForGroupVersion("retired.example.test/v1")
		return err
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		err := served()
		if err == nil {
			err = dropping.Deploy(within(t, time.Minute), with, func(orchestrator.Progress) {})
		}
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Deploy with an object of a kind just defined: %v", err)
		}
	}
	if err := dropping.CheckOnCluster(within(t, time.Minute), without); err != nil {
		t.Fatalf("CheckOnCluster without the kind's object: %v", err)
	}
	if err := keeping.CheckOnCluster(within(t, time.Minute), with); err != nil {
		t.Fatalf("CheckOnCluster with the kind's object: %v", err)
	}
	if err := first.CheckOnCluster(within(t, time.Minute), elsewhere); err != nil {
		t.Fatalf("CheckOnCluster with the kind's object, for a namespace that isn't there: %v", err)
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
	if err := going.CheckOnCluster(within(t, time.Minute), without); err != nil {
		t.Errorf("CheckOnCluster without the objects of a kind that the cluster lists and whose objects it no longer does: %v", err)
	}
	for call, err := range map[string]error{
		"CheckOnCluster": going.CheckOnCluster(within(t, time.Minute), with),
		"Deploy":         going.Deploy(within(t, time.Minute), with, func(orchestrator.Progress) {}),
	} {
		if err == nil || err.Error() != "widget/w: the kind is going" {
			t.Errorf("%s with an object of a kind that the cluster lists and whose objects it no longer does: %v, want the kind's failed read", call, err)
		}
	}
	if err := objects.Resource(crds).Delete(ctx, crd.GetName(), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); served() == nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the cluster still serves the kind whose definition was deleted")
		}
	}
	if err := dropping.CheckOnCluster(within(t, time.Minute), with); err == nil || !strings.HasPrefix(err.Error(), `widget/w: no matches for kind "Widget"`) {
		t.Errorf("CheckOnCluster with an object of a kind the cluster lost since the backend last read its kinds: %v, want the kind named as one it doesn't have", err)
	}
	err = keeping.Deploy(within(t, time.Minute), with, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), `widget/w: no matches for kind "Widget"`) {
		t.Errorf("Deploy with an object of a kind the cluster lost since the check: %v, want the kind named as one it doesn't have", err)
	}
	if got, want := record(t, name), []string{"ConfigMap/settings", "Widget.retired.example.test/w"}; !slices.Equal(got, want) {
		t.Errorf("the record lists %q after the refused deploy, want %q", got, want)
	}
	err = first.Deploy(within(t, time.Minute), elsewhere, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), `widget/w: no matches for kind "Widget"`) {
		t.Errorf("Deploy, for a namespace that isn't there, with an object of a kind the cluster lost since the check: %v, want the kind named as one it doesn't have", err)
	}
	if _, err := admin.CoreV1().Namespaces().Get(ctx, elsewhere.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the namespace of the refused deploy: %v, want none", err)
	}
	if err := dropping.Deploy(within(t, time.Minute), without, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy without the objects of a kind the cluster lost since the check: %v", err)
	}
	if got, want := record(t, name), []string{"ConfigMap/settings"}; !slices.Equal(got, want) {
		t.Errorf("the record lists %q after the deploy without the kind's object, want %q", got, want)
	}
}

func heldEnvironment(t *testing.T, name string) (release func()) {
	t.Helper()
	cleared(t, name)
	createEnvironment(t, name)
	maps := admin.CoreV1().ConfigMaps(name)
	kept := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "kept", Finalizers: []string{"example.test/held"}}}
	if _, err := maps.Create(context.Background(), kept, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(func() {
		maps.Patch(context.Background(), "kept", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	t.Cleanup(release)
	return release
}

func removeEnvironment(ctx context.Context, b *k3s.Backend, name string, tell func(orchestrator.Progress)) <-chan error {
	done := make(chan error, 1)
	go func() { done <- removeEnvironmentOf(b, ctx, projectOf(name), environmentOf(name), tell) }()
	return done
}

func TestRemovingAnEnvironmentDeletesItsNamespaceAndReturnsOnceItIsGone(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name, other := unique("leaves"), unique("stays")
	release := heldEnvironment(t, name)
	deploy(t, b, shop(other))
	var mu sync.Mutex
	var told []orchestrator.Progress
	done := removeEnvironment(within(t, 2*time.Minute), b, name, func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		told = append(told, p)
	})
	blocked(t, done, 3*time.Second, "with an object of the environment still there")
	if !terminating(t, name) {
		t.Error("the environment's namespace isn't being deleted")
	}
	for start := time.Now(); time.Since(start) < 30*time.Second; time.Sleep(200 * time.Millisecond) {
		mu.Lock()
		states := len(told) - 1
		mu.Unlock()
		if states > 0 {
			break
		}
	}
	blocked(t, done, time.Second, "with an object of the environment still there")
	release()
	if err := returned(t, done); err != nil {
		t.Fatalf("RemoveEnvironment: %v", err)
	}
	absent(t, name)
	mu.Lock()
	if len(told) < 2 || told[0] != (orchestrator.Progress{Step: orchestrator.Removing}) {
		t.Errorf("the removal told %+v, want its step and then what is left in the environment", told)
	}
	for _, p := range told[min(1, len(told)):] {
		if want := (orchestrator.Progress{Step: orchestrator.Removing, State: "configmaps. has 1 resource instances; example.test/held in 1 resource instances"}); p != want {
			t.Errorf("while a ConfigMap with the finalizer example.test/held was left the removal told %+v, want %+v", p, want)
		}
	}
	mu.Unlock()
	if terminating(t, other) || !slices.Equal(applied(t, other), objectsOf(shop(other))) {
		t.Errorf("removing %s left of %s: %q", name, other, applied(t, other))
	}
	if err := removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoEnvironment) {
		t.Errorf("RemoveEnvironment of one removed: %v, want ErrNoEnvironment", err)
	}
}

func TestRemoveEnvironmentOfANamespaceThatIsntTheEnvironmentsIsErrNoEnvironmentAndDeletesNothing(t *testing.T) {
	b := deployer(t)
	var told []orchestrator.Progress
	tell := func(p orchestrator.Progress) { told = append(told, p) }
	plain, half, other, strangers, joined := unique("plain"), unique("half"), unique("other"), unique("strangers"), unique("joined")+"-prod"
	for _, name := range []string{plain, half, other, strangers, joined} {
		cleared(t, name)
	}
	createNamespace(t, plain)
	for name, labels := range map[string]map[string]string{
		half:      {"moostack.dev/project": projectOf(half)},
		other:     {"moostack.dev/environment": environmentOf(other)},
		strangers: {"moostack.dev/project": "another", "moostack.dev/environment": environmentOf(strangers)},
		joined:    {"moostack.dev/project": projectOf(projectOf(joined)), "moostack.dev/environment": environmentOf(projectOf(joined)) + "-prod"},
	} {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
		if _, err := admin.CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for what, in := range map[string][2]string{
		"an environment never there":                         {"acme", unique("absent")},
		"a namespace without the labels":                     {projectOf(plain), environmentOf(plain)},
		"a namespace with the project's label alone":         {projectOf(half), environmentOf(half)},
		"a namespace with the environment's label alone":     {projectOf(other), environmentOf(other)},
		"a namespace of another project's environment":       {projectOf(strangers), environmentOf(strangers)},
		"a namespace of a project and environment joined so": {projectOf(joined), environmentOf(joined)},
		"the namespace kube-system":                          {"kube", "system"},
		"the namespace cert-manager":                         {"cert", "manager"},
		"the namespace kube-node-lease":                      {"kube-node", "lease"},
	} {
		if err := removeEnvironmentOf(b, within(t, time.Minute), in[0], in[1], tell); !errors.Is(err, orchestrator.ErrNoEnvironment) {
			t.Errorf("RemoveEnvironment of %s: %v, want ErrNoEnvironment", what, err)
		}
		if has, err := hasEnvironment(b, within(t, time.Minute), in[0], in[1]); err != nil || has {
			t.Errorf("Environment of %s: %t, %v; want false", what, has, err)
		}
	}
	for name, in := range map[string][2]string{
		plain:             {projectOf(plain), environmentOf(plain)},
		half:              {projectOf(half), environmentOf(half)},
		other:             {projectOf(other), environmentOf(other)},
		strangers:         {projectOf(strangers), environmentOf(strangers)},
		joined:            {projectOf(joined), environmentOf(joined)},
		"kube-system":     {"kube", "system"},
		"kube-node-lease": {"kube-node", "lease"},
	} {
		ns, err := admin.CoreV1().Namespaces().Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		byItsID := orchestrator.Environment{Project: in[0], Name: in[1], ID: string(ns.UID)}
		if err := b.RemoveEnvironment(within(t, time.Minute), byItsID, tell); !errors.Is(err, orchestrator.ErrNoEnvironment) {
			t.Errorf("RemoveEnvironment of the namespace %s by its own ID, as %s's environment %s: %v, want ErrNoEnvironment", name, in[0], in[1], err)
		}
	}
	for _, name := range []string{plain, half, other, strangers, joined, "kube-system", "kube-node-lease"} {
		if terminating(t, name) {
			t.Errorf("the namespace %s is being deleted", name)
		}
	}
	if len(told) != 0 {
		t.Errorf("the removals of what is no environment told %+v, want nothing", told)
	}
}

func TestRemoveEnvironmentOfOneThatHoldsAnAppIsRefusedAndDeletesNothing(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("held")
	deploy(t, b, shop(name))
	read, err := b.Environment(within(t, time.Minute), projectOf(name), environmentOf(name))
	if err != nil || len(read.Apps) != 1 || read.Apps[0].Name != name || read.Apps[0].ID == "" {
		t.Fatalf("Environment of one that holds an app: %+v, %v; want the app with its ID", read, err)
	}
	var told []orchestrator.Progress
	tell := func(p orchestrator.Progress) { told = append(told, p) }
	unaware := read
	unaware.Apps = nil
	another := read
	another.Apps = []orchestrator.EnvironmentApp{{Name: name, ID: "another"}}
	for what, e := range map[string]orchestrator.Environment{"it wasn't read with": unaware, "it was read with under another ID": another} {
		if err := b.RemoveEnvironment(within(t, time.Minute), e, tell); !errors.Is(err, orchestrator.ErrEnvironmentChanged) || len(told) != 0 {
			t.Errorf("RemoveEnvironment of one that holds an app %s: %v, after it told %+v; want ErrEnvironmentChanged and nothing told", what, err, told)
		}
	}
	if terminating(t, name) || !slices.Equal(applied(t, name), objectsOf(shop(name))) {
		t.Errorf("the refused removals left of %s: %q", name, applied(t, name))
	}
	if err := b.RemoveEnvironment(within(t, 2*time.Minute), read, tell); err != nil {
		t.Fatalf("RemoveEnvironment of one with the app it was read with: %v", err)
	}
	if len(told) < 2 || told[0] != (orchestrator.Progress{Step: orchestrator.Removing}) {
		t.Errorf("the removal told %+v, want its step and then what stops of the app", told)
	}
	items := 0
	for _, p := range told[min(1, len(told)):] {
		if p.Item != "" {
			items++
		}
		if p.Step != orchestrator.Removing || p.Item != "" && p.App != name || p.Item == "" && p.State == "" {
			t.Errorf("the removal told %+v, want each item of the app %s under the one step", p, name)
		}
	}
	if items == 0 {
		t.Errorf("the removal told no item of the app %s: %+v", name, told)
	}
	absent(t, name)
}

func TestARemovalOfAnEnvironmentThatFailsAtAnyRequestAndIsRunAgainEndsWithItGone(t *testing.T) {
	t.Parallel()
	for how, c := range map[string]struct{ answered, app bool }{
		"the request never sent": {}, "its answer lost": {answered: true}, "the request never sent, with an app": {app: true},
	} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			again := deployer(t)
			var failed sync.WaitGroup
			defer failed.Wait()
			for n := 1; ; n++ {
				if n > 100 {
					t.Fatal("a removal made more than 100 requests")
				}
				name := unique("crash")
				cleared(t, name)
				createEnvironment(t, name)
				if c.app {
					createApp(t, name, "web")
				}
				b, requests := losing(t, n, c.answered)
				err := removeEnvironmentOf(b, within(t, 2*time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {})
				if *requests < n {
					if err != nil {
						t.Fatalf("RemoveEnvironment with no request failed: %v", err)
					}
					if n < 4 {
						t.Errorf("the removal made %d requests, too few to have removed anything", *requests)
					}
					absent(t, name)
					return
				}
				if err == nil && !c.app {
					t.Errorf("RemoveEnvironment whose request %d failed succeeded", n)
				}
				failed.Go(func() {
					err := removeEnvironmentOf(again, within(t, 2*time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {})
					if err != nil && !errors.Is(err, orchestrator.ErrNoEnvironment) {
						t.Errorf("RemoveEnvironment again after request %d failed: %v", n, err)
					}
					absent(t, name)
				})
			}
		})
	}
}

func TestARemovalOfAnEnvironmentInterruptedOrOutOfTimeWhileItWaitsSaysSoAndRunAgainFinishes(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("cutenvironment")
	release := heldEnvironment(t, name)
	still := "removing " + projectOf(name) + "'s environment " + environmentOf(name) + ": it is still there"
	read, err := b.Environment(within(t, time.Minute), projectOf(name), environmentOf(name))
	if err != nil {
		t.Fatal(err)
	}
	silent := rest.CopyConfig(adminConfig)
	silent.ContentType, silent.AcceptContentTypes = "application/json", "application/json"
	silent.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			res, err := rt.RoundTrip(r)
			if err != nil || r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/namespaces/"+name) {
				return res, err
			}
			var ns map[string]any
			body, _ := io.ReadAll(res.Body)
			res.Body.Close()
			if json.Unmarshal(body, &ns) == nil {
				if status, ok := ns["status"].(map[string]any); ok {
					delete(status, "conditions")
				}
				body, _ = json.Marshal(ns)
			}
			res.Body, res.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
			res.Header.Del("Content-Length")
			return res, nil
		})
	})
	unsaid, err := k3s.New(silent)
	if err != nil {
		t.Fatal(err)
	}
	if err := unsaid.RemoveEnvironment(within(t, 8*time.Second), read, func(p orchestrator.Progress) {
		if p.State != "" {
			t.Errorf("a removal of an environment whose namespace says nothing of what is left told %+v", p)
		}
	}); err == nil || err.Error() != still {
		t.Errorf("RemoveEnvironment out of time with the cluster saying nothing of what is left: %v, want %q", err, still)
	}
	err = b.RemoveEnvironment(within(t, 10*time.Second), read, func(orchestrator.Progress) {})
	if want := still + ": configmaps. has 1 resource instances; example.test/held in 1 resource instances"; err == nil || err.Error() != want {
		t.Errorf("RemoveEnvironment: %v, want %q", err, want)
	}
	if has, err := hasEnvironment(b, within(t, time.Minute), projectOf(name), environmentOf(name)); err != nil || !has {
		t.Errorf("Environment of one that is being removed: %t, %v; want true", has, err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	done := removeEnvironment(ctx, b, name, func(orchestrator.Progress) {})
	blocked(t, done, 3*time.Second, "with an object of the environment still there")
	cancel(cause)
	if err := returned(t, done); err == nil || err.Error() != cause.Error() {
		t.Errorf("RemoveEnvironment: %v, want the context's cause alone", err)
	}
	again := removeEnvironment(within(t, 2*time.Minute), b, name, func(orchestrator.Progress) {})
	blocked(t, again, 3*time.Second, "with an object of the environment still there")
	release()
	if err := returned(t, again); err != nil {
		t.Errorf("RemoveEnvironment again: %v", err)
	}
	absent(t, name)
}

func TestARemovalOfAnEnvironmentOnAnEndedContextOrThatCantReadItRemovesNothing(t *testing.T) {
	name := unique("kept")
	cleared(t, name)
	createEnvironment(t, name)
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	cancel(cause)
	var told []orchestrator.Progress
	tell := func(p orchestrator.Progress) { told = append(told, p) }
	read, err := deployer(t).Environment(context.Background(), projectOf(name), environmentOf(name))
	if err != nil {
		t.Fatal(err)
	}
	if err := deployer(t).RemoveEnvironment(ctx, read, tell); err == nil || err.Error() != cause.Error() {
		t.Errorf("RemoveEnvironment on an ended context: %v, want its cause alone", err)
	}
	if _, err := deployer(t).Environment(ctx, projectOf(name), environmentOf(name)); err == nil || err.Error() != cause.Error() {
		t.Errorf("Environment on an ended context: %v, want its cause alone", err)
	}
	for n, reading := range map[int]string{1: "the environment", 2: "its apps"} {
		for call, do := range map[string]func(b *k3s.Backend) error{
			"Environment": func(b *k3s.Backend) error {
				_, err := b.Environment(within(t, time.Minute), projectOf(name), environmentOf(name))
				return err
			},
			"RemoveEnvironment": func(b *k3s.Backend) error { return b.RemoveEnvironment(within(t, time.Minute), read, tell) },
		} {
			b, _ := failing(t, n)
			err := do(b)
			if want := "looking for " + projectOf(name) + "'s environment " + environmentOf(name) + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || !strings.HasSuffix(err.Error(), "the connection is lost") {
				t.Errorf("%s that couldn't read %s: %v, want it to say it looked for the environment, and why", call, reading, err)
			}
		}
	}
	if terminating(t, name) || len(told) != 0 {
		t.Errorf("the removals that failed told %+v, and the namespace is being deleted: %t", told, terminating(t, name))
	}
	if _, err := hasEnvironment(deployer(t), ctx, projectOf(name), environmentOf(name)); err == nil || err.Error() != cause.Error() {
		t.Errorf("Environment on an ended context: %v, want its cause alone", err)
	}
	late, cancelLate := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelLate()
	if _, err := hasEnvironment(deployer(t), late, projectOf(name), environmentOf(name)); err == nil || err.Error() != context.DeadlineExceeded.Error() {
		t.Errorf("Environment on a context past its deadline: %v, want %q alone", err, context.DeadlineExceeded)
	}
	cutCtx, cut := context.WithCancelCause(context.Background())
	if _, err := hasEnvironment(cutting(t, 1, cut, cause), cutCtx, projectOf(name), environmentOf(name)); err == nil || err.Error() != cause.Error() {
		t.Errorf("Environment whose context ends as it reads the environment: %v, want its cause alone", err)
	}
	unread, _ := failing(t, 1)
	if has, err := hasEnvironment(unread, within(t, time.Minute), projectOf(name), environmentOf(name)); err == nil || has || !strings.HasPrefix(err.Error(), "looking for "+projectOf(name)+"'s environment "+environmentOf(name)+": ") || !strings.HasSuffix(err.Error(), "the connection is lost") {
		t.Errorf("Environment that couldn't read the environment: %t, %v, want it to say it looked for the environment, and why", has, err)
	}
	if _, err := hasEnvironment(k3s.Through(nil, k3s.Cluster{}), within(t, time.Minute), "acme", "main"); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Errorf("Environment without a host: %v", err)
	}
	if err := k3s.Through(nil, k3s.Cluster{}).RemoveEnvironment(within(t, time.Minute), read, tell); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Errorf("RemoveEnvironment without a host: %v", err)
	}
}

func TestAConfigMapWithTheAppsLabelThatIsNoAppsRecordIsNoAppAndDoesntKeepItsEnvironment(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	for what, m := range map[string]corev1.ConfigMap{
		"a labelled ConfigMap that is no record":       {ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: map[string]string{appLabel: "ghost"}}},
		"a record's name with another app's label":     {ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf("ghost"), Labels: map[string]string{appLabel: "other"}}},
		"a labelled ConfigMap with an empty app label": {ObjectMeta: metav1.ObjectMeta{Name: "empty", Labels: map[string]string{appLabel: ""}}},
	} {
		name := unique("ghost")
		cleared(t, name)
		createEnvironment(t, name)
		if _, err := admin.CoreV1().ConfigMaps(name).Create(context.Background(), &m, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		apps, err := b.Apps(within(t, time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range apps {
			if a.Project == projectOf(name) && a.Environment == environmentOf(name) {
				t.Errorf("with %s, Apps lists %s", what, a.Ref())
			}
		}
		for _, app := range []string{"ghost", "other", "settings"} {
			ref := refOf(name)
			ref.Name = app
			if err := b.Remove(within(t, time.Minute), ref, func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("with %s, Remove of %s: %v, want ErrNoApp", what, app, err)
			}
		}
		if err := removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {}); err != nil {
			t.Errorf("with %s, RemoveEnvironment: %v, want the environment, which lists no app, removed", what, err)
		}
		absent(t, name)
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

func TestARemovalOfAnEnvironmentLeavesANamespaceMadeAnewSinceItReadItsOwn(t *testing.T) {
	t.Parallel()
	t.Run("before the delete", func(t *testing.T) {
		name := unique("replaced")
		cleared(t, name)
		createEnvironment(t, name)
		b := beforeTheDelete(t, name, func() {
			if err := admin.CoreV1().Namespaces().Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
			untilGone(t, name)
			createApp(t, name, "late")
		})
		if err := removeEnvironmentOf(b, within(t, 2*time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {}); err != nil {
			t.Errorf("RemoveEnvironment of one gone and made anew before its delete: %v", err)
		}
		if terminating(t, name) {
			t.Error("the namespace made anew, with an app in it, is being deleted")
		}
	})
	t.Run("while it waits", func(t *testing.T) {
		name := unique("anew")
		release := heldEnvironment(t, name)
		done := removeEnvironment(within(t, 2*time.Minute), deployer(t), name, func(orchestrator.Progress) {})
		blocked(t, done, 3*time.Second, "with an object of the environment still there")
		release()
		untilGone(t, name)
		createApp(t, name, "late")
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("RemoveEnvironment: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("the removal still waits 20 seconds after its namespace was gone and one was made anew")
		}
		if terminating(t, name) {
			t.Error("the namespace made anew is being deleted")
		}
	})
}

func TestAnAppRecordedInAnEnvironmentAfterItsRemovalFoundNoneGoesWithIt(t *testing.T) {
	t.Parallel()
	name := unique("late")
	cleared(t, name)
	createEnvironment(t, name)
	recorded := false
	b := beforeTheDelete(t, name, func() {
		createApp(t, name, "late")
		_, err := admin.CoreV1().ConfigMaps(name).Get(context.Background(), k3s.RecordOf("late"), metav1.GetOptions{})
		recorded = err == nil
	})
	if err := removeEnvironmentOf(b, within(t, 2*time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("RemoveEnvironment of one that got an app after it found none: %v", err)
	}
	if !recorded {
		t.Error("no app was recorded in the environment before its delete")
	}
	absent(t, name)
}

func TestARemovalOfAnEnvironmentHeldByAnAPIThatDoesntAnswerTellsWhatTheClusterSaysOfIt(t *testing.T) {
	b := deployer(t)
	name := unique("stuck")
	cleared(t, name)
	createEnvironment(t, name)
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
	err := removeEnvironmentOf(b, within(t, 12*time.Second), projectOf(name), environmentOf(name), func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		if p.State != "" {
			states = append(states, p.State)
		}
	})
	mu.Lock()
	defer mu.Unlock()
	want := "removing " + projectOf(name) + "'s environment " + environmentOf(name) + ": it is still there: "
	if err == nil || !strings.HasPrefix(err.Error(), want) || !strings.Contains(err.Error(), "unanswered.example.test") {
		t.Errorf("RemoveEnvironment: %v, want %q and then what the cluster says holds the namespace, with the API unanswered.example.test", err, want)
	}
	if len(states) == 0 || !strings.HasPrefix(states[len(states)-1], "discovery failed for unanswered.example.test/v1") {
		t.Errorf("the removal told the states %q, want the last to start with the API whose discovery failed, unanswered.example.test/v1", states)
	}
}

func hasEnvironment(o orchestrator.Orchestrator, ctx context.Context, project, environment string) (bool, error) {
	_, err := o.Environment(ctx, project, environment)
	if errors.Is(err, orchestrator.ErrNoEnvironment) {
		return false, nil
	}
	return err == nil, err
}

func removeEnvironmentOf(o orchestrator.Orchestrator, ctx context.Context, project, environment string, tell func(orchestrator.Progress)) error {
	e, err := o.Environment(ctx, project, environment)
	if err != nil {
		return err
	}
	return o.RemoveEnvironment(ctx, e, tell)
}

func TestANamespaceOfTheClustersOwnThatCarriesAnEnvironmentsLabelsIsNoEnvironment(t *testing.T) {
	b := deployer(t)
	name := "kube-" + unique("own")
	cleared(t, name)
	createApp(t, name, "web")
	project, environment := projectOf(name), environmentOf(name)
	if _, err := b.Environment(within(t, time.Minute), project, environment); !errors.Is(err, orchestrator.ErrNoEnvironment) {
		t.Errorf("Environment of the namespace %s, labelled as %s's environment %s: %v, want ErrNoEnvironment", name, project, environment, err)
	}
	var told []orchestrator.Progress
	own, err := admin.CoreV1().Namespaces().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveEnvironment(within(t, time.Minute), orchestrator.Environment{Project: project, Name: environment, ID: string(own.UID)}, func(p orchestrator.Progress) { told = append(told, p) }); !errors.Is(err, orchestrator.ErrNoEnvironment) || len(told) != 0 {
		t.Errorf("RemoveEnvironment of it: %v, after it told %+v; want ErrNoEnvironment and nothing told", err, told)
	}
	if err := b.Remove(within(t, time.Minute), model.AppRef{Project: project, Environment: environment, Name: "web"}, func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Remove of the app recorded in it: %v, want ErrNoApp", err)
	}
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range apps {
		if a.Project == project && a.Environment == environment {
			t.Errorf("Apps lists %s, recorded in a namespace of the cluster's own", a.Ref())
		}
	}
	if terminating(t, name) {
		t.Errorf("the namespace %s is being deleted", name)
	}
	namespaces := admin.CoreV1().Namespaces()
	if _, err := namespaces.Get(context.Background(), "cert-manager", metav1.GetOptions{}); apierrors.IsNotFound(err) {
		createNamespace(t, "cert-manager")
	}
	if _, err := namespaces.Patch(context.Background(), "cert-manager", types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/project":"cert","moostack.dev/environment":"manager"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		namespaces.Patch(context.Background(), "cert-manager", types.MergePatchType, []byte(`{"metadata":{"labels":{"moostack.dev/project":null,"moostack.dev/environment":null}}}`), metav1.PatchOptions{})
	})
	if _, err := b.Environment(within(t, time.Minute), "cert", "manager"); !errors.Is(err, orchestrator.ErrNoEnvironment) {
		t.Errorf("Environment of the namespace cert-manager, labelled as cert's environment manager: %v, want ErrNoEnvironment", err)
	}
	for _, read := range []func() error{
		func() error {
			return b.Logs(within(t, time.Minute), model.AppRef{Project: project, Environment: environment, Name: "web"}, orchestrator.LogOptions{Tail: 1}, io.Discard)
		},
		func() error {
			return b.Certificate(within(t, time.Minute), model.AppRef{Project: project, Environment: environment, Name: "web"}, []string{"web.example.test"}, func(orchestrator.Progress) {})
		},
	} {
		if err := read(); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("the logs or the certificate of the app recorded in %s: %v, want ErrNoApp", name, err)
		}
	}
}

func TestAnEnvironmentIsReadWithItsAppsFromItsOwnNamespaceAloneAndRemovedOnlyAsItWasRead(t *testing.T) {
	t.Parallel()
	name := unique("read")
	cleared(t, name)
	createApp(t, name, "web")
	createApp(t, name, "api")
	stray := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: map[string]string{appLabel: "ghost"}}}
	if _, err := admin.CoreV1().ConfigMaps(name).Create(context.Background(), stray, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var paths []string
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			paths = append(paths, r.URL.Path)
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	read, err := b.Environment(within(t, time.Minute), projectOf(name), environmentOf(name))
	ns, _ := admin.CoreV1().Namespaces().Get(context.Background(), name, metav1.GetOptions{})
	want := orchestrator.Environment{Project: projectOf(name), Name: environmentOf(name), ID: string(ns.UID)}
	for _, app := range []string{"api", "web"} {
		record, err := admin.CoreV1().ConfigMaps(name).Get(context.Background(), k3s.RecordOf(app), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		want.Apps = append(want.Apps, orchestrator.EnvironmentApp{Name: app, ID: string(record.UID)})
	}
	if err != nil || !reflect.DeepEqual(read, want) {
		t.Errorf("Environment: %+v, %v; want %+v", read, err, want)
	}
	if err := admin.CoreV1().ConfigMaps(name).Delete(context.Background(), k3s.RecordOf("web"), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	createApp(t, name, "web")
	if err := b.RemoveEnvironment(within(t, time.Minute), read, func(p orchestrator.Progress) { t.Errorf("a removal refused told %+v", p) }); !errors.Is(err, orchestrator.ErrEnvironmentChanged) {
		t.Errorf("RemoveEnvironment of one whose app was recorded anew since it was read: %v, want it refused for the apps it holds", err)
	}
	for _, app := range []string{"api", "web"} {
		if _, err := admin.CoreV1().ConfigMaps(name).Get(context.Background(), k3s.RecordOf(app), metav1.GetOptions{}); err != nil {
			t.Errorf("after the refusal the record of %s: %v, want it left", app, err)
		}
	}
	for _, path := range paths {
		if !strings.HasSuffix(path, "/namespaces/"+name) && !strings.Contains(path, "/namespaces/"+name+"/") {
			t.Errorf("to read the environment the backend asked for %s, which isn't of its namespace", path)
		}
	}
	for _, app := range []string{"web", "api"} {
		if err := admin.CoreV1().ConfigMaps(name).Delete(context.Background(), k3s.RecordOf(app), metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := admin.CoreV1().Namespaces().Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	untilGone(t, name)
	createEnvironment(t, name)
	var told []orchestrator.Progress
	if err := b.RemoveEnvironment(within(t, time.Minute), read, func(p orchestrator.Progress) { told = append(told, p) }); !errors.Is(err, orchestrator.ErrNoEnvironment) || len(told) != 0 {
		t.Errorf("RemoveEnvironment of one read before it was deleted and made anew: %v, after it told %+v; want ErrNoEnvironment and nothing told", err, told)
	}
	if terminating(t, name) {
		t.Error("the namespace made anew since the environment was read is being deleted")
	}
}

func TestARemovalOfAnEnvironmentWhoseDeleteIsRefusedAsAConflictWithItsNamespaceStillThereFails(t *testing.T) {
	name := unique("refused")
	cleared(t, name)
	createEnvironment(t, name)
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
	err = removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {})
	if want := "removing " + projectOf(name) + "'s environment " + environmentOf(name) + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || !strings.Contains(err.Error(), "keeper.example.test") {
		t.Errorf("RemoveEnvironment whose delete a webhook refused as a conflict: %v, want %q and then the refusal", err, want)
	}
	if terminating(t, name) {
		t.Error("the namespace is being deleted")
	}
}

func TestARemovalOfAnEnvironmentWhoseNamespaceHasAFinalizerOfItsOwnSaysSo(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	name := unique("ownfinalizer")
	cleared(t, name)
	createEnvironment(t, name)
	namespaces := admin.CoreV1().Namespaces()
	if _, err := namespaces.Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":["example.test/kept"]}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		namespaces.Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	})
	err := removeEnvironmentOf(b, within(t, 4*time.Second), projectOf(name), environmentOf(name), func(orchestrator.Progress) {})
	if want := "removing " + projectOf(name) + "'s environment " + environmentOf(name) + ": it is still there: its finalizer example.test/kept"; err == nil || err.Error() != want {
		t.Errorf("RemoveEnvironment: %v, want %q", err, want)
	}
}

func TestARemovalOfAnEnvironmentDeletesItsNamespaceOnlyAsItReadItAndTakesNoRefusalForGone(t *testing.T) {
	t.Parallel()
	t.Run("the labels taken off before the delete", func(t *testing.T) {
		name := unique("unlabelled")
		cleared(t, name)
		createEnvironment(t, name)
		b := beforeTheDelete(t, name, func() {
			patch := []byte(`{"metadata":{"labels":{"moostack.dev/project":null,"moostack.dev/environment":null}}}`)
			if _, err := admin.CoreV1().Namespaces().Patch(context.Background(), name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		})
		if err := removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoEnvironment) {
			t.Errorf("RemoveEnvironment of a namespace whose labels were taken off before its delete: %v, want ErrNoEnvironment", err)
		}
		if terminating(t, name) {
			t.Error("the namespace without the labels is being deleted")
		}
	})
	t.Run("an app recorded and the namespace changed before the delete", func(t *testing.T) {
		name := unique("changed")
		cleared(t, name)
		createEnvironment(t, name)
		b := beforeTheDelete(t, name, func() {
			createApp(t, name, "late")
			if _, err := admin.CoreV1().Namespaces().Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/note":"changed"}}}`), metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		})
		err := removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {})
		if want := projectOf(name) + "'s environment " + environmentOf(name) + " holds apps it wasn't read with"; !errors.Is(err, orchestrator.ErrEnvironmentChanged) || err.Error() != want {
			t.Errorf("RemoveEnvironment of a namespace that changed and got an app before its delete: %v, want ErrEnvironmentChanged as %q", err, want)
		}
		if terminating(t, name) {
			t.Error("the namespace that got an app is being deleted")
		}
	})
	t.Run("the namespace changed otherwise before the delete", func(t *testing.T) {
		name := unique("annotated")
		cleared(t, name)
		createEnvironment(t, name)
		b := beforeTheDelete(t, name, func() {
			if _, err := admin.CoreV1().Namespaces().Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.test/note":"changed"}}}`), metav1.PatchOptions{}); err != nil {
				t.Error(err)
			}
		})
		if err := removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {}); err != nil {
			t.Errorf("RemoveEnvironment of a namespace annotated before its delete: %v", err)
		}
		absent(t, name)
	})
	t.Run("the namespace changed before every delete", func(t *testing.T) {
		name := unique("restless")
		cleared(t, name)
		createEnvironment(t, name)
		deletes := 0
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodDelete {
					deletes++
					patch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{"example.test/note":"%d"}}}`, deletes))
					if _, err := admin.CoreV1().Namespaces().Patch(context.Background(), name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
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
		err = removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(p orchestrator.Progress) { told = append(told, p) })
		if want := "removing " + projectOf(name) + "'s environment " + environmentOf(name) + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || deletes != 5 || !slices.Equal(told, []orchestrator.Progress{{Step: orchestrator.Removing}}) {
			t.Errorf("RemoveEnvironment of a namespace changed before every delete: %v, after %d deletes and telling %+v; want %q and the refusal after 5, and its step alone told", err, deletes, told, want)
		}
		if terminating(t, name) {
			t.Error("the namespace is being deleted")
		}
	})
	t.Run("a delete refused by a webhook as not found, with the namespace there", func(t *testing.T) {
		name := unique("notfound")
		cleared(t, name)
		createEnvironment(t, name)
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
		err = removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(p orchestrator.Progress) { told = append(told, p) })
		if want := "removing " + projectOf(name) + "'s environment " + environmentOf(name) + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || !strings.Contains(err.Error(), "keeper.example.test") || !slices.Equal(told, []orchestrator.Progress{{Step: orchestrator.Removing}}) {
			t.Errorf("RemoveEnvironment whose delete was refused as not found: %v, after it told %+v; want %q, then the refusal, and its step alone told", err, told, want)
		}
		if terminating(t, name) {
			t.Error("the namespace is being deleted")
		}
	})
}

func TestARemovalOfAnEnvironmentRefusesAnAppRecordedAnewOrComeWhileItRemovesAndAnAppThatStays(t *testing.T) {
	t.Run("an app recorded anew as its removal begins", func(t *testing.T) {
		name := unique("anewapp")
		cleared(t, name)
		createApp(t, name, "web")
		b := deployer(t)
		read, err := b.Environment(within(t, time.Minute), projectOf(name), environmentOf(name))
		if err != nil {
			t.Fatal(err)
		}
		maps := admin.CoreV1().ConfigMaps(name)
		once := false
		err = b.RemoveEnvironment(within(t, time.Minute), read, func(orchestrator.Progress) {
			if once {
				return
			}
			once = true
			if err := maps.Delete(context.Background(), k3s.RecordOf("web"), metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
			record := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf("web"), Labels: map[string]string{appLabel: "web"}}, Data: map[string]string{"objects": "ConfigMap/settings"}}
			settings := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: map[string]string{appLabel: "web"}}}
			for _, m := range []*corev1.ConfigMap{record, settings} {
				if _, err := maps.Create(context.Background(), m, metav1.CreateOptions{}); err != nil {
					t.Error(err)
				}
			}
		})
		if !errors.Is(err, orchestrator.ErrEnvironmentChanged) {
			t.Errorf("RemoveEnvironment of one whose app was recorded anew as its removal began: %v, want ErrEnvironmentChanged", err)
		}
		for _, kept := range []string{k3s.RecordOf("web"), "settings"} {
			if m, err := maps.Get(context.Background(), kept, metav1.GetOptions{}); err != nil || m.DeletionTimestamp != nil {
				t.Errorf("after the refusal the ConfigMap %s of the app recorded anew: %v, want it left", kept, err)
			}
		}
		if terminating(t, name) {
			t.Error("the namespace is being deleted")
		}
	})
	t.Run("an app recorded while another is removed", func(t *testing.T) {
		name := unique("lateapp")
		cleared(t, name)
		createApp(t, name, "api")
		createApp(t, name, "web")
		config := rest.CopyConfig(adminConfig)
		done := false
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				res, err := rt.RoundTrip(r)
				if r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/configmaps/"+k3s.RecordOf("api")) && !done {
					done = true
					createApp(t, name, "late")
				}
				return res, err
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := removeEnvironmentOf(b, within(t, time.Minute), projectOf(name), environmentOf(name), func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrEnvironmentChanged) || !done {
			t.Errorf("RemoveEnvironment of one that got an app while its first was removed: %v, with the app recorded: %t; want ErrEnvironmentChanged", err, done)
		}
		now, err := deployer(t).Environment(within(t, time.Minute), projectOf(name), environmentOf(name))
		if err != nil || len(now.Apps) != 2 || now.Apps[0].Name != "late" || now.Apps[1].Name != "web" || terminating(t, name) {
			t.Errorf("after the refusal the environment is %+v, %v; want the app come since and the one not yet removed, and the namespace left", now, err)
		}
	})
	t.Run("an app whose record stays", func(t *testing.T) {
		name := unique("stays")
		cleared(t, name)
		createApp(t, name, "web")
		maps := admin.CoreV1().ConfigMaps(name)
		if _, err := maps.Patch(context.Background(), k3s.RecordOf("web"), types.MergePatchType, []byte(`{"metadata":{"finalizers":["example.test/held"]}}`), metav1.PatchOptions{}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			maps.Patch(context.Background(), k3s.RecordOf("web"), types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		})
		err := removeEnvironmentOf(deployer(t), within(t, 30*time.Second), projectOf(name), environmentOf(name), func(orchestrator.Progress) {})
		if err == nil || err.Error() != "removing web: it is still there" {
			t.Errorf("RemoveEnvironment of one whose app's record stays: %v, want %q", err, "removing web: it is still there")
		}
		if terminating(t, name) {
			t.Error("the namespace is being deleted")
		}
	})
}

func TestARemovalOfAnAppRecordedAnewSinceItWasFoundLeavesItAndSaysToRunAgain(t *testing.T) {
	name := unique("refound")
	cleared(t, name)
	createApp(t, name, "web")
	maps := admin.CoreV1().ConfigMaps(name)
	once := false
	err := deployer(t).Remove(within(t, time.Minute), model.AppRef{Project: projectOf(name), Environment: environmentOf(name), Name: "web"}, func(orchestrator.Progress) {
		if once {
			return
		}
		once = true
		if err := maps.Delete(context.Background(), k3s.RecordOf("web"), metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
		record := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf("web"), Labels: map[string]string{appLabel: "web"}}, Data: map[string]string{"objects": "ConfigMap/settings"}}
		settings := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Labels: map[string]string{appLabel: "web"}}}
		for _, m := range []*corev1.ConfigMap{record, settings} {
			if _, err := maps.Create(context.Background(), m, metav1.CreateOptions{}); err != nil {
				t.Error(err)
			}
		}
	})
	if want := "removing web: it was recorded anew meanwhile; run again"; err == nil || err.Error() != want {
		t.Errorf("Remove of an app recorded anew since it was found: %v, want %q", err, want)
	}
	for _, kept := range []string{k3s.RecordOf("web"), "settings"} {
		if _, err := maps.Get(context.Background(), kept, metav1.GetOptions{}); err != nil {
			t.Errorf("after it the ConfigMap %s of the app recorded anew: %v, want it left", kept, err)
		}
	}
}
