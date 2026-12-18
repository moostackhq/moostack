package k3s_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

const image = "rancher/k3s:v1.37.2-k3s1"

const appLabel = "moostack.dev/app"

var (
	admin       *kubernetes.Clientset
	adminConfig *rest.Config
	kubeconfig  []byte
	objects     dynamic.Interface
	reader      *rest.Config
	server      string
)

func TestMain(m *testing.M) {
	code, err := run(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}

func run(m *testing.M) (int, error) {
	if slices.Contains(os.Args, "-test.fuzzworker") {
		return m.Run(), nil
	}
	name := fmt.Sprintf("moostack-orchestrator-test-%d", os.Getpid())
	server = name
	if out, err := exec.Command("docker", "run", "-d", "--rm", "--name", name, "--memory", "2g",
		"--tmpfs", "/var/lib/rancher/k3s/server/db:rw,size=512m",
		"-p", "127.0.0.1::6443", image,
		"server", "--disable-agent", "--disable=traefik,servicelb,metrics-server,local-storage,coredns",
		"--kube-controller-manager-arg=kube-api-qps=100",
		"--kube-controller-manager-arg=kube-api-burst=150",
		"--kube-controller-manager-arg=concurrent-deployment-syncs=10",
		"--kube-controller-manager-arg=concurrent-namespace-syncs=10",
		"--kube-controller-manager-arg=concurrent-gc-syncs=20").CombinedOutput(); err != nil {
		return 0, fmt.Errorf("starting %s: %v\n%s", image, err, out)
	}
	defer exec.Command("docker", "rm", "-f", name).Run()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := connect(ctx, name); err != nil {
		logs, _ := exec.Command("docker", "logs", "--tail", "30", name).CombinedOutput()
		return 0, fmt.Errorf("%v\n%s", err, logs)
	}
	go func() {
		for {
			servicesRun(context.Background())
			time.Sleep(200 * time.Millisecond)
		}
	}()
	return m.Run(), nil
}

func connect(ctx context.Context, name string) error {
	port, err := exec.Command("docker", "port", name, "6443/tcp").Output()
	if err != nil {
		return fmt.Errorf("docker port: %w", err)
	}
	host := "https://" + strings.TrimSpace(strings.SplitN(string(port), "\n", 2)[0])

	var config *rest.Config
	err = retry(ctx, func() error {
		var err error
		kubeconfig, err = exec.Command("docker", "exec", name, "cat", "/etc/rancher/k3s/k3s.yaml").Output()
		if err != nil {
			return fmt.Errorf("reading the kubeconfig: %w", err)
		}
		if config, err = clientcmd.RESTConfigFromKubeConfig(kubeconfig); err != nil {
			return err
		}
		config.Host = host
		config.QPS = -1
		adminConfig = config
		if admin, err = kubernetes.NewForConfig(config); err != nil {
			return err
		}
		if objects, err = dynamic.NewForConfig(config); err != nil {
			return err
		}
		_, err = admin.CoreV1().ServiceAccounts("kube-system").Get(ctx, "default", metav1.GetOptions{})
		return err
	})
	if err != nil {
		return fmt.Errorf("the API at %s: %w", host, err)
	}

	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: "kube-system"}}
	if _, err := admin.CoreV1().ServiceAccounts("kube-system").Create(ctx, account, metav1.CreateOptions{}); err != nil {
		return err
	}
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "reader"},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"pods", "namespaces", "configmaps", "replicationcontrollers"}, Verbs: []string{"list"}},
			{APIGroups: []string{"apps"}, Resources: []string{"deployments", "replicasets", "statefulsets", "daemonsets"}, Verbs: []string{"list"}},
			{APIGroups: []string{"batch"}, Resources: []string{"cronjobs", "jobs"}, Verbs: []string{"list"}},
		},
	}
	if _, err := admin.RbacV1().ClusterRoles().Create(ctx, role, metav1.CreateOptions{}); err != nil {
		return err
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "reader"},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "reader"},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "reader", Namespace: "kube-system"}},
	}
	if _, err := admin.RbacV1().ClusterRoleBindings().Create(ctx, binding, metav1.CreateOptions{}); err != nil {
		return err
	}
	token, err := admin.CoreV1().ServiceAccounts("kube-system").CreateToken(ctx, "reader", &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	reader = &rest.Config{Host: host, BearerToken: token.Status.Token, TLSClientConfig: rest.TLSClientConfig{CAData: config.CAData}}
	if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "moostack-system"}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return readyForApps(ctx)
}

func retry(ctx context.Context, f func() error) error {
	wait := 25 * time.Millisecond
	for {
		err := f()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
			wait = min(wait*2, 500*time.Millisecond)
		}
	}
}

func backend(t *testing.T) *k3s.Backend {
	t.Helper()
	b, err := k3s.New(reader)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func consoleBackend(t *testing.T) *k3s.Backend {
	t.Helper()
	ctx := context.Background()
	name := unique("console-sa")
	manifest := marshalGoldenYAML(t, k3s.ConsoleObjects(model.ConsoleSpec{Version: "v0.1.0", Image: "example.test/console:1"}, []netip.Addr{netip.MustParseAddr("10.0.0.2")})...)
	parsed := consoleClusterRoleRules(t, manifest)
	rules := make([]rbacv1.PolicyRule, len(parsed))
	for i, r := range parsed {
		rules[i] = rbacv1.PolicyRule{
			APIGroups:       r.APIGroups,
			Resources:       r.Resources,
			Verbs:           r.Verbs,
			ResourceNames:   r.ResourceNames,
			NonResourceURLs: r.NonResource,
		}
	}
	if _, err := admin.CoreV1().ServiceAccounts("kube-system").Create(ctx, &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "kube-system"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.CoreV1().ServiceAccounts("kube-system").Delete(context.Background(), name, metav1.DeleteOptions{}) })
	if _, err := admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Rules:      rules,
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.RbacV1().ClusterRoles().Delete(context.Background(), name, metav1.DeleteOptions{}) })
	if _, err := admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: name},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: name, Namespace: "kube-system"}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.RbacV1().ClusterRoleBindings().Delete(context.Background(), name, metav1.DeleteOptions{}) })
	token, err := admin.CoreV1().ServiceAccounts("kube-system").CreateToken(ctx, name, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	config := rest.CopyConfig(reader)
	config.BearerToken = token.Status.Token
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type container struct {
	name, image string
	state       state
}

type state int

const (
	waiting state = iota
	running
	terminated
)

func status(containers []container) []corev1.ContainerStatus {
	var out []corev1.ContainerStatus
	for _, c := range containers {
		s := corev1.ContainerStatus{Name: c.name, Image: "resolved.test/" + c.name, ImageID: "resolved.test/" + c.name + "@sha256:0000"}
		switch c.state {
		case running:
			s.State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.Now()}
		case waiting:
			s.State.Waiting = &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}
		case terminated:
			s.State.Terminated = &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}
		}
		out = append(out, s)
	}
	return out
}

func createPod(t *testing.T, pod *corev1.Pod, st corev1.PodStatus) {
	t.Helper()
	if err := addPod(pod, st); err != nil {
		t.Fatal(err)
	}
}

func addPod(pod *corev1.Pod, st corev1.PodStatus) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var created *corev1.Pod
	err := retry(ctx, func() (err error) {
		created, err = admin.CoreV1().Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{})
		return err
	})
	if err != nil {
		return err
	}
	return retry(ctx, func() error {
		created.Status = st
		_, err := admin.CoreV1().Pods(pod.Namespace).UpdateStatus(ctx, created, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) {
			if latest, err := admin.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); err == nil {
				created = latest
			}
		}
		return err
	})
}

func unique(name string) string {
	return name + "-a" + strings.ToLower(rand.Text()[:7])
}

func refOf(name string) model.AppRef {
	return model.AppRef{Project: projectOf(name), Environment: environmentOf(name), Name: name}
}

func nsOf(ref model.AppRef) string {
	return ref.Project + "-" + ref.Environment + "-" + ref.Name
}

func nsFor(name string) string {
	return nsOf(refOf(name))
}

func projectOf(name string) string {
	if i := strings.LastIndex(name, "-"); i > 0 {
		return name[:i]
	}
	return name
}

func environmentOf(name string) string {
	if i := strings.LastIndex(name, "-"); i > 0 {
		return name[i+1:]
	}
	return "main"
}

func createNamespace(t *testing.T, name string) {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if _, err := admin.CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
}

func createAppNamespace(t *testing.T, ref model.AppRef) string {
	t.Helper()
	name := nsOf(ref)
	labels := map[string]string{
		"moostack.dev/project":     ref.Project,
		"moostack.dev/environment": ref.Environment,
		appLabel:                   ref.Name,
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	if _, err := admin.CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	return name
}

func createApp(t *testing.T, ref model.AppRef) string {
	t.Helper()
	ns := createAppNamespace(t, ref)
	record := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf(ref.Name), Labels: map[string]string{appLabel: ref.Name}}}
	if _, err := admin.CoreV1().ConfigMaps(ns).Create(context.Background(), record, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	return ns
}

func podInApp(t *testing.T, ref model.AppRef, name, label string, containers ...container) {
	t.Helper()
	ns := createAppNamespace(t, ref)
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
	if label != "" {
		p.Labels = map[string]string{appLabel: label}
	}
	for _, c := range containers {
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: c.name, Image: c.image})
	}
	createPod(t, p, corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status(containers)})
}

func podInNS(t *testing.T, ns, name, label string, containers ...container) {
	t.Helper()
	createNamespace(t, ns)
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
	if label != "" {
		p.Labels = map[string]string{appLabel: label}
	}
	for _, c := range containers {
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: c.name, Image: c.image})
	}
	createPod(t, p, corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status(containers)})
}

func ran(app, instance, container, image string) model.Running {
	return model.Running{Project: projectOf(app), Environment: environmentOf(app), App: app, Instance: instance, Container: container, Image: image}
}

func runningOf(t *testing.T, prefix string) []model.Running {
	t.Helper()
	all, err := backend(t).Running(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var own []model.Running
	for _, r := range all {
		if strings.HasPrefix(r.Instance, prefix) {
			r.ID, r.Started = "", time.Time{}
			own = append(own, r)
		}
	}
	return own
}

func TestARunningContainerIsListedWithItsAppInstanceNameAndImage(t *testing.T) {
	t.Parallel()
	app := unique("shop")
	podInApp(t, refOf(app), app+"-web-1", app, container{name: "web", image: "example.test/web:1", state: running})
	want := []model.Running{ran(app, app+"-web-1", "web", "example.test/web:1")}
	if got := runningOf(t, app); !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
}

func TestARunningContainersIDIsItsNamespacePodAndNameAndItsStartTheOneItsStatusHas(t *testing.T) {
	t.Parallel()
	app := unique("ids")
	ns := nsFor(app)
	before := time.Now().Add(-2 * time.Second)
	podInApp(t, refOf(app), "web-1", app, container{name: "web", image: "example.test/web:1", state: running}, container{name: "proxy", image: "example.test/proxy:1", state: running})
	all, err := backend(t).Running(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, r := range all {
		if r.App != app {
			continue
		}
		ids = append(ids, r.ID)
		if r.Started.Before(before) || r.Started.After(time.Now().Add(2*time.Second)) {
			t.Errorf("%s started at %v, want the time the test gave it, about %v", r.ID, r.Started, before)
		}
	}
	if want := []string{ns + "/web-1/proxy", ns + "/web-1/web"}; !slices.Equal(ids, want) {
		t.Errorf("the IDs are %q, want %q", ids, want)
	}
}

func TestAContainerOfAPodWithoutAnAppsLabelIsTheClustersOwn(t *testing.T) {
	t.Parallel()
	id := unique("own")
	podInApp(t, refOf(id), id+"-dns", "", container{name: "dns", image: "example.test/dns:1", state: running})
	labelled := unique("labelled")
	createApp(t, refOf(labelled))
	podInApp(t, refOf(labelled), id+"-job", "", container{name: "job", image: "example.test/job:1", state: running})
	plain := unique("plain")
	podInNS(t, plain, id+"-stray", "shop", container{name: "web", image: "example.test/web:1", state: running})
	want := []model.Running{
		{Instance: id + "-dns", Container: "dns", Image: "example.test/dns:1"},
		{Instance: id + "-job", Container: "job", Image: "example.test/job:1"},
		{Instance: id + "-stray", Container: "web", Image: "example.test/web:1"},
	}
	if got := runningOf(t, id); !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
}

func TestAPodLabelledWithNoAppsNameIsTheClustersOwn(t *testing.T) {
	t.Parallel()
	id := unique("empty")
	createNamespace(t, id)
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: id, Namespace: id, Labels: map[string]string{appLabel: ""}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "example.test/web:1"}}},
	}
	createPod(t, p, corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status([]container{{name: "web", state: running}})})
	want := []model.Running{{Instance: id, Container: "web", Image: "example.test/web:1"}}
	if got := runningOf(t, id); !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
}

func TestARunningContainerThePodDoesntAskForIsListedWithoutAnImage(t *testing.T) {
	t.Parallel()
	id := unique("stray")
	createNamespace(t, id)
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: id, Namespace: id},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "example.test/web:1"}}},
	}
	createPod(t, p, corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status([]container{
		{name: "web", state: running},
		{name: "other", state: running},
	})})
	want := []model.Running{
		{Instance: id, Container: "other"},
		{Instance: id, Container: "web", Image: "example.test/web:1"},
	}
	if got := runningOf(t, id); !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
}

func TestWaitingAndTerminatedContainersAreLeftOut(t *testing.T) {
	t.Parallel()
	id := unique("states")
	podInApp(t, refOf(id), id+"-mixed", id,
		container{name: "up", image: "example.test/up:1", state: running},
		container{name: "pulling", image: "example.test/pulling:1", state: waiting},
		container{name: "done", image: "example.test/done:1", state: terminated},
	)
	podInApp(t, refOf(id), id+"-pending", id, container{name: "pulling", image: "example.test/pulling:1", state: waiting})
	podInNS(t, id+"-idle", id+"-finished", "", container{name: "job", image: "example.test/job:1", state: terminated})
	want := []model.Running{ran(id, id+"-mixed", "up", "example.test/up:1")}
	if got := runningOf(t, id); !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
}

func TestContainersAreOrderedByProjectThenEnvironmentThenAppThenReplicaThenContainer(t *testing.T) {
	t.Parallel()
	id := unique("order")
	one := container{name: "c", image: "example.test/c:1", state: running}
	podInApp(t, model.AppRef{Project: id + "-p", Environment: "a", Name: "z"}, id+"-1", "z", one)
	podInApp(t, model.AppRef{Project: id + "-p", Environment: "b", Name: "m"}, id+"-b", "m",
		container{name: "z", image: "example.test/z:1", state: running},
		container{name: "a", image: "example.test/a:1", state: running},
	)
	podInApp(t, model.AppRef{Project: id + "-p", Environment: "b", Name: "m"}, id+"-a2", "m", one)
	podInApp(t, model.AppRef{Project: id + "-p", Environment: "b", Name: "k"}, id+"-9", "k", one)
	podInNS(t, id+"-p-z", id+"-z", "", one)
	podInApp(t, model.AppRef{Project: id + "-a", Environment: "z", Name: "y"}, id+"-5", "y", one)
	in := func(project, environment, app, instance, container string) model.Running {
		return model.Running{Project: project, Environment: environment, App: app, Instance: instance, Container: container, Image: "example.test/" + container + ":1"}
	}
	want := []model.Running{
		in("", "", "", id+"-z", "c"),
		in(id+"-a", "z", "y", id+"-5", "c"),
		in(id+"-p", "a", "z", id+"-1", "c"),
		in(id+"-p", "b", "k", id+"-9", "c"),
		in(id+"-p", "b", "m", id+"-a2", "c"),
		in(id+"-p", "b", "m", id+"-b", "a"),
		in(id+"-p", "b", "m", id+"-b", "z"),
	}
	if got := runningOf(t, id); !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
}

func TestRunningInitAndEphemeralContainersAreListed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	app := unique("sidecars")
	ns := createAppNamespace(t, refOf(app))
	always := corev1.ContainerRestartPolicyAlways
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: app, Namespace: ns, Labels: map[string]string{appLabel: app}},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{Name: "migrate", Image: "example.test/migrate:1"},
				{Name: "proxy", Image: "example.test/proxy:1", RestartPolicy: &always},
			},
			Containers: []corev1.Container{{Name: "app", Image: "example.test/app:1"}},
		},
	}
	createPod(t, pod, corev1.PodStatus{
		Phase: corev1.PodRunning,
		InitContainerStatuses: status([]container{
			{name: "migrate", state: terminated},
			{name: "proxy", state: running},
		}),
		ContainerStatuses: status([]container{{name: "app", state: running}}),
	})
	pods := admin.CoreV1().Pods(ns)
	deadline, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	err := retry(deadline, func() error {
		created, err := pods.Get(ctx, app, metav1.GetOptions{})
		if err != nil {
			return err
		}
		created.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug", Image: "example.test/debug:1"},
		}}
		created, err = pods.UpdateEphemeralContainers(ctx, app, created, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		created.Status.EphemeralContainerStatuses = status([]container{{name: "debug", state: running}})
		_, err = pods.UpdateStatus(ctx, created, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	want := []model.Running{
		ran(app, app, "app", "example.test/app:1"),
		ran(app, app, "debug", "example.test/debug:1"),
		ran(app, app, "proxy", "example.test/proxy:1"),
	}
	if got := runningOf(t, app); !slices.Equal(got, want) {
		t.Errorf("Running in %s:\n got %+v\nwant %+v", ns, got, want)
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPodsBeyondOnePageAreListed(t *testing.T) {
	ns := unique("pages")
	cleared(t, ns)
	createNamespace(t, ns)
	const count = 501
	want := make([]model.Running, count)
	var wg sync.WaitGroup
	slots := make(chan struct{}, 16)
	for i := range count {
		name := fmt.Sprintf("%s-%03d", ns, i)
		want[i] = model.Running{Instance: name, Container: "app", Image: "example.test/app:1"}
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "example.test/app:1"}}},
			}
			st := corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status([]container{{name: "app", state: running}})}
			if err := addPod(pod, st); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	var limits []string
	config := rest.CopyConfig(reader)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/pods") {
				limits = append(limits, r.URL.Query().Get("limit"))
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	all, err := b.Running(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(limits) < 2 || slices.ContainsFunc(limits, func(limit string) bool { return limit != "500" }) {
		t.Errorf("the API was asked with the limits %q, want 2 calls or more, each for 500 pods", limits)
	}
	var got []model.Running
	for _, r := range all {
		if strings.HasPrefix(r.Instance, ns) {
			r.ID, r.Started = "", time.Time{}
			got = append(got, r)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("Running listed %d of the %d containers in %s", len(got), count, ns)
	}
}

func TestARefusedTokenIsAnError(t *testing.T) {
	t.Parallel()
	config := rest.CopyConfig(reader)
	config.BearerToken = "not-a-token"
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Running(context.Background()); !apierrors.IsUnauthorized(err) {
		t.Errorf("Running with a refused token: %v, want the API's refusal", err)
	}
}

func TestAnAccountWithoutTheRightToListPodsIsAnError(t *testing.T) {
	ctx := context.Background()
	name := unique("no-rights")
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "kube-system"}}
	if _, err := admin.CoreV1().ServiceAccounts("kube-system").Create(ctx, account, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	token, err := admin.CoreV1().ServiceAccounts("kube-system").CreateToken(ctx, name, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	config := rest.CopyConfig(reader)
	config.BearerToken = token.Status.Token
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Running(ctx); !apierrors.IsForbidden(err) {
		t.Errorf("Running without the right to list pods: %v, want a forbidden error", err)
	}
}

func TestTheConsolesPageShowsTheCluster(t *testing.T) {
	t.Parallel()
	proj := unique("page")
	prodRef := model.AppRef{Project: proj, Environment: "prod", Name: "shop"}
	previewRef := model.AppRef{Project: proj, Environment: "preview", Name: "demo"}
	prodNS := createApp(t, prodRef)
	previewNS := createApp(t, previewRef)
	cleared(t, prodNS)
	cleared(t, previewNS)
	if _, err := admin.AppsV1().Deployments(prodNS).Create(context.Background(), &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{appLabel: "shop"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "example.test/web:1"}}},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	host := proj + ".example.test"
	if _, err := admin.NetworkingV1().Ingresses(prodNS).Create(context.Background(), &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{appLabel: "shop"}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: host}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	sysNS := unique("sys")
	cleared(t, sysNS)
	createNamespace(t, sysNS)
	createPod(t, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-1", Namespace: prodNS, Labels: map[string]string{appLabel: "shop"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "example.test/web:1"}}},
	}, corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status([]container{{name: "web", state: running}})})
	createPod(t, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "dns-1", Namespace: sysNS},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "dns", Image: "example.test/dns:1"}}},
	}, corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: status([]container{{name: "dns", state: running}})})
	o := consoleBackend(t)
	dir, err := os.MkdirTemp("", "console")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "console.sock")
	tokens, err := console.ListenTokenSocket(socket)
	if err != nil {
		t.Fatal(err)
	}
	web, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- console.New(o).Serve(ctx, web, tokens) }()
	defer func() {
		cancel()
		<-done
	}()
	base := "http://" + web.Addr().String()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	token, err := console.RequestToken(ctx, socket)
	if err != nil {
		t.Fatal(err)
	}
	login, err := client.PostForm(base+"/console/login", url.Values{"token": {token}})
	if err != nil {
		t.Fatal(err)
	}
	login.Body.Close()
	if len(login.Cookies()) != 1 {
		t.Fatalf("logging in: status %d, no session", login.StatusCode)
	}
	get := func(path string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.AddCookie(login.Cookies()[0])
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(body)
	}

	status, body := get("/console/")
	if status != http.StatusOK {
		t.Fatalf("GET /console/: status %d, want 200:\n%s", status, body)
	}
	for _, want := range []string{
		`<li><details><summary>` + proj + `</summary><ul>`,
		`<li><a href="/console/projects/` + proj + `/preview">preview</a></li>`,
		`<li><a href="/console/projects/` + proj + `/prod">prod</a></li>`,
		`<a class="link link-hover" href="/console/projects/` + proj + `">` + proj + `</a>`,
		`<a class="link font-medium" href="/console/projects/` + proj + `/prod/shop">shop</a>`,
		`<a class="link font-medium" href="/console/projects/` + proj + `/preview/demo">demo</a>`,
		`href="https://` + host + `"`,
		`<span class="badge badge-ghost badge-sm">1 app</span>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /console/ lacks %s:\n%s", want, body)
		}
	}

	status, body = get("/console/projects/" + proj)
	if status != http.StatusOK {
		t.Fatalf("GET /console/projects/%s: status %d, want 200:\n%s", proj, status, body)
	}
	for _, want := range []string{
		`<details open><summary>` + proj + `</summary>`,
		`<h1 class="text-2xl font-bold mb-6">` + proj + `</h1>`,
		`<a class="link font-medium" href="/console/projects/` + proj + `/prod/shop">shop</a>`,
		`<a class="link font-medium" href="/console/projects/` + proj + `/preview/demo">demo</a>`,
		`href="https://` + host + `"`,
		`<span class="badge badge-ghost badge-sm">1 app</span>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /console/projects/%s lacks %s:\n%s", proj, want, body)
		}
	}

	status, body = get("/console/projects/" + proj + "-missing")
	if status != http.StatusNotFound || !strings.Contains(body, "No such project.") {
		t.Errorf("GET missing project: status %d:\n%s", status, body)
	}

	status, body = get("/console/projects/" + proj + "/prod")
	if status != http.StatusOK {
		t.Fatalf("GET /console/projects/%s/prod: status %d, want 200:\n%s", proj, status, body)
	}
	for _, want := range []string{
		`<li><a href="/console/projects/` + proj + `/prod" aria-current="page">prod</a></li>`,
		`<h1 class="text-2xl font-bold mb-4">` + proj + ` / prod</h1>`,
		`<a class="link font-medium" href="/console/projects/` + proj + `/prod/shop">shop</a>`,
		`href="https://` + host + `"`,
		`example.test/web:1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /console/projects/%s/prod lacks %s:\n%s", proj, want, body)
		}
	}

	status, body = get("/console/projects/" + proj + "/preview")
	if status != http.StatusOK || !strings.Contains(body, `<a class="link font-medium" href="/console/projects/`+proj+`/preview/demo">demo</a>`) {
		t.Errorf("GET preview environment: status %d:\n%s", status, body)
	}

	appContainerID := prodNS + "/web-1/web"
	status, body = get("/console/projects/" + proj + "/prod/shop")
	if status != http.StatusOK {
		t.Fatalf("GET /console/projects/%s/prod/shop: status %d, want 200:\n%s", proj, status, body)
	}
	for _, want := range []string{
		`<h1 class="text-2xl font-bold mb-4">shop</h1>`,
		`href="https://` + host + `"`,
		`example.test/web:1`,
		`Running containers`,
		`href="/console/container?id=` + url.QueryEscape(appContainerID) + `"`,
		`<td>web-1</td>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /console/projects/%s/prod/shop lacks %s:\n%s", proj, want, body)
		}
	}

	status, body = get("/console/container?id=" + url.QueryEscape(appContainerID))
	if status != http.StatusOK && status != http.StatusBadGateway {
		t.Fatalf("GET app container: status %d:\n%s", status, body)
	}
	for _, want := range []string{
		`<li><a href="/console/projects/` + proj + `/prod" aria-current="page">prod</a></li>`,
		`<li><a href="/console/projects/` + proj + `/prod/shop">shop</a></li>`,
		`<h1 class="text-2xl font-bold mb-4">web</h1>`,
		`<td class="break-all">web-1</td>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET app container lacks %s:\n%s", want, body)
		}
	}

	sysContainerID := sysNS + "/dns-1/dns"
	status, body = get("/console/container?id=" + url.QueryEscape(sysContainerID))
	if status != http.StatusOK && status != http.StatusBadGateway {
		t.Fatalf("GET system container: status %d:\n%s", status, body)
	}
	for _, want := range []string{
		`<li><a href="/console/system" aria-current="page">System</a></li>`,
		`<li><a href="/console/system">System</a></li>`,
		`<h1 class="text-2xl font-bold mb-4">dns</h1>`,
		`<td class="break-all">dns-1</td>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET system container lacks %s:\n%s", want, body)
		}
	}

	status, body = get("/console/nodes")
	if status != http.StatusOK {
		t.Fatalf("GET /console/nodes: status %d, want 200:\n%s", status, body)
	}
	for _, want := range []string{
		`<li><a href="/console/nodes" aria-current="page">Nodes</a></li>`,
		`<span class="truncate">Nodes</span>`,
		`<h1 class="text-2xl font-bold mb-4">Nodes</h1>`,
		`<td class="font-medium">kubeletless</td><td>node</td>`,
		`✓ yes`,
		`<li><details><summary>` + proj + `</summary><ul>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /console/nodes lacks %s:\n%s", want, body)
		}
	}

	status, body = get("/console/system")
	if status != http.StatusOK {
		t.Fatalf("GET /console/system: status %d, want 200:\n%s", status, body)
	}
	for _, want := range []string{
		`<li><a href="/console/system" aria-current="page">System</a></li>`,
		`<span class="truncate">System</span>`,
		`<h1 class="text-2xl font-bold mb-4">System</h1>`,
		`href="/console/container?id=` + url.QueryEscape(sysContainerID) + `"`,
		`<td>dns-1</td>`,
		`<li><details><summary>` + proj + `</summary><ul>`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /console/system lacks %s:\n%s", want, body)
		}
	}
	if strings.Contains(body, prodNS+"/web-1/web") {
		t.Errorf("GET /console/system unexpectedly listed app container:\n%s", body)
	}

	status, body = get("/console/projects/" + proj + "/missing")
	if status != http.StatusNotFound || !strings.Contains(body, "No such environment.") {
		t.Errorf("GET missing environment: status %d:\n%s", status, body)
	}
	status, body = get("/console/projects/" + proj + "/prod/missing")
	if status != http.StatusNotFound || !strings.Contains(body, "No such app.") {
		t.Errorf("GET missing app: status %d:\n%s", status, body)
	}
	status, body = get("/console/container?id=missing")
	if status != http.StatusNotFound || !strings.Contains(body, "No such running container.") {
		t.Errorf("GET missing container: status %d:\n%s", status, body)
	}
}

func TestEnvironmentsDerivesDistinctSortedPairsFromAppNamespaces(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	prefix := unique("envlist")
	create := func(name string, labels map[string]string) {
		t.Helper()
		_, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			admin.CoreV1().Namespaces().Delete(context.Background(), name, metav1.DeleteOptions{})
		})
	}

	projA, projB := prefix+"-a", prefix+"-b"
	create(projB+"-prod-web", map[string]string{"moostack.dev/project": projB, "moostack.dev/environment": "prod", appLabel: "web"})
	create(projA+"-staging-api", map[string]string{"moostack.dev/project": projA, "moostack.dev/environment": "staging", appLabel: "api"})
	create(projA+"-staging-web", map[string]string{"moostack.dev/project": projA, "moostack.dev/environment": "staging", appLabel: "web"})
	create(projA+"-preview-web", map[string]string{"moostack.dev/project": projA, "moostack.dev/environment": "preview", appLabel: "web"})
	create(prefix+"-unlabelled", nil)
	create(prefix+"-only-proj", map[string]string{"moostack.dev/project": projA})
	create(projA+"-noapp", map[string]string{"moostack.dev/project": projA, "moostack.dev/environment": "noapp"})
	create(prefix+"-mismatch", map[string]string{"moostack.dev/project": projA, "moostack.dev/environment": "wrong", appLabel: "web"})
	create("kube-"+prefix+"-app", map[string]string{"moostack.dev/project": "kube", "moostack.dev/environment": prefix, appLabel: "app"})

	b := backend(t)
	all, err := b.Environments(ctx)
	if err != nil {
		t.Fatalf("Environments: %v", err)
	}
	if !slices.IsSortedFunc(all, model.EnvironmentRef.Compare) {
		t.Errorf("Environments isn't sorted: %v", all)
	}
	var got []model.EnvironmentRef
	for _, e := range all {
		if strings.HasPrefix(e.Project, prefix) || (e.Project == "kube" && e.Name == prefix) {
			got = append(got, e)
		}
	}
	want := []model.EnvironmentRef{
		{Project: projA, Name: "preview"},
		{Project: projA, Name: "staging"},
		{Project: projB, Name: "prod"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Environments filtered to %s = %v, want %v", prefix, got, want)
	}

	cause := errors.New("cancelled")
	ended, cancel := context.WithCancelCause(ctx)
	cancel(cause)
	if _, err := b.Environments(ended); err == nil || err.Error() != cause.Error() {
		t.Errorf("Environments on an ended context: %v, want %q alone", err, cause)
	}
	cutCtx, cut := context.WithCancelCause(ctx)
	if _, err := cutting(t, 1, cut, cause).Environments(cutCtx); err == nil || err.Error() != cause.Error() {
		t.Errorf("Environments cancelled mid-list: %v, want %q alone", err, cause)
	}
	unread, _ := failing(t, 1)
	if _, err := unread.Environments(ctx); err == nil || !strings.Contains(err.Error(), "listing the app namespaces:") {
		t.Errorf("Environments on API failure: %v, want error wrapping listing the app namespaces", err)
	}
	if _, err := k3s.Through(nil, k3s.Cluster{}).Environments(ctx); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Errorf("Environments without a host: %v", err)
	}
}

func createChallengeSolver(t *testing.T, ns, challengeName string) []metav1.OwnerReference {
	t.Helper()
	ctx := context.Background()
	challengeCRD := definition("acme.cert-manager.io", "Challenge", "challenges", "Namespaced")
	if _, err := objects.Resource(crds).Create(ctx, challengeCRD, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	challenges := objects.Resource(schema.GroupVersionResource{Group: "acme.cert-manager.io", Version: "v1", Resource: "challenges"}).Namespace(ns)
	var challenge *unstructured.Unstructured
	if err := retry(within(t, time.Minute), func() error {
		c := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "acme.cert-manager.io/v1", "kind": "Challenge"}}
		c.SetName(challengeName)
		var err error
		challenge, err = challenges.Create(ctx, c, metav1.CreateOptions{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	owner := []metav1.OwnerReference{{APIVersion: "acme.cert-manager.io/v1", Kind: "Challenge", Name: challenge.GetName(), UID: challenge.GetUID(), Controller: ptr.To(true)}}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "cm-acme-http-solver",
			Labels:          map[string]string{"acme.cert-manager.io/http01-solver": "true"},
			OwnerReferences: owner,
		},
		Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "solver." + ns + ".example.test"}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return owner
}

func TestAppsResolvesOwnershipInMemoryWithZeroDynamicGetsAndIgnoresCRDOwnedObjects(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	id := unique("leastpriv")
	otherID := unique("otherpriv")
	ref := model.AppRef{Project: projectOf(id), Environment: environmentOf(id), Name: "web"}
	otherRef := model.AppRef{Project: projectOf(otherID), Environment: environmentOf(otherID), Name: "web"}
	ns := createApp(t, ref)
	otherNS := createApp(t, otherRef)
	cleared(t, ns)
	cleared(t, otherNS)

	crdOwner := createChallengeSolver(t, ns, "solver-challenge")

	ownDep, err := admin.AppsV1().Deployments(ns).Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web-app", Labels: map[string]string{appLabel: "web"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(2)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web-app"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web-app"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "example.test/web:1"}}},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "web-labelled", Labels: map[string]string{appLabel: "web"}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "labelled." + ns + ".example.test"}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "web-controlled",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: ownDep.Name, UID: ownDep.UID, Controller: ptr.To(true)}},
		},
		Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "controlled." + ns + ".example.test"}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.AppsV1().Deployments(ns).Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "crd-child", OwnerReferences: crdOwner},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(3)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "crd-child"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "crd-child"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.test/crd:1"}}},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "crd-labelled", Labels: map[string]string{appLabel: "web"}, OwnerReferences: crdOwner},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "crd-labelled." + ns + ".example.test"}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.AppsV1().StatefulSets(ns).Create(ctx, &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "db-controlled",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: ownDep.Name, UID: ownDep.UID, Controller: ptr.To(true)}},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "db-controlled"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "db-controlled"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "db", Image: "example.test/db:1"}}},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.AppsV1().Deployments(ns).Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "orphan-app", Labels: map[string]string{appLabel: "orphan"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "orphan-app"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "orphan-app"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "o", Image: "example.test/orphan:1"}}},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.NetworkingV1().Ingresses(otherNS).Create(ctx, &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "cross-ns",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: ownDep.Name, UID: ownDep.UID, Controller: ptr.To(true)}},
		},
		Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "cross." + otherNS + ".example.test"}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	allowedLists := map[string]bool{
		"/api/v1/namespaces":                   true,
		"/api/v1/configmaps":                   true,
		"/api/v1/replicationcontrollers":       true,
		"/apis/apps/v1/deployments":            true,
		"/apis/apps/v1/replicasets":            true,
		"/apis/apps/v1/statefulsets":           true,
		"/apis/apps/v1/daemonsets":             true,
		"/apis/batch/v1/cronjobs":              true,
		"/apis/batch/v1/jobs":                  true,
		"/apis/networking.k8s.io/v1/ingresses": true,
		"/api/v1/persistentvolumeclaims":       true,
	}
	var mu sync.Mutex
	var unexpected []string
	counts := map[string]int{}
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			if r.Method != http.MethodGet || !allowedLists[r.URL.Path] {
				unexpected = append(unexpected, r.Method+" "+r.URL.Path)
			}
			counts[r.URL.Path]++
			mu.Unlock()
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	if len(unexpected) > 0 {
		t.Errorf("Apps issued unexpected requests (expected only fixed collection lists, zero dynamic Gets or discovery): %v", unexpected)
	}
	for path, n := range counts {
		if n > 1 {
			t.Errorf("Apps listed %s %d times, want once", path, n)
		}
	}

	var gotNS, gotOther model.AppState
	var foundNS, foundOther bool
	for _, a := range apps {
		if a.Ref() == ref {
			gotNS, foundNS = a, true
		}
		if a.Ref() == otherRef {
			gotOther, foundOther = a, true
		}
	}
	if !foundNS {
		t.Fatalf("Apps lacks %s", ref)
	}
	wantImages := []string{"example.test/web:1", "example.test/db:1"}
	wantHosts := []string{"controlled." + ns + ".example.test", "crd-labelled." + ns + ".example.test", "labelled." + ns + ".example.test"}
	if gotNS.Want != 3 || !slices.Equal(gotNS.Images, wantImages) || !slices.Equal(gotNS.Hosts, wantHosts) {
		t.Errorf("Apps[%s] = %+v, want Want=3 Images=%v Hosts=%v", ref, gotNS, wantImages, wantHosts)
	}
	for _, a := range apps {
		if a.Project == ref.Project && a.Environment == ref.Environment && a.Name == "orphan" {
			t.Errorf("Apps listed unrecorded app %+v", a)
		}
	}
	if !foundOther {
		t.Fatalf("Apps lacks %s", otherRef)
	}
	if len(gotOther.Hosts) != 0 {
		t.Errorf("Apps[%s/web].Hosts = %v, want empty (cross-namespace ownerReference must not be followed)", otherNS, gotOther.Hosts)
	}
	if _, err := backend(t).Apps(within(t, time.Minute)); !apierrors.IsForbidden(err) {
		t.Errorf("Apps with reader account lacking configmaps/ingresses list: %v, want forbidden", err)
	}
}

func TestTheConsolesAccountReadsClusterStateUnderItsClusterRoleAndIsDeniedEverythingElse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("console-rbac")
	manifest := marshalGoldenYAML(t, k3s.ConsoleObjects(model.ConsoleSpec{Version: "v0.1.0", Image: "example.test/console:1"}, []netip.Addr{netip.MustParseAddr("10.0.0.2")})...)
	parsed := consoleClusterRoleRules(t, manifest)
	rules := make([]rbacv1.PolicyRule, len(parsed))
	for i, r := range parsed {
		rules[i] = rbacv1.PolicyRule{
			APIGroups:       r.APIGroups,
			Resources:       r.Resources,
			Verbs:           r.Verbs,
			ResourceNames:   r.ResourceNames,
			NonResourceURLs: r.NonResource,
		}
	}
	if _, err := admin.CoreV1().ServiceAccounts("kube-system").Create(ctx, &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "kube-system"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.CoreV1().ServiceAccounts("kube-system").Delete(context.Background(), name, metav1.DeleteOptions{}) })
	if _, err := admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Rules:      rules,
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.RbacV1().ClusterRoles().Delete(context.Background(), name, metav1.DeleteOptions{}) })
	if _, err := admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: name},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: name, Namespace: "kube-system"}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.RbacV1().ClusterRoleBindings().Delete(context.Background(), name, metav1.DeleteOptions{}) })

	token, err := admin.CoreV1().ServiceAccounts("kube-system").CreateToken(ctx, name, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	config := rest.CopyConfig(reader)
	config.BearerToken = token.Status.Token
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}

	id := unique("consoleapps")
	shopRef := model.AppRef{Project: projectOf(id), Environment: environmentOf(id), Name: "shop"}
	ns := createApp(t, shopRef)
	cleared(t, ns)
	if _, err := admin.AppsV1().Deployments(ns).Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{appLabel: "shop"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "example.test/shop:1"}}},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.NetworkingV1().Ingresses(ns).Create(ctx, &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{appLabel: "shop"}},
		Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "shop." + ns + ".example.test"}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	createChallengeSolver(t, ns, "http01")

	envs, err := b.Environments(within(t, time.Minute))
	if err != nil || !slices.Contains(envs, model.EnvironmentRef{Project: shopRef.Project, Name: shopRef.Environment}) {
		t.Errorf("Environments as console account: %v, %v", envs, err)
	}
	apps, err := b.Apps(within(t, time.Minute))
	if err != nil {
		t.Fatalf("Apps as console account: %v", err)
	}
	found := false
	for _, a := range apps {
		if a.Ref() == shopRef {
			found = true
			if a.Want != 1 || !slices.Equal(a.Images, []string{"example.test/shop:1"}) || !slices.Equal(a.Hosts, []string{"shop." + ns + ".example.test"}) {
				t.Errorf("Apps[%s] as console account = %+v", shopRef, a)
			}
		}
	}
	if !found {
		t.Errorf("Apps as console account lacks %s", shopRef)
	}
	if _, err := b.Running(within(t, time.Minute)); err != nil {
		t.Errorf("Running as console account: %v", err)
	}
	if _, err := b.Nodes(within(t, time.Minute)); err != nil {
		t.Errorf("Nodes as console account: %v", err)
	}
	if _, err := b.ClusterState(within(t, time.Minute)); err != nil {
		t.Errorf("ClusterState as server account: %v", err)
	}
	if _, err := b.App(within(t, time.Minute), shopRef); err != nil {
		t.Errorf("App as server account: %v", err)
	}
	if err := b.Logs(within(t, time.Minute), shopRef, orchestrator.LogOptions{Tail: 10}, io.Discard); err != nil && !errors.Is(err, orchestrator.ErrNoReplicas) {
		t.Errorf("Logs as server account with challenge solver pod present: %v", err)
	}

	type access struct{ verb, group, resource, subresource string }
	user := "system:serviceaccount:kube-system:" + name
	check := func(a access, want bool) {
		t.Helper()
		sar, err := admin.AuthorizationV1().SubjectAccessReviews().Create(ctx, &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User: user,
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Verb:        a.verb,
					Group:       a.group,
					Resource:    a.resource,
					Subresource: a.subresource,
				},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if sar.Status.Allowed != want {
			t.Errorf("server account %s %s/%s (subresource %q): allowed=%t, want %t", a.verb, a.group, a.resource, a.subresource, sar.Status.Allowed, want)
		}
	}
	getAndListed := []struct{ group, resource string }{
		{"", "pods"},
		{"", "namespaces"},
		{"", "configmaps"},
		{"", "persistentvolumes"},
		{"", "persistentvolumeclaims"},
		{"apps", "deployments"},
		{"apps", "replicasets"},
		{"apps", "statefulsets"},
		{"apps", "daemonsets"},
		{"storage.k8s.io", "storageclasses"},
		{"storage.k8s.io", "csidrivers"},
		{"storage.k8s.io", "volumeattachments"},
	}
	for _, r := range getAndListed {
		check(access{"get", r.group, r.resource, ""}, true)
		check(access{"list", r.group, r.resource, ""}, true)
		for _, verb := range []string{"watch", "create", "update", "patch", "delete", "deletecollection"} {
			check(access{verb, r.group, r.resource, ""}, false)
		}
	}
	listOnly := []struct{ group, resource string }{
		{"", "replicationcontrollers"},
		{"", "nodes"},
		{"batch", "cronjobs"},
		{"batch", "jobs"},
		{"networking.k8s.io", "ingresses"},
	}
	for _, r := range listOnly {
		check(access{"list", r.group, r.resource, ""}, true)
		for _, verb := range []string{"get", "watch", "create", "update", "patch", "delete", "deletecollection"} {
			check(access{verb, r.group, r.resource, ""}, false)
		}
	}
	check(access{"get", "", "pods", "log"}, true)
	check(access{"get", "apiregistration.k8s.io", "apiservices", ""}, true)
	check(access{"get", "cert-manager.io", "clusterissuers", ""}, true)
	check(access{"get", "cert-manager.io", "certificates", ""}, true)
	for _, d := range []access{
		{"create", "", "pods", "log"},
		{"list", "", "secrets", ""},
		{"get", "", "secrets", ""},
		{"list", "", "events", ""},
		{"list", "", "services", ""},
		{"list", "", "serviceaccounts", ""},
		{"create", "", "serviceaccounts", "token"},
		{"create", "", "pods", "exec"},
		{"get", "", "pods", "exec"},
		{"create", "", "pods", "attach"},
		{"get", "", "pods", "attach"},
		{"create", "", "pods", "portforward"},
		{"get", "", "pods", "portforward"},
		{"patch", "apps", "deployments", "scale"},
		{"list", "rbac.authorization.k8s.io", "clusterrolebindings", ""},
		{"list", "acme.cert-manager.io", "challenges", ""},
		{"get", "acme.cert-manager.io", "challenges", ""},
		{"list", "cert-manager.io", "certificates", ""},
		{"*", "*", "*", ""},
	} {
		check(d, false)
	}
	for _, path := range []string{"/metrics", "/debug/pprof"} {
		sar, err := admin.AuthorizationV1().SubjectAccessReviews().Create(ctx, &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User: user,
				NonResourceAttributes: &authorizationv1.NonResourceAttributes{
					Path: path,
					Verb: "get",
				},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if sar.Status.Allowed {
			t.Errorf("console account GET %s: allowed=true, want false", path)
		}
	}
}
