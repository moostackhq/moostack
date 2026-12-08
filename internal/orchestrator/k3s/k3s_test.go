package k3s_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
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
		config.QPS, config.Burst = 500, 500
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
			{APIGroups: []string{""}, Resources: []string{"pods", "namespaces", "replicationcontrollers"}, Verbs: []string{"list"}},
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
	return name + "-" + strings.ToLower(rand.Text()[:8])
}

func refOf(name string) model.AppRef {
	return model.AppRef{Project: projectOf(name), Environment: environmentOf(name), Name: name}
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

func createEnvironment(t *testing.T, name string) {
	t.Helper()
	labels := map[string]string{"moostack.dev/project": projectOf(name), "moostack.dev/environment": environmentOf(name)}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	if _, err := admin.CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
}

func createApp(t *testing.T, namespace, app string) {
	t.Helper()
	createEnvironment(t, namespace)
	record := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: k3s.RecordOf(app), Labels: map[string]string{appLabel: app}}}
	if _, err := admin.CoreV1().ConfigMaps(namespace).Create(context.Background(), record, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
}

func pod(t *testing.T, namespace, name, app string, containers ...container) {
	t.Helper()
	createEnvironment(t, namespace)
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	if app != "" {
		p.Labels = map[string]string{appLabel: app}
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
	pod(t, app, app+"-web-1", app, container{name: "web", image: "example.test/web:1", state: running})
	want := []model.Running{ran(app, app+"-web-1", "web", "example.test/web:1")}
	if got := runningOf(t, app); !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
}

func TestARunningContainersIDIsItsNamespacePodAndNameAndItsStartTheOneItsStatusHas(t *testing.T) {
	t.Parallel()
	ns := unique("ids")
	before := time.Now().Add(-2 * time.Second)
	pod(t, ns, "web-1", ns, container{name: "web", image: "example.test/web:1", state: running}, container{name: "proxy", image: "example.test/proxy:1", state: running})
	all, err := backend(t).Running(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, r := range all {
		if r.App != ns {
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
	pod(t, id, id+"-dns", "", container{name: "dns", image: "example.test/dns:1", state: running})
	labelled := unique("labelled")
	createApp(t, labelled, labelled)
	pod(t, labelled, id+"-job", "", container{name: "job", image: "example.test/job:1", state: running})
	plain := unique("plain")
	createNamespace(t, plain)
	pod(t, plain, id+"-stray", "shop", container{name: "web", image: "example.test/web:1", state: running})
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
	pod(t, id, id+"-mixed", id,
		container{name: "up", image: "example.test/up:1", state: running},
		container{name: "pulling", image: "example.test/pulling:1", state: waiting},
		container{name: "done", image: "example.test/done:1", state: terminated},
	)
	pod(t, id, id+"-pending", id, container{name: "pulling", image: "example.test/pulling:1", state: waiting})
	pod(t, id+"-idle", id+"-finished", "", container{name: "job", image: "example.test/job:1", state: terminated})
	want := []model.Running{ran(id, id+"-mixed", "up", "example.test/up:1")}
	if got := runningOf(t, id); !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
}

func TestContainersAreOrderedByProjectThenEnvironmentThenAppThenReplicaThenContainer(t *testing.T) {
	t.Parallel()
	id := unique("order")
	one := container{name: "c", image: "example.test/c:1", state: running}
	pod(t, id+"-p-a", id+"-1", "z", one)
	pod(t, id+"-p-b", id+"-b", "m",
		container{name: "z", image: "example.test/z:1", state: running},
		container{name: "a", image: "example.test/a:1", state: running},
	)
	pod(t, id+"-p-b", id+"-a2", "m", one)
	pod(t, id+"-p-b", id+"-9", "k", one)
	pod(t, id+"-p-z", id+"-z", "", one)
	pod(t, id+"-a-z", id+"-5", "y", one)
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
	ns := unique("sidecars")
	createEnvironment(t, ns)
	always := corev1.ContainerRestartPolicyAlways
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: ns, Namespace: ns, Labels: map[string]string{appLabel: ns}},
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
		created, err := pods.Get(ctx, ns, metav1.GetOptions{})
		if err != nil {
			return err
		}
		created.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug", Image: "example.test/debug:1"},
		}}
		created, err = pods.UpdateEphemeralContainers(ctx, ns, created, metav1.UpdateOptions{})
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
		ran(ns, ns, "app", "example.test/app:1"),
		ran(ns, ns, "debug", "example.test/debug:1"),
		ran(ns, ns, "proxy", "example.test/proxy:1"),
	}
	if got := runningOf(t, ns); !slices.Equal(got, want) {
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
	app := unique("page")
	pod(t, app, app+"-web-1", app, container{name: "web", image: "example.test/web:1", state: running})
	pod(t, app+"-system", app+"-dns-1", "", container{name: "dns", image: "example.test/dns:1", state: running})
	o := backend(t)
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
	req, err := http.NewRequest(http.MethodGet, base+"/console/", nil)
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
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200:\n%s", res.StatusCode, body)
	}
	for _, want := range []string{
		">" + refOf(app).String() + "</th>", ">web</a></td><td>" + app + "-web-1</td><td>example.test/web:1</td></tr>",
		">System</th>", ">dns</a></td><td>" + app + "-dns-1</td><td>example.test/dns:1</td></tr>",
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("the page lacks %s:\n%s", want, body)
		}
	}
}

func TestEnvironmentsListsLabelledNamespacesInOrderIncludingEmptyOnes(t *testing.T) {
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
	create(projB+"-prod", map[string]string{"moostack.dev/project": projB, "moostack.dev/environment": "prod"})
	create(projA+"-staging", map[string]string{"moostack.dev/project": projA, "moostack.dev/environment": "staging"})
	create(projA+"-preview", map[string]string{"moostack.dev/project": projA, "moostack.dev/environment": "preview"})
	create(prefix+"-unlabelled", nil)
	create(prefix+"-only-proj", map[string]string{"moostack.dev/project": projA})
	create(prefix+"-only-env", map[string]string{"moostack.dev/environment": "orphan"})
	create(prefix+"-mismatch", map[string]string{"moostack.dev/project": projA, "moostack.dev/environment": "wrong"})
	create("kube-"+prefix, map[string]string{"moostack.dev/project": "kube", "moostack.dev/environment": prefix})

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
	if _, err := unread.Environments(ctx); err == nil || !strings.Contains(err.Error(), "listing the environments:") {
		t.Errorf("Environments on API failure: %v, want error wrapping listing the environments", err)
	}
	if _, err := k3s.Through(nil, k3s.Cluster{}).Environments(ctx); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Errorf("Environments without a host: %v", err)
	}
}
