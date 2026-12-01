package k3s_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

// items is what a deploy told of the items of a step, as the lines a
// pipe gets: "web: 0 of 1 running: starting", with (done) or (failed)
// after the state of an item that ended so.
type items struct {
	step orchestrator.Step
	mu   sync.Mutex
	// lines has a line for each change of an item, and read is how many
	// of them next has passed.
	lines []string
	last  map[string]string
	read  int
	// early are the items told before their step.
	early   []string
	started bool
}

func (r *items) tell(p orchestrator.Progress) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.Step != r.step {
		return
	}
	if p.Item == "" {
		r.started = true
		return
	}
	line := p.Item + ": " + p.State
	switch p.Outcome {
	case orchestrator.Done:
		line += " (done)"
	case orchestrator.Failed:
		line += " (failed)"
	}
	if !r.started {
		r.early = append(r.early, line)
	}
	if r.last == nil {
		r.last = map[string]string{}
	}
	if r.last[p.Item] != line {
		r.last[p.Item] = line
		r.lines = append(r.lines, line)
	}
}

// next waits until each of lines is told after those next passed
// before, in whatever order, and passes them.
func (r *items) next(t *testing.T, lines ...string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		r.mu.Lock()
		rest := r.lines[r.read:]
		last := -1
		for _, line := range lines {
			at := slices.Index(rest, line)
			if at < 0 {
				last = -1
				break
			}
			last = max(last, at)
		}
		if last >= 0 {
			r.read += last + 1
		}
		all := slices.Clone(r.lines)
		r.mu.Unlock()
		if last >= 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the deploy told\n  %s\nwant, after the first %d of them,\n  %s", strings.Join(all, "\n  "), r.read, strings.Join(lines, "\n  "))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (r *items) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.lines)
}

// watched starts a deploy of app that has d, and returns what it tells
// of its wait for the app and where its error goes.
func watched(t *testing.T, b *k3s.Backend, app model.App, d time.Duration) (*items, <-chan error) {
	t.Helper()
	cleared(t, app.Name)
	r := &items{step: orchestrator.WaitingForReady}
	done := make(chan error, 1)
	go func() { done <- b.Deploy(within(t, d), app, r.tell) }()
	return r, done
}

// replicas makes the pods of namespace what make makes of each, as they
// come and until the function returned is called or the test ends.
func replicas(t *testing.T, namespace string, make func(p *corev1.Pod)) (stop func()) {
	return keep(t, func(ctx context.Context) error {
		return setPods(ctx, namespace, "", func(p *corev1.Pod) bool {
			if p.DeletionTimestamp != nil {
				return false
			}
			before := p.Status.DeepCopy()
			make(p)
			return !reflect.DeepEqual(before, &p.Status)
		})
	})
}

// waits makes a pod's containers wait for the reason, its init
// containers too.
func waits(reason string) func(p *corev1.Pod) {
	return func(p *corev1.Pod) {
		waiting := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: "the registry said \x1b[2J no"}}
		p.Status = corev1.PodStatus{Phase: corev1.PodPending}
		for _, c := range p.Spec.InitContainers {
			p.Status.InitContainerStatuses = append(p.Status.InitContainerStatuses, corev1.ContainerStatus{Name: c.Name, State: waiting})
		}
		for _, c := range p.Spec.Containers {
			p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: c.Name, State: waiting})
		}
	}
}

// started makes a pod's containers run and not be ready, its init
// containers having ended.
func started(p *corev1.Pod) {
	p.Status = corev1.PodStatus{Phase: corev1.PodRunning}
	for _, c := range p.Spec.InitContainers {
		p.Status.InitContainerStatuses = append(p.Status.InitContainerStatuses, corev1.ContainerStatus{Name: c.Name, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Completed"}}})
	}
	for _, c := range p.Spec.Containers {
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: c.Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: p.CreationTimestamp}}})
	}
}

// event tells of each pod of namespace, once it has one, an event with
// the reason, at at.
func event(t *testing.T, namespace, reason string, at time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var pods *corev1.PodList
	err := retry(ctx, func() (err error) {
		if pods, err = admin.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{}); err == nil && len(pods.Items) == 0 {
			err = errors.New("the namespace has no pods yet")
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pods.Items {
		e := &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{GenerateName: p.Name + ".", Namespace: namespace},
			InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: p.Name, Namespace: namespace, UID: p.UID},
			Reason:         reason, Message: reason + " image", Type: "Normal",
			FirstTimestamp: metav1.NewTime(at), LastTimestamp: metav1.NewTime(at),
		}
		if _, err := admin.CoreV1().Events(namespace).Create(ctx, e, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

// web is an app of the one container web, named name, with as many
// replicas.
func web(name string, replicas int) model.App {
	return model.App{Name: name, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: replicas}}}
}

// runs ends a watched deploy: its pods run, it tells web as done with
// its replicas and returns.
func runs(t *testing.T, r *items, done <-chan error, name string, replicas int) {
	t.Helper()
	stop := kubelet(t, name)
	defer stop()
	r.next(t, fmt.Sprintf("web: %[1]d of %[1]d running (done)", replicas))
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	if len(r.early) > 0 {
		t.Errorf("the deploy told %q before it told the step", r.early)
	}
}

func TestADeployTellsEachContainerByItsNameAsStartingAndAsDoneOnceItRuns(t *testing.T) {
	name := unique("starting")
	app := shop(name)
	r, done := watched(t, deployer(t), app, time.Minute)
	r.next(t, "web: 0 of 2 running: starting", "worker: 0 of 1 running: starting")
	stop := replicas(t, name, waits("ContainerCreating"))
	time.Sleep(3 * time.Second)
	stop()
	kubelet(t, name)
	r.next(t, "web: 2 of 2 running (done)", "worker: 1 of 1 running (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	for _, line := range r.all() {
		if !slices.Contains([]string{"web: 0 of 2 running: starting", "web: 1 of 2 running: starting", "web: 2 of 2 running", "worker: 0 of 1 running: starting", "worker: 1 of 1 running", "web: 2 of 2 running (done)", "worker: 1 of 1 running (done)"}, line) {
			t.Errorf("the deploy told %q, of containers that were created and then ran", line)
		}
	}
}

func TestADeployTellsAContainerWhoseImageIsPulledAsPullingUntilItIsPulled(t *testing.T) {
	name := unique("pulling")
	r, done := watched(t, deployer(t), web(name, 1), time.Minute)
	r.next(t, "web: 0 of 1 running: starting")
	replicas(t, name, waits("ContainerCreating"))
	now := time.Now()
	event(t, name, "Pulling", now.Add(-time.Second))
	r.next(t, "web: 0 of 1 running: pulling the image")
	event(t, name, "Pulled", now)
	event(t, name, "Created", now.Add(time.Second))
	r.next(t, "web: 0 of 1 running: starting")
	runs(t, r, done, name, 1)
}

func TestADeployTellsAContainerWhoseImageCantBePulledWhateverTheRegistrySaid(t *testing.T) {
	name := unique("unpulled")
	r, done := watched(t, deployer(t), web(name, 1), time.Minute)
	r.next(t, "web: 0 of 1 running: starting")
	for _, reason := range []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName"} {
		stop := replicas(t, name, waits(reason))
		r.next(t, "web: 0 of 1 running: can't pull the image")
		stop()
		stop = replicas(t, name, waits("ContainerCreating"))
		r.next(t, "web: 0 of 1 running: starting")
		stop()
	}
	for _, line := range r.all() {
		if strings.ContainsAny(line, "\x1b") || strings.Contains(line, "registry") {
			t.Errorf("the deploy told %q, with what the registry said", line)
		}
	}
	runs(t, r, done, name, 1)
}

func TestADeployTellsAContainerWhosePreStartCommandRuns(t *testing.T) {
	name := unique("prestart")
	app := web(name, 1)
	app.Containers[0].PreStart = &model.Command{Command: []string{"migrate"}}
	r, done := watched(t, deployer(t), app, time.Minute)
	stop := replicas(t, name, func(p *corev1.Pod) {
		waits("PodInitializing")(p)
		p.Status.InitContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: p.CreationTimestamp}}
	})
	r.next(t, "web: 0 of 1 running: running pre_start")
	stop()
	stop = replicas(t, name, func(p *corev1.Pod) {
		waits("PodInitializing")(p)
		p.Status.InitContainerStatuses[0].State = corev1.ContainerState{}
		p.Status.InitContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2}}
		p.Status.InitContainerStatuses[0].RestartCount = 2
	})
	r.next(t, "web: 0 of 1 running: exited with code 2, restarted 2 times")
	stop()
	stop = replicas(t, name, started)
	r.next(t, "web: 0 of 1 running: waiting for its health check")
	stop()
	runs(t, r, done, name, 1)
}

func TestADeployTellsAContainerThatStartedAndIsntReadyAsWaitingForItsHealthCheck(t *testing.T) {
	name := unique("unhealthy")
	r, done := watched(t, deployer(t), web(name, 2), time.Minute)
	stop := replicas(t, name, started)
	r.next(t, "web: 0 of 2 running: waiting for its health check")
	stop()
	// One replica gets ready, and the other can't pull its image: the
	// state is of the one that is behind.
	first := ""
	stop = replicas(t, name, func(p *corev1.Pod) {
		if first == "" {
			first = p.Name
		}
		if p.Name == first {
			isReady(p)
			return
		}
		waits("ImagePullBackOff")(p)
	})
	r.next(t, "web: 1 of 2 running: can't pull the image")
	stop()
	runs(t, r, done, name, 2)
}

func TestADeployTellsAContainerThatExitsWithItsCodeAndHowOftenItWasRestarted(t *testing.T) {
	name := unique("exits")
	r, done := watched(t, deployer(t), web(name, 1), time.Minute)
	ended := func(code int32) corev1.ContainerState {
		return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Reason: "Error"}}
	}
	for _, c := range []struct {
		make func(s *corev1.ContainerStatus)
		want string
	}{
		{func(s *corev1.ContainerStatus) { s.State = ended(1) }, "exited with code 1, restarted 0 times"},
		{func(s *corev1.ContainerStatus) {
			s.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
			s.LastTerminationState, s.RestartCount = ended(137), 1
		}, "exited with code 137, restarted once"},
		{func(s *corev1.ContainerStatus) { s.LastTerminationState, s.RestartCount = ended(3), 4 }, "exited with code 3, restarted 4 times"},
	} {
		stop := replicas(t, name, func(p *corev1.Pod) {
			started(p)
			c.make(&p.Status.ContainerStatuses[0])
		})
		r.next(t, "web: 0 of 1 running: "+c.want)
		stop()
	}
	runs(t, r, done, name, 1)
}

func TestADeployOfAChangedContainerCountsTheReplicasOfTheChangeAndNotThoseOfBefore(t *testing.T) {
	name := unique("rolled")
	b := deployer(t)
	app := web(name, 2)
	r, done := watched(t, b, app, time.Minute)
	runs(t, r, done, name, 2)
	// The two replicas of before stay ready beside the one of the change.
	stop := replicas(t, name, func(p *corev1.Pod) {
		if p.Spec.Containers[0].Image == "example.test/web:2" {
			started(p)
			return
		}
		isReady(p)
	})
	app.Containers[0].Image = "example.test/web:2"
	r, done = watched(t, b, app, time.Minute)
	r.next(t, "web: 0 of 2 running: waiting for its health check")
	stop()
	runs(t, r, done, name, 2)
}

func TestADeployOfAReplacedContainerTellsTheReplicasOfBeforeThatStillStop(t *testing.T) {
	name := unique("replaced")
	b := deployer(t)
	app := web(name, 1)
	app.Containers[0].Volumes = []model.Volume{{Name: "data", Path: "/data"}}
	r, done := watched(t, b, app, time.Minute)
	runs(t, r, done, name, 1)
	ctx := context.Background()
	pods, err := admin.CoreV1().Pods(name).List(ctx, metav1.ListOptions{})
	if err != nil || len(pods.Items) != 1 {
		t.Fatalf("the app has %d pods, %v, want its one", len(pods.Items), err)
	}
	// The replica of before stays until its finalizer is taken.
	held := func(finalizers string) {
		patch := []byte(`{"metadata":{"finalizers":` + finalizers + `}}`)
		if _, err := admin.CoreV1().Pods(name).Patch(ctx, pods.Items[0].Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			t.Error(err)
		}
	}
	held(`["example.test/stopping"]`)
	release := sync.OnceFunc(func() { held("null") })
	t.Cleanup(release)
	app.Containers[0].Image = "example.test/web:2"
	r, done = watched(t, b, app, time.Minute)
	r.next(t, "web: 0 of 1 running: stopping 1 of before")
	release()
	runs(t, r, done, name, 1)
}

func TestADeployOfAChartTellsItAsInstallingAndThenAsInstalled(t *testing.T) {
	name := unique("charted")
	b := deployer(t)
	app := chartOf(t, name, "one")
	r, done := watched(t, b, app, time.Minute)
	r.next(t, "chart: installing")
	helm(t, name, corev1.PodSucceeded)
	r.next(t, "chart: installed (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	if got, want := r.all(), []string{"chart: installing", "chart: installed (done)"}; !slices.Equal(got, want) {
		t.Errorf("the deploy told %q, want %q", got, want)
	}

	// The unchanged chart isn't installed again.
	r, done = watched(t, b, app, time.Minute)
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy of the unchanged chart: %v", err)
	}
	if got, want := r.all(), []string{"chart: installed (done)"}; !slices.Equal(got, want) {
		t.Errorf("the deploy of the unchanged chart told %q, want %q", got, want)
	}

	slow := unique("uncharted")
	r, done = watched(t, b, chartOf(t, slow, "one"), 4*time.Second)
	if err := returned(t, done); err == nil {
		t.Fatal("a deploy whose chart is never installed succeeded")
	}
	if got, want := r.all(), []string{"chart: installing", "chart: installing (failed)"}; !slices.Equal(got, want) {
		t.Errorf("the deploy whose chart is never installed told %q, want %q", got, want)
	}
}

func TestADeployTellsAnObjectOfTheAppsOwnByItsKindAndNameAndAsFailedWhenItFails(t *testing.T) {
	name := unique("own")
	b := deployer(t)
	app := manifestsOf(t, name, deployment, statefulSet, daemonSet)
	r, done := watched(t, b, app, 6*time.Second)
	waiting := []string{"deployment/web: 0 of 2 running: starting", "statefulset/db: 0 of 2 running: starting", "daemonset/agent: 0 of 1 running: starting"}
	r.next(t, waiting...)
	if err := returned(t, done); err == nil {
		t.Fatal("a deploy whose pods never run succeeded")
	}
	var failed []string
	for _, line := range waiting {
		failed = append(failed, line+" (failed)")
	}
	if got := r.all(); !slices.Equal(got[len(got)-3:], failed) {
		t.Errorf("the deploy that failed told %q last, want %q", got[len(got)-3:], failed)
	}

	r, done = watched(t, b, app, time.Minute)
	kubelet(t, name)
	r.next(t, "deployment/web: 2 of 2 running (done)", "statefulset/db: 2 of 2 running (done)", "daemonset/agent: 1 of 1 running (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	if got := r.all(); slices.ContainsFunc(got, func(line string) bool { return strings.HasSuffix(line, "(failed)") }) {
		t.Errorf("the deploy that succeeded told %q, with an item failed", got)
	}
}

func TestADeployTellsAnObjectThatIsGoneWhileItIsWaitedForAsDone(t *testing.T) {
	name := unique("gone")
	r, done := watched(t, deployer(t), manifestsOf(t, name, deployment, statefulSet), time.Minute)
	r.next(t, "deployment/web: 0 of 2 running: starting", "statefulset/db: 0 of 2 running: starting")
	if err := admin.AppsV1().StatefulSets(name).Delete(context.Background(), "db", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	r.next(t, "statefulset/db: removed (done)")
	kubelet(t, name)
	r.next(t, "deployment/web: 2 of 2 running (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
}

// unready are a Deployment and a DaemonSet none of whose pods get ready.
const unready = `
apiVersion: apps/v1
kind: Deployment
metadata: {name: unready-webhook, namespace: cert-manager}
spec:
  selector: {matchLabels: {app: unready-webhook}}
  template:
    metadata: {labels: {app: unready-webhook}}
    spec: {containers: [{name: webhook, image: example.test/webhook}]}
---
apiVersion: apps/v1
kind: DaemonSet
metadata: {name: unready-traefik, namespace: kube-system}
spec:
  selector: {matchLabels: {app: unready-traefik}}
  template:
    metadata: {labels: {app: unready-traefik}}
    spec: {containers: [{name: traefik, image: example.test/traefik}]}
`

func TestADeployTellsTheClustersOwnServicesWithTheirStatesUntilTheyAreReady(t *testing.T) {
	ctx := context.Background()
	if err := create(ctx, unready); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.AppsV1().Deployments("cert-manager").Delete(ctx, "unready-webhook", metav1.DeleteOptions{})
		admin.AppsV1().DaemonSets("kube-system").Delete(ctx, "unready-traefik", metav1.DeleteOptions{})
	})
	// seen is a backend that reads the cluster with what rewrite makes
	// of each request.
	seen := func(rewrite func(r *http.Request)) *k3s.Backend {
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				rewrite(r)
				return rt.RoundTrip(r)
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	renamed := func(r *http.Request, from, to string) {
		r.URL.Path = strings.Replace(r.URL.Path, from, to, 1)
	}
	noPorts := func(r *http.Request) {
		if r.URL.Query().Get("labelSelector") == "svccontroller.k3s.cattle.io/svcname=traefik" {
			q := r.URL.Query()
			q.Set("labelSelector", "svccontroller.k3s.cattle.io/svcname=none")
			r.URL.RawQuery = q.Encode()
		}
	}
	for state, c := range map[string]struct {
		rewrite func(r *http.Request)
		want    []string
	}{
		"the cluster has none of them": {
			func(r *http.Request) {
				for _, own := range []string{"/clusterissuers/", "/namespaces/cert-manager/", "/namespaces/kube-system/daemonsets/"} {
					renamed(r, own, own+"no-")
				}
				noPorts(r)
			},
			[]string{"cert-manager: installing", "Traefik: installing", "certificate issuer: waiting for cert-manager"},
		},
		"none of their replicas run": {
			func(r *http.Request) {
				renamed(r, "/deployments/cert-manager-webhook", "/deployments/unready-webhook")
				renamed(r, "/daemonsets/traefik", "/daemonsets/unready-traefik")
			},
			[]string{"cert-manager: 0 of 1 running", "Traefik: 0 of 1 running", "certificate issuer: ready (done)"},
		},
		"Traefik has no ports": {
			noPorts,
			[]string{"cert-manager: 1 of 1 running (done)", "Traefik: 1 of 1 running: waiting for its ports", "certificate issuer: ready (done)"},
		},
	} {
		name := unique("early")
		r := &items{step: orchestrator.WaitingForCluster}
		err := seen(c.rewrite).Deploy(within(t, 3*time.Second), shop(name), r.tell)
		if err == nil || !strings.HasPrefix(err.Error(), "the cluster isn't ready for apps: ") {
			t.Errorf("Deploy when %s: %v, want the cluster not ready for apps", state, err)
		}
		want := slices.Clone(c.want)
		for _, line := range c.want {
			if !strings.HasSuffix(line, " (done)") {
				want = append(want, line+" (failed)")
			}
		}
		if got := r.all(); !slices.Equal(got, want) || len(r.early) > 0 {
			t.Errorf("when %s the deploy told\n%q, want\n%q, and before the step %q", state, got, want, r.early)
		}
		absent(t, name)
	}

	// The services get ready while they are waited for.
	issuers := objects.Resource(clusterIssuers)
	if err := issuers.Delete(ctx, "moostack", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	restore := sync.OnceFunc(func() {
		if _, err := issuers.Create(ctx, theIssuer(), metav1.CreateOptions{}); err != nil {
			t.Errorf("restoring the issuer: %v", err)
		}
	})
	t.Cleanup(restore)
	name := unique("late")
	cleared(t, name)
	kubelet(t, name)
	r := &items{step: orchestrator.WaitingForCluster}
	done := make(chan error, 1)
	go func() { done <- deployer(t).Deploy(within(t, time.Minute), shop(name), r.tell) }()
	r.next(t, "cert-manager: 1 of 1 running (done)", "Traefik: 1 of 1 running (done)", "certificate issuer: waiting for cert-manager")
	restore()
	r.next(t, "certificate issuer: ready (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
}

func TestAPollOfAnAppOf50ContainersReadsTheClusterInUnderASecondOverALinkOf40Milliseconds(t *testing.T) {
	name := unique("fifty")
	cleared(t, name)
	app := model.App{Name: name}
	for i := range 50 {
		app.Containers = append(app.Containers, model.Container{Name: fmt.Sprintf("c%02d", i), Image: "example.test/web:1", Replicas: 2})
	}
	// requests are the times of the reads of the app's namespace made
	// once the deploy waits for the app.
	var mu sync.Mutex
	var requests []time.Time
	waiting := false
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			slow := waiting
			if slow {
				requests = append(requests, time.Now())
			}
			mu.Unlock()
			if slow {
				time.Sleep(40 * time.Millisecond)
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	stop := replicas(t, name, waits("ContainerCreating"))
	polls := 0
	err = b.Deploy(within(t, 90*time.Second), app, func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		if p.Step != orchestrator.WaitingForReady {
			return
		}
		waiting = true
		if p.Item == "c49" {
			if polls++; polls == 5 {
				stop()
				kubelet(t, name)
			}
		}
	})
	if err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	// A poll is the requests that follow one another within half a
	// second.
	var longest time.Duration
	most, start, count := 0, time.Time{}, 0
	for i, at := range requests {
		if i == 0 || at.Sub(requests[i-1]) > 500*time.Millisecond {
			start, count = at, 0
		}
		count++
		longest, most = max(longest, at.Sub(start)+40*time.Millisecond), max(most, count)
	}
	if polls < 5 || longest >= time.Second {
		t.Errorf("of %d polls the longest read the cluster for %s, in %d requests at most, want under a second", polls, longest, most)
	}
}

func TestADeployWhoseReadsOfReplicasFailStillReturnsOnceTheAppRuns(t *testing.T) {
	name := unique("unread")
	var mu sync.Mutex
	failed := map[string]int{}
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			for _, kind := range []string{"pods", "replicasets", "events"} {
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/"+name+"/"+kind) {
					mu.Lock()
					failed[kind]++
					fail := failed[kind]%2 == 1
					mu.Unlock()
					if fail {
						return nil, fmt.Errorf("the API doesn't answer for %s", kind)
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
	r, done := watched(t, b, web(name, 2), time.Minute)
	stop := replicas(t, name, waits("ContainerCreating"))
	r.next(t, "web: 0 of 2 running: starting")
	// Each kind is read until a read of it failed and one answered.
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(100 * time.Millisecond) {
		mu.Lock()
		read := failed["pods"] >= 2 && failed["replicasets"] >= 2 && failed["events"] >= 2
		reads := fmt.Sprint(failed)
		mu.Unlock()
		if read {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after a minute the deploy read the app's pods, ReplicaSets and events %s times, want each twice", reads)
		}
	}
	blocked(t, done, time.Second, "with none of its pods ready")
	stop()
	runs(t, r, done, name, 2)
	for _, line := range r.all() {
		if strings.Contains(line, "removed") {
			t.Errorf("the deploy told %q, of a container that was there all along", line)
		}
	}
}

// hostCertificate is the Certificate called name of the app called app,
// for host, issued or not.
func hostCertificate(app, name, host string, issued bool) *unstructured.Unstructured {
	c := certificate(app, "False", "Issuing certificate as Secret does not exist")
	if issued {
		c = certificate(app, "True", "Certificate is up to date and has not expired")
	}
	c.SetName(name)
	c.Object["spec"] = map[string]any{"dnsNames": []any{host}}
	return c
}

// issue makes the Certificate called name of the app called app, for
// host, an issued one.
func issue(t *testing.T, app, name, host string) {
	t.Helper()
	certs := objects.Resource(certificates).Namespace(app)
	current, err := certs.Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	issued := hostCertificate(app, name, host, true)
	issued.SetResourceVersion(current.GetResourceVersion())
	if _, err := certs.Update(context.Background(), issued, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// challenge is a Challenge of the app called app for host, presented or
// not.
func challenge(app, host string, presented bool) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "acme.cert-manager.io/v1", "kind": "Challenge",
		"metadata": map[string]any{"name": "challenge-" + strings.ReplaceAll(host, ".", "-"), "namespace": app},
		"spec":     map[string]any{"dnsName": host},
		"status":   map[string]any{"presented": presented, "state": "pending"},
	}}
}

func TestCertificateTellsEachHostAsFarAsItsCertificateIsAndOneThatNeverComesKeepsNoOtherFromBeingIssued(t *testing.T) {
	ctx := context.Background()
	name := unique("hosts")
	b := deployer(t)
	deploy(t, b, asking(name, "c1.example.test"))
	api, own, web := name+"-api.c1.example.test", name+".example.test", name+"-web.c1.example.test"
	r := &items{step: orchestrator.WaitingForCertificates}
	done := make(chan error, 1)
	go func() { done <- b.Certificate(within(t, 40*time.Second), name, []string{api, own, web}, r.tell) }()
	r.next(t, api+": not requested yet", own+": not requested yet", web+": not requested yet")

	certs := objects.Resource(certificates).Namespace(name)
	for secret, host := range map[string]string{"web-tls": own, "web.default-host-tls": web} {
		if _, err := certs.Create(ctx, hostCertificate(name, secret, host, false), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	r.next(t, own+": requested", web+": requested")

	challenges := objects.Resource(challenges).Namespace(name)
	for host, presented := range map[string]bool{own: true, web: false} {
		if _, err := challenges.Create(ctx, challenge(name, host, presented), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	r.next(t, own+": waiting for the challenge")

	// The Challenge goes before the Certificate is ready.
	if err := challenges.Delete(ctx, challenge(name, own, true).GetName(), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	blocked(t, done, 3*time.Second, "with no certificate issued")
	issue(t, name, "web-tls", own)
	r.next(t, own+": issued (done)")
	issue(t, name, "web.default-host-tls", web)
	r.next(t, web+": issued (done)")

	err := returned(t, done)
	var none *orchestrator.NoCertificateError
	if want := map[string]string{api: "it isn't asked for yet"}; !errors.As(err, &none) || !maps.Equal(none.Why, want) {
		t.Errorf("Certificate: %v, want a NoCertificateError of %q", err, want)
	}
	want := []string{
		api + ": not requested yet", own + ": not requested yet", web + ": not requested yet",
		own + ": requested", web + ": requested",
		own + ": waiting for the challenge",
		own + ": issued (done)",
		web + ": issued (done)",
		api + ": not requested yet (failed)",
	}
	if got := r.all(); !slices.Equal(got, want) {
		t.Errorf("Certificate told\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
	if len(r.early) != 0 {
		t.Errorf("Certificate told %q before its step", r.early)
	}
}

func TestCertificateOfHostsThatAreIssuedAlreadyTellsEachAsIssuedAtOnce(t *testing.T) {
	ctx := context.Background()
	name := unique("issued")
	b := deployer(t)
	deploy(t, b, asking(name, "c1.example.test"))
	own, web := name+".example.test", name+"-web.c1.example.test"
	certs := objects.Resource(certificates).Namespace(name)
	for secret, host := range map[string]string{"web-tls": own, "web.default-host-tls": web} {
		if _, err := certs.Create(ctx, hostCertificate(name, secret, host, true), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	r := &items{step: orchestrator.WaitingForCertificates}
	started := time.Now()
	if err := b.Certificate(within(t, time.Minute), name, []string{own, web}, r.tell); err != nil {
		t.Fatalf("Certificate: %v", err)
	}
	if took := time.Since(started); took > 900*time.Millisecond {
		t.Errorf("Certificate of two issued hosts took %s, want it back at its first poll", took)
	}
	if got, want := r.all(), []string{own + ": issued (done)", web + ": issued (done)"}; !slices.Equal(got, want) {
		t.Errorf("Certificate told %q, want %q", got, want)
	}
}

// unanswered is a backend whose reads of the kind called resource in
// the namespace called namespace fail while failing is set, and how
// many of them it made in all.
func unanswered(t *testing.T, namespace, resource string, failing *atomic.Bool) (*k3s.Backend, *atomic.Int32) {
	t.Helper()
	var reads atomic.Int32
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/"+namespace+"/"+resource) {
				reads.Add(1)
				if failing.Load() {
					return nil, fmt.Errorf("the API doesn't answer for %s", resource)
				}
			}
			return rt.RoundTrip(r)
		})
	})
	b, err := k3s.New(config)
	if err != nil {
		t.Fatal(err)
	}
	return b, &reads
}

func TestCertificateWhoseReadsOfTheChallengesFailStillReturnsOnceTheHostIsIssued(t *testing.T) {
	ctx := context.Background()
	name := unique("nochallenge")
	deploy(t, deployer(t), shop(name))
	host := name + ".example.test"
	if _, err := objects.Resource(certificates).Namespace(name).Create(ctx, hostCertificate(name, "web-tls", host, false), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.Resource(challenges).Namespace(name).Create(ctx, challenge(name, host, true), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var failing atomic.Bool
	b, reads := unanswered(t, name, "challenges", &failing)
	r := &items{step: orchestrator.WaitingForCertificates}
	done := make(chan error, 1)
	go func() { done <- b.Certificate(within(t, time.Minute), name, []string{host}, r.tell) }()
	r.next(t, host+": waiting for the challenge")
	failing.Store(true)
	for from := reads.Load(); reads.Load() < from+2; time.Sleep(50 * time.Millisecond) {
	}
	blocked(t, done, time.Second, "with the certificate not issued")
	issue(t, name, "web-tls", host)
	if err := returned(t, done); err != nil {
		t.Errorf("Certificate once it is issued: %v", err)
	}
	if got, want := r.all(), []string{host + ": waiting for the challenge", host + ": issued (done)"}; !slices.Equal(got, want) {
		t.Errorf("Certificate told %q, want %q", got, want)
	}
}

func TestCertificateWhoseReadOfTheChallengesHangsTellsAnIssuedHostWithinSeconds(t *testing.T) {
	name := unique("hungchallenge")
	deploy(t, deployer(t), shop(name))
	host := name + ".example.test"
	if _, err := objects.Resource(certificates).Namespace(name).Create(context.Background(), hostCertificate(name, "web-tls", host, true), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/namespaces/"+name+"/challenges") {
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
	started := time.Now()
	if err := b.Certificate(within(t, 30*time.Second), name, []string{host}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Certificate: %v", err)
	}
	if took := time.Since(started); took > 3*time.Second {
		t.Errorf("Certificate of an issued host took %s with the Challenges unread, want the second their read has", took)
	}
}

func TestCertificateOfNoHostsWhoseReadFailsFailsWithThat(t *testing.T) {
	name := unique("nohosts")
	deploy(t, deployer(t), shop(name))
	var failing atomic.Bool
	failing.Store(true)
	b, _ := unanswered(t, name, "ingresses", &failing)
	err := b.Certificate(within(t, time.Minute), name, nil, func(orchestrator.Progress) {})
	if err == nil || !strings.Contains(err.Error(), "the API doesn't answer for ingresses") {
		t.Errorf("Certificate of no hosts: %v, want the read's error", err)
	}
	if err := deployer(t).Certificate(within(t, time.Minute), name, nil, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Certificate of no hosts: %v", err)
	}
}

func TestCertificateWhoseReadOfTheCertificatesFailsGivesUpOnEachHostWithThat(t *testing.T) {
	name := unique("unreadcert")
	deploy(t, deployer(t), asking(name, "c1.example.test"))
	own, web := name+".example.test", name+"-web.c1.example.test"
	for _, resource := range []string{"certificates", "ingresses"} {
		var failing atomic.Bool
		failing.Store(true)
		b, _ := unanswered(t, name, resource, &failing)
		r := &items{step: orchestrator.WaitingForCertificates}
		err := b.Certificate(within(t, time.Minute), name, []string{own, web}, r.tell)
		var none *orchestrator.NoCertificateError
		if !errors.As(err, &none) || len(none.Why) != 2 {
			t.Fatalf("Certificate with the %s unread: %v, want a NoCertificateError of both hosts", resource, err)
		}
		for _, host := range []string{own, web} {
			if want := "the API doesn't answer for " + resource; !strings.Contains(none.Why[host], want) {
				t.Errorf("with the %s unread %s has no certificate for %q, want %q in it", resource, host, none.Why[host], want)
			}
		}
		if !r.started || len(r.all()) != 0 {
			t.Errorf("with the %s unread Certificate told %q, and its step: %t; want the step alone", resource, r.all(), r.started)
		}
	}
}

func TestCertificateWhoseReadFailsOnceAHostIsIssuedGivesUpOnTheOtherAlone(t *testing.T) {
	ctx := context.Background()
	name := unique("laterunread")
	deploy(t, deployer(t), asking(name, "c1.example.test"))
	own, web := name+".example.test", name+"-web.c1.example.test"
	certs := objects.Resource(certificates).Namespace(name)
	for secret, host := range map[string]string{"web-tls": own, "web.default-host-tls": web} {
		if _, err := certs.Create(ctx, hostCertificate(name, secret, host, host == own), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	var failing atomic.Bool
	b, _ := unanswered(t, name, "certificates", &failing)
	r := &items{step: orchestrator.WaitingForCertificates}
	done := make(chan error, 1)
	go func() { done <- b.Certificate(within(t, time.Minute), name, []string{own, web}, r.tell) }()
	r.next(t, own+": issued (done)", web+": requested")
	failing.Store(true)
	err := returned(t, done)
	var none *orchestrator.NoCertificateError
	if !errors.As(err, &none) || len(none.Why) != 1 || !strings.Contains(none.Why[web], "the API doesn't answer for certificates") {
		t.Errorf("Certificate: %v, want a NoCertificateError of %s alone, for the read that failed", err, web)
	}
	if got, want := r.all(), []string{own + ": issued (done)", web + ": requested", web + ": requested (failed)"}; !slices.Equal(got, want) {
		t.Errorf("Certificate told %q, want %q", got, want)
	}
}

func TestCertificateInterruptedWhileItWaitsTellsEachHostNotIssuedAsFailedAndFailsWithTheCause(t *testing.T) {
	name := unique("cutwait")
	b := deployer(t)
	deploy(t, b, asking(name, "c1.example.test"))
	own, web := name+".example.test", name+"-web.c1.example.test"
	if _, err := objects.Resource(certificates).Namespace(name).Create(context.Background(), hostCertificate(name, "web-tls", own, true), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	r := &items{step: orchestrator.WaitingForCertificates}
	done := make(chan error, 1)
	go func() { done <- b.Certificate(ctx, name, []string{own, web}, r.tell) }()
	r.next(t, own+": issued (done)", web+": not requested yet")
	cancel(cause)
	if err := returned(t, done); err == nil || err.Error() != cause.Error() {
		t.Errorf("Certificate: %v, want the context's cause alone", err)
	}
	if got, want := r.all(), []string{own + ": issued (done)", web + ": not requested yet", web + ": not requested yet (failed)"}; !slices.Equal(got, want) {
		t.Errorf("Certificate told %q, want %q", got, want)
	}
}

func TestAPollOfTheCertificatesOf50HostsReadsTheClusterAsOftenAsOfOne(t *testing.T) {
	name := unique("fiftyhosts")
	deploy(t, deployer(t), shop(name))
	// reads counts the reads of the app's namespace by a wait for the
	// certificates of count hosts, and polls the polls it made.
	reads := func(count int) (reads, polls int) {
		var requests atomic.Int32
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				if strings.Contains(r.URL.Path, "/namespaces/"+name+"/") {
					requests.Add(1)
				}
				return rt.RoundTrip(r)
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		var hosts []string
		for i := range count {
			hosts = append(hosts, fmt.Sprintf("h%02d.%s.example.test", i, name))
		}
		err = b.Certificate(within(t, 3500*time.Millisecond), name, hosts, func(p orchestrator.Progress) {
			if p.Item == hosts[0] && p.Outcome == orchestrator.Waiting {
				polls++
			}
		})
		var none *orchestrator.NoCertificateError
		if !errors.As(err, &none) || len(none.Why) != count {
			t.Fatalf("Certificate of %d hosts no Ingress has: %v, want a NoCertificateError of each", count, err)
		}
		return int(requests.Load()), polls
	}
	one, polls := reads(1)
	// A last poll that the time cuts off has made one to three reads.
	if polls < 3 || one < 3*polls || one > 3*polls+3 {
		t.Errorf("a wait for one host read the app's namespace %d times in %d polls, want 3 times a poll in 3 polls or more", one, polls)
	}
	if fifty, polls := reads(50); polls < 3 || fifty < 3*polls || fifty > 3*polls+3 {
		t.Errorf("a wait for 50 hosts read the app's namespace %d times in %d polls, want 3 times a poll in 3 polls or more", fifty, polls)
	}
}

// removing starts a removal of the app that has d, and returns what it
// tells of its items and where its error goes.
func removing(t *testing.T, b *k3s.Backend, app string, d time.Duration) (*items, <-chan error) {
	t.Helper()
	r := &items{step: orchestrator.Removing}
	done := make(chan error, 1)
	go func() { done <- b.Remove(within(t, d), app, r.tell) }()
	return r, done
}

// lingering makes each pod of namespace stay, though deleted, until
// the test ends or release is called with a selector of its labels.
func lingering(t *testing.T, namespace string) (release func(selector string)) {
	t.Helper()
	pods := admin.CoreV1().Pods(namespace)
	patch := func(selector, finalizers string) error {
		list, err := pods.List(context.Background(), metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			return err
		}
		for _, p := range list.Items {
			body := []byte(`{"metadata":{"finalizers":` + finalizers + `}}`)
			if _, err := pods.Patch(context.Background(), p.Name, types.MergePatchType, body, metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
		return nil
	}
	if err := patch("", `["example.test/stopping"]`); err != nil {
		t.Fatal(err)
	}
	release = func(selector string) {
		if err := patch(selector, "null"); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { patch("", "null") })
	return release
}

// endsRemoved fails the test unless a removal told each of names last
// as removed, none of them as failed, and nothing before its step.
func endsRemoved(t *testing.T, r *items, names ...string) {
	t.Helper()
	all := r.all()
	for _, name := range names {
		last := ""
		for _, line := range all {
			if strings.HasPrefix(line, name+": ") {
				last = line
			}
		}
		if last != name+": removed (done)" {
			t.Errorf("the removal told %q, want %s last as removed", all, name)
		}
	}
	if slices.ContainsFunc(all, func(line string) bool { return strings.HasSuffix(line, "(failed)") }) || len(r.early) > 0 {
		t.Errorf("the removal told %q, and %q before its step, want no item failed and none early", all, r.early)
	}
}

func TestARemovalTellsEachContainerWithItsReplicasThatStopAndAsRemovedOnceNoneIsLeft(t *testing.T) {
	name := unique("stopping")
	b := deployer(t)
	deploy(t, b, shop(name))
	release := lingering(t, name)
	r, done := removing(t, b, name, time.Minute)
	r.next(t, "web: 2 replicas stopping", "worker: 1 replica stopping")
	release("moostack.dev/container=worker")
	r.next(t, "worker: removed (done)")
	blocked(t, done, 2*time.Second, "with the replicas of web still stopping")
	pods, err := admin.CoreV1().Pods(name).List(context.Background(), metav1.ListOptions{LabelSelector: "moostack.dev/container=web"})
	if err != nil || len(pods.Items) != 2 {
		t.Fatalf("web has %d pods, %v, want its two", len(pods.Items), err)
	}
	if _, err := admin.CoreV1().Pods(name).Patch(context.Background(), pods.Items[0].Name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	r.next(t, "web: 1 replica stopping")
	release("")
	r.next(t, "web: removed (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	absent(t, name)
	endsRemoved(t, r, "web", "worker")
}

func TestARemovalTellsAnObjectOfTheAppsOwnByItsKindAndNameAndAPodOfItsOwnByItsName(t *testing.T) {
	name := unique("ownstopping")
	b := deployer(t)
	deploy(t, b, manifestsOf(t, name, deployment, statefulSet, daemonSet, "apiVersion: v1\nkind: Pod\nmetadata: {name: once}\nspec: {containers: [{name: once, image: example.test/once}]}"))
	release := lingering(t, name)
	r, done := removing(t, b, name, time.Minute)
	r.next(t, "deployment/web: 2 replicas stopping", "statefulset/db: 2 replicas stopping", "daemonset/agent: 1 replica stopping", "pod/once: 1 replica stopping")
	release("")
	r.next(t, "deployment/web: removed (done)", "statefulset/db: removed (done)", "daemonset/agent: removed (done)", "pod/once: removed (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	endsRemoved(t, r, "deployment/web", "statefulset/db", "daemonset/agent", "pod/once")
}

func TestARemovalInterruptedTellsEachItemStillStoppingAsFailedAndRunAgainTellsThemUntilTheyAreRemoved(t *testing.T) {
	name := unique("cutstopping")
	b := deployer(t)
	deploy(t, b, shop(name))
	release := lingering(t, name)
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("interrupted")
	r := &items{step: orchestrator.Removing}
	done := make(chan error, 1)
	go func() { done <- b.Remove(ctx, name, r.tell) }()
	r.next(t, "web: 2 replicas stopping", "worker: 1 replica stopping")
	cancel(cause)
	if err := returned(t, done); err == nil || err.Error() != cause.Error() {
		t.Errorf("Remove: %v, want the context's cause alone", err)
	}
	if all := r.all(); !slices.Equal(all[len(all)-2:], []string{"web: 2 replicas stopping (failed)", "worker: 1 replica stopping (failed)"}) {
		t.Errorf("the interrupted removal told %q, want each container failed last, in its state", all)
	}

	r, again := removing(t, b, name, time.Minute)
	r.next(t, "web: 2 replicas stopping", "worker: 1 replica stopping")
	blocked(t, again, 2*time.Second, "with the replicas still stopping")
	release("")
	r.next(t, "web: removed (done)", "worker: removed (done)")
	if err := returned(t, again); err != nil {
		t.Fatalf("Remove again: %v", err)
	}
	absent(t, name)
	endsRemoved(t, r, "web", "worker")
}

func TestARemovalWhoseReadsOfThePodsFailStillReturnsOnceTheAppIsGoneAndTellsNothingOfAReadThatFailed(t *testing.T) {
	name := unique("unreadstopping")
	deploy(t, deployer(t), shop(name))
	release := lingering(t, name)
	var failing atomic.Bool
	b, reads := unanswered(t, name, "pods", &failing)
	r, done := removing(t, b, name, time.Minute)
	r.next(t, "web: 2 replicas stopping", "worker: 1 replica stopping")
	failing.Store(true)
	before := reads.Load()
	release("moostack.dev/container=worker")
	for deadline := time.Now().Add(30 * time.Second); reads.Load() < before+3; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("after 30 seconds the removal read the pods %d times more, want 3", reads.Load()-before)
		}
	}
	blocked(t, done, time.Second, "with the replicas of web still stopping")
	if all := r.all(); !slices.Equal(all, []string{"web: 2 replicas stopping", "worker: 1 replica stopping"}) {
		t.Errorf("with its reads of the pods failing the removal told %q, want nothing more than before", all)
	}
	failing.Store(false)
	r.next(t, "worker: removed (done)")
	failing.Store(true)
	release("")
	if err := returned(t, done); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	absent(t, name)
	endsRemoved(t, r, "web", "worker")
}

func TestAPollOfARemovalReadsThePodsOnceForAnAppOf50ContainersAsForOne(t *testing.T) {
	// reads removes an app of count containers whose replicas stay, in
	// 15 seconds, and counts the requests of each poll that told the
	// first container, but for the first and the last.
	reads := func(count int) (requests, polls int) {
		name := unique("fiftystopping")
		app := model.App{Name: name}
		for i := range count {
			app.Containers = append(app.Containers, model.Container{Name: fmt.Sprintf("c%02d", i), Image: "example.test/web:1", Replicas: 1})
		}
		deploy(t, deployer(t), app)
		release := lingering(t, name)
		defer release("")
		var made atomic.Int32
		config := rest.CopyConfig(adminConfig)
		config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return roundTripper(func(r *http.Request) (*http.Response, error) {
				made.Add(1)
				return rt.RoundTrip(r)
			})
		})
		b, err := k3s.New(config)
		if err != nil {
			t.Fatal(err)
		}
		var at []int32
		err = b.Remove(within(t, 15*time.Second), name, func(p orchestrator.Progress) {
			if p.Item == "c00" && p.Outcome == orchestrator.Waiting {
				at = append(at, made.Load())
			}
		})
		if err == nil || len(at) < 3 {
			t.Fatalf("Remove of %d containers whose replicas stay: %v, after %d polls; want it to give up after 3 or more", count, err, len(at))
		}
		return int(at[len(at)-1] - at[0]), len(at) - 1
	}
	for _, count := range []int{1, 50} {
		if requests, polls := reads(count); requests != 2*polls {
			t.Errorf("a removal of %d containers made %d requests in %d polls, want 2 a poll: one of the namespace and one of its pods", count, requests, polls)
		}
	}
}

func TestARemovalThatIsntDoneInTimeTellsEachItemStillStoppingAsFailed(t *testing.T) {
	name := unique("neverstops")
	b := deployer(t)
	deploy(t, b, shop(name))
	release := lingering(t, name)
	r, done := removing(t, b, name, 15*time.Second)
	r.next(t, "web: 2 replicas stopping", "worker: 1 replica stopping")
	release("moostack.dev/container=worker")
	r.next(t, "worker: removed (done)")
	if err := returned(t, done); err == nil {
		t.Fatal("a removal whose replicas never stop succeeded")
	}
	all := r.all()
	if last := all[len(all)-1]; last != "web: 2 replicas stopping (failed)" || slices.Contains(all, "worker: removed (failed)") || slices.Contains(all, "worker: 1 replica stopping (failed)") {
		t.Errorf("the removal that failed told %q, want web alone failed, last, in its state", all)
	}
}

// charted deploys an app of a chart, called name, with helm standing
// in until the deploy has returned.
func charted(t *testing.T, b *k3s.Backend, name string) {
	t.Helper()
	cleared(t, name)
	stop := helm(t, name, corev1.PodSucceeded)
	if err := b.Deploy(within(t, 2*time.Minute), chartOf(t, name, "one"), func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	stop()
}

// chartedWithDeployment is charted, and gives the app's namespace the
// Deployment web of two replicas, which stay once deleted until release
// is called.
func chartedWithDeployment(t *testing.T, b *k3s.Backend, name string) (release func(selector string)) {
	t.Helper()
	charted(t, b, name)
	two := int32(2)
	workload := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &two,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "example.test/web"}}},
			},
		},
	}
	if _, err := admin.AppsV1().Deployments(name).Create(context.Background(), workload, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		pods, err := admin.CoreV1().Pods(name).List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(pods.Items) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 30 seconds the Deployment has %d pods, want 2", len(pods.Items))
		}
	}
	return lingering(t, name)
}

// cutAtDeletion is a backend whose deletion of the namespace called
// name fails.
func cutAtDeletion(t *testing.T, name string) *k3s.Backend {
	t.Helper()
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/"+name {
				return nil, errors.New("the connection is lost")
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

func TestARemovalOfAChartTellsItAsUninstallingAndThenAsUninstalledOrAsFailedIfItIsNeverUninstalled(t *testing.T) {
	name := unique("uncharted")
	b := deployer(t)
	charted(t, b, name)
	r, done := removing(t, b, name, time.Minute)
	r.next(t, "chart: uninstalling")
	blocked(t, done, 2*time.Second, "with the chart's uninstall not ended")
	helm(t, name, corev1.PodSucceeded)
	r.next(t, "chart: uninstalled (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if got, want := r.all(), []string{"chart: uninstalling", "chart: uninstalled (done)"}; !slices.Equal(got, want) {
		t.Errorf("the removal told %q, want %q", got, want)
	}

	slow := unique("keptchart")
	charted(t, b, slow)
	r, done = removing(t, b, slow, 4*time.Second)
	if err := returned(t, done); err == nil {
		t.Fatal("a removal whose chart is never uninstalled succeeded")
	}
	if got, want := r.all(), []string{"chart: uninstalling", "chart: uninstalling (failed)"}; !slices.Equal(got, want) {
		t.Errorf("the removal whose chart is never uninstalled told %q, want %q", got, want)
	}
}

func TestARemovalOfAChartTellsTheChartAloneWhileItIsUninstalledAndThenTheReplicasLeft(t *testing.T) {
	name := unique("chartbeside")
	b := deployer(t)
	release := chartedWithDeployment(t, b, name)
	r, done := removing(t, b, name, time.Minute)
	r.next(t, "chart: uninstalling")
	blocked(t, done, 3*time.Second, "with the chart's uninstall not ended")
	if got, want := r.all(), []string{"chart: uninstalling"}; !slices.Equal(got, want) {
		t.Errorf("with its chart not uninstalled the removal told %q, want %q", got, want)
	}
	helm(t, name, corev1.PodSucceeded)
	r.next(t, "chart: uninstalled (done)", "deployment/web: 2 replicas stopping")
	blocked(t, done, 2*time.Second, "with the replicas still stopping")
	release("")
	r.next(t, "deployment/web: removed (done)")
	if err := returned(t, done); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if got, want := r.all(), []string{"chart: uninstalling", "chart: uninstalled (done)", "deployment/web: 2 replicas stopping", "deployment/web: removed (done)"}; !slices.Equal(got, want) {
		t.Errorf("the removal told %q, want %q", got, want)
	}
}

func TestARemovalThatFailsOnceItsChartIsUninstalledFailsWhatStillStopsAndNotTheChart(t *testing.T) {
	// The deletion of the namespace fails.
	name := unique("chartthenstuck")
	b := deployer(t)
	charted(t, b, name)
	helm(t, name, corev1.PodSucceeded)
	r, done := removing(t, cutAtDeletion(t, name), name, time.Minute)
	if err := returned(t, done); err == nil || len(charts(t, name)) != 0 {
		t.Fatalf("the removal whose deletion of the namespace fails returned %v, with the HelmCharts %q left; want it to fail once the chart is gone", err, charts(t, name))
	}
	if got, want := r.all(), []string{"chart: uninstalling", "chart: uninstalled (done)"}; !slices.Equal(got, want) {
		t.Errorf("the removal that failed once its chart was uninstalled told %q, want %q", got, want)
	}

	// The replicas left don't stop in time.
	stuck := unique("chartcut")
	chartedWithDeployment(t, b, stuck)
	helm(t, stuck, corev1.PodSucceeded)
	r, done = removing(t, b, stuck, 20*time.Second)
	r.next(t, "deployment/web: 2 replicas stopping")
	if err := returned(t, done); err == nil {
		t.Fatal("a removal whose replicas never stop succeeded")
	}
	if got, want := r.all(), []string{"chart: uninstalling", "chart: uninstalled (done)", "deployment/web: 2 replicas stopping", "deployment/web: 2 replicas stopping (failed)"}; !slices.Equal(got, want) {
		t.Errorf("the removal whose replicas never stop told %q, want %q", got, want)
	}
}

func TestADeployAndARemovalNameADeploymentOfTheAppsOwnWhosePodsCarryTheContainersLabelAlike(t *testing.T) {
	const labelled = `apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web, moostack.dev/container: web}}
    spec: {containers: [{name: web, image: example.test/web}]}`
	// A Deployment whose pods carry the label with another's name.
	const other = `apiVersion: apps/v1
kind: Deployment
metadata: {name: web-admin}
spec:
  selector: {matchLabels: {app: web-admin}}
  template:
    metadata: {labels: {app: web-admin, moostack.dev/container: web}}
    spec: {containers: [{name: web, image: example.test/web}]}`
	name := unique("labelled")
	b := deployer(t)
	w, deployed := watched(t, b, manifestsOf(t, name, labelled, other), time.Minute)
	w.next(t, "web: 0 of 2 running: starting", "deployment/web-admin: 0 of 1 running: starting")
	kubelet(t, name)
	if err := returned(t, deployed); err != nil {
		t.Fatalf("Deploy: %v", err)
	}
	release := lingering(t, name)
	r, done := removing(t, b, name, time.Minute)
	r.next(t, "web: 2 replicas stopping", "deployment/web-admin: 1 replica stopping")
	release("")
	if err := returned(t, done); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	for _, line := range slices.Concat(w.all(), r.all()) {
		if !strings.HasPrefix(line, "web: ") && !strings.HasPrefix(line, "deployment/web-admin: ") {
			t.Errorf("the deploy and the removal told %q, want the Deployments as web and as deployment/web-admin alone", line)
		}
	}
}

func TestARemovalWhoseReadOfThePodsHangsReturnsWithinSecondsOfTheAppBeingGone(t *testing.T) {
	name := unique("hungstopping")
	deploy(t, deployer(t), shop(name))
	config := rest.CopyConfig(adminConfig)
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/"+name+"/pods") {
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
	started := time.Now()
	if err := b.Remove(within(t, 2*time.Minute), name, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if took := time.Since(started); took > 40*time.Second {
		t.Errorf("the removal took %s with its reads of the pods hanging, want each to give up after 5 seconds", took)
	}
	absent(t, name)
}
