package k3s_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
