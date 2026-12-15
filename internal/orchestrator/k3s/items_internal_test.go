package k3s

import (
	"context"
	"fmt"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

var (
	isRunning  = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	isCreated  = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}
	isUnpulled = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}
	always     = corev1.ContainerRestartPolicyAlways
	yes        = true
)

func hasEnded(code int32) corev1.ContainerState {
	return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code}}
}

func TestTheReasonOfAReplicaIsOfItsFirstInitContainerThatIsntThroughOrElseOfItsContainerFurthestBehind(t *testing.T) {
	t.Parallel()
	sidecar := []corev1.Container{{Name: "proxy", RestartPolicy: &always}}
	for name, c := range map[string]struct {
		spec       []corev1.Container
		inits      []corev1.ContainerStatus
		containers []corev1.ContainerStatus
		pulls      bool
		want       string
	}{
		"a pod no node has taken":                         {want: "starting"},
		"a pod no node has taken, with a pull told of it": {pulls: true, want: "starting"},
		"a container being created":                       {containers: []corev1.ContainerStatus{{State: isCreated}}, want: "starting"},
		"a container being created while an image is pulled": {
			containers: []corev1.ContainerStatus{{State: isCreated}}, pulls: true, want: "pulling the image"},
		"a container that runs and isn't ready": {containers: []corev1.ContainerStatus{{State: isRunning}}, want: "waiting for its health check"},
		"a container that ended and wasn't restarted": {
			containers: []corev1.ContainerStatus{{State: hasEnded(1)}}, want: "exited with code 1, restarted 0 times"},
		"a container that runs again after it ended": {
			containers: []corev1.ContainerStatus{{State: isRunning, LastTerminationState: hasEnded(2), RestartCount: 1}}, want: "exited with code 2, restarted once"},
		"the second container can't pull while the first isn't ready": {
			containers: []corev1.ContainerStatus{{State: isRunning}, {State: isUnpulled}}, want: "can't pull the image"},
		"the first container is ready and the second isn't": {
			containers: []corev1.ContainerStatus{{State: isRunning, Ready: true}, {State: isRunning}}, want: "waiting for its health check"},
		"every container is ready": {containers: []corev1.ContainerStatus{{State: isRunning, Ready: true}}, want: "starting"},
		"the pre-start command runs": {
			inits: []corev1.ContainerStatus{{Name: preStart, State: isRunning}}, containers: []corev1.ContainerStatus{{State: isCreated}}, want: "running pre_start"},
		"the pre-start command ended with 3": {
			inits: []corev1.ContainerStatus{{Name: preStart, State: hasEnded(3), RestartCount: 2}}, containers: []corev1.ContainerStatus{{State: isCreated}},
			want: "exited with code 3, restarted 2 times"},
		"the pre-start command ended with 0": {
			inits: []corev1.ContainerStatus{{Name: preStart, State: hasEnded(0)}}, containers: []corev1.ContainerStatus{{State: isRunning}},
			want: "waiting for its health check"},
		"an init container of another name runs": {
			inits: []corev1.ContainerStatus{{Name: "setup", State: isRunning}}, containers: []corev1.ContainerStatus{{State: isCreated}}, want: "starting"},
		"an init container that keeps running has started, and the container can't pull": {
			spec: sidecar, inits: []corev1.ContainerStatus{{Name: "proxy", State: isRunning, Started: &yes}}, containers: []corev1.ContainerStatus{{State: isUnpulled}},
			want: "can't pull the image"},
		"an init container that keeps running has started and isn't ready, and the container is": {
			spec: sidecar, inits: []corev1.ContainerStatus{{Name: "proxy", State: isRunning, Started: &yes}}, containers: []corev1.ContainerStatus{{State: isRunning, Ready: true}},
			want: "waiting for its health check"},
		"an init container that keeps running was restarted, runs and isn't ready": {
			spec: sidecar, inits: []corev1.ContainerStatus{{Name: "proxy", State: isRunning, Started: &yes, LastTerminationState: hasEnded(7), RestartCount: 3}},
			containers: []corev1.ContainerStatus{{State: isRunning, Ready: true}}, want: "exited with code 7, restarted 3 times"},
		"an init container that keeps running hasn't started": {
			spec: sidecar, inits: []corev1.ContainerStatus{{Name: "proxy", State: isRunning}}, containers: []corev1.ContainerStatus{{State: isUnpulled}},
			want: "starting"},
	} {
		p := corev1.Pod{Spec: corev1.PodSpec{InitContainers: c.spec}, Status: corev1.PodStatus{InitContainerStatuses: c.inits, ContainerStatuses: c.containers}}
		if rank, got := reason(p, c.pulls); got != c.want || rank < 0 || rank >= len(reasons) {
			t.Errorf("the reason of %s is %q, the %dth of the reasons, want %q", name, got, rank, c.want)
		}
	}
}

func behind(uid string, state corev1.ContainerState) corev1.Pod {
	return corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{State: state}}}}
}

func TestTheStateOfReplicasIsHowManyRunAndTheReasonOfTheOneFurthestBehind(t *testing.T) {
	t.Parallel()
	order := []struct {
		pod  corev1.Pod
		want string
	}{
		{behind("unhealthy", isRunning), "waiting for its health check"},
		{behind("pulling", isCreated), "pulling the image"},
		{behind("starting", isCreated), "starting"},
		{behind("exited", hasEnded(1)), "exited with code 1, restarted 0 times"},
		{behind("unpulled", isUnpulled), "can't pull the image"},
	}
	pulling := map[types.UID]bool{"pulling": true}
	var r replicas
	for _, o := range order {
		r.behind = append([]corev1.Pod{o.pod}, r.behind...)
		if got, want := r.state(5, pulling), "0 of 5 running: "+o.want; got != want {
			t.Errorf("with %d replicas behind the state is %q, want %q", len(r.behind), got, want)
		}
	}
	for want, c := range map[string]struct {
		r    replicas
		want int32
	}{
		"0 of 2 running: starting":             {replicas{}, 2},
		"1 of 2 running: starting":             {replicas{ready: 1}, 2},
		"0 of 1 running: stopping 1 of before": {replicas{before: 1}, 1},
		"2 of 2 running: stopping 3 of before": {replicas{ready: 2, before: 3}, 2},
		"2 of 2 running":                       {replicas{ready: 2}, 2},
		"1 of 1 running":                       {replicas{ready: 3}, 1},
		"0 of 0 running":                       {replicas{}, 0},
	} {
		if got := c.r.state(c.want, nil); got != want {
			t.Errorf("the state of %+v with %d wanted is %q, want %q", c.r, c.want, got, want)
		}
	}
}

func podOf(owner, name string, ready, deleted bool, phase corev1.PodPhase) corev1.Pod {
	controls := true
	p := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name), OwnerReferences: []metav1.OwnerReference{{UID: types.UID(owner), Controller: &controls}}},
		Status:     corev1.PodStatus{Phase: phase},
	}
	if ready {
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	}
	if deleted {
		now := metav1.Now()
		p.DeletionTimestamp = &now
	}
	return p
}

func names(pods []corev1.Pod) []string {
	var out []string
	for _, p := range pods {
		out = append(out, p.Name)
	}
	return out
}

func TestTheReplicasOfADeploymentAreThoseOfItsChangeAndOfBeforeOnlyTheOnesBeingDeleted(t *testing.T) {
	t.Parallel()
	controls := true
	template := func(image string) corev1.PodTemplateSpec {
		return corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: image}}}}
	}
	set := func(uid, owner, image string) appsv1.ReplicaSet {
		tpl := template(image)
		tpl.Labels = map[string]string{"app": "web", appsv1.DefaultDeploymentUniqueLabelKey: uid}
		return appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid), OwnerReferences: []metav1.OwnerReference{{UID: types.UID(owner), Controller: &controls}}}, Spec: appsv1.ReplicaSetSpec{Template: tpl}}
	}
	d := appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{UID: "web", Generation: 2}, Spec: appsv1.DeploymentSpec{Template: template("web:2")}, Status: appsv1.DeploymentStatus{ObservedGeneration: 2}}
	sets := []appsv1.ReplicaSet{set("new", "web", "web:2"), set("old", "web", "web:1"), set("other", "another", "web:2")}
	pods := []corev1.Pod{
		podOf("new", "new-ready", true, false, corev1.PodRunning),
		podOf("new", "new-behind", false, false, corev1.PodPending),
		podOf("new", "new-deleted", true, true, corev1.PodRunning),
		podOf("new", "new-evicted", false, false, corev1.PodFailed),
		podOf("old", "old-ready", true, false, corev1.PodRunning),
		podOf("old", "old-deleted", true, true, corev1.PodRunning),
		podOf("old", "old-ended", false, true, corev1.PodSucceeded),
		podOf("other", "another-apps", false, false, corev1.PodPending),
		{ObjectMeta: metav1.ObjectMeta{Name: "nobodys"}},
	}
	r := deploymentReplicas(d, sets, pods)
	if r.ready != 1 || r.before != 1 || !slices.Equal(names(r.behind), []string{"new-behind"}) {
		t.Errorf("the replicas read are %d ready, %q behind and %d of before, want 1 ready, new-behind and the 1 of before that is being deleted", r.ready, names(r.behind), r.before)
	}
	d.Generation = 3
	if r := deploymentReplicas(d, sets, pods); r.ready != 0 || r.before != 0 || len(r.behind) != 0 {
		t.Errorf("of a deployment whose change isn't seen the replicas read are %+v, want none", r)
	}
}

func TestTheReplicasOfAStatefulSetOrDaemonSetAreAsManyReadyAsItSaysAndItsOwnPodsBehindOrBeingDeleted(t *testing.T) {
	t.Parallel()
	pods := []corev1.Pod{
		podOf("db", "db-0", true, false, corev1.PodRunning),
		podOf("db", "db-1", false, false, corev1.PodPending),
		podOf("db", "db-2", true, true, corev1.PodRunning),
		podOf("db", "db-evicted", false, false, corev1.PodFailed),
		podOf("another", "another-0", false, false, corev1.PodPending),
	}
	r := setReplicas("db", 2, pods)
	if r.ready != 2 || r.before != 1 || !slices.Equal(names(r.behind), []string{"db-1"}) {
		t.Errorf("the replicas read are %d ready, %q behind and %d of before, want the 2 it says, db-1 and 1", r.ready, names(r.behind), r.before)
	}
}

func TestADaemonSetBeingUpdatedCountsTheReplicasThatAreReadyOfBeforeOrNot(t *testing.T) {
	t.Parallel()
	d := appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{UID: "agent"}, Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 3, NumberReady: 2, NumberAvailable: 2, UpdatedNumberScheduled: 1}}
	r := daemonSetReplicas(d, []corev1.Pod{podOf("agent", "agent-new", false, false, corev1.PodPending)})
	if got, want := r.state(3, nil), "2 of 3 running: starting"; got != want {
		t.Errorf("the state of a DaemonSet with 2 of 3 replicas ready and 1 updated is %q, want %q", got, want)
	}
}

func TestAWorkloadTheClusterHasntCountedYetIsToldNothingOf(t *testing.T) {
	t.Parallel()
	app := model.App{Project: "acme", Environment: "prod", Name: "shop"}
	all := []workload{
		{kind: "daemonset", name: "agent", unseen: true},
		{kind: "daemonset", name: "seen", want: 2},
		{kind: deploymentKind, name: "shop-web", container: "web", want: 1},
	}
	got, _, err := (&api{}).rolloutItems(context.Background(), app, all)
	want := []item{{name: "daemonset/seen", state: "2 of 2 running", done: true}, {name: "web", state: "1 of 1 running", done: true}}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("the items are %+v, %v; want %+v", got, err, want)
	}
}

func TestPlainTextKeepsItsLinesAndTabsAndLosesEveryOtherControlCharacter(t *testing.T) {
	t.Parallel()
	if got, want := plain("Error: \x1b[2Jimage\x07 not found\r\n\tat  line 3\u009b"), "Error: [2Jimage not found\n\tat  line 3"; got != want {
		t.Errorf("plain gives %q, want %q", got, want)
	}
}

func TestItemsAreToldAtEachReadAndThoseLeftWaitedForAsFailedInTheirLastState(t *testing.T) {
	t.Parallel()
	const step = orchestrator.WaitingForReady
	var told []orchestrator.Progress
	th := items{tell: func(p orchestrator.Progress) { told = append(told, p) }, step: step}
	th.are(item{name: "web", state: "0 of 1 running: starting"}, item{name: "db", state: "1 of 1 running", done: true}, item{name: "old", state: "0 of 1 running: starting"})
	th.are(item{name: "web", state: "0 of 1 running: starting"}, item{name: "db", state: "0 of 1 running: starting"})
	th.fail()
	th.fail()
	want := []orchestrator.Progress{
		{Step: step, Item: "web", State: "0 of 1 running: starting"},
		{Step: step, Item: "db", State: "1 of 1 running", Outcome: orchestrator.Done},
		{Step: step, Item: "old", State: "0 of 1 running: starting"},
		{Step: step, Item: "old", State: "removed", Outcome: orchestrator.Done},
		{Step: step, Item: "web", State: "0 of 1 running: starting"},
		{Step: step, Item: "db", State: "0 of 1 running: starting"},
		{Step: step, Item: "web", State: "0 of 1 running: starting", Outcome: orchestrator.Failed},
		{Step: step, Item: "db", State: "0 of 1 running: starting", Outcome: orchestrator.Failed},
	}
	if !slices.Equal(told, want) {
		t.Errorf("the items told were\n%+v, want\n%+v", told, want)
	}
}

func stoppingPod(name, kind, owner string, labels map[string]string) corev1.Pod {
	p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	if kind != "" {
		controls := true
		p.OwnerReferences = []metav1.OwnerReference{{Kind: "Node", Name: "other"}, {Kind: kind, Name: owner, Controller: &controls}}
	}
	return p
}

func TestTheItemOfAStoppingPodIsItsContainerOrWhatControlsItByKindAndNameOrThePodItself(t *testing.T) {
	t.Parallel()
	hash := func(more map[string]string) map[string]string {
		labels := map[string]string{"pod-template-hash": "5d4f8c7b9"}
		for k, v := range more {
			labels[k] = v
		}
		return labels
	}
	for want, p := range map[string]corev1.Pod{
		"web":                      stoppingPod("web-5d4f8c7b9-x", "ReplicaSet", "web-5d4f8c7b9", hash(map[string]string{appLabel: "shop", containerLabel: "web"})),
		"deployment/web":           stoppingPod("web-5d4f8c7b9-x", "ReplicaSet", "web-5d4f8c7b9", hash(map[string]string{containerLabel: "web"})),
		"deployment/blog-web":      stoppingPod("blog-web-5d4f8c7b9-x", "ReplicaSet", "blog-web-5d4f8c7b9", hash(map[string]string{appLabel: "shop", containerLabel: "web"})),
		"deployment/api":           stoppingPod("api-5d4f8c7b9-x", "ReplicaSet", "api-5d4f8c7b9", hash(nil)),
		"deployment/web-adm":       stoppingPod("web-adm-5d4f8c7b9-x", "ReplicaSet", "web-adm-5d4f8c7b9", hash(map[string]string{appLabel: "shop", containerLabel: "web"})),
		"replicaset/bare":          stoppingPod("bare-x", "ReplicaSet", "bare", nil),
		"replicaset/-5d4f8c7b9":    stoppingPod("hash-x", "ReplicaSet", "-5d4f8c7b9", hash(nil)),
		"deployment/set":           stoppingPod("set-5d4f8c7b9-x", "ReplicaSet", "set-5d4f8c7b9", hash(nil)),
		"cluster/pg":               stoppingPod("pg-1", "Cluster", "pg", nil),
		"replicaset/other-1234":    stoppingPod("other-x", "ReplicaSet", "other-1234", hash(nil)),
		"statefulset/db":           stoppingPod("db-0", "StatefulSet", "db", map[string]string{containerLabel: "db"}),
		"daemonset/agent":          stoppingPod("agent-x", "DaemonSet", "agent", nil),
		"cron/backup":              stoppingPod("backup-29384756-x", "Job", "backup-29384756", map[string]string{appLabel: "shop", cronLabel: "backup"}),
		"job/foreign-1":            stoppingPod("foreign-1-x", "Job", "foreign-1", map[string]string{cronLabel: "backup"}),
		"pod/orphan-cron":          stoppingPod("orphan-cron", "", "", map[string]string{appLabel: "shop", cronLabel: "backup"}),
		"api":                      stoppingPod("api-5d4f8c7b9-x", "ReplicaSet", "api-5d4f8c7b9", hash(map[string]string{appLabel: "shop", containerLabel: "api", cronLabel: "spoof"})),
		"job/oneoff-1":             stoppingPod("oneoff-1-x", "Job", "oneoff-1", nil),
		"pod/once":                 stoppingPod("once", "", "", nil),
		"certificate challenge":    stoppingPod("cm-acme-http-solver-x", "Challenge", "web-tls-1-2816906324-389001965", map[string]string{"acme.cert-manager.io/http01-solver": "true"}),
		"challenge/web-tls-1-1-1":  stoppingPod("solver", "Challenge", "web-tls-1-1-1", map[string]string{"acme.cert-manager.io/http01-solver": "false"}),
		"pod/web-5d4f8c7b9-orphan": stoppingPod("web-5d4f8c7b9-orphan", "", "", hash(map[string]string{appLabel: "shop", containerLabel: "web"})),
	} {
		if got := stoppingItem(p); got != want {
			t.Errorf("the item of the pod %s is %q, want %q", p.Name, got, want)
		}
	}
}

func TestTheStoppingItemsAreThePodsLeftCountedByWhatControlsThemButForOnesThatEndedAndArentDeleted(t *testing.T) {
	t.Parallel()
	web := func(name string) corev1.Pod {
		return stoppingPod(name, "ReplicaSet", "web-abc", map[string]string{"pod-template-hash": "abc", appLabel: "shop", containerLabel: "web"})
	}
	before := stoppingPod("web-old-x", "ReplicaSet", "web-old", map[string]string{"pod-template-hash": "old", appLabel: "shop", containerLabel: "web"})
	is := func(p corev1.Pod, phase corev1.PodPhase, deleted bool) corev1.Pod {
		p.Status.Phase = phase
		if deleted {
			now := metav1.Now()
			p.DeletionTimestamp = &now
		}
		return p
	}
	job := func(name string) corev1.Pod { return stoppingPod(name, "Job", "backup-1", nil) }
	for name, c := range map[string]struct {
		pods []corev1.Pod
		want []item
	}{
		"no pods": {},
		"one pod": {[]corev1.Pod{web("a")}, []item{{name: "web", state: "1 replica stopping"}}},
		"pods of two ReplicaSets of a Deployment, around another's": {
			[]corev1.Pod{stoppingPod("db-0", "StatefulSet", "db", nil), web("a"), before, web("b")},
			[]item{{name: "statefulset/db", state: "1 replica stopping"}, {name: "web", state: "3 replicas stopping"}},
		},
		"pods that ended": {
			[]corev1.Pod{is(job("succeeded"), corev1.PodSucceeded, false), is(job("failed"), corev1.PodFailed, false), is(web("evicted"), corev1.PodFailed, false)},
			nil,
		},
		"pods that ended and are being deleted, beside ones that run": {
			[]corev1.Pod{is(job("a"), corev1.PodSucceeded, true), is(web("b"), corev1.PodFailed, true), is(web("c"), corev1.PodRunning, true), is(web("d"), corev1.PodRunning, false), is(job("e"), corev1.PodSucceeded, false)},
			[]item{{name: "job/backup-1", state: "1 replica stopping"}, {name: "web", state: "3 replicas stopping"}},
		},
	} {
		if got := stoppingItems(c.pods); !slices.Equal(got, c.want) {
			t.Errorf("the stopping items of %s are %+v, want %+v", name, got, c.want)
		}
	}
}

func BenchmarkTheStoppingItemsOf50ContainersOf10ReplicasWithOnesOfBefore(b *testing.B) {
	var pods []corev1.Pod
	for c := range 50 {
		name := fmt.Sprintf("container-%d", c)
		for r := range 10 {
			hash := fmt.Sprintf("hash%d", r%3)
			pods = append(pods, stoppingPod(fmt.Sprintf("%s-%s-%d", name, hash, r), "ReplicaSet", name+"-"+hash, map[string]string{"pod-template-hash": hash, appLabel: "shop", containerLabel: name}))
		}
	}
	for b.Loop() {
		if got := stoppingItems(pods); len(got) != 50 {
			b.Fatalf("%d items, want 50", len(got))
		}
	}
}

func TestAnItemToldAsDoneOrGoneIsWaitedForAgainOnceItIsReadAgain(t *testing.T) {
	t.Parallel()
	const step = orchestrator.Removing
	var told []orchestrator.Progress
	waited := items{tell: func(p orchestrator.Progress) { told = append(told, p) }, step: step}
	waited.are(item{name: "web", state: "1 replica stopping"})
	waited.are()
	waited.are(item{name: "web", state: "1 replica stopping"})
	waited.fail()
	want := []orchestrator.Progress{
		{Step: step, Item: "web", State: "1 replica stopping"},
		{Step: step, Item: "web", State: "removed", Outcome: orchestrator.Done},
		{Step: step, Item: "web", State: "1 replica stopping"},
		{Step: step, Item: "web", State: "1 replica stopping", Outcome: orchestrator.Failed},
	}
	if !slices.Equal(told, want) {
		t.Errorf("the items told were\n%+v, want\n%+v", told, want)
	}
}

func BenchmarkTheStatesOfAnAppOf50ContainersOf10Replicas(b *testing.B) {
	var workloads []replicas
	for range 50 {
		var r replicas
		for i := range 10 {
			r.behind = append(r.behind, behind(string(rune('a'+i)), isCreated))
		}
		workloads = append(workloads, r)
	}
	pulling := map[types.UID]bool{"c": true}
	for b.Loop() {
		for _, r := range workloads {
			r.state(10, pulling)
		}
	}
}

func TestTheItemOfAPodOnADrainedNodeIsItsAppAndItsItemOrTheNameAloneOfWhatTheClusterRunsOfItsOwn(t *testing.T) {
	in := func(namespace string, p corev1.Pod) corev1.Pod {
		p.Namespace = namespace
		return p
	}
	hash := map[string]string{"pod-template-hash": "5d4f8c7b9"}
	container := map[string]string{"pod-template-hash": "5d4f8c7b9", appLabel: "shop", containerLabel: "web"}
	for want, c := range map[string]struct {
		app string
		pod corev1.Pod
	}{
		"shop-web":                 {"shop", in("acme-prod-shop", stoppingPod("web-5d4f8c7b9-x", "ReplicaSet", "web-5d4f8c7b9", container))},
		"shop-deployment/api":      {"shop", in("acme-prod-shop", stoppingPod("api-5d4f8c7b9-x", "ReplicaSet", "api-5d4f8c7b9", hash))},
		"shop-statefulset/db":      {"shop", in("acme-prod-shop", stoppingPod("db-0", "StatefulSet", "db", nil))},
		"shop-job/web-backup-2938": {"shop", in("acme-prod-shop", stoppingPod("web-backup-2938-x", "Job", "web-backup-2938", nil))},
		"shop-pod/once":            {"shop", in("acme-prod-shop", stoppingPod("once", "", "", nil))},
		"deployment/stray":         {"", in("acme-prod-shop", stoppingPod("stray-5d4f8c7b9-y", "ReplicaSet", "stray-5d4f8c7b9", hash))},
		"pod/alone":                {"", in("elsewhere", stoppingPod("alone", "", "", nil))},
		"coredns":                  {"", in("kube-system", stoppingPod("coredns-5d4f8c7b9-x", "ReplicaSet", "coredns-5d4f8c7b9", hash))},
		"console":                  {"", in("moostack-system", stoppingPod("console-5d4f8c7b9-x", "ReplicaSet", "console-5d4f8c7b9", map[string]string{"pod-template-hash": "5d4f8c7b9", containerLabel: "console"}))},
		"helm-install-traefik":     {"", in("kube-system", stoppingPod("helm-install-traefik-x", "Job", "helm-install-traefik", nil))},
		"cert-manager-webhook":     {"", in("cert-manager", stoppingPod("cert-manager-webhook-5d4f8c7b9-x", "ReplicaSet", "cert-manager-webhook-5d4f8c7b9", hash))},
		"lease-holder":             {"", in("kube-node-lease", stoppingPod("lease-holder", "", "", nil))},
		"registry":                 {"", in("default", stoppingPod("registry-0", "StatefulSet", "registry", nil))},
		"certificate challenge":    {"", in("acme-prod", stoppingPod("cm-acme-http-solver-y", "Challenge", "shop-web-tls-1-123-456", map[string]string{"acme.cert-manager.io/http01-solver": "true"}))},
		"challenge/shop-web-tls-1": {"", in("acme-prod", stoppingPod("solver-z", "Challenge", "shop-web-tls-1", map[string]string{"acme.cert-manager.io/http01-solver": "false"}))},
	} {
		if got := drainingItem(c.pod, c.app); got != want {
			t.Errorf("the item of the pod %s/%s of the app %q is %q, want %q", c.pod.Namespace, c.pod.Name, c.app, got, want)
		}
	}
}

func TestItemsOfADrainThatAreNoLongerReadAreToldAsMoved(t *testing.T) {
	t.Parallel()
	const step = orchestrator.Draining
	var told []orchestrator.Progress
	waited := items{tell: func(p orchestrator.Progress) { told = append(told, p) }, step: step, gone: "moved"}
	waited.are(item{name: "shop-web", state: "2 replicas stopping"}, item{name: "coredns", state: "1 replica stopping"})
	waited.are(item{name: "shop-web", state: "1 replica stopping"})
	waited.are()
	want := []orchestrator.Progress{
		{Step: step, Item: "shop-web", State: "2 replicas stopping"},
		{Step: step, Item: "coredns", State: "1 replica stopping"},
		{Step: step, Item: "coredns", State: "moved", Outcome: orchestrator.Done},
		{Step: step, Item: "shop-web", State: "1 replica stopping"},
		{Step: step, Item: "shop-web", State: "moved", Outcome: orchestrator.Done},
	}
	if !slices.Equal(told, want) {
		t.Errorf("the items told were\n%+v, want\n%+v", told, want)
	}
}

func TestPodsOfTwoAppsThatADrainNamesAlikeAreOneItemWithTheReplicasOfBoth(t *testing.T) {
	t.Parallel()
	in := func(namespace string, p corev1.Pod) corev1.Pod {
		p.Namespace = namespace
		return p
	}
	labels := func(app, container string) map[string]string {
		return map[string]string{"pod-template-hash": "abc", appLabel: app, containerLabel: container}
	}
	pods := []corev1.Pod{
		in("acme-prod-shop", stoppingPod("web-api-abc-1", "ReplicaSet", "web-api-abc", labels("shop", "web-api"))),
		in("acme-staging-shop-web", stoppingPod("api-abc-1", "ReplicaSet", "api-abc", labels("shop-web", "api"))),
		in("acme-prod-shop", stoppingPod("web-api-abc-2", "ReplicaSet", "web-api-abc", labels("shop", "web-api"))),
	}
	byLabel := func(p corev1.Pod) string { return drainingItem(p, p.Labels[appLabel]) }
	if got, want := stoppingBy(pods, byLabel), []item{{name: "shop-web-api", state: "3 replicas stopping"}}; !slices.Equal(got, want) {
		t.Errorf("the items of the drain are %+v, want %+v", got, want)
	}
}

func BenchmarkTheItemsOfADrainOf500PodsOf50Apps(b *testing.B) {
	var pods []corev1.Pod
	for a := range 50 {
		for r := range 10 {
			app := fmt.Sprintf("app%d", a)
			p := stoppingPod(fmt.Sprintf("%s-web-hash-%d", app, r), "ReplicaSet", app+"-web-hash", map[string]string{"pod-template-hash": "hash", appLabel: app, containerLabel: "web"})
			p.Namespace = "acme-prod"
			pods = append(pods, p)
		}
	}
	byLabel := func(p corev1.Pod) string { return drainingItem(p, p.Labels[appLabel]) }
	for b.Loop() {
		if got := stoppingBy(pods, byLabel); len(got) != 50 {
			b.Fatalf("%d items, want 50", len(got))
		}
	}
}

func TestAnObjectIsOfTheAppItsLabelNames(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ label, want string }{{"", ""}, {"shop", "shop"}, {"blog", "blog"}} {
		meta := metav1.ObjectMeta{Namespace: "acme-prod-shop", Labels: map[string]string{}}
		if c.label != "" {
			meta.Labels[appLabel] = c.label
		}
		if got := appOf(&meta); got != c.want {
			t.Errorf("an object labelled %q is of the app %q, want %q", c.label, got, c.want)
		}
		if got := ownedBy(model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}, &meta); got != (c.want == "shop") {
			t.Errorf("an object labelled %q is shop's: %t", c.label, got)
		}
		apps := map[string]appSpace{"acme-prod-shop": {ref: model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}}}
		want := "acme-prod-shop"
		if c.want == "shop" {
			want = "acme/prod/shop"
		}
		if got := servedAs(apps, networkingv1.Ingress{ObjectMeta: meta}); got != want {
			t.Errorf("an Ingress labelled %q is served as %q, want %q", c.label, got, want)
		}
	}
}

func TestWhatIsLeftOfANamespaceIsWhatKubernetesSaysHoldsItsDeletion(t *testing.T) {
	t.Parallel()
	condition := func(kind corev1.NamespaceConditionType, status corev1.ConditionStatus, message string) corev1.NamespaceCondition {
		return corev1.NamespaceCondition{Type: kind, Status: status, Message: message}
	}
	for name, tc := range map[string]struct {
		conditions []corev1.NamespaceCondition
		want       string
	}{
		"no condition yet": {nil, ""},
		"nothing holds it": {[]corev1.NamespaceCondition{
			condition(corev1.NamespaceDeletionDiscoveryFailure, corev1.ConditionFalse, "All resources successfully discovered"),
			condition(corev1.NamespaceDeletionGVParsingFailure, corev1.ConditionFalse, "All legacy kube types successfully parsed"),
			condition(corev1.NamespaceDeletionContentFailure, corev1.ConditionFalse, "All content successfully deleted, may be waiting on finalization"),
			condition(corev1.NamespaceContentRemaining, corev1.ConditionFalse, "All content successfully removed"),
			condition(corev1.NamespaceFinalizersRemaining, corev1.ConditionFalse, "All content-preserving finalizers finished"),
		}, ""},
		"content": {[]corev1.NamespaceCondition{
			condition(corev1.NamespaceDeletionContentFailure, corev1.ConditionFalse, "All content successfully deleted, may be waiting on finalization"),
			condition(corev1.NamespaceContentRemaining, corev1.ConditionTrue, "Some resources are remaining: configmaps. has 1 resource instances"),
		}, "configmaps. has 1 resource instances"},
		"content with its finalizers": {[]corev1.NamespaceCondition{
			condition(corev1.NamespaceContentRemaining, corev1.ConditionTrue, "Some resources are remaining: configmaps. has 1 resource instances, pods. has 2 resource instances"),
			condition(corev1.NamespaceFinalizersRemaining, corev1.ConditionTrue, "Some content in the namespace has finalizers remaining: example.test/held in 1 resource instances"),
		}, "configmaps. has 1 resource instances, pods. has 2 resource instances; example.test/held in 1 resource instances"},
		"an API that doesn't answer": {[]corev1.NamespaceCondition{
			condition(corev1.NamespaceDeletionDiscoveryFailure, corev1.ConditionTrue, "Discovery failed for some groups, 1 failing: unable to retrieve the complete list of server APIs: metrics.k8s.io/v1beta1: stale GroupVersion discovery"),
			condition(corev1.NamespaceContentRemaining, corev1.ConditionFalse, "All content successfully removed"),
		}, "discovery failed for metrics.k8s.io/v1beta1: stale GroupVersion discovery"},
		"two APIs whose discovery failed": {[]corev1.NamespaceCondition{
			condition(corev1.NamespaceDeletionDiscoveryFailure, corev1.ConditionTrue, "Discovery failed for some groups, 2 failing: unable to retrieve the complete list of server APIs: a.example.test/v1: stale GroupVersion discovery: a.example.test/v1, b.example.test/v1: forbidden"),
		}, "discovery failed for a.example.test/v1: stale GroupVersion discovery: a.example.test/v1, b.example.test/v1: forbidden"},
		"an API that doesn't answer, told in other words, with content left": {[]corev1.NamespaceCondition{
			condition(corev1.NamespaceDeletionDiscoveryFailure, corev1.ConditionTrue, "Discovery failed for some groups"),
			condition(corev1.NamespaceContentRemaining, corev1.ConditionTrue, "Some resources are remaining: pods. has 1 resource instances"),
			condition(corev1.NamespaceFinalizersRemaining, corev1.ConditionFalse, "All content-preserving finalizers finished"),
		}, "Discovery failed for some groups; pods. has 1 resource instances"},
		"a condition of another's that holds nothing, beside content left": {[]corev1.NamespaceCondition{
			condition("example.test/Ready", corev1.ConditionTrue, "the namespace's quota is in place"),
			condition(corev1.NamespaceContentRemaining, corev1.ConditionTrue, "Some resources are remaining: pods. has 1 resource instances"),
		}, "pods. has 1 resource instances"},
		"content that can't be deleted": {[]corev1.NamespaceCondition{
			condition(corev1.NamespaceDeletionContentFailure, corev1.ConditionTrue, "Failed to delete all resource types, 1 remaining: unexpected items still remain in namespace"),
			condition(corev1.NamespaceDeletionGVParsingFailure, corev1.ConditionTrue, "Failed to parse some groups"),
		}, "Failed to delete all resource types, 1 remaining: unexpected items still remain in namespace; Failed to parse some groups"},
		"a condition that holds without a message, and words that only start like the opening ones": {[]corev1.NamespaceCondition{
			condition(corev1.NamespaceFinalizersRemaining, corev1.ConditionTrue, ""),
			condition(corev1.NamespaceContentRemaining, corev1.ConditionTrue, "Some resources remain: pods"),
			condition(corev1.NamespaceContentRemaining, corev1.ConditionUnknown, "Some resources are remaining: secrets. has 1 resource instances"),
		}, "Some resources remain: pods"},
	} {
		if got := remaining(&corev1.Namespace{Status: corev1.NamespaceStatus{Conditions: tc.conditions}}); got != tc.want {
			t.Errorf("of a namespace with %s, what is left is %q, want %q", name, got, tc.want)
		}
	}
	held := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Finalizers: []string{"example.test/kept"}},
		Spec:       corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{corev1.FinalizerKubernetes, "example.test/spec"}},
		Status: corev1.NamespaceStatus{Conditions: []corev1.NamespaceCondition{
			condition(corev1.NamespaceContentRemaining, corev1.ConditionFalse, "All content successfully removed"),
		}},
	}
	if got, want := remaining(held), "its finalizer example.test/spec; its finalizer example.test/kept"; got != want {
		t.Errorf("of a namespace with nothing in it and finalizers of its own, what is left is %q, want %q", got, want)
	}
	if got := remaining(&corev1.Namespace{Spec: corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{corev1.FinalizerKubernetes}}}); got != "" {
		t.Errorf("of a namespace with Kubernetes' finalizer alone, what is left is %q, want nothing", got)
	}
}

func TestControllersTopResolvesSameNamespaceChainsAndRejectsCyclesAndCrossNamespaceOwners(t *testing.T) {
	t.Parallel()
	yes, no := true, false
	meta := func(ns, name, uid string, label string, owners ...metav1.OwnerReference) *metav1.ObjectMeta {
		m := &metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid), OwnerReferences: owners}
		if label != "" {
			m.Labels = map[string]string{appLabel: label}
		}
		return m
	}
	ctrl := func(uid string) metav1.OwnerReference {
		return metav1.OwnerReference{UID: types.UID(uid), Controller: &yes}
	}
	nonCtrl := func(uid string) metav1.OwnerReference {
		return metav1.OwnerReference{UID: types.UID(uid), Controller: &no}
	}

	depA := meta("acme-prod", "dep-a", "u-dep-a", "shop")
	rsA := meta("acme-prod", "rs-a", "u-rs-a", "", ctrl("u-dep-a"))
	podA := meta("acme-prod", "pod-a", "u-pod-a", "", ctrl("u-rs-a"))

	crossDep := meta("other-prod", "dep-other", "u-dep-other", "shop")
	crossRS := meta("acme-prod", "rs-cross", "u-rs-cross", "", ctrl("u-dep-other"))
	crossPod := meta("acme-prod", "pod-cross", "u-pod-cross", "", ctrl("u-rs-cross"))
	directCross := meta("acme-prod", "ing-cross", "u-ing-cross", "", ctrl("u-dep-other"))

	selfLoop := meta("acme-prod", "self", "u-self", "shop", ctrl("u-self"))
	cycA := meta("acme-prod", "cyc-a", "u-cyc-a", "shop", ctrl("u-cyc-b"))
	cycB := meta("acme-prod", "cyc-b", "u-cyc-b", "", ctrl("u-cyc-a"))
	cycEntry := meta("acme-prod", "cyc-entry", "u-cyc-entry", "", ctrl("u-cyc-a"))
	triA := meta("acme-prod", "tri-a", "u-tri-a", "shop", ctrl("u-tri-b"))
	triB := meta("acme-prod", "tri-b", "u-tri-b", "", ctrl("u-tri-c"))
	triC := meta("acme-prod", "tri-c", "u-tri-c", "", ctrl("u-tri-a"))

	nonCtrlChild := meta("acme-prod", "non-ctrl", "u-non-ctrl", "web", nonCtrl("u-dep-a"))
	emptyOwnerUID := meta("acme-prod", "empty-uid", "u-empty-uid", "web", ctrl(""))
	missingOwner := meta("acme-prod", "crd-child", "u-crd-child", "", ctrl("u-crd-challenge"))

	c := controllers{
		depA.UID:     depA,
		rsA.UID:      rsA,
		crossDep.UID: crossDep,
		crossRS.UID:  crossRS,
		selfLoop.UID: selfLoop,
		cycA.UID:     cycA,
		cycB.UID:     cycB,
		triA.UID:     triA,
		triB.UID:     triB,
		triC.UID:     triC,
	}

	for name, tc := range map[string]struct {
		ctrls controllers
		obj   metav1.Object
		want  string
	}{
		"nil controllers map":                 {nil, podA, "pod-a"},
		"2-hop same-namespace chain":          {c, podA, "dep-a"},
		"1-hop same-namespace chain":          {c, rsA, "dep-a"},
		"top object with no owner":            {c, depA, "dep-a"},
		"non-controller ownerRef ignored":     {c, nonCtrlChild, "non-ctrl"},
		"empty owner UID ignored":             {c, emptyOwnerUID, "empty-uid"},
		"missing CRD owner stops at object":   {c, missingOwner, "crd-child"},
		"cross-namespace break at hop 1":      {c, directCross, "ing-cross"},
		"cross-namespace break mid-chain":     {c, crossPod, "rs-cross"},
		"self-cycle yields empty unowned":     {c, selfLoop, ""},
		"2-cycle yields empty unowned":        {c, cycA, ""},
		"2-cycle via entry yields empty":      {c, cycEntry, ""},
		"3-cycle yields empty unowned":        {c, triA, ""},
		"2-cycle parity invariant with extra": {controllers{cycA.UID: cycA, cycB.UID: cycB, depA.UID: depA}, cycA, ""},
	} {
		got := tc.ctrls.top(tc.obj)
		if got.GetName() != tc.want {
			t.Errorf("%s: top = %q, want %q", name, got.GetName(), tc.want)
		}
	}
}

func TestOwnersOfResolvesAppRefFromEnvironmentsAndTopController(t *testing.T) {
	t.Parallel()
	yes := true
	meta := func(ns, name, uid string, labels map[string]string, ownerUID string) *metav1.ObjectMeta {
		m := &metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid), Labels: labels}
		if ownerUID != "" {
			m.OwnerReferences = []metav1.OwnerReference{{UID: types.UID(ownerUID), Controller: &yes}}
		}
		return m
	}

	labelledDep := meta("acme-prod-web", "dep-web", "u-dep-web", map[string]string{appLabel: "web"}, "")
	unlabelledDep := meta("acme-prod-web", "dep-none", "u-dep-none", nil, "")
	otherNsDep := meta("other-prod-web", "dep-other", "u-dep-other", map[string]string{appLabel: "web"}, "")
	cycA := meta("acme-prod-web", "cyc-a", "u-cyc-a", map[string]string{appLabel: "web"}, "u-cyc-b")
	cycB := meta("acme-prod-web", "cyc-b", "u-cyc-b", nil, "u-cyc-a")

	o := owners{
		apps: map[string]appSpace{"acme-prod-web": {ref: model.AppRef{Project: "acme", Environment: "prod", Name: "web"}}},
		controllers: controllers{
			labelledDep.UID:   labelledDep,
			unlabelledDep.UID: unlabelledDep,
			otherNsDep.UID:    otherNsDep,
			cycA.UID:          cycA,
			cycB.UID:          cycB,
		},
	}
	wantWeb := model.AppRef{Project: "acme", Environment: "prod", Name: "web"}

	for name, tc := range map[string]struct {
		obj  metav1.Object
		want model.AppRef
	}{
		"non-app namespace with label":              {meta("plain", "web", "u1", map[string]string{appLabel: "web"}, ""), model.AppRef{}},
		"cluster-scoped object":                     {meta("", "cluster-obj", "u2", map[string]string{appLabel: "web"}, ""), model.AppRef{}},
		"app namespace unlabelled":                  {meta("acme-prod-web", "bare", "u3", nil, ""), model.AppRef{}},
		"empty app label":                           {meta("acme-prod-web", "empty", "u4", map[string]string{appLabel: ""}, ""), model.AppRef{}},
		"mismatched app label":                      {meta("acme-prod-web", "wrong", "u4b", map[string]string{appLabel: "other"}, ""), model.AppRef{}},
		"direct app label":                          {meta("acme-prod-web", "own", "u5", map[string]string{appLabel: "web"}, ""), wantWeb},
		"unlabelled under labelled controller":      {meta("acme-prod-web", "child", "u6", nil, "u-dep-web"), wantWeb},
		"labelled under unlabelled controller":      {meta("acme-prod-web", "spoof", "u7", map[string]string{appLabel: "web"}, "u-dep-none"), model.AppRef{}},
		"unlabelled under cross-ns controller":      {meta("acme-prod-web", "cross", "u8", nil, "u-dep-other"), model.AppRef{}},
		"labelled under CRD controller":             {meta("acme-prod-web", "crd-labelled", "u9", map[string]string{appLabel: "web"}, "u-crd"), wantWeb},
		"unlabelled under CRD controller":           {meta("acme-prod-web", "crd-solver", "u10", nil, "u-crd"), model.AppRef{}},
		"object in cyclic controller ownerRef chain": {cycA, model.AppRef{}},
	} {
		if got := o.of(tc.obj); got != tc.want {
			t.Errorf("%s: owners.of = %+v, want %+v", name, got, tc.want)
		}
	}
}

func TestContainerOfPartitions(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		obj    string
		labels map[string]string
		want   string
	}{
		"matching container and app": {obj: "web", labels: map[string]string{appLabel: "shop", containerLabel: "web"}, want: "web"},
		"missing app label":          {obj: "web", labels: map[string]string{containerLabel: "web"}, want: ""},
		"missing container label":    {obj: "web", labels: map[string]string{appLabel: "shop"}, want: ""},
		"object name differs":        {obj: "extra", labels: map[string]string{appLabel: "shop", containerLabel: "web"}, want: ""},
		"nil labels":                 {obj: "web", labels: nil, want: ""},
	} {
		if got := containerOf(tc.obj, tc.labels); got != tc.want {
			t.Errorf("%s: containerOf(%q, %v) = %q, want %q", name, tc.obj, tc.labels, got, tc.want)
		}
	}
}
