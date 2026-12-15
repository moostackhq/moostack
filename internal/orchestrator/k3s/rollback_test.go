package k3s_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

func TestK3sTwoPhasePortChangeBridgeFinalizationAndRollback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	name := unique("portbridge")
	ns := nsFor(name)
	cleared(t, ns)
	b := deployer(t)

	v1 := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1, Env: map[string]model.Value{"TOKEN": {Value: "v1", Secret: true}}},
		},
		Cron: []model.Cron{
			{Name: "nightly", Image: "example.test/cron:1", Schedule: "0 2 * * *"},
		},
		Routes: []model.Route{
			{Name: "site", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	stopV1 := kubelet(t, ns)
	if err := b.Deploy(within(t, time.Minute), v1, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("v1 Deploy: %v", err)
	}
	stopV1()

	svcPorts := func() []int32 {
		t.Helper()
		svc, err := admin.CoreV1().Services(ns).Get(ctx, "web", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get service/web: %v", err)
		}
		var out []int32
		for _, p := range svc.Spec.Ports {
			out = append(out, p.Port)
		}
		slices.Sort(out)
		return out
	}

	v2Fail := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:2", Port: 9090, Replicas: 1, Env: map[string]model.Value{"TOKEN": {Value: "v2", Secret: true}}, Volumes: []model.Volume{{Name: "newvol", Path: "/data"}}},
			{Name: "extra", Image: "example.test/extra:2", Replicas: 1},
		},
		Cron: []model.Cron{
			{Name: "newjob", Image: "example.test/cron:2", Schedule: "0 3 * * *"},
		},
		Routes: []model.Route{
			{Name: "site", Host: name + "-v2.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	stopFail := replicas(t, ns, func(p *corev1.Pod) {
		if p.Spec.Containers[0].Image == "example.test/web:1" {
			isReady(p)
			return
		}
		if p.Spec.Containers[0].Image == "example.test/extra:2" {
			p.Status.Phase = corev1.PodRunning
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: "extra", RestartCount: 2,
				State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
			}}
		}
	})
	defer stopFail()

	var bridgedDuringWait []int32
	var steps []orchestrator.Progress
	err := b.Deploy(within(t, time.Minute), v2Fail, func(p orchestrator.Progress) {
		steps = append(steps, p)
		if p.Step == orchestrator.WaitingForReady && p.Item == "" && p.State == "" {
			bridgedDuringWait = svcPorts()
			ing, ierr := admin.NetworkingV1().Ingresses(ns).Get(ctx, "site", metav1.GetOptions{})
			if ierr != nil || ing.Spec.Rules[0].Host != name+".example.test" {
				t.Errorf("during Phase 1, ingress/site = (%v, %v), want v1 host", ing, ierr)
			}
			if _, cerr := admin.BatchV1().CronJobs(ns).Get(ctx, "newjob", metav1.GetOptions{}); !apierrors.IsNotFound(cerr) {
				t.Errorf("during Phase 1, newjob CronJob exists before readiness: %v", cerr)
			}
		}
	})
	if err == nil || !strings.Contains(err.Error(), "CrashLoopBackOff") {
		t.Fatalf("failed v2 Deploy = %v, want CrashLoopBackOff fail-fast", err)
	}
	if !slices.Equal(bridgedDuringWait, []int32{8080, 9090}) {
		t.Errorf("Service/web ports during Phase 1 wait = %v, want [8080 9090]", bridgedDuringWait)
	}
	if !slices.Contains(steps, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done}) {
		t.Errorf("steps missing RollingBack Done: %+v", steps)
	}
	if got := svcPorts(); !slices.Equal(got, []int32{8080}) {
		t.Errorf("Service/web ports after rollback = %v, want [8080]", got)
	}
	dep, err := admin.AppsV1().Deployments(ns).Get(ctx, "web", metav1.GetOptions{})
	if err != nil || dep.Spec.Template.Spec.Containers[0].Image != "example.test/web:1" {
		t.Fatalf("Deployment/web after rollback = (%v, %v), want example.test/web:1", dep, err)
	}
	if _, err := admin.AppsV1().Deployments(ns).Get(ctx, "extra", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("created Deployment/extra still exists after rollback: %v", err)
	}
	v1Sec := k3s.ContainerSecretOf(name, "web", v1.Containers[0].Env)
	v2Sec := k3s.ContainerSecretOf(name, "web", v2Fail.Containers[0].Env)
	if _, err := admin.CoreV1().Secrets(ns).Get(ctx, v1Sec, metav1.GetOptions{}); err != nil {
		t.Errorf("v1 secret %s missing after rollback: %v", v1Sec, err)
	}
	if _, err := admin.CoreV1().Secrets(ns).Get(ctx, v2Sec, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("uncommitted v2 secret %s leaked after rollback: %v", v2Sec, err)
	}
	if _, err := admin.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "newvol", metav1.GetOptions{}); err != nil {
		t.Errorf("newly created PVC newvol was not preserved on rollback: %v", err)
	}
	stopFail()

	v2OK := model.App{
		Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:2", Port: 9090, Replicas: 1, Env: map[string]model.Value{"TOKEN": {Value: "v2", Secret: true}}},
		},
		Routes: []model.Route{
			{Name: "site", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	stopOK := kubelet(t, ns)
	defer stopOK()
	if err := b.Deploy(within(t, time.Minute), v2OK, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("v2OK Deploy: %v", err)
	}
	if got := svcPorts(); !slices.Equal(got, []int32{9090}) {
		t.Errorf("final Service/web ports = %v, want [9090]", got)
	}
	if _, err := admin.CoreV1().Secrets(ns).Get(ctx, v1Sec, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("old v1 secret %s was not pruned in Phase 2: %v", v1Sec, err)
	}
	if _, err := admin.CoreV1().Secrets(ns).Get(ctx, v2Sec, metav1.GetOptions{}); err != nil {
		t.Errorf("v2 secret %s missing after Phase 2: %v", v2Sec, err)
	}
}

func TestK3sRollbackStrategyTransitionsAndFirstDeployInspectableState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := deployer(t)

	t.Run("RollingUpdate and Recreate rollback both directions", func(t *testing.T) {
		name := unique("stratrb")
		ns := nsFor(name)
		cleared(t, ns)

		recreateApp := model.App{
			Project: projectOf(name), Environment: environmentOf(name), Name: name,
			Containers: []model.Container{{Name: "db", Image: "example.test/db:1", Replicas: 1, Strategy: model.StrategyRecreate}},
		}
		stop := kubelet(t, ns)
		if err := b.Deploy(within(t, time.Minute), recreateApp, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("deploy Recreate v1: %v", err)
		}
		stop()

		rollingApp := model.App{
			Project: projectOf(name), Environment: environmentOf(name), Name: name,
			Containers: []model.Container{{Name: "db", Image: "example.test/db:bad", Replicas: 1, Strategy: model.StrategyRolling}},
		}
		stopBad := replicas(t, ns, func(p *corev1.Pod) {
			if p.Spec.Containers[0].Image == "example.test/db:1" {
				isReady(p)
				return
			}
			waits("InvalidImageName")(p)
		})
		err := b.Deploy(within(t, time.Minute), rollingApp, func(orchestrator.Progress) {})
		stopBad()
		if err == nil || !strings.Contains(err.Error(), "InvalidImageName") {
			t.Fatalf("Recreate->RollingUpdate bad deploy = %v, want InvalidImageName", err)
		}
		dep, err := admin.AppsV1().Deployments(ns).Get(ctx, "db", metav1.GetOptions{})
		if err != nil || dep.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
			t.Fatalf("Deployment/db after Recreate rollback = (%v, %v), want Recreate", dep, err)
		}

		rollingGood := rollingApp
		rollingGood.Containers[0].Image = "example.test/db:2"
		stop = kubelet(t, ns)
		if err := b.Deploy(within(t, time.Minute), rollingGood, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("deploy RollingUpdate v2: %v", err)
		}
		stop()

		recreateBad := recreateApp
		recreateBad.Containers[0].Image = "example.test/db:bad2"
		stopBad2 := replicas(t, ns, func(p *corev1.Pod) {
			if p.Spec.Containers[0].Image == "example.test/db:2" {
				isReady(p)
				return
			}
			waits("CreateContainerConfigError")(p)
		})
		err = b.Deploy(within(t, time.Minute), recreateBad, func(orchestrator.Progress) {})
		stopBad2()
		if err == nil || !strings.Contains(err.Error(), "CreateContainerConfigError") {
			t.Fatalf("RollingUpdate->Recreate bad deploy = %v, want CreateContainerConfigError", err)
		}
		dep, err = admin.AppsV1().Deployments(ns).Get(ctx, "db", metav1.GetOptions{})
		if err != nil || dep.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType || dep.Spec.Template.Spec.Containers[0].Image != "example.test/db:2" {
			t.Fatalf("Deployment/db after RollingUpdate rollback = (%v, %v), want RollingUpdate db:2", dep, err)
		}
	})

	t.Run("first deploy failure leaves inspectable workloads without routes/cron/default-hosts, and removing broken container succeeds", func(t *testing.T) {
		name := unique("firstbad")
		ns := nsFor(name)
		cleared(t, ns)

		badFirst := model.App{
			Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
			Containers: []model.Container{
				{Name: "broken", Image: "example.test/broken:1", Port: 8080, Replicas: 1},
			},
			Cron: []model.Cron{
				{Name: "nightly", Image: "example.test/cron:1", Schedule: "0 2 * * *"},
			},
			Routes: []model.Route{
				{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "broken"}}},
			},
		}
		stopFail := replicas(t, ns, waits("InvalidImageName"))
		var steps []orchestrator.Progress
		err := b.Deploy(within(t, time.Minute), badFirst, func(p orchestrator.Progress) { steps = append(steps, p) })
		stopFail()
		if err == nil || !strings.Contains(err.Error(), "InvalidImageName") {
			t.Fatalf("failed first deploy = %v, want InvalidImageName", err)
		}
		if slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
			t.Errorf("failed first deploy emitted RollingBack: %+v", steps)
		}
		if _, err := admin.AppsV1().Deployments(ns).Get(ctx, "broken", metav1.GetOptions{}); err != nil {
			t.Errorf("failed first deploy did not leave Deployment/broken for inspection: %v", err)
		}
		ings, _ := admin.NetworkingV1().Ingresses(ns).List(ctx, metav1.ListOptions{})
		if len(ings.Items) != 0 {
			t.Errorf("failed first deploy committed Ingresses: %v", ings.Items)
		}
		crons, _ := admin.BatchV1().CronJobs(ns).List(ctx, metav1.ListOptions{})
		if len(crons.Items) != 0 {
			t.Errorf("failed first deploy committed CronJobs: %v", crons.Items)
		}
		cm, err := admin.CoreV1().ConfigMaps(ns).Get(ctx, k3s.RecordOf(name), metav1.GetOptions{})
		if err != nil || cm.Data["default-hosts"] != "" || cm.Labels["moostack.dev/default-hosts"] != "" {
			t.Errorf("failed first deploy exposed default-hosts on record: %+v, %v", cm, err)
		}

		fixed := model.App{
			Project: projectOf(name), Environment: environmentOf(name), Name: name, Domain: "c1.example.test",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		stopOK := keep(t, func(ctx context.Context) error {
			return setPods(ctx, ns, "moostack.dev/container=web", isReady)
		})
		defer stopOK()
		if err := b.Deploy(within(t, time.Minute), fixed, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("deploy removing previously broken container failed: %v", err)
		}
		if _, err := admin.AppsV1().Deployments(ns).Get(ctx, "broken", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("previously broken Deployment was not pruned in Phase 2: %v", err)
		}
	})
}
