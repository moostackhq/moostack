package k3s_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

func TestExecLookupOnRealAPIResolvesWorkloadsPodsAndRefusals(t *testing.T) {
	t.Parallel()
	b, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("missing app and empty command", func(t *testing.T) {
		t.Parallel()
		missing := model.AppRef{Project: "acme", Environment: "main", Name: unique("noapp")}
		if err := b.Exec(within(t, time.Minute), missing, orchestrator.ExecOptions{}); err == nil {
			t.Errorf("Exec with empty command: want error")
		}
		if err := b.Exec(within(t, time.Minute), missing, orchestrator.ExecOptions{Command: []string{"true"}}); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Exec on missing app: %v, want ErrNoApp", err)
		}
	})

	t.Run("cron-only app returns ErrNoContainers and cron pod returns InstanceIsCron", func(t *testing.T) {
		t.Parallel()
		ctx := within(t, time.Minute)
		name := unique("cronexec")
		app := model.AppRef{Project: "acme", Environment: "main", Name: name}
		nsName := createAppNamespace(t, app)

		cj, err := admin.BatchV1().CronJobs(nsName).Create(ctx, &batchv1.CronJob{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "cleanup",
				Labels: map[string]string{appLabel: name, "moostack.dev/cron": "cleanup"},
			},
			Spec: batchv1.CronJobSpec{
				Schedule: "0 3 * * *",
				JobTemplate: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{appLabel: name, "moostack.dev/cron": "cleanup"}},
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Containers:    []corev1.Container{{Name: "cleanup", Image: "busybox"}},
							},
						},
					},
				},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		job, err := admin.BatchV1().Jobs(nsName).Create(ctx, &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "cleanup-run",
				Labels:          map[string]string{appLabel: name, "moostack.dev/cron": "cleanup"},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "CronJob", Name: cj.Name, UID: cj.UID, Controller: ptr.To(true)}},
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers:    []corev1.Container{{Name: "cleanup", Image: "busybox"}},
					},
				},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cronPod, err := admin.CoreV1().Pods(nsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "cleanup-pod",
				Labels:          map[string]string{appLabel: name, "moostack.dev/cron": "cleanup"},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID, Controller: ptr.To(true)}},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: "cleanup", Image: "busybox"}},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setPodContainerStatuses(t, ctx, nsName, cronPod.Name, nil, []corev1.ContainerStatus{{
			Name:  "cleanup",
			Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}})

		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Command: []string{"true"}}); !errors.Is(err, orchestrator.ErrNoContainers) {
			t.Errorf("Exec on cron-only app: %v, want ErrNoContainers", err)
		}
		var ie *orchestrator.InstanceError
		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Instance: "cleanup-pod", Command: []string{"true"}}); !errors.As(err, &ie) || ie.Reason != orchestrator.InstanceIsCron {
			t.Errorf("Exec on cron pod: %v, want InstanceIsCron", err)
		}
	})

	t.Run("multi-container ambiguity, unknown container, pending pod, init pre-start, and terminating pod", func(t *testing.T) {
		t.Parallel()
		ctx := within(t, time.Minute)
		name := unique("multiexec")
		app := model.AppRef{Project: "acme", Environment: "main", Name: name}
		nsName := createAppNamespace(t, app)

		for _, c := range []string{"worker", "web"} {
			_, err := admin.AppsV1().Deployments(nsName).Create(ctx, &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:   c,
					Labels: map[string]string{appLabel: name, "moostack.dev/container": c},
				},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr.To(int32(1)),
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": c}},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": c, appLabel: name, "moostack.dev/container": c}},
						Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: c, Image: "busybox"}}},
					},
				},
			}, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
		}

		if _, err := admin.CoreV1().Pods(nsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "web-pending",
				Labels: map[string]string{appLabel: name, "moostack.dev/container": "web"},
			},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "pre-start", Image: "busybox"}},
				Containers:     []corev1.Container{{Name: "web", Image: "busybox"}},
			},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		setPodContainerStatuses(t, ctx, nsName, "web-pending", []corev1.ContainerStatus{{
			Name:  "pre-start",
			Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}}, nil)

		if _, err := admin.CoreV1().Pods(nsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "web-stopping",
				Labels:     map[string]string{appLabel: name, "moostack.dev/container": "web"},
				Finalizers: []string{"test.moostack.dev/hold"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "busybox"}}},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			p, err := admin.CoreV1().Pods(nsName).Get(context.Background(), "web-stopping", metav1.GetOptions{})
			if err == nil && len(p.Finalizers) > 0 {
				p.Finalizers = nil
				_, _ = admin.CoreV1().Pods(nsName).Update(context.Background(), p, metav1.UpdateOptions{})
			}
		})
		setPodContainerStatuses(t, ctx, nsName, "web-stopping", nil, []corev1.ContainerStatus{{
			Name:  "web",
			Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}})
		if err := admin.CoreV1().Pods(nsName).Delete(ctx, "web-stopping", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}

		var amb *orchestrator.AmbiguousContainerError
		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Command: []string{"true"}}); !errors.As(err, &amb) || !slices.Equal(amb.Containers, []string{"web", "worker"}) {
			t.Errorf("ambiguous: %v, want [web worker]", err)
		}

		var unk *orchestrator.UnknownContainerError
		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Container: "db", Command: []string{"true"}}); !errors.As(err, &unk) || !slices.Equal(unk.Containers, []string{"web", "worker"}) {
			t.Errorf("unknown container: %v, want [web worker]", err)
		}

		var noRep *orchestrator.NoRunningReplicasError
		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Container: "web", Command: []string{"true"}}); !errors.As(err, &noRep) || noRep.Container != "web" || !errors.Is(err, orchestrator.ErrNoReplicas) {
			t.Errorf("no running replicas: %v, want NoRunningReplicasError{web}", err)
		}

		var pendingErr *orchestrator.InstanceError
		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Instance: "web-pending", Command: []string{"true"}}); !errors.As(err, &pendingErr) || pendingErr.Reason != orchestrator.InstanceNotRunning {
			t.Errorf("pending pod with running pre-start init container: %v, want InstanceNotRunning", err)
		}

		var mismatchErr *orchestrator.InstanceError
		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Container: "worker", Instance: "web-pending", Command: []string{"true"}}); !errors.As(err, &mismatchErr) || mismatchErr.Reason != orchestrator.InstanceContainerMismatch || mismatchErr.ActualContainer != "web" {
			t.Errorf("container mismatch: %v, want InstanceContainerMismatch actual=web", err)
		}

		var termErr *orchestrator.InstanceError
		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Instance: "web-stopping", Command: []string{"true"}}); !errors.As(err, &termErr) || termErr.Reason != orchestrator.InstanceTerminating {
			t.Errorf("terminating pod: %v, want InstanceTerminating", err)
		}
	})

	t.Run("deleting namespace marks replicas terminating", func(t *testing.T) {
		t.Parallel()
		ctx := within(t, time.Minute)
		name := unique("termns")
		app := model.AppRef{Project: "acme", Environment: "main", Name: name}
		nsName := "acme-main-" + name
		_, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: nsName,
				Labels: map[string]string{
					"moostack.dev/project":     app.Project,
					"moostack.dev/environment": app.Environment,
					appLabel:                   app.Name,
				},
			},
			Spec: corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"test.moostack.dev/hold"}},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ns, err := admin.CoreV1().Namespaces().Get(context.Background(), nsName, metav1.GetOptions{})
			if err == nil && len(ns.Spec.Finalizers) > 0 {
				ns.Spec.Finalizers = nil
				_, _ = admin.CoreV1().Namespaces().Finalize(context.Background(), ns, metav1.UpdateOptions{})
			}
		})
		_, err = admin.AppsV1().Deployments(nsName).Create(ctx, &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{appLabel: name, "moostack.dev/container": "web"}},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To(int32(1)),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web", appLabel: name, "moostack.dev/container": "web"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "busybox"}}},
				},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := admin.CoreV1().Pods(nsName).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "web-live", Labels: map[string]string{appLabel: name, "moostack.dev/container": "web"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "busybox"}}},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		setPodContainerStatuses(t, ctx, nsName, "web-live", nil, []corev1.ContainerStatus{{
			Name:  "web",
			Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
		}})
		if err := admin.CoreV1().Namespaces().Delete(ctx, nsName, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}

		var termErr *orchestrator.InstanceError
		if err := b.Exec(within(t, time.Minute), app, orchestrator.ExecOptions{Instance: "web-live", Command: []string{"true"}}); !errors.As(err, &termErr) || termErr.Reason != orchestrator.InstanceTerminating {
			t.Errorf("pod in deleting namespace: %v, want InstanceTerminating", err)
		}
	})
}

func setPodContainerStatuses(t *testing.T, ctx context.Context, nsName, podName string, initStatuses, statuses []corev1.ContainerStatus) {
	t.Helper()
	err := retry(ctx, func() error {
		p, err := admin.CoreV1().Pods(nsName).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		p.Status.InitContainerStatuses = initStatuses
		p.Status.ContainerStatuses = statuses
		_, err = admin.CoreV1().Pods(nsName).UpdateStatus(ctx, p, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
