package orchestrator_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestSelectExecTargetContainerAndReplicaSelection(t *testing.T) {
	t.Parallel()
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	t3 := t2.Add(time.Minute)

	t.Run("zero deployed containers returns ErrNoContainers", func(t *testing.T) {
		t.Parallel()
		_, err := orchestrator.SelectExecTarget(nil, nil, "", "")
		if !errors.Is(err, orchestrator.ErrNoContainers) {
			t.Fatalf("err = %v, want ErrNoContainers", err)
		}
		_, err = orchestrator.SelectExecTarget([]string{}, nil, "web", "")
		if !errors.Is(err, orchestrator.ErrNoContainers) {
			t.Fatalf("with wantContainer: err = %v, want ErrNoContainers", err)
		}
	})

	t.Run("single deployed container auto-selects", func(t *testing.T) {
		t.Parallel()
		got, err := orchestrator.SelectExecTarget(
			[]string{"web"},
			[]orchestrator.ExecReplica{{Instance: "web-1", Container: "web", Running: true, Ready: true, Started: t1}},
			"", "",
		)
		if err != nil || got.Instance != "web-1" || got.Container != "web" {
			t.Fatalf("got = %+v, err = %v", got, err)
		}
	})

	t.Run("multi-container without selector returns sorted AmbiguousContainerError", func(t *testing.T) {
		t.Parallel()
		_, err := orchestrator.SelectExecTarget(
			[]string{"worker", "api", "web", "api"},
			[]orchestrator.ExecReplica{{Instance: "web-1", Container: "web", Running: true, Ready: true, Started: t1}},
			"", "",
		)
		var amb *orchestrator.AmbiguousContainerError
		if !errors.As(err, &amb) || !slices.Equal(amb.Containers, []string{"api", "web", "worker"}) {
			t.Fatalf("err = %v, want AmbiguousContainerError [api web worker]", err)
		}
	})

	t.Run("unknown container returns sorted UnknownContainerError", func(t *testing.T) {
		t.Parallel()
		_, err := orchestrator.SelectExecTarget(
			[]string{"worker", "web"},
			[]orchestrator.ExecReplica{{Instance: "web-1", Container: "web", Running: true, Ready: true, Started: t1}},
			"db", "",
		)
		var unk *orchestrator.UnknownContainerError
		if !errors.As(err, &unk) || unk.Container != "db" || !slices.Equal(unk.Containers, []string{"web", "worker"}) {
			t.Fatalf("err = %v, want UnknownContainerError db [web worker]", err)
		}
	})

	t.Run("known container with no eligible running replicas returns NoRunningReplicasError unwrapping ErrNoReplicas", func(t *testing.T) {
		t.Parallel()
		_, err := orchestrator.SelectExecTarget(
			[]string{"web", "worker"},
			[]orchestrator.ExecReplica{
				{Instance: "web-term", Container: "web", Running: true, Ready: true, Terminating: true, Started: t2},
				{Instance: "web-wait", Container: "web", Running: false, Ready: false, Started: t1},
				{Instance: "web-cron", Container: "web", Running: true, Ready: true, Cron: true, Started: t3},
				{Instance: "worker-1", Container: "worker", Running: true, Ready: true, Started: t1},
			},
			"web", "",
		)
		var noRep *orchestrator.NoRunningReplicasError
		if !errors.As(err, &noRep) || noRep.Container != "web" || !errors.Is(err, orchestrator.ErrNoReplicas) {
			t.Fatalf("err = %v, want NoRunningReplicasError{web} wrapping ErrNoReplicas", err)
		}
	})

	t.Run("running-but-not-ready replica is eligible when no ready replica exists", func(t *testing.T) {
		t.Parallel()
		got, err := orchestrator.SelectExecTarget(
			[]string{"web"},
			[]orchestrator.ExecReplica{
				{Instance: "web-unready", Container: "web", Running: true, Ready: false, Started: t1},
			},
			"", "",
		)
		if err != nil || got.Instance != "web-unready" {
			t.Fatalf("got = %+v, err = %v", got, err)
		}
	})

	t.Run("deterministic priority: ready before not-ready, newest started, then instance name ascending", func(t *testing.T) {
		t.Parallel()
		got, err := orchestrator.SelectExecTarget(
			[]string{"web"},
			[]orchestrator.ExecReplica{
				{Instance: "web-unready-newest", Container: "web", Running: true, Ready: false, Started: t3},
				{Instance: "web-ready-old", Container: "web", Running: true, Ready: true, Started: t1},
				{Instance: "web-ready-b", Container: "web", Running: true, Ready: true, Started: t2},
				{Instance: "web-ready-a", Container: "web", Running: true, Ready: true, Started: t2},
				{Instance: "web-terminating", Container: "web", Running: true, Ready: true, Terminating: true, Started: t3},
			},
			"web", "",
		)
		if err != nil || got.Instance != "web-ready-a" {
			t.Fatalf("got = %+v, err = %v, want web-ready-a", got, err)
		}
	})
}

func TestSelectExecTargetByInstance(t *testing.T) {
	t.Parallel()
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	replicas := []orchestrator.ExecReplica{
		{Instance: "web-1", Container: "web", Running: true, Ready: false, Started: t1},
		{Instance: "api-1", Container: "api", Running: true, Ready: true, Started: t1},
		{Instance: "cron-1", Container: "cleanup", Running: true, Ready: true, Cron: true, Started: t1},
		{Instance: "term-1", Container: "web", Running: true, Ready: true, Terminating: true, Started: t1},
		{Instance: "wait-1", Container: "web", Running: false, Ready: false},
	}

	t.Run("infers container without --container even on multi-container app and allows not-ready", func(t *testing.T) {
		t.Parallel()
		got, err := orchestrator.SelectExecTarget([]string{"web", "api"}, replicas, "", "web-1")
		if err != nil || got.Instance != "web-1" || got.Container != "web" {
			t.Fatalf("got = %+v, err = %v", got, err)
		}
	})

	t.Run("accepts matching --container and --instance", func(t *testing.T) {
		t.Parallel()
		got, err := orchestrator.SelectExecTarget([]string{"web", "api"}, replicas, "api", "api-1")
		if err != nil || got.Instance != "api-1" || got.Container != "api" {
			t.Fatalf("got = %+v, err = %v", got, err)
		}
	})

	for name, tc := range map[string]struct {
		container string
		instance  string
		want      orchestrator.InstanceErrorReason
		actual    string
	}{
		"not found":          {"", "missing", orchestrator.InstanceNotFound, ""},
		"cron job":           {"", "cron-1", orchestrator.InstanceIsCron, ""},
		"terminating":        {"", "term-1", orchestrator.InstanceTerminating, ""},
		"not running":        {"", "wait-1", orchestrator.InstanceNotRunning, ""},
		"container mismatch": {"web", "api-1", orchestrator.InstanceContainerMismatch, "api"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := orchestrator.SelectExecTarget([]string{"web", "api"}, replicas, tc.container, tc.instance)
			var ie *orchestrator.InstanceError
			if !errors.As(err, &ie) || ie.Reason != tc.want || ie.Instance != tc.instance || ie.ActualContainer != tc.actual {
				t.Fatalf("err = %#v, want reason=%v instance=%q actual=%q", err, tc.want, tc.instance, tc.actual)
			}
		})
	}
}
