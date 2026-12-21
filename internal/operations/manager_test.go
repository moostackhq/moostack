package operations_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func openOpStore(t *testing.T) *sqlite.Store {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "ops.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestManagerLockContentionRevisionCASAndIdempotency(t *testing.T) {
	st := openOpStore(t)
	ctx := t.Context()

	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
		UpdatedAt: time.Now().UTC(),
	}, 0); err != nil {
		t.Fatal(err)
	}

	mgr := operations.New(st, "boot-1",
		operations.WithLeaseTTL(300*time.Millisecond),
		operations.WithHeartbeatInterval(50*time.Millisecond),
	)
	t.Cleanup(func() { mgr.Shutdown(context.Background()) })

	badRev := int64(99)
	if _, _, err := mgr.Start(ctx, operations.StartRequest{
		Kind:             "cluster.apply",
		IdempotencyKey:   "k-bad",
		ExpectedRevision: &badRev,
	}, func(context.Context, *operations.Handle) error { return nil }); !errors.Is(err, store.ErrRevisionMismatch) {
		t.Fatalf("wrong revision err = %v, want ErrRevisionMismatch", err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var runs atomic.Int32
	rev1 := int64(1)

	reqCtx, cancelReq := context.WithCancel(ctx)
	op1, dedup, err := mgr.Start(reqCtx, operations.StartRequest{
		Kind:             "cluster.apply",
		IdempotencyKey:   "k-1",
		ExpectedRevision: &rev1,
	}, func(opCtx context.Context, h *operations.Handle) error {
		runs.Add(1)
		close(started)
		if err := h.Checkpoint(opCtx, store.OperationStage{Name: "apply", Status: "running"}); err != nil {
			return err
		}
		<-release
		return h.Checkpoint(opCtx, store.OperationStage{Name: "apply", Status: "done", Checkpointed: true})
	})
	if err != nil {
		t.Fatalf("Start(op1): %v", err)
	}
	if dedup {
		t.Fatalf("op1 unexpectedly deduplicated")
	}
	<-started

	cancelReq()

	if _, _, err := mgr.Start(ctx, operations.StartRequest{
		Kind:           "cluster.apply",
		IdempotencyKey: "k-2",
	}, func(context.Context, *operations.Handle) error { return nil }); !errors.Is(err, store.ErrLockHeld) {
		t.Fatalf("concurrent Start err = %v, want ErrLockHeld", err)
	}

	op1Retry, dedupRetry, err := mgr.Start(ctx, operations.StartRequest{
		Kind:             "cluster.apply",
		IdempotencyKey:   "k-1",
		ExpectedRevision: &badRev,
	}, func(context.Context, *operations.Handle) error {
		runs.Add(100)
		return nil
	})
	if err != nil {
		t.Fatalf("Start(retry k-1): %v", err)
	}
	if !dedupRetry || op1Retry.ID != op1.ID {
		t.Fatalf("retry = (%+v, dedup=%t), want ID=%s dedup=true", op1Retry, dedupRetry, op1.ID)
	}

	time.Sleep(450 * time.Millisecond)
	close(release)

	events, unsub, err := mgr.Subscribe(ctx, op1.ID, 0)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer unsub()
	var got []store.OperationEvent
	for ev := range events {
		got = append(got, ev)
	}
	if len(got) == 0 {
		t.Fatal("Subscribe yielded zero events")
	}

	finalOp, err := mgr.Get(ctx, op1.ID)
	if err != nil {
		t.Fatalf("Get(op1): %v", err)
	}
	if finalOp.Status != store.OpSucceeded {
		t.Fatalf("finalOp.Status = %q (err=%q), want succeeded", finalOp.Status, finalOp.Error)
	}
	if runs.Load() != 1 {
		t.Errorf("RunFunc invoked %d times, want 1", runs.Load())
	}
}

func TestManagerLeaseLossCancelsOperationContextWithErrLockLost(t *testing.T) {
	st := openOpStore(t)
	ctx := t.Context()

	mgr := operations.New(st, "boot-1",
		operations.WithLeaseTTL(250*time.Millisecond),
		operations.WithHeartbeatInterval(40*time.Millisecond),
	)
	t.Cleanup(func() { mgr.Shutdown(context.Background()) })

	started := make(chan struct{})
	lockLostSeen := make(chan bool, 1)

	op, _, err := mgr.Start(ctx, operations.StartRequest{
		Kind:           "cluster.apply",
		IdempotencyKey: "k-loss",
	}, func(opCtx context.Context, _ *operations.Handle) error {
		close(started)
		<-opCtx.Done()
		lockLostSeen <- orchestrator.IsLockLost(opCtx, opCtx.Err())
		return context.Cause(opCtx)
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-started

	if err := st.ReleaseOperationLock(ctx, op.ID, "boot-1"); err != nil {
		t.Fatalf("ReleaseOperationLock: %v", err)
	}

	select {
	case lost := <-lockLostSeen:
		if !lost {
			t.Fatal("operation cancelled but orchestrator.IsLockLost returned false")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("operation context was not cancelled after lease loss")
	}

	ch, unsub, err := mgr.Subscribe(ctx, op.ID, 0)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer unsub()
	for range ch {
	}

	finalOp, err := mgr.Get(ctx, op.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if finalOp.Status != store.OpFailed {
		t.Errorf("finalOp.Status = %q, want failed", finalOp.Status)
	}
}

func TestManagerSubscribeReplayAndReconnectWithoutLossOrDuplicates(t *testing.T) {
	st := openOpStore(t)
	ctx := t.Context()

	mgr := operations.New(st, "boot-1")
	t.Cleanup(func() { mgr.Shutdown(context.Background()) })

	gate := make(chan struct{})
	firstEmitted := make(chan struct{})
	op, _, err := mgr.Start(ctx, operations.StartRequest{
		Kind: "app.deploy",
	}, func(opCtx context.Context, h *operations.Handle) error {
		if err := h.Emit(opCtx, "progress", map[string]string{"step": "1"}); err != nil {
			return err
		}
		close(firstEmitted)
		<-gate
		if err := h.Emit(opCtx, "progress", map[string]string{"step": "2"}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-firstEmitted

	subCtx1, cancel1 := context.WithCancel(ctx)
	ch1, unsub1, err := mgr.Subscribe(subCtx1, op.ID, 0)
	if err != nil {
		t.Fatalf("Subscribe(1): %v", err)
	}
	ev1, ok := <-ch1
	if !ok {
		t.Fatal("Subscribe(1) closed before receiving first event")
	}
	cancel1()
	unsub1()

	close(gate)

	ch2, unsub2, err := mgr.Subscribe(ctx, op.ID, ev1.Seq)
	if err != nil {
		t.Fatalf("Subscribe(2): %v", err)
	}
	defer unsub2()

	var rest []store.OperationEvent
	for ev := range ch2 {
		if ev.Seq <= ev1.Seq {
			t.Errorf("reconnected stream repeated seq %d <= %d", ev.Seq, ev1.Seq)
		}
		rest = append(rest, ev)
	}
	if len(rest) < 2 {
		t.Fatalf("reconnected stream got %d events (%+v), want progress(2) + done", len(rest), rest)
	}
	if rest[len(rest)-1].Type != "done" {
		t.Errorf("last event type = %q, want done", rest[len(rest)-1].Type)
	}
}

func TestManagerRecoverMarksStaleRunningInterruptedAndAllowsRetry(t *testing.T) {
	st := openOpStore(t)
	ctx := t.Context()

	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-crashed",
		IdempotencyKey: "k-crashed",
		Kind:           "cluster.apply",
		BootID:         "boot-old",
		Now:            time.Now().UTC(),
		LeaseTTL:       time.Minute,
	}); err != nil {
		t.Fatal(err)
	}

	mgr := operations.New(st, "boot-new")
	t.Cleanup(func() { mgr.Shutdown(context.Background()) })

	n, err := mgr.Recover(ctx)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if n != 1 {
		t.Fatalf("Recover count = %d, want 1", n)
	}
	got, err := mgr.Get(ctx, "op-crashed")
	if err != nil {
		t.Fatalf("Get(op-crashed): %v", err)
	}
	if got.Status != store.OpInterrupted {
		t.Errorf("status = %q, want interrupted", got.Status)
	}

	op2, _, err := mgr.Start(ctx, operations.StartRequest{
		Kind:           "cluster.apply",
		IdempotencyKey: "k-retry-clean",
	}, func(context.Context, *operations.Handle) error { return nil })
	if err != nil {
		t.Fatalf("Start after Recover: %v", err)
	}
	ch, unsub, err := mgr.Subscribe(ctx, op2.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unsub()
	for range ch {
	}
	final, err := mgr.Get(ctx, op2.ID)
	if err != nil || final.Status != store.OpSucceeded {
		t.Fatalf("final after retry = %+v (err=%v), want succeeded", final, err)
	}
}

type failingRenewStore struct {
	store.Store
}

func (f failingRenewStore) RenewOperationLock(context.Context, string, string, time.Time, time.Duration) (store.OperationLock, error) {
	return store.OperationLock{}, errors.New("transient store error")
}

func TestManagerWithOffsetClockCancelsLeaseOnVirtualExpiry(t *testing.T) {
	st := failingRenewStore{Store: openOpStore(t)}
	ctx := t.Context()

	clock := func() time.Time {
		return time.Now().UTC().Add(time.Hour)
	}

	mgr := operations.New(st, "boot-clock",
		operations.WithClock(clock),
		operations.WithLeaseTTL(80*time.Millisecond),
		operations.WithHeartbeatInterval(25*time.Millisecond),
	)
	t.Cleanup(func() { mgr.Shutdown(context.Background()) })

	lostCh := make(chan bool, 1)
	if _, _, err := mgr.Start(ctx, operations.StartRequest{
		Kind:           "cluster.apply",
		IdempotencyKey: "k-offset-clock",
	}, func(opCtx context.Context, _ *operations.Handle) error {
		<-opCtx.Done()
		lostCh <- orchestrator.IsLockLost(opCtx, opCtx.Err())
		return context.Cause(opCtx)
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	select {
	case lost := <-lostCh:
		if !lost {
			t.Fatal("orchestrator.IsLockLost = false, want true")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("operation context was not cancelled on virtual lease expiry")
	}
}

type slowRenewStore struct {
	store.Store
	delay time.Duration
}

func (s slowRenewStore) RenewOperationLock(ctx context.Context, opID, bootID string, now time.Time, leaseTTL time.Duration) (store.OperationLock, error) {
	select {
	case <-time.After(s.delay):
		return s.Store.RenewOperationLock(ctx, opID, bootID, now, leaseTTL)
	case <-ctx.Done():
		return store.OperationLock{}, ctx.Err()
	}
}

type failStagesStore struct {
	store.Store
	fail atomic.Bool
}

func (f *failStagesStore) UpdateOperationStages(ctx context.Context, id string, stages []store.OperationStage, now time.Time) error {
	if f.fail.Load() {
		return errors.New("injected stage write error")
	}
	return f.Store.UpdateOperationStages(ctx, id, stages, now)
}

func TestManagerSlowRenewCancelsBeforeExpiryAndCheckpointFailureIsNotPersisted(t *testing.T) {
	t.Run("slow renew capped at lease expiry", func(t *testing.T) {
		st := slowRenewStore{Store: openOpStore(t), delay: 3 * time.Second}
		mgr := operations.New(st, "boot-slow",
			operations.WithLeaseTTL(90*time.Millisecond),
			operations.WithHeartbeatInterval(25*time.Millisecond),
		)
		t.Cleanup(func() { mgr.Shutdown(context.Background()) })

		lostAt := make(chan time.Duration, 1)
		start := time.Now()
		if _, _, err := mgr.Start(t.Context(), operations.StartRequest{
			Kind:           "cluster.apply",
			IdempotencyKey: "k-slow-renew",
		}, func(opCtx context.Context, _ *operations.Handle) error {
			<-opCtx.Done()
			if orchestrator.IsLockLost(opCtx, opCtx.Err()) {
				lostAt <- time.Since(start)
			}
			return context.Cause(opCtx)
		}); err != nil {
			t.Fatalf("Start: %v", err)
		}

		select {
		case d := <-lostAt:
			if d > 500*time.Millisecond {
				t.Fatalf("lock lost after %s, want prompt cancellation near 90ms lease TTL", d)
			}
		case <-time.After(time.Second):
			t.Fatal("slow renew delayed lock-loss cancellation past expiry")
		}
	})

	t.Run("failed checkpoint not persisted on finish and post-shutdown start refused", func(t *testing.T) {
		fst := &failStagesStore{Store: openOpStore(t)}
		mgr := operations.New(fst, "boot-cp")

		fst.fail.Store(true)
		op, _, err := mgr.Start(t.Context(), operations.StartRequest{
			Kind:           "cluster.apply",
			IdempotencyKey: "k-cp-fail",
		}, func(opCtx context.Context, h *operations.Handle) error {
			if err := h.Checkpoint(opCtx, store.OperationStage{Name: "unpersisted", Status: "done"}); err == nil {
				return errors.New("expected checkpoint failure")
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		ch, unsub, err := mgr.Subscribe(t.Context(), op.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		for range ch {
		}
		unsub()

		got, err := mgr.Get(t.Context(), op.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Stages) != 0 {
			t.Fatalf("failed checkpoint leaked into persisted stages: %+v", got.Stages)
		}

		mgr.Shutdown(t.Context())
		if _, _, err := mgr.Start(t.Context(), operations.StartRequest{Kind: "cluster.apply"}, func(context.Context, *operations.Handle) error { return nil }); !errors.Is(err, operations.ErrManagerClosed) {
			t.Fatalf("Start after Shutdown err = %v, want ErrManagerClosed", err)
		}
	})
}

func TestRunSyncRequestPreconditionsAndLockRelease(t *testing.T) {
	st := openOpStore(t)
	mgr := operations.New(st, "boot-sync", operations.WithLeaseTTL(5*time.Second))
	defer mgr.Shutdown(t.Context())

	if err := mgr.RunSyncRequest(t.Context(), operations.StartRequest{
		Kind:           "node.cancel-remove",
		IdempotencyKey: "k1",
	}, func(context.Context) error { return nil }); err == nil {
		t.Fatal("RunSyncRequest with IdempotencyKey succeeded, want error")
	}

	wrongRev := int64(99)
	if err := mgr.RunSyncRequest(t.Context(), operations.StartRequest{
		Kind:             "node.cancel-remove",
		ExpectedRevision: &wrongRev,
	}, func(context.Context) error { return nil }); !errors.Is(err, store.ErrRevisionMismatch) {
		t.Fatalf("RunSyncRequest wrong revision err = %v, want ErrRevisionMismatch", err)
	}

	curRev := int64(0)
	if err := mgr.RunSyncRequest(t.Context(), operations.StartRequest{
		Kind:             "node.cancel-remove",
		ExpectedRevision: &curRev,
	}, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("RunSyncRequest: %v", err)
	}
	if lock, err := st.GetOperationLock(t.Context()); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("operation lock after RunSyncRequest = (%+v, %v), want ErrNotFound", lock, err)
	}

	if err := mgr.RunSyncRequest(t.Context(), operations.StartRequest{
		Kind:             "node.cancel-remove",
		ExpectedRevision: &curRev,
	}, func(context.Context) error { return errors.New("boom") }); err == nil || err.Error() != "boom" {
		t.Fatalf("RunSyncRequest error = %v, want boom", err)
	}
	if lock, err := st.GetOperationLock(t.Context()); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("operation lock after error = (%+v, %v), want ErrNotFound", lock, err)
	}

	if err := mgr.RunSyncRequest(t.Context(), operations.StartRequest{
		Kind:             "node.cancel-remove",
		ExpectedRevision: &curRev,
	}, func(context.Context) error { panic("sync-panic") }); err == nil {
		t.Fatal("RunSyncRequest panic returned nil")
	}
	if lock, err := st.GetOperationLock(t.Context()); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("operation lock after panic = (%+v, %v), want ErrNotFound", lock, err)
	}

	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := mgr.RunSyncRequest(cancelCtx, operations.StartRequest{
		Kind:             "node.cancel-remove",
		ExpectedRevision: &curRev,
	}, func(context.Context) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunSyncRequest canceled = %v, want Canceled", err)
	}
	if lock, err := st.GetOperationLock(t.Context()); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("operation lock after cancel = (%+v, %v), want ErrNotFound", lock, err)
	}
}

type failingFinishStore struct {
	store.Store
	failFinish  atomic.Int32
	failRelease atomic.Bool
	finishCalls atomic.Int32
	onFinish    atomic.Pointer[func(ctx context.Context)]
}

func (f *failingFinishStore) FinishOperation(ctx context.Context, id, bootID string, status store.OperationStatus, opErr string, stages []store.OperationStage, now time.Time) error {
	f.finishCalls.Add(1)
	if fn := f.onFinish.Load(); fn != nil && *fn != nil {
		(*fn)(ctx)
	}
	if rem := f.failFinish.Load(); rem != 0 {
		if rem > 0 {
			f.failFinish.Add(-1)
		}
		return errors.New("injected finish error")
	}
	return f.Store.FinishOperation(ctx, id, bootID, status, opErr, stages, now)
}

func (f *failingFinishStore) ReleaseOperationLock(ctx context.Context, opID, bootID string) error {
	if f.failRelease.Load() {
		return errors.New("injected release error")
	}
	return f.Store.ReleaseOperationLock(ctx, opID, bootID)
}

func TestRunSyncFinalizationFailureReportsErrorAndReleasesLock(t *testing.T) {
	t.Run("transient finish failure recovers on retry", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(1)
		mgr := operations.New(fst, "boot-fin-retry", operations.WithLeaseTTL(5*time.Second))
		defer mgr.Shutdown(t.Context())

		if err := mgr.RunSync(t.Context(), "test.sync", func(context.Context) error { return nil }); err != nil {
			t.Fatalf("RunSync with transient FinishOperation error = %v, want nil", err)
		}
		if lock, err := fst.GetOperationLock(t.Context()); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("operation lock after retry = (%+v, %v), want ErrNotFound", lock, err)
		}
	})

	t.Run("persistent finish failure returns error and releases lock", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		mgr := operations.New(fst, "boot-fin-fail", operations.WithLeaseTTL(5*time.Second))
		defer mgr.Shutdown(t.Context())

		err := mgr.RunSync(t.Context(), "test.sync", func(context.Context) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "finalizing operation") {
			t.Fatalf("RunSync with persistent FinishOperation error = %v, want finalization error", err)
		}
		if lock, lerr := fst.GetOperationLock(t.Context()); !errors.Is(lerr, store.ErrNotFound) {
			t.Fatalf("operation lock left held after FinishOperation failure: (%+v, %v)", lock, lerr)
		}
	})

	t.Run("persistent finish and release failure never reports success", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		fst.failRelease.Store(true)
		mgr := operations.New(fst, "boot-fin-both-fail", operations.WithLeaseTTL(5*time.Second))
		defer mgr.Shutdown(t.Context())

		err := mgr.RunSync(t.Context(), "test.sync", func(context.Context) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "finalizing operation") {
			t.Fatalf("RunSync with persistent Finish+Release errors = %v, want finalization error", err)
		}
	})

	t.Run("runErr and finishErr are joined", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		mgr := operations.New(fst, "boot-fin-join", operations.WithLeaseTTL(5*time.Second))
		defer mgr.Shutdown(t.Context())

		sentinel := errors.New("operation failed")
		err := mgr.RunSync(t.Context(), "test.sync", func(context.Context) error { return sentinel })
		if !errors.Is(err, sentinel) || !strings.Contains(err.Error(), "finalizing operation") {
			t.Fatalf("RunSync(runErr + finishErr) = %v, want both joined", err)
		}
		if lock, lerr := fst.GetOperationLock(t.Context()); !errors.Is(lerr, store.ErrNotFound) {
			t.Fatalf("operation lock left held: (%+v, %v)", lock, lerr)
		}
	})

	t.Run("async Start retries FinishOperation and releases lock", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(1)
		mgr := operations.New(fst, "boot-async-fin", operations.WithLeaseTTL(5*time.Second))
		defer mgr.Shutdown(t.Context())

		op, _, err := mgr.Start(t.Context(), operations.StartRequest{
			Kind:           "test.async",
			IdempotencyKey: "k-async-fin-retry",
		}, func(context.Context, *operations.Handle) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		ch, unsub, err := mgr.Subscribe(t.Context(), op.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		for range ch {
		}
		unsub()
		got, err := mgr.Get(t.Context(), op.ID)
		if err != nil || got.Status != store.OpSucceeded {
			t.Fatalf("async op after transient finish retry = %+v (err=%v), want succeeded", got, err)
		}
		if lock, lerr := fst.GetOperationLock(t.Context()); !errors.Is(lerr, store.ErrNotFound) {
			t.Fatalf("operation lock left held after async op: (%+v, %v)", lock, lerr)
		}
	})

	t.Run("repeated finish failures finalize asynchronously once database writes recover", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		mgr := operations.New(fst, "boot-bg-fin", operations.WithLeaseTTL(5*time.Second))
		defer mgr.Shutdown(t.Context())

		if err := mgr.RunSync(t.Context(), "test.sync", func(context.Context) error { return nil }); err == nil {
			t.Fatal("RunSync with persistent FinishOperation error = nil, want error")
		}
		ops, err := mgr.List(t.Context(), 10)
		if err != nil || len(ops) != 1 {
			t.Fatalf("List = (%+v, %v), want 1 op", ops, err)
		}
		if ops[0].Status != store.OpRunning {
			t.Fatalf("initial op status = %q, want running before recovery", ops[0].Status)
		}

		fst.failFinish.Store(0)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			got, gerr := mgr.Get(t.Context(), ops[0].ID)
			if gerr == nil && got.Status == store.OpSucceeded {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		got, _ := mgr.Get(t.Context(), ops[0].ID)
		t.Fatalf("op remained %q after database recovered, want succeeded", got.Status)
	})

	t.Run("async operation with repeated finish failures wakes subscriber once writes recover", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		mgr := operations.New(fst, "boot-async-bg-fin", operations.WithLeaseTTL(5*time.Second))
		defer mgr.Shutdown(t.Context())

		op, _, err := mgr.Start(t.Context(), operations.StartRequest{
			Kind:           "test.async",
			IdempotencyKey: "k-async-bg-fin",
		}, func(context.Context, *operations.Handle) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		ch, unsub, err := mgr.Subscribe(t.Context(), op.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer unsub()

		deadline := time.Now().Add(3 * time.Second)
		for fst.finishCalls.Load() < 5 && time.Now().Before(deadline) {
			time.Sleep(15 * time.Millisecond)
		}
		if fst.finishCalls.Load() < 5 {
			t.Fatalf("expected >= 5 finish attempts, got %d", fst.finishCalls.Load())
		}

		fst.failFinish.Store(0)
		var sawDone bool
		timeout := time.After(3 * time.Second)
		for {
			select {
			case ev, ok := <-ch:
				if !ok {
					goto done
				}
				if ev.Type == "done" {
					sawDone = true
				}
			case <-timeout:
				t.Fatal("subscriber remained blocked after database writes recovered")
			}
		}
	done:
		if !sawDone {
			t.Fatal("subscriber did not receive terminal done event")
		}
		got, err := mgr.Get(t.Context(), op.ID)
		if err != nil || got.Status != store.OpSucceeded {
			t.Fatalf("async op after recovery = (%+v, %v), want succeeded", got, err)
		}
	})

	t.Run("next operation flushes pending finalization and lock immediately on recovery", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		fst.failRelease.Store(true)
		mgr := operations.New(fst, "boot-next-flush", operations.WithLeaseTTL(30*time.Second))
		defer mgr.Shutdown(t.Context())

		if err := mgr.RunSync(t.Context(), "test.first", func(context.Context) error { return nil }); err == nil {
			t.Fatal("first RunSync = nil, want finalization error")
		}
		ops, err := mgr.List(t.Context(), 10)
		if err != nil || len(ops) != 1 {
			t.Fatalf("List = (%+v, %v), want 1 op", ops, err)
		}

		fst.failFinish.Store(0)
		fst.failRelease.Store(false)
		if err := mgr.RunSync(t.Context(), "test.second", func(context.Context) error { return nil }); err != nil {
			t.Fatalf("second RunSync after DB recovery = %v, want nil", err)
		}
		first, err := mgr.Get(t.Context(), ops[0].ID)
		if err != nil || first.Status != store.OpSucceeded {
			t.Fatalf("first op status after second RunSync = (%+v, %v), want succeeded", first, err)
		}
	})

	t.Run("async Start flushes pending finalization on recovery", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		fst.failRelease.Store(true)
		mgr := operations.New(fst, "boot-start-flush", operations.WithLeaseTTL(30*time.Second))
		defer mgr.Shutdown(t.Context())

		if err := mgr.RunSync(t.Context(), "test.first", func(context.Context) error { return nil }); err == nil {
			t.Fatal("first RunSync = nil, want finalization error")
		}
		ops, err := mgr.List(t.Context(), 10)
		if err != nil || len(ops) != 1 {
			t.Fatalf("List = (%+v, %v), want 1 op", ops, err)
		}

		fst.failFinish.Store(0)
		fst.failRelease.Store(false)
		op2, _, err := mgr.Start(t.Context(), operations.StartRequest{
			Kind:           "test.second-async",
			IdempotencyKey: "k-second-async",
		}, func(context.Context, *operations.Handle) error { return nil })
		if err != nil {
			t.Fatalf("Start after DB recovery = %v, want nil", err)
		}
		ch, unsub, err := mgr.Subscribe(t.Context(), op2.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		for range ch {
		}
		unsub()
		first, err := mgr.Get(t.Context(), ops[0].ID)
		if err != nil || first.Status != store.OpSucceeded {
			t.Fatalf("first op status after Start = (%+v, %v), want succeeded", first, err)
		}
	})

	t.Run("Shutdown flushes pending finalization on recovery", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		mgr := operations.New(fst, "boot-shutdown-flush", operations.WithLeaseTTL(30*time.Second))

		if err := mgr.RunSync(t.Context(), "test.first", func(context.Context) error { return nil }); err == nil {
			t.Fatal("RunSync = nil, want finalization error")
		}
		ops, err := mgr.List(t.Context(), 10)
		if err != nil || len(ops) != 1 {
			t.Fatalf("List = (%+v, %v), want 1 op", ops, err)
		}

		fst.failFinish.Store(0)
		mgr.Shutdown(t.Context())
		got, err := fst.GetOperation(t.Context(), ops[0].ID)
		if err != nil || got.Status != store.OpSucceeded {
			t.Fatalf("op status after Shutdown flush = (%+v, %v), want succeeded", got, err)
		}
	})

	t.Run("Shutdown during slow flush cancels flush and rejects Start and RunSyncRequest with ErrManagerClosed", func(t *testing.T) {
		for _, mode := range []string{"Start", "RunSyncRequest"} {
			t.Run(mode, func(t *testing.T) {
				fst := &failingFinishStore{Store: openOpStore(t)}
				fst.failFinish.Store(-1)
				mgr := operations.New(fst, "boot-shutdown-race-"+mode, operations.WithLeaseTTL(30*time.Second))

				if err := mgr.RunSync(t.Context(), "test.seed", func(context.Context) error { return nil }); err == nil {
					t.Fatal("seed RunSync = nil, want finalization error")
				}

				inFlush := make(chan struct{}, 1)
				hook := func(ctx context.Context) {
					select {
					case inFlush <- struct{}{}:
					default:
					}
					<-ctx.Done()
				}
				fst.onFinish.Store(&hook)

				callErr := make(chan error, 1)
				go func() {
					if mode == "Start" {
						_, _, err := mgr.Start(t.Context(), operations.StartRequest{
							Kind:           "test.blocked",
							IdempotencyKey: "k-blocked",
						}, func(context.Context, *operations.Handle) error { return nil })
						callErr <- err
						return
					}
					callErr <- mgr.RunSyncRequest(t.Context(), operations.StartRequest{
						Kind: "test.blocked-sync",
					}, func(context.Context) error { return nil })
				}()

				select {
				case <-inFlush:
				case <-time.After(3 * time.Second):
					t.Fatalf("%s did not enter flushPendingFinalizations", mode)
				}
				fst.onFinish.Store(nil)
				mgr.Shutdown(t.Context())

				select {
				case err := <-callErr:
					if !errors.Is(err, operations.ErrManagerClosed) {
						t.Fatalf("%s during Shutdown = %v, want ErrManagerClosed", mode, err)
					}
				case <-time.After(3 * time.Second):
					t.Fatalf("%s hung during Shutdown", mode)
				}
			})
		}
	})

	t.Run("caller context timeout does not hang waiting for an in-flight flush", func(t *testing.T) {
		fst := &failingFinishStore{Store: openOpStore(t)}
		fst.failFinish.Store(-1)
		mgr := operations.New(fst, "boot-flush-ctx", operations.WithLeaseTTL(30*time.Second))
		defer mgr.Shutdown(t.Context())

		if err := mgr.RunSync(t.Context(), "test.seed", func(context.Context) error { return nil }); err == nil {
			t.Fatal("seed RunSync = nil, want finalization error")
		}

		inFlush := make(chan struct{}, 1)
		releaseFlush := make(chan struct{})
		hook := func(ctx context.Context) {
			select {
			case inFlush <- struct{}{}:
			default:
			}
			select {
			case <-releaseFlush:
			case <-ctx.Done():
			}
		}
		fst.onFinish.Store(&hook)

		select {
		case <-inFlush:
		case <-time.After(3 * time.Second):
			t.Fatal("background finalizer did not enter flush")
		}

		shortCtx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := mgr.RunSync(shortCtx, "test.short", func(context.Context) error { return nil })
		elapsed := time.Since(start)
		close(releaseFlush)
		fst.onFinish.Store(nil)

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RunSync with short deadline during busy flush = %v, want DeadlineExceeded", err)
		}
		if elapsed > time.Second {
			t.Fatalf("RunSync blocked for %v waiting on busy flush", elapsed)
		}
	})

	t.Run("stolen expired lease evicts pending finalization cleanly", func(t *testing.T) {
		st := openOpStore(t)
		fst := &failingFinishStore{Store: st}
		fst.failFinish.Store(-1)
		fst.failRelease.Store(true)
		now := time.Now().UTC()
		var clock atomic.Int64
		clock.Store(now.UnixNano())
		mgr := operations.New(fst, "boot-a", operations.WithLeaseTTL(100*time.Millisecond), operations.WithClock(func() time.Time {
			return time.Unix(0, clock.Load()).UTC()
		}))
		defer mgr.Shutdown(t.Context())

		if err := mgr.RunSync(t.Context(), "test.stale", func(context.Context) error { return nil }); err == nil {
			t.Fatal("RunSync = nil, want finalization error")
		}
		ops, err := mgr.List(t.Context(), 10)
		if err != nil || len(ops) != 1 {
			t.Fatalf("List = (%+v, %v), want 1 op", ops, err)
		}

		clock.Store(now.Add(5 * time.Second).UnixNano())
		if _, err := st.RecoverInterruptedOperations(t.Context(), "boot-b", time.Unix(0, clock.Load()).UTC()); err != nil {
			t.Fatal(err)
		}

		fst.failFinish.Store(0)
		fst.failRelease.Store(false)
		if err := mgr.RunSync(t.Context(), "test.after-steal", func(context.Context) error { return nil }); err != nil {
			t.Fatalf("RunSync after recovery = %v, want nil", err)
		}
		stale, err := st.GetOperation(t.Context(), ops[0].ID)
		if err != nil || stale.Status != store.OpInterrupted {
			t.Fatalf("recovered op status = (%+v, %v), want interrupted", stale, err)
		}
	})
}

func TestFlushPendingFinalizationsEqualSlowEntriesMakeProgress(t *testing.T) {
	t.Parallel()
	st := openOpStore(t)
	fst := &failingFinishStore{Store: st}
	fst.failFinish.Store(-1)

	mgr := operations.New(
		fst,
		"boot-flush-slow",
		operations.WithLeaseTTL(30*time.Second),
		operations.WithFlushPassTimeout(600*time.Millisecond),
	)
	defer mgr.Shutdown(t.Context())

	if err := mgr.RunSync(t.Context(), "test.slow-1", func(context.Context) error { return nil }); err == nil {
		t.Fatal("first RunSync = nil, want finalization error")
	}
	if lk, lerr := st.GetOperationLock(t.Context()); lerr == nil {
		_ = st.ReleaseOperationLock(t.Context(), lk.OperationID, lk.BootID)
	}
	if err := mgr.RunSync(t.Context(), "test.slow-2", func(context.Context) error { return nil }); err == nil {
		t.Fatal("second RunSync = nil, want finalization error")
	}

	ops, err := mgr.List(t.Context(), 10)
	if err != nil || len(ops) != 2 {
		t.Fatalf("List = (%+v, %v), want 2 ops", ops, err)
	}

	hook := func(ctx context.Context) {
		select {
		case <-time.After(350 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	fst.onFinish.Store(&hook)
	fst.failFinish.Store(0)

	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		doneCount := 0
		for _, op := range ops {
			if got, gerr := st.GetOperation(t.Context(), op.ID); gerr == nil && got.Status == store.OpSucceeded {
				doneCount++
			}
		}
		if doneCount == 2 {
			fst.onFinish.Store(nil)
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	fst.onFinish.Store(nil)
	t.Fatalf("two slow finalizations starved and did not drain within 6s")
}

type perOpFinishStore struct {
	store.Store
	failFinish atomic.Int32
	onFinish   func(ctx context.Context, opID string) error
}

func (s *perOpFinishStore) FinishOperation(ctx context.Context, id, bootID string, status store.OperationStatus, opErr string, stages []store.OperationStage, finishedAt time.Time) error {
	if s.failFinish.Load() != 0 {
		return errors.New("forced FinishOperation failure")
	}
	if s.onFinish != nil {
		if err := s.onFinish(ctx, id); err != nil {
			return err
		}
	}
	return s.Store.FinishOperation(ctx, id, bootID, status, opErr, stages, finishedAt)
}

func TestFlushPendingFinalizationsSlowPairedWithHungMakesProgress(t *testing.T) {
	t.Parallel()
	st := openOpStore(t)
	pst := &perOpFinishStore{Store: st}
	pst.failFinish.Store(1)

	mgr := operations.New(
		pst,
		"boot-flush-parity",
		operations.WithLeaseTTL(30*time.Second),
		operations.WithFlushPassTimeout(600*time.Millisecond),
	)
	defer mgr.Shutdown(t.Context())

	if err := mgr.RunSync(t.Context(), "test.slow", func(context.Context) error { return nil }); err == nil {
		t.Fatal("first RunSync = nil, want finalization error")
	}
	if lk, lerr := st.GetOperationLock(t.Context()); lerr == nil {
		_ = st.ReleaseOperationLock(t.Context(), lk.OperationID, lk.BootID)
	}
	if err := mgr.RunSync(t.Context(), "test.hung", func(context.Context) error { return nil }); err == nil {
		t.Fatal("second RunSync = nil, want finalization error")
	}

	ops, err := mgr.List(t.Context(), 10)
	if err != nil || len(ops) != 2 {
		t.Fatalf("List = (%+v, %v), want 2 ops", ops, err)
	}
	var slowID, hungID string
	for _, op := range ops {
		if op.Kind == "test.slow" {
			slowID = op.ID
		} else {
			hungID = op.ID
		}
	}

	pst.onFinish = func(ctx context.Context, opID string) error {
		if opID == hungID {
			<-ctx.Done()
			return ctx.Err()
		}
		select {
		case <-time.After(350 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	pst.failFinish.Store(0)

	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if got, gerr := st.GetOperation(t.Context(), slowID); gerr == nil && got.Status == store.OpSucceeded {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("slow entry %s starved behind hung entry %s", slowID, hungID)
}

func TestBuildLogBudgetPruningAndPagedSubscribe(t *testing.T) {
	t.Parallel()
	st := openOpStore(t)
	baseTime := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(baseTime.UnixNano())
	const perOpCap = int64(256 << 10)
	mgr := operations.New(st, "boot-log-budget",
		operations.WithLeaseTTL(30*time.Second),
		operations.WithClock(func() time.Time { return time.Unix(0, clock.Load()).UTC() }),
		operations.WithEventReplayPageSize(4),
		operations.WithBuildLogLimits(perOpCap, 4<<20, 20),
	)
	defer mgr.Shutdown(t.Context())

	var opIDs []string
	for i := range 22 {
		clock.Store(baseTime.Add(time.Duration(i) * time.Minute).UnixNano())
		op, _, err := mgr.Start(t.Context(), operations.StartRequest{
			Kind:           "app.git_deploy",
			Target:         "acme/prod/shop",
			IdempotencyKey: fmt.Sprintf("k-build-%d", i),
		}, func(ctx context.Context, h *operations.Handle) error {
			for j := range 5 {
				_ = h.Emit(ctx, "build_log", map[string]string{"line": fmt.Sprintf("op-%d-line-%d", i, j)})
			}
			_ = h.Checkpoint(ctx, store.OperationStage{Name: "deploy", Target: "acme/prod/shop", Status: "done", Checkpointed: true})
			return nil
		})
		if err != nil {
			t.Fatalf("Start(%d): %v", i, err)
		}
		opIDs = append(opIDs, op.ID)
		ch, unsub, err := mgr.Subscribe(t.Context(), op.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		for range ch {
		}
		unsub()
	}

	oldestLogs, err := mgr.ListRecentEvents(t.Context(), opIDs[0], "build_log", 100)
	if err != nil {
		t.Fatalf("ListRecentEvents(oldest): %v", err)
	}
	if len(oldestLogs) != 0 {
		t.Fatalf("oldest build_log count = %d, want 0 after cross-build pruning", len(oldestLogs))
	}
	oldestAll, err := st.ListOperationEvents(t.Context(), opIDs[0], 0)
	if err != nil || len(oldestAll) == 0 {
		t.Fatalf("non-build_log events missing on oldest op: (%d, %v)", len(oldestAll), err)
	}
	newestLogs, err := mgr.ListRecentEvents(t.Context(), opIDs[len(opIDs)-1], "build_log", 100)
	if err != nil || len(newestLogs) != 5 {
		t.Fatalf("newest build_log count = %d (err=%v), want 5", len(newestLogs), err)
	}

	bigLine := strings.Repeat("x", 16<<10)
	opBig, _, err := mgr.Start(t.Context(), operations.StartRequest{
		Kind:           "app.git_deploy",
		Target:         "acme/prod/big",
		IdempotencyKey: "k-build-big",
	}, func(ctx context.Context, h *operations.Handle) error {
		for range 400 {
			_ = h.Emit(ctx, "build_log", map[string]string{"line": bigLine})
		}
		_ = h.Checkpoint(ctx, store.OperationStage{Name: "deploy", Target: "acme/prod/big", Status: "done", Checkpointed: true})
		_ = h.Emit(ctx, "result", map[string]string{"ok": "true"})
		return nil
	})
	if err != nil {
		t.Fatalf("Start(big): %v", err)
	}

	ch1, unsub1, err := mgr.Subscribe(t.Context(), opBig.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unsub1()
	ch2, unsub2, err := mgr.Subscribe(t.Context(), opBig.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unsub2()

	var wg sync.WaitGroup
	checkReader := func(ch <-chan store.OperationEvent, slow bool) {
		defer wg.Done()
		var truncMarkers, results, dones int
		for ev := range ch {
			if slow {
				time.Sleep(time.Millisecond)
			}
			switch ev.Type {
			case "build_log":
				if strings.Contains(ev.PayloadJSON, "build log truncated") {
					truncMarkers++
				}
			case "result":
				results++
			case "done":
				dones++
			}
		}
		if truncMarkers != 1 {
			t.Errorf("truncation markers = %d, want 1", truncMarkers)
		}
		if results != 1 || dones != 1 {
			t.Errorf("results=%d dones=%d, want 1/1", results, dones)
		}
	}
	wg.Add(2)
	go checkReader(ch1, false)
	go checkReader(ch2, true)
	wg.Wait()

	allBigEvents, err := st.ListOperationEvents(t.Context(), opBig.ID, 0)
	if err != nil {
		t.Fatalf("ListOperationEvents(big): %v", err)
	}
	var persistedBytes int64
	for _, ev := range allBigEvents {
		if ev.Type == "build_log" {
			persistedBytes += int64(len(ev.PayloadJSON))
		}
	}
	if persistedBytes > perOpCap+256 {
		t.Fatalf("persisted build_log bytes = %d, exceeds per-op cap %d", persistedBytes, perOpCap)
	}

	tailLogs, err := mgr.ListRecentEvents(t.Context(), opBig.ID, "build_log", 10)
	if err != nil || len(tailLogs) != 10 {
		t.Fatalf("ListRecentEvents(limit=10) = (%d, %v), want 10", len(tailLogs), err)
	}
	for i := 1; i < len(tailLogs); i++ {
		if tailLogs[i].Seq <= tailLogs[i-1].Seq {
			t.Fatalf("tailLogs not strictly ascending at %d: %d <= %d", i, tailLogs[i].Seq, tailLogs[i-1].Seq)
		}
	}
}

func TestDurableUpgradeLockSurvivesRestartAndExpires(t *testing.T) {
	t.Parallel()
	st := openOpStore(t)
	now := time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(now.UnixNano())
	clockFn := func() time.Time { return time.Unix(0, clock.Load()).UTC() }

	mgr1 := operations.New(st, "boot-1", operations.WithClock(clockFn))
	lk1, err := mgr1.AcquireDurableLock(t.Context(), "cluster.upgrade", 5*time.Minute)
	if err != nil {
		t.Fatalf("AcquireDurableLock: %v", err)
	}
	mgr1.Shutdown(t.Context())

	mgr2 := operations.New(st, "boot-2", operations.WithClock(clockFn))
	defer mgr2.Shutdown(t.Context())
	clock.Store(now.Add(time.Minute).UnixNano())
	if recovered, err := mgr2.Recover(t.Context()); err != nil || recovered != 0 {
		t.Fatalf("Recover(live durable lock) = (%d, %v), want (0, nil)", recovered, err)
	}
	if err := mgr2.RunSync(t.Context(), "app.apply", func(context.Context) error { return nil }); !errors.Is(err, store.ErrLockHeld) {
		t.Fatalf("RunSync during live durable lock = %v, want ErrLockHeld", err)
	}
	if _, err := mgr2.VerifyDurableLock(t.Context(), lk1.OperationID, lk1.OwnerToken); err != nil {
		t.Fatalf("VerifyDurableLock(valid) = %v", err)
	}
	if _, err := mgr2.VerifyDurableLock(t.Context(), lk1.OperationID, "wrong"); !errors.Is(err, store.ErrLockNotOwned) {
		t.Fatalf("VerifyDurableLock(wrong) = %v, want ErrLockNotOwned", err)
	}
	if err := mgr2.FinishDurableLock(t.Context(), lk1.OperationID, lk1.OwnerToken, store.OpSucceeded, ""); err != nil {
		t.Fatalf("FinishDurableLock: %v", err)
	}
	if err := mgr2.RunSync(t.Context(), "app.apply", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("RunSync after FinishDurableLock = %v", err)
	}

	lk2, err := mgr2.AcquireDurableLock(t.Context(), "cluster.upgrade", time.Minute)
	if err != nil {
		t.Fatalf("AcquireDurableLock(2): %v", err)
	}
	clock.Store(now.Add(3 * time.Minute).UnixNano())
	if recovered, err := mgr2.Recover(t.Context()); err != nil || recovered != 1 {
		t.Fatalf("Recover(expired durable lock) = (%d, %v), want (1, nil)", recovered, err)
	}
	if got, err := st.GetOperation(t.Context(), lk2.OperationID); err != nil || got.Status != store.OpInterrupted {
		t.Fatalf("expired durable lock op = (%+v, %v), want interrupted", got, err)
	}
}
