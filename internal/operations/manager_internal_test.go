package operations

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestPendingFinalizationCapEvictsOldest(t *testing.T) {
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "ops.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	mgr := New(st, "boot-cap")
	mgr.lifeMu.Lock()
	mgr.closed = true
	mgr.lifeMu.Unlock()

	base := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	for i := range maxPendingFinalizations + 5 {
		mgr.enqueuePendingFinalization(pendingFinalization{
			id:     fmt.Sprintf("op_%03d", i),
			status: store.OpSucceeded,
			at:     base.Add(time.Duration(i) * time.Second),
		})
	}

	mgr.pendingMu.Lock()
	gotLen := len(mgr.pending)
	_, hasOldest := mgr.pending["op_000"]
	_, hasEvicted := mgr.pending["op_004"]
	_, hasKept := mgr.pending["op_005"]
	_, hasNewest := mgr.pending[fmt.Sprintf("op_%03d", maxPendingFinalizations+4)]
	mgr.pendingMu.Unlock()

	if gotLen != maxPendingFinalizations {
		t.Fatalf("len(pending) = %d, want %d", gotLen, maxPendingFinalizations)
	}
	if hasOldest || hasEvicted {
		t.Fatalf("oldest entries were not evicted: op_000=%v op_004=%v", hasOldest, hasEvicted)
	}
	if !hasKept || !hasNewest {
		t.Fatalf("newer entries missing after cap eviction: op_005=%v newest=%v", hasKept, hasNewest)
	}
}

type selectiveFailFinishStore struct {
	store.Store
	mu          sync.Mutex
	failID      string
	finishCalls []string
	relCalls    []string
}

func (s *selectiveFailFinishStore) FinishOperation(ctx context.Context, id, bootID string, status store.OperationStatus, opErr string, stages []store.OperationStage, finishedAt time.Time) error {
	s.mu.Lock()
	s.finishCalls = append(s.finishCalls, id)
	shouldFail := id == s.failID
	s.mu.Unlock()
	if shouldFail {
		return errors.New("simulated finish failure for " + id)
	}
	return s.Store.FinishOperation(ctx, id, bootID, status, opErr, stages, finishedAt)
}

func (s *selectiveFailFinishStore) ReleaseOperationLock(ctx context.Context, opID, bootID string) error {
	s.mu.Lock()
	s.relCalls = append(s.relCalls, opID)
	s.mu.Unlock()
	return s.Store.ReleaseOperationLock(ctx, opID, bootID)
}

func TestFlushPendingFinalizationsContinuesPastFailedEntry(t *testing.T) {
	ctx := t.Context()
	baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer baseSt.Close()

	st := &selectiveFailFinishStore{Store: baseSt, failID: "op_001"}
	mgr := New(st, "boot-flush-continue")
	mgr.lifeMu.Lock()
	mgr.closed = true
	mgr.lifeMu.Unlock()

	now := time.Now().UTC()
	for _, id := range []string{"op_001", "op_002", "op_003"} {
		if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
			ID:       id,
			Kind:     "test.op",
			BootID:   "boot-flush-continue",
			Now:      now,
			LeaseTTL: 30 * time.Second,
		}); err != nil {
			t.Fatalf("StartOperation(%s): %v", id, err)
		}
		if err := baseSt.ReleaseOperationLock(ctx, id, "boot-flush-continue"); err != nil {
			t.Fatalf("ReleaseOperationLock(%s): %v", id, err)
		}
	}

	mgr.enqueuePendingFinalization(pendingFinalization{id: "op_001", status: store.OpSucceeded, at: now})
	mgr.enqueuePendingFinalization(pendingFinalization{id: "op_002", status: store.OpSucceeded, at: now.Add(time.Second)})
	mgr.enqueuePendingFinalization(pendingFinalization{id: "op_003", status: store.OpFailed, opErr: "boom", at: now.Add(2 * time.Second)})

	empty, progressed := mgr.flushPendingFinalizations(ctx)
	if empty {
		t.Fatal("flush returned empty=true while op_001 still failed")
	}
	if !progressed {
		t.Fatal("flush returned progressed=false despite op_002 and op_003 succeeding")
	}

	mgr.pendingMu.Lock()
	_, still1 := mgr.pending["op_001"]
	_, still2 := mgr.pending["op_002"]
	_, still3 := mgr.pending["op_003"]
	mgr.pendingMu.Unlock()
	if !still1 || still2 || still3 {
		t.Fatalf("pending after first flush: op_001=%v op_002=%v op_003=%v, want true/false/false", still1, still2, still3)
	}
	op2, err := baseSt.GetOperation(ctx, "op_002")
	if err != nil || op2.Status != store.OpSucceeded {
		t.Fatalf("op_002 = (%+v, %v), want succeeded", op2, err)
	}
	op3, err := baseSt.GetOperation(ctx, "op_003")
	if err != nil || op3.Status != store.OpFailed || op3.Error != "boom" {
		t.Fatalf("op_003 = (%+v, %v), want failed/boom", op3, err)
	}
	if len(st.finishCalls) != 3 {
		t.Fatalf("finishCalls = %v, want all 3 attempted in one flush", st.finishCalls)
	}
	if len(st.relCalls) != 1 || st.relCalls[0] != "op_001" {
		t.Fatalf("relCalls = %v, want [op_001]", st.relCalls)
	}
}

func TestConfirmOperationLock(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UTC()
	mgr := New(st, "boot-confirm", WithLeaseTTL(30*time.Second), WithClock(func() time.Time { return now }))
	defer mgr.Shutdown(context.Background())

	var capturedOpID string
	err = mgr.RunSync(ctx, "cluster.remove", func(opCtx context.Context) error {
		capturedOpID = OperationID(opCtx)
		if capturedOpID == "" {
			t.Fatal("OperationID(opCtx) is empty")
		}
		if err := mgr.ConfirmOperationLock(opCtx, capturedOpID); err != nil {
			t.Fatalf("ConfirmOperationLock while held = %v, want nil", err)
		}
		if err := st.ReleaseOperationLock(opCtx, capturedOpID, "boot-confirm"); err != nil {
			t.Fatalf("ReleaseOperationLock: %v", err)
		}
		if err := mgr.ConfirmOperationLock(opCtx, capturedOpID); !errors.Is(err, store.ErrLockNotOwned) {
			t.Fatalf("ConfirmOperationLock after release = %v, want ErrLockNotOwned", err)
		}
		if !orchestrator.IsLockLost(opCtx, nil) {
			t.Fatal("ConfirmOperationLock(ErrLockNotOwned) did not trigger loseLock on opCtx")
		}
		return nil
	})
	if !errors.Is(err, orchestrator.ErrLockLost) {
		t.Fatalf("RunSync after ConfirmOperationLock lost = %v, want ErrLockLost", err)
	}
	opRec, gerr := st.GetOperation(ctx, capturedOpID)
	if gerr != nil || opRec.Status != store.OpFailed {
		t.Fatalf("op after ConfirmOperationLock lost = (%+v, %v), want OpFailed", opRec, gerr)
	}
	if err := mgr.ConfirmOperationLock(ctx, capturedOpID); !errors.Is(err, store.ErrLockNotOwned) {
		t.Fatalf("ConfirmOperationLock on finished op = %v, want ErrLockNotOwned", err)
	}
	if err := mgr.ConfirmOperationLock(ctx, "   "); !errors.Is(err, store.ErrLockNotOwned) {
		t.Fatalf("ConfirmOperationLock(whitespace) = %v, want ErrLockNotOwned", err)
	}
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if err := mgr.ConfirmOperationLock(canceledCtx, capturedOpID); !errors.Is(err, context.Canceled) {
		t.Fatalf("ConfirmOperationLock(canceled) = %v, want context.Canceled", err)
	}
	mgr.Shutdown(context.Background())
	if err := mgr.ConfirmOperationLock(ctx, capturedOpID); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("ConfirmOperationLock after Shutdown = %v, want ErrManagerClosed", err)
	}
}

type selectiveRenewFailStore struct {
	store.Store
	failNext atomic.Int32
}

func (s *selectiveRenewFailStore) RenewOperationLock(ctx context.Context, opID, bootID string, now time.Time, ttl time.Duration) (store.OperationLock, error) {
	if s.failNext.Add(-1) >= 0 {
		return store.OperationLock{}, errors.New("transient renew error")
	}
	return s.Store.RenewOperationLock(ctx, opID, bootID, now, ttl)
}

func TestConfirmOperationLockUpdatesHeartbeatAndRejectsLostBackwardClock(t *testing.T) {
	ctx := t.Context()
	baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer baseSt.Close()

	st := &selectiveRenewFailStore{Store: baseSt}
	var clock atomic.Int64
	t0 := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	clock.Store(t0.UnixNano())
	mgr := New(st, "boot-hb-confirm",
		WithLeaseTTL(80*time.Millisecond),
		WithHeartbeatInterval(25*time.Millisecond),
		WithClock(func() time.Time { return time.Unix(0, clock.Load()).UTC() }),
	)
	defer mgr.Shutdown(context.Background())

	err = mgr.RunSync(ctx, "cluster.remove", func(opCtx context.Context) error {
		opID := OperationID(opCtx)
		st.failNext.Store(100)
		clock.Store(t0.Add(50 * time.Millisecond).UnixNano())
		st.failNext.Store(0)
		if err := mgr.ConfirmOperationLock(opCtx, opID); err != nil {
			t.Fatalf("ConfirmOperationLock: %v", err)
		}
		clock.Store(t0.Add(90 * time.Millisecond).UnixNano())
		time.Sleep(30 * time.Millisecond)
		if orchestrator.IsLockLost(opCtx, nil) {
			t.Fatal("heartbeatLoop falsely expired lock after ConfirmOperationLock renewed it")
		}

		clock.Store(t0.Add(200 * time.Millisecond).UnixNano())
		select {
		case <-opCtx.Done():
		case <-time.After(time.Second):
			t.Fatal("opCtx did not expire after clock passed renewed lease")
		}
		clock.Store(t0.Add(10 * time.Millisecond).UnixNano())
		if err := mgr.ConfirmOperationLock(ctx, opID); !errors.Is(err, store.ErrLockNotOwned) {
			t.Fatalf("ConfirmOperationLock after loseLock + backward clock = %v, want ErrLockNotOwned", err)
		}
		return nil
	})
	if !errors.Is(err, orchestrator.ErrLockLost) {
		t.Fatalf("RunSync = %v, want ErrLockLost", err)
	}
}

type blockingFinishStore struct {
	store.Store
	blockFinish atomic.Bool
}

func (b *blockingFinishStore) FinishOperation(ctx context.Context, id, bootID string, status store.OperationStatus, opErr string, stages []store.OperationStage, finishedAt time.Time) error {
	if b.blockFinish.Load() {
		<-ctx.Done()
		return ctx.Err()
	}
	return b.Store.FinishOperation(ctx, id, bootID, status, opErr, stages, finishedAt)
}

func TestFlushPendingFinalizationsBoundedOnHungStoreAndStateMachine(t *testing.T) {
	t.Run("flushPendingForCall is bounded when store hangs across many pending entries", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		bst := &blockingFinishStore{Store: baseSt}
		bst.blockFinish.Store(true)
		mgr := New(bst, "boot-hung")
		mgr.lifeMu.Lock()
		mgr.closed = true
		mgr.lifeMu.Unlock()

		now := time.Now().UTC()
		for i := range 10 {
			mgr.enqueuePendingFinalization(pendingFinalization{
				id:     fmt.Sprintf("op_%03d", i),
				status: store.OpSucceeded,
				at:     now.Add(time.Duration(i) * time.Millisecond),
			})
		}

		start := time.Now()
		mgr.flushPendingForCall(ctx)
		elapsed := time.Since(start)
		if elapsed > 4*time.Second {
			t.Fatalf("flushPendingForCall took %v across 10 hung entries, want <= 4s (bounded by callFlushTimeout)", elapsed)
		}
	})

	t.Run("seeded state-machine over pending finalizations maintains progress without head-of-line blocking", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		const seed uint64 = 20261221
		rng := rand.New(rand.NewPCG(seed, seed^0x5a5a))
		t.Logf("seed=%d", seed)

		st := &selectiveFailFinishStore{Store: baseSt}
		mgr := New(st, "boot-sm")
		mgr.lifeMu.Lock()
		mgr.closed = true
		mgr.lifeMu.Unlock()

		modelPending := map[string]bool{}
		now := time.Now().UTC()
		nextSeq := 0
		for step := range 40 {
			switch rng.IntN(4) {
			case 0:
				id := fmt.Sprintf("op_%03d", nextSeq)
				nextSeq++
				if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
					ID: id, Kind: "sm.op", BootID: "boot-sm", Now: now, LeaseTTL: 30 * time.Second,
				}); err != nil {
					t.Fatalf("step %d StartOperation: %v", step, err)
				}
				_ = baseSt.ReleaseOperationLock(ctx, id, "boot-sm")
				mgr.enqueuePendingFinalization(pendingFinalization{
					id: id, status: store.OpSucceeded, at: now.Add(time.Duration(nextSeq) * time.Millisecond),
				})
				modelPending[id] = true
			case 1:
				var poison string
				for id := range modelPending {
					if poison == "" || id < poison {
						poison = id
					}
				}
				st.mu.Lock()
				st.failID = poison
				st.mu.Unlock()
			case 2:
				st.mu.Lock()
				st.failID = ""
				st.mu.Unlock()
			case 3:
				st.mu.Lock()
				poison := st.failID
				st.mu.Unlock()
				empty, _ := mgr.flushPendingFinalizations(ctx)
				for id := range modelPending {
					if id != poison {
						delete(modelPending, id)
					}
				}
				if empty != (len(modelPending) == 0) {
					t.Fatalf("step %d empty=%v want %v (pending=%v poison=%q)", step, empty, len(modelPending) == 0, modelPending, poison)
				}
				mgr.pendingMu.Lock()
				gotLen := len(mgr.pending)
				for id := range modelPending {
					if _, ok := mgr.pending[id]; !ok {
						mgr.pendingMu.Unlock()
						t.Fatalf("step %d poisoned %s missing from pending", step, id)
					}
				}
				mgr.pendingMu.Unlock()
				if gotLen != len(modelPending) {
					t.Fatalf("step %d len(pending)=%d want %d", step, gotLen, len(modelPending))
				}
			}
		}
		st.mu.Lock()
		st.failID = ""
		st.mu.Unlock()
		empty, _ := mgr.flushPendingFinalizations(ctx)
		if !empty {
			t.Fatal("final flush left pending entries after clearing poison")
		}
	})
}

type selectiveHangFinishStore struct {
	store.Store
	mu          sync.Mutex
	hangID      string
	failID      string
	hangRelID   string
	finishCalls []string
}

func (s *selectiveHangFinishStore) FinishOperation(ctx context.Context, id, bootID string, status store.OperationStatus, opErr string, stages []store.OperationStage, finishedAt time.Time) error {
	s.mu.Lock()
	s.finishCalls = append(s.finishCalls, id)
	hang := id == s.hangID
	fail := id == s.failID
	s.mu.Unlock()
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}
	if fail {
		return errors.New("simulated finish failure for " + id)
	}
	return s.Store.FinishOperation(ctx, id, bootID, status, opErr, stages, finishedAt)
}

func (s *selectiveHangFinishStore) ReleaseOperationLock(ctx context.Context, opID, bootID string) error {
	s.mu.Lock()
	hang := opID == s.hangRelID
	s.mu.Unlock()
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return s.Store.ReleaseOperationLock(ctx, opID, bootID)
}

func TestFlushPendingFinalizationsHungEntryDoesNotStarveLaterEntries(t *testing.T) {
	t.Run("per-entry deadline drains healthy later entries in a single pass when oldest hangs", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		st := &selectiveHangFinishStore{Store: baseSt, hangID: "op_001"}
		mgr := New(st, "boot-hang-single")
		mgr.lifeMu.Lock()
		mgr.closed = true
		mgr.lifeMu.Unlock()

		now := time.Now().UTC()
		for i, id := range []string{"op_001", "op_002", "op_003"} {
			if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
				ID: id, Kind: "test.op", BootID: "boot-hang-single", Now: now, LeaseTTL: 30 * time.Second,
			}); err != nil {
				t.Fatalf("StartOperation(%s): %v", id, err)
			}
			_ = baseSt.ReleaseOperationLock(ctx, id, "boot-hang-single")
			mgr.enqueuePendingFinalization(pendingFinalization{
				id: id, status: store.OpSucceeded, at: now.Add(time.Duration(i) * time.Second),
			})
		}

		passCtx, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		defer cancel()
		empty, progressed := mgr.flushPendingFinalizations(passCtx)
		if empty {
			t.Fatal("empty = true while op_001 hung")
		}
		if !progressed {
			t.Fatal("progressed = false; op_002 and op_003 were starved by hung op_001")
		}
		for _, id := range []string{"op_002", "op_003"} {
			op, gerr := baseSt.GetOperation(ctx, id)
			if gerr != nil || op.Status != store.OpSucceeded {
				t.Fatalf("%s = (%+v, %v), want succeeded", id, op, gerr)
			}
		}
	})

	t.Run("cursor rotation drains later entries across tight passes when oldest hangs", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		st := &selectiveHangFinishStore{Store: baseSt, hangID: "op_001"}
		mgr := New(st, "boot-hang-rotate")
		mgr.lifeMu.Lock()
		mgr.closed = true
		mgr.lifeMu.Unlock()

		now := time.Now().UTC()
		for i, id := range []string{"op_001", "op_002"} {
			if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
				ID: id, Kind: "test.op", BootID: "boot-hang-rotate", Now: now, LeaseTTL: 30 * time.Second,
			}); err != nil {
				t.Fatalf("StartOperation(%s): %v", id, err)
			}
			_ = baseSt.ReleaseOperationLock(ctx, id, "boot-hang-rotate")
			mgr.enqueuePendingFinalization(pendingFinalization{
				id: id, status: store.OpSucceeded, at: now.Add(time.Duration(i) * time.Second),
			})
		}

		p1Ctx, cancel1 := context.WithTimeout(ctx, 80*time.Millisecond)
		mgr.flushPendingFinalizations(p1Ctx)
		cancel1()

		p2Ctx, cancel2 := context.WithTimeout(ctx, 80*time.Millisecond)
		_, progressed := mgr.flushPendingFinalizations(p2Ctx)
		cancel2()
		if !progressed {
			t.Fatal("second pass did not progress op_002 after first pass hung on op_001")
		}
		op2, err := baseSt.GetOperation(ctx, "op_002")
		if err != nil || op2.Status != store.OpSucceeded {
			t.Fatalf("op_002 = (%+v, %v), want succeeded", op2, err)
		}
	})

	t.Run("hung ReleaseOperationLock on fast-failing oldest entry does not starve later entries", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		st := &selectiveHangFinishStore{Store: baseSt, failID: "op_001", hangRelID: "op_001"}
		mgr := New(st, "boot-hang-rel")
		mgr.lifeMu.Lock()
		mgr.closed = true
		mgr.lifeMu.Unlock()

		now := time.Now().UTC()
		for i, id := range []string{"op_001", "op_002"} {
			if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
				ID: id, Kind: "test.op", BootID: "boot-hang-rel", Now: now, LeaseTTL: 30 * time.Second,
			}); err != nil {
				t.Fatalf("StartOperation(%s): %v", id, err)
			}
			_ = baseSt.ReleaseOperationLock(ctx, id, "boot-hang-rel")
			mgr.enqueuePendingFinalization(pendingFinalization{
				id: id, status: store.OpSucceeded, at: now.Add(time.Duration(i) * time.Second),
			})
		}

		passCtx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
		defer cancel()
		_, progressed := mgr.flushPendingFinalizations(passCtx)
		if !progressed {
			t.Fatal("op_002 starved by hung ReleaseOperationLock on op_001")
		}
		op2, err := baseSt.GetOperation(ctx, "op_002")
		if err != nil || op2.Status != store.OpSucceeded {
			t.Fatalf("op_002 = (%+v, %v), want succeeded", op2, err)
		}
	})

	t.Run("seeded state-machine with hung and failing items drains healthy entries", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		const seed uint64 = 2026122105
		rng := rand.New(rand.NewPCG(seed, seed^0xa5a5))
		t.Logf("seed=%d", seed)

		st := &selectiveHangFinishStore{Store: baseSt}
		mgr := New(st, "boot-hang-sm")
		mgr.lifeMu.Lock()
		mgr.closed = true
		mgr.lifeMu.Unlock()

		now := time.Now().UTC()
		modelPending := map[string]bool{}
		nextSeq := 0
		for step := range 30 {
			switch rng.IntN(6) {
			case 0:
				id := fmt.Sprintf("op_%03d", nextSeq)
				nextSeq++
				if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
					ID: id, Kind: "sm.op", BootID: "boot-hang-sm", Now: now, LeaseTTL: 30 * time.Second,
				}); err != nil {
					t.Fatalf("step %d StartOperation: %v", step, err)
				}
				_ = baseSt.ReleaseOperationLock(ctx, id, "boot-hang-sm")
				mgr.enqueuePendingFinalization(pendingFinalization{
					id: id, status: store.OpSucceeded, at: now.Add(time.Duration(nextSeq) * time.Millisecond),
				})
				modelPending[id] = true
			case 1:
				if len(modelPending) > 0 {
					ids := make([]string, 0, len(modelPending))
					for id := range modelPending {
						ids = append(ids, id)
					}
					picked := ids[rng.IntN(len(ids))]
					st.mu.Lock()
					st.hangID = picked
					st.mu.Unlock()
				}
			case 2:
				if len(modelPending) > 0 {
					ids := make([]string, 0, len(modelPending))
					for id := range modelPending {
						ids = append(ids, id)
					}
					picked := ids[rng.IntN(len(ids))]
					st.mu.Lock()
					st.failID = picked
					if rng.IntN(2) == 0 {
						st.hangRelID = picked
					} else {
						st.hangRelID = ""
					}
					st.mu.Unlock()
				}
			case 3:
				st.mu.Lock()
				st.hangID = ""
				st.failID = ""
				st.hangRelID = ""
				st.mu.Unlock()
			default:
				st.mu.Lock()
				hung := st.hangID
				failed := st.failID
				st.mu.Unlock()
				passes := max(len(modelPending)+1, 2)
				for range passes {
					pCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
					mgr.flushPendingFinalizations(pCtx)
					cancel()
				}
				for id := range modelPending {
					if id != hung && id != failed {
						op, gerr := baseSt.GetOperation(ctx, id)
						if gerr != nil || op.Status != store.OpSucceeded {
							t.Fatalf("step %d healthy entry %s starved (hung=%q fail=%q): op=%+v err=%v", step, id, hung, failed, op, gerr)
						}
						delete(modelPending, id)
					}
				}
			}
		}
	})

	t.Run("key-based cursor does not re-hang after earlier deletions or skip untried entries", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		st := &selectiveHangFinishStore{Store: baseSt, hangID: "op_002"}
		mgr := New(st, "boot-key-cursor")
		mgr.lifeMu.Lock()
		mgr.closed = true
		mgr.lifeMu.Unlock()

		now := time.Now().UTC()
		for i, id := range []string{"op_001", "op_002", "op_003"} {
			if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
				ID: id, Kind: "test.op", BootID: "boot-key-cursor", Now: now, LeaseTTL: 30 * time.Second,
			}); err != nil {
				t.Fatalf("StartOperation(%s): %v", id, err)
			}
			_ = baseSt.ReleaseOperationLock(ctx, id, "boot-key-cursor")
			mgr.enqueuePendingFinalization(pendingFinalization{
				id: id, status: store.OpSucceeded, at: now.Add(time.Duration(i) * time.Second),
			})
		}

		p1Ctx, cancel1 := context.WithTimeout(ctx, 80*time.Millisecond)
		mgr.flushPendingFinalizations(p1Ctx)
		cancel1()

		p2Ctx, cancel2 := context.WithTimeout(ctx, 80*time.Millisecond)
		_, progressed := mgr.flushPendingFinalizations(p2Ctx)
		cancel2()
		if !progressed {
			t.Fatal("pass 2 did not progress op_003 after pass 1 deleted op_001 and hung on op_002")
		}
		op3, err := baseSt.GetOperation(ctx, "op_003")
		if err != nil || op3.Status != store.OpSucceeded {
			t.Fatalf("op_003 = (%+v, %v), want succeeded", op3, err)
		}

		st2 := &multiHangFinishStore{Store: baseSt, hangIDs: map[string]bool{"op_101": true, "op_103": true}}
		mgr2 := New(st2, "boot-two-hung")
		mgr2.lifeMu.Lock()
		mgr2.closed = true
		mgr2.lifeMu.Unlock()
		for i, id := range []string{"op_101", "op_102", "op_103", "op_104"} {
			if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
				ID: id, Kind: "test.op", BootID: "boot-two-hung", Now: now, LeaseTTL: 30 * time.Second,
			}); err != nil {
				t.Fatalf("StartOperation(%s): %v", id, err)
			}
			_ = baseSt.ReleaseOperationLock(ctx, id, "boot-two-hung")
			mgr2.enqueuePendingFinalization(pendingFinalization{
				id: id, status: store.OpSucceeded, at: now.Add(time.Duration(10+i) * time.Second),
			})
		}
		for range 3 {
			pCtx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
			mgr2.flushPendingFinalizations(pCtx)
			cancel()
		}
		for _, id := range []string{"op_102", "op_104"} {
			op, gerr := baseSt.GetOperation(ctx, id)
			if gerr != nil || op.Status != store.OpSucceeded {
				t.Fatalf("%s = (%+v, %v), want succeeded without cursor skip", id, op, gerr)
			}
		}
	})

	t.Run("public RunSyncRequest and Shutdown flush healthy entries behind hung oldest entry", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		st := &selectiveHangFinishStore{Store: baseSt, hangID: "op_hung_pub"}
		mgr := New(st, "boot-pub-flush")
		now := time.Now().UTC()
		for i, id := range []string{"op_hung_pub", "op_ok_pub"} {
			if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
				ID: id, Kind: "test.op", BootID: "boot-pub-flush", Now: now, LeaseTTL: 30 * time.Second,
			}); err != nil {
				t.Fatalf("StartOperation(%s): %v", id, err)
			}
			if id == "op_hung_pub" {
				_ = baseSt.ReleaseOperationLock(ctx, id, "boot-pub-flush")
			}
			mgr.enqueuePendingFinalization(pendingFinalization{
				id: id, status: store.OpSucceeded, at: now.Add(time.Duration(i) * time.Second),
			})
		}

		if err := mgr.RunSync(ctx, "test.next", func(context.Context) error { return nil }); err != nil {
			t.Fatalf("RunSync after flushing behind hung oldest entry: %v", err)
		}
		opOK, err := baseSt.GetOperation(ctx, "op_ok_pub")
		if err != nil || opOK.Status != store.OpSucceeded {
			t.Fatalf("op_ok_pub = (%+v, %v), want succeeded", opOK, err)
		}
		shutCtx, cancelShut := context.WithTimeout(ctx, 2*time.Second)
		defer cancelShut()
		mgr.Shutdown(shutCtx)
	})

	t.Run("full pass rotates past hung oldest entry so slow second entry succeeds on next pass", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		st := &slowSecondFinishStore{
			Store:      baseSt,
			hangID:     "op_rot_1",
			slowID:     "op_rot_2",
			slowDelay:  60 * time.Millisecond,
		}
		mgr := New(st, "boot-rot-slow")
		mgr.lifeMu.Lock()
		mgr.closed = true
		mgr.lifeMu.Unlock()

		now := time.Now().UTC()
		for i, id := range []string{"op_rot_1", "op_rot_2"} {
			if _, err := baseSt.StartOperation(ctx, store.StartOperationParams{
				ID: id, Kind: "test.op", BootID: "boot-rot-slow", Now: now, LeaseTTL: 30 * time.Second,
			}); err != nil {
				t.Fatalf("StartOperation(%s): %v", id, err)
			}
			_ = baseSt.ReleaseOperationLock(ctx, id, "boot-rot-slow")
			mgr.enqueuePendingFinalization(pendingFinalization{
				id: id, status: store.OpSucceeded, at: now.Add(time.Duration(i) * time.Second),
			})
		}

		p1Ctx, cancel1 := context.WithTimeout(ctx, 270*time.Millisecond)
		mgr.flushPendingFinalizations(p1Ctx)
		cancel1()

		p2Ctx, cancel2 := context.WithTimeout(ctx, 270*time.Millisecond)
		_, progressed := mgr.flushPendingFinalizations(p2Ctx)
		cancel2()
		if !progressed {
			t.Fatal("pass 2 did not rotate past hung op_rot_1 to finish slow op_rot_2")
		}
		op2, err := baseSt.GetOperation(ctx, "op_rot_2")
		if err != nil || op2.Status != store.OpSucceeded {
			t.Fatalf("op_rot_2 = (%+v, %v), want succeeded", op2, err)
		}
	})
}

type slowSecondFinishStore struct {
	store.Store
	hangID    string
	slowID    string
	slowDelay time.Duration
}

func (s *slowSecondFinishStore) FinishOperation(ctx context.Context, id, bootID string, status store.OperationStatus, opErr string, stages []store.OperationStage, finishedAt time.Time) error {
	if id == s.hangID {
		<-ctx.Done()
		return ctx.Err()
	}
	if id == s.slowID {
		timer := time.NewTimer(s.slowDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.Store.FinishOperation(ctx, id, bootID, status, opErr, stages, finishedAt)
}

type multiHangFinishStore struct {
	store.Store
	mu      sync.Mutex
	hangIDs map[string]bool
}

func (s *multiHangFinishStore) FinishOperation(ctx context.Context, id, bootID string, status store.OperationStatus, opErr string, stages []store.OperationStage, finishedAt time.Time) error {
	s.mu.Lock()
	hang := s.hangIDs[id]
	s.mu.Unlock()
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return s.Store.FinishOperation(ctx, id, bootID, status, opErr, stages, finishedAt)
}

type trackingRenewStore struct {
	store.Store
	mu           sync.Mutex
	inFlight     int
	overlapped   bool
	maxNow       time.Time
	outOfOrder   bool
	holdFirst    bool
	firstIn      chan struct{}
	releaseFirst chan struct{}
	renewCount   int
}

func (s *trackingRenewStore) RenewOperationLock(ctx context.Context, opID, bootID string, now time.Time, leaseTTL time.Duration) (store.OperationLock, error) {
	s.mu.Lock()
	s.inFlight++
	s.renewCount++
	if s.inFlight > 1 {
		s.overlapped = true
	}
	if !s.maxNow.IsZero() && now.Before(s.maxNow) {
		s.outOfOrder = true
	} else {
		s.maxNow = now
	}
	shouldHold := s.holdFirst
	if shouldHold {
		s.holdFirst = false
	}
	s.mu.Unlock()

	if shouldHold {
		close(s.firstIn)
		select {
		case <-s.releaseFirst:
		case <-ctx.Done():
		}
	}

	lk, err := s.Store.RenewOperationLock(ctx, opID, bootID, now, leaseTTL)
	s.mu.Lock()
	s.inFlight--
	s.mu.Unlock()
	return lk, err
}

func TestConcurrentRenewalsRemainMonotonic(t *testing.T) {
	t.Run("heartbeat and ConfirmOperationLock serialize renewals without regression", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		st := &trackingRenewStore{
			Store:        baseSt,
			holdFirst:    true,
			firstIn:      make(chan struct{}),
			releaseFirst: make(chan struct{}),
		}
		var clock atomic.Int64
		t0 := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
		clock.Store(t0.UnixNano())

		mgr := New(st, "boot-mono-renew",
			WithLeaseTTL(30*time.Second),
			WithHeartbeatInterval(15*time.Millisecond),
			WithClock(func() time.Time { return time.Unix(0, clock.Load()).UTC() }),
		)
		defer mgr.Shutdown(context.Background())

		err = mgr.RunSync(ctx, "cluster.remove", func(opCtx context.Context) error {
			opID := OperationID(opCtx)
			clock.Store(t0.Add(time.Second).UnixNano())
			select {
			case <-st.firstIn:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for first renewal to enter store")
			}

			clock.Store(t0.Add(4 * time.Second).UnixNano())
			confirmDone := make(chan error, 1)
			go func() {
				confirmDone <- mgr.ConfirmOperationLock(opCtx, opID)
			}()
			time.Sleep(30 * time.Millisecond)
			close(st.releaseFirst)
			if cerr := <-confirmDone; cerr != nil {
				t.Fatalf("ConfirmOperationLock: %v", cerr)
			}

			lk, lerr := baseSt.GetOperationLock(ctx)
			if lerr != nil {
				t.Fatalf("GetOperationLock: %v", lerr)
			}
			mgr.activeMu.Lock()
			active := mgr.active[opID]
			mgr.activeMu.Unlock()
			active.mu.Lock()
			inMemExp := active.latestExpiresAt
			active.mu.Unlock()
			if lk.ExpiresAt.Before(inMemExp) {
				t.Fatalf("persisted SQLite expiry %v trails in-memory expiry %v", lk.ExpiresAt, inMemExp)
			}
			if !lk.ExpiresAt.Equal(t0.Add(34 * time.Second)) {
				t.Fatalf("persisted SQLite expiry = %v, want %v", lk.ExpiresAt, t0.Add(34*time.Second))
			}

			const seed uint64 = 2026122120
			rng := rand.New(rand.NewPCG(seed, seed^0x7777))
			t.Logf("seed=%d", seed)
			var maxPersisted time.Time = lk.ExpiresAt
			for step := range 25 {
				delta := time.Duration(rng.IntN(15)+1) * time.Second
				if rng.IntN(3) == 0 {
					clock.Store(t0.Add(time.Duration(rng.IntN(4)) * time.Second).UnixNano())
				} else {
					clock.Store(t0.Add(delta).UnixNano())
				}
				if cerr := mgr.ConfirmOperationLock(opCtx, opID); cerr != nil {
					t.Fatalf("step %d ConfirmOperationLock: %v", step, cerr)
				}
				curLk, gerr := baseSt.GetOperationLock(ctx)
				if gerr != nil {
					t.Fatalf("step %d GetOperationLock: %v", step, gerr)
				}
				if curLk.ExpiresAt.Before(maxPersisted) {
					t.Fatalf("step %d persisted expiry regressed: %v < %v", step, curLk.ExpiresAt, maxPersisted)
				}
				maxPersisted = curLk.ExpiresAt
				active.mu.Lock()
				memExp := active.latestExpiresAt
				active.mu.Unlock()
				if curLk.ExpiresAt.Before(memExp) {
					t.Fatalf("step %d persisted expiry %v trails in-memory %v", step, curLk.ExpiresAt, memExp)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("RunSync: %v", err)
		}
		st.mu.Lock()
		overlapped := st.overlapped
		st.mu.Unlock()
		if overlapped {
			t.Fatal("RenewOperationLock calls overlapped concurrently for the same operation")
		}
	})

	t.Run("heartbeatLoop does not renew after ConfirmOperationLock declares lock lost", func(t *testing.T) {
		ctx := t.Context()
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		st := &trackingRenewStore{Store: baseSt}
		var clock atomic.Int64
		t0 := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
		clock.Store(t0.UnixNano())

		mgr := New(st, "boot-hb-after-lost",
			WithLeaseTTL(30*time.Second),
			WithHeartbeatInterval(10*time.Millisecond),
			WithClock(func() time.Time { return time.Unix(0, clock.Load()).UTC() }),
		)
		defer mgr.Shutdown(context.Background())

		err = mgr.RunSync(ctx, "cluster.remove", func(opCtx context.Context) error {
			opID := OperationID(opCtx)
			clock.Store(t0.Add(40 * time.Second).UnixNano())
			if cerr := mgr.ConfirmOperationLock(ctx, opID); !errors.Is(cerr, store.ErrLockNotOwned) {
				t.Fatalf("ConfirmOperationLock(past expiry) = %v, want ErrLockNotOwned", cerr)
			}
			st.mu.Lock()
			countAfterLost := st.renewCount
			st.mu.Unlock()

			clock.Store(t0.Add(5 * time.Second).UnixNano())
			time.Sleep(50 * time.Millisecond)

			st.mu.Lock()
			countLater := st.renewCount
			st.mu.Unlock()
			if countLater != countAfterLost {
				t.Fatalf("heartbeatLoop called RenewOperationLock %d times after ConfirmOperationLock lost lock", countLater-countAfterLost)
			}
			return nil
		})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("RunSync = %v, want ErrLockLost", err)
		}
	})

	t.Run("ConfirmOperationLock waiting on renewSem wakes on lostCh, caller cancel, and Shutdown", func(t *testing.T) {
		t.Run("lostCh wakes waiting ConfirmOperationLock while renewSem is held", func(t *testing.T) {
			ctx := t.Context()
			baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer baseSt.Close()

			mgr := New(baseSt, "boot-wait-lost",
				WithLeaseTTL(30*time.Second),
				WithHeartbeatInterval(5*time.Second),
			)
			defer mgr.Shutdown(context.Background())

			err = mgr.RunSync(ctx, "cluster.remove", func(opCtx context.Context) error {
				opID := OperationID(opCtx)
				mgr.activeMu.Lock()
				active := mgr.active[opID]
				mgr.activeMu.Unlock()

				active.renewSem <- struct{}{}
				defer func() { <-active.renewSem }()

				confirmDone := make(chan error, 1)
				go func() {
					confirmDone <- mgr.ConfirmOperationLock(ctx, opID)
				}()
				time.Sleep(25 * time.Millisecond)
				active.loseLock()
				select {
				case cerr := <-confirmDone:
					if !errors.Is(cerr, store.ErrLockNotOwned) {
						t.Fatalf("ConfirmOperationLock after loseLock = %v, want ErrLockNotOwned", cerr)
					}
				case <-time.After(500 * time.Millisecond):
					t.Fatal("ConfirmOperationLock remained wedged on renewSem after loseLock")
				}
				return nil
			})
			if !errors.Is(err, orchestrator.ErrLockLost) {
				t.Fatalf("RunSync = %v, want ErrLockLost", err)
			}
		})

		t.Run("caller cancel and Shutdown wake waiting ConfirmOperationLock while renewSem is held", func(t *testing.T) {
			ctx := t.Context()
			baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer baseSt.Close()

			mgr := New(baseSt, "boot-wait-cancel", WithLeaseTTL(30*time.Second), WithHeartbeatInterval(5*time.Second))
			shutdownDone := make(chan struct{})

			err = mgr.RunSync(ctx, "cluster.remove", func(opCtx context.Context) error {
				opID := OperationID(opCtx)
				mgr.activeMu.Lock()
				active := mgr.active[opID]
				mgr.activeMu.Unlock()

				active.renewSem <- struct{}{}
				defer func() { <-active.renewSem }()

				cCtx, cancelC := context.WithCancel(ctx)
				cancelDone := make(chan error, 1)
				go func() {
					cancelDone <- mgr.ConfirmOperationLock(cCtx, opID)
				}()
				time.Sleep(25 * time.Millisecond)
				cancelC()
				select {
				case cerr := <-cancelDone:
					if !errors.Is(cerr, context.Canceled) {
						t.Fatalf("ConfirmOperationLock(caller cancel) = %v, want context.Canceled", cerr)
					}
				case <-time.After(500 * time.Millisecond):
					t.Fatal("ConfirmOperationLock wedged on renewSem after caller cancel")
				}

				shutErr := make(chan error, 1)
				go func() {
					shutErr <- mgr.ConfirmOperationLock(ctx, opID)
				}()
				time.Sleep(25 * time.Millisecond)
				go func() {
					mgr.Shutdown(context.Background())
					close(shutdownDone)
				}()
				select {
				case serr := <-shutErr:
					if !errors.Is(serr, ErrManagerClosed) {
						t.Fatalf("ConfirmOperationLock(Shutdown) = %v, want ErrManagerClosed", serr)
					}
				case <-time.After(500 * time.Millisecond):
					t.Fatal("ConfirmOperationLock wedged on renewSem during Shutdown")
				}
				return nil
			})
			_ = err
			<-shutdownDone
		})

		t.Run("heartbeatLoop exits promptly on lostCh from outer select and while waiting on renewSem", func(t *testing.T) {
			ctx := t.Context()
			baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer baseSt.Close()

			mgr := New(baseSt, "boot-hb-exit", WithLeaseTTL(30*time.Second), WithHeartbeatInterval(5*time.Second))
			defer mgr.Shutdown(context.Background())

			lostCh := make(chan struct{})
			stop := make(chan struct{})
			defer close(stop)
			active := newActiveOperation(time.Now().UTC().Add(30*time.Second), lostCh, func() {})
			hbDone := make(chan struct{})
			go func() {
				defer close(hbDone)
				mgr.heartbeatLoop("op-outer", time.Now().UTC().Add(30*time.Second), active, stop, func() {})
			}()
			close(lostCh)
			select {
			case <-hbDone:
			case <-time.After(500 * time.Millisecond):
				t.Fatal("heartbeatLoop did not exit outer select on lostCh")
			}

			mgrFast := New(baseSt, "boot-hb-wait-exit", WithLeaseTTL(30*time.Second), WithHeartbeatInterval(15*time.Millisecond))
			defer mgrFast.Shutdown(context.Background())
			lostCh2 := make(chan struct{})
			stop2 := make(chan struct{})
			defer close(stop2)
			active2 := newActiveOperation(time.Now().UTC().Add(30*time.Second), lostCh2, func() {})
			active2.renewSem <- struct{}{}
			defer func() { <-active2.renewSem }()
			hbDone2 := make(chan struct{})
			go func() {
				defer close(hbDone2)
				mgrFast.heartbeatLoop("op-inner", time.Now().UTC().Add(30*time.Second), active2, stop2, func() {})
			}()
			time.Sleep(30 * time.Millisecond)
			close(lostCh2)
			select {
			case <-hbDone2:
			case <-time.After(500 * time.Millisecond):
				t.Fatal("heartbeatLoop did not exit renewSem wait on lostCh")
			}
		})
	})
}
