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
