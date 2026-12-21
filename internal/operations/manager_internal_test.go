package operations

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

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
