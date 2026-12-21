package sqlite_test

import (
	"crypto/sha256"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestJoinTokensLifecycleAndSingleUseClaim(t *testing.T) {
	t.Parallel()
	dbPath := filepath.Join(t.TempDir(), "server.db")
	ctx := t.Context()

	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ver, err := st.SchemaVersion(ctx)
	if err != nil || ver != 7 {
		t.Fatalf("SchemaVersion = %d (err=%v), want 7", ver, err)
	}

	now := time.Date(2026, 12, 19, 19, 0, 0, 0, time.UTC)
	hash := sha256.Sum256([]byte("super-secret-pull-token"))
	rec := store.JoinTokenRecord{
		ID:               "jt0001",
		SecretHash:       hash,
		BootstrapTokenID: "abc123",
		NodeName:         "node2",
		Status:           store.JoinTokenPending,
		CreatedAt:        now,
		ExpiresAt:        now.Add(15 * time.Minute),
	}
	if err := st.CreateJoinToken(ctx, rec); err != nil {
		t.Fatalf("CreateJoinToken: %v", err)
	}

	got, err := st.GetJoinToken(ctx, "jt0001")
	if err != nil {
		t.Fatalf("GetJoinToken: %v", err)
	}
	if got.BootstrapTokenID != "abc123" || got.NodeName != "node2" || got.Status != store.JoinTokenPending {
		t.Fatalf("GetJoinToken = %+v, unexpected fields", got)
	}

	byHash, err := st.GetJoinTokenBySecretHash(ctx, hash)
	if err != nil || byHash.ID != "jt0001" {
		t.Fatalf("GetJoinTokenBySecretHash = (%+v, %v), want jt0001", byHash, err)
	}

	wrongHash := sha256.Sum256([]byte("wrong"))
	if _, err := st.ClaimJoinTokenBundle(ctx, "jt0001", wrongHash, now.Add(time.Minute)); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("ClaimJoinTokenBundle(wrong hash) = %v, want ErrNotFound", err)
	}

	if _, err := st.ClaimJoinTokenBundle(ctx, "jt0001", hash, now.Add(20*time.Minute)); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("ClaimJoinTokenBundle(expired) = %v, want ErrConflict", err)
	}

	// Concurrent claims yield exactly one winner.
	var wins atomic.Int32
	var consumed atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := st.ClaimJoinTokenBundle(ctx, "jt0001", hash, now.Add(time.Minute))
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, store.ErrJoinTokenConsumed):
				consumed.Add(1)
			default:
				t.Errorf("unexpected ClaimJoinTokenBundle error: %v", err)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 || consumed.Load() != 7 {
		t.Fatalf("concurrent ClaimJoinTokenBundle: wins=%d consumed=%d, want 1 and 7", wins.Load(), consumed.Load())
	}

	// Update to prepared with discovered facts and verify persistence across reopen.
	got, err = st.GetJoinToken(ctx, "jt0001")
	if err != nil {
		t.Fatal(err)
	}
	if got.BundleFetchedAt == nil {
		t.Fatal("BundleFetchedAt nil after claim")
	}
	got.Status = store.JoinTokenPrepared
	got.PrivateAddress = "10.0.1.3"
	got.Interface = "enp0s5"
	got.Architecture = "amd64"
	got.MemoryMiB = 2048
	if err := st.UpdateJoinToken(ctx, got); err != nil {
		t.Fatalf("UpdateJoinToken: %v", err)
	}

	list, err := st.ListJoinTokens(ctx)
	if err != nil || len(list) != 1 || list[0].Status != store.JoinTokenPrepared {
		t.Fatalf("ListJoinTokens = (%+v, %v), want 1 prepared token", list, err)
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()
	persisted, err := st2.GetJoinToken(ctx, "jt0001")
	if err != nil {
		t.Fatalf("GetJoinToken after reopen: %v", err)
	}
	if persisted.PrivateAddress != "10.0.1.3" || persisted.MemoryMiB != 2048 || persisted.BundleFetchedAt == nil {
		t.Fatalf("persisted token mismatch: %+v", persisted)
	}

	// Prepared token cannot be claimed even if bundle_fetched_at is nil.
	prepRec := store.JoinTokenRecord{
		ID:               "jt0002",
		SecretHash:       sha256.Sum256([]byte("prep-secret")),
		BootstrapTokenID: "def456",
		NodeName:         "node3",
		Status:           store.JoinTokenPrepared,
		CreatedAt:        now,
		ExpiresAt:        now.Add(15 * time.Minute),
	}
	if err := st2.CreateJoinToken(ctx, prepRec); err != nil {
		t.Fatalf("CreateJoinToken(prepared): %v", err)
	}
	if _, err := st2.ClaimJoinTokenBundle(ctx, "jt0002", prepRec.SecretHash, now.Add(time.Minute)); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("ClaimJoinTokenBundle(prepared) = %v, want ErrConflict", err)
	}

	// Snapshot and Restore preserve join_tokens rows.
	snapPath := filepath.Join(t.TempDir(), "snap.db")
	if err := st2.Snapshot(ctx, snapPath); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	if err := sqlite.Restore(ctx, snapPath, restoredPath); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	st3, err := sqlite.Open(ctx, restoredPath)
	if err != nil {
		t.Fatalf("Open(restored): %v", err)
	}
	defer st3.Close()
	restoredTok, err := st3.GetJoinToken(ctx, "jt0001")
	if err != nil || restoredTok.PrivateAddress != "10.0.1.3" || restoredTok.Status != store.JoinTokenPrepared {
		t.Fatalf("GetJoinToken after Restore = (%+v, %v), want prepared jt0001", restoredTok, err)
	}
}
