package sqlite_test

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestClusterStateAtomicRevisionCAS(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()

	if _, err := st.GetClusterState(ctx); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("initial GetClusterState err = %v, want ErrNotFound", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	want := store.ClusterRecord{
		Engine: store.EngineSpec{Type: "primary", Version: "v1.37.2"},
		Components: map[string]string{
			"server":         "v0.2.0",
			"zot":            "v2.1.0",
			"cert_manager":   "v1.18.0",
			"metrics_server": "v0.8.0",
		},
		Storage: store.ClusterStorage{
			Default: "fast-ssd",
			Providers: []store.ClusterStorageProvider{{
				Name:    "block",
				Version: "v2.25.0",
				Options: map[string]string{"endpoint": "https://api.example.test/v1"},
				Backends: []store.ClusterStorageBackend{{
					Name:    "fast-ssd",
					Options: map[string]string{"fs": "ext4"},
				}},
			}},
		},
		ACME: model.ACMEConfig{
			Email:  "ops@example.com",
			Server: "https://acme.example.test/dir",
		},
		Domain:    "c1.example.com",
		UpdatedAt: now,
	}

	if _, err := st.PutClusterState(ctx, want, 1); !errors.Is(err, store.ErrRevisionMismatch) {
		t.Fatalf("PutClusterState(expected=1 on empty) err = %v, want ErrRevisionMismatch", err)
	}

	created, err := st.PutClusterState(ctx, want, 0)
	if err != nil {
		t.Fatalf("PutClusterState(expected=0): %v", err)
	}
	if created.Revision != 1 {
		t.Fatalf("created.Revision = %d, want 1", created.Revision)
	}

	got, err := st.GetClusterState(ctx)
	if err != nil {
		t.Fatalf("GetClusterState: %v", err)
	}
	if got.Revision != 1 || got.Domain != "c1.example.com" || got.Engine != want.Engine || got.Components["server"] != "v0.2.0" || got.Storage.Default != "fast-ssd" || got.ACME.Email != "ops@example.com" {
		t.Fatalf("GetClusterState mismatch: %+v", got)
	}

	next := got
	next.Domain = "c2.example.com"
	next.UpdatedAt = now.Add(time.Minute)
	if _, err := st.PutClusterState(ctx, next, 0); !errors.Is(err, store.ErrRevisionMismatch) {
		t.Fatalf("PutClusterState(stale expected=0) err = %v, want ErrRevisionMismatch", err)
	}

	updated, err := st.PutClusterState(ctx, next, 1)
	if err != nil {
		t.Fatalf("PutClusterState(expected=1): %v", err)
	}
	if updated.Revision != 2 || updated.Domain != "c2.example.com" {
		t.Fatalf("updated = %+v, want revision 2 domain c2.example.com", updated)
	}
}

func TestNodesCRUDAndStatusConstraints(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	cp := store.NodeRecord{
		Name:           "node-1",
		ControlPlane:   true,
		Target:         "root@203.0.113.10",
		HostKey:        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestKey",
		PrivateAddress: "10.0.0.10",
		Interface:      "eth0",
		PublicAddress:  "203.0.113.10",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	worker := store.NodeRecord{
		Name:           "node-2",
		ControlPlane:   false,
		PrivateAddress: "10.0.0.11",
		Interface:      "eth0",
		Architecture:   "arm64",
		MemoryMiB:      4096,
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	if err := st.UpsertNode(ctx, cp); err != nil {
		t.Fatalf("UpsertNode(cp): %v", err)
	}
	if err := st.UpsertNode(ctx, worker); err != nil {
		t.Fatalf("UpsertNode(worker): %v", err)
	}

	bad := worker
	bad.Status = "bogus"
	if err := st.UpsertNode(ctx, bad); err == nil {
		t.Fatal("UpsertNode with invalid status unexpectedly succeeded")
	}

	worker.Status = store.NodeStatusPendingUninstall
	worker.UpdatedAt = now.Add(time.Minute)
	if err := st.UpsertNode(ctx, worker); err != nil {
		t.Fatalf("UpsertNode(pending-uninstall): %v", err)
	}

	got, err := st.GetNode(ctx, "node-2")
	if err != nil {
		t.Fatalf("GetNode(node-2): %v", err)
	}
	if got.Status != store.NodeStatusPendingUninstall || got.Target != "" || got.Architecture != "arm64" {
		t.Fatalf("GetNode(node-2) = %+v", got)
	}

	list, err := st.ListNodes(ctx)
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	if len(list) != 2 || list[0].Name != "node-1" || list[1].Name != "node-2" {
		t.Fatalf("ListNodes = %+v, want [node-1 node-2]", list)
	}

	if err := st.DeleteNode(ctx, "node-2"); err != nil {
		t.Fatalf("DeleteNode: %v", err)
	}
	if _, err := st.GetNode(ctx, "node-2"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetNode after delete err = %v, want ErrNotFound", err)
	}
}

func TestSnapshotAndRestoreRoundTrip(t *testing.T) {
	st, srcPath := openTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
		Domain:    "snap.example.com",
		UpdatedAt: now,
	}, 0); err != nil {
		t.Fatalf("PutClusterState: %v", err)
	}
	if err := st.UpsertNode(ctx, store.NodeRecord{
		Name:           "cp-1",
		ControlPlane:   true,
		PrivateAddress: "10.0.0.10",
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-snap",
		IdempotencyKey: "idem-snap",
		Kind:           "cluster.apply",
		BootID:         "boot-a",
		Now:            now,
		LeaseTTL:       time.Minute,
	}); err != nil {
		t.Fatalf("StartOperation: %v", err)
	}
	if err := st.FinishOperation(ctx, "op-snap", "boot-a", store.OpSucceeded, "", nil, now.Add(time.Second)); err != nil {
		t.Fatalf("FinishOperation: %v", err)
	}

	snapPath := filepath.Join(t.TempDir(), "backup.db")
	if err := st.Snapshot(ctx, snapPath); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	corruptPath := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(corruptPath, []byte("not a sqlite db"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sqlite.Restore(ctx, corruptPath, filepath.Join(t.TempDir(), "out.db")); err == nil {
		t.Fatal("Restore(corrupt) unexpectedly succeeded")
	}

	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
		Domain:    "mutated.example.com",
		UpdatedAt: now.Add(time.Minute),
	}, 1); err != nil {
		t.Fatalf("PutClusterState mutate: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close before restore: %v", err)
	}

	if err := sqlite.Restore(ctx, snapPath, srcPath); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	reopened, err := sqlite.Open(ctx, srcPath)
	if err != nil {
		t.Fatalf("Open restored DB: %v", err)
	}
	defer reopened.Close()

	gotState, err := reopened.GetClusterState(ctx)
	if err != nil {
		t.Fatalf("GetClusterState after restore: %v", err)
	}
	if gotState.Domain != "snap.example.com" || gotState.Revision != 1 {
		t.Errorf("restored cluster_state = %+v, want domain snap.example.com rev 1", gotState)
	}
	nodes, err := reopened.ListNodes(ctx)
	if err != nil || len(nodes) != 1 || nodes[0].Name != "cp-1" {
		t.Errorf("restored nodes = %+v (err=%v), want [cp-1]", nodes, err)
	}
	op, err := reopened.GetOperation(ctx, "op-snap")
	if err != nil || op.Status != store.OpSucceeded || op.IdempotencyKey != "idem-snap" {
		t.Errorf("restored operation = %+v (err=%v)", op, err)
	}
}

func TestOperationLockIdempotencyLeaseAndCrashRecovery(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
		UpdatedAt: t0,
	}, 0); err != nil {
		t.Fatalf("PutClusterState: %v", err)
	}

	wrongRev := int64(2)
	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:               "op-bad-rev",
		IdempotencyKey:   "idem-bad-rev",
		Kind:             "cluster.apply",
		BootID:           "boot-1",
		ExpectedRevision: &wrongRev,
		Now:              t0,
		LeaseTTL:         30 * time.Second,
	}); !errors.Is(err, store.ErrRevisionMismatch) {
		t.Fatalf("StartOperation wrong revision err = %v, want ErrRevisionMismatch", err)
	}
	if _, err := st.GetOperationLock(ctx); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("lock acquired despite revision mismatch: err = %v", err)
	}

	rev1 := int64(1)
	res1, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:               "op-1",
		IdempotencyKey:   "idem-1",
		Kind:             "cluster.apply",
		BootID:           "boot-1",
		ExpectedRevision: &rev1,
		Now:              t0,
		LeaseTTL:         30 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartOperation(op-1): %v", err)
	}
	if res1.Deduplicated || res1.Operation.ID != "op-1" || res1.Operation.Status != store.OpRunning {
		t.Fatalf("res1 = %+v", res1)
	}

	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:               "op-2",
		IdempotencyKey:   "idem-2",
		Kind:             "cluster.apply",
		BootID:           "boot-1",
		ExpectedRevision: &rev1,
		Now:              t0.Add(5 * time.Second),
		LeaseTTL:         30 * time.Second,
	}); !errors.Is(err, store.ErrLockHeld) {
		t.Fatalf("StartOperation concurrent err = %v, want ErrLockHeld", err)
	}

	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
		Domain:    "changed.example.com",
		UpdatedAt: t0.Add(6 * time.Second),
	}, 1); err != nil {
		t.Fatalf("PutClusterState bump: %v", err)
	}
	retryRes, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:               "op-1-retry",
		IdempotencyKey:   "idem-1",
		Kind:             "cluster.apply",
		BootID:           "boot-1",
		ExpectedRevision: &rev1,
		Now:              t0.Add(7 * time.Second),
		LeaseTTL:         30 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartOperation retry with same idempotency_key: %v", err)
	}
	if !retryRes.Deduplicated || retryRes.Operation.ID != "op-1" {
		t.Fatalf("retryRes = %+v, want Deduplicated=true ID=op-1", retryRes)
	}

	renewed, err := st.RenewOperationLock(ctx, "op-1", "boot-1", t0.Add(10*time.Second), 30*time.Second)
	if err != nil {
		t.Fatalf("RenewOperationLock(owner): %v", err)
	}
	if !renewed.ExpiresAt.Equal(t0.Add(40 * time.Second)) {
		t.Errorf("renewed ExpiresAt = %v, want %v", renewed.ExpiresAt, t0.Add(40*time.Second))
	}
	olderRenew, err := st.RenewOperationLock(ctx, "op-1", "boot-1", t0.Add(7*time.Second), 30*time.Second)
	if err != nil {
		t.Fatalf("RenewOperationLock(older now): %v", err)
	}
	if !olderRenew.ExpiresAt.Equal(t0.Add(40 * time.Second)) {
		t.Errorf("olderRenew ExpiresAt = %v, want monotonic %v", olderRenew.ExpiresAt, t0.Add(40*time.Second))
	}
	persistedLock, err := st.GetOperationLock(ctx)
	if err != nil {
		t.Fatalf("GetOperationLock after older renewal: %v", err)
	}
	if !persistedLock.ExpiresAt.Equal(t0.Add(40 * time.Second)) {
		t.Errorf("persisted ExpiresAt = %v, want monotonic %v", persistedLock.ExpiresAt, t0.Add(40*time.Second))
	}
	if _, err := st.RenewOperationLock(ctx, "op-other", "boot-1", t0.Add(12*time.Second), 30*time.Second); !errors.Is(err, store.ErrLockNotOwned) {
		t.Errorf("RenewOperationLock(non-owner) err = %v, want ErrLockNotOwned", err)
	}
	if _, err := st.RenewOperationLock(ctx, "op-1", "boot-1", t0.Add(41*time.Second), 30*time.Second); !errors.Is(err, store.ErrLockNotOwned) {
		t.Errorf("RenewOperationLock(after expiry) err = %v, want ErrLockNotOwned", err)
	}

	ev1, err := st.AppendOperationEvent(ctx, store.OperationEvent{
		OperationID: "op-1",
		Type:        "stage",
		PayloadJSON: `{"stage":"apply"}`,
		CreatedAt:   t0.Add(11 * time.Second),
	})
	if err != nil || ev1.Seq <= 0 {
		t.Fatalf("AppendOperationEvent(1): ev=%+v err=%v", ev1, err)
	}
	ev2, err := st.AppendOperationEvent(ctx, store.OperationEvent{
		OperationID: "op-1",
		Type:        "progress",
		PayloadJSON: `{"state":"waiting"}`,
		CreatedAt:   t0.Add(12 * time.Second),
	})
	if err != nil || ev2.Seq <= ev1.Seq {
		t.Fatalf("AppendOperationEvent(2): ev=%+v err=%v", ev2, err)
	}
	replayed, err := st.ListOperationEvents(ctx, "op-1", ev1.Seq)
	if err != nil || len(replayed) != 1 || replayed[0].Seq != ev2.Seq {
		t.Fatalf("ListOperationEvents(after=%d) = %+v (err=%v)", ev1.Seq, replayed, err)
	}

	recovered, err := st.RecoverInterruptedOperations(ctx, "boot-2", t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("RecoverInterruptedOperations: %v", err)
	}
	if recovered != 1 {
		t.Errorf("recovered = %d, want 1", recovered)
	}
	opAfter, err := st.GetOperation(ctx, "op-1")
	if err != nil {
		t.Fatalf("GetOperation(op-1): %v", err)
	}
	if opAfter.Status != store.OpInterrupted || opAfter.FinishedAt == nil {
		t.Errorf("opAfter = %+v, want status=interrupted and non-nil FinishedAt", opAfter)
	}
	if _, err := st.GetOperationLock(ctx); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("stale lock not cleared on recovery: err = %v", err)
	}

	res2, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-3",
		IdempotencyKey: "idem-3",
		Kind:           "cluster.apply",
		BootID:         "boot-2",
		Now:            t0.Add(61 * time.Second),
		LeaseTTL:       30 * time.Second,
	})
	if err != nil || res2.Operation.ID != "op-3" {
		t.Fatalf("StartOperation after recovery: res=%+v err=%v", res2, err)
	}
}

func TestMigrationV1ToV2PreservesExistingRows(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "v1.db")

	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	nowStr := now.Format(time.RFC3339Nano)
	expStr := now.Add(time.Hour).Format(time.RFC3339Nano)
	sessHash := sha256.Sum256([]byte("v1-session"))
	tokHash := sha256.Sum256([]byte("v1-token"))

	v1DDL := `
CREATE TABLE schema_migrations (
	version INTEGER PRIMARY KEY,
	applied_at TEXT NOT NULL
);
CREATE TABLE auth_credentials (
	id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	password_hash TEXT NOT NULL,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE TABLE sessions (
	id_hash BLOB PRIMARY KEY,
	subject TEXT NOT NULL,
	created_at TEXT NOT NULL,
	expires_at TEXT NOT NULL
);
CREATE TABLE api_tokens (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	token_hash BLOB NOT NULL UNIQUE,
	subject TEXT NOT NULL,
	kind TEXT NOT NULL,
	created_at TEXT NOT NULL,
	expires_at TEXT,
	last_used_at TEXT,
	revoked_at TEXT
);
CREATE TABLE cluster_meta (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
`
	if _, err := raw.ExecContext(ctx, v1DDL); err != nil {
		t.Fatalf("seed v1 schema: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO schema_migrations (version, applied_at) VALUES (1, ?)`, nowStr); err != nil {
		t.Fatalf("seed migration v1: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO auth_credentials (id, kind, password_hash, created_at, updated_at) VALUES ('admin', 'admin_password', 'argon2id$v1', ?, ?)`, nowStr, nowStr); err != nil {
		t.Fatalf("seed cred: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO sessions (id_hash, subject, created_at, expires_at) VALUES (?, 'admin', ?, ?)`, sessHash[:], nowStr, expStr); err != nil {
		t.Fatalf("seed session: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO api_tokens (id, name, token_hash, subject, kind, created_at) VALUES ('tok_v1', 'v1-cli', ?, 'admin', 'api', ?)`, tokHash[:], nowStr); err != nil {
		t.Fatalf("seed token: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO cluster_meta (key, value, updated_at) VALUES ('boot_id', 'v1-boot', ?)`, nowStr); err != nil {
		t.Fatalf("seed meta: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw v1 db: %v", err)
	}

	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open on v1 db: %v", err)
	}
	defer st.Close()

	ver, err := st.SchemaVersion(ctx)
	if err != nil || ver != 7 {
		t.Fatalf("SchemaVersion = %d (err=%v), want 7", ver, err)
	}
	cred, err := st.GetAdminCredential(ctx)
	if err != nil || cred.PasswordHash != "argon2id$v1" {
		t.Fatalf("GetAdminCredential after v1->v2 = %+v (err=%v)", cred, err)
	}
	sess, err := st.GetSession(ctx, sessHash)
	if err != nil || sess.Subject != "admin" {
		t.Fatalf("GetSession after v1->v2 = %+v (err=%v)", sess, err)
	}
	tok, err := st.GetAPITokenByHash(ctx, tokHash)
	if err != nil || tok.ID != "tok_v1" {
		t.Fatalf("GetAPITokenByHash after v1->v2 = %+v (err=%v)", tok, err)
	}
	meta, err := st.GetClusterMeta(ctx, "boot_id")
	if err != nil || meta.Value != "v1-boot" {
		t.Fatalf("GetClusterMeta after v1->v2 = %+v (err=%v)", meta, err)
	}
	if _, err := st.PutClusterState(ctx, store.ClusterRecord{Domain: "migrated.example.com", UpdatedAt: now}, 0); err != nil {
		t.Fatalf("PutClusterState after v1->v2: %v", err)
	}
}

func TestStateTransitionsIdempotencyConflictExpiredTakeoverAndRestoreGuards(t *testing.T) {
	st, dbPath := openTestStore(t)
	ctx := t.Context()
	t0 := time.Now().UTC().Truncate(time.Second)

	res1, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-a",
		IdempotencyKey: "idem-a",
		Kind:           "cluster.apply",
		BootID:         "boot-1",
		Now:            t0,
		LeaseTTL:       10 * time.Second,
	})
	if err != nil || res1.Deduplicated {
		t.Fatalf("StartOperation(op-a): res=%+v err=%v", res1, err)
	}

	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-mismatch",
		IdempotencyKey: "idem-a",
		Kind:           "app.deploy",
		BootID:         "boot-1",
		Now:            t0.Add(time.Second),
		LeaseTTL:       10 * time.Second,
	}); !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("StartOperation(kind mismatch) err = %v, want ErrIdempotencyConflict", err)
	}

	renewed, err := st.RenewOperationLock(ctx, "op-a", "boot-1", time.Time{}, 10*time.Second)
	if err != nil {
		t.Fatalf("RenewOperationLock(zero now) err = %v", err)
	}
	if !renewed.ExpiresAt.After(t0) {
		t.Fatalf("RenewOperationLock(zero now) ExpiresAt = %v, want after %v", renewed.ExpiresAt, t0)
	}

	res2, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-b",
		IdempotencyKey: "idem-b",
		Kind:           "cluster.apply",
		BootID:         "boot-2",
		Now:            t0.Add(20 * time.Second),
		LeaseTTL:       10 * time.Second,
	})
	if err != nil || res2.InterruptedOperationID != "op-a" {
		t.Fatalf("StartOperation(expired takeover): res=%+v err=%v", res2, err)
	}
	opA, err := st.GetOperation(ctx, "op-a")
	if err != nil || opA.Status != store.OpInterrupted {
		t.Fatalf("op-a after takeover = %+v (err=%v), want interrupted", opA, err)
	}
	evsA, err := st.ListOperationEvents(ctx, "op-a", 0)
	if err != nil || len(evsA) != 1 || evsA[0].Type != "interrupted" {
		t.Fatalf("op-a events after takeover = %+v (err=%v), want 1 interrupted event", evsA, err)
	}

	if err := st.UpdateOperationStages(ctx, "op-a", []store.OperationStage{{Name: "late", Status: "done"}}, t0.Add(21*time.Second)); !errors.Is(err, store.ErrOperationNotRunning) {
		t.Fatalf("late UpdateOperationStages err = %v, want ErrOperationNotRunning", err)
	}
	if err := st.FinishOperation(ctx, "op-a", "boot-1", store.OpSucceeded, "", nil, t0.Add(21*time.Second)); !errors.Is(err, store.ErrOperationNotRunning) {
		t.Fatalf("late FinishOperation err = %v, want ErrOperationNotRunning", err)
	}
	if _, err := st.AppendOperationEvent(ctx, store.OperationEvent{OperationID: "op-missing", Type: "progress", PayloadJSON: "{}"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("AppendOperationEvent(missing op) err = %v, want ErrNotFound", err)
	}

	snapPath := filepath.Join(t.TempDir(), "snap.db")
	if err := st.Snapshot(ctx, snapPath); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	_ = st.Close()

	linkPath := filepath.Join(t.TempDir(), "snap-link.db")
	if err := os.Symlink(snapPath, linkPath); err != nil {
		t.Fatal(err)
	}
	if err := sqlite.Restore(ctx, linkPath, dbPath); err == nil {
		t.Fatal("Restore accepted symlink snapshot")
	}
	if err := sqlite.Restore(ctx, t.TempDir(), dbPath); err == nil {
		t.Fatal("Restore accepted directory snapshot")
	}

	if err := os.WriteFile(dbPath+"-journal", []byte("stale-journal"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sqlite.Restore(ctx, snapPath, dbPath); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if _, err := os.Stat(dbPath + "-journal"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stale -journal sidecar not removed by Restore: err=%v", err)
	}
	fi, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("Stat restored db: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("restored db mode = %o, want 0600", fi.Mode().Perm())
	}
}

func TestClusterStateV4MigrationAndCloseWALCheckpoint(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "server.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	v3SQL := `
CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
INSERT INTO schema_migrations (version, applied_at) VALUES (1, '2026-01-01T00:00:00Z'), (2, '2026-01-01T00:00:00Z'), (3, '2026-01-01T00:00:00Z');
CREATE TABLE auth_credentials (id TEXT PRIMARY KEY, kind TEXT NOT NULL, password_hash TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE sessions (id_hash BLOB PRIMARY KEY, subject TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE api_tokens (id TEXT PRIMARY KEY, name TEXT NOT NULL, token_hash BLOB NOT NULL UNIQUE, subject TEXT NOT NULL, kind TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT, last_used_at TEXT, revoked_at TEXT);
CREATE TABLE cluster_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE cluster_state (id INTEGER PRIMARY KEY CHECK (id = 1), engine_json TEXT NOT NULL DEFAULT '{}', components_json TEXT NOT NULL DEFAULT '{}', storage_json TEXT NOT NULL DEFAULT '{}', acme_json TEXT NOT NULL DEFAULT '{}', domain TEXT NOT NULL DEFAULT '', cluster_revision INTEGER NOT NULL DEFAULT 0 CHECK (cluster_revision >= 0), updated_at TEXT NOT NULL);
INSERT INTO cluster_state (id, engine_json, components_json, storage_json, acme_json, domain, cluster_revision, updated_at)
VALUES (1, '{"type":"primary","version":"v1.37.2"}', '{"server":"v0.2.0"}', '{"default":"local"}', '{"email":"old@example.com"}', 'old.example.com', 3, '2026-01-01T00:00:00Z');
CREATE TABLE nodes (name TEXT PRIMARY KEY, control_plane INTEGER NOT NULL CHECK (control_plane IN (0, 1)), target TEXT NOT NULL DEFAULT '', host_key TEXT NOT NULL DEFAULT '', private_address TEXT NOT NULL, interface TEXT NOT NULL DEFAULT '', public_address TEXT NOT NULL DEFAULT '', architecture TEXT NOT NULL DEFAULT '', memory_mib INTEGER NOT NULL DEFAULT 0 CHECK (memory_mib >= 0), status TEXT NOT NULL CHECK (status IN ('active', 'pending-uninstall')), created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE operation_lock (id INTEGER PRIMARY KEY CHECK (id = 1), operation_id TEXT NOT NULL, boot_id TEXT NOT NULL, acquired_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE operations (id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE, kind TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted')), boot_id TEXT NOT NULL, cluster_revision INTEGER NOT NULL DEFAULT 0, app_revision INTEGER NOT NULL DEFAULT 0, stages_json TEXT NOT NULL DEFAULT '[]', error TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, updated_at TEXT NOT NULL, finished_at TEXT);
CREATE TABLE operation_events (id INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE apps (project TEXT NOT NULL, environment TEXT NOT NULL, name TEXT NOT NULL, spec_json TEXT NOT NULL, secret_hashes_json TEXT NOT NULL DEFAULT '{}', source TEXT NOT NULL CHECK (source IN ('cli', 'console')), app_revision INTEGER NOT NULL DEFAULT 1 CHECK (app_revision >= 1), created_at TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (project, environment, name));
`
	if _, err := rawDB.ExecContext(ctx, v3SQL); err != nil {
		rawDB.Close()
		t.Fatalf("seed v3: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close rawDB: %v", err)
	}

	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open(v3->v4): %v", err)
	}
	ver, err := st.SchemaVersion(ctx)
	if err != nil || ver != 7 {
		st.Close()
		t.Fatalf("SchemaVersion = %d (err=%v), want 7", ver, err)
	}

	migrated, err := st.GetClusterState(ctx)
	if err != nil {
		st.Close()
		t.Fatalf("GetClusterState after v3->v4: %v", err)
	}
	if migrated.Revision != 3 || migrated.Domain != "old.example.com" || migrated.ACME.Email != "old@example.com" {
		st.Close()
		t.Fatalf("migrated row mismatch: %+v", migrated)
	}

	now := time.Now().UTC().Truncate(time.Second)
	next := migrated
	next.Ref = "prod"
	next.Features = model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.8.1"}
	next.Source = model.AppSourceConsole
	next.Storage = store.ClusterStorage{
		Default: "block",
		Providers: []store.ClusterStorageProvider{{
			Name:       "block",
			Version:    "v2.25.0",
			SecretRefs: map[string]string{"token": "BLOCK_TOKEN"},
			SecretHash: "abc123",
			Shorthand:  true,
			Backends:   []store.ClusterStorageBackend{{Name: "block"}},
		}},
	}
	next.UpdatedAt = now
	saved, err := st.PutClusterState(ctx, next, 3)
	if err != nil {
		st.Close()
		t.Fatalf("PutClusterState v4: %v", err)
	}
	if saved.Revision != 4 {
		st.Close()
		t.Fatalf("saved.Revision = %d, want 4", saved.Revision)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if walInfo, err := os.Stat(dbPath + "-wal"); err == nil && walInfo.Size() > 0 {
		t.Fatalf("WAL file not truncated on Close: size=%d", walInfo.Size())
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Stat WAL: %v", err)
	}

	reopened, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	defer reopened.Close()
	got, err := reopened.GetClusterState(ctx)
	if err != nil {
		t.Fatalf("GetClusterState after reopen: %v", err)
	}
	if got.Ref != "prod" || !got.Features.MetricsServer || got.Features.MetricsServerVersion != "v0.8.1" || got.Source != model.AppSourceConsole {
		t.Fatalf("reopened v4 fields mismatch: %+v", got)
	}
	if len(got.Storage.Providers) != 1 || got.Storage.Providers[0].SecretRefs["token"] != "BLOCK_TOKEN" || got.Storage.Providers[0].SecretHash != "abc123" || !got.Storage.Providers[0].Shorthand {
		t.Fatalf("reopened storage provider metadata mismatch: %+v", got.Storage.Providers)
	}

	got.Storage.Providers[0].SecretRefs["token"] = "MUTATED"
	got2, err := reopened.GetClusterState(ctx)
	if err != nil {
		t.Fatalf("second GetClusterState: %v", err)
	}
	if got2.Storage.Providers[0].SecretRefs["token"] != "BLOCK_TOKEN" {
		t.Fatalf("GetClusterState shared SecretRefs map across calls: %+v", got2.Storage.Providers[0].SecretRefs)
	}

	badSource := got2
	badSource.Source = model.AppSource("invalid")
	if _, err := reopened.PutClusterState(ctx, badSource, got2.Revision); err == nil {
		t.Fatalf("PutClusterState accepted invalid Source, want error")
	}

	snapPath := filepath.Join(t.TempDir(), "v4.snap")
	if err := reopened.Snapshot(ctx, snapPath); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	if err := sqlite.Restore(ctx, snapPath, restoredPath); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	restored, err := sqlite.Open(ctx, restoredPath)
	if err != nil {
		t.Fatalf("Open restored: %v", err)
	}
	snapRec, err := restored.GetClusterState(ctx)
	if err != nil {
		restored.Close()
		t.Fatalf("GetClusterState(restored): %v", err)
	}
	if snapRec.Ref != "prod" || !snapRec.Features.MetricsServer || snapRec.Source != model.AppSourceConsole || snapRec.Storage.Providers[0].SecretRefs["token"] != "BLOCK_TOKEN" {
		restored.Close()
		t.Fatalf("restored v4 state mismatch: %+v", snapRec)
	}
	if err := restored.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := restored.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestRenewOperationLockConcurrentAndBoundaries(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()

	t0 := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:       "op-mono",
		Kind:     "cluster.remove",
		BootID:   "boot-1",
		Now:      t0,
		LeaseTTL: 30 * time.Second,
	}); err != nil {
		t.Fatalf("StartOperation: %v", err)
	}

	if _, err := st.RenewOperationLock(ctx, "op-mono", "boot-1", t0.Add(30*time.Second), 30*time.Second); !errors.Is(err, store.ErrLockNotOwned) {
		t.Fatalf("RenewOperationLock(now == curExp) err = %v, want ErrLockNotOwned", err)
	}

	r1, err := st.RenewOperationLock(ctx, "op-mono", "boot-1", t0.Add(5*time.Second), 30*time.Second)
	if err != nil || !r1.ExpiresAt.Equal(t0.Add(35*time.Second)) {
		t.Fatalf("RenewOperationLock(+5s, 30s) = (%+v, %v), want +35s", r1, err)
	}

	rEq, err := st.RenewOperationLock(ctx, "op-mono", "boot-1", t0.Add(5*time.Second), 30*time.Second)
	if err != nil || !rEq.ExpiresAt.Equal(t0.Add(35*time.Second)) {
		t.Fatalf("RenewOperationLock(equal expiry) = (%+v, %v), want +35s", rEq, err)
	}

	rShortTTL, err := st.RenewOperationLock(ctx, "op-mono", "boot-1", t0.Add(10*time.Second), 10*time.Second)
	if err != nil || !rShortTTL.ExpiresAt.Equal(t0.Add(35*time.Second)) {
		t.Fatalf("RenewOperationLock(shorter TTL) = (%+v, %v), want +35s", rShortTTL, err)
	}

	if _, err := st.RenewOperationLock(ctx, "op-mono", "boot-1", t0.Add(10*time.Second), 0); err == nil {
		t.Fatal("RenewOperationLock(ttl<=0) = nil, want error")
	}

	rAdvance, err := st.RenewOperationLock(ctx, "op-mono", "boot-1", t0.Add(10*time.Second), 30*time.Second)
	if err != nil || !rAdvance.ExpiresAt.Equal(t0.Add(40*time.Second)) {
		t.Fatalf("RenewOperationLock(+10s, 30s) = (%+v, %v), want +40s", rAdvance, err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ts := t0.Add(time.Duration(1+id) * time.Second)
			lk, rerr := st.RenewOperationLock(ctx, "op-mono", "boot-1", ts, 30*time.Second)
			if rerr != nil {
				errs <- rerr
				return
			}
			if lk.ExpiresAt.Before(t0.Add(40 * time.Second)) {
				errs <- errors.New("concurrent RenewOperationLock regressed below +40s")
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	finalLock, err := st.GetOperationLock(ctx)
	if err != nil {
		t.Fatalf("GetOperationLock: %v", err)
	}
	if !finalLock.ExpiresAt.Equal(t0.Add(46 * time.Second)) {
		t.Fatalf("final persisted ExpiresAt = %v, want %v", finalLock.ExpiresAt, t0.Add(46*time.Second))
	}
}

func TestMigrationV6ToV7PreservesRowsAndSupportsNewPrimitives(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "v6.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	v6SQL := `
CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
INSERT INTO schema_migrations (version, applied_at) VALUES (1, '2026-12-01T00:00:00Z'), (2, '2026-12-01T00:00:00Z'), (3, '2026-12-01T00:00:00Z'), (4, '2026-12-01T00:00:00Z'), (5, '2026-12-01T00:00:00Z'), (6, '2026-12-01T00:00:00Z');
CREATE TABLE auth_credentials (id TEXT PRIMARY KEY, kind TEXT NOT NULL, password_hash TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE sessions (id_hash BLOB PRIMARY KEY, subject TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE api_tokens (id TEXT PRIMARY KEY, name TEXT NOT NULL, token_hash BLOB NOT NULL UNIQUE, subject TEXT NOT NULL, kind TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT, last_used_at TEXT, revoked_at TEXT);
CREATE TABLE cluster_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE cluster_state (id INTEGER PRIMARY KEY CHECK (id = 1), ref TEXT NOT NULL DEFAULT '', engine_json TEXT NOT NULL DEFAULT '{}', components_json TEXT NOT NULL DEFAULT '{}', features_json TEXT NOT NULL DEFAULT '{}', storage_json TEXT NOT NULL DEFAULT '{}', acme_json TEXT NOT NULL DEFAULT '{}', domain TEXT NOT NULL DEFAULT '', source TEXT NOT NULL DEFAULT 'cli' CHECK (source IN ('cli', 'console')), cluster_revision INTEGER NOT NULL DEFAULT 0 CHECK (cluster_revision >= 0), updated_at TEXT NOT NULL);
INSERT INTO cluster_state (id, ref, engine_json, components_json, features_json, storage_json, acme_json, domain, source, cluster_revision, updated_at)
VALUES (1, 'prod', '{"type":"primary","version":"v1.37.2"}', '{"server":"v0.2.0"}', '{}', '{"default":"local"}', '{"email":"ops@example.com"}', 'apps.example.com', 'cli', 5, '2026-12-01T00:00:00Z');
CREATE TABLE nodes (name TEXT PRIMARY KEY, control_plane INTEGER NOT NULL CHECK (control_plane IN (0, 1)), target TEXT NOT NULL DEFAULT '', host_key TEXT NOT NULL DEFAULT '', private_address TEXT NOT NULL, interface TEXT NOT NULL DEFAULT '', public_address TEXT NOT NULL DEFAULT '', architecture TEXT NOT NULL DEFAULT '', memory_mib INTEGER NOT NULL DEFAULT 0 CHECK (memory_mib >= 0), status TEXT NOT NULL CHECK (status IN ('active', 'pending-uninstall')), created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
INSERT INTO nodes (name, control_plane, target, host_key, private_address, interface, public_address, architecture, memory_mib, status, created_at, updated_at)
VALUES ('node1', 1, 'root@10.0.0.1:22', 'ssh-ed25519 AAAA', '10.0.0.1', 'eth0', '', 'amd64', 2048, 'active', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'),
       ('worker1', 0, 'root@10.0.0.2:22', 'ssh-ed25519 BBBB', '10.0.0.2', 'eth0', '', 'amd64', 2048, 'pending-uninstall', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z');
CREATE TABLE operation_lock (id INTEGER PRIMARY KEY CHECK (id = 1), operation_id TEXT NOT NULL, boot_id TEXT NOT NULL, acquired_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE operations (id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE, kind TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted')), boot_id TEXT NOT NULL, cluster_revision INTEGER NOT NULL DEFAULT 0, app_revision INTEGER NOT NULL DEFAULT 0, stages_json TEXT NOT NULL DEFAULT '[]', error TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, updated_at TEXT NOT NULL, finished_at TEXT);
INSERT INTO operations (id, idempotency_key, kind, status, boot_id, cluster_revision, app_revision, stages_json, error, created_at, updated_at, finished_at)
VALUES ('op-v6', 'k-v6', 'app.apply', 'succeeded', 'boot-v6', 5, 1, '[]', '', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:01:00Z');
CREATE TABLE operation_events (id INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, created_at TEXT NOT NULL);
INSERT INTO operation_events (operation_id, event_type, payload_json, created_at)
VALUES ('op-v6', 'done', '{"status":"succeeded"}', '2026-12-01T00:01:00Z');
CREATE TABLE apps (project TEXT NOT NULL, environment TEXT NOT NULL, name TEXT NOT NULL, spec_json TEXT NOT NULL, secret_hashes_json TEXT NOT NULL DEFAULT '{}', source TEXT NOT NULL CHECK (source IN ('cli', 'console')), app_revision INTEGER NOT NULL DEFAULT 1 CHECK (app_revision >= 1), created_at TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (project, environment, name));
INSERT INTO apps (project, environment, name, spec_json, secret_hashes_json, source, app_revision, created_at, updated_at)
VALUES ('acme', 'prod', 'web', '{"project":"acme","environment":"prod","name":"web","containers":[{"name":"web","image":"nginx:1.27","replicas":1}]}', '{}', 'cli', 2, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z');
CREATE TABLE app_revisions (project TEXT NOT NULL, environment TEXT NOT NULL, name TEXT NOT NULL, last_revision INTEGER NOT NULL CHECK (last_revision >= 1), PRIMARY KEY (project, environment, name));
INSERT INTO app_revisions (project, environment, name, last_revision) VALUES ('acme', 'prod', 'web', 2);
CREATE TABLE join_tokens (id TEXT PRIMARY KEY, secret_hash BLOB NOT NULL UNIQUE, bootstrap_token_id TEXT NOT NULL, node_name TEXT NOT NULL DEFAULT '', private_address TEXT NOT NULL DEFAULT '', public_address TEXT NOT NULL DEFAULT '', interface TEXT NOT NULL DEFAULT '', architecture TEXT NOT NULL DEFAULT '', memory_mib INTEGER NOT NULL DEFAULT 0 CHECK (memory_mib >= 0), target TEXT NOT NULL DEFAULT '', host_key TEXT NOT NULL DEFAULT '', status TEXT NOT NULL CHECK (status IN ('pending', 'prepared', 'used', 'revoked', 'failed', 'expired')), error TEXT NOT NULL DEFAULT '', bundle_fetched_at TEXT, created_at TEXT NOT NULL, expires_at TEXT NOT NULL, used_at TEXT, revoked_at TEXT);
`
	if _, err := rawDB.ExecContext(ctx, v6SQL); err != nil {
		rawDB.Close()
		t.Fatalf("seed v6: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close rawDB: %v", err)
	}

	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open(v6->v7): %v", err)
	}
	defer st.Close()

	if ver, err := st.SchemaVersion(ctx); err != nil || ver != 7 {
		t.Fatalf("SchemaVersion = %d (err=%v), want 7", ver, err)
	}
	worker, err := st.GetNode(ctx, "worker1")
	if err != nil || worker.Status != store.NodeStatusPendingUninstall {
		t.Fatalf("GetNode(worker1) = (%+v, %v), want pending-uninstall", worker, err)
	}

	t0 := time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC)
	updated, rev, err := st.TransitionNodeStatusAndBumpRevision(ctx, "worker1", []store.NodeStatus{store.NodeStatusPendingUninstall}, store.NodeStatusUninstalling, "tok-uninst-1", nil, nil, t0)
	if err != nil || updated.Status != store.NodeStatusUninstalling || updated.UninstallToken != "tok-uninst-1" || rev != 6 {
		t.Fatalf("TransitionNodeStatusAndBumpRevision = (%+v, rev=%d, err=%v)", updated, rev, err)
	}
	if _, _, err := st.TransitionNodeStatusAndBumpRevision(ctx, "worker1", []store.NodeStatus{store.NodeStatusPendingUninstall}, store.NodeStatusActive, "", nil, nil, t0); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale transition expected ErrConflict, got %v", err)
	}
	rev2, err := st.DeleteNodeAndBumpRevision(ctx, "worker1", nil, t0.Add(time.Second))
	if err != nil || rev2 != 7 {
		t.Fatalf("DeleteNodeAndBumpRevision = (%d, %v), want 7", rev2, err)
	}
	if _, err := st.GetNode(ctx, "worker1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("worker1 still exists after DeleteNodeAndBumpRevision: %v", err)
	}

	lockOp, _, err := st.AcquireDurableLock(ctx, "op-upg-1", "cluster.upgrade", "boot-old", "owner-tok-1", t0, 5*time.Minute)
	if err != nil || lockOp.OperationID != "op-upg-1" {
		t.Fatalf("AcquireDurableLock = (%+v, %v)", lockOp, err)
	}
	if _, err := st.RenewOperationLock(ctx, "op-upg-1", "boot-old", t0.Add(time.Minute), 5*time.Minute); !errors.Is(err, store.ErrLockNotOwned) {
		t.Fatalf("RenewOperationLock on durable lock = %v, want ErrLockNotOwned", err)
	}
	if err := st.FinishOperation(ctx, "op-upg-1", "boot-old", store.OpSucceeded, "", nil, t0.Add(time.Minute)); !errors.Is(err, store.ErrLockNotOwned) {
		t.Fatalf("FinishOperation on durable lock = %v, want ErrLockNotOwned", err)
	}
	if err := st.ReleaseOperationLock(ctx, "op-upg-1", "boot-old"); err != nil {
		t.Fatalf("ReleaseOperationLock: %v", err)
	}
	if renewed, err := st.RenewDurableLock(ctx, "op-upg-1", "owner-tok-1", t0.Add(2*time.Minute), 5*time.Minute); err != nil || !renewed.ExpiresAt.Equal(t0.Add(7*time.Minute)) {
		t.Fatalf("RenewDurableLock(valid) = (%+v, %v), want +7m", renewed, err)
	}
	if _, err := st.RenewDurableLock(ctx, "op-upg-1", "wrong-tok", t0.Add(2*time.Minute), 5*time.Minute); !errors.Is(err, store.ErrLockNotOwned) {
		t.Fatalf("RenewDurableLock(wrong) = %v, want ErrLockNotOwned", err)
	}
	if interrupted, err := st.RecoverInterruptedOperations(ctx, "boot-new", t0.Add(time.Minute)); err != nil || interrupted != 0 {
		t.Fatalf("RecoverInterruptedOperations with live durable lock = (%d, %v), want (0, nil)", interrupted, err)
	}
	if _, err := st.VerifyDurableLock(ctx, "op-upg-1", "owner-tok-1", t0.Add(2*time.Minute)); err != nil {
		t.Fatalf("VerifyDurableLock(valid) = %v", err)
	}
	if _, err := st.VerifyDurableLock(ctx, "op-upg-1", "wrong-tok", t0.Add(2*time.Minute)); !errors.Is(err, store.ErrLockNotOwned) {
		t.Fatalf("VerifyDurableLock(wrong) = %v, want ErrLockNotOwned", err)
	}
	if err := st.FinishDurableLock(ctx, "op-upg-1", "owner-tok-1", store.OpSucceeded, "", t0.Add(2*time.Minute)); err != nil {
		t.Fatalf("FinishDurableLock = %v", err)
	}

	if _, _, err := st.AcquireDurableLock(ctx, "op-upg-exp", "cluster.upgrade", "boot-old", "owner-tok-2", t0, time.Minute); err != nil {
		t.Fatalf("AcquireDurableLock(exp) = %v", err)
	}
	if _, interruptedOp, err := st.AcquireDurableLock(ctx, "op-upg-takeover", "cluster.upgrade", "boot-new", "owner-tok-3", t0.Add(2*time.Minute), time.Minute); err != nil || interruptedOp != "op-upg-exp" {
		t.Fatalf("AcquireDurableLock(takeover) = (interrupted=%q, err=%v), want op-upg-exp", interruptedOp, err)
	}
	if interrupted, err := st.RecoverInterruptedOperations(ctx, "boot-new", t0.Add(4*time.Minute)); err != nil || interrupted != 1 {
		t.Fatalf("RecoverInterruptedOperations with expired durable lock = (%d, %v), want (1, nil)", interrupted, err)
	}

	appRef := model.AppRef{Project: "acme", Environment: "prod", Name: "web"}
	if err := st.PutAppIntent(ctx, store.AppIntent{
		Ref:                  appRef,
		OperationID:          "op-intent-1",
		ExpectedRevision:     2,
		Spec:                 model.AppSpec{Project: "acme", Environment: "prod", Name: "web"},
		ExpectedSecretHashes: map[string]string{"A": "hashA"},
		Source:               model.AppSourceCLI,
		Stage:                store.AppIntentDeploying,
		CreatedAt:            t0,
		UpdatedAt:            t0,
	}); err != nil {
		t.Fatalf("PutAppIntent = %v", err)
	}
	if _, err := st.CommitAppIntent(ctx, store.AppRecord{
		Ref:          appRef,
		Spec:         model.AppSpec{Project: "acme", Environment: "prod", Name: "web"},
		SecretHashes: map[string]string{"A": "hashA"},
		Source:       model.AppSourceCLI,
		CreatedAt:    t0,
		UpdatedAt:    t0.Add(3 * time.Minute),
	}, 2, "op-intent-wrong"); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("CommitAppIntent(wrong opID) = %v, want ErrAppRevisionMismatch", err)
	}
	expRev := int64(2)
	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:                  "op-blocked-by-intent",
		Kind:                "app.apply",
		Target:              appRef.String(),
		RequestHash:         "h1",
		BootID:              "boot-new",
		AppRef:              &appRef,
		ExpectedAppRevision: &expRev,
		Now:                 t0.Add(3 * time.Minute),
		LeaseTTL:            time.Minute,
	}); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("StartOperation with pending AppIntent = %v, want ErrAppRevisionMismatch", err)
	}
	committed, err := st.CommitAppIntent(ctx, store.AppRecord{
		Ref:          appRef,
		Spec:         model.AppSpec{Project: "acme", Environment: "prod", Name: "web"},
		SecretHashes: map[string]string{"A": "hashA"},
		Source:       model.AppSourceCLI,
		CreatedAt:    t0,
		UpdatedAt:    t0.Add(3 * time.Minute),
	}, 2, "op-intent-1")
	if err != nil || committed.Revision != 3 {
		t.Fatalf("CommitAppIntent = (%+v, %v), want rev 3", committed, err)
	}
	if _, err := st.GetAppIntent(ctx, appRef); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetAppIntent after CommitAppIntent = %v, want ErrNotFound", err)
	}
	if err := st.PutAppIntent(ctx, store.AppIntent{
		Ref: appRef, OperationID: "op-intent-del", ExpectedRevision: 3,
		Spec: model.AppSpec{Project: "acme", Environment: "prod", Name: "web"},
		Source: model.AppSourceCLI, Stage: store.AppIntentDeploying, CreatedAt: t0, UpdatedAt: t0,
	}); err != nil {
		t.Fatalf("PutAppIntent(del) = %v", err)
	}
	if err := st.DeleteApp(ctx, appRef, 3); err != nil {
		t.Fatalf("DeleteApp = %v", err)
	}
	if _, err := st.GetAppIntent(ctx, appRef); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetAppIntent after DeleteApp = %v, want ErrNotFound", err)
	}

	res1, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-idem-1",
		IdempotencyKey: "idem-key-1",
		Kind:           "app.apply",
		Target:         "acme/prod/web",
		RequestHash:    "hash-app-web",
		BootID:         "boot-new",
		Now:            t0.Add(4 * time.Minute),
		LeaseTTL:       time.Minute,
	})
	if err != nil || res1.Deduplicated {
		t.Fatalf("StartOperation(idem-1) = (%+v, %v)", res1, err)
	}
	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-idem-conflict-target",
		IdempotencyKey: "idem-key-1",
		Kind:           "app.apply",
		Target:         "acme/prod/other",
		RequestHash:    "hash-app-web",
		BootID:         "boot-new",
		Now:            t0.Add(4 * time.Minute),
		LeaseTTL:       time.Minute,
	}); !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("StartOperation(different target only) = %v, want ErrIdempotencyConflict", err)
	}
	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-idem-conflict-hash",
		IdempotencyKey: "idem-key-1",
		Kind:           "app.apply",
		Target:         "acme/prod/web",
		RequestHash:    "hash-app-other",
		BootID:         "boot-new",
		Now:            t0.Add(4 * time.Minute),
		LeaseTTL:       time.Minute,
	}); !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("StartOperation(different hash only) = %v, want ErrIdempotencyConflict", err)
	}
	resDup, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:             "op-idem-dup",
		IdempotencyKey: "idem-key-1",
		Kind:           "app.apply",
		Target:         "acme/prod/web",
		RequestHash:    "hash-app-web",
		BootID:         "boot-new",
		Now:            t0.Add(4 * time.Minute),
		LeaseTTL:       time.Minute,
	})
	if err != nil || !resDup.Deduplicated || resDup.Operation.ID != "op-idem-1" {
		t.Fatalf("StartOperation(identical retry) = (%+v, %v), want deduplicated op-idem-1", resDup, err)
	}
}

func TestPruneOperationBuildLogsChronologicalByteCap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, _ := openTestStore(t)
	t0 := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)

	seedOp := func(id string, at time.Time, payloadBytes int) {
		t.Helper()
		if _, err := st.StartOperation(ctx, store.StartOperationParams{
			ID: id, Kind: "app.git_deploy", BootID: "boot-1", Now: at, LeaseTTL: time.Minute,
		}); err != nil {
			t.Fatalf("StartOperation(%s): %v", id, err)
		}
		if _, err := st.AppendOperationEvent(ctx, store.OperationEvent{
			OperationID: id, Type: "build_log", PayloadJSON: `{"line":"` + strings.Repeat("a", payloadBytes) + `"}`, CreatedAt: at,
		}); err != nil {
			t.Fatalf("AppendOperationEvent(%s): %v", id, err)
		}
		if err := st.FinishOperation(ctx, id, "boot-1", store.OpSucceeded, "", nil, at.Add(time.Second)); err != nil {
			t.Fatalf("FinishOperation(%s): %v", id, err)
		}
	}

	seedOp("op-oldest-tiny", t0, 10)
	seedOp("op-mid-big", t0.Add(time.Minute), 400)
	seedOp("op-newest-small", t0.Add(2*time.Minute), 100)

	if err := st.PruneOperationBuildLogs(ctx, 200, 10); err != nil {
		t.Fatalf("PruneOperationBuildLogs: %v", err)
	}
	newest, err := st.ListRecentOperationEvents(ctx, "op-newest-small", "build_log", 10)
	if err != nil || len(newest) != 1 {
		t.Fatalf("newest build_log = (%d, %v), want 1", len(newest), err)
	}
	mid, err := st.ListRecentOperationEvents(ctx, "op-mid-big", "build_log", 10)
	if err != nil || len(mid) != 0 {
		t.Fatalf("mid build_log = (%d, %v), want 0", len(mid), err)
	}
	oldest, err := st.ListRecentOperationEvents(ctx, "op-oldest-tiny", "build_log", 10)
	if err != nil || len(oldest) != 0 {
		t.Fatalf("oldest tiny build_log = (%d, %v), want 0", len(oldest), err)
	}
}

func TestAtomicNodeMutationTransactionsRollBackOnClusterRevisionFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "atomic-tx.db")
	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer st.Close()

	t0 := time.Date(2026, 12, 21, 13, 0, 0, 0, time.UTC)
	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Ref: "prod", Source: model.AppSourceCLI, UpdatedAt: t0,
	}, 0); err != nil {
		t.Fatalf("PutClusterState: %v", err)
	}
	if err := st.UpsertNode(ctx, store.NodeRecord{
		Name: "worker1", PrivateAddress: "10.0.0.2", Status: store.NodeStatusPendingUninstall, CreatedAt: t0, UpdatedAt: t0,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	tokRec := store.JoinTokenRecord{
		ID: "jt-1", SecretHash: [32]byte{9, 8, 7}, BootstrapTokenID: "bt-1",
		NodeName: "worker2", PrivateAddress: "10.0.0.3", Status: store.JoinTokenPrepared,
		CreatedAt: t0, ExpiresAt: t0.Add(time.Hour),
	}
	if err := st.CreateJoinToken(ctx, tokRec); err != nil {
		t.Fatalf("CreateJoinToken: %v", err)
	}

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer rawDB.Close()
	if _, err := rawDB.ExecContext(ctx, `
		CREATE TRIGGER abort_cluster_rev BEFORE UPDATE ON cluster_state
		BEGIN
			SELECT RAISE(ABORT, 'injected cluster_state failure');
		END;
	`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	tokUsed := tokRec
	tokUsed.Status = store.JoinTokenUsed
	tokUsed.UsedAt = &t0
	if _, err := st.FinalizeNodeJoin(ctx, store.NodeRecord{
		Name: "worker2", PrivateAddress: "10.0.0.3", Status: store.NodeStatusActive, CreatedAt: t0, UpdatedAt: t0,
	}, tokUsed, nil, t0); err == nil {
		t.Fatal("FinalizeNodeJoin succeeded despite trigger failure")
	}
	if _, err := st.GetNode(ctx, "worker2"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("worker2 persisted after rolled-back FinalizeNodeJoin: %v", err)
	}
	if gotTok, err := st.GetJoinToken(ctx, "jt-1"); err != nil || gotTok.Status != store.JoinTokenPrepared {
		t.Fatalf("join token after rolled-back FinalizeNodeJoin = (%+v, %v), want prepared", gotTok, err)
	}

	if _, _, err := st.TransitionNodeStatusAndBumpRevision(ctx, "worker1", []store.NodeStatus{store.NodeStatusPendingUninstall}, store.NodeStatusUninstalling, "tok-1", nil, nil, t0); err == nil {
		t.Fatal("TransitionNodeStatusAndBumpRevision succeeded despite trigger failure")
	}
	if got, err := st.GetNode(ctx, "worker1"); err != nil || got.Status != store.NodeStatusPendingUninstall || got.UninstallToken != "" {
		t.Fatalf("worker1 mutated after rolled-back transition: %+v", got)
	}

	if _, err := st.DeleteNodeAndBumpRevision(ctx, "worker1", nil, t0); err == nil {
		t.Fatal("DeleteNodeAndBumpRevision succeeded despite trigger failure")
	}
	if _, err := st.GetNode(ctx, "worker1"); err != nil {
		t.Fatalf("worker1 missing after rolled-back delete: %v", err)
	}

	if _, _, err := st.SyncNodeSSHAndBumpRevision(ctx, "worker1", "root@10.0.0.2:22", "ssh-ed25519 AAAA", nil, nil, t0); err == nil {
		t.Fatal("SyncNodeSSHAndBumpRevision succeeded despite trigger failure")
	}
	if got, err := st.GetNode(ctx, "worker1"); err != nil || got.Target != "" {
		t.Fatalf("worker1 target mutated after rolled-back SyncNodeSSH: %+v", got)
	}
}
