package sqlite_test

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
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
	if err != nil || ver != 2 {
		t.Fatalf("SchemaVersion = %d (err=%v), want 2", ver, err)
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
