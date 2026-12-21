package sqlite_test

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestAppsCRUDRevisionCASAndSourceConstraint(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	if _, err := st.GetApp(ctx, ref); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("initial GetApp err = %v, want ErrNotFound", err)
	}

	spec := model.AppSpec{
		Project:     ref.Project,
		Environment: ref.Environment,
		Name:        ref.Name,
		Containers: []model.ContainerSpec{{
			Name:     "web",
			Image:    "ghcr.io/acme/shop:1.0",
			Port:     8080,
			Replicas: 2,
			Env: map[string]string{
				"LOG_LEVEL": "info",
				"DB_URL":    "${secrets.DB_URL}",
			},
		}},
		Routes: []model.Route{{
			Name:        "web",
			DefaultHost: true,
			Paths:       []model.RoutePath{{Path: "/", Container: "web"}},
		}},
	}
	rec := store.AppRecord{
		Ref:  ref,
		Spec: spec,
		SecretHashes: map[string]string{
			"DB_URL": model.SecretValueHash("postgres://secret"),
		},
		Source:    model.AppSourceCLI,
		CreatedAt: now,
		UpdatedAt: now,
	}

	if _, err := st.PutApp(ctx, rec, 1); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("PutApp(expected=1 on empty) err = %v, want ErrAppRevisionMismatch", err)
	}

	badSource := rec
	badSource.Source = "bogus"
	if _, err := st.PutApp(ctx, badSource, 0); err == nil {
		t.Fatal("PutApp with invalid source unexpectedly succeeded")
	}

	created, err := st.PutApp(ctx, rec, 0)
	if err != nil {
		t.Fatalf("PutApp(expected=0): %v", err)
	}
	if created.Revision != 1 {
		t.Fatalf("created.Revision = %d, want 1", created.Revision)
	}

	got, err := st.GetApp(ctx, ref)
	if err != nil {
		t.Fatalf("GetApp: %v", err)
	}
	if got.Revision != 1 || got.Source != model.AppSourceCLI || got.Spec.Containers[0].Image != "ghcr.io/acme/shop:1.0" || got.SecretHashes["DB_URL"] != rec.SecretHashes["DB_URL"] {
		t.Fatalf("GetApp mismatch: %+v", got)
	}

	updatedSpec := spec
	updatedSpec.Containers = []model.ContainerSpec{{
		Name:     "web",
		Image:    "ghcr.io/acme/shop:2.0",
		Port:     8080,
		Replicas: 3,
		Env:      spec.Containers[0].Env,
	}}
	next := got
	next.Spec = updatedSpec
	next.Source = model.AppSourceConsole
	next.UpdatedAt = now.Add(time.Minute)

	if _, err := st.PutApp(ctx, next, 0); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("PutApp(stale expected=0) err = %v, want ErrAppRevisionMismatch", err)
	}

	updated, err := st.PutApp(ctx, next, 1)
	if err != nil {
		t.Fatalf("PutApp(expected=1): %v", err)
	}
	if updated.Revision != 2 || updated.Source != model.AppSourceConsole || updated.Spec.Containers[0].Replicas != 3 {
		t.Fatalf("updated = %+v", updated)
	}

	otherRef := model.AppRef{Project: "acme", Environment: "staging", Name: "api"}
	if _, err := st.PutApp(ctx, store.AppRecord{
		Ref:       otherRef,
		Spec:      model.AppSpec{Project: otherRef.Project, Environment: otherRef.Environment, Name: otherRef.Name, Containers: []model.ContainerSpec{{Name: "api", Image: "nginx:1", Replicas: 1}}},
		Source:    model.AppSourceConsole,
		CreatedAt: now,
		UpdatedAt: now,
	}, 0); err != nil {
		t.Fatalf("PutApp(other): %v", err)
	}

	list, err := st.ListApps(ctx)
	if err != nil {
		t.Fatalf("ListApps: %v", err)
	}
	if len(list) != 2 || list[0].Ref != ref || list[1].Ref != otherRef {
		t.Fatalf("ListApps = %+v, want [%v %v]", list, ref, otherRef)
	}

	if err := st.DeleteApp(ctx, ref, 1); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("DeleteApp(stale expected=1) err = %v, want ErrAppRevisionMismatch", err)
	}
	if err := st.DeleteApp(ctx, ref, 2); err != nil {
		t.Fatalf("DeleteApp(expected=2): %v", err)
	}
	if err := st.DeleteApp(ctx, ref, 2); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("DeleteApp(already deleted) err = %v, want ErrNotFound", err)
	}

	recreated, err := st.PutApp(ctx, store.AppRecord{
		Ref:       ref,
		Spec:      spec,
		Source:    model.AppSourceConsole,
		CreatedAt: now.Add(3 * time.Minute),
		UpdatedAt: now.Add(3 * time.Minute),
	}, 0)
	if err != nil {
		t.Fatalf("PutApp(recreate): %v", err)
	}
	if recreated.Revision != 3 {
		t.Fatalf("recreated revision = %d, want 3 (monotonic past deleted rev 2)", recreated.Revision)
	}
	if err := st.DeleteApp(ctx, ref, 1); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("DeleteApp(stale rev 1 after recreate) err = %v, want ErrAppRevisionMismatch", err)
	}
}

func TestStartOperationDualRevisionValidation(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Domain:    "c1.example.com",
		UpdatedAt: now,
	}, 0); err != nil {
		t.Fatal(err)
	}

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	clusterRev1 := int64(1)
	clusterRev0 := int64(0)
	appRev0 := int64(0)
	appRev1 := int64(1)

	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:                  "op-bad-cluster",
		IdempotencyKey:      "k-bad-cluster",
		Kind:                "app.apply",
		BootID:              "boot-1",
		ExpectedRevision:    &clusterRev0,
		AppRef:              &ref,
		ExpectedAppRevision: &appRev0,
		Now:                 now,
		LeaseTTL:            10 * time.Second,
	}); !errors.Is(err, store.ErrRevisionMismatch) {
		t.Fatalf("stale cluster rev err = %v, want ErrRevisionMismatch", err)
	}

	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:                  "op-bad-app",
		IdempotencyKey:      "k-bad-app",
		Kind:                "app.apply",
		BootID:              "boot-1",
		ExpectedRevision:    &clusterRev1,
		AppRef:              &ref,
		ExpectedAppRevision: &appRev1,
		Now:                 now,
		LeaseTTL:            10 * time.Second,
	}); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("stale app rev err = %v, want ErrAppRevisionMismatch", err)
	}
	if _, err := st.GetOperationLock(ctx); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("lock acquired on failed revision check: err=%v", err)
	}

	res, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:                  "op-create",
		IdempotencyKey:      "k-create",
		Kind:                "app.apply",
		BootID:              "boot-1",
		ExpectedRevision:    &clusterRev1,
		AppRef:              &ref,
		ExpectedAppRevision: &appRev0,
		Now:                 now,
		LeaseTTL:            10 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartOperation(create): %v", err)
	}
	if res.Operation.ClusterRevision != 1 || res.Operation.AppRevision != 0 {
		t.Fatalf("op revisions = (%d, %d), want (1, 0)", res.Operation.ClusterRevision, res.Operation.AppRevision)
	}

	if _, err := st.PutApp(ctx, store.AppRecord{
		Ref:       ref,
		Spec:      model.AppSpec{Project: ref.Project, Environment: ref.Environment, Name: ref.Name, Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1", Replicas: 1}}},
		Source:    model.AppSourceCLI,
		CreatedAt: now,
		UpdatedAt: now,
	}, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.FinishOperation(ctx, res.Operation.ID, "boot-1", store.OpSucceeded, "", nil, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	if _, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:                  "op-stale-after-create",
		IdempotencyKey:      "k-stale",
		Kind:                "app.apply",
		BootID:              "boot-1",
		ExpectedRevision:    &clusterRev1,
		AppRef:              &ref,
		ExpectedAppRevision: &appRev0,
		Now:                 now.Add(2 * time.Second),
		LeaseTTL:            10 * time.Second,
	}); !errors.Is(err, store.ErrAppRevisionMismatch) {
		t.Fatalf("stale app rev after create err = %v, want ErrAppRevisionMismatch", err)
	}

	res2, err := st.StartOperation(ctx, store.StartOperationParams{
		ID:                  "op-update",
		IdempotencyKey:      "k-update",
		Kind:                "app.apply",
		BootID:              "boot-1",
		ExpectedRevision:    &clusterRev1,
		AppRef:              &ref,
		ExpectedAppRevision: &appRev1,
		Now:                 now.Add(3 * time.Second),
		LeaseTTL:            10 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartOperation(update): %v", err)
	}
	if res2.Operation.AppRevision != 1 {
		t.Fatalf("op2 AppRevision = %d, want 1", res2.Operation.AppRevision)
	}
}

func TestMigrationFromV2ToV3PreservesRows(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "v2.db")
	now := time.Now().UTC().Truncate(time.Second)
	nowStr := now.Format(time.RFC3339Nano)

	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	v2DDL := `
CREATE TABLE schema_migrations (
	version INTEGER PRIMARY KEY,
	applied_at TEXT NOT NULL
);
CREATE TABLE auth_credentials (id TEXT PRIMARY KEY, kind TEXT NOT NULL, password_hash TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE sessions (id_hash BLOB PRIMARY KEY, subject TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE api_tokens (id TEXT PRIMARY KEY, name TEXT NOT NULL, token_hash BLOB NOT NULL UNIQUE, subject TEXT NOT NULL, kind TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT, last_used_at TEXT, revoked_at TEXT);
CREATE TABLE cluster_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE cluster_state (id INTEGER PRIMARY KEY CHECK (id = 1), engine_json TEXT NOT NULL DEFAULT '{}', components_json TEXT NOT NULL DEFAULT '{}', storage_json TEXT NOT NULL DEFAULT '{}', acme_json TEXT NOT NULL DEFAULT '{}', domain TEXT NOT NULL DEFAULT '', cluster_revision INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL);
CREATE TABLE nodes (name TEXT PRIMARY KEY, control_plane INTEGER NOT NULL, target TEXT NOT NULL DEFAULT '', host_key TEXT NOT NULL DEFAULT '', private_address TEXT NOT NULL, interface TEXT NOT NULL DEFAULT '', public_address TEXT NOT NULL DEFAULT '', architecture TEXT NOT NULL DEFAULT '', memory_mib INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE operation_lock (id INTEGER PRIMARY KEY CHECK (id = 1), operation_id TEXT NOT NULL, boot_id TEXT NOT NULL, acquired_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE operations (id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE, kind TEXT NOT NULL, status TEXT NOT NULL, boot_id TEXT NOT NULL, cluster_revision INTEGER NOT NULL DEFAULT 0, stages_json TEXT NOT NULL DEFAULT '[]', error TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, updated_at TEXT NOT NULL, finished_at TEXT);
CREATE TABLE operation_events (id INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, created_at TEXT NOT NULL);
`
	if _, err := raw.ExecContext(ctx, v2DDL); err != nil {
		t.Fatalf("seed v2 schema: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO schema_migrations (version, applied_at) VALUES (1, ?), (2, ?)`, nowStr, nowStr); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO cluster_state (id, domain, cluster_revision, updated_at) VALUES (1, 'v2.example.com', 5, ?)`, nowStr); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO operations (id, kind, status, boot_id, cluster_revision, stages_json, error, created_at, updated_at) VALUES ('op_v2', 'cluster.apply', 'succeeded', 'b1', 5, '[]', '', ?, ?)`, nowStr, nowStr); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open on v2 db: %v", err)
	}
	defer st.Close()

	ver, err := st.SchemaVersion(ctx)
	if err != nil || ver != 7 {
		t.Fatalf("SchemaVersion = %d (err=%v), want 7", ver, err)
	}
	cs, err := st.GetClusterState(ctx)
	if err != nil || cs.Domain != "v2.example.com" || cs.Revision != 5 {
		t.Fatalf("GetClusterState after v2->v3 = %+v (err=%v)", cs, err)
	}
	opV2, err := st.GetOperation(ctx, "op_v2")
	if err != nil || opV2.AppRevision != 0 {
		t.Fatalf("GetOperation(op_v2) after v2->v3 = %+v (err=%v)", opV2, err)
	}
	hashes := map[string]string{"K": "v1"}
	saved, err := st.PutApp(ctx, store.AppRecord{
		Ref:          model.AppRef{Project: "p", Environment: "e", Name: "a"},
		Spec:         model.AppSpec{Project: "p", Environment: "e", Name: "a", Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1", Replicas: 1}}},
		SecretHashes: hashes,
		Source:       model.AppSourceCLI,
		CreatedAt:    now,
		UpdatedAt:    now,
	}, 0)
	if err != nil {
		t.Fatalf("PutApp after v2->v3: %v", err)
	}
	hashes["K"] = "mutated"
	if saved.SecretHashes["K"] != "v1" {
		t.Fatalf("PutApp aliased caller SecretHashes map: %v", saved.SecretHashes)
	}
}

func TestMigrationV5ToV6BackfillsAppRevisions(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "v5.db")
	now := time.Now().UTC().Truncate(time.Second)
	nowStr := now.Format(time.RFC3339Nano)

	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	v5DDL := `
CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
CREATE TABLE auth_credentials (id TEXT PRIMARY KEY, kind TEXT NOT NULL, password_hash TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE sessions (id_hash BLOB PRIMARY KEY, subject TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE api_tokens (id TEXT PRIMARY KEY, name TEXT NOT NULL, token_hash BLOB NOT NULL UNIQUE, subject TEXT NOT NULL, kind TEXT NOT NULL, created_at TEXT NOT NULL, expires_at TEXT, last_used_at TEXT, revoked_at TEXT);
CREATE TABLE cluster_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE cluster_state (id INTEGER PRIMARY KEY CHECK (id = 1), engine_json TEXT NOT NULL DEFAULT '{}', components_json TEXT NOT NULL DEFAULT '{}', storage_json TEXT NOT NULL DEFAULT '{}', acme_json TEXT NOT NULL DEFAULT '{}', domain TEXT NOT NULL DEFAULT '', cluster_revision INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL, ref TEXT NOT NULL DEFAULT '', features_json TEXT NOT NULL DEFAULT '{}', source TEXT NOT NULL DEFAULT '');
CREATE TABLE nodes (name TEXT PRIMARY KEY, control_plane INTEGER NOT NULL, target TEXT NOT NULL DEFAULT '', host_key TEXT NOT NULL DEFAULT '', private_address TEXT NOT NULL, interface TEXT NOT NULL DEFAULT '', public_address TEXT NOT NULL DEFAULT '', architecture TEXT NOT NULL DEFAULT '', memory_mib INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE operation_lock (id INTEGER PRIMARY KEY CHECK (id = 1), operation_id TEXT NOT NULL, boot_id TEXT NOT NULL, acquired_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE operations (id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE, kind TEXT NOT NULL, status TEXT NOT NULL, boot_id TEXT NOT NULL, cluster_revision INTEGER NOT NULL DEFAULT 0, stages_json TEXT NOT NULL DEFAULT '[]', error TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, updated_at TEXT NOT NULL, finished_at TEXT, app_revision INTEGER NOT NULL DEFAULT 0);
CREATE TABLE operation_events (id INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT NOT NULL REFERENCES operations(id) ON DELETE CASCADE, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE apps (project TEXT NOT NULL, environment TEXT NOT NULL, name TEXT NOT NULL, spec_json TEXT NOT NULL, secret_hashes_json TEXT NOT NULL DEFAULT '{}', source TEXT NOT NULL, app_revision INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (project, environment, name));
CREATE TABLE join_tokens (id TEXT PRIMARY KEY, secret_hash BLOB NOT NULL UNIQUE, bootstrap_token_id TEXT NOT NULL, node_name TEXT NOT NULL DEFAULT '', private_address TEXT NOT NULL DEFAULT '', public_address TEXT NOT NULL DEFAULT '', interface TEXT NOT NULL DEFAULT '', architecture TEXT NOT NULL DEFAULT '', memory_mib INTEGER NOT NULL DEFAULT 0, target TEXT NOT NULL DEFAULT '', host_key TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, error TEXT NOT NULL DEFAULT '', bundle_fetched_at TEXT, created_at TEXT NOT NULL, expires_at TEXT NOT NULL, used_at TEXT, revoked_at TEXT);
`
	if _, err := raw.ExecContext(ctx, v5DDL); err != nil {
		t.Fatalf("seed v5 schema: %v", err)
	}
	if _, err := raw.ExecContext(ctx, `INSERT INTO schema_migrations (version, applied_at) VALUES (1, ?), (2, ?), (3, ?), (4, ?), (5, ?)`, nowStr, nowStr, nowStr, nowStr, nowStr); err != nil {
		t.Fatal(err)
	}
	specJSON := `{"project":"acme","environment":"prod","name":"shop","containers":[{"name":"web","image":"nginx:1","replicas":1}]}`
	if _, err := raw.ExecContext(ctx, `INSERT INTO apps (project, environment, name, spec_json, secret_hashes_json, source, app_revision, created_at, updated_at) VALUES ('acme', 'prod', 'shop', ?, '{}', 'console', 4, ?, ?)`, specJSON, nowStr, nowStr); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open on v5 db: %v", err)
	}
	defer st.Close()

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	if err := st.DeleteApp(ctx, ref, 4); err != nil {
		t.Fatalf("DeleteApp(rev=4): %v", err)
	}
	recreated, err := st.PutApp(ctx, store.AppRecord{
		Ref:       ref,
		Spec:      model.AppSpec{Project: "acme", Environment: "prod", Name: "shop", Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:2", Replicas: 1}}},
		Source:    model.AppSourceConsole,
		CreatedAt: now.Add(time.Minute),
		UpdatedAt: now.Add(time.Minute),
	}, 0)
	if err != nil {
		t.Fatalf("PutApp(recreate after v5->v6 migration): %v", err)
	}
	if recreated.Revision != 5 {
		t.Fatalf("recreated revision = %d, want 5", recreated.Revision)
	}
}
