package sqlite_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func openTestStore(t *testing.T) (*sqlite.Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "server.db")
	st, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatalf("sqlite.Open(%q): %v", path, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, path
}

func TestOpenConfiguresPragmasAndMigrations(t *testing.T) {
	st, path := openTestStore(t)

	if err := st.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	ver, err := st.SchemaVersion(t.Context())
	if err != nil {
		t.Fatalf("SchemaVersion: %v", err)
	}
	if ver < 1 {
		t.Fatalf("SchemaVersion = %d, want >= 1", ver)
	}

	pragmas, err := st.Pragmas(t.Context())
	if err != nil {
		t.Fatalf("Pragmas: %v", err)
	}
	if pragmas.JournalMode != "wal" {
		t.Errorf("journal_mode = %q, want wal", pragmas.JournalMode)
	}
	if pragmas.BusyTimeout < 1000 {
		t.Errorf("busy_timeout = %d, want >= 1000", pragmas.BusyTimeout)
	}
	if !pragmas.ForeignKeys {
		t.Errorf("foreign_keys = false, want true")
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	ver2, err := reopened.SchemaVersion(t.Context())
	if err != nil {
		t.Fatalf("reopened SchemaVersion: %v", err)
	}
	if ver2 != ver {
		t.Errorf("reopened SchemaVersion = %d, want %d", ver2, ver)
	}
}

func TestAdminCredentialsLifecycle(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()

	if _, err := st.GetAdminCredential(ctx); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("initial GetAdminCredential err = %v, want ErrNotFound", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	first := store.Credential{
		ID:           "admin",
		Kind:         "admin_password",
		PasswordHash: "$argon2id$v=19$m=16384,t=2,p=1$salt$hash1",
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := st.CreateAdminCredentialIfEmpty(ctx, first); err != nil {
		t.Fatalf("CreateAdminCredentialIfEmpty(first): %v", err)
	}
	if err := st.CreateAdminCredentialIfEmpty(ctx, first); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("second CreateAdminCredentialIfEmpty err = %v, want ErrAlreadyExists", err)
	}

	got, err := st.GetAdminCredential(ctx)
	if err != nil {
		t.Fatalf("GetAdminCredential: %v", err)
	}
	if got.PasswordHash != first.PasswordHash || got.Kind != first.Kind {
		t.Fatalf("GetAdminCredential = %+v, want %+v", got, first)
	}

	updated := first
	updated.PasswordHash = "$argon2id$v=19$m=16384,t=2,p=1$salt$hash2"
	updated.UpdatedAt = now.Add(time.Minute)
	if err := st.SetAdminCredential(ctx, updated); err != nil {
		t.Fatalf("SetAdminCredential: %v", err)
	}
	got, err = st.GetAdminCredential(ctx)
	if err != nil {
		t.Fatalf("GetAdminCredential after update: %v", err)
	}
	if got.PasswordHash != updated.PasswordHash {
		t.Errorf("updated hash = %q, want %q", got.PasswordHash, updated.PasswordHash)
	}
}

func TestSessionsLifecycle(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	h1 := sha256.Sum256([]byte("session-one"))
	h2 := sha256.Sum256([]byte("session-two"))

	if err := st.CreateSession(ctx, store.Session{
		IDHash:    h1,
		Subject:   "admin",
		CreatedAt: now,
		ExpiresAt: now.Add(-time.Minute),
	}); err != nil {
		t.Fatalf("CreateSession(h1): %v", err)
	}
	if err := st.CreateSession(ctx, store.Session{
		IDHash:    h2,
		Subject:   "admin",
		CreatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatalf("CreateSession(h2): %v", err)
	}

	if err := st.DeleteExpiredSessions(ctx, now); err != nil {
		t.Fatalf("DeleteExpiredSessions: %v", err)
	}
	if _, err := st.GetSession(ctx, h1); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("expired session still present: err = %v, want ErrNotFound", err)
	}
	got, err := st.GetSession(ctx, h2)
	if err != nil {
		t.Fatalf("GetSession(h2): %v", err)
	}
	if got.Subject != "admin" || !got.ExpiresAt.Equal(now.Add(time.Hour)) {
		t.Errorf("GetSession(h2) = %+v", got)
	}

	if err := st.DeleteSession(ctx, h2); err != nil {
		t.Fatalf("DeleteSession(h2): %v", err)
	}
	if _, err := st.GetSession(ctx, h2); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("deleted session still present: err = %v", err)
	}

	if err := st.CreateSession(ctx, store.Session{IDHash: h2, Subject: "admin", CreatedAt: now, ExpiresAt: now.Add(time.Hour)}); err != nil {
		t.Fatalf("CreateSession(h2 again): %v", err)
	}
	if err := st.DeleteAllSessions(ctx); err != nil {
		t.Fatalf("DeleteAllSessions: %v", err)
	}
	if _, err := st.GetSession(ctx, h2); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("session survived DeleteAllSessions: err = %v", err)
	}
}

func TestAPITokensLifecycle(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	hAPI := sha256.Sum256([]byte("mst_ci_token"))
	hSSH := sha256.Sum256([]byte("mst_ssh_token"))
	sshExp := now.Add(-time.Second)

	if err := st.CreateAPIToken(ctx, store.APIToken{
		ID:        "tok-api",
		Name:      "ci",
		TokenHash: hAPI,
		Subject:   "admin",
		Kind:      store.TokenKindAPI,
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("CreateAPIToken(api): %v", err)
	}
	if err := st.CreateAPIToken(ctx, store.APIToken{
		ID:        "tok-ssh",
		Name:      "ssh",
		TokenHash: hSSH,
		Subject:   "admin",
		Kind:      store.TokenKindSSH,
		CreatedAt: now,
		ExpiresAt: &sshExp,
	}); err != nil {
		t.Fatalf("CreateAPIToken(ssh): %v", err)
	}

	used := now.Add(2 * time.Minute)
	if err := st.TouchAPIToken(ctx, "tok-api", used); err != nil {
		t.Fatalf("TouchAPIToken: %v", err)
	}
	got, err := st.GetAPITokenByHash(ctx, hAPI)
	if err != nil {
		t.Fatalf("GetAPITokenByHash: %v", err)
	}
	if got.ID != "tok-api" || got.LastUsedAt == nil || !got.LastUsedAt.Equal(used) {
		t.Errorf("got token = %+v", got)
	}

	if err := st.DeleteExpiredAPITokens(ctx, now); err != nil {
		t.Fatalf("DeleteExpiredAPITokens: %v", err)
	}
	if _, err := st.GetAPITokenByHash(ctx, hSSH); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("expired ssh token not pruned: err = %v", err)
	}

	revoked := now.Add(5 * time.Minute)
	if err := st.RevokeAPIToken(ctx, "tok-api", revoked); err != nil {
		t.Fatalf("RevokeAPIToken: %v", err)
	}
	if err := st.RevokeAPIToken(ctx, "does-not-exist", revoked); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("RevokeAPIToken missing err = %v, want ErrNotFound", err)
	}
	got, err = st.GetAPITokenByHash(ctx, hAPI)
	if err != nil {
		t.Fatalf("GetAPITokenByHash after revoke: %v", err)
	}
	if got.RevokedAt == nil || !got.RevokedAt.Equal(revoked) {
		t.Errorf("RevokedAt = %v, want %v", got.RevokedAt, revoked)
	}

	listed, err := st.ListAPITokens(ctx)
	if err != nil {
		t.Fatalf("ListAPITokens: %v", err)
	}
	if len(listed) != 1 || listed[0].ID != "tok-api" {
		t.Errorf("ListAPITokens = %+v", listed)
	}
}

func TestClusterMetaAndOnlineSnapshot(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	if err := st.SetClusterMeta(ctx, "domain", "c1.example.com", now); err != nil {
		t.Fatalf("SetClusterMeta: %v", err)
	}
	if err := st.SetClusterMeta(ctx, "cluster_id", "clu-123", now); err != nil {
		t.Fatalf("SetClusterMeta: %v", err)
	}
	got, err := st.GetClusterMeta(ctx, "domain")
	if err != nil {
		t.Fatalf("GetClusterMeta: %v", err)
	}
	if got.Value != "c1.example.com" {
		t.Errorf("domain = %q, want c1.example.com", got.Value)
	}
	all, err := st.ListClusterMeta(ctx)
	if err != nil {
		t.Fatalf("ListClusterMeta: %v", err)
	}
	if len(all) != 2 || all[0].Key != "cluster_id" || all[1].Key != "domain" {
		t.Errorf("ListClusterMeta = %+v", all)
	}

	snapPath := filepath.Join(t.TempDir(), "backup's.db")
	if err := st.Snapshot(ctx, snapPath); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := st.Snapshot(ctx, snapPath); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("Snapshot over existing file err = %v, want ErrAlreadyExists", err)
	}

	snap, err := sqlite.Open(ctx, snapPath)
	if err != nil {
		t.Fatalf("open snapshot: %v", err)
	}
	defer snap.Close()
	snapGot, err := snap.GetClusterMeta(ctx, "domain")
	if err != nil {
		t.Fatalf("snapshot GetClusterMeta: %v", err)
	}
	if snapGot.Value != "c1.example.com" {
		t.Errorf("snapshot domain = %q, want c1.example.com", snapGot.Value)
	}

	if err := st.Snapshot(ctx, ""); err == nil {
		t.Error("Snapshot empty path succeeded, want error")
	}
	if err := st.Snapshot(ctx, "bad\x00path.db"); err == nil {
		t.Error("Snapshot NUL path succeeded, want error")
	}
	_ = os.Remove(snapPath)
}

func TestSubsecondTimestampComparisonsAndOrdering(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	base := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	tZero := base
	tOne := base.Add(100 * time.Millisecond)
	tOneFive := base.Add(150 * time.Millisecond)
	tFive := base.Add(500 * time.Millisecond)

	for i, exp := range []time.Time{tZero, tOne, tOneFive, tFive} {
		if err := st.CreateSession(ctx, store.Session{
			IDHash:    sha256.Sum256([]byte(fmt.Sprintf("s-%d", i))),
			Subject:   "admin",
			CreatedAt: base.Add(-time.Minute),
			ExpiresAt: exp,
		}); err != nil {
			t.Fatalf("CreateSession(%d): %v", i, err)
		}
		e := exp
		if err := st.CreateAPIToken(ctx, store.APIToken{
			ID:        fmt.Sprintf("tok_%d", i),
			Name:      fmt.Sprintf("t%d", i),
			TokenHash: sha256.Sum256([]byte(fmt.Sprintf("tk-%d", i))),
			Subject:   "admin",
			Kind:      store.TokenKindAPI,
			CreatedAt: exp,
			ExpiresAt: &e,
		}); err != nil {
			t.Fatalf("CreateAPIToken(%d): %v", i, err)
		}
	}

	listed, err := st.ListAPITokens(ctx)
	if err != nil {
		t.Fatalf("ListAPITokens: %v", err)
	}
	wantOrder := []string{"tok_3", "tok_2", "tok_1", "tok_0"}
	for i, want := range wantOrder {
		if listed[i].ID != want {
			t.Fatalf("ListAPITokens[%d] = %q, want %q (all=%v)", i, listed[i].ID, want, listed)
		}
	}

	if err := st.DeleteExpiredSessions(ctx, tOne); err != nil {
		t.Fatalf("DeleteExpiredSessions: %v", err)
	}
	for i, wantAlive := range []bool{false, false, true, true} {
		_, err := st.GetSession(ctx, sha256.Sum256([]byte(fmt.Sprintf("s-%d", i))))
		if wantAlive && err != nil {
			t.Errorf("session %d prematurely deleted: %v", i, err)
		}
		if !wantAlive && !errors.Is(err, store.ErrNotFound) {
			t.Errorf("session %d should be expired, got err=%v", i, err)
		}
	}

	if err := st.DeleteExpiredAPITokens(ctx, tOne); err != nil {
		t.Fatalf("DeleteExpiredAPITokens: %v", err)
	}
	for i, wantAlive := range []bool{false, false, true, true} {
		_, err := st.GetAPITokenByHash(ctx, sha256.Sum256([]byte(fmt.Sprintf("tk-%d", i))))
		if wantAlive && err != nil {
			t.Errorf("token %d prematurely deleted: %v", i, err)
		}
		if !wantAlive && !errors.Is(err, store.ErrNotFound) {
			t.Errorf("token %d should be expired, got err=%v", i, err)
		}
	}
}

func TestOpenRejectsNewerSchemaVersionAndSnapshotSafety(t *testing.T) {
	st, dbPath := openTestStore(t)
	ctx := t.Context()

	info, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("db mode = %o, want 0600", info.Mode().Perm())
	}

	snapPath := filepath.Join(t.TempDir(), "snap.db")
	if err := st.Snapshot(ctx, snapPath); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	sinfo, err := os.Stat(snapPath)
	if err != nil {
		t.Fatal(err)
	}
	if sinfo.Mode().Perm() != 0o600 {
		t.Errorf("snapshot mode = %o, want 0600", sinfo.Mode().Perm())
	}

	dangling := filepath.Join(t.TempDir(), "dangling.db")
	if err := os.Symlink(filepath.Join(t.TempDir(), "nonexistent.db"), dangling); err != nil {
		t.Fatal(err)
	}
	if err := st.Snapshot(ctx, dangling); !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("Snapshot over dangling symlink = %v, want ErrAlreadyExists", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	canceledSnap := filepath.Join(t.TempDir(), "canceled.db")
	if err := st.Snapshot(canceled, canceledSnap); err == nil {
		t.Error("Snapshot with canceled context succeeded")
	}
	if _, err := os.Lstat(canceledSnap); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("canceled Snapshot left file behind: err=%v", err)
	}

	if err := st.CreateAdminCredentialIfEmpty(ctx, store.Credential{ID: "other", Kind: "admin_password", PasswordHash: "h"}); err == nil {
		t.Error("CreateAdminCredentialIfEmpty accepted unsupported ID")
	}
	if err := st.SetAdminCredential(ctx, store.Credential{ID: "other", Kind: "admin_password", PasswordHash: "h"}); err == nil {
		t.Error("SetAdminCredential accepted unsupported ID")
	}

	now := time.Now().UTC()
	sess := store.Session{IDHash: sha256.Sum256([]byte("dup")), Subject: "admin", CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
	if err := st.CreateSession(ctx, sess); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateSession(ctx, sess); !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("duplicate CreateSession = %v, want ErrAlreadyExists", err)
	}
	tok := store.APIToken{ID: "tok_dup", Name: "dup", TokenHash: sha256.Sum256([]byte("dup-tok")), Subject: "admin", Kind: store.TokenKindAPI, CreatedAt: now}
	if err := st.CreateAPIToken(ctx, tok); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateAPIToken(ctx, tok); !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("duplicate CreateAPIToken = %v, want ErrAlreadyExists", err)
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.ExecContext(ctx, `INSERT INTO schema_migrations (version, applied_at) VALUES (999, '2026-12-18T10:00:00.000000000Z')`); err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	if _, err := sqlite.Open(ctx, dbPath); err == nil {
		t.Fatal("sqlite.Open accepted schema version 999, want error")
	}
}

func TestConcurrentWritesAndReads(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := range 16 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			key := fmt.Sprintf("k-%02d", n)
			if err := st.SetClusterMeta(ctx, key, fmt.Sprintf("v-%d", n), now); err != nil {
				errs <- fmt.Errorf("write %s: %w", key, err)
				return
			}
			if _, err := st.GetClusterMeta(ctx, key); err != nil {
				errs <- fmt.Errorf("read %s: %w", key, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
