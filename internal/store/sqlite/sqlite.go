package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	sqlite3 "modernc.org/sqlite"

	"github.com/moostackhq/moostack/internal/store"
)

var _ store.Store = (*Store)(nil)

const (
	adminCredentialID = "admin"
	timeFormat        = "2006-01-02T15:04:05.000000000Z"
)

type Pragmas struct {
	JournalMode string
	BusyTimeout int
	ForeignKeys bool
}

type Store struct {
	db   *sql.DB
	path string
}

func Open(ctx context.Context, path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("database path is empty")
	}
	if strings.ContainsRune(path, 0) {
		return nil, errors.New("database path contains NUL byte")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolving database path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o700); err != nil {
		return nil, fmt.Errorf("creating database directory: %w", err)
	}
	if _, statErr := os.Lstat(abs); errors.Is(statErr, os.ErrNotExist) {
		f, createErr := os.OpenFile(abs, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if createErr != nil && !errors.Is(createErr, os.ErrExist) {
			return nil, fmt.Errorf("creating database file: %w", createErr)
		}
		if f != nil {
			_ = f.Close()
		}
	} else if statErr != nil {
		return nil, fmt.Errorf("checking database path: %w", statErr)
	}

	dsn := buildDSN(abs)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("opening sqlite database: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	st := &Store{db: db, path: abs}
	if err := st.configure(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := st.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return st, nil
}

func buildDSN(absPath string) string {
	u := url.URL{
		Scheme: "file",
		Path:   filepath.ToSlash(absPath),
	}
	q := url.Values{}
	q.Add("_txlock", "immediate")
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "synchronous(NORMAL)")
	u.RawQuery = q.Encode()
	return u.String()
}

func (s *Store) configure(ctx context.Context) error {
	for _, stmt := range []string{
		"PRAGMA busy_timeout = 5000",
		"PRAGMA journal_mode = WAL",
		"PRAGMA foreign_keys = ON",
		"PRAGMA synchronous = NORMAL",
	} {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("configuring sqlite (%s): %w", stmt, err)
		}
	}
	return s.db.PingContext(ctx)
}

func (s *Store) Pragmas(ctx context.Context) (Pragmas, error) {
	var p Pragmas
	if err := s.db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&p.JournalMode); err != nil {
		return Pragmas{}, err
	}
	p.JournalMode = strings.ToLower(p.JournalMode)
	if err := s.db.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&p.BusyTimeout); err != nil {
		return Pragmas{}, err
	}
	var fk int
	if err := s.db.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&fk); err != nil {
		return Pragmas{}, err
	}
	p.ForeignKeys = fk != 0
	return p, nil
}

func (s *Store) withImmediateTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func isUniqueConstraintErr(err error) bool {
	var se *sqlite3.Error
	if !errors.As(err, &se) {
		return false
	}
	const (
		sqliteConstraintPrimaryKey = 1555
		sqliteConstraintUnique     = 2067
	)
	return se.Code() == sqliteConstraintPrimaryKey || se.Code() == sqliteConstraintUnique
}

func isForeignKeyErr(err error) bool {
	var se *sqlite3.Error
	if !errors.As(err, &se) {
		return false
	}
	const sqliteConstraintForeignKey = 787
	return se.Code() == sqliteConstraintForeignKey
}

func (s *Store) migrate(ctx context.Context) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
			CREATE TABLE IF NOT EXISTS schema_migrations (
				version INTEGER PRIMARY KEY,
				applied_at TEXT NOT NULL
			)
		`); err != nil {
			return fmt.Errorf("creating schema_migrations: %w", err)
		}

		var current int
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM schema_migrations`).Scan(&current); err != nil {
			return fmt.Errorf("reading schema version: %w", err)
		}

		latest := 0
		for _, m := range migrations {
			if m.version > latest {
				latest = m.version
			}
		}
		if current > latest {
			return fmt.Errorf("database schema version %d is newer than supported version %d", current, latest)
		}

		now := formatTime(time.Now())
		for _, m := range migrations {
			if m.version <= current {
				continue
			}
			if _, err := tx.ExecContext(ctx, m.sql); err != nil {
				return fmt.Errorf("applying migration %d: %w", m.version, err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)`, m.version, now); err != nil {
				return fmt.Errorf("recording migration %d: %w", m.version, err)
			}
		}
		return nil
	})
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, _ = s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	cancel()
	return s.db.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) SchemaVersion(ctx context.Context) (int, error) {
	var ver int
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM schema_migrations`).Scan(&ver); err != nil {
		return 0, err
	}
	return ver, nil
}

func (s *Store) Snapshot(ctx context.Context, dstPath string) error {
	if dstPath == "" {
		return errors.New("snapshot path is empty")
	}
	if strings.ContainsRune(dstPath, 0) {
		return errors.New("snapshot path contains NUL byte")
	}
	abs, err := filepath.Abs(dstPath)
	if err != nil {
		return fmt.Errorf("resolving snapshot path: %w", err)
	}
	if _, err := os.Lstat(abs); err == nil {
		return fmt.Errorf("%w: %s", store.ErrAlreadyExists, abs)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("checking snapshot path: %w", err)
	}
	parentDir := filepath.Dir(abs)
	if err := os.MkdirAll(parentDir, 0o700); err != nil {
		return fmt.Errorf("creating snapshot directory: %w", err)
	}
	tmpDir, err := os.MkdirTemp(parentDir, ".snapshot-*")
	if err != nil {
		return fmt.Errorf("creating snapshot staging directory: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	tmpFile := filepath.Join(tmpDir, "snapshot.db")
	if _, err := s.db.ExecContext(ctx, "VACUUM INTO ?", tmpFile); err != nil {
		return fmt.Errorf("creating sqlite snapshot: %w", err)
	}
	if err := os.Chmod(tmpFile, 0o600); err != nil {
		return fmt.Errorf("setting snapshot permissions: %w", err)
	}
	if err := os.Link(tmpFile, abs); err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: %s", store.ErrAlreadyExists, abs)
		}
		return fmt.Errorf("publishing sqlite snapshot: %w", err)
	}
	return nil
}

func (s *Store) GetAdminCredential(ctx context.Context) (store.Credential, error) {
	var (
		c          store.Credential
		createdRaw string
		updatedRaw string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT id, kind, password_hash, created_at, updated_at
		FROM auth_credentials
		WHERE id = ?
	`, adminCredentialID).Scan(&c.ID, &c.Kind, &c.PasswordHash, &createdRaw, &updatedRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Credential{}, store.ErrNotFound
	}
	if err != nil {
		return store.Credential{}, err
	}
	c.CreatedAt, err = parseTime(createdRaw)
	if err != nil {
		return store.Credential{}, err
	}
	c.UpdatedAt, err = parseTime(updatedRaw)
	if err != nil {
		return store.Credential{}, err
	}
	return c, nil
}

func (s *Store) CreateAdminCredentialIfEmpty(ctx context.Context, cred store.Credential) error {
	if cred.ID != "" && cred.ID != adminCredentialID {
		return fmt.Errorf("unsupported admin credential id %q", cred.ID)
	}
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(1) FROM auth_credentials WHERE id = ?`, adminCredentialID).Scan(&exists); err != nil {
			return err
		}
		if exists > 0 {
			return store.ErrAlreadyExists
		}
		_, err := tx.ExecContext(ctx, `
			INSERT INTO auth_credentials (id, kind, password_hash, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?)
		`, adminCredentialID, cred.Kind, cred.PasswordHash, formatTime(cred.CreatedAt), formatTime(cred.UpdatedAt))
		return err
	})
}

func (s *Store) SetAdminCredential(ctx context.Context, cred store.Credential) error {
	if cred.ID != "" && cred.ID != adminCredentialID {
		return fmt.Errorf("unsupported admin credential id %q", cred.ID)
	}
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO auth_credentials (id, kind, password_hash, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				kind = excluded.kind,
				password_hash = excluded.password_hash,
				updated_at = excluded.updated_at
		`, adminCredentialID, cred.Kind, cred.PasswordHash, formatTime(cred.CreatedAt), formatTime(cred.UpdatedAt))
		return err
	})
}

func (s *Store) CreateSession(ctx context.Context, sess store.Session) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO sessions (id_hash, subject, created_at, expires_at)
			VALUES (?, ?, ?, ?)
		`, sess.IDHash[:], sess.Subject, formatTime(sess.CreatedAt), formatTime(sess.ExpiresAt))
		if isUniqueConstraintErr(err) {
			return store.ErrAlreadyExists
		}
		return err
	})
}

func (s *Store) GetSession(ctx context.Context, idHash [sha256.Size]byte) (store.Session, error) {
	var (
		hashBytes  []byte
		sess       store.Session
		createdRaw string
		expiresRaw string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT id_hash, subject, created_at, expires_at
		FROM sessions
		WHERE id_hash = ?
	`, idHash[:]).Scan(&hashBytes, &sess.Subject, &createdRaw, &expiresRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Session{}, store.ErrNotFound
	}
	if err != nil {
		return store.Session{}, err
	}
	if len(hashBytes) != sha256.Size {
		return store.Session{}, errors.New("corrupt session hash length")
	}
	copy(sess.IDHash[:], hashBytes)
	if sess.CreatedAt, err = parseTime(createdRaw); err != nil {
		return store.Session{}, err
	}
	if sess.ExpiresAt, err = parseTime(expiresRaw); err != nil {
		return store.Session{}, err
	}
	return sess, nil
}

func (s *Store) DeleteSession(ctx context.Context, idHash [sha256.Size]byte) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE id_hash = ?`, idHash[:])
		return err
	})
}

func (s *Store) DeleteExpiredSessions(ctx context.Context, now time.Time) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE expires_at <= ?`, formatTime(now))
		return err
	})
}

func (s *Store) DeleteAllSessions(ctx context.Context) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM sessions`)
		return err
	})
}

func (s *Store) CreateAPIToken(ctx context.Context, tok store.APIToken) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO api_tokens (id, name, token_hash, subject, kind, created_at, expires_at, last_used_at, revoked_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, tok.ID, tok.Name, tok.TokenHash[:], tok.Subject, tok.Kind,
			formatTime(tok.CreatedAt), formatNullTime(tok.ExpiresAt), formatNullTime(tok.LastUsedAt), formatNullTime(tok.RevokedAt))
		if isUniqueConstraintErr(err) {
			return store.ErrAlreadyExists
		}
		return err
	})
}

func (s *Store) GetAPITokenByHash(ctx context.Context, tokenHash [sha256.Size]byte) (store.APIToken, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, name, token_hash, subject, kind, created_at, expires_at, last_used_at, revoked_at
		FROM api_tokens
		WHERE token_hash = ?
	`, tokenHash[:])
	tok, err := scanAPIToken(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.APIToken{}, store.ErrNotFound
	}
	return tok, err
}

func (s *Store) TouchAPIToken(ctx context.Context, id string, usedAt time.Time) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE api_tokens SET last_used_at = ? WHERE id = ?`, formatTime(usedAt), id)
		return err
	})
}

func (s *Store) ListAPITokens(ctx context.Context) ([]store.APIToken, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, token_hash, subject, kind, created_at, expires_at, last_used_at, revoked_at
		FROM api_tokens
		ORDER BY created_at DESC, id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.APIToken
	for rows.Next() {
		tok, err := scanAPIToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, tok)
	}
	return out, rows.Err()
}

func (s *Store) RevokeAPIToken(ctx context.Context, id string, revokedAt time.Time) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			UPDATE api_tokens
			SET revoked_at = COALESCE(revoked_at, ?)
			WHERE id = ?
		`, formatTime(revokedAt), id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return store.ErrNotFound
		}
		return nil
	})
}

func (s *Store) DeleteExpiredAPITokens(ctx context.Context, now time.Time) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			DELETE FROM api_tokens
			WHERE expires_at IS NOT NULL AND expires_at <= ?
		`, formatTime(now))
		return err
	})
}

func (s *Store) GetClusterMeta(ctx context.Context, key string) (store.ClusterMeta, error) {
	var (
		m          store.ClusterMeta
		updatedRaw string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT key, value, updated_at
		FROM cluster_meta
		WHERE key = ?
	`, key).Scan(&m.Key, &m.Value, &updatedRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return store.ClusterMeta{}, store.ErrNotFound
	}
	if err != nil {
		return store.ClusterMeta{}, err
	}
	m.UpdatedAt, err = parseTime(updatedRaw)
	if err != nil {
		return store.ClusterMeta{}, err
	}
	return m, nil
}

func (s *Store) SetClusterMeta(ctx context.Context, key, value string, now time.Time) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO cluster_meta (key, value, updated_at)
			VALUES (?, ?, ?)
			ON CONFLICT(key) DO UPDATE SET
				value = excluded.value,
				updated_at = excluded.updated_at
		`, key, value, formatTime(now))
		return err
	})
}

func (s *Store) ListClusterMeta(ctx context.Context) ([]store.ClusterMeta, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT key, value, updated_at
		FROM cluster_meta
		ORDER BY key ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ClusterMeta
	for rows.Next() {
		var (
			m          store.ClusterMeta
			updatedRaw string
		)
		if err := rows.Scan(&m.Key, &m.Value, &updatedRaw); err != nil {
			return nil, err
		}
		if m.UpdatedAt, err = parseTime(updatedRaw); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

type scanner interface {
	Scan(dest ...any) error
}

func scanAPIToken(row scanner) (store.APIToken, error) {
	var (
		tok        store.APIToken
		hashBytes  []byte
		createdRaw string
		expiresRaw sql.NullString
		usedRaw    sql.NullString
		revokedRaw sql.NullString
	)
	if err := row.Scan(
		&tok.ID, &tok.Name, &hashBytes, &tok.Subject, &tok.Kind,
		&createdRaw, &expiresRaw, &usedRaw, &revokedRaw,
	); err != nil {
		return store.APIToken{}, err
	}
	if len(hashBytes) != sha256.Size {
		return store.APIToken{}, errors.New("corrupt api token hash length")
	}
	copy(tok.TokenHash[:], hashBytes)
	var err error
	if tok.CreatedAt, err = parseTime(createdRaw); err != nil {
		return store.APIToken{}, err
	}
	if tok.ExpiresAt, err = parseNullTime(expiresRaw); err != nil {
		return store.APIToken{}, err
	}
	if tok.LastUsedAt, err = parseNullTime(usedRaw); err != nil {
		return store.APIToken{}, err
	}
	if tok.RevokedAt, err = parseNullTime(revokedRaw); err != nil {
		return store.APIToken{}, err
	}
	return tok, nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeFormat)
}

func formatNullTime(t *time.Time) sql.NullString {
	if t == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: formatTime(*t), Valid: true}
}

func parseTime(raw string) (time.Time, error) {
	return time.Parse(time.RFC3339Nano, raw)
}

func parseNullTime(ns sql.NullString) (*time.Time, error) {
	if !ns.Valid || ns.String == "" {
		return nil, nil
	}
	t, err := parseTime(ns.String)
	if err != nil {
		return nil, err
	}
	return &t, nil
}
