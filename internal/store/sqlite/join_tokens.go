package sqlite

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/store"
)

func validateJoinToken(tok store.JoinTokenRecord) error {
	if strings.TrimSpace(tok.ID) == "" {
		return errors.New("join token id is required")
	}
	if strings.TrimSpace(tok.BootstrapTokenID) == "" {
		return errors.New("bootstrap_token_id is required")
	}
	var zeroHash [sha256.Size]byte
	if tok.SecretHash == zeroHash {
		return errors.New("secret_hash is required")
	}
	if tok.MemoryMiB < 0 {
		return errors.New("memory_mib cannot be negative")
	}
	if tok.ExpiresAt.IsZero() {
		return errors.New("expires_at is required")
	}
	switch tok.Status {
	case store.JoinTokenPending, store.JoinTokenPrepared, store.JoinTokenUsed,
		store.JoinTokenRevoked, store.JoinTokenFailed, store.JoinTokenExpired:
	default:
		return fmt.Errorf("unsupported join token status %q", tok.Status)
	}
	return nil
}

func formatOptTime(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return formatTime(*t)
}

func parseOptTime(raw sql.NullString) (*time.Time, error) {
	if !raw.Valid || raw.String == "" {
		return nil, nil
	}
	t, err := parseTime(raw.String)
	if err != nil {
		return nil, err
	}
	return &t, nil
}

func scanJoinToken(row scanner) (store.JoinTokenRecord, error) {
	var (
		tok           store.JoinTokenRecord
		hashBytes     []byte
		statusRaw     string
		bundleFetched sql.NullString
		createdRaw    string
		expiresRaw    string
		usedRaw       sql.NullString
		revokedRaw    sql.NullString
	)
	if err := row.Scan(
		&tok.ID, &hashBytes, &tok.BootstrapTokenID, &tok.NodeName,
		&tok.PrivateAddress, &tok.PublicAddress, &tok.Interface, &tok.Architecture,
		&tok.MemoryMiB, &tok.Target, &tok.HostKey, &statusRaw, &tok.Error,
		&bundleFetched, &createdRaw, &expiresRaw, &usedRaw, &revokedRaw,
	); err != nil {
		return store.JoinTokenRecord{}, err
	}
	if len(hashBytes) != sha256.Size {
		return store.JoinTokenRecord{}, fmt.Errorf("join token %q: invalid secret hash length %d", tok.ID, len(hashBytes))
	}
	copy(tok.SecretHash[:], hashBytes)
	tok.Status = store.JoinTokenStatus(statusRaw)
	var err error
	if tok.BundleFetchedAt, err = parseOptTime(bundleFetched); err != nil {
		return store.JoinTokenRecord{}, err
	}
	if tok.CreatedAt, err = parseTime(createdRaw); err != nil {
		return store.JoinTokenRecord{}, err
	}
	if tok.ExpiresAt, err = parseTime(expiresRaw); err != nil {
		return store.JoinTokenRecord{}, err
	}
	if tok.UsedAt, err = parseOptTime(usedRaw); err != nil {
		return store.JoinTokenRecord{}, err
	}
	if tok.RevokedAt, err = parseOptTime(revokedRaw); err != nil {
		return store.JoinTokenRecord{}, err
	}
	return tok, nil
}

const joinTokenColumns = `id, secret_hash, bootstrap_token_id, node_name, private_address, public_address, interface, architecture, memory_mib, target, host_key, status, error, bundle_fetched_at, created_at, expires_at, used_at, revoked_at`

func (s *Store) CreateJoinToken(ctx context.Context, tok store.JoinTokenRecord) error {
	if err := validateJoinToken(tok); err != nil {
		return err
	}
	created := tok.CreatedAt
	if created.IsZero() {
		created = time.Now().UTC()
	}
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO join_tokens (`+joinTokenColumns+`)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, tok.ID, tok.SecretHash[:], tok.BootstrapTokenID, tok.NodeName,
			tok.PrivateAddress, tok.PublicAddress, tok.Interface, tok.Architecture,
			tok.MemoryMiB, tok.Target, tok.HostKey, string(tok.Status), tok.Error,
			formatOptTime(tok.BundleFetchedAt), formatTime(created), formatTime(tok.ExpiresAt),
			formatOptTime(tok.UsedAt), formatOptTime(tok.RevokedAt))
		if isUniqueConstraintErr(err) {
			return store.ErrAlreadyExists
		}
		return err
	})
}

func (s *Store) GetJoinToken(ctx context.Context, id string) (store.JoinTokenRecord, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+joinTokenColumns+` FROM join_tokens WHERE id = ?`, id)
	tok, err := scanJoinToken(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.JoinTokenRecord{}, store.ErrNotFound
	}
	return tok, err
}

func (s *Store) GetJoinTokenBySecretHash(ctx context.Context, secretHash [sha256.Size]byte) (store.JoinTokenRecord, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+joinTokenColumns+` FROM join_tokens WHERE secret_hash = ?`, secretHash[:])
	tok, err := scanJoinToken(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.JoinTokenRecord{}, store.ErrNotFound
	}
	return tok, err
}

func (s *Store) ListJoinTokens(ctx context.Context) ([]store.JoinTokenRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+joinTokenColumns+` FROM join_tokens ORDER BY created_at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.JoinTokenRecord
	for rows.Next() {
		tok, err := scanJoinToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, tok)
	}
	return out, rows.Err()
}

func (s *Store) UpdateJoinToken(ctx context.Context, tok store.JoinTokenRecord) error {
	if err := validateJoinToken(tok); err != nil {
		return err
	}
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			UPDATE join_tokens
			SET node_name = ?, private_address = ?, public_address = ?, interface = ?,
				architecture = ?, memory_mib = ?, target = ?, host_key = ?,
				status = ?, error = ?, bundle_fetched_at = ?, expires_at = ?,
				used_at = ?, revoked_at = ?
			WHERE id = ?
		`, tok.NodeName, tok.PrivateAddress, tok.PublicAddress, tok.Interface,
			tok.Architecture, tok.MemoryMiB, tok.Target, tok.HostKey,
			string(tok.Status), tok.Error, formatOptTime(tok.BundleFetchedAt),
			formatTime(tok.ExpiresAt), formatOptTime(tok.UsedAt), formatOptTime(tok.RevokedAt),
			tok.ID)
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

func (s *Store) ClaimJoinTokenBundle(ctx context.Context, id string, secretHash [sha256.Size]byte, now time.Time) (store.JoinTokenRecord, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	var out store.JoinTokenRecord
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		row := tx.QueryRowContext(ctx, `SELECT `+joinTokenColumns+` FROM join_tokens WHERE id = ?`, id)
		tok, err := scanJoinToken(row)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		if subtle.ConstantTimeCompare(tok.SecretHash[:], secretHash[:]) != 1 {
			return store.ErrNotFound
		}
		if tok.Status != store.JoinTokenPending || tok.Error != "" || tok.RevokedAt != nil || !tok.ExpiresAt.After(now) {
			return store.ErrConflict
		}
		if tok.BundleFetchedAt != nil {
			return store.ErrJoinTokenConsumed
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE join_tokens
			SET bundle_fetched_at = ?
			WHERE id = ? AND status = 'pending' AND error = '' AND revoked_at IS NULL AND bundle_fetched_at IS NULL
		`, formatTime(now), id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return store.ErrJoinTokenConsumed
		}
		tok.BundleFetchedAt = &now
		out = tok
		return nil
	})
	if err != nil {
		return store.JoinTokenRecord{}, err
	}
	return out, nil
}
