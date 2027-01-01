package sqlite

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/store"
)

func latestSchemaVersion() int {
	latest := 0
	for _, m := range migrations {
		if m.version > latest {
			latest = m.version
		}
	}
	return latest
}

// Restore validates a SQLite snapshot created by Snapshot (VACUUM INTO) and
// atomically replaces dstPath with a clean, 0600-mode database copy, removing
// any stale WAL/SHM/journal sidecars. Callers must ensure no live Store holds dstPath
// open during restore.
func Restore(ctx context.Context, snapshotPath, dstPath string) error {
	if snapshotPath == "" || dstPath == "" {
		return errors.New("snapshot and destination paths are required")
	}
	if strings.ContainsRune(snapshotPath, 0) || strings.ContainsRune(dstPath, 0) {
		return errors.New("path contains NUL byte")
	}
	srcAbs, err := filepath.Abs(snapshotPath)
	if err != nil {
		return fmt.Errorf("resolving snapshot path: %w", err)
	}
	info, err := os.Lstat(srcAbs)
	if err != nil {
		return fmt.Errorf("checking snapshot path: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("snapshot path must not be a symlink")
	}
	if !info.Mode().IsRegular() {
		return errors.New("snapshot path must be a regular file")
	}

	dstAbs, err := filepath.Abs(dstPath)
	if err != nil {
		return fmt.Errorf("resolving destination path: %w", err)
	}
	if dstInfo, err := os.Lstat(dstAbs); err == nil {
		if dstInfo.Mode()&os.ModeSymlink != 0 {
			return errors.New("destination path must not be a symlink")
		}
		if dstInfo.IsDir() {
			return errors.New("destination path must not be a directory")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("checking destination path: %w", err)
	}

	u := url.URL{Scheme: "file", Path: filepath.ToSlash(srcAbs)}
	q := url.Values{}
	q.Add("mode", "ro")
	u.RawQuery = q.Encode()

	srcDB, err := sql.Open("sqlite", u.String())
	if err != nil {
		return fmt.Errorf("opening snapshot database: %w", err)
	}
	defer srcDB.Close()
	srcDB.SetMaxOpenConns(1)

	var check string
	if err := srcDB.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&check); err != nil {
		return fmt.Errorf("verifying snapshot integrity: %w", err)
	}
	if strings.ToLower(check) != "ok" {
		return fmt.Errorf("snapshot failed integrity check: %s", check)
	}

	var ver int
	if err := srcDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM schema_migrations`).Scan(&ver); err != nil {
		return fmt.Errorf("reading snapshot schema version: %w", err)
	}
	if ver < 1 || ver > latestSchemaVersion() {
		return fmt.Errorf("snapshot schema version %d is incompatible (supported 1..%d)", ver, latestSchemaVersion())
	}

	parentDir := filepath.Dir(dstAbs)
	if err := os.MkdirAll(parentDir, 0o700); err != nil {
		return fmt.Errorf("creating destination directory: %w", err)
	}
	tmpDir, err := os.MkdirTemp(parentDir, ".restore-*")
	if err != nil {
		return fmt.Errorf("creating restore staging directory: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	tmpFile := filepath.Join(tmpDir, "restored.db")
	if _, err := srcDB.ExecContext(ctx, "VACUUM INTO ?", tmpFile); err != nil {
		return fmt.Errorf("staging restored database: %w", err)
	}
	if err := os.Chmod(tmpFile, 0o600); err != nil {
		return fmt.Errorf("setting restored database permissions: %w", err)
	}
	f, err := os.Open(tmpFile)
	if err != nil {
		return fmt.Errorf("syncing restored database: %w", err)
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return fmt.Errorf("syncing restored database: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("closing staged database: %w", closeErr)
	}

	if err := os.Rename(tmpFile, dstAbs); err != nil {
		return fmt.Errorf("publishing restored database: %w", err)
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if err := os.Remove(dstAbs + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("removing stale sidecar %s: %w", dstAbs+suffix, err)
		}
	}
	return nil
}

func (s *Store) GetClusterState(ctx context.Context) (store.ClusterRecord, error) {
	var (
		engineRaw, compRaw, featuresRaw, storageRaw, acmeRaw string
		sourceRaw                                            string
		rec                                                  store.ClusterRecord
		updatedRaw                                           string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT ref, engine_json, components_json, features_json, storage_json, acme_json, domain, source, cluster_revision, updated_at
		FROM cluster_state
		WHERE id = 1
	`).Scan(&rec.Ref, &engineRaw, &compRaw, &featuresRaw, &storageRaw, &acmeRaw, &rec.Domain, &sourceRaw, &rec.Revision, &updatedRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return store.ClusterRecord{}, store.ErrNotFound
	}
	if err != nil {
		return store.ClusterRecord{}, err
	}
	if err := json.Unmarshal([]byte(engineRaw), &rec.Engine); err != nil {
		return store.ClusterRecord{}, fmt.Errorf("decoding cluster engine: %w", err)
	}
	if err := json.Unmarshal([]byte(compRaw), &rec.Components); err != nil {
		return store.ClusterRecord{}, fmt.Errorf("decoding cluster components: %w", err)
	}
	if featuresRaw != "" {
		if err := json.Unmarshal([]byte(featuresRaw), &rec.Features); err != nil {
			return store.ClusterRecord{}, fmt.Errorf("decoding cluster features: %w", err)
		}
	}
	if err := json.Unmarshal([]byte(storageRaw), &rec.Storage); err != nil {
		return store.ClusterRecord{}, fmt.Errorf("decoding cluster storage: %w", err)
	}
	if err := json.Unmarshal([]byte(acmeRaw), &rec.ACME); err != nil {
		return store.ClusterRecord{}, fmt.Errorf("decoding cluster acme: %w", err)
	}
	rec.Source = model.AppSource(sourceRaw)
	rec.UpdatedAt, err = parseTime(updatedRaw)
	if err != nil {
		return store.ClusterRecord{}, err
	}
	return rec, nil
}

func (s *Store) PutClusterState(ctx context.Context, rec store.ClusterRecord, expectedRevision int64) (store.ClusterRecord, error) {
	if expectedRevision < 0 {
		return store.ClusterRecord{}, fmt.Errorf("%w: expected revision %d cannot be negative", store.ErrRevisionMismatch, expectedRevision)
	}
	if rec.Source != "" && !rec.Source.Valid() {
		return store.ClusterRecord{}, fmt.Errorf("invalid cluster source %q", rec.Source)
	}
	engineBytes, err := json.Marshal(rec.Engine)
	if err != nil {
		return store.ClusterRecord{}, fmt.Errorf("encoding cluster engine: %w", err)
	}
	compMap := rec.Components
	if compMap == nil {
		compMap = map[string]string{}
	}
	compBytes, err := json.Marshal(compMap)
	if err != nil {
		return store.ClusterRecord{}, fmt.Errorf("encoding cluster components: %w", err)
	}
	featuresBytes, err := json.Marshal(rec.Features)
	if err != nil {
		return store.ClusterRecord{}, fmt.Errorf("encoding cluster features: %w", err)
	}
	storageBytes, err := json.Marshal(rec.Storage)
	if err != nil {
		return store.ClusterRecord{}, fmt.Errorf("encoding cluster storage: %w", err)
	}
	acmeBytes, err := json.Marshal(rec.ACME)
	if err != nil {
		return store.ClusterRecord{}, fmt.Errorf("encoding cluster acme: %w", err)
	}
	now := rec.UpdatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}

	var nextRev int64
	if err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var curRev int64
		err := tx.QueryRowContext(ctx, `SELECT cluster_revision FROM cluster_state WHERE id = 1`).Scan(&curRev)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if expectedRevision != 0 {
				return fmt.Errorf("%w: current revision is 0, expected %d", store.ErrRevisionMismatch, expectedRevision)
			}
			nextRev = 1
			_, err = tx.ExecContext(ctx, `
				INSERT INTO cluster_state (id, ref, engine_json, components_json, features_json, storage_json, acme_json, domain, source, cluster_revision, updated_at)
				VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`, rec.Ref, string(engineBytes), string(compBytes), string(featuresBytes), string(storageBytes), string(acmeBytes), rec.Domain, string(rec.Source), nextRev, formatTime(now))
			return err
		case err != nil:
			return err
		default:
			if curRev != expectedRevision {
				return fmt.Errorf("%w: current revision is %d, expected %d", store.ErrRevisionMismatch, curRev, expectedRevision)
			}
			nextRev = curRev + 1
			_, err = tx.ExecContext(ctx, `
				UPDATE cluster_state
				SET ref = ?, engine_json = ?, components_json = ?, features_json = ?, storage_json = ?, acme_json = ?, domain = ?, source = ?, cluster_revision = ?, updated_at = ?
				WHERE id = 1 AND cluster_revision = ?
			`, rec.Ref, string(engineBytes), string(compBytes), string(featuresBytes), string(storageBytes), string(acmeBytes), rec.Domain, string(rec.Source), nextRev, formatTime(now), curRev)
			return err
		}
	}); err != nil {
		return store.ClusterRecord{}, err
	}
	out := cloneClusterRecord(rec)
	out.Revision = nextRev
	out.UpdatedAt = now.UTC()
	return out, nil
}

func cloneClusterRecord(rec store.ClusterRecord) store.ClusterRecord {
	out := rec
	if rec.Components != nil {
		out.Components = maps.Clone(rec.Components)
	}
	if rec.Storage.Providers != nil {
		provs := make([]store.ClusterStorageProvider, len(rec.Storage.Providers))
		for i, p := range rec.Storage.Providers {
			cp := p
			if p.Options != nil {
				cp.Options = maps.Clone(p.Options)
			}
			if p.SecretRefs != nil {
				cp.SecretRefs = maps.Clone(p.SecretRefs)
			}
			if p.Backends != nil {
				backs := make([]store.ClusterStorageBackend, len(p.Backends))
				for j, b := range p.Backends {
					cb := b
					if b.Options != nil {
						cb.Options = maps.Clone(b.Options)
					}
					backs[j] = cb
				}
				cp.Backends = backs
			}
			provs[i] = cp
		}
		out.Storage.Providers = provs
	}
	return out
}

func validateNodeRecord(node store.NodeRecord) error {
	if strings.TrimSpace(node.Name) == "" {
		return errors.New("node name is required")
	}
	if strings.TrimSpace(node.PrivateAddress) == "" {
		return fmt.Errorf("node %q: private address is required", node.Name)
	}
	if node.MemoryMiB < 0 {
		return fmt.Errorf("node %q: memory_mib cannot be negative", node.Name)
	}
	switch node.Status {
	case store.NodeStatusActive, store.NodeStatusPendingUninstall, store.NodeStatusUninstalling:
	default:
		return fmt.Errorf("node %q: unsupported status %q", node.Name, node.Status)
	}
	return nil
}

const nodeColumns = `name, control_plane, target, host_key, private_address, interface, public_address, architecture, memory_mib, status, uninstall_token, created_at, updated_at`

func upsertNodeTx(ctx context.Context, tx *sql.Tx, node store.NodeRecord, now time.Time) error {
	if err := validateNodeRecord(node); err != nil {
		return err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	created := node.CreatedAt
	if created.IsZero() {
		created = now
	}
	created = created.UTC()
	cpInt := 0
	if node.ControlPlane {
		cpInt = 1
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO nodes (`+nodeColumns+`)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET
			control_plane = excluded.control_plane,
			target = excluded.target,
			host_key = excluded.host_key,
			private_address = excluded.private_address,
			interface = excluded.interface,
			public_address = excluded.public_address,
			architecture = excluded.architecture,
			memory_mib = excluded.memory_mib,
			status = excluded.status,
			uninstall_token = excluded.uninstall_token,
			updated_at = excluded.updated_at
	`, node.Name, cpInt, node.Target, node.HostKey, node.PrivateAddress, node.Interface,
		node.PublicAddress, node.Architecture, node.MemoryMiB, string(node.Status),
		node.UninstallToken, formatTime(created), formatTime(now))
	return err
}

func bumpClusterRevisionTx(ctx context.Context, tx *sql.Tx, initCluster *store.ClusterRecord, now time.Time) (int64, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	var curRev int64
	err := tx.QueryRowContext(ctx, `SELECT cluster_revision FROM cluster_state WHERE id = 1`).Scan(&curRev)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		var rec store.ClusterRecord
		if initCluster != nil {
			rec = *initCluster
		}
		if rec.Source != "" && !rec.Source.Valid() {
			return 0, fmt.Errorf("invalid cluster source %q", rec.Source)
		}
		engineBytes, err := json.Marshal(rec.Engine)
		if err != nil {
			return 0, fmt.Errorf("encoding cluster engine: %w", err)
		}
		compMap := rec.Components
		if compMap == nil {
			compMap = map[string]string{}
		}
		compBytes, err := json.Marshal(compMap)
		if err != nil {
			return 0, fmt.Errorf("encoding cluster components: %w", err)
		}
		featuresBytes, err := json.Marshal(rec.Features)
		if err != nil {
			return 0, fmt.Errorf("encoding cluster features: %w", err)
		}
		storageBytes, err := json.Marshal(rec.Storage)
		if err != nil {
			return 0, fmt.Errorf("encoding cluster storage: %w", err)
		}
		acmeBytes, err := json.Marshal(rec.ACME)
		if err != nil {
			return 0, fmt.Errorf("encoding cluster acme: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO cluster_state (id, ref, engine_json, components_json, features_json, storage_json, acme_json, domain, source, cluster_revision, updated_at)
			VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
		`, rec.Ref, string(engineBytes), string(compBytes), string(featuresBytes), string(storageBytes), string(acmeBytes), rec.Domain, string(rec.Source), formatTime(now)); err != nil {
			return 0, err
		}
		return 1, nil
	case err != nil:
		return 0, err
	default:
		nextRev := curRev + 1
		if _, err := tx.ExecContext(ctx, `
			UPDATE cluster_state
			SET cluster_revision = ?, updated_at = ?
			WHERE id = 1 AND cluster_revision = ?
		`, nextRev, formatTime(now), curRev); err != nil {
			return 0, err
		}
		return nextRev, nil
	}
}

func (s *Store) UpsertNode(ctx context.Context, node store.NodeRecord) error {
	now := node.UpdatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		return upsertNodeTx(ctx, tx, node, now)
	})
}

func scanNode(row scanner) (store.NodeRecord, error) {
	var (
		n          store.NodeRecord
		cpInt      int
		statusRaw  string
		createdRaw string
		updatedRaw string
	)
	if err := row.Scan(
		&n.Name, &cpInt, &n.Target, &n.HostKey, &n.PrivateAddress,
		&n.Interface, &n.PublicAddress, &n.Architecture, &n.MemoryMiB,
		&statusRaw, &n.UninstallToken, &createdRaw, &updatedRaw,
	); err != nil {
		return store.NodeRecord{}, err
	}
	n.ControlPlane = cpInt != 0
	n.Status = store.NodeStatus(statusRaw)
	var err error
	if n.CreatedAt, err = parseTime(createdRaw); err != nil {
		return store.NodeRecord{}, err
	}
	if n.UpdatedAt, err = parseTime(updatedRaw); err != nil {
		return store.NodeRecord{}, err
	}
	return n, nil
}

func (s *Store) GetNode(ctx context.Context, name string) (store.NodeRecord, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+nodeColumns+`
		FROM nodes
		WHERE name = ?
	`, name)
	n, err := scanNode(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.NodeRecord{}, store.ErrNotFound
	}
	return n, err
}

func (s *Store) ListNodes(ctx context.Context) ([]store.NodeRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+nodeColumns+`
		FROM nodes
		ORDER BY control_plane DESC, name ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.NodeRecord
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (s *Store) DeleteNode(ctx context.Context, name string) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM nodes WHERE name = ?`, name)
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

func (s *Store) FinalizeNodeJoin(ctx context.Context, node store.NodeRecord, tok store.JoinTokenRecord, initCluster *store.ClusterRecord, now time.Time) (int64, error) {
	if err := validateNodeRecord(node); err != nil {
		return 0, err
	}
	if err := validateJoinToken(tok); err != nil {
		return 0, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	var nextRev int64
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var curStatus string
		if err := tx.QueryRowContext(ctx, `SELECT status FROM join_tokens WHERE id = ?`, tok.ID).Scan(&curStatus); errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		} else if err != nil {
			return err
		}
		if store.JoinTokenStatus(curStatus).Terminal() {
			return fmt.Errorf("%w: join token %s is already %s", store.ErrConflict, tok.ID, curStatus)
		}
		if err := upsertNodeTx(ctx, tx, node, now); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE join_tokens
			SET node_name = ?, private_address = ?, public_address = ?, interface = ?,
				architecture = ?, memory_mib = ?, target = ?, host_key = ?,
				status = ?, error = ?, bundle_fetched_at = ?, expires_at = ?,
				used_at = ?, revoked_at = ?
			WHERE id = ? AND status NOT IN ('used', 'revoked', 'failed', 'expired')
		`, tok.NodeName, tok.PrivateAddress, tok.PublicAddress, tok.Interface,
			tok.Architecture, tok.MemoryMiB, tok.Target, tok.HostKey,
			string(tok.Status), tok.Error, formatOptTime(tok.BundleFetchedAt),
			formatTime(tok.ExpiresAt), formatOptTime(tok.UsedAt), formatOptTime(tok.RevokedAt),
			tok.ID)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return fmt.Errorf("%w: join token %s became terminal concurrently", store.ErrConflict, tok.ID)
		}
		rev, err := bumpClusterRevisionTx(ctx, tx, initCluster, now)
		if err != nil {
			return err
		}
		nextRev = rev
		return nil
	})
	if err != nil {
		return 0, err
	}
	return nextRev, nil
}

func (s *Store) TransitionNodeStatusAndBumpRevision(ctx context.Context, name string, fromStatuses []store.NodeStatus, toStatus store.NodeStatus, uninstallToken string, fallbackInsert *store.NodeRecord, initCluster *store.ClusterRecord, now time.Time) (store.NodeRecord, int64, error) {
	if strings.TrimSpace(name) == "" {
		return store.NodeRecord{}, 0, errors.New("node name is required")
	}
	switch toStatus {
	case store.NodeStatusActive, store.NodeStatusPendingUninstall, store.NodeStatusUninstalling:
	default:
		return store.NodeRecord{}, 0, fmt.Errorf("node %q: unsupported status %q", name, toStatus)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	var (
		out     store.NodeRecord
		nextRev int64
	)
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		row := tx.QueryRowContext(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE name = ?`, name)
		existing, err := scanNode(row)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if fallbackInsert == nil {
				return store.ErrNotFound
			}
			ins := *fallbackInsert
			ins.Name = name
			ins.Status = toStatus
			ins.UninstallToken = uninstallToken
			ins.UpdatedAt = now
			if ins.CreatedAt.IsZero() {
				ins.CreatedAt = now
			}
			if err := upsertNodeTx(ctx, tx, ins, now); err != nil {
				return err
			}
			out = ins
		case err != nil:
			return err
		default:
			if len(fromStatuses) > 0 && !slices.Contains(fromStatuses, existing.Status) {
				return fmt.Errorf("%w: node %s is %s", store.ErrConflict, name, existing.Status)
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE nodes
				SET status = ?, uninstall_token = ?, updated_at = ?
				WHERE name = ?
			`, string(toStatus), uninstallToken, formatTime(now), name); err != nil {
				return err
			}
			existing.Status = toStatus
			existing.UninstallToken = uninstallToken
			existing.UpdatedAt = now
			out = existing
		}
		rev, err := bumpClusterRevisionTx(ctx, tx, initCluster, now)
		if err != nil {
			return err
		}
		nextRev = rev
		return nil
	})
	if err != nil {
		return store.NodeRecord{}, 0, err
	}
	return out, nextRev, nil
}

func (s *Store) SyncNodeSSHAndBumpRevision(ctx context.Context, name, target, hostKey string, fallbackInsert *store.NodeRecord, initCluster *store.ClusterRecord, now time.Time) (store.NodeRecord, int64, error) {
	if strings.TrimSpace(name) == "" {
		return store.NodeRecord{}, 0, errors.New("node name is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	var (
		out     store.NodeRecord
		nextRev int64
	)
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		row := tx.QueryRowContext(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE name = ?`, name)
		existing, err := scanNode(row)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if fallbackInsert == nil {
				return store.ErrNotFound
			}
			ins := *fallbackInsert
			ins.Name = name
			ins.Target = target
			ins.HostKey = hostKey
			ins.UpdatedAt = now
			if ins.CreatedAt.IsZero() {
				ins.CreatedAt = now
			}
			if err := upsertNodeTx(ctx, tx, ins, now); err != nil {
				return err
			}
			out = ins
		case err != nil:
			return err
		default:
			if _, err := tx.ExecContext(ctx, `
				UPDATE nodes
				SET target = ?, host_key = ?, updated_at = ?
				WHERE name = ?
			`, target, hostKey, formatTime(now), name); err != nil {
				return err
			}
			existing.Target = target
			existing.HostKey = hostKey
			existing.UpdatedAt = now
			out = existing
		}
		rev, err := bumpClusterRevisionTx(ctx, tx, initCluster, now)
		if err != nil {
			return err
		}
		nextRev = rev
		return nil
	})
	if err != nil {
		return store.NodeRecord{}, 0, err
	}
	return out, nextRev, nil
}

func (s *Store) DeleteNodeAndBumpRevision(ctx context.Context, name string, initCluster *store.ClusterRecord, now time.Time) (int64, error) {
	if strings.TrimSpace(name) == "" {
		return 0, errors.New("node name is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	var nextRev int64
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM nodes WHERE name = ?`, name); err != nil {
			return err
		}
		rev, err := bumpClusterRevisionTx(ctx, tx, initCluster, now)
		if err != nil {
			return err
		}
		nextRev = rev
		return nil
	})
	if err != nil {
		return 0, err
	}
	return nextRev, nil
}

const operationColumns = `id, idempotency_key, kind, target, request_hash, status, boot_id, cluster_revision, app_revision, stages_json, error, created_at, updated_at, finished_at`

func scanOperation(row scanner) (store.Operation, error) {
	var (
		op          store.Operation
		idem        sql.NullString
		statusRaw   string
		stagesRaw   string
		createdRaw  string
		updatedRaw  string
		finishedRaw sql.NullString
	)
	if err := row.Scan(
		&op.ID, &idem, &op.Kind, &op.Target, &op.RequestHash, &statusRaw, &op.BootID, &op.ClusterRevision, &op.AppRevision,
		&stagesRaw, &op.Error, &createdRaw, &updatedRaw, &finishedRaw,
	); err != nil {
		return store.Operation{}, err
	}
	if idem.Valid {
		op.IdempotencyKey = idem.String
	}
	op.Status = store.OperationStatus(statusRaw)
	if stagesRaw != "" {
		if err := json.Unmarshal([]byte(stagesRaw), &op.Stages); err != nil {
			return store.Operation{}, fmt.Errorf("decoding operation stages: %w", err)
		}
	}
	var err error
	if op.CreatedAt, err = parseTime(createdRaw); err != nil {
		return store.Operation{}, err
	}
	if op.UpdatedAt, err = parseTime(updatedRaw); err != nil {
		return store.Operation{}, err
	}
	if op.FinishedAt, err = parseNullTime(finishedRaw); err != nil {
		return store.Operation{}, err
	}
	return op, nil
}

func queryOperationByIdempotencyKeyTx(ctx context.Context, tx *sql.Tx, key string) (store.Operation, bool, error) {
	row := tx.QueryRowContext(ctx, `
		SELECT `+operationColumns+`
		FROM operations
		WHERE idempotency_key = ?
	`, key)
	op, err := scanOperation(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Operation{}, false, nil
	}
	if err != nil {
		return store.Operation{}, false, err
	}
	return op, true, nil
}

func (s *Store) StartOperation(ctx context.Context, params store.StartOperationParams) (store.StartOperationResult, error) {
	if params.ID == "" {
		return store.StartOperationResult{}, errors.New("operation id is required")
	}
	if params.Kind == "" {
		return store.StartOperationResult{}, errors.New("operation kind is required")
	}
	if params.BootID == "" {
		return store.StartOperationResult{}, errors.New("boot_id is required")
	}
	if params.LeaseTTL <= 0 {
		return store.StartOperationResult{}, errors.New("lease TTL must be positive")
	}
	now := params.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	expiresAt := now.Add(params.LeaseTTL)

	var out store.StartOperationResult
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		if params.IdempotencyKey != "" {
			existing, found, err := queryOperationByIdempotencyKeyTx(ctx, tx, params.IdempotencyKey)
			if err != nil {
				return err
			}
			if found {
				if existing.Kind != params.Kind {
					return fmt.Errorf("%w: existing kind %q, requested %q", store.ErrIdempotencyConflict, existing.Kind, params.Kind)
				}
				if existing.Target != params.Target {
					return fmt.Errorf("%w: different target", store.ErrIdempotencyConflict)
				}
				if existing.RequestHash != params.RequestHash {
					return fmt.Errorf("%w: different request payload", store.ErrIdempotencyConflict)
				}
				out = store.StartOperationResult{
					Operation:    existing,
					Deduplicated: true,
				}
				return nil
			}
		}

		var curRev int64
		revErr := tx.QueryRowContext(ctx, `SELECT cluster_revision FROM cluster_state WHERE id = 1`).Scan(&curRev)
		if revErr != nil && !errors.Is(revErr, sql.ErrNoRows) {
			return revErr
		}
		if params.ExpectedRevision != nil && curRev != *params.ExpectedRevision {
			return fmt.Errorf("%w: current revision is %d, expected %d", store.ErrRevisionMismatch, curRev, *params.ExpectedRevision)
		}

		var curAppRev int64
		if params.AppRef != nil {
			var pendingIntentOp string
			intentErr := tx.QueryRowContext(ctx, `
				SELECT operation_id
				FROM app_intents
				WHERE project = ? AND environment = ? AND name = ?
			`, params.AppRef.Project, params.AppRef.Environment, params.AppRef.Name).Scan(&pendingIntentOp)
			if intentErr == nil {
				return fmt.Errorf("%w: incomplete deployment %s must be reconciled first", store.ErrAppRevisionMismatch, pendingIntentOp)
			} else if !errors.Is(intentErr, sql.ErrNoRows) {
				return intentErr
			}
			appRevErr := tx.QueryRowContext(ctx, `
				SELECT app_revision
				FROM apps
				WHERE project = ? AND environment = ? AND name = ?
			`, params.AppRef.Project, params.AppRef.Environment, params.AppRef.Name).Scan(&curAppRev)
			if appRevErr != nil && !errors.Is(appRevErr, sql.ErrNoRows) {
				return appRevErr
			}
			if params.ExpectedAppRevision != nil && curAppRev != *params.ExpectedAppRevision {
				return fmt.Errorf("%w: current app revision is %d, expected %d", store.ErrAppRevisionMismatch, curAppRev, *params.ExpectedAppRevision)
			}
		} else if params.ExpectedAppRevision != nil {
			return errors.New("expected app revision requires an app reference")
		}

		var (
			heldOpID        string
			heldBootID      string
			heldExpRaw      string
			interruptedOpID string
		)
		lockErr := tx.QueryRowContext(ctx, `
			SELECT operation_id, boot_id, expires_at
			FROM operation_lock
			WHERE id = 1
		`).Scan(&heldOpID, &heldBootID, &heldExpRaw)
		switch {
		case lockErr == nil:
			heldExp, err := parseTime(heldExpRaw)
			if err != nil {
				return err
			}
			if heldExp.After(now) {
				return fmt.Errorf("%w by operation %s (expires %s)", store.ErrLockHeld, heldOpID, formatTime(heldExp))
			}
			const expiredMsg = "operation lock lease expired"
			ts := formatTime(now)
			res, err := tx.ExecContext(ctx, `
				UPDATE operations
				SET status = ?, error = ?, updated_at = ?, finished_at = ?
				WHERE id = ? AND status = ?
			`, string(store.OpInterrupted), expiredMsg, ts, ts, heldOpID, string(store.OpRunning))
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil {
				return err
			} else if n > 0 {
				interruptedOpID = heldOpID
				payloadBytes, _ := json.Marshal(map[string]string{
					"status": string(store.OpInterrupted),
					"error":  expiredMsg,
				})
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO operation_events (operation_id, event_type, payload_json, created_at)
					VALUES (?, 'interrupted', ?, ?)
				`, heldOpID, string(payloadBytes), ts); err != nil {
					return err
				}
			}
		case !errors.Is(lockErr, sql.ErrNoRows):
			return lockErr
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO operation_lock (id, operation_id, boot_id, durable, owner_token, acquired_at, expires_at)
			VALUES (1, ?, ?, 0, '', ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				operation_id = excluded.operation_id,
				boot_id = excluded.boot_id,
				durable = 0,
				owner_token = '',
				acquired_at = excluded.acquired_at,
				expires_at = excluded.expires_at
		`, params.ID, params.BootID, formatTime(now), formatTime(expiresAt)); err != nil {
			return err
		}

		var idemVal sql.NullString
		if params.IdempotencyKey != "" {
			idemVal = sql.NullString{String: params.IdempotencyKey, Valid: true}
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO operations (`+operationColumns+`)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', '', ?, ?, NULL)
		`, params.ID, idemVal, params.Kind, params.Target, params.RequestHash, string(store.OpRunning), params.BootID, curRev, curAppRev, formatTime(now), formatTime(now)); err != nil {
			if isUniqueConstraintErr(err) {
				return store.ErrAlreadyExists
			}
			return err
		}

		out = store.StartOperationResult{
			Operation: store.Operation{
				ID:              params.ID,
				IdempotencyKey:  params.IdempotencyKey,
				Kind:            params.Kind,
				Target:          params.Target,
				RequestHash:     params.RequestHash,
				Status:          store.OpRunning,
				BootID:          params.BootID,
				ClusterRevision: curRev,
				AppRevision:     curAppRev,
				CreatedAt:       now,
				UpdatedAt:       now,
			},
			Lock: store.OperationLock{
				OperationID: params.ID,
				BootID:      params.BootID,
				AcquiredAt:  now,
				ExpiresAt:   expiresAt,
			},
			InterruptedOperationID: interruptedOpID,
		}
		return nil
	})
	if err != nil {
		return store.StartOperationResult{}, err
	}
	return out, nil
}

func (s *Store) RenewOperationLock(ctx context.Context, opID, bootID string, now time.Time, leaseTTL time.Duration) (store.OperationLock, error) {
	if leaseTTL <= 0 {
		return store.OperationLock{}, errors.New("lease TTL must be positive")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	newExp := now.Add(leaseTTL)
	var lock store.OperationLock
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var (
			curOpID    string
			curBoot    string
			durableInt int
			acqRaw     string
			expRaw     string
		)
		err := tx.QueryRowContext(ctx, `
			SELECT operation_id, boot_id, durable, acquired_at, expires_at
			FROM operation_lock
			WHERE id = 1
		`).Scan(&curOpID, &curBoot, &durableInt, &acqRaw, &expRaw)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrLockNotOwned
		}
		if err != nil {
			return err
		}
		curExp, err := parseTime(expRaw)
		if err != nil {
			return err
		}
		if durableInt != 0 || curOpID != opID || curBoot != bootID || !curExp.After(now) {
			return store.ErrLockNotOwned
		}
		if newExp.After(curExp) {
			if _, err := tx.ExecContext(ctx, `
				UPDATE operation_lock
				SET expires_at = ?
				WHERE id = 1 AND operation_id = ? AND boot_id = ? AND durable = 0
			`, formatTime(newExp), opID, bootID); err != nil {
				return err
			}
		} else {
			newExp = curExp
		}
		acq, err := parseTime(acqRaw)
		if err != nil {
			return err
		}
		lock = store.OperationLock{
			OperationID: curOpID,
			BootID:      curBoot,
			AcquiredAt:  acq,
			ExpiresAt:   newExp,
		}
		return nil
	})
	if err != nil {
		return store.OperationLock{}, err
	}
	return lock, nil
}

func (s *Store) ReleaseOperationLock(ctx context.Context, opID, bootID string) error {
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			DELETE FROM operation_lock
			WHERE id = 1 AND operation_id = ? AND boot_id = ? AND durable = 0
		`, opID, bootID)
		return err
	})
}

func (s *Store) AcquireDurableLock(ctx context.Context, opID, kind, bootID, ownerToken string, now time.Time, leaseTTL time.Duration) (store.OperationLock, string, error) {
	if opID == "" {
		return store.OperationLock{}, "", errors.New("operation id is required")
	}
	if kind == "" {
		return store.OperationLock{}, "", errors.New("operation kind is required")
	}
	if bootID == "" {
		return store.OperationLock{}, "", errors.New("boot_id is required")
	}
	if ownerToken == "" {
		return store.OperationLock{}, "", errors.New("owner token is required")
	}
	if leaseTTL <= 0 {
		return store.OperationLock{}, "", errors.New("lease TTL must be positive")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	expiresAt := now.Add(leaseTTL)
	var (
		lock            store.OperationLock
		interruptedOpID string
	)
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var (
			heldOpID   string
			heldExpRaw string
		)
		lockErr := tx.QueryRowContext(ctx, `
			SELECT operation_id, expires_at
			FROM operation_lock
			WHERE id = 1
		`).Scan(&heldOpID, &heldExpRaw)
		switch {
		case lockErr == nil:
			heldExp, err := parseTime(heldExpRaw)
			if err != nil {
				return err
			}
			if heldExp.After(now) {
				return fmt.Errorf("%w by operation %s (expires %s)", store.ErrLockHeld, heldOpID, formatTime(heldExp))
			}
			const expiredMsg = "operation lock lease expired"
			ts := formatTime(now)
			res, err := tx.ExecContext(ctx, `
				UPDATE operations
				SET status = ?, error = ?, updated_at = ?, finished_at = ?
				WHERE id = ? AND status = ?
			`, string(store.OpInterrupted), expiredMsg, ts, ts, heldOpID, string(store.OpRunning))
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil {
				return err
			} else if n > 0 {
				interruptedOpID = heldOpID
				payloadBytes, _ := json.Marshal(map[string]string{
					"status": string(store.OpInterrupted),
					"error":  expiredMsg,
				})
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO operation_events (operation_id, event_type, payload_json, created_at)
					VALUES (?, 'interrupted', ?, ?)
				`, heldOpID, string(payloadBytes), ts); err != nil {
					return err
				}
			}
		case !errors.Is(lockErr, sql.ErrNoRows):
			return lockErr
		}

		var curRev int64
		if revErr := tx.QueryRowContext(ctx, `SELECT cluster_revision FROM cluster_state WHERE id = 1`).Scan(&curRev); revErr != nil && !errors.Is(revErr, sql.ErrNoRows) {
			return revErr
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO operation_lock (id, operation_id, boot_id, durable, owner_token, acquired_at, expires_at)
			VALUES (1, ?, ?, 1, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				operation_id = excluded.operation_id,
				boot_id = excluded.boot_id,
				durable = 1,
				owner_token = excluded.owner_token,
				acquired_at = excluded.acquired_at,
				expires_at = excluded.expires_at
		`, opID, bootID, ownerToken, formatTime(now), formatTime(expiresAt)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO operations (`+operationColumns+`)
			VALUES (?, NULL, ?, '', '', ?, ?, ?, 0, '[]', '', ?, ?, NULL)
		`, opID, kind, string(store.OpRunning), bootID, curRev, formatTime(now), formatTime(now)); err != nil {
			if isUniqueConstraintErr(err) {
				return store.ErrAlreadyExists
			}
			return err
		}
		lock = store.OperationLock{
			OperationID: opID,
			BootID:      bootID,
			Durable:     true,
			OwnerToken:  ownerToken,
			AcquiredAt:  now,
			ExpiresAt:   expiresAt,
		}
		return nil
	})
	if err != nil {
		return store.OperationLock{}, "", err
	}
	return lock, interruptedOpID, nil
}

func (s *Store) RenewDurableLock(ctx context.Context, opID, ownerToken string, now time.Time, leaseTTL time.Duration) (store.OperationLock, error) {
	if leaseTTL <= 0 {
		return store.OperationLock{}, errors.New("lease TTL must be positive")
	}
	if opID == "" || ownerToken == "" {
		return store.OperationLock{}, store.ErrLockNotOwned
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	newExp := now.Add(leaseTTL)
	var lock store.OperationLock
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var (
			curOpID    string
			curBoot    string
			durableInt int
			curToken   string
			acqRaw     string
			expRaw     string
		)
		err := tx.QueryRowContext(ctx, `
			SELECT operation_id, boot_id, durable, owner_token, acquired_at, expires_at
			FROM operation_lock
			WHERE id = 1
		`).Scan(&curOpID, &curBoot, &durableInt, &curToken, &acqRaw, &expRaw)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrLockNotOwned
		}
		if err != nil {
			return err
		}
		curExp, err := parseTime(expRaw)
		if err != nil {
			return err
		}
		if durableInt != 1 || curOpID != opID || subtle.ConstantTimeCompare([]byte(curToken), []byte(ownerToken)) != 1 || !curExp.After(now) {
			return store.ErrLockNotOwned
		}
		if newExp.After(curExp) {
			if _, err := tx.ExecContext(ctx, `
				UPDATE operation_lock
				SET expires_at = ?
				WHERE id = 1 AND operation_id = ? AND durable = 1
			`, formatTime(newExp), opID); err != nil {
				return err
			}
		} else {
			newExp = curExp
		}
		acq, err := parseTime(acqRaw)
		if err != nil {
			return err
		}
		lock = store.OperationLock{
			OperationID: curOpID,
			BootID:      curBoot,
			Durable:     true,
			OwnerToken:  curToken,
			AcquiredAt:  acq,
			ExpiresAt:   newExp,
		}
		return nil
	})
	if err != nil {
		return store.OperationLock{}, err
	}
	return lock, nil
}

func (s *Store) VerifyDurableLock(ctx context.Context, opID, ownerToken string, now time.Time) (store.OperationLock, error) {
	if opID == "" || ownerToken == "" {
		return store.OperationLock{}, store.ErrLockNotOwned
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	var (
		lock       store.OperationLock
		durableInt int
		acqRaw     string
		expRaw     string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT operation_id, boot_id, durable, owner_token, acquired_at, expires_at
		FROM operation_lock
		WHERE id = 1
	`).Scan(&lock.OperationID, &lock.BootID, &durableInt, &lock.OwnerToken, &acqRaw, &expRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return store.OperationLock{}, store.ErrLockNotOwned
	}
	if err != nil {
		return store.OperationLock{}, err
	}
	if lock.AcquiredAt, err = parseTime(acqRaw); err != nil {
		return store.OperationLock{}, err
	}
	if lock.ExpiresAt, err = parseTime(expRaw); err != nil {
		return store.OperationLock{}, err
	}
	lock.Durable = durableInt != 0
	if !lock.Durable || lock.OperationID != opID || subtle.ConstantTimeCompare([]byte(lock.OwnerToken), []byte(ownerToken)) != 1 || !lock.ExpiresAt.After(now) {
		return store.OperationLock{}, store.ErrLockNotOwned
	}
	return lock, nil
}

func (s *Store) FinishDurableLock(ctx context.Context, opID, ownerToken string, status store.OperationStatus, opErr string, now time.Time) error {
	if !status.Terminal() {
		return fmt.Errorf("status %q is not terminal", status)
	}
	if opID == "" || ownerToken == "" {
		return store.ErrLockNotOwned
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	ts := formatTime(now)
	payloadBytes, _ := json.Marshal(map[string]any{
		"status": string(status),
		"error":  opErr,
	})
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var (
			curOpID    string
			durableInt int
			curToken   string
		)
		err := tx.QueryRowContext(ctx, `
			SELECT operation_id, durable, owner_token
			FROM operation_lock
			WHERE id = 1
		`).Scan(&curOpID, &durableInt, &curToken)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrLockNotOwned
		}
		if err != nil {
			return err
		}
		if durableInt != 1 || curOpID != opID || subtle.ConstantTimeCompare([]byte(curToken), []byte(ownerToken)) != 1 {
			return store.ErrLockNotOwned
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM operation_lock
			WHERE id = 1 AND operation_id = ? AND durable = 1
		`, opID); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE operations
			SET status = ?, error = ?, updated_at = ?, finished_at = ?
			WHERE id = ? AND status = ?
		`, string(status), opErr, ts, ts, opID, string(store.OpRunning))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n > 0 {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO operation_events (operation_id, event_type, payload_json, created_at)
				VALUES (?, ?, ?, ?)
			`, opID, terminalEventType(status), string(payloadBytes), ts); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) GetOperationLock(ctx context.Context) (store.OperationLock, error) {
	var (
		lock       store.OperationLock
		durableInt int
		acqRaw     string
		expRaw     string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT operation_id, boot_id, durable, owner_token, acquired_at, expires_at
		FROM operation_lock
		WHERE id = 1
	`).Scan(&lock.OperationID, &lock.BootID, &durableInt, &lock.OwnerToken, &acqRaw, &expRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return store.OperationLock{}, store.ErrNotFound
	}
	if err != nil {
		return store.OperationLock{}, err
	}
	lock.Durable = durableInt != 0
	if lock.AcquiredAt, err = parseTime(acqRaw); err != nil {
		return store.OperationLock{}, err
	}
	if lock.ExpiresAt, err = parseTime(expRaw); err != nil {
		return store.OperationLock{}, err
	}
	return lock, nil
}

func (s *Store) GetOperation(ctx context.Context, id string) (store.Operation, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+operationColumns+`
		FROM operations
		WHERE id = ?
	`, id)
	op, err := scanOperation(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Operation{}, store.ErrNotFound
	}
	return op, err
}

func (s *Store) GetOperationByIdempotencyKey(ctx context.Context, key string) (store.Operation, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+operationColumns+`
		FROM operations
		WHERE idempotency_key = ?
	`, key)
	op, err := scanOperation(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Operation{}, store.ErrNotFound
	}
	return op, err
}

func (s *Store) ListOperations(ctx context.Context, limit int) ([]store.Operation, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+operationColumns+`
		FROM operations
		ORDER BY created_at DESC, id ASC
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.Operation
	for rows.Next() {
		op, err := scanOperation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, op)
	}
	return out, rows.Err()
}

func (s *Store) UpdateOperationStages(ctx context.Context, id string, stages []store.OperationStage, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if stages == nil {
		stages = []store.OperationStage{}
	}
	raw, err := json.Marshal(stages)
	if err != nil {
		return fmt.Errorf("encoding operation stages: %w", err)
	}
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			UPDATE operations
			SET stages_json = ?, updated_at = ?
			WHERE id = ? AND status = ?
		`, string(raw), formatTime(now), id, string(store.OpRunning))
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			var curStatus string
			if err := tx.QueryRowContext(ctx, `SELECT status FROM operations WHERE id = ?`, id).Scan(&curStatus); errors.Is(err, sql.ErrNoRows) {
				return store.ErrNotFound
			} else if err != nil {
				return err
			}
			return store.ErrOperationNotRunning
		}
		return nil
	})
}

func terminalEventType(status store.OperationStatus) string {
	switch status {
	case store.OpSucceeded:
		return "done"
	case store.OpInterrupted:
		return "interrupted"
	default:
		return "error"
	}
}

func (s *Store) FinishOperation(ctx context.Context, id, bootID string, status store.OperationStatus, opErr string, stages []store.OperationStage, now time.Time) error {
	if !status.Terminal() {
		return fmt.Errorf("status %q is not terminal", status)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var stagesRaw string
	if stages != nil {
		b, err := json.Marshal(stages)
		if err != nil {
			return fmt.Errorf("encoding operation stages: %w", err)
		}
		stagesRaw = string(b)
	}
	ts := formatTime(now)
	payloadBytes, _ := json.Marshal(map[string]any{
		"status": string(status),
		"error":  opErr,
	})
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var durableInt int
		if derr := tx.QueryRowContext(ctx, `
			SELECT durable
			FROM operation_lock
			WHERE id = 1 AND operation_id = ?
		`, id).Scan(&durableInt); derr == nil && durableInt != 0 {
			return store.ErrLockNotOwned
		} else if derr != nil && !errors.Is(derr, sql.ErrNoRows) {
			return derr
		}
		var res sql.Result
		var err error
		switch {
		case stages != nil && bootID != "":
			res, err = tx.ExecContext(ctx, `
				UPDATE operations
				SET status = ?, error = ?, stages_json = ?, updated_at = ?, finished_at = ?
				WHERE id = ? AND status = ? AND boot_id = ?
			`, string(status), opErr, stagesRaw, ts, ts, id, string(store.OpRunning), bootID)
		case stages != nil:
			res, err = tx.ExecContext(ctx, `
				UPDATE operations
				SET status = ?, error = ?, stages_json = ?, updated_at = ?, finished_at = ?
				WHERE id = ? AND status = ?
			`, string(status), opErr, stagesRaw, ts, ts, id, string(store.OpRunning))
		case bootID != "":
			res, err = tx.ExecContext(ctx, `
				UPDATE operations
				SET status = ?, error = ?, updated_at = ?, finished_at = ?
				WHERE id = ? AND status = ? AND boot_id = ?
			`, string(status), opErr, ts, ts, id, string(store.OpRunning), bootID)
		default:
			res, err = tx.ExecContext(ctx, `
				UPDATE operations
				SET status = ?, error = ?, updated_at = ?, finished_at = ?
				WHERE id = ? AND status = ?
			`, string(status), opErr, ts, ts, id, string(store.OpRunning))
		}
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			var curStatus string
			if err := tx.QueryRowContext(ctx, `SELECT status FROM operations WHERE id = ?`, id).Scan(&curStatus); errors.Is(err, sql.ErrNoRows) {
				return store.ErrNotFound
			} else if err != nil {
				return err
			}
			return store.ErrOperationNotRunning
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO operation_events (operation_id, event_type, payload_json, created_at)
			VALUES (?, ?, ?, ?)
		`, id, terminalEventType(status), string(payloadBytes), ts); err != nil {
			return err
		}
		if bootID != "" {
			if _, err := tx.ExecContext(ctx, `
				DELETE FROM operation_lock
				WHERE id = 1 AND operation_id = ? AND boot_id = ? AND durable = 0
			`, id, bootID); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) AppendOperationEvent(ctx context.Context, ev store.OperationEvent) (store.OperationEvent, error) {
	if ev.OperationID == "" {
		return store.OperationEvent{}, errors.New("operation_id is required")
	}
	if ev.Type == "" {
		return store.OperationEvent{}, errors.New("event type is required")
	}
	now := ev.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	payload := ev.PayloadJSON
	if payload == "" {
		payload = "{}"
	}
	var seq int64
	if err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO operation_events (operation_id, event_type, payload_json, created_at)
			VALUES (?, ?, ?, ?)
		`, ev.OperationID, ev.Type, payload, formatTime(now))
		if err != nil {
			if isForeignKeyErr(err) {
				return store.ErrNotFound
			}
			return err
		}
		seq, err = res.LastInsertId()
		return err
	}); err != nil {
		return store.OperationEvent{}, err
	}
	ev.Seq = seq
	ev.PayloadJSON = payload
	ev.CreatedAt = now.UTC()
	return ev, nil
}

func scanOperationEventRows(rows *sql.Rows) ([]store.OperationEvent, error) {
	var out []store.OperationEvent
	for rows.Next() {
		var (
			ev         store.OperationEvent
			createdRaw string
		)
		if err := rows.Scan(&ev.Seq, &ev.OperationID, &ev.Type, &ev.PayloadJSON, &createdRaw); err != nil {
			return nil, err
		}
		var err error
		if ev.CreatedAt, err = parseTime(createdRaw); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (s *Store) ListOperationEvents(ctx context.Context, opID string, afterSeq int64) ([]store.OperationEvent, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, operation_id, event_type, payload_json, created_at
		FROM operation_events
		WHERE operation_id = ? AND id > ?
		ORDER BY id ASC
	`, opID, afterSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOperationEventRows(rows)
}

func (s *Store) ListOperationEventsPage(ctx context.Context, opID string, afterSeq int64, limit int) ([]store.OperationEvent, error) {
	if limit <= 0 {
		limit = 128
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, operation_id, event_type, payload_json, created_at
		FROM operation_events
		WHERE operation_id = ? AND id > ?
		ORDER BY id ASC
		LIMIT ?
	`, opID, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOperationEventRows(rows)
}

func (s *Store) ListRecentOperationEvents(ctx context.Context, opID, eventType string, limit int) ([]store.OperationEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if eventType == "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, operation_id, event_type, payload_json, created_at
			FROM operation_events
			WHERE operation_id = ?
			ORDER BY id DESC
			LIMIT ?
		`, opID, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, operation_id, event_type, payload_json, created_at
			FROM operation_events
			WHERE operation_id = ? AND event_type = ?
			ORDER BY id DESC
			LIMIT ?
		`, opID, eventType, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out, err := scanOperationEventRows(rows)
	if err != nil {
		return nil, err
	}
	slices.Reverse(out)
	return out, nil
}

func (s *Store) PruneOperationBuildLogs(ctx context.Context, maxTotalBytes int64, keepRecentOps int) error {
	if maxTotalBytes < 0 {
		maxTotalBytes = 0
	}
	if keepRecentOps < 0 {
		keepRecentOps = 0
	}
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT o.id, COALESCE(SUM(LENGTH(CAST(e.payload_json AS BLOB))), 0) AS bytes
			FROM operations o
			JOIN operation_events e ON e.operation_id = o.id AND e.event_type = 'build_log'
			WHERE o.status != ?
			GROUP BY o.id
			ORDER BY COALESCE(o.finished_at, o.updated_at) DESC, o.id DESC
		`, string(store.OpRunning))
		if err != nil {
			return err
		}
		type opBytes struct {
			id    string
			bytes int64
		}
		var ops []opBytes
		for rows.Next() {
			var item opBytes
			if err := rows.Scan(&item.id, &item.bytes); err != nil {
				_ = rows.Close()
				return err
			}
			ops = append(ops, item)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}

		var (
			totalBytes  int64
			kept        int
			pruningRest bool
			pruneIDs    []string
		)
		for _, item := range ops {
			overCount := keepRecentOps > 0 && kept >= keepRecentOps
			overBytes := maxTotalBytes > 0 && totalBytes+item.bytes > maxTotalBytes
			if pruningRest || overCount || overBytes {
				pruningRest = true
				pruneIDs = append(pruneIDs, item.id)
				continue
			}
			totalBytes += item.bytes
			kept++
		}
		for _, id := range pruneIDs {
			if _, err := tx.ExecContext(ctx, `
				DELETE FROM operation_events
				WHERE operation_id = ? AND event_type = 'build_log'
			`, id); err != nil {
				return err
			}
		}

		maxCompletedOps := 500
		if keepRecentOps > 0 && keepRecentOps*10 > maxCompletedOps {
			maxCompletedOps = keepRecentOps * 10
		}
		_, err = tx.ExecContext(ctx, `
			DELETE FROM operations
			WHERE status != ? AND id NOT IN (
				SELECT id FROM operations
				WHERE status != ?
				ORDER BY COALESCE(finished_at, updated_at) DESC, id DESC
				LIMIT ?
			)
		`, string(store.OpRunning), string(store.OpRunning), maxCompletedOps)
		return err
	})
}

func (s *Store) RecoverInterruptedOperations(ctx context.Context, newBootID string, now time.Time) (int, error) {
	if newBootID == "" {
		return 0, errors.New("new boot_id is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	ts := formatTime(now)
	const interruptMsg = "server restarted while operation was running"
	payloadBytes, _ := json.Marshal(map[string]string{
		"status": string(store.OpInterrupted),
		"error":  interruptMsg,
	})
	var count int
	err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var preserveDurableOpID string
		var expiredDurableOpID string
		var (
			heldOpID   string
			durableInt int
			heldExpRaw string
		)
		lockErr := tx.QueryRowContext(ctx, `
			SELECT operation_id, durable, expires_at
			FROM operation_lock
			WHERE id = 1
		`).Scan(&heldOpID, &durableInt, &heldExpRaw)
		switch {
		case lockErr == nil:
			if durableInt == 1 {
				heldExp, err := parseTime(heldExpRaw)
				if err != nil {
					return err
				}
				if heldExp.After(now) {
					preserveDurableOpID = heldOpID
				} else {
					expiredDurableOpID = heldOpID
				}
			}
		case !errors.Is(lockErr, sql.ErrNoRows):
			return lockErr
		}

		rows, err := tx.QueryContext(ctx, `
			SELECT id FROM operations
			WHERE status = ? AND boot_id != ?
		`, string(store.OpRunning), newBootID)
		if err != nil {
			return err
		}
		var staleIDs []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return err
			}
			if id == preserveDurableOpID {
				continue
			}
			staleIDs = append(staleIDs, id)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if expiredDurableOpID != "" && !slices.Contains(staleIDs, expiredDurableOpID) {
			staleIDs = append(staleIDs, expiredDurableOpID)
		}
		for _, id := range staleIDs {
			res, err := tx.ExecContext(ctx, `
				UPDATE operations
				SET status = ?, error = ?, updated_at = ?, finished_at = ?
				WHERE id = ? AND status = ?
			`, string(store.OpInterrupted), interruptMsg, ts, ts, id, string(store.OpRunning))
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n == 0 {
				continue
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO operation_events (operation_id, event_type, payload_json, created_at)
				VALUES (?, 'interrupted', ?, ?)
			`, id, string(payloadBytes), ts); err != nil {
				return err
			}
			count++
		}
		if preserveDurableOpID == "" {
			if _, err := tx.ExecContext(ctx, `
				DELETE FROM operation_lock
				WHERE id = 1 AND (boot_id != ? OR durable = 1)
			`, newBootID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}
