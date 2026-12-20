package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/store"
)

func validateAppRecord(rec store.AppRecord) error {
	if err := model.CheckName(rec.Ref.Project); err != nil {
		return fmt.Errorf("app project: %w", err)
	}
	if err := model.CheckName(rec.Ref.Environment); err != nil {
		return fmt.Errorf("app environment: %w", err)
	}
	if err := model.CheckName(rec.Ref.Name); err != nil {
		return fmt.Errorf("app name: %w", err)
	}
	if !rec.Source.Valid() {
		return fmt.Errorf("app %s: unsupported source %q", rec.Ref, rec.Source)
	}
	return nil
}

func scanApp(row scanner) (store.AppRecord, error) {
	var (
		rec        store.AppRecord
		specRaw    string
		hashesRaw  string
		sourceRaw  string
		createdRaw string
		updatedRaw string
	)
	if err := row.Scan(
		&rec.Ref.Project, &rec.Ref.Environment, &rec.Ref.Name,
		&specRaw, &hashesRaw, &sourceRaw, &rec.Revision,
		&createdRaw, &updatedRaw,
	); err != nil {
		return store.AppRecord{}, err
	}
	if err := json.Unmarshal([]byte(specRaw), &rec.Spec); err != nil {
		return store.AppRecord{}, fmt.Errorf("decoding app spec: %w", err)
	}
	if hashesRaw != "" && hashesRaw != "{}" {
		if err := json.Unmarshal([]byte(hashesRaw), &rec.SecretHashes); err != nil {
			return store.AppRecord{}, fmt.Errorf("decoding app secret hashes: %w", err)
		}
	}
	rec.Source = model.AppSource(sourceRaw)
	var err error
	if rec.CreatedAt, err = parseTime(createdRaw); err != nil {
		return store.AppRecord{}, err
	}
	if rec.UpdatedAt, err = parseTime(updatedRaw); err != nil {
		return store.AppRecord{}, err
	}
	return rec, nil
}

func (s *Store) GetApp(ctx context.Context, ref model.AppRef) (store.AppRecord, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT project, environment, name, spec_json, secret_hashes_json, source, app_revision, created_at, updated_at
		FROM apps
		WHERE project = ? AND environment = ? AND name = ?
	`, ref.Project, ref.Environment, ref.Name)
	rec, err := scanApp(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.AppRecord{}, store.ErrNotFound
	}
	return rec, err
}

func (s *Store) ListApps(ctx context.Context) ([]store.AppRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT project, environment, name, spec_json, secret_hashes_json, source, app_revision, created_at, updated_at
		FROM apps
		ORDER BY project ASC, environment ASC, name ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.AppRecord
	for rows.Next() {
		rec, err := scanApp(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (s *Store) PutApp(ctx context.Context, rec store.AppRecord, expectedRevision int64) (store.AppRecord, error) {
	if expectedRevision < 0 {
		return store.AppRecord{}, fmt.Errorf("%w: expected app revision %d cannot be negative", store.ErrAppRevisionMismatch, expectedRevision)
	}
	if err := validateAppRecord(rec); err != nil {
		return store.AppRecord{}, err
	}
	spec := rec.Spec.Normalize()
	spec.Project = rec.Ref.Project
	spec.Environment = rec.Ref.Environment
	spec.Name = rec.Ref.Name

	specBytes, err := json.Marshal(spec)
	if err != nil {
		return store.AppRecord{}, fmt.Errorf("encoding app spec: %w", err)
	}
	hashes := rec.SecretHashes
	if hashes == nil {
		hashes = map[string]string{}
	}
	hashesBytes, err := json.Marshal(hashes)
	if err != nil {
		return store.AppRecord{}, fmt.Errorf("encoding app secret hashes: %w", err)
	}
	now := rec.UpdatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	created := rec.CreatedAt
	if created.IsZero() {
		created = now
	}
	created = created.UTC()

	var (
		nextRev   int64
		createdAt time.Time
	)
	if err := s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var (
			curRev     int64
			curCreated string
		)
		err := tx.QueryRowContext(ctx, `
			SELECT app_revision, created_at
			FROM apps
			WHERE project = ? AND environment = ? AND name = ?
		`, rec.Ref.Project, rec.Ref.Environment, rec.Ref.Name).Scan(&curRev, &curCreated)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if expectedRevision != 0 {
				return fmt.Errorf("%w: current app revision is 0, expected %d", store.ErrAppRevisionMismatch, expectedRevision)
			}
			var lastRev int64
			if rerr := tx.QueryRowContext(ctx, `
				SELECT last_revision
				FROM app_revisions
				WHERE project = ? AND environment = ? AND name = ?
			`, rec.Ref.Project, rec.Ref.Environment, rec.Ref.Name).Scan(&lastRev); rerr != nil && !errors.Is(rerr, sql.ErrNoRows) {
				return rerr
			}
			nextRev = lastRev + 1
			createdAt = created
			if _, err = tx.ExecContext(ctx, `
				INSERT INTO apps (project, environment, name, spec_json, secret_hashes_json, source, app_revision, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			`, rec.Ref.Project, rec.Ref.Environment, rec.Ref.Name, string(specBytes), string(hashesBytes), string(rec.Source), nextRev, formatTime(createdAt), formatTime(now)); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `
				INSERT INTO app_revisions (project, environment, name, last_revision)
				VALUES (?, ?, ?, ?)
				ON CONFLICT(project, environment, name) DO UPDATE SET last_revision = MAX(last_revision, excluded.last_revision)
			`, rec.Ref.Project, rec.Ref.Environment, rec.Ref.Name, nextRev)
			return err
		case err != nil:
			return err
		default:
			if curRev != expectedRevision {
				return fmt.Errorf("%w: current app revision is %d, expected %d", store.ErrAppRevisionMismatch, curRev, expectedRevision)
			}
			parsedCreated, perr := parseTime(curCreated)
			if perr != nil {
				return perr
			}
			createdAt = parsedCreated
			nextRev = curRev + 1
			if _, err = tx.ExecContext(ctx, `
				UPDATE apps
				SET spec_json = ?, secret_hashes_json = ?, source = ?, app_revision = ?, updated_at = ?
				WHERE project = ? AND environment = ? AND name = ? AND app_revision = ?
			`, string(specBytes), string(hashesBytes), string(rec.Source), nextRev, formatTime(now), rec.Ref.Project, rec.Ref.Environment, rec.Ref.Name, curRev); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `
				INSERT INTO app_revisions (project, environment, name, last_revision)
				VALUES (?, ?, ?, ?)
				ON CONFLICT(project, environment, name) DO UPDATE SET last_revision = MAX(last_revision, excluded.last_revision)
			`, rec.Ref.Project, rec.Ref.Environment, rec.Ref.Name, nextRev)
			return err
		}
	}); err != nil {
		return store.AppRecord{}, err
	}

	out := rec
	out.Spec = spec
	if len(rec.SecretHashes) > 0 {
		out.SecretHashes = maps.Clone(rec.SecretHashes)
	} else {
		out.SecretHashes = nil
	}
	out.Revision = nextRev
	out.CreatedAt = createdAt
	out.UpdatedAt = now
	return out, nil
}

func (s *Store) DeleteApp(ctx context.Context, ref model.AppRef, expectedRevision int64) error {
	if expectedRevision < 0 {
		return fmt.Errorf("%w: expected app revision %d cannot be negative", store.ErrAppRevisionMismatch, expectedRevision)
	}
	return s.withImmediateTx(ctx, func(tx *sql.Tx) error {
		var curRev int64
		err := tx.QueryRowContext(ctx, `
			SELECT app_revision
			FROM apps
			WHERE project = ? AND environment = ? AND name = ?
		`, ref.Project, ref.Environment, ref.Name).Scan(&curRev)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return err
		}
		if curRev != expectedRevision {
			return fmt.Errorf("%w: current app revision is %d, expected %d", store.ErrAppRevisionMismatch, curRev, expectedRevision)
		}
		if _, err = tx.ExecContext(ctx, `
			INSERT INTO app_revisions (project, environment, name, last_revision)
			VALUES (?, ?, ?, ?)
			ON CONFLICT(project, environment, name) DO UPDATE SET last_revision = MAX(last_revision, excluded.last_revision)
		`, ref.Project, ref.Environment, ref.Name, curRev); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			DELETE FROM apps
			WHERE project = ? AND environment = ? AND name = ? AND app_revision = ?
		`, ref.Project, ref.Environment, ref.Name, curRev)
		return err
	})
}
