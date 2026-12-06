package featureflags

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

const Schema = `CREATE TABLE project_feature_flags (
	project_id TEXT PRIMARY KEY REFERENCES projects(id) ON DELETE CASCADE,
	definition TEXT NOT NULL,
	revision BIGINT NOT NULL CHECK (revision BETWEEN 0 AND 9223372036854775807)
)`

const (
	maxFlagsPerProject = 64
	maxDefinitionBytes = 64 * 1024
)

var (
	ErrNotFound = errors.New("project or feature flag not found")
	ErrLimit    = errors.New("feature flag project limit exceeded")
)

// List reads the latest snapshot directly from the control database.
func (*Store) List(ctx context.Context, db *sql.DB, project string) ([]Flag, error) {
	_, flags, err := loadSnapshot(ctx, db, project)
	return flags, err
}

func loadSnapshot(ctx context.Context, db *sql.DB, project string) (int64, []Flag, error) {
	var revision int64
	var definition string
	err := db.QueryRowContext(ctx, `SELECT revision, definition FROM project_feature_flags WHERE project_id=$1`, project).Scan(&revision, &definition)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, []Flag{}, nil
	}
	if err != nil {
		return 0, nil, err
	}
	flags, err := decodeSnapshot(definition)
	return revision, flags, err
}

// Update replaces a flag or deletes it when flag is nil. Hosted callers must
// supply the project lock used by deletion; it runs in the same transaction.
// SQLite callers pass nil so the snapshot write acquires the write lock before
// any transaction reads.
func (s *Store) Update(ctx context.Context, db *sql.DB, project, key string, flag *Flag, lockHostedProject func(context.Context, *sql.Tx, string) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if lockHostedProject != nil {
		if err := lockHostedProject(ctx, tx, project); err != nil {
			return err
		}
	}
	if err := s.update(ctx, tx, project, key, flag); err != nil {
		return err
	}
	return tx.Commit()
}

func (*Store) update(ctx context.Context, tx *sql.Tx, project, key string, flag *Flag) error {
	if flag != nil {
		if flag.Key != key {
			return errors.New("feature flag key does not match update key")
		}
		if err := Validate(*flag); err != nil {
			return err
		}
	}

	// Acquire the snapshot row before reading it. Concurrent writes merge
	// against the row returned after the previous writer commits.
	var definition string
	err := tx.QueryRowContext(ctx, `INSERT INTO project_feature_flags (project_id, definition, revision)
		SELECT p.id, '[]', 0 FROM projects p
		WHERE p.id=$1
		AND NOT EXISTS (SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
		AND NOT EXISTS (SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=p.tenant_id)
		ON CONFLICT (project_id) DO UPDATE SET definition=project_feature_flags.definition
		RETURNING definition`, project).Scan(&definition)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	flags, err := decodeSnapshot(definition)
	if err != nil {
		return err
	}
	i, found := slices.BinarySearchFunc(flags, key, func(flag Flag, key string) int {
		return strings.Compare(flag.Key, key)
	})
	switch {
	case flag == nil:
		if !found {
			return ErrNotFound
		}
		flags = slices.Delete(flags, i, i+1)
	case found:
		flags[i] = *flag
	default:
		if len(flags) >= maxFlagsPerProject {
			return ErrLimit
		}
		flags = slices.Insert(flags, i, *flag)
	}

	encoded, err := json.Marshal(flags)
	if err != nil {
		return err
	}
	if len(encoded) > maxDefinitionBytes {
		return ErrLimit
	}
	_, err = tx.ExecContext(ctx, `UPDATE project_feature_flags
		SET definition=$1, revision=revision+1 WHERE project_id=$2`, string(encoded), project)
	return err
}

func decodeSnapshot(definition string) ([]Flag, error) {
	var flags []Flag
	decoder := json.NewDecoder(strings.NewReader(definition))
	decoder.UseNumber()
	if err := decoder.Decode(&flags); err != nil {
		return nil, err
	}
	return flags, nil
}
