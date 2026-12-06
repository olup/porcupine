package control

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"

	eventapi "github.com/olup/porcupine/internal/event"
)

// ValidateLocalDatabasePaths checks that the operational databases use separate
// files, without overlapping their SQLite auxiliary files or locks.
func ValidateLocalDatabasePaths(journal, control string) error {
	if journal == ":memory:" || control == ":memory:" {
		if journal != control {
			return errors.New("local control and journal must both be persistent or both in memory")
		}
		return nil
	}
	first, err := filepath.Abs(journal)
	if err != nil {
		return err
	}
	second, err := filepath.Abs(control)
	if err != nil {
		return err
	}
	if first == second {
		return errors.New("control and ingestion journal require distinct SQLite files")
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal", ".writer.lock", ".projection.lock"} {
		if first+suffix == second || second+suffix == first {
			return errors.New("control and ingestion journal must not overlap SQLite auxiliary files")
		}
	}
	left, leftErr := os.Stat(first)
	right, rightErr := os.Stat(second)
	if leftErr == nil && rightErr == nil && os.SameFile(left, right) {
		return errors.New("control and ingestion journal refer to the same SQLite file")
	}
	return nil
}

// BindLocalJournal pairs the initialized local control and journal by source ID.
// A subsequent open must use the same pair.
func BindLocalJournal(ctx context.Context, journalDB, controlDB *sql.DB) error {
	var source string
	if err := controlDB.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key='local_control_source_id'`).Scan(&source); err != nil || source == "" {
		return errors.New("local control identity unavailable")
	}
	var journal string
	err := journalDB.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key='journal_source_id'`).Scan(&journal)
	if errors.Is(err, sql.ErrNoRows) {
		journal = eventapi.NewID()
		if _, err := journalDB.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES('journal_source_id',$1)`, journal); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if _, err := controlDB.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES('local_journal_source_id',$1) ON CONFLICT(key) DO NOTHING`, journal); err != nil {
		return err
	}
	var paired string
	if err := controlDB.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key='local_journal_source_id'`).Scan(&paired); err != nil || paired != journal {
		return errors.New("local control belongs to another ingestion journal; restore both databases together")
	}
	if _, err := journalDB.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES('local_control_source_id',$1) ON CONFLICT(key) DO NOTHING`, source); err != nil {
		return err
	}
	if err := journalDB.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key='local_control_source_id'`).Scan(&paired); err != nil || paired != source {
		return errors.New("ingestion journal belongs to another local control database; restore both databases together")
	}
	return nil
}
