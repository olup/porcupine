package control

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func TestValidateLocalDatabasePaths(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	journal := filepath.Join(root, "journal.sqlite")
	if err := os.WriteFile(journal, nil, 0600); err != nil {
		t.Fatal(err)
	}
	hardLink, symLink := filepath.Join(root, "hard.sqlite"), filepath.Join(root, "sym.sqlite")
	if err := os.Link(journal, hardLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(journal, symLink); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{journal, hardLink, symLink, ":memory:", journal + "-wal", journal + "-shm", journal + "-journal", journal + ".writer.lock", journal + ".projection.lock"} {
		if err := ValidateLocalDatabasePaths(journal, path); err == nil {
			t.Errorf("accepted overlapping or mixed paths: %q, %q", journal, path)
		}
		if err := ValidateLocalDatabasePaths(path, journal); err == nil {
			t.Errorf("accepted overlapping or mixed paths: %q, %q", path, journal)
		}
	}
	if err := ValidateLocalDatabasePaths(journal, filepath.Join(root, "control.sqlite")); err != nil {
		t.Fatal(err)
	}
	if err := ValidateLocalDatabasePaths(":memory:", ":memory:"); err != nil {
		t.Fatal(err)
	}
}

func TestBindLocalJournal(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	open := func(name string) *sql.DB {
		t.Helper()
		db, err := sql.Open("sqlite", filepath.Join(root, name+".sqlite"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)"); err != nil {
			t.Fatal(err)
		}
		return db
	}
	read := func(db *sql.DB, key string) string {
		t.Helper()
		var value string
		if err := db.QueryRowContext(ctx, "SELECT value FROM metadata WHERE key=$1", key).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	journal, control := open("journal"), open("control")
	if err := BindLocalJournal(ctx, journal, control); err == nil {
		t.Fatal("accepted control without source identity")
	}
	if _, err := control.ExecContext(ctx, "INSERT INTO metadata(key,value) VALUES('local_control_source_id','control-one')"); err != nil {
		t.Fatal(err)
	}
	if err := BindLocalJournal(ctx, journal, control); err != nil {
		t.Fatal(err)
	}
	journalID := read(journal, "journal_source_id")
	if journalID == "" || read(control, "local_journal_source_id") != journalID || read(journal, "local_control_source_id") != "control-one" {
		t.Fatal("pair identities were not persisted")
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	if err := control.Close(); err != nil {
		t.Fatal(err)
	}
	journal, control = open("journal"), open("control")
	if err := BindLocalJournal(ctx, journal, control); err != nil {
		t.Fatal("restart rejected original pair", err)
	}

	foreignControl := open("foreign-control")
	if _, err := foreignControl.ExecContext(ctx, "INSERT INTO metadata(key,value) VALUES('local_control_source_id','control-two')"); err != nil {
		t.Fatal(err)
	}
	if err := BindLocalJournal(ctx, journal, foreignControl); err == nil || err.Error() != "ingestion journal belongs to another local control database; restore both databases together" {
		t.Fatal("foreign control was not rejected", err)
	}
	if err := BindLocalJournal(ctx, open("foreign-journal"), control); err == nil || err.Error() != "local control belongs to another ingestion journal; restore both databases together" {
		t.Fatal("foreign journal was not rejected", err)
	}
	if err := BindLocalJournal(ctx, journal, control); err != nil {
		t.Fatal("original pair damaged by failed bind", err)
	}
	if read(journal, "journal_source_id") != journalID || read(control, "local_journal_source_id") != journalID || read(journal, "local_control_source_id") != "control-one" {
		t.Fatal("binding changed original pair identities")
	}
}
