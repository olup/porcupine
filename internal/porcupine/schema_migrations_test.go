package porcupine

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/buildinfo"
	"github.com/olup/porcupine/internal/query"
	"github.com/olup/porcupine/internal/syncx"
)

// assertSQLiteUnchanged checks that a rejected database kept its version and tables.
func assertSQLiteUnchanged(t *testing.T, path string, tables int) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version, count int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != 0 {
		t.Fatalf("rejected database version changed: %d %v", version, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'`).Scan(&count); err != nil || count != tables {
		t.Fatalf("rejected database tables changed: %d %v", count, err)
	}
}

func sqliteSchema(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query(`SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY type,name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			t.Fatal(err)
		}
		b.WriteString(text + ";\n")
	}
	return b.String()
}

// The versioned schema files are the whole schema: startup code must not add
// tables, columns, indexes or triggers outside a numbered step.
func TestStartupSchemaMatchesVersionedSteps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, store := range []schemaStore{journalSchema, localControlSchema} {
		t.Run(store.name, func(t *testing.T) {
			db, err := openLocalSQLite(filepath.Join(t.TempDir(), "reference.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := migrateSQLite(ctx, db, store); err != nil {
				t.Fatal(err)
			}
			s := duckLakeJourneyService(t)
			live := s.db
			if store.name == "control" {
				live = s.control
			}
			if got, want := sqliteSchema(t, live), sqliteSchema(t, db); got != want {
				t.Fatalf("startup schema differs from versioned steps\n--- startup\n%s\n--- steps\n%s", got, want)
			}
			var version int
			if err := live.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != len(store.steps) {
				t.Fatalf("schema version %d, want %d (%v)", version, len(store.steps), err)
			}
		})
	}
}

func TestNewerSchemaVersionIsRefusedBeforeChanges(t *testing.T) {
	t.Parallel()
	for _, store := range []schemaStore{journalSchema, localControlSchema, hostedJournalSchema} {
		t.Run(store.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "events.db")
			config := Config{DBPath: path, BootstrapToken: adminToken}
			start := func() error {
				s, err := Open(config)
				if err != nil {
					return err
				}
				return s.Close()
			}
			switch store.name {
			case "control":
				path = localControlPath(path)
			case "hosted ingestion journal":
				if !syncx.FileLockSupported() {
					t.Skip("worker journal requires flock")
				}
				start = func() error {
					db, unlock, err := openHostedJournal(t.Context(), path, "shared-test")
					if err != nil {
						return err
					}
					return errors.Join(db.Close(), unlock())
				}
			}
			if err := start(); err != nil {
				t.Fatal(err)
			}
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			version := len(store.steps) + 1
			if _, err := db.Exec(fmt.Sprintf(`CREATE TABLE future_schema_state(value TEXT); INSERT INTO future_schema_state VALUES('retain me'); PRAGMA user_version=%d`, version)); err != nil {
				t.Fatal(err)
			}
			if store.name == "journal" {
				// A future release can change columns used by old layout checks.
				if _, err := db.Exec(`ALTER TABLE metadata RENAME COLUMN value TO future_value`); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			want := fmt.Sprintf("%s database schema version %d is newer than Porcupine %s supports (%d); this database was upgraded by a newer Porcupine; restore the pre-upgrade recovery point or run the newer version", store.name, version, buildinfo.Version, len(store.steps))
			if err := start(); err == nil || err.Error() != want {
				t.Fatalf("expected future schema refusal %q, got %v", want, err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("refused database was modified")
			}
			if store.name != "hosted ingestion journal" {
				backup, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				want = "backup " + want
				err = verifyRestoreDatabaseSchema(t.Context(), store, backup)
				if closeErr := backup.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
				if err == nil || err.Error() != want {
					t.Fatalf("expected future backup schema refusal %q, got %v", want, err)
				}
				after, err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(before, after) {
					t.Fatal("refused backup database was modified")
				}
			}
		})
	}
}

func TestPreVersioningDatabaseIsAdoptedAsVersionOne(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, err := openLocalSQLite(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// The pre-versioning build created exactly version 1 and marked its layout.
	v1 := journalSchema
	v1.steps = journalSchema.steps[:1]
	if err := migrateSQLite(ctx, db, v1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO metadata(key,value) VALUES('journal_layout','separate-control-v1'); PRAGMA user_version=0`); err != nil {
		t.Fatal(err)
	}
	if err := migrateSQLite(ctx, db, journalSchema); err != nil {
		t.Fatal(err)
	}
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != len(journalSchema.steps) {
		t.Fatalf("adopted journal version %d (%v)", version, err)
	}
	var column bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_table_info('event_receipts') WHERE name='recorded_at_ms')`).Scan(&column); err != nil || !column {
		t.Fatal("later steps were not applied after adoption", err)
	}
}

// A backup taken at version 1 restores, and the next start applies step 2.
func TestRestoreAcceptsOlderSchemaVersionAndStartMigratesIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	journal, err := openLocalSQLite(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	v1 := journalSchema
	v1.steps = journalSchema.steps[:1]
	if err := migrateSQLite(ctx, journal, v1); err != nil {
		t.Fatal(err)
	}
	if err := verifyRestoreDatabaseSchema(ctx, journalSchema, journal); err != nil {
		t.Fatal("version 1 backup rejected:", err)
	}
	if err := migrateSQLite(ctx, journal, journalSchema); err != nil {
		t.Fatal(err)
	}
	var exists bool
	if err := journal.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='project_deletion_files')`).Scan(&exists); err != nil || !exists {
		t.Fatal("step 2 was not applied", err)
	}
	if _, err := journal.Exec(`PRAGMA user_version=1`); err != nil {
		t.Fatal(err)
	}
	if err := verifyRestoreDatabaseSchema(ctx, journalSchema, journal); err == nil {
		t.Fatal("restore accepted a table that its schema version does not define")
	}
}

func TestSharedControlRecordsAndEnforcesSchemaVersion(t *testing.T) {
	t.Parallel()
	db, _ := sharedControlFixture(t)
	queries, _ := query.Normalize(nil)
	ctx := context.Background()
	if err := initializeSharedControl(ctx, db, adminToken, queries, false); err != nil {
		t.Fatal(err)
	}
	var version string
	if err := db.QueryRow(`SELECT value FROM metadata WHERE key='schema_version'`).Scan(&version); err != nil || version != fmt.Sprint(len(sharedControlSteps)) {
		t.Fatalf("shared schema version %q (%v)", version, err)
	}
	if err := initializeSharedControl(ctx, db, adminToken, queries, false); err != nil {
		t.Fatal("restart at the current version failed:", err)
	}
	future := len(sharedControlSteps) + 1
	if _, err := db.Exec(`UPDATE metadata SET value=$1 WHERE key='schema_version'`, fmt.Sprint(future)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE future_schema_state(value TEXT); INSERT INTO future_schema_state VALUES('retain me')`); err != nil {
		t.Fatal(err)
	}
	snapshot := func() [3]string {
		t.Helper()
		var state [3]string
		if err := db.QueryRow(`SELECT
 (SELECT string_agg(c.relname || ':' || c.relkind::text || ':' || c.oid::text, ',' ORDER BY c.relname)
  FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema()),
 (SELECT jsonb_agg(jsonb_build_array(key,value,xmin::text) ORDER BY key)::text FROM metadata),
 (SELECT jsonb_agg(jsonb_build_array(value,xmin::text) ORDER BY value)::text FROM future_schema_state)`).Scan(&state[0], &state[1], &state[2]); err != nil {
			t.Fatal(err)
		}
		return state
	}
	before := snapshot()
	want := fmt.Sprintf("shared control database schema version %d is newer than Porcupine %s supports (%d); this database was upgraded by a newer Porcupine; restore the pre-upgrade recovery point or run the newer version", future, buildinfo.Version, len(sharedControlSteps))
	if err := initializeSharedControl(ctx, db, adminToken, queries, false); err == nil || err.Error() != want {
		t.Fatalf("expected future shared schema refusal %q, got %v", want, err)
	}
	if after := snapshot(); after != before {
		t.Fatal("refused shared control database was modified")
	}
}

func TestSharedControlRefusesUnknownUnversionedSchemas(t *testing.T) {
	t.Parallel()
	for name, ddl := range map[string]string{
		"table":    `CREATE TABLE unrelated (value TEXT); INSERT INTO unrelated VALUES ('keep me')`,
		"metadata": `CREATE TABLE metadata (key TEXT PRIMARY KEY,value TEXT); INSERT INTO metadata VALUES ('initialized','1')`,
		"view":     `CREATE VIEW unrelated AS SELECT 42 AS answer`,
		"sequence": `CREATE SEQUENCE unrelated`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, _ := sharedControlFixture(t)
			ctx := context.Background()
			if _, err := db.ExecContext(ctx, ddl); err != nil {
				t.Fatal(err)
			}
			inventory := func() string {
				t.Helper()
				var objects string
				if err := db.QueryRowContext(ctx, `SELECT string_agg(c.relname || ':' || c.relkind::text, ',' ORDER BY c.relname)
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema()`).Scan(&objects); err != nil {
					t.Fatal(err)
				}
				return objects
			}
			before := inventory()
			limits, _ := query.Normalize(nil)
			if err := initializeSharedControl(ctx, db, adminToken, limits, false); err == nil || !strings.Contains(err.Error(), "unversioned shared control") {
				t.Fatalf("unknown shared schema accepted: %v", err)
			}
			if after := inventory(); after != before {
				t.Fatalf("rejected schema changed: before=%s after=%s", before, after)
			}
		})
	}
}

func TestSharedControlHostedEpochAppendsAfterAuthAndUsage(t *testing.T) {
	t.Parallel()
	for _, start := range []int{5, 6} {
		t.Run(fmt.Sprint(start), func(t *testing.T) {
			t.Parallel()
			db, _ := sharedControlFixture(t)
			ctx := t.Context()
			for _, step := range sharedControlSteps[:start] {
				if _, err := db.ExecContext(ctx, step); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES('schema_version',$1) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, fmt.Sprint(start)); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES('unit_a_preserve','original')`); err != nil {
				t.Fatal(err)
			}
			migrate := func() error {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				defer tx.Rollback()
				if err := migrateSharedControl(ctx, tx); err != nil {
					return err
				}
				return tx.Commit()
			}
			if err := migrate(); err != nil {
				t.Fatal(err)
			}
			var epoch int64
			if err := db.QueryRowContext(ctx, `SELECT nextval('shared_native_write_epoch')`).Scan(&epoch); err != nil || epoch != 1 {
				t.Fatal("appended epoch sequence unavailable", epoch, err)
			}
			var value string
			if err := db.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key='unit_a_preserve'`).Scan(&value); err != nil || value != "original" {
				t.Fatal("migration changed released control state", value, err)
			}
			if err := migrate(); err != nil {
				t.Fatal("epoch migration retry", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT nextval('shared_native_write_epoch')`).Scan(&epoch); err != nil || epoch != 2 {
				t.Fatal("migration retry reset epoch", epoch, err)
			}
		})
	}
}

func TestExceptionUsageMigrationKeepsLegacyEventTotals(t *testing.T) {
	t.Parallel()
	for _, store := range []schemaStore{journalSchema, localControlSchema} {
		t.Run(store.name, func(t *testing.T) {
			db, err := openLocalSQLite(filepath.Join(t.TempDir(), store.name+".db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			prior := store
			prior.steps = prior.steps[:11]
			if err := migrateSQLite(t.Context(), db, prior); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`INSERT INTO tenants(id,name,created_at,ingestion_allowed,ingestion_monthly_events,hot_query_max_concurrent,hot_query_timeout_ms,hot_query_max_rows,hot_query_max_result_bytes)
VALUES('older','Older','2026-11-01T00:00:00Z',1,100,1,1000,100,65536);
INSERT INTO tenant_usage(tenant_id,period_start,accepted_events) VALUES('older','2026-11-01T00:00:00Z',17);`); err != nil {
				t.Fatal(err)
			}
			if err := migrateSQLite(t.Context(), db, store); err != nil {
				t.Fatal(err)
			}
			var events, exceptions int64
			var allowance, exceptionAllowance sql.NullInt64
			if err := db.QueryRow(`SELECT u.accepted_events,u.accepted_exceptions,t.ingestion_monthly_events,t.ingestion_monthly_exceptions
FROM tenant_usage u JOIN tenants t ON t.id=u.tenant_id WHERE t.id='older'`).Scan(&events, &exceptions, &allowance, &exceptionAllowance); err != nil {
				t.Fatal(err)
			}
			if events != 17 || exceptions != 0 || allowance != (sql.NullInt64{Int64: 100, Valid: true}) || exceptionAllowance.Valid {
				t.Fatal(events, exceptions, allowance, exceptionAllowance)
			}
		})
	}
}
