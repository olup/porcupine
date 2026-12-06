package lake

import (
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/testfixtures/postgresfixture"
)

func TestSharedPostgresHostedActiveFileCountsAcrossCatalogs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("pgx", postgresfixture.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, source := range []string{"source", "other"} {
		exec(`INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'fixture')`, source)
	}
	register := func(source, project string, ready, deleted int, files string) {
		t.Helper()
		catalog := SharedNativeCatalogID(source, project)
		exec(`INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready,deleted) VALUES($1,$2,$3,$4,$5)`,
			source, project, catalog, ready, deleted)
		schema := SharedNativeSchema(catalog)
		// Minimal DuckLake metadata for the count query: NULL end_snapshot
		// marks active data files. No event engines or object reads are needed.
		exec(fmt.Sprintf(`CREATE SCHEMA "%s"; CREATE TABLE "%s".ducklake_data_file(end_snapshot bigint)`, schema, schema))
		if files != "" {
			exec(fmt.Sprintf(`INSERT INTO "%s".ducklake_data_file VALUES %s`, schema, files))
		}
	}
	register("source", "one", 1, 0, "(NULL),(NULL),(3)")
	register("source", "two", 1, 0, "(NULL)")
	register("source", "empty", 1, 0, "")
	register("source", "unready", 0, 0, "(NULL)")
	register("source", "deleted", 1, 1, "(NULL)")
	register("other", "other-project", 1, 0, "(NULL)")
	store := &DuckLakeStore{Config: DuckLakeConfig{Hosted: true}, registry: &postgresNativeRegistry{db: db, source: "source"}}
	check := func(want map[string]int64) {
		t.Helper()
		got, err := store.HostedActiveFileCounts(ctx)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("active file counts = %v, %v; want %v", got, err, want)
		}
	}
	check(map[string]int64{"one": 2, "two": 1, "empty": 0})
	exec(`UPDATE pc_native_projects SET deleted=1 WHERE source_id='source' AND project_id='two'`)
	check(map[string]int64{"one": 2, "empty": 0})
	exec(fmt.Sprintf(`DROP SCHEMA "%s" CASCADE`, SharedNativeSchema(SharedNativeCatalogID("source", "one"))))
	if counts, err := store.HostedActiveFileCounts(ctx); err == nil || counts != nil {
		t.Fatalf("missing ready catalog must fail rather than produce a partial count: %v, %v", counts, err)
	}
}

// The inventory counts below-target inputs, not just ready units. In
// particular a small closed-day file may wait for a closed week, and a single
// recent raw file may have no pair yet.
func TestSharedPostgresHostedFileInventoryAcrossCatalogs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("pgx", postgresfixture.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	// Keep all commands on one backend so the test can verify that the
	// sampler's local JIT setting does not leak out of its transaction.
	db.SetMaxOpenConns(1)
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO pc_native_sources(source_id,fingerprint) VALUES('source','fixture'),('other','fixture')`)
	at := time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC)

	register := func(source, project string, ready, deleted int) string {
		t.Helper()
		catalog := SharedNativeCatalogID(source, project)
		exec(`INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready,deleted) VALUES($1,$2,$3,$4,$5)`,
			source, project, catalog, ready, deleted)
		return `"` + SharedNativeSchema(catalog) + `"`
	}
	one := register("source", "one", 1, 0)
	two := register("source", "two", 1, 0)
	empty := register("source", "empty", 1, 0)
	// These intentionally have no schemas: reading any of them would fail.
	register("source", "unready", 0, 0)
	register("source", "deleted", 1, 1)
	register("other", "other-project", 1, 0)
	for _, schema := range []string{one, two, empty} {
		exec(strings.ReplaceAll(`CREATE SCHEMA meta;
CREATE TABLE meta.ducklake_table(table_id bigint,table_name text,end_snapshot bigint);
CREATE TABLE meta.ducklake_snapshot(snapshot_id bigint,snapshot_time timestamptz);
CREATE TABLE meta.ducklake_data_file(
 table_id bigint,data_file_id bigint,begin_snapshot bigint,end_snapshot bigint,file_size_bytes bigint,record_count bigint,
 partition_id bigint,path text,partial_max bigint,file_format text,encryption_key text,mapping_id bigint);
CREATE TABLE meta.ducklake_file_partition_value(table_id bigint,data_file_id bigint,partition_key_index bigint,partition_value text);
CREATE TABLE meta.ducklake_partition_info(table_id bigint,partition_id bigint,end_snapshot bigint);
CREATE TABLE meta.ducklake_delete_file(table_id bigint,data_file_id bigint,end_snapshot bigint);
CREATE TABLE meta.ducklake_column(table_id bigint,column_id bigint,column_name text,end_snapshot bigint);
CREATE TABLE meta.ducklake_file_column_stats(table_id bigint,data_file_id bigint,column_id bigint,
 min_value text,max_value text,min_is_exact boolean,max_is_exact boolean);
INSERT INTO meta.ducklake_table VALUES(1,'current_events',NULL),(2,'heads',NULL),(3,'other_table',NULL);
INSERT INTO meta.ducklake_column VALUES(1,1,'event_time',NULL);
INSERT INTO meta.ducklake_partition_info VALUES(1,1,NULL);
`, "meta", schema))
		exec(`INSERT INTO `+schema+`.ducklake_snapshot VALUES(1,$1)`, at)
	}
	seedEvent := func(schema string, id, size, records int64, suffix, month, timestamp string) {
		t.Helper()
		exec(`INSERT INTO `+schema+`.ducklake_data_file VALUES(1,$1,1,NULL,$2,$3,1,$4,NULL,'parquet',NULL,NULL)`,
			id, size, records, suffix+".parquet")
		exec(`INSERT INTO `+schema+`.ducklake_file_partition_value VALUES(1,$1,0,'2026'),(1,$1,1,$2)`, id, month)
		exec(`INSERT INTO `+schema+`.ducklake_file_column_stats VALUES(1,$1,1,$2,$2,true,true)`, id, timestamp)
	}
	seedEvent(one, 1, 100, 1, "raw", "12", "2026-12-16 13:01:00+00")
	seedEvent(one, 2, 200, 1, "file-period-1", "12", "2026-12-16 13:01:00+00")
	seedEvent(one, 3, 300, 1, "file-period-1", "12", "2026-12-15 08:01:00+00")
	seedEvent(one, 4, 400, 1, "file-period-2", "12", "2026-12-15 08:01:00+00")
	seedEvent(one, 5, 500, 1, "file-period-2", "12", "2026-12-07 08:01:00+00")
	seedEvent(one, 6, 600, 1, "file-period-3", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 7, 700, 1, "file-period-4", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 8, directClosedCompactionInputBytes+1, 1, "raw", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 9, 900, 1, "raw", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 10, 1000, 1, "raw", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 11, 1100, 1, "raw", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 12, 1200, 1, "raw", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 13, 1300, directClosedCompactionMaxRows+1, "raw", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 14, 1400, 1, "raw", "11", "2026-11-02 08:01:00+00")
	// A larger closed-period input is eligible for streaming promotion
	// even if it exceeds L1's former bounds. Current-tier rewrites still
	// do not count as debt, by the metric's contract.
	seedEvent(one, 15, hostedCompactionUnitBytes+1, hostedCompactionEventsRows+1, "raw", "11", "2026-11-02 08:01:00+00")
	seedEvent(one, 16, 100, 1, "ducklake-0192d438-4775-7b8f-a5cc-113457906334-closed-v1-period-4", "11", "2026-11-02 08:01:00+00")
	exec(`INSERT INTO ` + one + `.ducklake_delete_file VALUES(1,9,1)`)
	exec(`UPDATE ` + one + `.ducklake_data_file SET end_snapshot=2 WHERE data_file_id=10`)
	exec(`DELETE FROM ` + one + `.ducklake_file_partition_value WHERE data_file_id=11`)
	exec(`UPDATE ` + one + `.ducklake_data_file SET encryption_key='encrypted' WHERE data_file_id=12`)
	// Missing/ambiguous event-time bounds fall back to the whole month.
	exec(`DELETE FROM ` + one + `.ducklake_file_column_stats WHERE data_file_id=14`)
	exec(`INSERT INTO ` + one + `.ducklake_data_file VALUES
 (2,20,1,NULL,200,1,NULL,'raw.parquet',NULL,'parquet',NULL,NULL),
 (2,21,1,NULL,300,1,NULL,'file-compact-1.parquet',NULL,'parquet',NULL,NULL),
 (2,22,1,NULL,400,1,NULL,'file-compact-2.parquet',NULL,'parquet',NULL,NULL),
 (2,23,1,NULL,500,1,1,'raw.parquet',NULL,'parquet',NULL,NULL),
 (2,24,1,NULL,16777217,1,NULL,'raw.parquet',NULL,'parquet',NULL,NULL),
 (2,25,1,2,700,1,NULL,'raw.parquet',NULL,'parquet',NULL,NULL),
 (3,26,1,NULL,800,1,NULL,'raw.parquet',NULL,'parquet',NULL,NULL)`)
	seedEvent(two, 1, 10, 1, "raw", "12", "2026-12-16 13:01:00+00")
	seedEvent(two, 2, 20, 1, "file-period-1", "12", "2026-12-16 13:01:00+00")
	store := &DuckLakeStore{Config: DuckLakeConfig{Hosted: true}, registry: &postgresNativeRegistry{db: db, source: "source"}}
	check := func(at time.Time, want map[string]HostedFileInventory) {
		t.Helper()
		got, err := store.hostedFileInventoryAt(ctx, at)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("file inventory = %v, %v; want %v", got, err, want)
		}
	}
	check(at, map[string]HostedFileInventory{
		"one":   {ActiveFiles: 21, DebtFiles: 8, DebtBytes: 3400 + hostedCompactionUnitBytes + 1},
		"two":   {ActiveFiles: 2, DebtFiles: 1, DebtBytes: 10},
		"empty": {},
	})
	var jit string
	if err := db.QueryRowContext(ctx, `SHOW jit`).Scan(&jit); err != nil || jit != "on" {
		t.Fatalf("inventory changed the session JIT setting: %q, %v", jit, err)
	}
	// The day closes at 02:00 UTC: its hourly output now has debt too.
	check(at.Add(12*time.Hour), map[string]HostedFileInventory{
		"one":   {ActiveFiles: 21, DebtFiles: 9, DebtBytes: 3600 + hostedCompactionUnitBytes + 1},
		"two":   {ActiveFiles: 2, DebtFiles: 2, DebtBytes: 30},
		"empty": {},
	})
	exec(`UPDATE pc_native_projects SET deleted=1 WHERE source_id='source' AND project_id='two'`)
	exec(`DROP SCHEMA ` + two + ` CASCADE`)
	exec(`SET jit=on`)
	check(at, map[string]HostedFileInventory{
		"one": {ActiveFiles: 21, DebtFiles: 8, DebtBytes: 3400 + hostedCompactionUnitBytes + 1}, "empty": {},
	})
	exec(`DROP SCHEMA ` + one + ` CASCADE`)
	if got, err := store.hostedFileInventoryAt(ctx, at); err == nil || got != nil {
		t.Fatalf("missing ready catalog must fail the whole inventory: %v, %v", got, err)
	}
}
