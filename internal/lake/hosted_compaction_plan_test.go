package lake

import (
	"context"
	"database/sql"
	"strconv"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestSharedPostgresHostedCompactionPlans(t *testing.T) {
	t.Parallel()
	db, _ := registryTestDB(t)
	registry := compactionPlanTestRegistry(t, db)
	ctx := t.Context()
	at := time.Now().Truncate(time.Millisecond)
	key := ProjectWriteKey{SourceID: registry.source, ProjectID: "tiers"}
	catalog, err := registry.ensure(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.markReady(ctx, key.ProjectID); err != nil {
		t.Fatal(err)
	}
	schema := `"` + SharedNativeSchema(catalog.CatalogID) + `"`
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`) })
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE SCHEMA ` + schema + `;
CREATE TABLE ` + schema + `.ducklake_table(table_id bigint,table_name text,end_snapshot bigint);
CREATE TABLE ` + schema + `.ducklake_snapshot(snapshot_id bigint,snapshot_time timestamptz);
CREATE TABLE ` + schema + `.ducklake_data_file(
 table_id bigint,data_file_id bigint,begin_snapshot bigint,end_snapshot bigint,file_size_bytes bigint,record_count bigint,
 partition_id bigint,path text,partial_max bigint,file_format text,encryption_key text,mapping_id bigint);
CREATE TABLE ` + schema + `.ducklake_file_partition_value(table_id bigint,data_file_id bigint,partition_key_index bigint,partition_value text);
CREATE TABLE ` + schema + `.ducklake_partition_info(table_id bigint,partition_id bigint,end_snapshot bigint);
CREATE TABLE ` + schema + `.ducklake_delete_file(table_id bigint,data_file_id bigint,end_snapshot bigint);
CREATE TABLE ` + schema + `.ducklake_metadata(key text,value text,scope text);
INSERT INTO ` + schema + `.ducklake_table VALUES(1,'current_events',NULL),(2,'heads',NULL);
INSERT INTO ` + schema + `.ducklake_partition_info VALUES(1,1,NULL);`)
	exec(`INSERT INTO `+schema+`.ducklake_snapshot VALUES (1,$1),(2,$2)`, at.Add(-2*time.Hour), at)
	seed := func(start, count int, begin, rows, size int, month, suffix string) {
		t.Helper()
		exec(`INSERT INTO `+schema+`.ducklake_data_file
 SELECT 1,g,$3,NULL,$4,$5,1,g::text||$6,NULL,'parquet',NULL,NULL
 FROM generate_series($1::bigint,$2::bigint) g`, start, start+count-1, begin, size, rows, suffix+".parquet")
		exec(`INSERT INTO `+schema+`.ducklake_file_partition_value
 SELECT 1,g,k,CASE WHEN k=0 THEN '2026' ELSE $3 END
 FROM generate_series($1::bigint,$2::bigint) g CROSS JOIN generate_series(0,1) k`, start, start+count-1, month)
	}
	plan := func(sweep bool, tier, firstID, count int) {
		t.Helper()
		unit, exists, err := registry.planHostedCompaction(ctx, key, at, sweep)
		if err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			if exists {
				t.Fatalf("unexpected unit %#v", unit)
			}
			return
		}
		if !exists || unit.table != "current_events" || unit.tier != tier || len(unit.fileIDs) != count || unit.fileIDs[0] != int64(firstID) {
			t.Fatalf("unit %#v, want tier %d with first ID %d and %d files", unit, tier, firstID, count)
		}
	}

	seed(1, hostedMergeUnitFiles-1, 2, 60, 16_000, "1", "")
	seed(65, 2, 1, 60, 16_000, "2", "")
	seed(128, 1, 2, 60, 16_000, "3", "")
	seed(256, hostedMergeUnitFiles+1, 1, 2000, 100_000, "4", "-compact-2")
	plan(false, 0, 0, 0)
	plan(true, 1, 65, 2)

	seed(hostedMergeUnitFiles, 1, 2, 60, 16_000, "1", "")
	plan(false, 1, 1, hostedMergeUnitFiles)
	exec(`INSERT INTO ` + schema + `.ducklake_delete_file VALUES(1,1,1)`)
	plan(false, 0, 0, 0)
	if native, err := registry.hostedCompactionNeedsNative(ctx, key.ProjectID, false); err != nil || !native {
		t.Fatal("historical attached deletes were not reserved for native compaction", native, err)
	}

	seed(511, 1, 1, 95_000, 1<<20, "5", "")
	seed(512, 12, 2, 9000, 1<<20, "5", "")
	plan(false, 1, 512, 11)
	seed(1024, hostedCompactionTierTwoFiles-1, 1, 500, 100_000, "6", "-compact-1")
	plan(false, 1, 512, 11)
	seed(1024+hostedCompactionTierTwoFiles-1, 1, 1, 500, 100_000, "6", "-compact-1")
	plan(false, 2, 1024, hostedCompactionTierTwoFiles)
}

func TestSharedPostgresHostedCompactionThresholdWake(t *testing.T) {
	t.Parallel()
	db, _ := registryTestDB(t)
	registry := compactionPlanTestRegistry(t, db)
	ctx := t.Context()
	at := time.Now().Add(time.Minute).Truncate(time.Millisecond)
	const project = "threshold"
	if _, err := registry.ensure(ctx, project); err != nil {
		t.Fatal(err)
	}
	if err := registry.markReady(ctx, project); err != nil {
		t.Fatal(err)
	}
	_, attempts, err := registry.claimHostedCompactionGroup(ctx, at)
	if err != nil || len(attempts) != 1 {
		t.Fatal(attempts, err)
	}
	attempts[0].sweep = at.Add(time.Hour)
	finish := func(a hostedGroupedCompactionClaim) {
		t.Helper()
		_, result := scheduleHostedCompactionResult(ctx, at, a, hostedCompactionOutcome{}, false)
		if err := registry.finishHostedCompactionGroup(ctx, a.ID, at, []hostedCompactionScheduleResult{result}); err != nil {
			t.Fatal(err)
		}
	}
	finish(attempts[0])
	hint := func(exec func(context.Context, string, ...any) (sql.Result, error), count int) {
		t.Helper()
		for range count {
			if _, err := exec(ctx, `SELECT pc_native_note_compaction($1,$2,60)`, registry.source, project); err != nil {
				t.Fatal(err)
			}
		}
	}
	due := func(at time.Time, want int) []hostedGroupedCompactionClaim {
		t.Helper()
		_, attempts, err := registry.claimHostedCompactionGroup(ctx, at)
		if err != nil || len(attempts) != want {
			t.Fatal(attempts, err, "want", want)
		}
		return attempts
	}
	hint(db.ExecContext, hostedMergeUnitFiles-1)
	due(at, 0)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	hint(tx.ExecContext, 1)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	due(at, 0)
	hint(db.ExecContext, 1)
	at = at.Add(hostedCompactionDispatchSpread)
	attempts = due(at, 1)
	if !attempts[0].threshold {
		t.Fatal("threshold wakeup was not available to the claimant")
	}

	// A second batch arrives while planning. It cannot disturb the claim, and
	// completing that claim preserves the wakeup for the new batch.
	hint(db.ExecContext, hostedMergeUnitFiles)
	due(at, 0)
	finish(attempts[0])
	due(at.Add(hostedCompactionDispatchSpread), 1)
}

func TestSharedPostgresHostedCompactionScheduleUpgrade(t *testing.T) {
	t.Parallel()
	db, _ := registryTestDB(t)
	ctx := t.Context()
	const previousVersion = 9
	for _, step := range nativeRegistrySteps[:previousVersion] {
		if _, err := db.ExecContext(ctx, step); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_registry_version VALUES(1,$1)`, previousVersion); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO pc_native_sources(source_id,fingerprint) VALUES('upgraded','fixture');
INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready,deleted)
VALUES('upgraded','ready','catalog-ready',1,0),('upgraded','pending','catalog-pending',0,0),('upgraded','deleted','catalog-deleted',1,1);`); err != nil {
		t.Fatal(err)
	}
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	r := &postgresNativeRegistry{db: db, source: "upgraded", fingerprint: "fixture"}
	_, attempts, err := r.claimHostedCompactionGroup(ctx, time.Now())
	if err != nil || len(attempts) != 1 || attempts[0].ProjectID != "ready" {
		t.Fatal(attempts, err)
	}
}

func TestHostedCompactionSweepSpread(t *testing.T) {
	t.Parallel()
	now := time.Now()
	sweeps := map[time.Time]bool{}
	for project := range 64 {
		next := nextHostedCompactionSweep(now, strconv.Itoa(project))
		if !next.After(now) || next.After(now.Add(hostedCompactionSweep)) {
			t.Fatal("sweep outside daily window", next)
		}
		sweeps[next] = true
	}
	if len(sweeps) != 64 {
		t.Fatal("sweeps should spread across the day", len(sweeps))
	}
}

func compactionPlanTestRegistry(t *testing.T, db *sql.DB) *postgresNativeRegistry {
	t.Helper()
	if err := migrateNativeRegistry(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	r := &postgresNativeRegistry{db: db, source: event.NewID(), fingerprint: "fixture"}
	if _, err := db.ExecContext(t.Context(), `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,$2)`, r.source, r.fingerprint); err != nil {
		t.Fatal(err)
	}
	return r
}
