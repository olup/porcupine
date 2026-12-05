package lake

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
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
	exec(`INSERT INTO `+schema+`.ducklake_snapshot VALUES (1,$1),(2,$2),(3,$3)`,
		at.Add(-2*time.Hour), at.Add(-hostedCompactionTierOneAge+time.Minute), at)
	seed := func(start, count int, begin, rows, size int, month, suffix string) {
		t.Helper()
		exec(`INSERT INTO `+schema+`.ducklake_data_file
 SELECT 1,g,$3,NULL,$4,$5,1,g::text||$6,NULL,'parquet',NULL,NULL
 FROM generate_series($1::bigint,$2::bigint) g`, start, start+count-1, begin, size, rows, suffix+".parquet")
		exec(`INSERT INTO `+schema+`.ducklake_file_partition_value
 SELECT 1,g,k,CASE WHEN k=0 THEN '2026' ELSE $3 END
 FROM generate_series($1::bigint,$2::bigint) g CROSS JOIN generate_series(0,1) k`, start, start+count-1, month)
	}
	plan := func(sweep bool, tier, firstID, count int) hostedCompactionRawSchedule {
		t.Helper()
		unit, raw, err := registry.planHostedCompaction(ctx, catalog.CatalogID, at, sweep)
		if err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			if len(unit.fileIDs) > 0 {
				t.Fatalf("unexpected unit %#v", unit)
			}
			return raw
		}
		if unit.table != "current_events" || unit.tier != tier || len(unit.fileIDs) != count || unit.fileIDs[0] != int64(firstID) {
			t.Fatalf("unit %#v, want tier %d with first ID %d and %d files", unit, tier, firstID, count)
		}
		return raw
	}

	seed(1, hostedCompactionTierOneFiles-1, 2, 60, 16_000, "1", "")
	seed(65, 1, 1, 60, 16_000, "2", "")
	seed(128, 1, 3, 60, 16_000, "3", "")
	seed(256, hostedCompactionTierTwoFiles+1, 1, 2000, 100_000, "4", "-compact-2")
	// Compaction with explicit DuckLake compression options remains native
	// work; the live writer keeps its original option contract.
	const dataPath = "s3://fixture/project/"
	exec(`INSERT INTO ` + schema + `.ducklake_metadata VALUES
 ('version','1.1',NULL),('data_path','` + dataPath + `',NULL),('encrypted','false',NULL),('data_inlining_row_limit','0',NULL)`)
	checkCompression := func(wantLiveFallback, wantCompactionFallback bool) {
		t.Helper()
		for _, mode := range []struct {
			name, query  string
			wantFallback bool
		}{
			{"live", directCatalogOptionsSQL, wantLiveFallback},
			{"compaction", directCompactionCatalogOptionsSQL, wantCompactionFallback},
		} {
			var options directCatalogOptions
			if err := db.QueryRowContext(ctx, strings.ReplaceAll(mode.query, "meta.", schema+".")).Scan(options.fields()...); err != nil {
				t.Fatal(err)
			}
			if err := options.validate(dataPath); (err != nil) != mode.wantFallback || (mode.wantFallback && DirectLiveFallbackReason(err) != directFallbackOptions) {
				t.Fatalf("%s compression fallback = %v, want %t", mode.name, err, mode.wantFallback)
			}
		}
		if native, err := registry.hostedCompactionNeedsNative(ctx, catalog.CatalogID, false); err != nil || native != wantCompactionFallback {
			t.Fatalf("native compression fallback = %t, %v, want %t", native, err, wantCompactionFallback)
		}
	}
	checkCompression(false, false)
	for _, option := range []struct {
		key, value   string
		liveFallback bool
	}{
		{"parquet_compression", "snappy", false},
		{"parquet_compression", "Snappy", false},
		{"parquet_compression", "zstd", true},
		{"parquet_compression", "gzip", true},
		{"parquet_compression_level", "3", false},
	} {
		exec(`INSERT INTO `+schema+`.ducklake_metadata VALUES ($1,$2,NULL)`, option.key, option.value)
		checkCompression(option.liveFallback, true)
		exec(`DELETE FROM `+schema+`.ducklake_metadata WHERE key=$1`, option.key)
	}
	raw := plan(false, 0, 0, 0)
	if !raw.pair.Equal(at.Add(time.Minute)) || !raw.singleton.Equal(at.Add(-2*time.Hour+hostedCompactionTierOneAge)) {
		t.Fatal("wrong raw pair and singleton deadlines", raw)
	}
	seed(264, 1, 1, 2_000, 100_000, "4", "")
	seed(265, 1, 1, 2_000, 100_000, "4", "-compact-1")
	seed(266, 1, 1, 2_000, 100_000, "4", "")
	seed(267, 1, 1, hostedCompactionSweepEvents/2+1, 100_000, "4", "-compact-2")
	seed(268, 1, 1, 2_000, hostedCompactionSweepBytes/2+1, "4", "-compact-2")
	exec(`UPDATE ` + schema + `.ducklake_data_file SET partial_max=3 WHERE data_file_id=266`)
	unit, _, err := registry.planHostedCompaction(ctx, catalog.CatalogID, at, true)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{256, 257, 258, 259, 260, 261, 262, 263, 264, 265}; unit.tier != 2 || !slices.Equal(unit.fileIDs, want) {
		t.Fatalf("daily sweep planned %#v, want mixed inputs %v", unit, want)
	}
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id BETWEEN 256 AND 268`)

	seed(66, 1, 3, 60, 16_000, "2", "")
	plan(false, 1, 65, 2)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id IN (65,66)`)

	seed(hostedCompactionTierOneFiles, 1, 2, 60, 16_000, "1", "")
	plan(false, 1, 1, hostedCompactionTierOneFiles)
	exec(`INSERT INTO ` + schema + `.ducklake_delete_file VALUES(1,1,1)`)
	plan(false, 0, 0, 0)
	if native, err := registry.hostedCompactionNeedsNative(ctx, catalog.CatalogID, false); err != nil || !native {
		t.Fatal("historical attached deletes were not reserved for native compaction", native, err)
	}

	seed(511, 1, 1, 95_000, 1<<20, "5", "")
	seed(512, 12, 3, 9000, 1<<20, "5", "")
	plan(false, 1, 512, 11)
	seed(1024, hostedCompactionTierTwoFiles-1, 1, 500, 100_000, "6", "-compact-1")
	plan(false, 1, 512, 11)
	plan(true, 2, 1024, hostedCompactionTierTwoFiles-1)
	other := SharedNativeCatalogID(registry.source, "other")
	otherSchema := `"` + SharedNativeSchema(other) + `"`
	exec(`CREATE SCHEMA ` + otherSchema)
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS `+otherSchema+` CASCADE`) })
	for _, table := range []string{"ducklake_table", "ducklake_snapshot", "ducklake_data_file", "ducklake_file_partition_value", "ducklake_partition_info", "ducklake_delete_file", "ducklake_metadata"} {
		exec(`CREATE VIEW ` + otherSchema + `.` + table + ` AS SELECT * FROM ` + schema + `.` + table)
	}
	claims := []hostedGroupedCompactionClaim{
		{nativeCleanupAttempt: nativeCleanupAttempt{ProjectID: key.ProjectID}, catalogID: catalog.CatalogID, sweep: at},
		{nativeCleanupAttempt: nativeCleanupAttempt{ProjectID: "other"}, catalogID: other, sweep: at.Add(time.Hour)},
	}
	inventories := registry.prefetchHostedCompaction(ctx, claims, at)
	if len(inventories) != len(claims) {
		t.Fatalf("grouped planner returned %d inventories, want %d", len(inventories), len(claims))
	}
	for i, claim := range claims {
		unit, raw, err := registry.planHostedCompaction(ctx, claim.catalogID, at, !claim.sweep.After(at))
		got := inventories[i]
		if err != nil || got.unit.table != unit.table || got.unit.tier != unit.tier || got.unit.bytes != unit.bytes ||
			!slices.Equal(got.unit.fileIDs, unit.fileIDs) || got.raw != raw {
			t.Fatalf("grouped inventory %d = %+v, want %+v and %+v: %v", i, got, unit, raw, err)
		}
	}
	// An omitted direct unit can still need a native rewrite. The grouped
	// snapshot evaluates the same gate as the per-project fallback.
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id>=512`)
	exec(`UPDATE ` + schema + `.ducklake_delete_file SET end_snapshot=NULL WHERE data_file_id=1`)
	if got := registry.prefetchHostedCompaction(ctx, claims, at); len(got) != 2 || !got[0].native.Valid || !got[0].native.Bool || got[1].native.Valid {
		t.Fatalf("grouped planner did not gate the native rewrite by the sweep deadline: %+v", got)
	}
	exec(`UPDATE ` + schema + `.ducklake_delete_file SET end_snapshot=1 WHERE data_file_id=1`)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=NULL WHERE data_file_id>=512`)
	exec(`DROP SCHEMA ` + otherSchema + ` CASCADE`)
	if got := registry.prefetchHostedCompaction(ctx, claims, at); got != nil {
		t.Fatalf("grouped planner did not defer on missing schema: %+v", got)
	}
	plan(true, 2, 1024, hostedCompactionTierTwoFiles-1)
	seed(1024+hostedCompactionTierTwoFiles-1, 1, 3, 500, 100_000, "6", "-compact-1")
	seed(1024+hostedCompactionTierTwoFiles, 1, 3, 500, 100_000, "6", "-compact-1")
	plan(false, 2, 1024, hostedCompactionTierTwoFiles)

	// A byte-capped tier-2 unit can still rewrite before reaching the count.
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id>=1024`)
	seed(2048, 3, 1, 500, hostedCompactionInputBytes, "7", "-compact-1")
	plan(false, 2, 2048, 2)

	// Each sweep unit is capped by its aggregate row count, byte count and fan-in.
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3`)
	seed(3072, 20, 1, 5_000, 120_000, "8", "")
	plan(true, 2, 3072, 9)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id>=3072`)
	seed(4096, 12, 1, 1_000, 3<<20, "9", "")
	plan(true, 2, 4096, 2)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id>=4096`)
	seed(8192, hostedCompactionSweepFiles+1, 1, 500, 60_000, "10", "")
	plan(true, 2, 8192, hostedCompactionSweepFiles)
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
	if got, want := attempts[0].catalogID, SharedNativeCatalogID(registry.source, project); got != want {
		t.Fatalf("claimed catalog ID = %q, want %q", got, want)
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
	hint(db.ExecContext, hostedCompactionTierOneFiles-1)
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
	hint(db.ExecContext, hostedCompactionTierOneFiles)
	due(at, 0)
	finish(attempts[0])
	due(at.Add(hostedCompactionDispatchSpread), 1)
}

func TestSharedPostgresHostedCompactionAgeWake(t *testing.T) {
	t.Parallel()
	db, _ := registryTestDB(t)
	registry := compactionPlanTestRegistry(t, db)
	ctx := t.Context()
	const project = "sparse"
	if _, err := registry.ensure(ctx, project); err != nil {
		t.Fatal(err)
	}
	if err := registry.markReady(ctx, project); err != nil {
		t.Fatal(err)
	}
	at := time.Now().Truncate(time.Millisecond)
	sweep := at.Add(hostedCompactionSweep)
	claim := func(at time.Time, want int) []hostedGroupedCompactionClaim {
		t.Helper()
		_, claims, err := registry.claimHostedCompactionGroup(ctx, at)
		if err != nil || len(claims) != want {
			t.Fatal(claims, err, "want", want)
		}
		return claims
	}
	finish := func(a hostedGroupedCompactionClaim, at time.Time, raw hostedCompactionRawSchedule) {
		t.Helper()
		a.sweep = sweep
		_, result := scheduleHostedCompactionResult(ctx, at, a, hostedCompactionOutcome{raw: raw}, false)
		if err := registry.finishHostedCompactionGroup(ctx, a.ID, at, []hostedCompactionScheduleResult{result}); err != nil {
			t.Fatal(err)
		}
	}
	hint := func() {
		t.Helper()
		if _, err := db.ExecContext(ctx, `SELECT pc_native_note_compaction($1,$2,60)`, registry.source, project); err != nil {
			t.Fatal(err)
		}
	}
	next := func() time.Time {
		t.Helper()
		var ms int64
		if err := db.QueryRowContext(ctx, `SELECT next_attempt FROM pc_native_compaction WHERE source_id=$1 AND project_id=$2`,
			registry.source, project).Scan(&ms); err != nil {
			t.Fatal(err)
		}
		return time.UnixMilli(ms)
	}

	finish(claim(at, 1)[0], at, hostedCompactionRawSchedule{})
	before := time.Now().Truncate(time.Millisecond)
	hint()
	due := next()
	if due.Before(before.Add(hostedCompactionTierOneAge)) || due.After(time.Now().Add(hostedCompactionTierOneAge)) {
		t.Fatal("age wake was not scheduled", due)
	}
	claim(due.Add(-time.Millisecond), 0)
	first := claim(due, 1)[0]
	if first.threshold {
		t.Fatal("a sparse write reached the count threshold")
	}

	// A new commit can race a planner that only saw the first flush.
	hint()
	claim(due, 0)
	finish(first, due, hostedCompactionRawSchedule{singleton: due})
	recheck := due.Add(hostedCompactionDispatchSpread)
	if !next().Equal(recheck) {
		t.Fatal("new activity on the aged singleton lost its wakeup", next())
	}

	// Without another commit, a singleton in a different partition can idle.
	finish(claim(recheck, 1)[0], recheck, hostedCompactionRawSchedule{singleton: due})
	if !next().Equal(sweep) {
		t.Fatal("singleton was scheduled for repeated age checks", next())
	}
	hint()
	recheck = recheck.Add(hostedCompactionDispatchSpread)
	if !next().Equal(recheck) {
		t.Fatal("new activity did not wake the aged singleton", next())
	}

	// A scan that sees a pair below the age cutoff schedules its exact due time.
	pairDue := recheck.Add(3 * time.Minute)
	finish(claim(recheck, 1)[0], recheck, hostedCompactionRawSchedule{pair: pairDue})
	if !next().Equal(pairDue) {
		t.Fatal("young pair lost its later wakeup", next())
	}
}

func TestSharedPostgresHostedCompactionScheduleUpgrade(t *testing.T) {
	t.Parallel()
	for _, previousVersion := range []int{9, 10} {
		t.Run(strconv.Itoa(previousVersion), func(t *testing.T) {
			t.Parallel()
			db, _ := registryTestDB(t)
			ctx := t.Context()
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
			if previousVersion == 10 {
				if _, err := db.ExecContext(ctx, `
INSERT INTO pc_native_compaction(source_id,project_id,attempt_id,next_attempt,last_attempt,state,sweep_after)
SELECT source_id,project_id,'',$1,0,'ok',$1 FROM pc_native_projects`, time.Now().Add(time.Hour).UnixMilli()); err != nil {
					t.Fatal(err)
				}
			}
			if err := migrateNativeRegistry(ctx, db); err != nil {
				t.Fatal(err)
			}
			r := &postgresNativeRegistry{db: db, source: "upgraded", fingerprint: "fixture"}
			_, attempts, err := r.claimHostedCompactionGroup(ctx, time.Now().Add(hostedCompactionDispatchSpread))
			if err != nil || len(attempts) != 1 || attempts[0].ProjectID != "ready" {
				t.Fatal(attempts, err)
			}
		})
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
