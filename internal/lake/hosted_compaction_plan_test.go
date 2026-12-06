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
	at := time.Date(2026, time.December, 16, 14, 0, 0, 0, time.UTC)
	key := ProjectWriteKey{SourceID: registry.source, ProjectID: "tiers"}
	catalog, err := registry.ensure(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.markReady(ctx, key.ProjectID); err != nil {
		t.Fatal(err)
	}
	schema := `"` + SharedNativeSchema(catalog.CatalogID) + `"`
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS `+schema+` CASCADE`) })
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
CREATE TABLE ` + schema + `.ducklake_column(table_id bigint,column_id bigint,column_name text,end_snapshot bigint);
CREATE TABLE ` + schema + `.ducklake_file_column_stats(table_id bigint,data_file_id bigint,column_id bigint,
 min_value text,max_value text,min_is_exact boolean,max_is_exact boolean);
INSERT INTO ` + schema + `.ducklake_table VALUES(1,'current_events',NULL),(2,'heads',NULL);
INSERT INTO ` + schema + `.ducklake_column VALUES(1,1,'event_time',NULL);
INSERT INTO ` + schema + `.ducklake_partition_info VALUES(1,1,NULL);`)
	exec(`INSERT INTO `+schema+`.ducklake_snapshot VALUES (1,$1),(2,$2),(3,$3)`,
		at.Add(-2*time.Hour), at.Add(-hostedCompactionEventAge+time.Minute), at)
	seed := func(start, count, begin, rows, size int, month, suffix, minimum, maximum string) {
		t.Helper()
		exec(`INSERT INTO `+schema+`.ducklake_data_file
 SELECT 1,g,$3,NULL,$4,$5,1,'ducklake-00000000-0000-7000-8000-'||lpad(g::text,12,'0')||$6,NULL,'parquet',NULL,NULL
 FROM generate_series($1::bigint,$2::bigint) g`, start, start+count-1, begin, size, rows, suffix+".parquet")
		exec(`INSERT INTO `+schema+`.ducklake_file_partition_value
 SELECT 1,g,k,CASE WHEN k=0 THEN '2026' ELSE $3 END
 FROM generate_series($1::bigint,$2::bigint) g CROSS JOIN generate_series(0,1) k`, start, start+count-1, month)
		exec(`INSERT INTO `+schema+`.ducklake_file_column_stats
 SELECT 1,g,1,$3,$4,true,true FROM generate_series($1::bigint,$2::bigint) g`, start, start+count-1, minimum, maximum)
	}
	retire := func() {
		t.Helper()
		exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE end_snapshot IS NULL`)
	}
	plan := func(sweep bool, tier int, ids ...int64) hostedCompactionRawSchedule {
		t.Helper()
		unit, raw, err := registry.planHostedCompaction(ctx, catalog.CatalogID, at, sweep)
		if err != nil {
			t.Fatal(err)
		}
		if unit.tier != tier || (tier > 0 && unit.table != "current_events") || !slices.Equal(unit.fileIDs, ids) {
			t.Fatalf("planned %#v, want tier %d files %v", unit, tier, ids)
		}
		return raw
	}
	seed(1, hostedCompactionTierOneFiles-1, 2, 60, 16000, "12", "", "2026-12-16 11:02:00+00", "2026-12-16 11:59:00+00")
	seed(65, 1, 1, 60, 16000, "12", "", "2026-12-16 12:00:00+00", "2026-12-16 12:30:00+00")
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

	// Both wakeups remain available to the existing scheduler.
	raw := plan(false, 0)
	if !raw.pair.Equal(at.Add(time.Minute)) || !raw.singleton.Equal(at.Add(-2*time.Hour+hostedCompactionEventAge)) {
		t.Fatal("wrong hourly wakeups", raw)
	}
	seed(hostedCompactionTierOneFiles, 1, 2, 60, 16000, "12", "", "2026-12-16 11:15:00+00", "2026-12-16 11:45:00+00")
	var ids []int64
	for i := 1; i <= hostedCompactionTierOneFiles; i++ {
		ids = append(ids, int64(i))
	}
	plan(false, 1, ids...)
	retire()

	// Closed day, closed week, and closed month; a small quiet day waits for its week.
	seed(100, 1, 1, 1000, hostedCompactionSmallBytes, "12", "-period-1", "2026-12-15 08:00:00+00", "2026-12-15 08:59:00+00")
	plan(false, 2, 100)
	retire()
	seed(101, 1, 1, 1000, 1000, "12", "-period-1", "2026-12-15 08:00:00+00", "2026-12-15 08:59:00+00")
	raw = plan(false, 0)
	if want := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC); !raw.pair.Equal(want) {
		t.Fatal(raw, want)
	}
	retire()
	seed(102, 1, 1, 1000, hostedCompactionSmallBytes, "12", "-period-2", "2026-12-07 00:00:00+00", "2026-12-07 23:59:00+00")
	plan(false, 3, 102)
	retire()
	// The first UTC week of a month is clipped to its physical partition.
	seed(110, 1, 1, 500, 4<<20, "12", "-period-2", "2026-12-01 01:00:00+00", "2026-12-01 02:00:00+00")
	seed(111, 1, 1, 500, 4<<20, "12", "-period-2", "2026-12-06 22:00:00+00", "2026-12-06 23:00:00+00")
	seed(112, 1, 1, 500, 4<<20, "12", "-period-2", "2026-12-07 01:00:00+00", "2026-12-07 02:00:00+00")
	plan(false, 3, 110, 111)
	retire()
	seed(103, 1, 1, 1000, 1000, "11", "-period-3", "2026-11-02 00:00:00+00", "2026-11-02 01:00:00+00")
	plan(false, 4, 103)
	retire()

	// Legacy files that span days can be promoted as a bounded singleton.
	// Inputs in the same closed month are selected newest first, allowing
	// later units to distinguish old backlog from genuinely new late arrivals.
	seed(104, 1, 1, 65000, 160<<20, "11", "", "2026-11-02 00:00:00+00", "2026-11-28 01:00:00+00")
	seed(105, 1, 2, 65000, 160<<20, "11", "", "2026-11-03 00:00:00+00", "2026-11-27 01:00:00+00")
	plan(false, 4, 105)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET path='105-period-4.parquet',partial_max=2 WHERE data_file_id=105`)
	plan(false, 4, 104)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET path='104-period-4.parquet',partial_max=1 WHERE data_file_id=104`)
	plan(false, 0)
	retire()

	// Closed day and week inputs no longer have the live 100,000-row limit.
	// A large lower-tier file can advance without rewriting a full final file.
	seed(130, 2, 1, 1_000_000, 100<<20, "12", "-period-1", "2026-12-15 08:00:00+00", "2026-12-15 08:59:00+00")
	plan(false, 2, 130, 131)
	retire()
	seed(132, 2, 1, 2_000_000, 80<<20, "12", "-period-2", "2026-12-07 08:00:00+00", "2026-12-07 09:00:00+00")
	seed(134, 1, 1, 10, 1000, "12", "-period-2", "2026-12-07 10:00:00+00", "2026-12-07 11:00:00+00")
	seed(135, 1, 1, 1_000_000, 200<<20, "12", "-period-3", "2026-12-07 08:00:00+00", "2026-12-07 09:00:00+00")
	plan(false, 3, 132, 133)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id IN(132,133)`)
	plan(false, 3, 134)
	retire()
	// Even when the day contains only an already large final output, it must
	// wake when its week closes.
	seed(136, 1, 1, 1_000_000, 160<<20, "12", "-period-2", "2026-12-15 08:00:00+00", "2026-12-15 08:59:00+00")
	raw = plan(false, 0)
	if want := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC); !raw.pair.Equal(want) {
		t.Fatal("large day lost its promotion wake", raw, want)
	}
	retire()

	// Consolidate the old phase-2 outputs already marked as closed periods.
	// At most 128 files fit a unit even if both the byte and row budgets permit
	// more. Simulate the replacement's catalog commit and drain the remaining
	// pair. Neither large finals nor a final singleton should be rewritten.
	seed(1000, directClosedCompactionMaxFiles+2, 1, 10000, 1<<20, "11", "-period-4", "2026-11-02 00:00:00+00", "2026-11-28 01:00:00+00")
	ids = nil
	for i := 1000; i < 1000+directClosedCompactionMaxFiles; i++ {
		ids = append(ids, int64(i))
	}
	plan(false, 4, ids...)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id BETWEEN 1000 AND 1127`)
	seed(1200, 1, 3, 1_280_000, 160<<20, "11", "-closed-v1-period-4", "2026-11-02 00:00:00+00", "2026-11-28 01:00:00+00")
	plan(false, 4, 1128, 1129)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id IN(1128,1129)`)
	// A rewrite may expand and split into multiple undersized outputs. It
	// must still finish the upgrade rather than selecting them forever.
	seed(1201, 1, 3, 10000, 2<<20, "11", "-closed-v1-period-4", "2026-11-02 00:00:00+00", "2026-11-28 01:00:00+00")
	seed(1202, 1, 3, 10000, 2<<20, "11", "-closed-v1-props-v1-cGxhbg-period-4", "2026-11-02 00:00:00+00", "2026-11-28 01:00:00+00")
	exec(`UPDATE ` + schema + `.ducklake_data_file SET path=replace(path,'ducklake-','ducklake-0192d438-4775-7b8f-a5cc-113457906334-') WHERE data_file_id=1202`)
	plan(false, 0)
	// The last small legacy file can join an already upgraded small file.
	seed(1203, 1, 1, 10000, 2<<20, "11", "-period-4", "2026-11-02 00:00:00+00", "2026-11-28 01:00:00+00")
	plan(false, 4, 1203, 1201, 1202)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id IN(1201,1202,1203)`)
	seed(1204, 1, 3, 30000, 6<<20, "11", "-closed-v1-period-4", "2026-11-02 00:00:00+00", "2026-11-28 01:00:00+00")
	plan(false, 0)
	retire()

	// A final month is not rewritten on every late arrival.
	seed(200, 1, 1, 100, 1000, "11", "-period-4", "2026-11-01 00:00:00+00", "2026-11-28 01:00:00+00")
	seed(201, hostedCompactionTierTwoFiles-1, 3, 100, 1000, "11", "", "2026-11-04 00:00:00+00", "2026-11-04 01:00:00+00")
	plan(true, 0)
	// Same-tier upgrades do not pull in fresh late events below the threshold.
	seed(199, 1, 1, 100, 1000, "11", "-period-4", "2026-11-01 00:00:00+00", "2026-11-28 01:00:00+00")
	plan(true, 4, 199, 200)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id=199`)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET record_count=200,file_size_bytes=2000 WHERE data_file_id=200`)
	plan(true, 0)
	seed(200+hostedCompactionTierTwoFiles, 1, 3, 100, 1000, "11", "", "2026-11-04 00:00:00+00", "2026-11-04 01:00:00+00")
	ids = nil
	for i := 201; i <= 200+hostedCompactionTierTwoFiles; i++ {
		ids = append(ids, int64(i))
	}
	ids = append(ids, 200)
	plan(true, 4, ids...)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id BETWEEN 201 AND 207`)
	exec(`UPDATE ` + schema + `.ducklake_data_file SET partial_max=3,record_count=900,file_size_bytes=9000 WHERE data_file_id=200`)
	plan(true, 0)
	retire()
	// One large late input crosses the byte threshold, but does not rewrite
	// a full modern output or another final that has already hit its row cap.
	seed(220, 1, 1, 1_000_000, 160<<20, "11", "-closed-v1-period-4", "2026-11-01 00:00:00+00", "2026-11-28 01:00:00+00")
	seed(221, 1, 1, 3_000_000, 8<<20, "11", "-closed-v1-period-4", "2026-11-01 00:00:00+00", "2026-11-28 01:00:00+00")
	seed(222, 1, 3, 10000, hostedCompactionSmallBytes, "11", "", "2026-11-04 00:00:00+00", "2026-11-04 01:00:00+00")
	plan(false, 4, 222)
	retire()

	// A metadata fold must not multiply active file IDs when statistics are
	// absent or ambiguous. Partition metadata still requires exactly year
	// and month; malformed or historical entries cannot create candidates.
	seed(280, 1, 1, 100, 1000, "11", "", "2026-11-01 00:00:00+00", "2026-11-28 01:00:00+00")
	seed(281, 1, 1, 100, 1000, "11", "", "2026-11-01 00:00:00+00", "2026-11-28 01:00:00+00")
	seed(282, 1, 1, 100, 1000, "11", "", "2026-11-01 00:00:00+00", "2026-11-28 01:00:00+00")
	exec(`DELETE FROM ` + schema + `.ducklake_file_column_stats WHERE data_file_id=280`)
	exec(`INSERT INTO ` + schema + `.ducklake_file_column_stats
SELECT * FROM ` + schema + `.ducklake_file_column_stats WHERE data_file_id=281`)
	exec(`UPDATE ` + schema + `.ducklake_file_partition_value SET partition_key_index=0
WHERE data_file_id=282 AND partition_key_index=1`)
	plan(false, 4, 280, 281)
	retire()

	// Partition boundaries and deletions must still isolate candidates.
	seed(300, 1, 1, 500, 1000, "10", "", "2026-10-04 00:00:00+00", "2026-10-04 01:00:00+00")
	seed(301, 1, 1, 500, 1000, "11", "", "2026-11-04 00:00:00+00", "2026-11-04 01:00:00+00")
	exec(`INSERT INTO ` + schema + `.ducklake_delete_file VALUES(1,300,1)`)
	plan(false, 4, 301)
	retire()
	exec(`UPDATE ` + schema + `.ducklake_delete_file SET end_snapshot=NULL`)
	if native, err := registry.hostedCompactionNeedsNative(ctx, catalog.CatalogID, false); err != nil || !native {
		t.Fatal("attached delete was not reserved for native compaction", native, err)
	}

	// Claim-time budget and period anchors are independent of queue order.
	// The same hour may grow, but an adjacent hour cannot enter the unit.
	claimWithPlan := func(planner, table string, tier int, anchors []int64, bytes, rows int64, want ...int64) hostedCompactionUnit {
		t.Helper()
		args := append(hostedCompactionPlanArgs(at, table == "heads" && tier == 3), anchors, tier, bytes, rows, hostedCompactionHeadsRows, table)
		var inv hostedCompactionInventory
		if err := db.QueryRowContext(ctx, strings.ReplaceAll(planner, "meta.", schema+"."),
			directCatalogArgs(args)...).Scan(inv.fields()...); err != nil {
			t.Fatal(err)
		}
		if err := inv.decode(); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(inv.unit.fileIDs, want) {
			t.Fatalf("claim %#v for anchors %v, want %v", inv.unit, anchors, want)
		}
		return inv.unit
	}
	claim := func(table string, tier int, anchors []int64, bytes, rows int64, want ...int64) hostedCompactionUnit {
		return claimWithPlan(hostedCompactionClaimPlanSQL, table, tier, anchors, bytes, rows, want...)
	}
	seed(500, 3, 3, 60, 16000, "12", "", "2026-12-16 11:02:00+00", "2026-12-16 11:59:00+00")
	seed(510, 2, 1, 60, 16000, "12", "", "2026-12-16 12:02:00+00", "2026-12-16 12:59:00+00")
	seed(520, 1, 2, 60, 16000, "12", "", "2026-12-16 11:02:00+00", "2026-12-16 11:59:00+00")
	claim("current_events", 1, []int64{500, 501}, 1<<20, 10000, 500, 501, 502, 520)
	claim("current_events", 1, []int64{500, 501}, 64_000, 10000, 500, 501, 502, 520) // full budget when quarter fits just one
	claim("current_events", 1, []int64{500, 501}, 192_000, 10000, 500, 501, 502)     // quarter fits three
	claim("current_events", 1, []int64{500, 501}, 1<<20, 120, 500, 501)              // row budget
	if unit := claim("current_events", 1, []int64{500, 510}, 1<<20, 10000); unit.table != "" {
		t.Fatalf("cross-period anchors must be stale: %#v", unit)
	}
	if unit := claim("current_events", 1, []int64{500, 501}, 1000, 10000); unit.table != "current_events" {
		t.Fatalf("matching but over-budget anchors are not stale: %#v", unit)
	}
	exec(`UPDATE ` + schema + `.ducklake_data_file SET end_snapshot=3 WHERE data_file_id=501`)
	if unit := claim("current_events", 1, []int64{500, 501}, 1<<20, 10000); unit.table != "" {
		t.Fatalf("retired anchor must be stale: %#v", unit)
	}
	retire()
	seed(600, 1, 1, 1000, hostedCompactionSmallBytes, "12", "-period-1", "2026-12-15 08:00:00+00", "2026-12-15 08:59:00+00")
	claim("current_events", 2, []int64{600}, hostedCompactionUnitBytes, 10000, 600)
	retire()
	// Closed streaming claims bypass the small decoded-workspace limits and
	// select the older final-tier files slated for consolidation.
	seed(640, 4, 1, 200_000, 20<<20, "11", "-period-4", "2026-11-01 00:00:00+00", "2026-11-01 01:00:00+00")
	claim("current_events", 4, []int64{640, 641}, 1<<20, 10_000, 640, 641, 642, 643)
	retire()
	// A 512 MiB child chooses a smaller prefix of closed work; scheduler
	// anchors still match the complete group. A 192 MiB child defers it.
	small := closedCompactionLimitsFor(256<<20, true).sql()
	tiny := closedCompactionLimitsFor(96<<20, true).sql()
	seed(650, 4, 1, 60_000, 6<<20, "11", "-period-2", "2026-11-01 00:00:00+00", "2026-11-01 01:00:00+00")
	claimWithPlan(small, "current_events", 4, []int64{650, 651, 652, 653}, 1<<20, 10000, 650, 651)
	if got := claimWithPlan(tiny, "current_events", 4, []int64{650, 651}, 1<<20, 10000); got.table != "current_events" {
		t.Fatalf("budget failure was mistaken for stale input: %+v", got)
	}
	retire()
	// Small-marker files can advance to higher tiers on the child, but
	// same-tier-only upgrades require the full-budget runner.
	seed(660, 2, 1, 60_000, 6<<20, "11", "-closed-small-v1-period-4", "2026-11-01 00:00:00+00", "2026-11-01 01:00:00+00")
	plan(false, 4, 660, 661)
	claim("current_events", 4, []int64{660, 661}, 1<<20, 10000, 660, 661)
	if got := claimWithPlan(small, "current_events", 4, []int64{660, 661}, 1<<20, 10000); got.table != "current_events" {
		t.Fatalf("small-only upgrade was mistaken for stale input: %+v", got)
	}
	retire()
	seed(670, 2, 1, 60_000, 6<<20, "11", "-closed-small-v1-period-2", "2026-11-01 00:00:00+00", "2026-11-01 01:00:00+00")
	claimWithPlan(small, "current_events", 4, []int64{670, 671}, 1<<20, 10000, 670, 671)
	retire()
	// An hour-spanning flush has a NULL period_start; keep its month scope.
	seed(610, 2, 1, 60, 16000, "12", "", "2026-12-16 10:15:00+00", "2026-12-16 12:00:00+00")
	seed(620, 2, 1, 60, 16000, "12", "", "2026-12-16 10:15:00+00", "2026-12-16 11:00:00+00")
	claim("current_events", 1, []int64{610, 620}, 1<<20, 10000, 610, 611, 620, 621)
	retire()

	// Heads retain their original age- and sweep-based compaction.
	exec(`INSERT INTO ` + schema + `.ducklake_data_file VALUES
 (2,400,1,NULL,1000,50,NULL,'heads-raw-a.parquet',NULL,'parquet',NULL,NULL),
 (2,401,1,NULL,1000,50,NULL,'heads-raw-b.parquet',NULL,'parquet',NULL,NULL),
 (2,402,1,NULL,1000,50,NULL,'heads-compact-2.parquet',NULL,'parquet',NULL,NULL)`)
	for _, sweep := range []bool{false, true} {
		unit, _, err := registry.planHostedCompaction(ctx, catalog.CatalogID, at, sweep)
		tier, want := 1, []int64{400, 401}
		if sweep {
			tier, want = 2, []int64{400, 401, 402}
		}
		if err != nil || unit.table != "heads" || unit.tier != tier || !slices.Equal(unit.fileIDs, want) {
			t.Fatal("heads policy changed", unit, err)
		}
	}
	claim("heads", 1, []int64{400, 401}, 1<<20, 10000, 400, 401)
	claim("heads", 3, []int64{400, 401, 402}, 1<<20, 10000, 400, 401, 402)
	retire()

	// Group prefetch and single-project planning agree, including native gating.
	other := SharedNativeCatalogID(registry.source, "other")
	otherSchema := `"` + SharedNativeSchema(other) + `"`
	exec(`CREATE SCHEMA ` + otherSchema)
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS `+otherSchema+` CASCADE`) })
	for _, table := range []string{"ducklake_table", "ducklake_snapshot", "ducklake_data_file", "ducklake_file_partition_value", "ducklake_partition_info", "ducklake_delete_file", "ducklake_metadata", "ducklake_column", "ducklake_file_column_stats"} {
		exec(`CREATE TABLE ` + otherSchema + `.` + table + ` AS SELECT * FROM ` + schema + `.` + table)
	}
	// Only the second project has pending event files. The first project's
	// attached-delete fallback and empty plan must stay project-scoped.
	exec(`UPDATE `+otherSchema+`.ducklake_data_file SET end_snapshot=NULL,file_size_bytes=$1 WHERE data_file_id=112`, hostedCompactionSmallBytes)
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
		if err != nil || got.unit.table != unit.table || got.unit.tier != unit.tier || got.unit.bytes != unit.bytes || !slices.Equal(got.unit.fileIDs, unit.fileIDs) || got.raw != raw {
			t.Fatalf("grouped inventory %d = %+v, want %+v and %+v: %v", i, got, unit, raw, err)
		}
	}
	if !inventories[0].native.Valid || !inventories[0].native.Bool || inventories[1].native.Valid {
		t.Fatalf("native gating: %+v", inventories)
	}
	if len(inventories[0].unit.fileIDs) != 0 || inventories[1].unit.tier != 3 || !slices.Equal(inventories[1].unit.fileIDs, []int64{112}) {
		t.Fatalf("project scopes crossed: %+v", inventories)
	}
	exec(`DROP SCHEMA ` + otherSchema + ` CASCADE`)
	if got := registry.prefetchHostedCompaction(ctx, claims, at); got != nil {
		t.Fatalf("grouped planner did not defer on missing schema: %+v", got)
	}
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
