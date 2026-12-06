package lake

import (
	"context"
	"testing"
	"time"
)

func TestSharedPostgresHostedCompactionJobSchedulerReadiness(t *testing.T) {
	t.Parallel()
	db, _ := registryTestDB(t)
	registry := compactionPlanTestRegistry(t, db)
	ctx := t.Context()
	store := &DuckLakeStore{SharedCatalog: db, registry: registry}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	// The control migrations are owned by the service. These fixtures
	// implement the queue and deletion-lock contracts used by the scheduler.
	exec(`
CREATE TABLE tenants(id text PRIMARY KEY);
CREATE TABLE projects(id text PRIMARY KEY,tenant_id text REFERENCES tenants(id));
CREATE TABLE tenant_deletions(tenant_id text PRIMARY KEY);
CREATE TABLE project_deletions(project_id text PRIMARY KEY);
CREATE TABLE hosted_jobs(id text PRIMARY KEY,project_id text REFERENCES projects(id),kind text,unit_key text,input_ref text,state text DEFAULT 'pending');
CREATE UNIQUE INDEX hosted_jobs_active_unit ON hosted_jobs(project_id,kind,unit_key) WHERE state<>'done';
CREATE FUNCTION lock_hosted_direct_projects(project_ids text[]) RETURNS text[]
LANGUAGE sql VOLATILE AS $$
 WITH tenants_locked AS MATERIALIZED (
  SELECT t.id FROM tenants t WHERE t.id IN (SELECT p.tenant_id FROM projects p WHERE p.id=ANY(project_ids))
  ORDER BY t.id FOR SHARE SKIP LOCKED
 )
 SELECT ARRAY(SELECT p.id FROM projects p JOIN tenants_locked t ON t.id=p.tenant_id
 WHERE p.id=ANY(project_ids) ORDER BY p.id FOR SHARE OF p SKIP LOCKED);
$$;
INSERT INTO tenants VALUES('tenant');
INSERT INTO projects SELECT 'due-'||n,'tenant' FROM generate_series(1,129) n;
INSERT INTO projects SELECT id,'tenant' FROM unnest(ARRAY['hint','idle','racing','below','backoff','late','sticky']) id;
CREATE SCHEMA pc_lake_ready;
CREATE TABLE pc_lake_ready.ducklake_table(table_id bigint,table_name text,end_snapshot bigint);
CREATE TABLE pc_lake_ready.ducklake_snapshot(snapshot_id bigint,snapshot_time timestamptz);
CREATE TABLE pc_lake_ready.ducklake_data_file(
 table_id bigint,data_file_id bigint,begin_snapshot bigint,end_snapshot bigint,file_size_bytes bigint,record_count bigint,
 partition_id bigint,path text,partial_max bigint,file_format text,encryption_key text,mapping_id bigint);
CREATE TABLE pc_lake_ready.ducklake_file_partition_value(table_id bigint,data_file_id bigint,partition_key_index bigint,partition_value text);
CREATE TABLE pc_lake_ready.ducklake_partition_info(table_id bigint,partition_id bigint,end_snapshot bigint);
CREATE TABLE pc_lake_ready.ducklake_delete_file(table_id bigint,data_file_id bigint,end_snapshot bigint);
CREATE TABLE pc_lake_ready.ducklake_metadata(key text,value text,scope text);
CREATE TABLE pc_lake_ready.ducklake_column(table_id bigint,column_id bigint,column_name text,end_snapshot bigint);
CREATE TABLE pc_lake_ready.ducklake_file_column_stats(table_id bigint,data_file_id bigint,column_id bigint,min_value text,max_value text,min_is_exact boolean,max_is_exact boolean);
INSERT INTO pc_lake_ready.ducklake_table VALUES(2,'heads',NULL);
INSERT INTO pc_lake_ready.ducklake_snapshot VALUES (1,clock_timestamp());
INSERT INTO pc_lake_ready.ducklake_data_file
 SELECT 2,g,1,NULL,16000,60,NULL,g::text||'.parquet',NULL,'parquet',NULL,NULL
 FROM generate_series(1,16) g;
CREATE SCHEMA pc_lake_idle;
CREATE VIEW pc_lake_idle.ducklake_table AS SELECT * FROM pc_lake_ready.ducklake_table;
CREATE VIEW pc_lake_idle.ducklake_snapshot AS SELECT * FROM pc_lake_ready.ducklake_snapshot;
CREATE VIEW pc_lake_idle.ducklake_data_file AS SELECT * FROM pc_lake_ready.ducklake_data_file WHERE data_file_id<16;
CREATE VIEW pc_lake_idle.ducklake_file_partition_value AS SELECT * FROM pc_lake_ready.ducklake_file_partition_value;
CREATE VIEW pc_lake_idle.ducklake_partition_info AS SELECT * FROM pc_lake_ready.ducklake_partition_info;
CREATE VIEW pc_lake_idle.ducklake_delete_file AS SELECT * FROM pc_lake_ready.ducklake_delete_file;
CREATE VIEW pc_lake_idle.ducklake_metadata AS SELECT * FROM pc_lake_ready.ducklake_metadata;
CREATE VIEW pc_lake_idle.ducklake_column AS SELECT * FROM pc_lake_ready.ducklake_column;
CREATE VIEW pc_lake_idle.ducklake_file_column_stats AS SELECT * FROM pc_lake_ready.ducklake_file_column_stats;
CREATE SCHEMA pc_lake_sticky;
CREATE VIEW pc_lake_sticky.ducklake_table AS SELECT * FROM pc_lake_ready.ducklake_table;
CREATE VIEW pc_lake_sticky.ducklake_snapshot AS SELECT * FROM pc_lake_ready.ducklake_snapshot;
CREATE TABLE pc_lake_sticky.ducklake_data_file AS SELECT * FROM pc_lake_ready.ducklake_data_file;
INSERT INTO pc_lake_sticky.ducklake_data_file VALUES(2,17,1,NULL,16000,60,NULL,'17.parquet',NULL,'parquet',NULL,NULL);
CREATE VIEW pc_lake_sticky.ducklake_file_partition_value AS SELECT * FROM pc_lake_ready.ducklake_file_partition_value;
CREATE VIEW pc_lake_sticky.ducklake_partition_info AS SELECT * FROM pc_lake_ready.ducklake_partition_info;
CREATE TABLE pc_lake_sticky.ducklake_delete_file AS SELECT * FROM pc_lake_ready.ducklake_delete_file;
INSERT INTO pc_lake_sticky.ducklake_delete_file VALUES(2,17,NULL);
CREATE VIEW pc_lake_sticky.ducklake_metadata AS SELECT * FROM pc_lake_ready.ducklake_metadata;
CREATE VIEW pc_lake_sticky.ducklake_column AS SELECT * FROM pc_lake_ready.ducklake_column;
CREATE VIEW pc_lake_sticky.ducklake_file_column_stats AS SELECT * FROM pc_lake_ready.ducklake_file_column_stats;`)
	// Share synthetic inventories so this test measures planning
	// every due schedule, not the cost of provisioning 135 physical catalogs.
	exec(`INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready)
SELECT $1::text,id,CASE WHEN id IN ('idle','racing') THEN 'idle' WHEN id='sticky' THEN 'sticky' ELSE 'ready' END,1 FROM projects`, registry.source)
	at := time.Now().UTC().Truncate(time.Millisecond)
	future := at.Add(time.Hour).UnixMilli()
	exec(`INSERT INTO pc_native_compaction(source_id,project_id,attempt_id,state,last_attempt,next_attempt,sweep_after,pending_files)
SELECT source_id,project_id,'',CASE WHEN project_id='backoff' THEN 'failed' ELSE 'ok' END,0,
 CASE WHEN project_id LIKE 'due-%' THEN $1::bigint ELSE $2::bigint END,$2::bigint,
 CASE WHEN project_id IN ('late','below') THEN 15 ELSE 16 END
FROM pc_native_projects`, at.UnixMilli(), future)
	exec(`UPDATE pc_native_compaction SET native_pending=true WHERE project_id='sticky'`)
	// A publication is in flight on a no-op inventory. The planner cannot
	// wait on or erase its newer hint; its update must skip the locked row.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE pc_native_compaction SET pending_weight=123 WHERE project_id='racing'`); err != nil {
		t.Fatal(err)
	}
	schedule := func(at time.Time) {
		t.Helper()
		bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if err := store.ScheduleHostedCompactionJobs(bounded, at); err != nil {
			t.Fatal(err)
		}
	}
	schedule(at)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	jobs := func(want int) {
		t.Helper()
		var count, ready int
		if err := db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE jsonb_array_length(input_ref::jsonb->'file_ids')=16) FROM hosted_jobs`).Scan(&count, &ready); err != nil || count != want || ready != want {
			t.Fatalf("queued %d jobs (%d exact sixteen-file groups), want %d: %v", count, ready, want, err)
		}
	}
	jobs(131) // all 129 due schedules plus the two ready future-deadline hints
	for _, project := range []string{"hint", "racing", "idle", "below", "backoff", "late"} {
		var next, pending, weight int64
		if err := db.QueryRowContext(ctx, `SELECT next_attempt,pending_files,pending_weight FROM pc_native_compaction WHERE project_id=$1`, project).Scan(&next, &pending, &weight); err != nil {
			t.Fatal(err)
		}
		switch project {
		case "idle":
			var pair time.Time
			if err := db.QueryRowContext(ctx, `SELECT snapshot_time FROM pc_lake_idle.ducklake_snapshot`).Scan(&pair); err != nil {
				t.Fatal(err)
			}
			if pending != 0 || next != pair.Add(hostedCompactionTierOneAge).UnixMilli() {
				t.Fatalf("no-op not rescheduled: pending=%d next=%d", pending, next)
			}
		case "racing":
			if pending != 16 || next != future || weight != 123 {
				t.Fatalf("in-flight publication hint was changed: pending=%d weight=%d next=%d", pending, weight, next)
			}
		case "late", "below":
			if pending != 15 || next != future {
				t.Fatalf("below-threshold hint was changed: pending=%d next=%d", pending, next)
			}
		default:
			if pending != 16 || next != future {
				t.Fatalf("%s hint was changed: pending=%d next=%d", project, pending, next)
			}
		}
	}
	var nextRun time.Time
	if err := db.QueryRowContext(ctx, `SELECT next_run FROM pc_native_job_scheduler WHERE source_id=$1`, registry.source).Scan(&nextRun); err != nil || !nextRun.Equal(at.Add(20*time.Second)) {
		t.Fatalf("wrong durable next tick: %v %v", nextRun, err)
	}
	exec(`UPDATE pc_native_compaction SET pending_files=16 WHERE project_id='late'`)
	schedule(at.Add(19 * time.Second))
	jobs(131)
	schedule(at.Add(20 * time.Second))
	jobs(132)
	// The row skipped while its publication was in flight now reschedules.
	var pending int
	if err := db.QueryRowContext(ctx, `SELECT pending_files FROM pc_native_compaction WHERE project_id='racing'`).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("no-op racing hint was not processed on the next tick: %d %v", pending, err)
	}

	// The active delete belongs to a separate file; a native continuation
	// must not hide the sixteen compatible files. Once the direct commit
	// has retired those inputs and retained the marker, native work is due.
	var native bool
	if err := db.QueryRowContext(ctx, `SELECT native_pending FROM pc_native_compaction WHERE project_id='sticky'`).Scan(&native); err != nil || !native {
		t.Fatalf("direct plan cleared native continuation: %v %v", native, err)
	}
	exec(`UPDATE hosted_jobs SET state='done' WHERE project_id='sticky'`)
	exec(`UPDATE pc_lake_sticky.ducklake_data_file SET end_snapshot=2 WHERE data_file_id<=16`)
	exec(`UPDATE pc_native_compaction SET next_attempt=$1,pending_files=0 WHERE project_id='sticky'`, at.Add(40*time.Second).UnixMilli())
	schedule(at.Add(40 * time.Second))
	var reason string
	if err := db.QueryRowContext(ctx, `SELECT (input_ref::jsonb)->>'native_reason' FROM hosted_jobs WHERE project_id='sticky' AND state='pending'`).Scan(&reason); err != nil || reason != "native_inventory" {
		t.Fatalf("remaining native delete did not queue after direct inputs drained: %q %v", reason, err)
	}
}
