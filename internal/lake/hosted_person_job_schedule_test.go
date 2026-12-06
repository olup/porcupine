package lake

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestSharedPostgresPersonSquashSchedule(t *testing.T) {
	t.Parallel()
	db, _ := registryTestDB(t)
	registry := compactionPlanTestRegistry(t, db)
	ctx := t.Context()
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
CREATE TABLE tenants(id text PRIMARY KEY);
CREATE TABLE projects(id text PRIMARY KEY,tenant_id text REFERENCES tenants(id));
CREATE TABLE tenant_deletions(tenant_id text PRIMARY KEY);
CREATE TABLE project_deletions(project_id text PRIMARY KEY);
CREATE TABLE hosted_jobs(id text PRIMARY KEY,project_id text REFERENCES projects(id),kind text,unit_key text,period_key text,input_ref text,state text DEFAULT 'pending');
CREATE UNIQUE INDEX hosted_jobs_active_unit ON hosted_jobs(project_id,kind,unit_key) WHERE state<>'done';
CREATE FUNCTION lock_hosted_direct_projects(project_ids text[]) RETURNS text[]
LANGUAGE sql VOLATILE AS $$ SELECT project_ids $$;
INSERT INTO tenants VALUES('tenant');
INSERT INTO projects VALUES('one','tenant'),('other','tenant');
CREATE SCHEMA pc_lake_one;
CREATE TABLE pc_lake_one.ducklake_table(table_id bigint,table_name text,end_snapshot bigint);
CREATE TABLE pc_lake_one.ducklake_data_file(
 table_id bigint,data_file_id bigint,begin_snapshot bigint,end_snapshot bigint,file_size_bytes bigint,record_count bigint,
 partition_id bigint,path text,file_format text,encryption_key text,mapping_id bigint);
CREATE TABLE pc_lake_one.ducklake_file_partition_value(table_id bigint,data_file_id bigint,partition_key_index bigint,partition_value text);
CREATE TABLE pc_lake_one.ducklake_delete_file(table_id bigint,data_file_id bigint,end_snapshot bigint);
INSERT INTO pc_lake_one.ducklake_table VALUES(1,'current_events',NULL),(2,'identity_links',NULL);
-- File 1 and 2 have stale identity versions but different periods; file 3
-- already resolved the additions. File 4 is pending delete, 5 is unmarked.
INSERT INTO pc_lake_one.ducklake_data_file VALUES
(1,1,40,NULL,1000,8,1,'ducklake-1-closed-v1-person-v1-30-props-v1-plan-period-4.parquet','parquet',NULL,NULL),
(1,2,40,NULL,1000,8,1,'ducklake-2-closed-v1-person-bucket-full-v1-30-period-4.parquet','parquet',NULL,NULL),
(1,3,55,NULL,1000,8,1,'ducklake-3-closed-v1-person-v1-50-period-4.parquet','parquet',NULL,NULL),
(1,4,40,NULL,1000,8,1,'ducklake-4-closed-v1-person-v1-30-period-4.parquet','parquet',NULL,NULL),
(1,5,40,NULL,1000,8,1,'ducklake-5-closed-v1-period-4.parquet','parquet',NULL,NULL),
(2,6,45,NULL,1000,2000,NULL,'links.parquet','parquet',NULL,NULL);
INSERT INTO pc_lake_one.ducklake_file_partition_value
SELECT 1,g,k,CASE WHEN k=0 THEN '2026' WHEN g=2 THEN '10' ELSE '11' END
FROM generate_series(1,5) g CROSS JOIN generate_series(0,1) k;
INSERT INTO pc_lake_one.ducklake_delete_file VALUES(1,4,NULL);
CREATE SCHEMA pc_lake_other;
CREATE TABLE pc_lake_other.ducklake_table AS SELECT * FROM pc_lake_one.ducklake_table;
CREATE TABLE pc_lake_other.ducklake_data_file AS
SELECT * FROM pc_lake_one.ducklake_data_file WHERE table_id=1;
CREATE TABLE pc_lake_other.ducklake_file_partition_value AS SELECT * FROM pc_lake_one.ducklake_file_partition_value;
CREATE TABLE pc_lake_other.ducklake_delete_file AS SELECT * FROM pc_lake_one.ducklake_delete_file;
`)
	exec(`INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready)
SELECT $1,id,id,1 FROM projects`, registry.source)
	exec(`INSERT INTO pc_native_hosted_streams
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,generation,state,next_effect_seq,ack_effect_seq,identity_ready)
SELECT source_id,project_id,catalog_id,'stream',0,'',0,'open',0,0,true FROM pc_native_projects`)
	exec(`INSERT INTO pc_native_person_index_state(source_id,project_id,stream_id,next_idx)
SELECT source_id,project_id,stream_id,2 FROM pc_native_hosted_streams`)
	store := &DuckLakeStore{SharedCatalog: db, registry: registry, Config: DuckLakeConfig{SharedSourceID: registry.source}}
	at := time.Date(2026, time.December, 6, 12, 0, 0, 0, time.UTC)
	schedule := func(at time.Time) {
		t.Helper()
		if err := store.ScheduleHostedSquashJobs(ctx, at); err != nil {
			t.Fatal(err)
		}
	}
	assertJobs := func(want map[string][]int64) {
		t.Helper()
		rows, err := db.QueryContext(ctx, `SELECT project_id,period_key,input_ref FROM hosted_jobs WHERE kind='squash' AND state<>'done'`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		got := make(map[string][]int64)
		for rows.Next() {
			var project, period, input string
			if err := rows.Scan(&project, &period, &input); err != nil {
				t.Fatal(err)
			}
			var ref hostedCompactionInputRef
			if err := json.Unmarshal([]byte(input), &ref); err != nil || ref.Table != "current_events" || ref.Tier != 4 {
				t.Fatalf("invalid squash input %q: %v", input, err)
			}
			got[project+":"+period] = ref.FileIDs
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("scheduled %v, want %v", got, want)
		}
	}
	schedule(at)
	want := map[string][]int64{"one:2026-10": {2}, "one:2026-11": {1}}
	assertJobs(want)
	schedule(at.Add(20 * time.Second))
	assertJobs(want) // throttle and idempotence
	exec(`UPDATE pc_native_person_index_state SET unsafe_after=35 WHERE project_id='other'`)
	exec(`INSERT INTO project_deletions VALUES('other')`)
	schedule(at.Add(time.Minute))
	assertJobs(want) // fenced project excluded despite unsafe identity
	exec(`DELETE FROM project_deletions WHERE project_id='other'`)
	schedule(at.Add(2 * time.Minute))
	want["other:2026-10"], want["other:2026-11"] = []int64{2}, []int64{1}
	assertJobs(want)
	// Emulate completed rewrites: a period that is now at the newer identity
	// snapshot must no longer be considered dirty.
	exec(`UPDATE hosted_jobs SET state='done'`)
	exec(`UPDATE pc_lake_one.ducklake_data_file SET path=replace(path,'v1-30','v1-55');
UPDATE pc_lake_other.ducklake_data_file SET path=replace(path,'v1-30','v1-55')`)
	schedule(at.Add(3 * time.Minute))
	assertJobs(map[string][]int64{})
}
