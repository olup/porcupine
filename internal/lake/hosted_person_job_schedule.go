package lake

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// A period with this many newer link rows is eligible even if normal
// compaction is already finished. Link file row counts are a conservative
// upper bound; no event or identity payload is read by the scheduler.
const hostedPersonSquashOverrideThreshold = 1024

func (s *DuckLakeStore) ScheduleHostedSquashJobs(ctx context.Context, at time.Time) error {
	if s.Config.Encrypted {
		return nil
	}
	if s.SharedCatalog == nil {
		return ErrHostedProjectNotReady
	}
	_, err := s.SharedCatalog.ExecContext(ctx, `
SELECT pc_native_schedule_person_squash_jobs($1,$2,$3,$4,$5,$6)`, pgx.QueryExecModeExec,
		s.Config.SharedSourceID, at.UTC(), int64(hostedPersonSquashOverrideThreshold),
		int64(directClosedCompactionInputBytes), int64(directClosedCompactionMaxRows), int64(directClosedCompactionMaxFiles))
	return err
}

const hostedPersonJobScheduleRegistryStep = `
CREATE TABLE pc_native_person_job_scheduler (
 source_id text PRIMARY KEY REFERENCES pc_native_sources(source_id),
 next_run timestamptz NOT NULL,
 last_project text NOT NULL DEFAULT '');

CREATE FUNCTION pc_native_schedule_person_squash_jobs(
 source_key text, at_time timestamptz, override_threshold bigint,
 max_bytes bigint, max_rows bigint, max_files bigint
) RETURNS void LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
 candidate record;
 inventory record;
 schema_name text;
 plans jsonb := '[]';
 locked_projects text[];
 planning_deadline timestamptz;
 cursor_project text;
BEGIN
 IF to_regclass(format('%I.hosted_jobs',current_schema())) IS NULL THEN RETURN; END IF;
 -- One source-wide pass per minute. Do not hold the ordinary compaction
 -- scheduler's lock, or any capture/publication lock during planning.
 IF NOT pg_try_advisory_xact_lock(hashtextextended('porcupine-person-job-scheduler:'||source_key,0)) THEN RETURN; END IF;
 INSERT INTO pc_native_person_job_scheduler(source_id,next_run) VALUES(source_key,at_time+interval '1 minute')
 ON CONFLICT(source_id) DO UPDATE SET next_run=excluded.next_run WHERE pc_native_person_job_scheduler.next_run<=at_time
 RETURNING last_project INTO cursor_project;
 IF NOT FOUND THEN RETURN; END IF;

 planning_deadline:=clock_timestamp()+interval '3 seconds';
 FOR candidate IN
  SELECT p.project_id,p.catalog_id,s.unsafe_after
  FROM pc_native_person_index_state s JOIN pc_native_projects p USING(source_id,project_id)
  JOIN pc_native_hosted_streams h USING(source_id,project_id)
  JOIN projects c ON c.id=p.project_id
  WHERE p.source_id=source_key AND p.ready=1 AND p.deleted=0 AND NOT p.direct_uploads_sealed
    AND s.next_idx>1 AND s.stream_id=h.stream_id AND h.state='open' AND h.identity_ready
    AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=c.id)
    AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=c.tenant_id)
     AND NOT EXISTS(SELECT 1 FROM hosted_jobs j WHERE j.project_id=p.project_id
      AND j.kind='squash' AND j.state<>'done')
  ORDER BY p.project_id<=cursor_project,p.project_id
 LOOP
  EXIT WHEN clock_timestamp()>=planning_deadline;
  cursor_project:=candidate.project_id;
  schema_name:='pc_lake_'||replace(candidate.catalog_id,'-','');
  BEGIN
   -- A final-month file's path includes the pinned identity snapshot.
   -- Count later link file rows once per distinct version, not per event.
   -- An unsafe replacement of the old link state forces a fresh resolution.
   -- A bounded unit never crosses the native calendar month partition.
   FOR inventory IN EXECUTE format($q$
    WITH events AS MATERIALIZED (
      SELECT d.data_file_id,d.file_size_bytes,d.record_count,d.partition_id,
        substring(d.path FROM '-person(?:-bucket)?(?:-full)?-v1-([0-9]{1,19})(?:-props-v1-[A-Za-z0-9_.-]+)?-period-4[.]parquet$')::numeric AS version
      FROM %1$I.ducklake_data_file d JOIN %1$I.ducklake_table t USING(table_id)
      WHERE t.table_name='current_events' AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL
       AND d.file_format='parquet' AND d.mapping_id IS NULL AND d.encryption_key IS NULL
       AND d.file_size_bytes BETWEEN 1 AND $3 AND d.record_count BETWEEN 1 AND $4
       AND d.path ~ '-person(-bucket)?(-full)?-v1-[0-9]+(-props-v1-[A-Za-z0-9_.-]+)?-period-4[.]parquet$'
       AND d.partition_id IS NOT NULL
       AND NOT EXISTS(SELECT 1 FROM %1$I.ducklake_delete_file x WHERE x.data_file_id=d.data_file_id)
    ), links AS MATERIALIZED (
      SELECT d.begin_snapshot,sum(d.record_count)::numeric AS rows
      FROM %1$I.ducklake_data_file d JOIN %1$I.ducklake_table t USING(table_id)
      WHERE t.table_name='identity_links' AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL
      GROUP BY d.begin_snapshot
    ), dirty_versions AS MATERIALIZED (
     SELECT v.version FROM (SELECT DISTINCT version FROM events WHERE version IS NOT NULL) v
      WHERE v.version<$1 OR (SELECT coalesce(sum(l.rows),0) FROM links l WHERE l.begin_snapshot>v.version)>=$2
    ), metadata AS (
     SELECT e.*,p.year,p.month, p.year||'-'||lpad(p.month,2,'0') AS period
     FROM events e JOIN dirty_versions v USING(version)
     JOIN LATERAL (
      SELECT max(partition_value) FILTER(WHERE partition_key_index=0) AS year,
             max(partition_value) FILTER(WHERE partition_key_index=1) AS month
      FROM %1$I.ducklake_file_partition_value x
      WHERE x.data_file_id=e.data_file_id
      HAVING count(*)=2
     ) p ON true
     WHERE CASE WHEN p.year ~ '^[0-9]{1,4}$' THEN p.year::integer END BETWEEN 1 AND 9999
       AND p.month ~ '^([1-9]|1[012])$'
    ), ranked AS (
     SELECT *, row_number() OVER period AS rank,
         sum(file_size_bytes) OVER period AS bytes_so_far,
         sum(record_count) OVER period AS rows_so_far
     FROM metadata
     WINDOW period AS (PARTITION BY partition_id,period ORDER BY data_file_id)
    )
    SELECT period, jsonb_agg(data_file_id ORDER BY data_file_id) AS file_ids,
     sum(file_size_bytes)::bigint AS bytes
    FROM ranked
    WHERE rank<=$5 AND bytes_so_far<=$3 AND rows_so_far<=$4
      AND make_date(year::integer,month::integer,1)+interval '1 month'<=($6::timestamptz AT TIME ZONE 'UTC')
    GROUP BY partition_id,period
    ORDER BY period
    LIMIT 64
   $q$,schema_name) USING candidate.unsafe_after,override_threshold,max_bytes,max_rows,max_files,at_time
   LOOP
    plans:=plans||jsonb_build_array(jsonb_build_object('project',candidate.project_id,'period',inventory.period,'files',inventory.file_ids,'bytes',inventory.bytes));
   END LOOP;
  EXCEPTION WHEN undefined_table OR undefined_column THEN
   -- A ready legacy catalog may not support direct compaction. Its ordinary
   -- native maintenance path remains authoritative.
   CONTINUE;
  END;
 END LOOP;

 UPDATE pc_native_person_job_scheduler SET last_project=cursor_project WHERE source_id=source_key;
 SELECT lock_hosted_direct_projects(ARRAY(SELECT DISTINCT item->>'project' FROM jsonb_array_elements(plans) item))
 INTO locked_projects;
 INSERT INTO hosted_jobs(id,project_id,kind,unit_key,period_key,input_ref)
 SELECT gen_random_uuid()::text,p.project_id,'squash','person-month:'||(item->>'period'),item->>'period',
    jsonb_build_object('table','current_events','tier',4,'file_ids',item->'files','bytes',(item->>'bytes')::bigint)::text
 FROM jsonb_array_elements(plans) item
 JOIN pc_native_projects p ON p.source_id=source_key AND p.project_id=item->>'project'
 JOIN projects c ON c.id=p.project_id
 WHERE p.ready=1 AND p.deleted=0 AND p.project_id=ANY(locked_projects)
   AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=c.id)
   AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=c.tenant_id)
 ORDER BY p.project_id COLLATE "C",item->>'period'
 ON CONFLICT(project_id,kind,unit_key) WHERE state<>'done' DO NOTHING;
END $$;`
