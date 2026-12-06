package lake

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// ScheduleHostedCompactionJobs uses durable, indexed deadlines and publication
// hints. The scheduler alone plans and queues work; publication is unchanged.
func (s *DuckLakeStore) ScheduleHostedCompactionJobs(ctx context.Context, at time.Time) error {
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok {
		return ErrHostedProjectNotReady
	}
	if s.SharedCatalog == nil {
		return errors.New("shared native catalog unavailable")
	}
	args := []any{registry.source, at.UTC(), hostedCompactionJobPlanSQL, hostedCompactionNeedsNativeSQL, s.Config.Encrypted, hostedMergeFileSize, hostedCompactionGroupBytes}
	limits := hostedCompactionPlanArgs(at, false)
	// The sweep argument varies by candidate; the other planner limits are
	// common across this scheduler pass.
	args = append(args, limits[:7]...)
	args = append(args, limits[8:]...)
	_, err := s.SharedCatalog.ExecContext(ctx, `SELECT pc_native_schedule_compaction_jobs(
$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)`,
		append([]any{pgx.QueryExecModeExec}, args...)...)
	return err
}

// Append-only replacement for the original publication-trigger migration.
// Registry-only deployments do not have a hosted queue.
const hostedCompactionSchedulerRegistryStep = `
DROP TRIGGER pc_native_compaction_job_threshold_insert ON pc_native_compaction;
DROP TRIGGER pc_native_compaction_job_threshold_update ON pc_native_compaction;
DROP FUNCTION pc_native_enqueue_compaction_threshold();
DROP FUNCTION pc_native_schedule_compaction_jobs(text,timestamptz);
DROP FUNCTION pc_native_enqueue_compaction_jobs(text,text,bigint);

-- The old scheduler queued unplanned work. Pending legacy hints can be
-- discarded and rebuilt from the still-durable compaction schedule.
DO $$
BEGIN
 IF to_regclass(format('%I.hosted_jobs',current_schema())) IS NOT NULL THEN
  DELETE FROM hosted_jobs WHERE kind='compact' AND unit_key='native-compaction'
    AND state='pending' AND input_ref='';
 END IF;
END $$;

CREATE FUNCTION pc_native_schedule_compaction_jobs(
 source_key text, at_time timestamptz, planner text, native_planner text,
 encrypted boolean, merge_file_size bigint, group_bytes bigint,
 input_bytes bigint, unit_bytes bigint, events_rows bigint, heads_rows bigint,
 tier_one_files bigint, raw_age timestamptz, tier_two_files bigint,
 sweep_age timestamptz, sweep_files bigint, sweep_bytes bigint, sweep_events bigint, sweep_heads bigint
) RETURNS void LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
 candidate record;
 inventory record;
 needed boolean;
 catalog_prefix text;
 sweep boolean;
 plans jsonb := '[]';
 idle jsonb := '[]';
 sweep_ms bigint;
 signed_hash bigint;
 sweep_offset_ms bigint;
 due_ms bigint := floor(extract(epoch FROM at_time)*1000)::bigint;
 locked_projects text[];
BEGIN
 IF to_regclass(format('%I.hosted_jobs',current_schema())) IS NULL THEN RETURN; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended('porcupine-job-scheduler:'||source_key,0));
 INSERT INTO pc_native_job_scheduler(source_id,next_run) VALUES(source_key,at_time+interval '1 minute')
 ON CONFLICT(source_id) DO UPDATE SET next_run=excluded.next_run WHERE pc_native_job_scheduler.next_run<=at_time;
 IF NOT FOUND THEN RETURN; END IF;

 -- Plan against a bounded batch of indexed due projects without locking
 -- their publication schedules. A busy source cannot run a planner from
 -- the train or hold a train's schedule rows while inventory is scanned.
 FOR candidate IN
  SELECT c.*,c.xmin::text AS version,p.catalog_id
  FROM pc_native_compaction c JOIN pc_native_projects p USING(source_id,project_id)
  JOIN projects control_project ON control_project.id=p.project_id
  WHERE c.source_id=source_key AND c.next_attempt<=due_ms AND p.ready=1 AND p.deleted=0
    AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=control_project.id)
    AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=control_project.tenant_id)
    AND NOT EXISTS(SELECT 1 FROM hosted_jobs j WHERE j.project_id=c.project_id
      AND j.kind='compact' AND j.unit_key='native-compaction' AND j.state<>'done')
  ORDER BY c.last_attempt,c.project_id LIMIT 128
 LOOP
  catalog_prefix := format('%I.', 'pc_lake_'||replace(candidate.catalog_id,'-',''));
  sweep := candidate.sweep_after<=due_ms;
  needed := false;
  -- Unexpected catalog layouts remain on the native compatibility path.
  -- Other SQL errors must abort the scheduling transaction rather than
  -- silently losing a due deadline.
  BEGIN
   EXECUTE 'SELECT * FROM ('||replace(planner,'meta.',catalog_prefix)||') planned(table_name,tier,file_ids,bytes,pair_time,singleton_time)' INTO inventory USING
    input_bytes,unit_bytes,events_rows,heads_rows,tier_one_files,raw_age,tier_two_files,
    sweep,sweep_age,sweep_files,sweep_bytes,sweep_events,sweep_heads;
   IF NOT encrypted AND NOT candidate.native_pending AND inventory.file_ids IS NOT NULL THEN
    plans := plans || jsonb_build_array(jsonb_build_object('project',candidate.project_id,'input',
      jsonb_build_object('table',inventory.table_name,'tier',inventory.tier,'file_ids',inventory.file_ids,'bytes',inventory.bytes)));
    CONTINUE;
   END IF;
   IF encrypted OR candidate.native_pending OR sweep
      OR candidate.pending_files>=tier_one_files OR candidate.pending_weight>=group_bytes OR candidate.state='running' THEN
    EXECUTE replace(native_planner,'meta.',catalog_prefix) INTO needed USING encrypted,merge_file_size;
    needed := needed OR (candidate.native_pending AND inventory.file_ids IS NOT NULL);
   END IF;
  EXCEPTION WHEN undefined_table OR undefined_column THEN
   needed := true;
  END;

  IF needed THEN
   plans := plans || jsonb_build_array(jsonb_build_object('project',candidate.project_id,'input',
      jsonb_build_object('native_fallback',true)));
   CONTINUE;
  END IF;

  -- Same daily sweep offset as nextHostedCompactionSweep: first eight
  -- SHA256 bytes interpreted as uint64, modulo a day in nanoseconds.
  sweep_ms := candidate.sweep_after;
  IF sweep THEN
   signed_hash := ('x'||encode(substring(sha256(convert_to(candidate.project_id,'UTF8')) for 8),'hex'))::bit(64)::bigint;
   sweep_offset_ms := floor(mod(signed_hash::numeric+
      CASE WHEN signed_hash<0 THEN 18446744073709551616::numeric ELSE 0 END,86400000000000)/1000000)::bigint;
   sweep_ms := (due_ms/86400000)*86400000+sweep_offset_ms;
   IF sweep_ms<=due_ms THEN sweep_ms := sweep_ms+86400000; END IF;
  END IF;
  idle := idle || jsonb_build_array(jsonb_build_object('project',candidate.project_id,'version',candidate.version,
    'next_attempt',least(sweep_ms,floor(extract(epoch FROM inventory.pair_time+(at_time-raw_age))*1000)::bigint),
    'sweep_after',sweep_ms,'raw_singleton_after',coalesce(floor(extract(epoch FROM inventory.singleton_time+(at_time-raw_age))*1000)::bigint,0)));
 END LOOP;

 -- Only ready work reaches the queue. Acquire the deletion authority
 -- after planning, matching tenant-then-project order.
 SELECT lock_hosted_direct_projects(ARRAY(SELECT item->>'project' FROM jsonb_array_elements(plans) item))
 INTO locked_projects;
 INSERT INTO hosted_jobs(id,project_id,kind,unit_key,input_ref)
 SELECT gen_random_uuid()::text,p.project_id,'compact','native-compaction',(item->'input')::text
 FROM jsonb_array_elements(plans) item
 JOIN pc_native_projects p ON p.source_id=source_key AND p.project_id=item->>'project'
 JOIN projects c ON c.id=p.project_id
 WHERE p.ready=1 AND p.deleted=0 AND p.project_id=ANY(locked_projects)
   AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=c.id)
   AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=c.tenant_id)
 ORDER BY p.project_id COLLATE "C"
 ON CONFLICT(project_id,kind,unit_key) WHERE state<>'done' DO NOTHING;

 -- An idle inventory may race a new train. Compare the observed schedule
 -- row version and skip locked/changed rows rather than clearing new hints
 -- or delaying capture. The next minute can re-plan those projects.
 WITH result AS (
  SELECT * FROM jsonb_to_recordset(idle) AS f(project text,version text,next_attempt bigint,sweep_after bigint,raw_singleton_after bigint)
 ), locked AS MATERIALIZED (
  SELECT f.* FROM result f JOIN pc_native_compaction c ON c.project_id=f.project
  WHERE c.source_id=source_key AND c.xmin::text=f.version
    AND NOT EXISTS(SELECT 1 FROM hosted_jobs j WHERE j.project_id=c.project_id
      AND j.kind='compact' AND j.unit_key='native-compaction' AND j.state<>'done')
  ORDER BY c.project_id COLLATE "C" FOR UPDATE OF c SKIP LOCKED
 )
 UPDATE pc_native_compaction c SET last_attempt=due_ms,state='ok',pending_files=0,pending_weight=0,
  next_attempt=f.next_attempt,sweep_after=f.sweep_after,raw_singleton_after=f.raw_singleton_after,native_pending=false
 FROM locked f WHERE c.source_id=source_key AND c.project_id=f.project AND c.xmin::text=f.version;
END $$;`
