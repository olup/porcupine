package lake

const hostedCompactionJobsRegistryStep = `
CREATE TABLE pc_native_job_scheduler (
 source_id text PRIMARY KEY REFERENCES pc_native_sources(source_id),
 next_run timestamptz NOT NULL);

-- A native registry can be used without the hosted control schema. Only a
-- colocated hosted control database has a background job queue.
CREATE FUNCTION pc_native_enqueue_compaction_jobs(source_key text, project_key text, due_ms bigint) RETURNS void
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE locked_projects text[];
BEGIN
 IF to_regclass(format('%I.hosted_jobs',current_schema())) IS NULL THEN RETURN; END IF;
 SELECT lock_hosted_direct_projects(ARRAY(
   SELECT s.project_id FROM pc_native_compaction s JOIN pc_native_projects p USING(source_id,project_id)
   WHERE s.source_id=source_key AND p.ready=1 AND p.deleted=0
     AND (project_key IS NULL OR s.project_id=project_key) AND (due_ms IS NULL OR s.next_attempt<=due_ms)
     AND NOT EXISTS(SELECT 1 FROM hosted_jobs j WHERE j.project_id=s.project_id
      AND j.kind='compact' AND j.unit_key='native-compaction' AND j.state<>'done')
 )) INTO locked_projects;
 IF coalesce(cardinality(locked_projects),0)=0 THEN RETURN; END IF;
 INSERT INTO hosted_jobs(id,project_id,kind,unit_key,available_at)
 SELECT gen_random_uuid()::text,p.project_id,'compact','native-compaction',to_timestamp(s.next_attempt::double precision/1000)
 FROM pc_native_compaction s
 JOIN pc_native_projects p USING(source_id,project_id)
 JOIN projects c ON c.id=p.project_id
 WHERE s.source_id=source_key AND p.ready=1 AND p.deleted=0 AND p.project_id=ANY(locked_projects)
   AND (project_key IS NULL OR p.project_id=project_key) AND (due_ms IS NULL OR s.next_attempt<=due_ms)
   AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=c.id)
   AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=c.tenant_id)
   AND NOT EXISTS(SELECT 1 FROM hosted_jobs j WHERE j.project_id=p.project_id
      AND j.kind='compact' AND j.unit_key='native-compaction' AND j.state<>'done')
 ORDER BY p.project_id COLLATE "C"
 ON CONFLICT(project_id,kind,unit_key) WHERE state<>'done' DO NOTHING;
END $$;

CREATE FUNCTION pc_native_enqueue_compaction_threshold() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
 PERFORM pc_native_enqueue_compaction_jobs(NEW.source_id,NEW.project_id,NULL);
 RETURN NULL;
END $$;
CREATE TRIGGER pc_native_compaction_job_threshold_insert AFTER INSERT ON pc_native_compaction
FOR EACH ROW WHEN (NEW.state<>'running' AND (NEW.pending_files>=16 OR NEW.pending_weight>=67108864))
EXECUTE FUNCTION pc_native_enqueue_compaction_threshold();
CREATE TRIGGER pc_native_compaction_job_threshold_update AFTER UPDATE OF pending_files,pending_weight ON pc_native_compaction
FOR EACH ROW WHEN (NEW.state<>'running' AND (NEW.pending_files>=16 OR NEW.pending_weight>=67108864)
  AND OLD.pending_files<16 AND OLD.pending_weight<67108864)
EXECUTE FUNCTION pc_native_enqueue_compaction_threshold();

CREATE FUNCTION pc_native_schedule_compaction_jobs(source_key text, at_time timestamptz) RETURNS void
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
 PERFORM pg_advisory_xact_lock(hashtextextended('porcupine-job-scheduler:'||source_key,0));
 INSERT INTO pc_native_job_scheduler(source_id,next_run) VALUES(source_key,at_time+interval '1 minute')
 ON CONFLICT(source_id) DO UPDATE SET next_run=excluded.next_run WHERE pc_native_job_scheduler.next_run<=at_time;
 IF FOUND THEN
  PERFORM pc_native_enqueue_compaction_jobs(source_key,NULL,floor(extract(epoch FROM at_time)*1000)::bigint);
 END IF;
END $$;`
