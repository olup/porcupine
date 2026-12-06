package lake

// Replace the commit function only in a numbered upgrade; existing compaction
// claims retain their schedule. Squash uses the same input and upload witnesses
// but has no right to alter the ordinary compaction schedule.
const hostedPersonJobCommitRegistryStep = `
CREATE OR REPLACE FUNCTION pc_native_commit_compaction_job(
 project_lock bigint, b jsonb, options_sql text, layout_sql text, inputs_sql text,
 snapshot_sql text, change_sql text, retire_sql text, register_sql text, stats_sql text,
 schedule_sql text, tier_files bigint, group_bytes bigint, spread_ms bigint, age_ms bigint
) RETURNS TABLE(snapshot_id bigint,schema_version bigint,next_catalog_id bigint,next_file_id bigint,
 snapshot_time timestamptz,committed_time timestamptz)
LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $$
DECLARE
 src text := b->>'source';
 project text := b->>'project';
 catalog text := b->>'catalog';
 stream text := b->>'stream';
 job text := b->>'job_id';
 job_kind text := coalesce(nullif(b->>'job_kind',''),'compact');
 leased_attempt bigint := (b->>'job_attempt')::bigint;
 owner text := b->>'lease_owner';
 tab bigint := (b->>'table_id')::bigint;
 keys text[] := ARRAY(SELECT jsonb_array_elements_text(b->'keys'));
 ids bigint[] := ARRAY(SELECT (i->>'id')::bigint FROM jsonb_array_elements(b->'inputs') i);
 catalog_version text;
 data_path text;
 encrypted text;
 inlining text;
 unsupported boolean;
 cols jsonb;
 parts jsonb;
 inlined boolean;
 witness jsonb;
 changed bigint;
 committed_id bigint;
 epoch bigint;
 gen bigint;
 high bigint;
 output jsonb;
BEGIN
 IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
  RAISE EXCEPTION 'compaction job requires read committed isolation' USING ERRCODE='PCJ02';
 END IF;
 PERFORM set_config('lock_timeout','250ms',true);
 IF NOT pg_try_advisory_xact_lock(project_lock) THEN
  RAISE EXCEPTION 'compaction project write fence busy' USING ERRCODE='PCJ01';
 END IF;
 IF NOT coalesce(project=ANY(lock_hosted_direct_projects(ARRAY[project])),false) THEN
  RAISE EXCEPTION 'compaction project control busy' USING ERRCODE='PCJ01';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM projects p WHERE p.id=project
  AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
  AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=p.tenant_id)) THEN
  RAISE EXCEPTION 'compaction project fenced' USING ERRCODE='PCJ02';
 END IF;
 PERFORM 1 FROM hosted_jobs j WHERE j.id=job AND j.project_id=project AND j.kind=job_kind AND job_kind IN ('compact','squash')
  AND j.attempt=leased_attempt AND j.lease_owner=owner AND j.state='running' AND j.lease_expires_at>clock_timestamp()
  AND EXISTS(SELECT 1 FROM hosted_worker_incarnations w WHERE w.incarnation_id=owner AND w.expires_at>clock_timestamp())
  FOR UPDATE OF j;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'compaction job lease lost' USING ERRCODE='PCJ03';
 END IF;
 PERFORM 1 FROM pc_native_projects p JOIN pc_native_hosted_streams h USING(source_id,project_id)
  WHERE p.source_id=src AND p.project_id=project AND p.catalog_id=catalog AND p.ready=1 AND p.deleted=0
   AND h.catalog_id=catalog AND h.stream_id=stream AND h.identity_ready AND h.state='open'
   AND NOT p.direct_uploads_sealed
   AND NOT EXISTS(SELECT 1 FROM pc_native_hosted_deletion d WHERE d.source_id=src AND d.project_id=project)
  FOR UPDATE OF p;
 IF NOT FOUND OR b->>'schema' IS DISTINCT FROM 'pc_lake_' || replace(catalog,'-','') THEN
  RAISE EXCEPTION 'compaction native project fenced' USING ERRCODE='PCJ02';
 END IF;
 PERFORM 1 FROM pg_sequences WHERE schemaname=current_schema()
  AND sequencename='shared_native_write_epoch' AND increment_by=1 AND cache_size=1 AND NOT cycle;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'invalid project write epoch sequence' USING ERRCODE='PCJ02';
 END IF;
 epoch := nextval('shared_native_write_epoch');

 EXECUTE options_sql INTO catalog_version,data_path,encrypted,inlining,unsupported;
 IF catalog_version IS DISTINCT FROM '1.1' OR data_path IS DISTINCT FROM b->>'data_path'
  OR encrypted IS DISTINCT FROM 'false' OR inlining IS DISTINCT FROM '0' OR unsupported IS DISTINCT FROM false THEN
  RAISE EXCEPTION 'compaction catalog options changed' USING ERRCODE='PCJ05';
 END IF;
 EXECUTE layout_sql INTO snapshot_id,schema_version,next_catalog_id,next_file_id,snapshot_time,cols,parts,inlined
  USING b->>'schema';
 IF cardinality(keys)<1 OR cardinality(keys)<>jsonb_array_length(b->'output')
  OR cardinality(keys)<>(SELECT count(DISTINCT key) FROM unnest(keys) key) THEN
  RAISE EXCEPTION 'invalid compaction output inventory' USING ERRCODE='PCJ02';
 END IF;
 IF snapshot_id IS NULL OR snapshot_id<(b->>'snapshot')::bigint OR schema_version IS DISTINCT FROM (b->>'schema_version')::bigint
  OR next_catalog_id IS NULL OR next_catalog_id<1 OR next_file_id IS NULL OR next_file_id<0 OR snapshot_time IS NULL
  OR cols IS DISTINCT FROM b->'columns' OR parts IS DISTINCT FROM b->'partitions' OR inlined IS DISTINCT FROM false THEN
  RAISE EXCEPTION 'compaction catalog layout changed' USING ERRCODE='PCJ04';
 END IF;
 EXECUTE inputs_sql INTO witness USING snapshot_id,tab,ids;
 IF witness IS DISTINCT FROM b->'inputs' THEN
  RAISE EXCEPTION 'compaction input files changed' USING ERRCODE='PCJ04';
 END IF;

 -- Advancing the fence does not acknowledge pending live effects. The standard
 -- hosted bookkeeping snapshot trigger sees the updated generation and high.
 UPDATE pc_native_hosted_streams h SET fence_epoch=epoch,fence_nonce=b->>'nonce',generation=h.generation+1
  WHERE h.source_id=src AND h.project_id=project AND h.catalog_id=catalog AND h.stream_id=stream
   AND h.state='open' AND h.identity_ready AND h.fence_epoch<epoch
  RETURNING h.generation,h.next_effect_seq INTO gen,high;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'compaction stream fence changed' USING ERRCODE='PCJ02';
 END IF;
 EXECUTE snapshot_sql INTO committed_id,committed_time USING snapshot_id,schema_version,next_catalog_id,next_file_id,
  snapshot_time,next_file_id+cardinality(keys);
 IF committed_id IS NULL THEN
  RAISE EXCEPTION 'compaction snapshot head changed' USING ERRCODE='PCJ04';
 END IF;
 EXECUTE change_sql USING committed_id,b->>'changes',jsonb_build_object(
  'source',src,'project',project,'catalog',catalog,'stream',stream,'epoch',epoch,'nonce',b->>'nonce',
  'generation',gen,'high',high,'checkpointed',false)::text;
 EXECUTE retire_sql USING b->'retired';
 GET DIAGNOSTICS changed = ROW_COUNT;
 IF changed<>cardinality(ids) THEN
  RAISE EXCEPTION 'compaction input retirement changed' USING ERRCODE='PCJ04';
 END IF;
 SELECT jsonb_agg(jsonb_set(f,'{data_file_id}',to_jsonb(next_file_id+n-1)) ORDER BY n)
  INTO output FROM jsonb_array_elements(b->'output') WITH ORDINALITY AS files(f,n);
 EXECUTE register_sql USING output;
 EXECUTE stats_sql USING ARRAY[tab];
 GET DIAGNOSTICS changed = ROW_COUNT;
 IF changed<>1 THEN
  RAISE EXCEPTION 'compaction table statistics changed' USING ERRCODE='PCJ04';
 END IF;
 DELETE FROM pc_native_direct_uploads u
  WHERE u.source_id=src AND u.project_id=project AND u.stream_id=stream AND u.catalog_id=catalog
   AND u.job_id=job AND u.job_attempt=leased_attempt AND u.attempt_id=b->>'upload_id' AND NOT u.retired
   AND u.state='started' AND (
    (coalesce(b->>'object_prefix','')<>'' AND u.object_prefix AND u.object_key=b->>'object_prefix'
      AND NOT EXISTS(SELECT 1 FROM unnest(keys) key
       WHERE left(key,length(u.object_key))<>u.object_key OR key=u.object_key))
    OR (coalesce(b->>'object_prefix','')='' AND NOT u.object_prefix AND u.object_key=ANY(keys)));
 GET DIAGNOSTICS changed = ROW_COUNT;
 IF changed<>(CASE WHEN coalesce(b->>'object_prefix','')<>'' THEN 1 ELSE cardinality(keys) END) THEN
  RAISE EXCEPTION 'compaction upload ledger changed' USING ERRCODE='PCJ02';
 END IF;
 IF job_kind='compact' THEN
 EXECUTE schedule_sql USING src,b->>'claim_id',b->'schedule',(b->>'now')::bigint,tier_files,group_bytes,spread_ms,age_ms;
 GET DIAGNOSTICS changed = ROW_COUNT;
 IF changed<>1 THEN
  RAISE EXCEPTION 'compaction schedule claim changed' USING ERRCODE='PCJ03';
 END IF;
 END IF;
 UPDATE hosted_jobs j SET state='done',lease_owner=NULL,lease_expires_at=NULL,finished_at=clock_timestamp(),
  output_manifest=jsonb_build_object('snapshot',committed_id,'objects',keys,'input_file_ids',ids)::text
  WHERE j.id=job AND j.project_id=project AND j.kind=job_kind AND job_kind IN ('compact','squash')
   AND j.attempt=leased_attempt AND j.lease_owner=owner AND j.state='running' AND j.lease_expires_at>clock_timestamp()
   AND EXISTS(SELECT 1 FROM hosted_worker_incarnations w WHERE w.incarnation_id=owner AND w.expires_at>clock_timestamp());
 IF NOT FOUND THEN
  RAISE EXCEPTION 'compaction job completion lease lost' USING ERRCODE='PCJ03';
 END IF;
 DELETE FROM hosted_project_activity a WHERE a.project_id=project AND a.activity_id=b->>'activity_id' AND a.incarnation_id=owner;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'compaction job activity lost' USING ERRCODE='PCJ03';
 END IF;
 RETURN NEXT;
END $$;`
