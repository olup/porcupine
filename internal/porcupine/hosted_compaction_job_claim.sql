-- Claim and register the lifecycle ticket and prospective immutable output in
-- one exchange. No project write fence is held across object I/O.
CREATE FUNCTION claim_hosted_compaction_job(
 worker text, lease_ms bigint, source text, ticket text, upload_id text,
 object_namespace text, encrypted boolean, options_sql text, layout_sql text, inputs_sql text
) RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $$
DECLARE
 j hosted_jobs%ROWTYPE;
 schedule record;
 act record;
 options jsonb;
 layout jsonb;
 inputs jsonb;
 ref jsonb;
 schema_name text;
 table_id bigint;
 ids bigint[];
 partitions jsonb;
 suffix text;
 object_key text;
 status text := 'native';
 now_ms bigint;
BEGIN
 IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
  RAISE EXCEPTION 'hosted job claim requires read committed' USING ERRCODE='PCA01';
 END IF;
 PERFORM set_config('lock_timeout','250ms',true);
 SELECT candidate.* INTO j FROM hosted_jobs candidate
 JOIN projects p ON p.id=candidate.project_id
 WHERE candidate.kind='compact'
 AND ((candidate.state='pending' AND candidate.available_at<=statement_timestamp())
 OR (candidate.state='running' AND candidate.lease_expires_at<=statement_timestamp()))
 AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
 AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=p.tenant_id)
 AND EXISTS(SELECT 1 FROM hosted_worker_incarnations w WHERE w.incarnation_id=worker AND w.expires_at>clock_timestamp())
 ORDER BY candidate.created_at,candidate.id FOR UPDATE OF candidate SKIP LOCKED LIMIT 1;
 IF NOT FOUND THEN RETURN NULL; END IF;

 -- The activity helper skips contended tenant/project locks. In particular,
 -- never wait for deletion while holding the queue row it may need to remove.
 SELECT * INTO act FROM register_hosted_direct_activity(ARRAY[j.project_id],ARRAY[ticket],worker,source);
 IF NOT act.registered THEN RETURN NULL; END IF;

 UPDATE hosted_jobs q SET state='running',lease_owner=worker,
 lease_expires_at=clock_timestamp()+lease_ms*interval '1 millisecond',started_at=clock_timestamp(),attempt=q.attempt+1
 WHERE q.id=j.id RETURNING q.* INTO j;

 now_ms := (extract(epoch from clock_timestamp())*1000)::bigint;
 SELECT p.catalog_id,c.sweep_after,c.native_pending,
        c.pending_files>=16 OR c.pending_weight>=67108864 OR c.state='running' AS threshold
 INTO schedule FROM pc_native_projects p JOIN pc_native_compaction c USING(source_id,project_id)
 WHERE p.source_id=source AND p.project_id=j.project_id AND p.ready=1 AND p.deleted=0 FOR UPDATE OF c;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'hosted job project is not ready' USING ERRCODE='PCA04';
 END IF;
 UPDATE pc_native_compaction c SET attempt_id=j.id||':'||j.attempt,last_attempt=now_ms,
 next_attempt=now_ms+120000,state='running',pending_files=0,pending_weight=0
 WHERE c.source_id=source AND c.project_id=j.project_id;

 BEGIN
  ref := NULLIF(j.input_ref,'')::jsonb;
 EXCEPTION WHEN invalid_text_representation THEN ref:=NULL;
 END;
 IF NOT encrypted AND NOT coalesce((ref->>'native_fallback')::boolean,false) THEN
  IF ref IS NULL OR NOT (coalesce(ref->>'table','') IN ('current_events','heads'))
     OR NOT (coalesce(ref->>'tier','') IN ('1','2')) THEN
   status:='stale';
  ELSE
   BEGIN
    ids:=ARRAY(SELECT value::bigint FROM jsonb_array_elements_text(ref->'file_ids'));
    IF cardinality(ids)<2 OR cardinality(ids)>256 THEN
     status:='stale';
    ELSIF act.usable_scope AND act.registered_catalog=schedule.catalog_id AND act.stream_catalog=schedule.catalog_id THEN
     -- The native project lock orders this ledger authorization against
     -- sealing. It is released when the claim transaction commits.
     PERFORM 1 FROM pc_native_projects p JOIN pc_native_hosted_streams h USING(source_id,project_id)
      WHERE p.source_id=source AND p.project_id=j.project_id AND p.catalog_id=schedule.catalog_id
       AND p.ready=1 AND p.deleted=0 AND NOT p.direct_uploads_sealed
       AND h.catalog_id=p.catalog_id AND h.stream_id=act.scope_stream AND h.state='open' AND h.identity_ready
       AND NOT EXISTS(SELECT 1 FROM pc_native_hosted_deletion d WHERE d.source_id=p.source_id AND d.project_id=p.project_id)
       FOR UPDATE OF p;
     IF NOT FOUND THEN RAISE EXCEPTION 'hosted project scope changed' USING ERRCODE='PCA04'; END IF;
     schema_name:='pc_lake_'||replace(schedule.catalog_id,'-','');
     EXECUTE replace(options_sql,'meta.',quote_ident(schema_name)||'.') INTO options;
     EXECUTE replace(layout_sql,'meta.',quote_ident(schema_name)||'.') INTO layout USING schema_name;
     SELECT (col->>'table_id')::bigint INTO table_id
      FROM jsonb_array_elements(layout->5) col WHERE col->>'table_name'=ref->>'table' LIMIT 1;
     IF table_id IS NOT NULL THEN
      EXECUTE replace(inputs_sql,'meta.',quote_ident(schema_name)||'.') INTO inputs USING (layout->>0)::bigint,table_id,ids;
      IF coalesce(jsonb_array_length(inputs),0)<>cardinality(ids)
       OR EXISTS(SELECT 1 FROM jsonb_array_elements(inputs) i WHERE (i->>16)::boolean) THEN
       status:='stale';
      ELSE
       partitions:=(inputs->0->>15)::jsonb;
       suffix:=CASE WHEN ref->>'table'='heads' AND jsonb_array_length(partitions)=0 THEN 'main/heads/'
        WHEN ref->>'table'='current_events' AND jsonb_array_length(partitions)=2
          AND partitions->0->>'value' ~ '^[0-9]{1,4}$' AND partitions->1->>'value' ~ '^([1-9]|1[012])$'
        THEN 'main/current_events/year='||(partitions->0->>'value')||'/month='||(partitions->1->>'value')||'/' END;
       IF suffix IS NOT NULL THEN
        object_key:=object_namespace||encode(sha256(convert_to(j.project_id,'UTF8')),'hex')||'/'||suffix||
         'ducklake-'||upload_id||'-compact-'||(ref->>'tier')||'.parquet';
        INSERT INTO pc_native_direct_uploads
        (source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,object_key,state,job_id,job_attempt,next_check_at)
        VALUES(source,j.project_id,schedule.catalog_id,act.scope_stream,1,j.id,upload_id,object_key,'started',j.id,j.attempt,
               clock_timestamp()+interval '3 minutes');
        UPDATE hosted_jobs q SET input_ref=(ref||jsonb_build_object(
          'snapshot',(layout->>0)::bigint,'partitions',(SELECT coalesce(jsonb_agg(p->'value'),'[]'::jsonb) FROM jsonb_array_elements(partitions) p)))::text
         WHERE q.id=j.id RETURNING q.* INTO j;
        status:='direct';
       END IF;
      END IF;
     END IF;
    END IF;
   EXCEPTION WHEN undefined_table OR undefined_column OR cardinality_violation THEN
    -- The native-engine compatibility route still handles unknown layouts.
    status:='native'; object_key:=NULL;
   END;
  END IF;
 END IF;
 IF status='stale' THEN
  UPDATE hosted_jobs SET state='done',lease_owner=NULL,lease_expires_at=NULL,finished_at=clock_timestamp(),
    output_manifest='{"stale_input":true}' WHERE id=j.id;
  UPDATE pc_native_compaction SET next_attempt=now_ms WHERE source_id=source AND project_id=j.project_id;
  DELETE FROM hosted_project_activity WHERE project_id=j.project_id AND activity_id=ticket;
 END IF;
 RETURN jsonb_build_object('job',to_jsonb(j),'catalog',schedule.catalog_id,'sweep',schedule.sweep_after,
  'native_pending',schedule.native_pending,'threshold',schedule.threshold,'stream',act.scope_stream,
  'status',status,'options',options,'layout',layout,'inputs',inputs,'object_key',coalesce(object_key,''));
END $$;
