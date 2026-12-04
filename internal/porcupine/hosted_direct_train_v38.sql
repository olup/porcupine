-- The live train holds session advisory locks across the object writes. All
-- reservations and activity tickets commit before the first PUT.
CREATE FUNCTION register_hosted_direct_train(
 input jsonb, worker_incarnation text, shared_source text, at_day text, inventory_sql text
) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $$
DECLARE
 req record;
 activity record;
 snapshot jsonb;
 members jsonb := '{}'::jsonb;
 projects text[] := ARRAY[]::text[];
 tickets text[] := ARRAY[]::text[];
 epochs bigint[] := ARRAY[]::bigint[];
 epoch bigint;
 starts bigint[];
 registered_attempt text;
 registered_count bigint;
 writer_sequence regclass;
 event_sequence regclass;
BEGIN
 IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
  RAISE EXCEPTION 'hosted direct train requires read committed isolation' USING ERRCODE='PCA01';
 END IF;
 PERFORM set_config('lock_timeout','250ms',true);
 SELECT to_regclass(format('%I.%I',schemaname,sequencename)) INTO writer_sequence FROM pg_sequences
 WHERE schemaname=current_schema() AND sequencename='shared_native_write_epoch'
 AND increment_by=1 AND cache_size=1 AND NOT cycle;
 SELECT to_regclass(format('%I.%I',schemaname,sequencename)) INTO event_sequence FROM pg_sequences
 WHERE schemaname=current_schema() AND sequencename='shared_event_id_sequence'
 AND increment_by=1024 AND cache_size=1 AND NOT cycle;
 IF writer_sequence IS NULL OR event_sequence IS NULL THEN
  RAISE EXCEPTION 'unsupported hosted write sequence settings' USING ERRCODE='PCA02';
 END IF;
 FOR req IN SELECT * FROM jsonb_to_recordset(input) AS i(project text, ticket text, lock_id bigint)
            ORDER BY project COLLATE "C" LOOP
  IF pg_try_advisory_lock(req.lock_id) THEN
   epoch := nextval(writer_sequence);
   projects := array_append(projects,req.project);
   tickets := array_append(tickets,req.ticket);
   epochs := array_append(epochs,epoch);
  END IF;
 END LOOP;

 FOR req IN SELECT i.*,to_jsonb(a) AS activity,a.input_order FROM
  register_hosted_direct_activity(projects,tickets,worker_incarnation,shared_source) a
  JOIN jsonb_to_recordset(input) AS i(project text, attempt text, nonce text,
   lock_high bigint, lock_low bigint, catalog text, data_path text, meta text,
   keys text[], uuids text[], batch_id text, block_count bigint, bookkeeping_sql text)
   ON i.project=projects[a.input_order] LOOP
  SELECT * INTO activity FROM jsonb_to_record(req.activity) AS a(
   registered boolean, usable_scope boolean, publish_with_native boolean, pending_recovery boolean,
   quarantined boolean, checkpoint_owner text, owner_id text, checkpoint_sequence bigint,
   registered_catalog text, stream_catalog text, scope_stream text);

  snapshot := NULL;
  starts := NULL;
  registered_count := 0;
  IF activity.registered AND activity.usable_scope AND activity.publish_with_native
     AND NOT activity.pending_recovery AND NOT activity.quarantined
     AND req.bookkeeping_sql<>''
     AND activity.checkpoint_owner=activity.owner_id AND activity.checkpoint_sequence>0
     AND activity.registered_catalog=req.catalog AND activity.stream_catalog=req.catalog THEN
   BEGIN
    EXECUTE req.bookkeeping_sql INTO snapshot USING shared_source,req.project,activity.scope_stream,
      ARRAY(SELECT decode(u,'base64') FROM unnest(req.uuids) AS u),
      activity.checkpoint_sequence,req.batch_id,at_day,req.meta,req.catalog,req.data_path;
    IF snapshot IS NOT NULL THEN
     SELECT ARRAY(SELECT nextval(event_sequence) FROM generate_series(1::bigint,req.block_count)) INTO starts;
     EXECUTE inventory_sql INTO registered_attempt,registered_count USING shared_source,json_build_array(json_build_object(
        'project_id',req.project,'catalog_id',req.catalog,'stream_id',activity.scope_stream,
        'fence_epoch',epochs[req.input_order],'fence_nonce',req.nonce,'attempt_id',req.attempt,
        'pid',pg_backend_pid(),'lock_high',req.lock_high,'lock_low',req.lock_low,'keys',req.keys));
     IF coalesce(registered_count,0)<>cardinality(req.keys) THEN
      RAISE EXCEPTION 'hosted direct train could not reserve object inventory' USING ERRCODE='PCA03';
     END IF;
    END IF;
   EXCEPTION WHEN undefined_table OR undefined_column OR cardinality_violation OR lock_not_available OR SQLSTATE 'PCA03' THEN
    snapshot := NULL;
    starts := NULL;
   END;
  END IF;
  members := jsonb_set(members,ARRAY[req.project],jsonb_build_object(
   'activity',req.activity,'epoch',epochs[req.input_order],'bookkeeping',snapshot,'starts',starts));
 END LOOP;
 RETURN members;
END $$;

-- Session advisory locks survive rollback. Commit the socket settings first
-- so a failed registration still has bounded backend liveness.
CREATE PROCEDURE reserve_hosted_direct_train(
 input jsonb, worker_incarnation text, shared_source text, at_day text,
 socket_sql text, inventory_sql text, INOUT result jsonb
) LANGUAGE plpgsql AS $$
DECLARE socket_settings jsonb;
BEGIN
 IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
  RAISE EXCEPTION 'hosted direct train requires read committed isolation' USING ERRCODE='PCA01';
 END IF;
 EXECUTE socket_sql INTO STRICT socket_settings;
 COMMIT;
 result := jsonb_build_object('socket',socket_settings,
  'members',register_hosted_direct_train(input,worker_incarnation,shared_source,at_day,inventory_sql));
END $$;

-- Run on the backend that reserved the train. Transfer each session lock to
-- the transaction before unlocking it, so a peer can only acquire it once
-- this transaction has committed or rolled back.
CREATE FUNCTION commit_hosted_direct_train(
 members jsonb, backend integer, lock_ids bigint[], previous_socket jsonb,
 shared_source text, settlement_sql text
) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $$
DECLARE
 m record;
 l bigint;
 auth record;
 projects text[];
 tenants text[];
 authorized jsonb := '{}'::jsonb;
 results jsonb := '{}'::jsonb;
 changed record;
 published record;
 publication jsonb;
 args jsonb;
 outcome text;
BEGIN
 IF pg_backend_pid()<>backend OR EXISTS(
   SELECT FROM unnest(lock_ids) k WHERE NOT EXISTS(
    SELECT FROM pg_locks l
    WHERE l.pid=backend AND l.locktype='advisory' AND l.granted AND l.mode='ExclusiveLock' AND l.objsubid=1
    AND l.classid::bigint=(k >> 32) & 4294967295 AND l.objid::bigint=k & 4294967295
    AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())
   )
 ) THEN
  RAISE EXCEPTION 'hosted direct train lost its backend' USING ERRCODE='PCA02';
 END IF;
 IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
  RAISE EXCEPTION 'hosted direct train requires read committed isolation' USING ERRCODE='PCA01';
 END IF;
 PERFORM set_config('lock_timeout','250ms',true);
 SELECT array_agg(project ORDER BY project),array_agg(tenant ORDER BY project) INTO projects,tenants
 FROM jsonb_to_recordset(members) AS i(project text,tenant text,mutation_sql text)
 WHERE mutation_sql IS NOT NULL;
 FOR auth IN SELECT * FROM authorize_hosted_direct_projects(projects,tenants) LOOP
  authorized := jsonb_set(authorized,ARRAY[projects[auth.input_order]],to_jsonb(auth));
 END LOOP;

 -- Shared monthly usage rows are taken in tenant order across writers.
 FOR m IN SELECT * FROM jsonb_to_recordset(members) AS i(project text,tenant text,settlement jsonb,
       mutation_sql text, mutation_args jsonb, expected_objects bigint, publication jsonb)
       ORDER BY tenant COLLATE "C",project COLLATE "C" LOOP
  IF m.settlement IS NOT NULL THEN
   EXECUTE settlement_sql USING shared_source,json_build_array(m.settlement);
  END IF;
  IF m.mutation_sql IS NULL THEN
   CONTINUE;
  END IF;
  outcome := '';
  IF (authorized->m.project->>'fenced')::boolean THEN
   outcome := 'fenced';
  ELSIF NOT coalesce((authorized->m.project->>'locked')::boolean,false) THEN
   outcome := 'busy';
  ELSE
   BEGIN
    args := m.mutation_args;
    -- The bindings are the existing native mutation, with UUIDs and times
    -- rebuilt as PostgreSQL arrays. Only SQL templates are executed here.
    EXECUTE m.mutation_sql INTO STRICT changed USING
     args->>0,args->>1,args->>2,(args->>3)::bigint,(args->>4)::bigint,
     ARRAY(SELECT decode(u,'base64') FROM jsonb_array_elements_text(args->5) u),
     ARRAY(SELECT t::timestamptz FROM jsonb_array_elements_text(args->6) t),
     (args->>7)::timestamptz,(args->>8)::bigint,args->>9,args->>10,args->>11,
     (args->>12)::bigint,args->>13,args->>14,args->>15,args->>16,args->>17,
     (args->>18)::bigint,(args->>19)::bigint,(args->>20)::bigint,(args->>21)::timestamptz,
     (args->>22)::bigint,args->>23,args->>24;
    IF NOT changed.claimed THEN
     RAISE EXCEPTION 'DuckLake head changed during hosted train' USING ERRCODE='PCA04';
    END IF;
    IF changed.scope_id IS NULL OR changed.uploaded<>m.expected_objects THEN
     RAISE EXCEPTION 'incomplete hosted train object inventory' USING ERRCODE='PCA03';
    END IF;
    publication := m.publication;
    IF coalesce(publication->>'sql','')<>'' THEN
     EXECUTE publication->>'sql' INTO STRICT published USING
      publication->>'checkpoint_json',(publication->>'checkpoint_count')::bigint,
      publication->>'rollup_json',(publication->>'rollup_count')::bigint,
      ARRAY(SELECT t FROM jsonb_array_elements_text(publication->'tenants') t),
      ARRAY(SELECT t FROM jsonb_array_elements_text(publication->'periods') t),
      ARRAY(SELECT n::bigint FROM jsonb_array_elements_text(publication->'counts') n),
      ARRAY(SELECT n::bigint FROM jsonb_array_elements_text(publication->'exceptions') n);
     IF published.checkpoint_count<>(publication->>'checkpoint_count')::bigint
        OR published.rollup_count<>(publication->>'rollup_count')::bigint THEN
      RAISE EXCEPTION 'hosted train publication did not advance all effects' USING ERRCODE='PCA05';
     END IF;
    END IF;
   EXCEPTION WHEN OTHERS THEN
    outcome := SQLSTATE || ': ' || SQLERRM;
   END;
  END IF;
  results := jsonb_set(results,ARRAY[m.project],to_jsonb(outcome));
 END LOOP;

 DELETE FROM hosted_project_activity a USING jsonb_to_recordset(members) AS i(project text,ticket text)
 WHERE a.project_id=i.project AND a.activity_id=i.ticket;
 FOREACH l IN ARRAY lock_ids LOOP
  PERFORM pg_advisory_xact_lock(l);
  IF NOT pg_advisory_unlock(l) THEN
   RAISE EXCEPTION 'hosted direct train lost a project lock' USING ERRCODE='PCA02';
  END IF;
 END LOOP;
 IF (previous_socket->>'idle')::int>0 THEN
  PERFORM set_config('tcp_keepalives_idle',previous_socket->>'idle',false);
 END IF;
 IF (previous_socket->>'probe_interval')::int>0 THEN
  PERFORM set_config('tcp_keepalives_interval',previous_socket->>'probe_interval',false);
 END IF;
 IF (previous_socket->>'probe_count')::int>0 THEN
  PERFORM set_config('tcp_keepalives_count',previous_socket->>'probe_count',false);
 END IF;
 IF (previous_socket->>'user_timeout')::int>=0 THEN
  PERFORM set_config('tcp_user_timeout',previous_socket->>'user_timeout',false);
 END IF;
 RETURN results;
END $$;
