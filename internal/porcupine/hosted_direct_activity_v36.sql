-- Match the tenant-then-project lock order. Contention skips individual projects.
CREATE FUNCTION lock_hosted_direct_projects(project_ids text[]) RETURNS text[]
LANGUAGE sql VOLATILE SET search_path FROM CURRENT AS $$
 WITH tenants_locked AS MATERIALIZED (
  SELECT t.id FROM tenants t WHERE t.id IN (SELECT p.tenant_id FROM projects p WHERE p.id=ANY(project_ids))
  ORDER BY t.id FOR SHARE SKIP LOCKED
 )
 SELECT ARRAY(
  SELECT p.id FROM projects p JOIN tenants_locked t ON t.id=p.tenant_id
  WHERE p.id=ANY(project_ids) ORDER BY p.id FOR SHARE OF p SKIP LOCKED
 );
$$;

CREATE FUNCTION authorize_hosted_direct_projects(project_ids text[], tenant_ids text[])
RETURNS TABLE(input_order bigint, fenced boolean, locked boolean)
LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $$
DECLARE locked_projects text[];
BEGIN
 locked_projects := lock_hosted_direct_projects(project_ids);

 -- Read deletion fences on a fresh snapshot after locking tenant and project rows.
 RETURN QUERY
 SELECT i.ord,p.id IS NULL OR t.id IS NULL
  OR EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
  OR EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=t.id),
  i.project_id=ANY(locked_projects)
 FROM unnest(project_ids,tenant_ids) WITH ORDINALITY AS i(project_id,tenant_id,ord)
 LEFT JOIN projects p ON p.id=i.project_id AND p.tenant_id=i.tenant_id
 LEFT JOIN tenants t ON t.id=p.tenant_id;
END $$;

CREATE FUNCTION register_hosted_direct_activity(
 project_ids text[], ticket_ids text[], worker_incarnation text, shared_source text
) RETURNS TABLE (
 input_order bigint, owner_id text, quarantined boolean, fenced boolean, lease_valid boolean,
 registered boolean, registered_catalog text, stream_catalog text, scope_stream text,
 usable_scope boolean, checkpoint_owner text, checkpoint_sequence bigint, checkpoint_proof text,
 pending_recovery boolean, publish_with_native boolean
) LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $$
DECLARE locked_projects text[];
BEGIN
 IF current_setting('transaction_isolation') NOT IN ('read committed', 'read uncommitted') THEN
  RAISE EXCEPTION 'hosted direct activity requires read committed isolation' USING ERRCODE='PCA01';
 END IF;

 locked_projects := lock_hosted_direct_projects(project_ids);

 -- Read the deletion fences on a fresh snapshot after locking tenant and project rows.
 RETURN QUERY
 WITH checked AS MATERIALIZED (
  SELECT i.ord,i.project_id,i.ticket_id,p.tenant_id,r.quarantine_code IS NOT NULL AS quarantined,
    (p.id IS NULL OR t.id IS NULL
     OR EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
     OR EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=t.id)) AS fenced,
    i.project_id=ANY(locked_projects) AS locked
  FROM unnest(project_ids,ticket_ids) WITH ORDINALITY AS i(project_id,ticket_id,ord)
  LEFT JOIN projects p ON p.id=i.project_id LEFT JOIN tenants t ON t.id=p.tenant_id
  LEFT JOIN hosted_recovery_pending r ON r.project_id=i.project_id
 ), current_lease AS MATERIALIZED (
  SELECT worker_incarnation='' OR EXISTS(
   SELECT 1 FROM hosted_worker_incarnations w
   WHERE w.incarnation_id=worker_incarnation AND w.expires_at>clock_timestamp()
  ) AS valid
 ), inserted AS (
  INSERT INTO hosted_project_activity(project_id,activity_id,incarnation_id)
  SELECT c.project_id,c.ticket_id,NULLIF(worker_incarnation,'') FROM checked c CROSS JOIN current_lease l
  WHERE c.locked AND NOT c.fenced AND l.valid
  RETURNING project_id
 )
 SELECT c.ord,coalesce(c.tenant_id,''),c.quarantined,c.fenced,l.valid,r.project_id IS NOT NULL,
  coalesce(n.catalog_id,''),coalesce(h.catalog_id,''),coalesce(h.stream_id,''),
  coalesce(n.ready<>0 AND n.deleted=0 AND h.identity_ready,false),
  coalesce(s.tenant_id,c.tenant_id,''),coalesce(s.sequence,0),coalesce(s.proof_sha,''),
  EXISTS(SELECT 1 FROM pipeline_effect_reservations e
   WHERE e.source_id=shared_source AND e.project_id=c.project_id AND e.catalog_id=h.catalog_id AND e.stream_id=h.stream_id)
  OR EXISTS(SELECT 1 FROM hosted_mutation_intents m
   WHERE m.source_id=shared_source AND m.project_id=c.project_id AND m.catalog_id=h.catalog_id AND m.stream_id=h.stream_id
   AND m.tenant_id=c.tenant_id AND m.state='ready'),
  s.sequence IS NOT NULL AND NOT EXISTS(
   SELECT 1 FROM pipeline_effect_definitions d WHERE d.project_id=c.project_id AND d.tenant_id=c.tenant_id
   AND d.state='active' AND d.rule_key NOT LIKE 'scheduled-query/%')
 FROM checked c CROSS JOIN current_lease l LEFT JOIN inserted r USING(project_id)
 LEFT JOIN pc_native_projects n ON n.source_id=shared_source AND n.project_id=r.project_id
 LEFT JOIN pc_native_hosted_streams h ON (h.source_id,h.project_id)=(n.source_id,n.project_id)
 LEFT JOIN pipeline_effect_streams s ON (s.source_id,s.project_id,s.catalog_id,s.stream_id)=(h.source_id,h.project_id,h.catalog_id,h.stream_id);
END $$;
