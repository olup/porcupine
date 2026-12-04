CREATE FUNCTION admit_hosted_query(
 query_project text, query_tenant text, query_permit text, query_ticket text,
 query_worker text, query_incarnation text, worker_capacity integer,
 retired_permits text[], lease_ms bigint
) RETURNS TABLE (
 admission text, max_concurrent bigint, timeout_ms bigint, max_rows bigint, max_result_bytes bigint
) LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $$
DECLARE policy tenants%ROWTYPE;
BEGIN
 IF current_setting('transaction_isolation') NOT IN ('read committed', 'read uncommitted') THEN
  RAISE EXCEPTION 'hosted query admission requires read committed isolation' USING ERRCODE='PCQ01';
 END IF;

 -- Serialize grants and budget changes, and use the deletion lock order.
 IF query_permit <> '' THEN
  SELECT t.* INTO policy FROM tenants t WHERE t.id=query_tenant FOR UPDATE;
 ELSE
  SELECT t.* INTO policy FROM tenants t WHERE t.id=query_tenant FOR SHARE;
 END IF;
 max_concurrent := coalesce(policy.hot_query_max_concurrent,0);
 timeout_ms := coalesce(policy.hot_query_timeout_ms,0);
 max_rows := coalesce(policy.hot_query_max_rows,0);
 max_result_bytes := coalesce(policy.hot_query_max_result_bytes,0);
 PERFORM 1 FROM projects p WHERE p.id=query_project AND p.tenant_id=policy.id FOR SHARE;

 -- Check fences on a fresh snapshot after all locks have been acquired.
 IF NOT FOUND OR EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=query_project)
  OR EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=query_tenant) THEN
  admission := 'fenced';
  RETURN NEXT;
  RETURN;
 END IF;

 IF query_permit <> '' THEN
  -- Subtract only rows actually deleted. A concurrent keeper can renew a row
  -- while DELETE waits for its lock, in which case the slot is still occupied.
  WITH removed AS (
   DELETE FROM shared_query_permits AS p WHERE p.tenant_id=query_tenant AND
    (p.expires_at<=clock_timestamp() OR (p.worker_id=query_worker AND p.permit_id=ANY(retired_permits)))
   RETURNING p.permit_id
  )
  INSERT INTO shared_query_permits(permit_id,tenant_id,worker_id,expires_at)
  SELECT query_permit,query_tenant,query_worker,clock_timestamp()+lease_ms*interval '1 millisecond'
  WHERE (SELECT count(*) FROM shared_query_permits AS p WHERE p.tenant_id=query_tenant
   AND NOT EXISTS(SELECT 1 FROM removed r WHERE r.permit_id=p.permit_id)) < least(max_concurrent,worker_capacity);
  IF NOT FOUND THEN
   admission := 'full';
   RETURN NEXT;
   RETURN;
  END IF;
 END IF;

 IF query_ticket <> '' THEN
  INSERT INTO hosted_project_activity(project_id,activity_id,incarnation_id)
  SELECT query_project,query_ticket,NULLIF(query_incarnation,'')
  WHERE query_incarnation='' OR EXISTS(SELECT 1 FROM hosted_worker_incarnations w
   WHERE w.incarnation_id=query_incarnation AND w.expires_at>clock_timestamp());
  IF NOT FOUND THEN
   RAISE EXCEPTION 'hosted worker lease is not current' USING ERRCODE='PCQ02';
  END IF;
 END IF;
 admission := 'granted';
 RETURN NEXT;
END $$;
