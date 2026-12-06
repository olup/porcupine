package lake

// Notifications are commit-scoped hints, not durable catalog state. Install the
// same triggers on existing streams and on future bookkeeping cutovers.
const queryOwnedWakeRegistryStep = `
CREATE FUNCTION pc_native_notify_query_head() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
 head bigint := -1;
 payload text;
BEGIN
 IF TG_TABLE_NAME='ducklake_snapshot' THEN
   head := NEW.snapshot_id;
 END IF;
 payload := json_build_array(TG_ARGV[0],TG_ARGV[1],TG_ARGV[2],TG_ARGV[3],head)::text;
 IF octet_length(payload)<8000 THEN PERFORM pg_notify('pc_native_query_head',payload); END IF;
 RETURN NULL;
END
$$;
CREATE FUNCTION pc_native_notify_query_state() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
 head bigint := -1;
 payload text;
BEGIN
 IF TG_OP='DELETE' THEN
   payload := json_build_array(OLD.source_id,OLD.project_id,'','',-2)::text;
 ELSE
   IF TG_TABLE_NAME='pc_native_projects' THEN
     IF NEW.ready=0 OR NEW.deleted<>0 THEN head := -2; END IF;
   ELSE
     IF NEW.state<>'open' OR NOT NEW.identity_ready THEN head := -2; END IF;
   END IF;
   payload := json_build_array(NEW.source_id,NEW.project_id,'','',head)::text;
 END IF;
 IF octet_length(payload)<8000 THEN PERFORM pg_notify('pc_native_query_head',payload); END IF;
 RETURN NULL;
END
$$;
CREATE TRIGGER pc_native_query_project_state AFTER UPDATE OF ready,deleted ON pc_native_projects
FOR EACH ROW WHEN (OLD.ready IS DISTINCT FROM NEW.ready OR OLD.deleted IS DISTINCT FROM NEW.deleted)
EXECUTE FUNCTION pc_native_notify_query_state();
CREATE TRIGGER pc_native_query_stream_state AFTER INSERT OR DELETE ON pc_native_hosted_streams
FOR EACH ROW EXECUTE FUNCTION pc_native_notify_query_state();
CREATE TRIGGER pc_native_query_stream_update AFTER UPDATE OF state,identity_ready,stream_id ON pc_native_hosted_streams
FOR EACH ROW WHEN (OLD.state IS DISTINCT FROM NEW.state OR OLD.identity_ready IS DISTINCT FROM NEW.identity_ready OR OLD.stream_id IS DISTINCT FROM NEW.stream_id)
EXECUTE FUNCTION pc_native_notify_query_state();

CREATE FUNCTION pc_native_install_query_head_trigger(catalog_schema text, source_key text, project_key text, catalog_key text, stream_key text)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 -- A bookkeeping cutover can be replayed with the catalog and its query
 -- triggers intact. Replace the bindings rather than retaining an old stream.
 EXECUTE format('DROP TRIGGER IF EXISTS pc_native_query_head ON %I.ducklake_snapshot',catalog_schema);
 EXECUTE format('DROP TRIGGER IF EXISTS pc_native_query_settings ON %I.ducklake_metadata',catalog_schema);
 EXECUTE format('CREATE TRIGGER pc_native_query_head AFTER INSERT ON %I.ducklake_snapshot
 FOR EACH ROW EXECUTE FUNCTION pc_native_notify_query_head(%L,%L,%L,%L)',catalog_schema,source_key,project_key,catalog_key,stream_key);
 EXECUTE format('CREATE TRIGGER pc_native_query_settings AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON %I.ducklake_metadata
 FOR EACH STATEMENT EXECUTE FUNCTION pc_native_notify_query_head(%L,%L,%L,%L)',catalog_schema,source_key,project_key,catalog_key,stream_key);
END
$$;
CREATE OR REPLACE FUNCTION pc_native_install_hosted_commit_trigger(catalog_schema text) RETURNS void
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE h record;
BEGIN
 EXECUTE format('CREATE TRIGGER pc_native_hosted_commit BEFORE INSERT ON %I.ducklake_snapshot_changes
 FOR EACH ROW EXECUTE FUNCTION pc_native_capture_hosted_commit()',catalog_schema);
 SELECT source_id,project_id,catalog_id,stream_id INTO STRICT h FROM pc_native_hosted_streams
 WHERE 'pc_lake_' || replace(catalog_id,'-','')=catalog_schema;
 PERFORM pc_native_install_query_head_trigger(catalog_schema,h.source_id,h.project_id,h.catalog_id,h.stream_id);
END
$$;
DO $$
DECLARE
 h record;
 schema_name text;
BEGIN
 FOR h IN SELECT source_id,project_id,catalog_id,stream_id FROM pc_native_hosted_streams LOOP
   schema_name := 'pc_lake_' || replace(h.catalog_id,'-','');
   IF to_regclass(format('%I.ducklake_snapshot',schema_name)) IS NOT NULL AND
      to_regclass(format('%I.ducklake_metadata',schema_name)) IS NOT NULL THEN
     PERFORM pc_native_install_query_head_trigger(schema_name,h.source_id,h.project_id,h.catalog_id,h.stream_id);
   END IF;
 END LOOP;
END
$$;
`
