package lake

// The dictionary is reserved by compaction, never by event admission. Entries
// are immutable within a stream; allocating one for an aborted rewrite is
// harmless. The link tables remain the transactional identity authority.
const nativePersonIndexRegistryStep = `
CREATE TABLE pc_native_person_index_state (
 source_id text NOT NULL, project_id text NOT NULL, stream_id text NOT NULL,
 next_idx bigint NOT NULL DEFAULT 1 CHECK(next_idx>0),
 unsafe_after bigint NOT NULL DEFAULT 0 CHECK(unsafe_after>=0),
 PRIMARY KEY(source_id,project_id,stream_id),
 FOREIGN KEY(source_id,project_id,stream_id)
 REFERENCES pc_native_hosted_streams(source_id,project_id,stream_id) ON DELETE CASCADE
);
CREATE TABLE pc_native_person_indices (
 source_id text NOT NULL, project_id text NOT NULL, stream_id text NOT NULL,
 person_id text NOT NULL, person_idx bigint NOT NULL CHECK(person_idx>0),
 PRIMARY KEY(source_id,project_id,stream_id,person_id),
 UNIQUE(source_id,project_id,stream_id,person_idx),
 FOREIGN KEY(source_id,project_id,stream_id)
 REFERENCES pc_native_person_index_state(source_id,project_id,stream_id) ON DELETE CASCADE
);

CREATE FUNCTION pc_native_reserve_person_indices(source_key text, project_key text, stream_key text, requested text[])
RETURNS TABLE(id text,idx bigint) LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
 first_idx bigint;
 added bigint;
BEGIN
 SELECT next_idx INTO STRICT first_idx FROM pc_native_person_index_state
 WHERE source_id=source_key AND project_id=project_key AND stream_id=stream_key FOR UPDATE;
 INSERT INTO pc_native_person_indices(source_id,project_id,stream_id,person_id,person_idx)
 SELECT source_key,project_key,stream_key,missing.id,first_idx+row_number() OVER(ORDER BY missing.id COLLATE "C")-1
 FROM (SELECT DISTINCT input.id FROM unnest(requested) input(id)
       WHERE NOT EXISTS (SELECT 1 FROM pc_native_person_indices p
        WHERE p.source_id=source_key AND p.project_id=project_key AND p.stream_id=stream_key
        AND p.person_id=input.id)) missing;
 GET DIAGNOSTICS added = ROW_COUNT;
 IF added>0 THEN
   UPDATE pc_native_person_index_state SET next_idx=next_idx+added
   WHERE source_id=source_key AND project_id=project_key AND stream_id=stream_key;
 END IF;
 RETURN QUERY SELECT p.person_id,p.person_idx FROM pc_native_person_indices p
 WHERE p.source_id=source_key AND p.project_id=project_key AND p.stream_id=stream_key
 AND p.person_id=ANY(requested);
END
$$;

CREATE FUNCTION pc_native_person_link_changed() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
 invalid_after bigint;
 commit_id bigint;
 changes text;
BEGIN
 -- Replacement or removal may split a previously resolved person. The
 -- current head plus one is conservative even when metadata writes happen
 -- before the new snapshot insert in a transaction.
 EXECUTE format('SELECT coalesce(max(snapshot_id),0)+1 FROM %I.ducklake_snapshot',TG_TABLE_SCHEMA) INTO invalid_after;
 -- Native merge_adjacent does not change the rows in the identity relation.
 -- This trigger runs at COMMIT and only trusts the snapshot record written
 -- by this metadata transaction, not a preceding commit at the same head.
 EXECUTE format('SELECT snapshot_id,changes_made FROM %I.ducklake_snapshot_changes
  WHERE snapshot_id=$1 AND xmin=pg_current_xact_id()::xid AND author=''porcupine-bookkeeping-v1''
  LIMIT 1',TG_TABLE_SCHEMA) INTO commit_id,changes USING invalid_after-1;
 IF commit_id IS NOT NULL THEN
   IF TG_TABLE_NAME='ducklake_data_file' AND changes ~ '^merge_adjacent:[0-9]+(,merge_adjacent:[0-9]+)*$'
      AND ('merge_adjacent:'||TG_ARGV[3])=ANY(string_to_array(changes,',')) THEN
     RETURN NULL;
   END IF;
   invalid_after := commit_id;
 END IF;
 UPDATE pc_native_person_index_state
 SET unsafe_after=greatest(unsafe_after,invalid_after)
 WHERE source_id=TG_ARGV[0] AND project_id=TG_ARGV[1] AND stream_id=TG_ARGV[2];
 RETURN NULL;
END
$$;

CREATE FUNCTION pc_native_install_person_index(catalog_schema text, source_key text, project_key text, stream_key text)
RETURNS void LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
 link_table_id bigint;
BEGIN
 IF to_regclass(format('%I.ducklake_data_file',catalog_schema)) IS NULL OR
    to_regclass(format('%I.ducklake_delete_file',catalog_schema)) IS NULL OR
    to_regclass(format('%I.ducklake_table',catalog_schema)) IS NULL THEN
   RETURN;
 END IF;
 EXECUTE format('SELECT table_id FROM %I.ducklake_table WHERE table_name=''identity_links'' AND end_snapshot IS NULL',catalog_schema)
 INTO link_table_id;
 IF link_table_id IS NULL THEN RETURN; END IF;
 INSERT INTO pc_native_person_index_state(source_id,project_id,stream_id)
 VALUES(source_key,project_key,stream_key) ON CONFLICT DO NOTHING;
 EXECUTE format('DROP TRIGGER IF EXISTS pc_native_person_link_retire ON %I.ducklake_data_file',catalog_schema);
 EXECUTE format('DROP TRIGGER IF EXISTS pc_native_person_link_remove ON %I.ducklake_data_file',catalog_schema);
 EXECUTE format('DROP TRIGGER IF EXISTS pc_native_person_link_delete ON %I.ducklake_delete_file',catalog_schema);
 EXECUTE format('DROP TRIGGER IF EXISTS pc_native_person_link_delete_change ON %I.ducklake_delete_file',catalog_schema);
 EXECUTE format('CREATE CONSTRAINT TRIGGER pc_native_person_link_retire AFTER UPDATE ON %I.ducklake_data_file
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.table_id=%s)
 EXECUTE FUNCTION pc_native_person_link_changed(%L,%L,%L,%L)',catalog_schema,link_table_id,source_key,project_key,stream_key,link_table_id);
 EXECUTE format('CREATE CONSTRAINT TRIGGER pc_native_person_link_remove AFTER DELETE ON %I.ducklake_data_file
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.table_id=%s AND OLD.end_snapshot IS NULL)
 EXECUTE FUNCTION pc_native_person_link_changed(%L,%L,%L,%L)',catalog_schema,link_table_id,source_key,project_key,stream_key,link_table_id);
 EXECUTE format('CREATE CONSTRAINT TRIGGER pc_native_person_link_delete AFTER INSERT ON %I.ducklake_delete_file
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.table_id=%s)
 EXECUTE FUNCTION pc_native_person_link_changed(%L,%L,%L,%L)',catalog_schema,link_table_id,source_key,project_key,stream_key,link_table_id);
 EXECUTE format('CREATE CONSTRAINT TRIGGER pc_native_person_link_delete_change AFTER UPDATE OR DELETE ON %I.ducklake_delete_file
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.table_id=%s)
 EXECUTE FUNCTION pc_native_person_link_changed(%L,%L,%L,%L)',catalog_schema,link_table_id,source_key,project_key,stream_key,link_table_id);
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
 PERFORM pc_native_install_person_index(catalog_schema,h.source_id,h.project_id,h.stream_id);
END
$$;
DO $$
DECLARE h record;
BEGIN
 FOR h IN SELECT source_id,project_id,catalog_id,stream_id FROM pc_native_hosted_streams LOOP
   PERFORM pc_native_install_person_index('pc_lake_' || replace(h.catalog_id,'-',''),h.source_id,h.project_id,h.stream_id);
 END LOOP;
END
$$;
`
