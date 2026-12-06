package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/olup/porcupine/internal/buildinfo"
)

// Version 1 is the registry layout written before numbered migrations existed.
// Keep its released definitions unchanged when appending later versions.
const nativeRegistrySchemaV1 = `CREATE TABLE IF NOT EXISTS pc_native_sources(source_id text PRIMARY KEY,fingerprint text NOT NULL);
 CREATE TABLE IF NOT EXISTS pc_native_projects(source_id text NOT NULL REFERENCES pc_native_sources(source_id),project_id text NOT NULL,catalog_id text NOT NULL,ready integer NOT NULL DEFAULT 0,deleted integer NOT NULL DEFAULT 0,PRIMARY KEY(source_id,project_id));`

var nativeRegistrySteps = []string{
	nativeRegistrySchemaV1 + `
CREATE TABLE pc_native_registry_version(id integer PRIMARY KEY CHECK(id=1),version integer NOT NULL CHECK(version>0));`,
	`ALTER TABLE pc_native_projects ADD CONSTRAINT pc_native_projects_ready_valid CHECK(ready IN (0,1));
ALTER TABLE pc_native_projects ADD CONSTRAINT pc_native_projects_deleted_valid CHECK(deleted IN (0,1));
CREATE TABLE pc_native_cleanup (
source_id text NOT NULL,project_id text NOT NULL,attempt_id text NOT NULL,
next_attempt bigint NOT NULL,last_attempt bigint NOT NULL,last_success bigint NOT NULL DEFAULT 0,
state text NOT NULL CHECK(state IN ('running','waiting','failed','ok','interrupted')),
failed integer NOT NULL DEFAULT 0 CHECK(failed IN (0,1)),
PRIMARY KEY(source_id,project_id),FOREIGN KEY(source_id,project_id) REFERENCES pc_native_projects(source_id,project_id));`,
	`CREATE TABLE pc_native_hosted_deletion (
source_id text NOT NULL,project_id text NOT NULL,stream_id text NOT NULL,
final_sequence bigint NOT NULL CHECK(final_sequence>=0),
PRIMARY KEY(source_id,project_id),FOREIGN KEY(source_id,project_id) REFERENCES pc_native_projects(source_id,project_id));`,
	`CREATE TABLE pc_native_compaction (
source_id text NOT NULL,project_id text NOT NULL,attempt_id text NOT NULL,
next_attempt bigint NOT NULL,last_attempt bigint NOT NULL,
state text NOT NULL CHECK(state IN ('running','waiting','failed','ok','interrupted')),
checked_layout_snapshot bigint NOT NULL DEFAULT 0,
PRIMARY KEY(source_id,project_id),FOREIGN KEY(source_id,project_id) REFERENCES pc_native_projects(source_id,project_id));`,
	`ALTER TABLE pc_native_cleanup ADD COLUMN snapshots_expired bigint NOT NULL DEFAULT 0 CHECK(snapshots_expired>=0),
ADD COLUMN files_deleted bigint NOT NULL DEFAULT 0 CHECK(files_deleted>=0),
ADD COLUMN last_error text NOT NULL DEFAULT '' CHECK(last_error IN ('','restore_guard','failed','interrupted')),
ADD COLUMN file_cutoff timestamptz, ADD COLUMN files_observed_at timestamptz,
ADD COLUMN file_set text,
ADD CHECK((file_cutoff IS NULL) = (files_observed_at IS NULL) AND (file_cutoff IS NULL) = (file_set IS NULL));`,
	`ALTER TABLE pc_native_sources ADD COLUMN encrypted boolean NOT NULL DEFAULT false;`,
	`CREATE TABLE pc_native_direct_uploads (
 source_id text NOT NULL, project_id text NOT NULL, catalog_id text NOT NULL, stream_id text NOT NULL,
 fence_epoch bigint NOT NULL CHECK(fence_epoch>0), fence_nonce text NOT NULL, attempt_id text NOT NULL,
 object_key text NOT NULL, state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','started','uploaded')),
 retired boolean NOT NULL DEFAULT false, witnessed_at timestamptz, next_check_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(source_id,project_id,object_key),
 FOREIGN KEY(source_id,project_id) REFERENCES pc_native_projects(source_id,project_id),
 CHECK(witnessed_at IS NULL OR retired));
CREATE INDEX pc_native_direct_uploads_attempt ON pc_native_direct_uploads(source_id,project_id,attempt_id);
CREATE INDEX pc_native_direct_uploads_cleanup ON pc_native_direct_uploads(source_id,project_id,next_check_at,object_key);
CREATE INDEX pc_native_direct_uploads_retired ON pc_native_direct_uploads(source_id,next_check_at,project_id,object_key)
 WHERE retired AND state='started';
CREATE TABLE pc_native_direct_live_uuids (
 source_id text NOT NULL, project_id text NOT NULL, stream_id text NOT NULL, uuid bytea NOT NULL, admitted_at timestamptz NOT NULL,
 PRIMARY KEY(source_id,project_id,stream_id,uuid),
 FOREIGN KEY(source_id,project_id) REFERENCES pc_native_projects(source_id,project_id));
CREATE INDEX pc_native_direct_live_uuids_age ON pc_native_direct_live_uuids(source_id,project_id,stream_id,admitted_at,uuid);
CREATE TABLE pc_native_direct_live_positions (
 source_id text NOT NULL, project_id text NOT NULL, stream_id text NOT NULL,
 snapshot_id bigint NOT NULL CHECK(snapshot_id>=0), retention_ns bigint NOT NULL CHECK(retention_ns>0),
 PRIMARY KEY(source_id,project_id,stream_id),
 FOREIGN KEY(source_id,project_id) REFERENCES pc_native_projects(source_id,project_id));
CREATE TABLE pc_native_direct_live_duplicates (
 source_id text NOT NULL, project_id text NOT NULL, stream_id text NOT NULL,
 batch_id text NOT NULL, fingerprint text NOT NULL,
 PRIMARY KEY(source_id,project_id,stream_id,batch_id),
 FOREIGN KEY(source_id,project_id) REFERENCES pc_native_projects(source_id,project_id));`,
	nativeRegistryDirectUploadSeal,
	hostedBookkeepingRegistryStep,
	hostedCompactionRegistryStep,
	hostedCompactionAgeRegistryStep,
	nativeRegistryDirectLiveUUIDScope,
	`ALTER TABLE pc_native_hosted_proofs DROP CONSTRAINT pc_native_hosted_proofs_evidence_json_check;
ALTER TABLE pc_native_hosted_proofs ADD CONSTRAINT pc_native_hosted_proofs_evidence_json_check CHECK(octet_length(evidence_json)<=8388608);`,
	hostedMaintenanceWakeRegistryStep,
	queryOwnedWakeRegistryStep,
	nativeRegistryPreparedImportUploads,
	hostedCompactionJobsRegistryStep,
	hostedCompactionJobUploadsRegistryStep,
	hostedCompactionCommitBatchRegistryStep,
	hostedCompactionSchedulerRegistryStep,
	hostedCompactionSchedulerReadyRegistryStep,
	hostedCompactionSchedulerDirectRegistryStep,
	hostedCompactionSchedulerPeriodRegistryStep,
	`ALTER TABLE pc_native_cleanup ADD COLUMN waiting_reason text NOT NULL DEFAULT ''
CHECK(waiting_reason IN ('','recovery floor not configured','recovery floor older than inventory','cleanup grace not elapsed','recovery floor unavailable or invalid','cleanup policy invalid'));`,
	nativeRegistryDirectLiveUUIDKey,
}

// Prepared import attempts do not own a project writer fence. Only the
// final writer transaction can claim an uploaded inventory.
const nativeRegistryPreparedImportUploads = `ALTER TABLE pc_native_direct_uploads
 ALTER COLUMN fence_epoch DROP NOT NULL,
 ALTER COLUMN fence_nonce DROP NOT NULL,
 ADD COLUMN prepared_until timestamptz,
 ADD CHECK ((prepared_until IS NULL AND fence_epoch IS NOT NULL AND fence_nonce IS NOT NULL)
 OR (prepared_until IS NOT NULL AND fence_epoch IS NULL AND fence_nonce IS NULL));`

// Notifications are hints. The schedules and abandoned-claim deadlines stay
// in the registry so a disconnected worker can rebuild its next wake time.
const hostedMaintenanceWakeRegistryStep = `
CREATE FUNCTION pc_native_notify_maintenance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' AND TG_TABLE_NAME<>'pc_native_projects' THEN
   IF NEW.next_attempt>=OLD.next_attempt THEN RETURN NULL; END IF;
 END IF;
 PERFORM pg_notify('pc_native_maintenance',NEW.source_id);
 RETURN NULL;
END
$$;
CREATE TRIGGER pc_native_maintenance_wake AFTER INSERT OR UPDATE OF next_attempt ON pc_native_compaction
FOR EACH ROW WHEN (NEW.state<>'running') EXECUTE FUNCTION pc_native_notify_maintenance();
CREATE TRIGGER pc_native_maintenance_wake AFTER INSERT OR UPDATE OF next_attempt ON pc_native_cleanup
FOR EACH ROW WHEN (NEW.state<>'running') EXECUTE FUNCTION pc_native_notify_maintenance();
CREATE TRIGGER pc_native_maintenance_ready AFTER UPDATE OF ready ON pc_native_projects
FOR EACH ROW WHEN (OLD.ready=0 AND NEW.ready=1 AND NEW.deleted=0) EXECUTE FUNCTION pc_native_notify_maintenance();`

const hostedCompactionAgeRegistryStep = `ALTER TABLE pc_native_compaction
 ADD COLUMN raw_singleton_after bigint NOT NULL DEFAULT 0;
CREATE OR REPLACE FUNCTION pc_native_note_compaction(source_key text, project_key text, admitted_rows bigint) RETURNS void
LANGUAGE sql SET search_path FROM CURRENT AS $$
 INSERT INTO pc_native_compaction AS schedule(source_id,project_id,attempt_id,next_attempt,last_attempt,state,
   pending_files,pending_weight)
 SELECT source_key,project_key,'',0,0,'ok',1,least(67108864,admitted_rows::numeric*672)::bigint
 WHERE admitted_rows>0
 ON CONFLICT (source_id,project_id) DO UPDATE SET
   pending_files=least(16,schedule.pending_files+excluded.pending_files),
   pending_weight=least(67108864,schedule.pending_weight+excluded.pending_weight),
   next_attempt=CASE WHEN schedule.state='ok'
     THEN least(schedule.next_attempt, CASE
       WHEN schedule.pending_files+excluded.pending_files >=16 OR schedule.pending_weight+excluded.pending_weight >=67108864
       THEN floor(extract(epoch FROM statement_timestamp())*1000)::bigint + mod(abs(hashtext(schedule.project_id)::bigint),60000)
       WHEN schedule.raw_singleton_after>0 THEN greatest(schedule.raw_singleton_after,schedule.last_attempt+60000,
         floor(extract(epoch FROM statement_timestamp())*1000)::bigint)
       ELSE floor(extract(epoch FROM statement_timestamp())*1000)::bigint+600000 END)
     ELSE schedule.next_attempt END;
$$;
UPDATE pc_native_compaction p SET next_attempt=least(p.next_attempt,
  floor(extract(epoch FROM statement_timestamp())*1000)::bigint + mod(abs(hashtext(p.project_id)::bigint),60000))
FROM pc_native_projects c
WHERE p.source_id=c.source_id AND p.project_id=c.project_id AND p.state='ok' AND c.ready=1 AND c.deleted=0;`

const hostedCompactionRegistryStep = `ALTER TABLE pc_native_compaction
 ADD COLUMN sweep_after bigint NOT NULL DEFAULT 0,
 ADD COLUMN pending_files bigint NOT NULL DEFAULT 0 CHECK(pending_files>=0),
 ADD COLUMN pending_weight bigint NOT NULL DEFAULT 0 CHECK(pending_weight>=0),
 ADD COLUMN native_pending boolean NOT NULL DEFAULT false;
CREATE INDEX pc_native_compaction_due ON pc_native_compaction(source_id,next_attempt);
INSERT INTO pc_native_compaction(source_id,project_id,attempt_id,next_attempt,last_attempt,state)
SELECT source_id,project_id,'',0,0,'ok' FROM pc_native_projects WHERE ready=1 AND deleted=0
ON CONFLICT DO NOTHING;

CREATE FUNCTION pc_native_note_compaction(source_key text, project_key text, admitted_rows bigint) RETURNS void
LANGUAGE sql SET search_path FROM CURRENT AS $$
 INSERT INTO pc_native_compaction AS schedule(source_id,project_id,attempt_id,next_attempt,last_attempt,state,
   pending_files,pending_weight)
 SELECT source_key,project_key,'',0,0,'ok',1,least(67108864,admitted_rows::numeric*672)::bigint
 WHERE admitted_rows>0
 ON CONFLICT (source_id,project_id) DO UPDATE SET
   pending_files=least(32,schedule.pending_files+excluded.pending_files),
   pending_weight=least(67108864,schedule.pending_weight+excluded.pending_weight),
   next_attempt=CASE WHEN schedule.state='ok' AND
      (schedule.pending_files+excluded.pending_files >=32 OR schedule.pending_weight+excluded.pending_weight >=67108864)
     THEN least(schedule.next_attempt, floor(extract(epoch FROM statement_timestamp())*1000)::bigint
       + mod(abs(hashtext(schedule.project_id)::bigint),60000))
     ELSE schedule.next_attempt END;
$$;
CREATE OR REPLACE FUNCTION pc_native_capture_hosted_commit() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE change jsonb;
BEGIN
 IF NEW.author='porcupine-bookkeeping-v1' THEN
   change := NEW.commit_extra_info::jsonb;
   PERFORM pc_native_apply_hosted_commit(TG_TABLE_SCHEMA,change);
   IF (change->>'compaction_rows')::bigint>0 THEN
     PERFORM pc_native_note_compaction(change->>'source',change->>'project',(change->>'compaction_rows')::bigint);
   END IF;
   NEW.commit_extra_info := NULL;
 END IF;
 RETURN NEW;
END
$$;`

const nativeRegistryDirectUploadSeal = `ALTER TABLE pc_native_projects ADD COLUMN direct_uploads_sealed boolean NOT NULL DEFAULT false;
UPDATE pc_native_projects p SET direct_uploads_sealed=true FROM pc_native_hosted_deletion d
WHERE p.source_id=d.source_id AND p.project_id=d.project_id;`

// The fenced writer updates positions and UUIDs in the same transaction. The
// project deletion path removes both together, so UUID inserts need no FK
// check for every event. The migration fails if a row has no matching position.
const nativeRegistryDirectLiveUUIDScope = `
ALTER TABLE pc_native_direct_live_positions ADD COLUMN scope_id bigint GENERATED ALWAYS AS IDENTITY UNIQUE;
ALTER TABLE pc_native_direct_live_uuids RENAME TO pc_native_direct_live_uuids_old;
CREATE TABLE pc_native_direct_live_uuids (
 scope_id bigint NOT NULL, uuid bytea NOT NULL, admitted_at timestamptz NOT NULL);
INSERT INTO pc_native_direct_live_uuids(scope_id,uuid,admitted_at)
SELECT p.scope_id,u.uuid,u.admitted_at FROM pc_native_direct_live_uuids_old u
LEFT JOIN pc_native_direct_live_positions p USING(source_id,project_id,stream_id);
DROP TABLE pc_native_direct_live_uuids_old;
ALTER TABLE pc_native_direct_live_uuids ADD PRIMARY KEY(scope_id,uuid);
CREATE INDEX pc_native_direct_live_uuids_age ON pc_native_direct_live_uuids(scope_id,admitted_at);`

// Keep the SQL and Go encoders in sync. Inline the expression into the
// migration rather than invoking a SQL function for every existing row.
const nativeRegistryLiveUUIDKeyExpression = `CASE
  WHEN octet_length(raw)=36 AND encode(raw,'escape') COLLATE "C" ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
   THEN decode('01'||replace(encode(raw,'escape'),'-',''),'hex')
  WHEN octet_length(raw)=148 AND encode(raw,'escape') COLLATE "C" ~ '^porcupine-ingest-v1:[0-9a-f]{128}$'
   THEN decode('02'||substr(encode(raw,'escape'),21),'hex')
  WHEN octet_length(raw)=155 AND encode(raw,'escape') COLLATE "C" ~ '^porcupine-import-person-v1:[0-9a-f]{128}$'
   THEN decode('03'||substr(encode(raw,'escape'),28),'hex')
  ELSE decode('00','hex')||raw END`

// Rebuild the table and both indexes once, preserving every UUID and arrival.
// The codec is lossless: only exact lowercase canonical values are packed and
// everything else, including arbitrary byte strings, carries a raw tag.
const nativeRegistryDirectLiveUUIDKey = `
CREATE FUNCTION pc_native_live_uuid_key(raw bytea) RETURNS bytea
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT ` + nativeRegistryLiveUUIDKeyExpression + `
$$;
ALTER TABLE pc_native_direct_live_uuids RENAME TO pc_native_direct_live_uuids_old;
CREATE TABLE pc_native_direct_live_uuids (
 scope_id bigint NOT NULL, uuid_key bytea NOT NULL, admitted_at timestamptz NOT NULL);
INSERT INTO pc_native_direct_live_uuids(scope_id,uuid_key,admitted_at)
SELECT scope_id,` + nativeRegistryLiveUUIDKeyExpression + `,admitted_at
FROM pc_native_direct_live_uuids_old AS old(scope_id,raw,admitted_at);
DROP TABLE pc_native_direct_live_uuids_old;
ALTER TABLE pc_native_direct_live_uuids ADD PRIMARY KEY(scope_id,uuid_key);
CREATE INDEX pc_native_direct_live_uuids_age ON pc_native_direct_live_uuids(scope_id,admitted_at);
ANALYZE pc_native_direct_live_uuids;`

// Caller holds the domain initialization advisory lock. Catalog metadata can
// use a different database from application control, so lake owns this runner.
func migrateNativeRegistry(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SET LOCAL lock_timeout = '15s'"); err != nil {
		return err
	}
	var versioned bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('pc_native_registry_version') IS NOT NULL`).Scan(&versioned); err != nil {
		return err
	}
	version := 0
	if versioned {
		var rows int
		if err := tx.QueryRowContext(ctx, `SELECT count(*),coalesce(max(version),0) FROM pc_native_registry_version WHERE id=1`).Scan(&rows, &version); err != nil {
			return err
		}
		if rows != 1 || version < 1 {
			return errors.New("invalid native registry schema version")
		}
		if version > len(nativeRegistrySteps) {
			return buildinfo.SchemaTooNew("PostgreSQL native registry", version, len(nativeRegistrySteps))
		}
	} else if err := validateUnversionedNativeRegistry(ctx, tx); err != nil {
		return err
	}
	for ; version < len(nativeRegistrySteps); version++ {
		if _, err := tx.ExecContext(ctx, nativeRegistrySteps[version]); err != nil {
			return fmt.Errorf("apply native registry schema version %d: %w", version+1, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO pc_native_registry_version(id,version) VALUES(1,$1) ON CONFLICT(id) DO UPDATE SET version=excluded.version`, version+1); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func validateUnversionedNativeRegistry(ctx context.Context, tx *sql.Tx) error {
	// Exact column/type/nullability order prevents adoption of an unrelated or
	// partially upgraded format. Other application/DuckLake schemas may coexist.
	expected := map[string]string{
		"pc_native_sources":  "source_id:text:NO:,fingerprint:text:NO:",
		"pc_native_projects": "source_id:text:NO:,project_id:text:NO:,catalog_id:text:NO:,ready:integer:NO:0,deleted:integer:NO:0",
	}
	found := 0
	for table, shape := range expected {
		var actual sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT string_agg(column_name||':'||data_type||':'||is_nullable||':'||coalesce(column_default,''),',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=$1`, table).Scan(&actual); err != nil {
			return err
		}
		if actual.Valid {
			found++
			if actual.String != shape {
				return errors.New("unsupported unversioned native registry; explicit offline migration is required")
			}
		}
	}
	if found == 1 {
		return errors.New("incomplete unversioned native registry; explicit offline migration is required")
	}
	var tables int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_schema=current_schema() AND table_name LIKE 'pc\_native\_%' ESCAPE '\'`).Scan(&tables); err != nil {
		return err
	}
	if tables != found {
		return errors.New("unknown unversioned native registry tables; explicit offline migration is required")
	}
	if found == 0 {
		return nil
	}
	var constraints int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM pg_constraint WHERE conrelid IN ('pc_native_sources'::regclass,'pc_native_projects'::regclass)`).Scan(&constraints); err != nil {
		return err
	}
	if constraints != 3 {
		return errors.New("unsupported unversioned native registry constraints")
	}
	for table, columns := range map[string][]string{"pc_native_sources": {"source_id"}, "pc_native_projects": {"source_id", "project_id"}} {
		var key sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT string_agg(a.attname,',' ORDER BY k.ordinality)
FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY k(attnum,ordinality)
JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=k.attnum
WHERE n.nspname=current_schema() AND t.relname=$1 AND c.contype='p'`, table).Scan(&key); err != nil {
			return err
		}
		if !key.Valid || key.String != strings.Join(columns, ",") {
			return errors.New("unsupported unversioned native registry constraints")
		}
	}
	var validForeignKey bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_constraint
WHERE conrelid='pc_native_projects'::regclass AND confrelid='pc_native_sources'::regclass AND contype='f'
AND conkey=ARRAY[1]::smallint[] AND confkey=ARRAY[1]::smallint[] AND confdeltype='a' AND confupdtype='a')`).Scan(&validForeignKey); err != nil {
		return err
	}
	if !validForeignKey {
		return errors.New("unsupported unversioned native registry foreign key")
	}
	return nil
}
