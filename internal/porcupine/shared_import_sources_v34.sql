-- Shared control schema 34: metadata only; no source or parser payload bytes.
ALTER TABLE import_uploads DROP CONSTRAINT import_uploads_state_check;
ALTER TABLE import_uploads ADD CONSTRAINT import_uploads_state_check CHECK(state IN ('uploading','queued','processing','paused','completed','cancelled','failed','expired'));
-- Frozen source declarations are separate from accepted-event progress.
ALTER TABLE import_uploads ADD COLUMN retry_at_ms BIGINT NOT NULL DEFAULT 0 CHECK(retry_at_ms>=0);
ALTER TABLE import_uploads ADD COLUMN submitted_at TEXT NOT NULL DEFAULT '';
ALTER TABLE import_uploads ADD COLUMN tenant_id TEXT NOT NULL DEFAULT '';
ALTER TABLE import_uploads ADD COLUMN manifest_json TEXT NOT NULL DEFAULT '';
ALTER TABLE import_uploads ADD COLUMN policy_json TEXT NOT NULL DEFAULT '';
ALTER TABLE import_uploads ADD COLUMN authority_json TEXT NOT NULL DEFAULT '';
ALTER TABLE import_uploads ADD COLUMN authority_revision BIGINT NOT NULL DEFAULT 0 CHECK(authority_revision>=0);
ALTER TABLE import_uploads ADD COLUMN authority_expires_at_ms BIGINT NOT NULL DEFAULT 0 CHECK(authority_expires_at_ms>=0);
ALTER TABLE import_uploads ADD COLUMN source_generation TEXT NOT NULL DEFAULT '';
ALTER TABLE import_uploads ADD COLUMN source_store_id TEXT NOT NULL DEFAULT '';
ALTER TABLE import_uploads ADD COLUMN revision BIGINT NOT NULL DEFAULT 0 CHECK(revision>=0);
ALTER TABLE import_uploads ADD COLUMN reserved_encoded_bytes BIGINT NOT NULL DEFAULT 0 CHECK(reserved_encoded_bytes>=0);
ALTER TABLE import_uploads ADD COLUMN reserved_decoded_bytes BIGINT NOT NULL DEFAULT 0 CHECK(reserved_decoded_bytes>=0);
ALTER TABLE import_uploads ADD COLUMN reserved_metadata_bytes BIGINT NOT NULL DEFAULT 0 CHECK(reserved_metadata_bytes>=0);
ALTER TABLE import_uploads ADD COLUMN uploaded_encoded_bytes BIGINT NOT NULL DEFAULT 0 CHECK(uploaded_encoded_bytes>=0);
ALTER TABLE import_uploads ADD COLUMN uploaded_decoded_bytes BIGINT NOT NULL DEFAULT 0 CHECK(uploaded_decoded_bytes>=0);
ALTER TABLE import_uploads ADD COLUMN expires_at_ms BIGINT NOT NULL DEFAULT 0 CHECK(expires_at_ms>=0);
ALTER TABLE import_uploads ADD COLUMN wait_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE import_uploads ADD COLUMN cleanup_state TEXT NOT NULL DEFAULT 'none' CHECK(cleanup_state IN ('none','pending','fenced','scanning','purged'));
ALTER TABLE import_uploads ADD COLUMN cleanup_after_ms BIGINT NOT NULL DEFAULT 0 CHECK(cleanup_after_ms>=0);
ALTER TABLE import_uploads ADD COLUMN capacity_released INTEGER NOT NULL DEFAULT 0 CHECK(capacity_released IN (0,1));
ALTER TABLE import_upload_files ADD COLUMN encoded_bytes BIGINT NOT NULL DEFAULT 0 CHECK(encoded_bytes>=0);
ALTER TABLE import_upload_files ADD COLUMN block_count BIGINT NOT NULL DEFAULT 0 CHECK(block_count>=0);
ALTER TABLE import_upload_files ADD COLUMN blocks_sha256 TEXT NOT NULL DEFAULT '';
ALTER TABLE import_upload_files ADD COLUMN uploaded_blocks BIGINT NOT NULL DEFAULT 0 CHECK(uploaded_blocks>=0);
ALTER TABLE import_upload_files ADD COLUMN uploaded_encoded_bytes BIGINT NOT NULL DEFAULT 0 CHECK(uploaded_encoded_bytes>=0);
ALTER TABLE import_upload_files ADD COLUMN uploaded_decoded_bytes BIGINT NOT NULL DEFAULT 0 CHECK(uploaded_decoded_bytes>=0);
CREATE UNIQUE INDEX import_source_job_project ON import_uploads(project_id,id);
CREATE UNIQUE INDEX import_source_job_file ON import_upload_files(job_id,id);
CREATE TABLE import_source_capacity (
 scope TEXT PRIMARY KEY,
 encoded_bytes BIGINT NOT NULL CHECK(encoded_bytes>=0),
 decoded_bytes BIGINT NOT NULL CHECK(decoded_bytes>=0),
 metadata_bytes BIGINT NOT NULL CHECK(metadata_bytes>=0),
 reserved_jobs BIGINT NOT NULL CHECK(reserved_jobs>=0)
);
CREATE TABLE import_source_writes (
 id TEXT PRIMARY KEY,
 project_id TEXT NOT NULL,
 job_id TEXT NOT NULL,
 file_id TEXT NOT NULL,
 source_generation TEXT NOT NULL,
 store_id TEXT NOT NULL,
 ordinal BIGINT NOT NULL CHECK(ordinal>=0),
 descriptor_json TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('writing','registered','retired')),
 error_code TEXT NOT NULL DEFAULT '',
 cleanup_complete INTEGER NOT NULL DEFAULT 0 CHECK(cleanup_complete IN (0,1)),
 cleanup_after_ms BIGINT NOT NULL DEFAULT 0 CHECK(cleanup_after_ms>=0),
 cleanup_rounds INTEGER NOT NULL DEFAULT 0 CHECK(cleanup_rounds IN (0,1)),
 created_at_ms BIGINT NOT NULL CHECK(created_at_ms>0),
 deadline_ms BIGINT NOT NULL CHECK(deadline_ms>=created_at_ms),
 object_key TEXT NOT NULL DEFAULT '',
 object_version TEXT NOT NULL DEFAULT '',
 object_sha256 TEXT NOT NULL DEFAULT '',
 object_bytes BIGINT NOT NULL DEFAULT 0 CHECK(object_bytes>=0),
 FOREIGN KEY(project_id,job_id) REFERENCES import_uploads(project_id,id) ON DELETE CASCADE,
 FOREIGN KEY(job_id,file_id) REFERENCES import_upload_files(job_id,id) ON DELETE CASCADE
);
CREATE UNIQUE INDEX import_source_one_active_write ON import_source_writes(job_id,file_id,ordinal) WHERE state IN ('writing','registered');
CREATE INDEX import_source_writes_cleanup ON import_source_writes(job_id,state,deadline_ms);
CREATE TABLE import_source_blocks (
 job_id TEXT NOT NULL,
 file_id TEXT NOT NULL,
 ordinal BIGINT NOT NULL CHECK(ordinal>=0),
 intent_id TEXT NOT NULL UNIQUE REFERENCES import_source_writes(id) ON DELETE CASCADE,
 encoding TEXT NOT NULL CHECK(encoding IN ('identity','gzip')),
 encoded_bytes BIGINT NOT NULL CHECK(encoded_bytes>0 AND encoded_bytes<=9437184),
 decoded_bytes BIGINT NOT NULL CHECK(decoded_bytes>0 AND decoded_bytes<=8388608),
 encoded_sha256 TEXT NOT NULL CHECK(length(encoded_sha256)=64),
 decoded_sha256 TEXT NOT NULL CHECK(length(decoded_sha256)=64),
 object_key TEXT NOT NULL CHECK(object_key<>''),
 object_version TEXT NOT NULL,
 PRIMARY KEY(job_id,file_id,ordinal),
 FOREIGN KEY(job_id,file_id) REFERENCES import_upload_files(job_id,id) ON DELETE CASCADE
);
CREATE INDEX import_jobs_runnable ON import_uploads(project_id,state,updated_at,id);
CREATE INDEX import_jobs_source_cleanup ON import_uploads(cleanup_state,cleanup_after_ms);
CREATE INDEX import_jobs_source_expiry ON import_uploads(expires_at_ms) WHERE source_generation<>'';
-- Retain accepted events, file counts, parser ownership, and completed receipts.
-- An old job has no immutable source and must never become runnable.
UPDATE import_uploads SET tenant_id=(SELECT tenant_id FROM projects WHERE projects.id=import_uploads.project_id);
UPDATE import_uploads SET state='failed',error='reupload_required',completed_at=updated_at WHERE state='uploading';

-- Ownership deliberately outlives project/job deletion. It is never inferred
-- from the list of registered blocks: a failed PUT may still have an object.
CREATE TABLE import_source_cleanup (
 project_id TEXT NOT NULL,job_id TEXT NOT NULL,source_generation TEXT NOT NULL,
 tenant_id TEXT NOT NULL,store_id TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('active','pending','fenced','scanning','purged')),
 parser_after_file TEXT NOT NULL DEFAULT '',
 parser_complete INTEGER NOT NULL DEFAULT 0 CHECK(parser_complete IN (0,1)),
 revision BIGINT NOT NULL DEFAULT 1 CHECK(revision>0),
 after_ms BIGINT NOT NULL DEFAULT 0 CHECK(after_ms>=0),
 marked_at_ms BIGINT NOT NULL DEFAULT 0 CHECK(marked_at_ms>=0),
 write_deadline_ms BIGINT NOT NULL DEFAULT 0 CHECK(write_deadline_ms>=0),
 encoded_bytes BIGINT NOT NULL CHECK(encoded_bytes>=0),
 decoded_bytes BIGINT NOT NULL CHECK(decoded_bytes>=0),
 metadata_bytes BIGINT NOT NULL CHECK(metadata_bytes>=0),
 capacity_released INTEGER NOT NULL DEFAULT 0 CHECK(capacity_released IN (0,1)),
 PRIMARY KEY(project_id,job_id,source_generation)
);
CREATE INDEX import_source_cleanup_due ON import_source_cleanup(state,after_ms);

CREATE TABLE import_source_restore_holds (
 tenant_id TEXT NOT NULL,project_id TEXT NOT NULL,job_id TEXT NOT NULL,
 source_generation TEXT NOT NULL,store_id TEXT NOT NULL,
 PRIMARY KEY(project_id,job_id,source_generation,store_id)
);
CREATE INDEX import_source_restore_holds_tenant ON import_source_restore_holds(tenant_id);
