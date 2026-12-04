-- Local control schema 15: restored immutable import ownership.
CREATE TABLE import_source_restore_holds (
 tenant_id TEXT NOT NULL,project_id TEXT NOT NULL,job_id TEXT NOT NULL,
 source_generation TEXT NOT NULL,store_id TEXT NOT NULL,
 PRIMARY KEY(project_id,job_id,source_generation,store_id)
);
CREATE INDEX import_source_restore_holds_tenant ON import_source_restore_holds(tenant_id);
