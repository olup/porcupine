ALTER TABLE hosted_worker_incarnations ADD COLUMN roles TEXT NOT NULL DEFAULT 'capture,query,jobs';

CREATE TABLE hosted_jobs (
 id TEXT PRIMARY KEY CHECK(id<>''),
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 kind TEXT NOT NULL CHECK(kind IN ('compact','import','export','backfill','cleanup')),
 unit_key TEXT NOT NULL CHECK(unit_key<>''),
 period_key TEXT CHECK(period_key IS NULL OR period_key<>''),
 state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','running','done')),
 attempt BIGINT NOT NULL DEFAULT 0 CHECK(attempt>=0),
 lease_owner TEXT,
 lease_expires_at TIMESTAMPTZ,
 input_ref TEXT NOT NULL DEFAULT '',
 output_manifest TEXT NOT NULL DEFAULT '',
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 available_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 started_at TIMESTAMPTZ,
 finished_at TIMESTAMPTZ,
 CHECK((state='pending' AND lease_owner IS NULL AND lease_expires_at IS NULL
                        AND started_at IS NULL AND finished_at IS NULL AND output_manifest='')
       OR (state='running' AND attempt>0 AND lease_owner IS NOT NULL AND lease_owner<>''
                           AND lease_expires_at IS NOT NULL AND started_at IS NOT NULL AND finished_at IS NULL AND output_manifest='')
       OR (state='done' AND attempt>0 AND lease_owner IS NULL AND lease_expires_at IS NULL
                        AND started_at IS NOT NULL AND finished_at IS NOT NULL))
);
CREATE UNIQUE INDEX hosted_jobs_active_unit ON hosted_jobs(project_id,kind,unit_key) WHERE state<>'done';
CREATE INDEX hosted_jobs_pending ON hosted_jobs(kind,available_at,created_at,id) WHERE state='pending';
CREATE INDEX hosted_jobs_project ON hosted_jobs(project_id);
CREATE INDEX hosted_jobs_expired ON hosted_jobs(kind,lease_expires_at,created_at,id) WHERE state='running';

-- Both project and tenant deletion insert these permanent fences while
-- holding project/tenant locks. The runner still registers project activity
-- before external I/O; deleting the unit revokes its right to publish.
CREATE FUNCTION fence_hosted_project_jobs() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
 DELETE FROM hosted_jobs WHERE project_id=NEW.project_id;
 RETURN NULL;
END $$;
CREATE TRIGGER hosted_jobs_project_fence AFTER INSERT ON project_deletions
FOR EACH ROW EXECUTE FUNCTION fence_hosted_project_jobs();
