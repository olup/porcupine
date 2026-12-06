package porcupine

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strconv"

	"github.com/olup/porcupine/internal/buildinfo"
	"github.com/olup/porcupine/internal/catalog"
	"github.com/olup/porcupine/internal/featureflags"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
	"github.com/olup/porcupine/internal/usage"
)

// Each operational store has an ordered list of schema steps. steps[0] is the
// complete schema of version 1; steps[n] upgrades version n to n+1. Never edit
// a released step: append a new one. The server refuses a database whose
// version is newer than the steps it knows, and refuses unknown unversioned
// databases before changing them.

//go:embed journal_schema.sql
var journalSchemaV1 string

//go:embed journal_project_queue_v10.sql
var journalProjectQueueSchemaV10 string

//go:embed journal_import_sources_v14.sql
var journalImportSourcesV14 string

//go:embed shared_import_sources_v34.sql
var sharedImportSourcesV34 string

//go:embed local_import_source_holds_v15.sql
var localImportSourceHoldsV15 string

//go:embed local_control_schema.sql
var localControlSchemaV1 string

type schemaStore struct {
	name  string
	steps []string
	// adopt reports whether a non-empty database without a version was
	// created by the pre-versioning build whose schema equals version 1.
	adopt func(context.Context, *sql.Tx) (bool, error)
}

var journalSchema = schemaStore{name: "journal", steps: []string{
	journalSchemaV1,
	// 2: export objects of a deleted project, created lazily before versioning.
	`CREATE TABLE IF NOT EXISTS project_deletion_files (project_id TEXT NOT NULL, object_key TEXT NOT NULL, upload_id TEXT NOT NULL, PRIMARY KEY(project_id, object_key, upload_id)) WITHOUT ROWID`,
	// 3: receipt age for bounded retention. Existing receipts count from the upgrade.
	`ALTER TABLE event_receipts ADD COLUMN recorded_at_ms INTEGER NOT NULL DEFAULT 0;
UPDATE event_receipts SET recorded_at_ms=CAST(strftime('%s','now') AS INTEGER)*1000;
CREATE INDEX event_receipts_recorded ON event_receipts(recorded_at_ms)`,
	// 4: bind cleanup to the namespace used before the first external upload.
	`ALTER TABLE export_files ADD COLUMN storage_id TEXT NOT NULL DEFAULT '';
ALTER TABLE project_deletion_files ADD COLUMN storage_id TEXT NOT NULL DEFAULT '';`,
	// 5: finite authority for exports submitted with an external access token.
	`CREATE TABLE export_external_authority (
job_id TEXT PRIMARY KEY REFERENCES export_jobs(id) ON DELETE CASCADE,
tenant_id TEXT NOT NULL,issuer TEXT NOT NULL,expires_at_ms INTEGER NOT NULL CHECK(expires_at_ms>0)) WITHOUT ROWID;
CREATE INDEX export_external_authority_expiry ON export_external_authority(expires_at_ms);`,
	// 6: external audit anchors have tenant ownership, never authorization grants.
	`CREATE TABLE journal_actor_tenants (
actor_id TEXT NOT NULL REFERENCES access_keys(id) ON DELETE CASCADE,
tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
PRIMARY KEY(actor_id,tenant_id)) WITHOUT ROWID;`,
	// 7: cumulative source/bucket usage and durable query admissions.
	usage.JournalSchema,
	// 8: attempt fencing and old destination ownership after credential replacement.
	output.PipelineSQLiteRetirementSchemaV1,
	// 9: retire the old owner-routed admission cache.
	`DROP TABLE shared_tenant_cache`,
	// 10: per-project usage of pending payloads in the local journal.
	journalProjectQueueSchemaV10,
	// 11: audited query deletions group durable tombstone mutations.
	`CREATE TABLE event_deletions (
mutation_id TEXT PRIMARY KEY, project_id TEXT NOT NULL REFERENCES projects(id), actor_id TEXT NOT NULL,
idempotency_key_hash TEXT NOT NULL, request_hash TEXT NOT NULL,
	matched_count INTEGER NOT NULL CHECK(matched_count>=0), created_at TEXT NOT NULL,
UNIQUE(project_id,idempotency_key_hash)) WITHOUT ROWID;
ALTER TABLE mutation_audit ADD COLUMN deletion_id TEXT REFERENCES event_deletions(mutation_id);
CREATE INDEX mutation_audit_deletion_members ON mutation_audit(deletion_id,seq) WHERE deletion_id IS NOT NULL;`,
	// 12: count accepted exceptions within the monthly event ledger.
	tenantExceptionUsageSchema + tenantExceptionBudgetSchema,
	// 13: group standalone SQL property corrections in the mutation journal.
	journalEventCorrectionSchema,
	// 14: detached immutable sources and durable import execution metadata.
	journalImportSourcesV14,
}, adopt: func(ctx context.Context, tx *sql.Tx) (bool, error) {
	return sqliteMetadataHas(ctx, tx, "journal_layout", "separate-control-v1")
}}

var hostedJournalSchema = schemaStore{name: "hosted ingestion journal", steps: []string{
	// 1: ordered admission requests and durable flush IDs.
	`CREATE TABLE worker_journal (
singleton INTEGER PRIMARY KEY CHECK(singleton=1), source_id TEXT NOT NULL CHECK(source_id<>''));
CREATE TABLE requests (
seq INTEGER PRIMARY KEY, project_id TEXT NOT NULL, batch_id TEXT,
admitted_at INTEGER NOT NULL, payload BLOB NOT NULL);
CREATE INDEX requests_project_batch ON requests(project_id,batch_id,seq);`,
}, adopt: func(context.Context, *sql.Tx) (bool, error) { return false, nil }}

const tenantExceptionUsageSchema = `ALTER TABLE tenant_usage ADD COLUMN accepted_exceptions BIGINT NOT NULL DEFAULT 0 CHECK(accepted_exceptions>=0 AND accepted_exceptions<=accepted_events);`
const tenantExceptionBudgetSchema = `ALTER TABLE tenants ADD COLUMN ingestion_monthly_exceptions BIGINT CHECK(ingestion_monthly_exceptions IS NULL OR ingestion_monthly_exceptions>=0);`
const tenantExceptionControlSchema = tenantExceptionUsageSchema + tenantExceptionBudgetSchema + `
ALTER TABLE tenant_deletion_usage ADD COLUMN accepted_exceptions BIGINT NOT NULL DEFAULT 0 CHECK(accepted_exceptions>=0 AND accepted_exceptions<=accepted_events);`

const tenantDeletionSchema = `CREATE TABLE tenant_deletions (
tenant_id TEXT PRIMARY KEY,state TEXT NOT NULL CHECK(state IN ('deleting','logically_deleted','purged')),
started_at TEXT NOT NULL,updated_at TEXT NOT NULL,error_code TEXT NOT NULL DEFAULT '');
CREATE TABLE tenant_deletion_usage (
tenant_id TEXT NOT NULL,project_id TEXT NOT NULL DEFAULT '',period_start TEXT NOT NULL,
accepted_events BIGINT NOT NULL CHECK(accepted_events>=0),PRIMARY KEY(tenant_id,project_id,period_start));`

const managedArtifactOwnershipSchema = `CREATE TABLE managed_artifact_ownership (
tenant_id TEXT NOT NULL,project_id TEXT NOT NULL,kind TEXT NOT NULL CHECK(kind IN ('export','pipeline_unpublished')),
storage_id TEXT NOT NULL,object_key TEXT NOT NULL,upload_id TEXT NOT NULL,
PRIMARY KEY(tenant_id,project_id,kind,storage_id,object_key,upload_id));`

const restoredArtifactHoldSchema = `CREATE TABLE restored_artifact_holds (
tenant_id TEXT NOT NULL,project_id TEXT NOT NULL,kind TEXT NOT NULL CHECK(kind IN ('export','pipeline')),
storage_id TEXT NOT NULL,object_key TEXT NOT NULL,upload_id TEXT NOT NULL,
PRIMARY KEY(tenant_id,project_id,kind,storage_id,object_key,upload_id));`

const catalogDescriptionSchema = `CREATE TABLE catalog_descriptions (
project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
event_name TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('event','property')),
property_key TEXT NOT NULL, description TEXT NOT NULL, updated_by TEXT NOT NULL, updated_at TEXT NOT NULL,
PRIMARY KEY(project_id,event_name,kind,property_key));`

// Keep cleanup ownership separate from tenant machine authorization.
const credentialOwnerSchema = `ALTER TABLE access_keys ADD COLUMN owner_tenant_id TEXT NOT NULL DEFAULT '';
CREATE INDEX access_keys_owner_tenant ON access_keys(owner_tenant_id) WHERE owner_tenant_id<>'';`

const clientIngestionKeySchema = `ALTER TABLE access_keys ADD COLUMN kind TEXT NOT NULL DEFAULT 'access' CHECK(kind IN ('access','client_ingestion'));
ALTER TABLE access_keys ADD COLUMN client_ingestion_token TEXT CHECK(
	(kind='access' AND client_ingestion_token IS NULL) OR
	(kind='client_ingestion' AND (client_ingestion_token IS NOT NULL OR revoked_at IS NOT NULL)));
CREATE UNIQUE INDEX active_client_ingestion_key ON access_keys(projects)
WHERE kind='client_ingestion' AND revoked_at IS NULL;`

// 6: operator usage rollups, samples and bounded replayable snapshots.
// 7: project catalog descriptions.
// 8: tenant ownership of operator credentials.
// 9: explicit public client ingestion credentials.
// 10: durable event catalog summaries and refresh claims.
// 11: private source maps.
// 12: durable error issues and fingerprint mappings.
// 13: monthly exception usage.
// 14: per-project feature flag definitions.
var localControlSchema = schemaStore{name: "control", steps: []string{controlSchema + localControlSchemaV1, tenantDeletionSchema, managedArtifactOwnershipSchema, restoredArtifactHoldSchema, externalAuthSQLiteTriggers, usage.ControlSchema, catalogDescriptionSchema, credentialOwnerSchema, clientIngestionKeySchema, catalog.ControlSchema, sourceMapSchema, errorIssueSchema, tenantExceptionControlSchema, featureflags.Schema, localImportSourceHoldsV15}, adopt: func(ctx context.Context, tx *sql.Tx) (bool, error) {
	return sqliteMetadataHas(ctx, tx, "local_control_source_id", "")
}}

//go:embed hosted_import_schema.sql
var hostedImportSchema string

//go:embed hosted_capture_schema.sql
var hostedCaptureSchema string

//go:embed hosted_direct_activity_v36.sql
var hostedDirectActivitySchemaV36 string

//go:embed hosted_capture_notify_v37.sql
var hostedCaptureNotifyV37 string

//go:embed hosted_direct_train_v38.sql
var hostedDirectTrainV38 string

//go:embed hosted_jobs_v41.sql
var hostedJobsSchemaV41 string

//go:embed hosted_compaction_job_claim.sql
var hostedCompactionJobClaimSQL string

//go:embed hosted_compaction_job_claim_v43.sql
var hostedCompactionJobClaimV43SQL string

//go:embed hosted_compaction_job_claim_v44.sql
var hostedCompactionJobClaimV44SQL string

//go:embed hosted_compaction_job_claim_period.sql
var hostedCompactionJobClaimPeriodSQL string

//go:embed hosted_person_job_claim.sql
var hostedPersonJobClaimSQL string

const hostedQueryAuthoritySchemaV39 = `CREATE CONSTRAINT TRIGGER hosted_query_tenant_policy
AFTER UPDATE OF hot_query_max_concurrent,hot_query_timeout_ms,hot_query_max_rows,hot_query_max_result_bytes ON tenants
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
WHEN (OLD.hot_query_max_concurrent IS DISTINCT FROM NEW.hot_query_max_concurrent
 OR OLD.hot_query_timeout_ms IS DISTINCT FROM NEW.hot_query_timeout_ms
 OR OLD.hot_query_max_rows IS DISTINCT FROM NEW.hot_query_max_rows
 OR OLD.hot_query_max_result_bytes IS DISTINCT FROM NEW.hot_query_max_result_bytes)
EXECUTE FUNCTION invalidate_hosted_capture();`

// sharedControlSteps follow the same rules for shared PostgreSQL control.
// Version 1 is idempotent because workers of that build reapplied it on start.
// 6: usage. 7: globally ordered native write epochs on the dedicated session.
// 8: shared pipelines. 9: project catalog descriptions. 10: hosted query executions.
// 11: hosted mutations. 12: hosted historical upload checkpoints. 13: shared output jobs.
// 14: hosted project activity and native seals. 15: retained project cleanup.
// 16: scheduled S3 pipeline state and attempts.
// 17: retire owner routing and journal usage publication.
// 18: carry forward hosted usage still present in the retained daily rollups.
// 19: isolate hosted pipeline capacity by tenant and project.
// 20: worker incarnation leases for hosted project activity tickets.
// 21: tenant ownership of operator credentials.
// 22: indexed hosted recovery work. 23: shared ingestion quarantine.
// 24: discover unpublished live reservations directly.
// 25: explicit public client ingestion credentials.
// 26: shared retry deadline for scheduled hosted recovery.
// 27: durable event catalog summaries and refresh claims.
// 28: distinguish hosted query deletions from single-event mutations.
// 29: private source maps.
// 30: durable error issues and fingerprint mappings.
// 31: monthly exception usage.
// 32: SQL event corrections.
// 33: per-project feature flag definitions.
// 35: cross-worker invalidation of hosted capture authority.
// 36: grouped hosted direct flush activity registration and commit authorization.
// 37: notify workers of hosted capture authority changes.
// 38: reserve and commit grouped direct live writes.
// 39: invalidate worker query authority on tenant query budget changes.
// 40: support worker tenant query leases with separate project activity tickets.
// 41: durable background units and worker role registration.
// 42: atomic hosted compaction claim and upload reservation.
// 43: refresh the bounded queued group at the runner's claim snapshot.
// 44: report bounded native claim reasons without changing the claim exchange.
// 45: period-aware compaction claims.
// 46: invalidate hosted flag snapshots in the shared worker authority cache.
// 47: advertise independently configured background job capacities.
// 48: indexed arrival and completion windows for job backlog sampling.
var sharedControlSteps = []string{
	controlSchema + sharedControlSchema,
	tenantDeletionSchema,
	managedArtifactOwnershipSchema,
	restoredArtifactHoldSchema,
	externalAuthPostgresTriggers,
	usage.ControlSchema,
	lakeapi.ProjectCoordinatorSchemaV1,
	output.PipelineSchemaV1,
	catalogDescriptionSchema,
	usage.ExecutionSchema,
	hostedMutationSchemaV1,
	hostedImportSchema,
	output.PipelineJobsPostgresSchemaV1 + output.PipelineDeliverySchemaV1 + output.ExportPostgresSchemaV1,
	hostedProjectLifecycleSchema,
	hostedProjectCleanupSchema,
	output.ScheduledPipelinePostgresSchemaV1,
	`DROP TABLE shared_project_owners, shared_workers, shared_route_nonces, worker_tenant_usage`,
	`INSERT INTO tenant_usage(tenant_id,period_start,accepted_events)
SELECT u.tenant_id, left(u.day_start,7) || '-01T00:00:00Z', sum(u.live_events + u.import_events)
FROM usage_rollups u JOIN tenants t ON t.id=u.tenant_id
WHERE u.live_events>0 OR u.import_events>0
GROUP BY u.tenant_id,left(u.day_start,7)
ON CONFLICT(tenant_id,period_start) DO UPDATE SET accepted_events=tenant_usage.accepted_events+excluded.accepted_events`,
	output.PipelineTenantCapacitySchema,
	hostedIncarnationSchemaV1,
	credentialOwnerSchema,
	hostedRecoverySchema,
	`ALTER TABLE hosted_recovery_pending ADD COLUMN quarantine_code TEXT`,
	`DROP TRIGGER hosted_recovery_reservation ON pipeline_effect_reservations;
CREATE INDEX hosted_recovery_reservation_project ON pipeline_effect_reservations(project_id);`,
	clientIngestionKeySchema,
	`ALTER TABLE hosted_recovery_pending ADD COLUMN retry_at TIMESTAMPTZ;
CREATE FUNCTION reset_hosted_recovery_retry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 NEW.retry_at := NULL;
 RETURN NEW;
END $$;
CREATE TRIGGER hosted_recovery_reset_retry BEFORE UPDATE OF generation ON hosted_recovery_pending
FOR EACH ROW WHEN (OLD.generation IS DISTINCT FROM NEW.generation) EXECUTE FUNCTION reset_hosted_recovery_retry();`,
	catalog.ControlSchema,
	hostedEventDeletionSchema,
	sourceMapSchema,
	errorIssueSchema,
	tenantExceptionControlSchema,
	hostedEventCorrectionSchema,
	featureflags.Schema,
	// 34: detached immutable sources and durable import execution metadata.
	sharedImportSourcesV34,
	hostedCaptureSchema,
	hostedDirectActivitySchemaV36,
	hostedCaptureNotifyV37,
	hostedDirectTrainV38,
	hostedQueryAuthoritySchemaV39,
	`ALTER TABLE shared_query_permits ALTER COLUMN project_id DROP NOT NULL`,
	hostedJobsSchemaV41,
	hostedCompactionJobClaimSQL,
	hostedCompactionJobClaimV43SQL,
	hostedCompactionJobClaimV44SQL,
	hostedCompactionJobClaimPeriodSQL,
	`CREATE CONSTRAINT TRIGGER hosted_feature_flag_change
AFTER INSERT OR UPDATE OR DELETE ON project_feature_flags
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION invalidate_hosted_capture();`,
	`ALTER TABLE hosted_worker_incarnations
 ADD COLUMN compact_slots INTEGER NOT NULL DEFAULT 0 CHECK(compact_slots BETWEEN 0 AND 16),
 ADD COLUMN export_slots INTEGER NOT NULL DEFAULT 0 CHECK(export_slots BETWEEN 0 AND 16)`,
	`CREATE INDEX hosted_jobs_arrival_window ON hosted_jobs(created_at) INCLUDE (kind);
CREATE INDEX hosted_jobs_completion_window ON hosted_jobs(finished_at) WHERE state='done';`,
	hostedPersonJobClaimSQL,
}

// sqliteMetadataHas reports whether metadata holds key, and value when one is given.
func sqliteMetadataHas(ctx context.Context, tx *sql.Tx, key, value string) (bool, error) {
	var table bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='metadata')`).Scan(&table); err != nil || !table {
		return false, err
	}
	var found bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM metadata WHERE key=? AND (?='' OR value=?))`, key, value, value).Scan(&found)
	return found, err
}

func schemaTooNew(store string, version, latest int) error {
	return buildinfo.SchemaTooNew(store+" database", version, latest)
}

// migrateSQLite brings one SQLite database to the latest version in a single
// transaction. PRAGMA user_version is part of that transaction.
func migrateSQLite(ctx context.Context, db *sql.DB, store schemaStore) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err := tx.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	latest := len(store.steps)
	if version > latest {
		return schemaTooNew(store.name, version, latest)
	}
	if store.name == journalSchema.name {
		for _, key := range []string{"shared_worker_id", "shared_control_source_id", "shared_worker_volume_id"} {
			found, err := sqliteMetadataHas(ctx, tx, key, "")
			if err != nil {
				return err
			}
			if found {
				return errors.New("this SQLite journal belongs to an unsupported owner-routed deployment")
			}
		}
	}
	if version == latest {
		return nil
	}
	if version == 0 {
		var tables int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'`).Scan(&tables); err != nil {
			return err
		}
		if tables > 0 {
			adopted, err := store.adopt(ctx, tx)
			if err != nil {
				return err
			}
			if !adopted {
				return fmt.Errorf("unversioned %s database is unsupported; start with an empty data directory", store.name)
			}
			version = 1
		}
	}
	for ; version < latest; version++ {
		if _, err := tx.ExecContext(ctx, store.steps[version]); err != nil {
			return fmt.Errorf("apply %s schema version %d: %w", store.name, version+1, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `PRAGMA user_version=`+strconv.Itoa(latest)); err != nil {
		return err
	}
	return tx.Commit()
}

// migrateSharedControl runs inside the caller's transaction, which already
// holds the shared initialization advisory lock.
func migrateSharedControl(ctx context.Context, tx *sql.Tx) error {
	latest := len(sharedControlSteps)
	version := 0
	var hasMetadata bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='metadata')`).Scan(&hasMetadata); err != nil {
		return err
	}
	if hasMetadata {
		var raw string
		err := tx.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key='schema_version'`).Scan(&raw)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return errors.New("unversioned shared control schema is unsupported; use an empty dedicated schema")
		case err != nil:
			return err
		default:
			if version, err = strconv.Atoi(raw); err != nil || version < 1 {
				return errors.New("invalid shared control schema version")
			}
		}
	}
	if version > latest {
		return schemaTooNew("shared control", version, latest)
	}
	if version == 0 {
		var occupied bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(
 SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname=current_schema() AND c.relkind IN ('r','p','v','m','f','S')
)`).Scan(&occupied); err != nil {
			return err
		}
		if occupied {
			return errors.New("unversioned shared control schema is unsupported; use an empty dedicated schema")
		}
		if _, err := tx.ExecContext(ctx, sharedControlSteps[0]); err != nil {
			return fmt.Errorf("apply shared control schema version 1: %w", err)
		}
		version = 1
	}
	for ; version < latest; version++ {
		if _, err := tx.ExecContext(ctx, sharedControlSteps[version]); err != nil {
			return fmt.Errorf("apply shared control schema version %d: %w", version+1, err)
		}
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES('schema_version',$1) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, strconv.Itoa(latest))
	return err
}
