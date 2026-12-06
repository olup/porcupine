package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestDuckLakeS3SharedPostgresHostedCompactionJobBatchCommit(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	for _, kind := range []string{"compact", "squash"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			testHostedCompactionJobBatchCommit(t, kind)
		})
	}
}

func testHostedCompactionJobBatchCommit(t *testing.T, kind string) {
	t.Helper()
	ctx, writer, reader, config := sharedNativeStores(t)
	db := writer.SharedCatalog
	coordinator := directLiveTestCoordinator(t, db)
	scope := newCompactionTestProject(t, reader, config.SharedSourceID, "job-batch")
	var checkpoint NativeEffectCheckpoint
	for i := range 3 {
		checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, 1)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Control service runs its own migrations. Use minimal corresponding
	// control tables here to exercise the real native commit function and
	// its transaction boundaries without importing the control package.
	exec(`
CREATE TABLE tenants(id text PRIMARY KEY);
CREATE TABLE projects(id text PRIMARY KEY,tenant_id text REFERENCES tenants(id));
CREATE TABLE tenant_deletions(tenant_id text PRIMARY KEY);
CREATE TABLE project_deletions(project_id text PRIMARY KEY);
CREATE TABLE hosted_worker_incarnations(incarnation_id text PRIMARY KEY, expires_at timestamptz);
CREATE TABLE hosted_jobs(id text PRIMARY KEY,project_id text,kind text,unit_key text,
 attempt bigint,lease_owner text,lease_expires_at timestamptz,state text,finished_at timestamptz,output_manifest text,input_ref text);
CREATE TABLE hosted_project_activity(project_id text,activity_id text,incarnation_id text,PRIMARY KEY(project_id,activity_id));
CREATE FUNCTION lock_hosted_direct_projects(project_ids text[]) RETURNS text[]
LANGUAGE sql VOLATILE AS $$
 WITH tenants_locked AS MATERIALIZED (
  SELECT t.id FROM tenants t WHERE t.id IN (SELECT p.tenant_id FROM projects p WHERE p.id=ANY(project_ids))
  ORDER BY t.id FOR SHARE SKIP LOCKED
 )
 SELECT ARRAY(SELECT p.id FROM projects p JOIN tenants_locked t ON t.id=p.tenant_id
 WHERE p.id=ANY(project_ids) ORDER BY p.id FOR SHARE OF p SKIP LOCKED);
$$;
INSERT INTO tenants VALUES('tenant');
INSERT INTO hosted_worker_incarnations VALUES('owner',clock_timestamp()+interval '5 minutes');`)
	exec("INSERT INTO projects VALUES($1,'tenant')", scope.Key.ProjectID)
	job := HostedCompactionJob{ID: "job", Kind: kind, ProjectID: scope.Key.ProjectID, Attempt: 1, LeaseOwner: "owner", ActivityID: "activity"}
	exec(`INSERT INTO hosted_jobs(id,project_id,kind,unit_key,attempt,lease_owner,lease_expires_at,state)
VALUES($1,$2,$3,'native-compaction',1,'owner',clock_timestamp()+interval '5 minutes','running')`, job.ID, job.ProjectID, kind)
	assert := func(ctx context.Context, tx *sql.Tx) error {
		var one int
		return tx.QueryRowContext(ctx, `SELECT 1 FROM hosted_jobs WHERE id=$1 AND attempt=$2 AND state='running' FOR UPDATE`, job.ID, job.Attempt).Scan(&one)
	}
	record := func(ctx context.Context, tx *sql.Tx, input string) error {
		_, err := tx.ExecContext(ctx, `UPDATE hosted_jobs SET input_ref=$2 WHERE id=$1`, job.ID, input)
		return err
	}
	exec(`UPDATE pc_native_compaction SET native_pending=true WHERE project_id=$1`, scope.Key.ProjectID)
	claim := hostedGroupedCompactionClaim{
		nativeCleanupAttempt: nativeCleanupAttempt{ProjectID: job.ProjectID, ID: "job:1"},
		catalogID:            scope.CatalogID,
	}
	var err error
	if kind == "compact" {
		claim, err = writer.claimHostedCompactionJob(ctx, config.SharedSourceID, job, assert)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		exec("UPDATE pc_native_compaction SET attempt_id='other-compaction',pending_files=7,state='running' WHERE project_id=$1", job.ProjectID)
	}
	plan := compactionTestPlan(t, writer, scope, "current_events", "1")
	plan.units[0].tier = 1
	p := &preparedHostedCompaction{}
	defer func() { p.catalog.releaseBuffers() }()
	if err := writer.prepareHostedCompaction(ctx, plan, p); err != nil {
		t.Fatal(err)
	}
	// Exercise the batch against a one-row prefix reservation, just as the
	// production claim creates before reading any Parquet objects.
	job.UploadAttempt = uuid.Must(uuid.NewV7()).String()
	unit := &p.replacements[0]
	if len(unit.outputs) != 6 {
		t.Fatalf("hourly layout produced %d outputs, want 6", len(unit.outputs))
	}
	for i := range unit.outputs {
		f := &unit.outputs[i]
		f.path = strings.Replace(f.path, "ducklake-", "ducklake-"+job.UploadAttempt+"-", 1)
		f.uri, err = p.catalog.objectURI(f.table.path, f.path, true)
		if err != nil {
			t.Fatal(err)
		}
	}
	key, err := writer.directUploadKey(scope, unit.outputs[0].uri)
	if err != nil {
		t.Fatal(err)
	}
	prefix := path.Dir(key) + "/ducklake-" + job.UploadAttempt + "-"
	job.reservation = &hostedCompactionClaimReply{ObjectPrefix: prefix}
	exec(`INSERT INTO pc_native_direct_uploads
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,object_key,state,job_id,job_attempt,object_prefix)
VALUES($1,$2,$3,$4,1,$5,$6,$7,'started',$5,1,true)`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, job.ID, job.UploadAttempt, prefix)
	if err := writer.uploadHostedCompactionJob(ctx, job, p, plan.units[0], assert, record); err != nil {
		t.Fatal(err)
	}

	// An unrelated new file and epoch may arrive during preparation.
	appendCompactionTestEvents(t, reader, coordinator, scope, checkpoint, 3, 1)
	snapshot := compactionTestSnapshot(t, reader, scope)
	var pendingBefore int
	if err := db.QueryRowContext(ctx, "SELECT pending_files FROM pc_native_compaction WHERE project_id=$1", job.ProjectID).Scan(&pendingBefore); err != nil {
		t.Fatal(err)
	}
	unchanged := func() {
		t.Helper()
		var state string
		var count int
		if err := db.QueryRowContext(ctx, `SELECT state,(SELECT count(*) FROM pc_native_direct_uploads WHERE job_id=$1) FROM hosted_jobs WHERE id=$1`, job.ID).Scan(&state, &count); err != nil || state != "running" || count != 1 {
			t.Fatalf("failed commit changed queue or upload ledger: %s %d %v", state, count, err)
		}
		if got := compactionTestSnapshot(t, reader, scope); got != snapshot {
			t.Fatalf("failed commit advanced snapshot: %d != %d", got, snapshot)
		}
	}
	// A competing project writer must block the optimistic commit.
	owner := acquireFenceSession(t, coordinator, scope.Key)
	stats, err := writer.commitHostedCompactionJobBatch(ctx, job, claim, p)
	if releaseErr := owner.Release(); releaseErr != nil {
		t.Fatal(releaseErr)
	}
	if !errors.Is(err, ErrProjectWriteBusy) || stats.Completed || stats.RowsCompacted != 0 {
		t.Fatal(stats, err)
	}
	unchanged()

	// A later job attempt may never commit this attempt's output.
	exec("UPDATE hosted_jobs SET attempt=2 WHERE id=$1", job.ID)
	if stats, err := writer.commitHostedCompactionJobBatch(ctx, job, claim, p); !errors.Is(err, ErrHostedCompactionLeaseLost) || stats.Completed || stats.RowsCompacted != 0 {
		t.Fatal(stats, err)
	}
	unchanged()
	exec("UPDATE hosted_jobs SET attempt=1 WHERE id=$1", job.ID)

	// Exact selected metadata is part of the optimistic witness, not just
	// the continued existence of the same file IDs.
	input := p.replacements[0].inputs[0]
	edit := compactionTestSQL(scope, `UPDATE meta.ducklake_data_file SET file_size_bytes=$2 WHERE data_file_id=$1`)
	exec(edit, input.id, input.size+1)
	if stats, err := writer.commitHostedCompactionJobBatch(ctx, job, claim, p); !errors.Is(err, ErrHostedCompactionConflict) || stats.Completed || stats.RowsCompacted != 0 {
		t.Fatal(stats, err)
	}
	unchanged()
	exec(edit, input.id, input.size)

	// A mismatched prefix reservation cannot authorize even a completely
	// uploaded unit. Native metadata and lease completion must roll back.
	replacementPrefix := strings.Replace(prefix, job.UploadAttempt, uuid.Must(uuid.NewV7()).String(), 1)
	exec("UPDATE pc_native_direct_uploads SET object_key=$2 WHERE job_id=$1", job.ID, replacementPrefix)
	if stats, err := writer.commitHostedCompactionJobBatch(ctx, job, claim, p); !errors.Is(err, ErrProjectWriteFenceStale) || stats.Completed || stats.RowsCompacted != 0 {
		t.Fatal(stats, err)
	}
	unchanged()
	exec("UPDATE pc_native_direct_uploads SET object_key=$2 WHERE job_id=$1", job.ID, prefix)

	// Inject a failure at the final activity deletion, after every native
	// mutation and the queue completion. The whole implicit transaction
	// must roll back, retaining the immutable output in the cleanup ledger.
	if stats, err := writer.commitHostedCompactionJobBatch(ctx, job, claim, p); !errors.Is(err, ErrHostedCompactionLeaseLost) || stats.Completed || stats.RowsCompacted != 0 {
		t.Fatal(stats, err)
	}
	unchanged()
	exec("INSERT INTO hosted_project_activity VALUES($1,$2,$3)", job.ProjectID, job.ActivityID, job.LeaseOwner)

	before, err := readHostedStream(ctx, db, scope.Key)
	if err != nil {
		t.Fatal(err)
	}
	stats, err = writer.commitHostedCompactionJobBatch(ctx, job, claim, p)
	if err != nil || !stats.Completed || stats.FilesProcessed != 3 || stats.FilesCreated != 6 || stats.RowsCompacted != 6 {
		t.Fatalf("multi-output commit failed: %+v, %v", stats, err)
	}
	after, err := readHostedStream(ctx, db, scope.Key)
	if err != nil || before.Ack != after.Ack || before.High != after.High || after.Epoch <= before.Epoch || after.Generation != before.Generation+2 {
		t.Fatalf("compaction changed native effect acknowledgment or failed to advance fence: %+v %+v %v", before, after, err)
	}
	var nativePending bool
	if err := db.QueryRowContext(ctx, "SELECT native_pending FROM pc_native_compaction WHERE project_id=$1", scope.Key.ProjectID).Scan(&nativePending); err != nil || !nativePending {
		t.Fatalf("direct commit lost native continuation: %v %v", nativePending, err)
	}
	if kind == "squash" {
		var attempt string
		var pending int
		if err := db.QueryRowContext(ctx, "SELECT attempt_id,pending_files FROM pc_native_compaction WHERE project_id=$1", job.ProjectID).Scan(&attempt, &pending); err != nil || attempt != "other-compaction" || pending != pendingBefore {
			t.Fatalf("squash altered ordinary compaction schedule: %q %d %v", attempt, pending, err)
		}
	}
	if !stats.CompletedByJobCommit {
		t.Fatal("job and activity did not complete in catalog commit")
	}
	var state, manifest string
	var uploads, activities int
	if err := db.QueryRowContext(ctx, `SELECT state,output_manifest,(SELECT count(*) FROM pc_native_direct_uploads WHERE job_id=$1),
(SELECT count(*) FROM hosted_project_activity WHERE project_id=$2) FROM hosted_jobs WHERE id=$1`, job.ID, job.ProjectID).Scan(&state, &manifest, &uploads, &activities); err != nil || state != "done" || manifest == "" || uploads != 0 || activities != 0 {
		t.Fatalf("catalog and control completion disagree: %s %q %d %d %v", state, manifest, uploads, activities, err)
	}
	var decoded struct {
		Objects []string `json:"objects"`
		Inputs  []int64  `json:"input_file_ids"`
	}
	if err := json.Unmarshal([]byte(manifest), &decoded); err != nil || len(decoded.Objects) != 6 || len(decoded.Inputs) != 3 {
		t.Fatalf("manifest lost exact inputs or outputs: %q %v", manifest, err)
	}
	if got := compactionTestSnapshot(t, reader, scope); got != snapshot+1 {
		t.Fatalf("commit snapshot %d, want %d", got, snapshot+1)
	}
	if rows := compactionTestQuery(t, reader, scope, "SELECT count(*)::VARCHAR FROM lake.current_events"); len(rows) != 1 || rows[0] != "8" {
		t.Fatalf("compaction changed visible rows: %v", rows)
	}
}
