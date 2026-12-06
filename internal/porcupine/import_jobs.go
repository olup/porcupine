package porcupine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

const sourceJobColumns = `id,project_id,tenant_id,actor_id,source_id,state,request_hash,source_generation,source_store_id,manifest_json,policy_json,authority_json,revision,created_at,updated_at,completed_at,submitted_at,error,wait_reason,expires_at_ms,uploaded_encoded_bytes,uploaded_decoded_bytes,cleanup_state,delivery_cursor,retry_at_ms`

func scanSourceJob(row interface{ Scan(...any) error }) (storedImportJob, error) {
	var j storedImportJob
	var manifest, policy, authority string
	var expires, retry int64
	err := row.Scan(&j.ID, &j.ProjectID, &j.TenantID, &j.ActorID, &j.SourceID, &j.State, &j.ManifestSHA256, &j.SourceScope.Generation, &j.SourceStoreID, &manifest, &policy, &authority, &j.Revision, &j.CreatedAt, &j.UpdatedAt, &j.CompletedAt, &j.SubmittedAt, &j.Error, &j.WaitReason, &expires, &j.UploadedEncodedBytes, &j.UploadedDecodedBytes, &j.CleanupState, &j.DeliveryCursor, &retry)
	if err != nil {
		return j, err
	}
	if retry > 0 {
		j.RetryAt = time.UnixMilli(retry).UTC()
	}
	j.SourceScope.ProjectID, j.SourceScope.JobID = j.ProjectID, j.ID
	if expires > 0 {
		j.ExpiresAt = time.UnixMilli(expires).UTC()
	}
	for _, v := range []struct {
		raw    string
		target any
	}{{manifest, &j.Manifest}, {policy, &j.Policy}, {authority, &j.Authority}} {
		if v.raw != "" {
			if err := json.Unmarshal([]byte(v.raw), v.target); err != nil {
				return j, err
			}
		}
	}
	if j.SourceScope.Generation != "" {
		if err := importer.ValidateBatchPolicy(j.Policy); err != nil {
			return j, err
		}
	}
	return j, nil
}

func (m *importManager) loadJob(ctx context.Context, project, id string) (storedImportJob, error) {
	j, err := scanSourceJob(m.db.QueryRowContext(ctx, `SELECT `+sourceJobColumns+` FROM import_uploads WHERE project_id=$1 AND id=$2`, project, id))
	if err != nil {
		return j, importLookupError(err)
	}
	rows, err := m.db.QueryContext(ctx, `SELECT id,path,kind,encoded_bytes,size_bytes,block_count,blocks_sha256,state,ordinal,uploaded_blocks,uploaded_encoded_bytes,uploaded_decoded_bytes,generation,offset_bytes,line_number,parser_key,parser_version,parser_sha256,parser_bytes,rows,accepted,duplicates,ignored,unresolved,invalid FROM import_upload_files WHERE job_id=$1 ORDER BY ordinal`, id)
	if err != nil {
		return j, err
	}
	for rows.Next() {
		var f storedImportSourceFile
		p := &f.Progress
		cp := &p.Checkpoint
		if err := rows.Scan(&f.ID, &f.Path, &f.Kind, &f.EncodedBytes, &f.DecodedBytes, &f.BlockCount, &f.BlocksSHA256, &f.State, &f.Ordinal, &f.UploadedBlocks, &f.UploadedEncodedBytes, &f.UploadedDecodedBytes, &p.Generation, &p.DecodedOffset, &p.LineNumber, &cp.Parser.Key, &cp.Parser.VersionID, &cp.Parser.SHA256, &cp.Parser.Bytes, &cp.Counts.Rows, &cp.Counts.Accepted, &cp.Counts.Duplicates, &cp.Counts.Ignored, &cp.Counts.Unresolved, &cp.Counts.Invalid); err != nil {
			rows.Close()
			return j, err
		}
		p.FileID = f.ID
		cp.Generation, cp.Offset, cp.LineNumber = p.Generation, p.DecodedOffset, p.LineNumber
		cp.Completed = f.State == "completed"
		f.Counts = cp.Counts
		j.Files = append(j.Files, f)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return j, err
	}
	// Samples are bounded per job. Close the files query first: SQLite may have
	// only one connection and status must never block on a writer coordinator.
	samples, err := m.db.QueryContext(ctx, `SELECT file_id,row_number,reason FROM import_upload_samples WHERE job_id=$1 ORDER BY file_id,row_number LIMIT $2`, id, importer.MaxSamples)
	if err != nil {
		return j, err
	}
	for samples.Next() {
		var s importer.ImportRowSample
		if err := samples.Scan(&s.FileID, &s.RowNumber, &s.Reason); err != nil {
			samples.Close()
			return j, err
		}
		for i := range j.Files {
			if j.Files[i].ID == s.FileID {
				j.Files[i].Progress.Checkpoint.Samples = append(j.Files[i].Progress.Checkpoint.Samples, s)
				break
			}
		}
	}
	if err := errors.Join(samples.Err(), samples.Close()); err != nil {
		return j, err
	}
	if m.hosted == nil {
		for i := range j.Files {
			f := &j.Files[i]
			if err := m.db.QueryRowContext(ctx, `SELECT tail,discarding FROM import_upload_files WHERE job_id=$1 AND id=$2`, id, f.ID).Scan(&f.ChunkState.Tail, &f.ChunkState.Discarding); err != nil {
				return j, err
			}
			f.ChunkState.LineNumber = f.Progress.LineNumber
			f.ChunkState.FileID, f.ChunkState.Kind, f.ChunkState.Format = f.ID, f.Kind, j.Manifest.Format
			f.ChunkState.Counts = f.Counts
		}
	}
	for _, f := range j.Files {
		if f.State != "completed" {
			j.Progress = f.Progress
			break
		}
	}
	return j, nil
}

func (m *importManager) listJobs(ctx context.Context, project string, limit, offset int) ([]storedImportJob, error) {
	if limit < 1 || limit > 101 || offset < 0 {
		return nil, apierr.New(400, "invalid import pagination")
	}
	rows, err := m.db.QueryContext(ctx, `SELECT id FROM import_uploads WHERE project_id=$1 ORDER BY created_at DESC,id DESC LIMIT $2 OFFSET $3`, project, limit, offset)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	jobs := make([]storedImportJob, 0, len(ids))
	for _, id := range ids {
		j, err := m.loadJob(ctx, project, id)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, nil
}

// activeImportProject is evaluated under the metadata admission lock, including
// the final registration transaction. Source storage itself holds no SQL lock.
func (m *importManager) activeImportProject(ctx context.Context, tx *sql.Tx, project string) (string, error) {
	q := `SELECT tenant_id FROM projects p WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)`
	if m.hosted != nil {
		q += ` FOR UPDATE`
	}
	var tenant string
	if err := tx.QueryRowContext(ctx, q, project).Scan(&tenant); err != nil {
		return "", apierr.New(409, "project is unavailable for imports")
	}
	var active bool
	err := m.authorityQuery(tx).QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tenants t WHERE id=$1 AND ingestion_allowed=1 AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=t.id))`, tenant).Scan(&active)
	if err != nil {
		return "", err
	}
	if !active {
		return "", apierr.New(409, "tenant is unavailable for imports")
	}
	return tenant, nil
}

func (m *importManager) createJob(ctx context.Context, project string, actor auth.Principal, request importCreateRequest) (storedImportJob, error) {
	var empty storedImportJob
	if strings.TrimSpace(request.IdempotencyKey) == "" || len(request.IdempotencyKey) > 200 {
		return empty, apierr.New(400, "idempotency_key must contain 1 to 200 bytes")
	}
	manifest, err := importer.NormalizeSourceManifest(request.Manifest)
	if err != nil {
		return empty, apierr.New(400, err.Error())
	}
	if m.sourceStore == nil {
		return empty, apierr.New(503, "import source storage unavailable")
	}
	source := actor.SourceID
	if source == "" {
		source = manifest.Format
	}
	digest, err := importer.SourceRequestSHA256(source, manifest)
	if err != nil {
		return empty, err
	}
	id := eventapi.NewID()
	authority, err := m.grantImportExecution(ctx, actor, project, id, digest, request.ExecutionTTL)
	if err != nil {
		return empty, err
	}
	var encoded, decoded, metadata int64
	for _, f := range manifest.Files {
		if f.EncodedBytes > math.MaxInt64-encoded || f.DecodedBytes > math.MaxInt64-decoded || f.BlockCount > (math.MaxInt64-metadata-1024)/4096 {
			return empty, apierr.New(413, "import manifest capacity exceeded")
		}
		encoded += f.EncodedBytes
		decoded += f.DecodedBytes
		metadata += 1024 + f.BlockCount*4096
	}
	if encoded > math.MaxInt64-metadata {
		return empty, apierr.New(413, "import manifest capacity exceeded")
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	if err := m.writeLock(ctx, tx); err != nil {
		return empty, err
	}
	if err := m.checkImportRequestAuthority(ctx, m.authorityQuery(tx), actor, project); err != nil {
		return empty, err
	}
	tenant, err := m.activeImportProject(ctx, tx, project)
	if err != nil {
		return empty, err
	}
	var prior, priorHash string
	err = tx.QueryRowContext(ctx, `SELECT id,request_hash FROM import_uploads WHERE project_id=$1 AND actor_id=$2 AND idempotency_hash=$3`, project, actor.ID, hash(request.IdempotencyKey)).Scan(&prior, &priorHash)
	if err == nil {
		if priorHash != digest {
			return empty, apierr.New(409, "idempotency_key was used with a different manifest")
		}
		tx.Rollback()
		return m.loadJob(ctx, project, prior)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return empty, err
	}
	limits := m.sourceLimits.withDefaults()
	var activeJobs int64
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM import_uploads WHERE source_generation<>'' AND state IN ('uploading','queued','processing','paused')`).Scan(&activeJobs); err != nil {
		return empty, err
	}
	if activeJobs >= limits.ActiveJobs {
		return empty, apierr.New(429, "active import limit reached")
	}
	for _, scope := range []struct {
		name             string
		encoded, decoded int64
	}{{"global", limits.GlobalEncodedBytes, limits.GlobalDecodedBytes}, {"tenant:" + tenant, limits.TenantEncodedBytes, limits.TenantDecodedBytes}, {"project:" + project, limits.ProjectEncodedBytes, limits.ProjectDecodedBytes}} {
		if _, err := tx.ExecContext(ctx, `INSERT INTO import_source_capacity(scope,encoded_bytes,decoded_bytes,metadata_bytes,reserved_jobs) VALUES($1,0,0,0,0) ON CONFLICT(scope) DO NOTHING`, scope.name); err != nil {
			return empty, err
		}
		result, err := tx.ExecContext(ctx, `UPDATE import_source_capacity SET encoded_bytes=encoded_bytes+$1,decoded_bytes=decoded_bytes+$2,metadata_bytes=metadata_bytes+$3,reserved_jobs=reserved_jobs+1 WHERE scope=$4 AND encoded_bytes+metadata_bytes<=CAST($5 AS BIGINT)-CAST($1 AS BIGINT)-CAST($3 AS BIGINT) AND decoded_bytes<=CAST($6 AS BIGINT)-CAST($2 AS BIGINT)`, encoded, decoded, metadata, scope.name, scope.encoded, scope.decoded)
		if err != nil {
			return empty, err
		}
		if n, _ := result.RowsAffected(); n != 1 {
			return empty, apierr.New(429, "import source capacity reached")
		}
	}
	generation := eventapi.NewID()
	now := m.rules.clock().UTC()
	raw, _ := json.Marshal(manifest)
	policy, _ := json.Marshal(m.importBatchPolicy())
	grant, _ := json.Marshal(authority)
	_, err = tx.ExecContext(ctx, `INSERT INTO import_uploads(id,project_id,actor_id,source_id,format,idempotency_hash,request_hash,state,created_at,updated_at,tenant_id,manifest_json,policy_json,authority_json,authority_revision,authority_expires_at_ms,source_generation,source_store_id,revision,reserved_encoded_bytes,reserved_decoded_bytes,reserved_metadata_bytes,expires_at_ms) VALUES($1,$2,$3,$4,$5,$6,$7,'uploading',$8,$8,$9,$10,$11,$12,$13,$14,$15,$16,1,$17,$18,$19,$20)`, id, project, actor.ID, source, manifest.Format, hash(request.IdempotencyKey), digest, now.Format(time.RFC3339Nano), tenant, string(raw), string(policy), string(grant), authority.Revision, importTimeMillis(authority.ExpiresAt), generation, m.sourceStore.ID(), encoded, decoded, metadata, now.Add(limits.Retention).UnixMilli())
	if err != nil {
		return empty, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO import_source_cleanup(project_id,job_id,source_generation,tenant_id,store_id,state,encoded_bytes,decoded_bytes,metadata_bytes) VALUES($1,$2,$3,$4,$5,'active',$6,$7,$8)`, project, id, generation, tenant, m.sourceStore.ID(), encoded, decoded, metadata); err != nil {
		return empty, err
	}
	for ordinal, f := range manifest.Files {
		q := `INSERT INTO import_upload_files(id,job_id,ordinal,path,kind,size_bytes,sha256,encoded_bytes,block_count,blocks_sha256) VALUES($1,$2,$3,$4,$5,$6,'',$7,$8,$9)`
		if m.hosted == nil {
			q = `INSERT INTO import_upload_files(id,job_id,ordinal,path,kind,size_bytes,sha256,encoded_bytes,block_count,blocks_sha256,hash_state) VALUES($1,$2,$3,$4,$5,$6,'',$7,$8,$9,X'')`
		}
		if _, err := tx.ExecContext(ctx, q, eventapi.NewID(), id, ordinal, f.Path, f.Kind, f.DecodedBytes, f.EncodedBytes, f.BlockCount, f.BlocksSHA256); err != nil {
			return empty, err
		}
	}
	if err := tx.Commit(); err != nil {
		return empty, err
	}
	return m.loadJob(ctx, project, id)
}

func importTimeMillis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func (m *importManager) renewImportAuthority(ctx context.Context, project, id string, actor auth.Principal, ttl time.Duration) (storedImportJob, error) {
	j, err := m.loadJob(ctx, project, id)
	if err != nil {
		return j, err
	}
	grant, err := m.grantImportExecution(ctx, actor, project, id, j.ManifestSHA256, ttl)
	if err != nil {
		return j, err
	}
	// A different actor may take responsibility only as an explicit administrator.
	if err := m.checkImportJobOwner(ctx, m.importAuthorityQuery(), actor, j.Authority.ActorID); err != nil {
		return j, err
	}
	if actor.ID == j.Authority.ActorID && (grant.Issuer != j.Authority.Issuer || grant.TenantID != j.TenantID) {
		return j, apierr.New(403, "import authority identity changed")
	}
	grant.Revision = j.Authority.Revision + 1
	raw, _ := json.Marshal(grant)
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return j, err
	}
	defer tx.Rollback()
	if err := m.writeLock(ctx, tx); err != nil {
		return j, err
	}
	if err := m.checkImportRequestAuthority(ctx, m.authorityQuery(tx), actor, project); err != nil {
		return j, err
	}
	if err := m.checkImportJobOwner(ctx, m.authorityQuery(tx), actor, j.Authority.ActorID); err != nil {
		return j, err
	}
	tenant, err := m.activeImportProject(ctx, tx, project)
	if err != nil {
		return j, err
	}
	if tenant != j.TenantID {
		return j, apierr.New(409, "import tenant changed")
	}
	result, err := tx.ExecContext(ctx, `UPDATE import_uploads SET retry_at_ms=0,authority_json=$1,authority_revision=$2,authority_expires_at_ms=$3,revision=revision+1,state=CASE WHEN state='paused' AND wait_reason='authorization' THEN 'queued' ELSE state END,wait_reason=CASE WHEN wait_reason='authorization' THEN '' ELSE wait_reason END,updated_at=$4 WHERE project_id=$5 AND id=$6 AND revision=$7 AND source_generation<>'' AND state IN ('uploading','queued','processing','paused') AND expires_at_ms>$8`, string(raw), grant.Revision, importTimeMillis(grant.ExpiresAt), m.importTime(), project, id, j.Revision, m.rules.clock().UnixMilli())
	if err != nil {
		return j, err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return j, apierr.New(409, "import changed or expired")
	}
	if m.hosted != nil {
		if _, err := tx.ExecContext(ctx, `INSERT INTO hosted_recovery_pending(project_id,generation) VALUES($1,1) ON CONFLICT(project_id) DO UPDATE SET generation=hosted_recovery_pending.generation+1,retry_at=NULL`, project); err != nil {
			return j, err
		}
	}
	if err := tx.Commit(); err != nil {
		return j, err
	}
	return m.loadJob(ctx, project, id)
}

func (m *importManager) nextRunnableJob(ctx context.Context, project string) (storedImportJob, bool, error) {
	var id string
	err := m.db.QueryRowContext(ctx, `SELECT id FROM import_uploads WHERE project_id=$1 AND state IN ('queued','processing') AND source_generation<>'' AND expires_at_ms>$2 AND retry_at_ms<=$2 ORDER BY updated_at,id LIMIT 1`, project, m.rules.clock().UnixMilli()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return storedImportJob{}, false, nil
	}
	if err != nil {
		return storedImportJob{}, false, err
	}
	j, err := m.loadJob(ctx, project, id)
	return j, err == nil, err
}

func (m *importManager) runnableProjects(ctx context.Context, after string) ([]string, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT DISTINCT project_id FROM import_uploads WHERE state IN ('queued','processing') AND source_generation<>'' AND expires_at_ms>$1 AND retry_at_ms<=$1 AND project_id>$2 ORDER BY project_id LIMIT 256`, m.rules.clock().UnixMilli(), after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []string
	for rows.Next() {
		var project string
		if err := rows.Scan(&project); err != nil {
			return nil, err
		}
		result = append(result, project)
	}
	return result, rows.Err()
}

// Imported native proofs remain publishable after authority expiry or terminal
// cancellation; acceptance happened at the native commit, not publication.
func (m *importManager) publishImportProgressTx(ctx context.Context, tx *sql.Tx, evidence lakeapi.NativeCommitEvidence) error {
	return publishSourceImportProgressTx(ctx, tx, evidence)
}
