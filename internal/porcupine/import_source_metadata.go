package porcupine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
)

const importSourceWriteTimeout = 10 * time.Minute
const importSourceWriteAttempts = 4

type storedImportSourceBlock struct {
	Block importer.SourceBlock
	Ref   importsource.Ref
}

func (m *importManager) beginBlockWrite(ctx context.Context, project, jobID, fileID string, actor auth.Principal, block importer.SourceBlock) (importBlockWrite, error) {
	var w importBlockWrite
	if err := importer.ValidateSourceBlock(block); err != nil {
		return w, apierr.New(400, err.Error())
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return w, err
	}
	defer tx.Rollback()
	if err := m.writeLock(ctx, tx); err != nil {
		return w, err
	}
	if err := m.checkImportRequestAuthority(ctx, m.authorityQuery(tx), actor, project); err != nil {
		return w, err
	}
	tenant, err := m.activeImportProject(ctx, tx, project)
	if err != nil {
		return w, err
	}
	j, err := scanSourceJob(tx.QueryRowContext(ctx, `SELECT `+sourceJobColumns+` FROM import_uploads WHERE project_id=$1 AND id=$2`, project, jobID))
	if err != nil {
		return w, importLookupError(err)
	}
	if err := m.checkImportJobOwner(ctx, m.authorityQuery(tx), actor, j.ActorID); err != nil {
		return w, err
	}
	if j.State != "uploading" || j.SourceScope.Generation == "" || j.TenantID != tenant || !m.rules.clock().Before(j.ExpiresAt) {
		return w, apierr.New(409, "import is not open for source uploads")
	}
	var count, encoded, decoded int64
	if err := tx.QueryRowContext(ctx, `SELECT block_count,encoded_bytes,size_bytes FROM import_upload_files WHERE job_id=$1 AND id=$2`, jobID, fileID).Scan(&count, &encoded, &decoded); err != nil {
		return w, importLookupError(err)
	}
	if block.Ordinal >= count || block.EncodedBytes > encoded || block.DecodedBytes > decoded || block.Ordinal < count-1 && block.DecodedBytes != importer.SourceBlockBytes {
		return w, apierr.New(400, "block does not match the declared source file")
	}
	w = importBlockWrite{StoreID: j.SourceStoreID, Scope: j.SourceScope, FileID: fileID, Block: block, Revision: j.Revision}
	var descriptor, state string
	var deadline int64
	err = tx.QueryRowContext(ctx, `SELECT id,descriptor_json,state,object_key,object_version,object_sha256,object_bytes,deadline_ms FROM import_source_writes WHERE job_id=$1 AND file_id=$2 AND ordinal=$3 AND state IN ('writing','registered')`, jobID, fileID, block.Ordinal).Scan(&w.IntentID, &descriptor, &state, &w.Ref.Key, &w.Ref.VersionID, &w.Ref.SHA256, &w.Ref.Bytes, &deadline)
	if err == nil {
		var old importer.SourceBlock
		if err := json.Unmarshal([]byte(descriptor), &old); err != nil {
			return w, err
		}
		if old != block {
			return w, apierr.New(409, "source block descriptor conflicts with an existing write")
		}
		if state == "registered" || deadline > m.rules.clock().UnixMilli() {
			w.Registered = state == "registered"
			w.Deadline = time.UnixMilli(deadline)
			return w, tx.Commit()
		}
		if _, err := tx.ExecContext(ctx, `UPDATE import_source_writes SET state='retired',error_code='expired' WHERE id=$1 AND state='writing'`, w.IntentID); err != nil {
			return w, err
		}
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return w, err
	}
	var attempts int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM import_source_writes WHERE job_id=$1 AND file_id=$2 AND ordinal=$3`, jobID, fileID, block.Ordinal).Scan(&attempts); err != nil {
		return w, err
	}
	if attempts >= importSourceWriteAttempts {
		return w, apierr.New(429, "source block retry limit reached; create a new import")
	}
	if attempts > 0 {
		if err := m.reserveImportRetryTx(ctx, tx, j, block.EncodedBytes); err != nil {
			return w, err
		}
	}
	w.IntentID = eventapi.NewID()
	descriptorBytes, _ := json.Marshal(block)
	now := m.rules.clock()
	w.Deadline = now.Add(importSourceWriteTimeout)
	_, err = tx.ExecContext(ctx, `INSERT INTO import_source_writes(id,project_id,job_id,file_id,source_generation,store_id,ordinal,descriptor_json,state,created_at_ms,deadline_ms) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'writing',$9,$10)`, w.IntentID, project, jobID, fileID, w.Scope.Generation, w.StoreID, block.Ordinal, string(descriptorBytes), now.UnixMilli(), now.Add(importSourceWriteTimeout).UnixMilli())
	if err != nil {
		return w, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE import_source_cleanup SET write_deadline_ms=CASE WHEN write_deadline_ms<$1 THEN $1 ELSE write_deadline_ms END WHERE project_id=$2 AND job_id=$3 AND source_generation=$4 AND state='active'`, now.Add(importSourceWriteTimeout).UnixMilli(), project, jobID, w.Scope.Generation)
	if err != nil {
		return w, err
	}
	return w, tx.Commit()
}

func (m *importManager) registerBlock(ctx context.Context, w importBlockWrite, ref importsource.Ref, actor auth.Principal) error {
	if ref.Key == "" || ref.SHA256 != w.Block.EncodedSHA256 || ref.Bytes != w.Block.EncodedBytes {
		return apierr.New(400, "source object does not match the block descriptor")
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := m.writeLock(ctx, tx); err != nil {
		return err
	}
	if err := m.checkImportRequestAuthority(ctx, m.authorityQuery(tx), actor, w.Scope.ProjectID); err != nil {
		return err
	}
	tenant, err := m.activeImportProject(ctx, tx, w.Scope.ProjectID)
	if err != nil {
		return err
	}
	var generation, state, storedTenant, storeID, actorID string
	var revision, expiry int64
	if err := tx.QueryRowContext(ctx, `SELECT source_generation,state,tenant_id,source_store_id,revision,expires_at_ms,actor_id FROM import_uploads WHERE project_id=$1 AND id=$2`, w.Scope.ProjectID, w.Scope.JobID).Scan(&generation, &state, &storedTenant, &storeID, &revision, &expiry, &actorID); err != nil {
		return importLookupError(err)
	}
	if err := m.checkImportJobOwner(ctx, m.authorityQuery(tx), actor, actorID); err != nil {
		return err
	}
	if generation != w.Scope.Generation || state != "uploading" || tenant != storedTenant || storeID != w.StoreID || revision != w.Revision || expiry <= m.rules.clock().UnixMilli() {
		return apierr.New(409, "import changed while the source block was stored")
	}
	var descriptor, intentState string
	var oldRef importsource.Ref
	var deadline int64
	err = tx.QueryRowContext(ctx, `SELECT descriptor_json,state,object_key,object_version,object_sha256,object_bytes,deadline_ms FROM import_source_writes WHERE id=$1 AND project_id=$2 AND job_id=$3 AND file_id=$4 AND source_generation=$5 AND store_id=$6`, w.IntentID, w.Scope.ProjectID, w.Scope.JobID, w.FileID, w.Scope.Generation, w.StoreID).Scan(&descriptor, &intentState, &oldRef.Key, &oldRef.VersionID, &oldRef.SHA256, &oldRef.Bytes, &deadline)
	if err != nil {
		return importLookupError(err)
	}
	var declared importer.SourceBlock
	if json.Unmarshal([]byte(descriptor), &declared) != nil || declared != w.Block {
		return apierr.New(409, "source write descriptor changed")
	}
	if intentState == "registered" {
		if oldRef != ref {
			return apierr.New(409, "source write immutable reference changed")
		}
		return tx.Commit()
	}
	if intentState != "writing" || deadline <= m.rules.clock().UnixMilli() {
		return apierr.New(409, "source write has retired or expired")
	}
	b := w.Block
	result, err := tx.ExecContext(ctx, `UPDATE import_upload_files SET uploaded_blocks=uploaded_blocks+1,uploaded_encoded_bytes=uploaded_encoded_bytes+$1,uploaded_decoded_bytes=uploaded_decoded_bytes+$2 WHERE job_id=$3 AND id=$4 AND uploaded_blocks<block_count AND uploaded_encoded_bytes<=encoded_bytes-$1 AND uploaded_decoded_bytes<=size_bytes-$2`, b.EncodedBytes, b.DecodedBytes, w.Scope.JobID, w.FileID)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return apierr.New(409, "source block exceeds the declared file")
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO import_source_blocks(job_id,file_id,ordinal,intent_id,encoding,encoded_bytes,decoded_bytes,encoded_sha256,decoded_sha256,object_key,object_version) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, w.Scope.JobID, w.FileID, b.Ordinal, w.IntentID, b.Encoding, b.EncodedBytes, b.DecodedBytes, b.EncodedSHA256, b.DecodedSHA256, ref.Key, ref.VersionID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE import_source_writes SET state='registered',object_key=$1,object_version=$2,object_sha256=$3,object_bytes=$4 WHERE id=$5 AND state='writing'`, ref.Key, ref.VersionID, ref.SHA256, ref.Bytes, w.IntentID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE import_uploads SET uploaded_encoded_bytes=uploaded_encoded_bytes+$1,uploaded_decoded_bytes=uploaded_decoded_bytes+$2,updated_at=$3 WHERE id=$4`, b.EncodedBytes, b.DecodedBytes, m.importTime(), w.Scope.JobID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// Retirement intentionally keeps ownership, deadline and known refs. Cleanup
// must inventory the whole scope even when the object-store response was lost.
func (m *importManager) retireBlockWrite(ctx context.Context, w importBlockWrite, reason string) error {
	switch reason {
	case "upload_failed", "verification_failed", "cancelled", "expired":
	default:
		reason = "upload_failed"
	}
	_, err := m.db.ExecContext(ctx, `UPDATE import_source_writes SET state='retired',error_code=$1 WHERE id=$2 AND job_id=$3 AND project_id=$4 AND source_generation=$5 AND state='writing'`, reason, w.IntentID, w.Scope.JobID, w.Scope.ProjectID, w.Scope.Generation)
	return err
}

func (m *importManager) submitJob(ctx context.Context, project, id string, actor auth.Principal) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := m.writeLock(ctx, tx); err != nil {
		return err
	}
	if err := m.checkImportRequestAuthority(ctx, m.authorityQuery(tx), actor, project); err != nil {
		return err
	}
	tenant, err := m.activeImportProject(ctx, tx, project)
	if err != nil {
		return err
	}
	j, err := scanSourceJob(tx.QueryRowContext(ctx, `SELECT `+sourceJobColumns+` FROM import_uploads WHERE project_id=$1 AND id=$2`, project, id))
	if err != nil {
		return importLookupError(err)
	}
	if err := m.checkImportJobOwner(ctx, m.authorityQuery(tx), actor, j.ActorID); err != nil {
		return err
	}
	if j.TenantID != tenant || j.SourceScope.Generation == "" || !m.rules.clock().Before(j.ExpiresAt) {
		return apierr.New(409, "import is unavailable for submission")
	}
	if j.State == "queued" || j.State == "processing" || j.State == "completed" {
		return tx.Commit()
	}
	if j.State != "uploading" {
		return apierr.New(409, "import is not open for submission")
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,ordinal,uploaded_blocks,uploaded_encoded_bytes,uploaded_decoded_bytes FROM import_upload_files WHERE job_id=$1 ORDER BY ordinal`, id)
	if err != nil {
		return err
	}
	type fileCounts struct {
		id                                string
		ordinal, blocks, encoded, decoded int64
	}
	var files []fileCounts
	for rows.Next() {
		var f fileCounts
		if err := rows.Scan(&f.id, &f.ordinal, &f.blocks, &f.encoded, &f.decoded); err != nil {
			rows.Close()
			return err
		}
		files = append(files, f)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if len(files) != len(j.Manifest.Files) {
		return apierr.New(409, "import source files differ from the manifest")
	}
	for i, f := range files {
		declared := j.Manifest.Files[i]
		if f.ordinal != int64(i) || f.blocks != declared.BlockCount || f.encoded != declared.EncodedBytes || f.decoded != declared.DecodedBytes {
			return apierr.New(409, "import source upload is incomplete")
		}
		if err := verifyImportSourceFileTx(ctx, tx, id, f.id, declared); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE import_uploads SET state='queued',retry_at_ms=0,revision=revision+1,submitted_at=$1,updated_at=$1 WHERE project_id=$2 AND id=$3 AND state='uploading'`, m.importTime(), project, id)
	if err != nil {
		return err
	}
	if m.hosted != nil {
		if _, err := tx.ExecContext(ctx, `INSERT INTO hosted_recovery_pending(project_id,generation) VALUES($1,1) ON CONFLICT(project_id) DO UPDATE SET generation=hosted_recovery_pending.generation+1,retry_at=NULL`, project); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func readImportSourceBlocks(ctx context.Context, q oauthQueryer, job, file string, after int64, limit int) ([]storedImportSourceBlock, error) {
	rows, err := q.QueryContext(ctx, `SELECT ordinal,encoding,encoded_bytes,decoded_bytes,encoded_sha256,decoded_sha256,object_key,object_version FROM import_source_blocks WHERE job_id=$1 AND file_id=$2 AND ordinal>$3 ORDER BY ordinal LIMIT $4`, job, file, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	blocks := make([]storedImportSourceBlock, 0)
	for rows.Next() {
		var b storedImportSourceBlock
		if err := rows.Scan(&b.Block.Ordinal, &b.Block.Encoding, &b.Block.EncodedBytes, &b.Block.DecodedBytes, &b.Block.EncodedSHA256, &b.Block.DecodedSHA256, &b.Ref.Key, &b.Ref.VersionID); err != nil {
			return nil, err
		}
		b.Ref.SHA256, b.Ref.Bytes = b.Block.EncodedSHA256, b.Block.EncodedBytes
		blocks = append(blocks, b)
	}
	return blocks, rows.Err()
}

func (m *importManager) sourceBlocks(ctx context.Context, j storedImportJob, file string, after int64, limit int) ([]storedImportSourceBlock, error) {
	if after < -1 || limit < 1 || limit > 1001 {
		return nil, apierr.New(400, "invalid source block pagination")
	}
	var exists bool
	if err := m.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM import_uploads j JOIN import_upload_files f ON f.job_id=j.id WHERE j.project_id=$1 AND j.id=$2 AND f.id=$3 AND j.source_generation=$4)`, j.ProjectID, j.ID, file, j.SourceScope.Generation).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, apierr.New(404, "import file not found")
	}
	return readImportSourceBlocks(ctx, m.db, j.ID, file, after, limit)
}

func (m *importManager) listImportBlocks(ctx context.Context, project, job, file string, after int64, limit int) ([]importer.SourceBlock, error) {
	j, err := m.loadJob(ctx, project, job)
	if err != nil {
		return nil, err
	}
	blocks, err := m.sourceBlocks(ctx, j, file, after, limit)
	if err != nil {
		return nil, err
	}
	result := make([]importer.SourceBlock, 0, len(blocks))
	for _, b := range blocks {
		result = append(result, b.Block)
	}
	return result, nil
}

func publishSourceImportProgressTx(ctx context.Context, tx *sql.Tx, evidence lakeapi.NativeCommitEvidence) error {
	o := evidence.Import
	if o == nil {
		return output.ErrPipelineConflict
	}
	key := o.Key
	var manifest, source, format string
	if err := tx.QueryRowContext(ctx, `SELECT request_hash,source_id,format FROM import_uploads WHERE project_id=$1 AND id=$2`, key.Scope.Key.ProjectID, key.JobID).Scan(&manifest, &source, &format); err != nil {
		return err
	}
	if manifest != o.ManifestSHA256 || source != o.SourceID || format != o.Format {
		return output.ErrPipelineConflict
	}
	var prior lakeapi.ImportFileCheckpoint
	var state string
	var size int64
	if err := tx.QueryRowContext(ctx, `SELECT state,size_bytes,offset_bytes,line_number,generation,parser_key,parser_version,parser_sha256,parser_bytes,rows,accepted,duplicates,ignored,unresolved,invalid FROM import_upload_files WHERE job_id=$1 AND id=$2`, key.JobID, key.FileID).Scan(&state, &size, &prior.Offset, &prior.LineNumber, &prior.Generation, &prior.Parser.Key, &prior.Parser.VersionID, &prior.Parser.SHA256, &prior.Parser.Bytes, &prior.Counts.Rows, &prior.Counts.Accepted, &prior.Counts.Duplicates, &prior.Counts.Ignored, &prior.Counts.Unresolved, &prior.Counts.Invalid); err != nil {
		return err
	}
	prior.Completed = state == "completed"
	rows, err := tx.QueryContext(ctx, `SELECT file_id,row_number,reason FROM import_upload_samples WHERE job_id=$1 AND file_id=$2 ORDER BY row_number`, key.JobID, key.FileID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var s importer.ImportRowSample
		if err := rows.Scan(&s.FileID, &s.RowNumber, &s.Reason); err != nil {
			rows.Close()
			return err
		}
		prior.Samples = append(prior.Samples, s)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	next := o.Next
	if next.Completed {
		next.Parser = lakeapi.ImmutableObjectRef{}
	}
	if reflect.DeepEqual(prior, next) {
		return nil
	}
	if !reflect.DeepEqual(prior, o.Previous) || next.Generation != prior.Generation+1 || next.Offset < prior.Offset || next.Offset > size || next.Completed && next.Offset != size {
		return output.ErrPipelineConflict
	}
	state = "uploading"
	if next.Completed {
		state = "completed"
	}
	result, err := tx.ExecContext(ctx, `UPDATE import_upload_files SET offset_bytes=$1,line_number=$2,generation=$3,state=$4,parser_key=$5,parser_version=$6,parser_sha256=$7,parser_bytes=$8,rows=$9,accepted=$10,duplicates=$11,ignored=$12,unresolved=$13,invalid=$14,last_offset=$15,last_size=$16,last_sha256=$17 WHERE job_id=$18 AND id=$19 AND generation=$20`, next.Offset, next.LineNumber, next.Generation, state, next.Parser.Key, next.Parser.VersionID, next.Parser.SHA256, next.Parser.Bytes, next.Counts.Rows, next.Counts.Accepted, next.Counts.Duplicates, next.Counts.Ignored, next.Counts.Unresolved, next.Counts.Invalid, key.Start, key.ExpectedEnd-key.Start, o.InputSHA256, key.JobID, key.FileID, prior.Generation)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return output.ErrPipelineConflict
	}
	for _, s := range o.Samples {
		if _, err := tx.ExecContext(ctx, `INSERT INTO import_upload_samples(job_id,file_id,row_number,reason) VALUES($1,$2,$3,$4) ON CONFLICT(job_id,file_id,row_number) DO NOTHING`, key.JobID, key.FileID, s.RowNumber, s.Reason); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE import_uploads SET updated_at=$1,retry_at_ms=0,revision=revision+1,
 state=CASE WHEN state IN ('queued','processing') THEN CASE WHEN NOT EXISTS(SELECT 1 FROM import_upload_files WHERE job_id=$2 AND state<>'completed') THEN 'completed' ELSE 'processing' END ELSE state END,
 completed_at=CASE WHEN state IN ('queued','processing') AND NOT EXISTS(SELECT 1 FROM import_upload_files WHERE job_id=$2 AND state<>'completed') THEN $1 ELSE completed_at END,
 cleanup_state=CASE WHEN state IN ('queued','processing') AND NOT EXISTS(SELECT 1 FROM import_upload_files WHERE job_id=$2 AND state<>'completed') THEN 'pending' ELSE cleanup_state END,
 wait_reason=CASE WHEN state IN ('queued','processing') THEN '' ELSE wait_reason END WHERE id=$2`, o.AccountedAt.UTC().Format(time.RFC3339Nano), key.JobID)
	return err
}

// Stream descriptors in ordinal order; submit memory does not grow with source
// size. The canonical prefix is the same length-prefixed framing as importer.
func verifyImportSourceFileTx(ctx context.Context, tx *sql.Tx, job, file string, declared importer.SourceFile) error {
	rows, err := tx.QueryContext(ctx, `SELECT ordinal,encoding,encoded_bytes,decoded_bytes,encoded_sha256,decoded_sha256 FROM import_source_blocks WHERE job_id=$1 AND file_id=$2 ORDER BY ordinal`, job, file)
	if err != nil {
		return err
	}
	defer rows.Close()
	h := sha256.New()
	prefix := []byte("porcupine-import-blocks-v1")
	_ = binary.Write(h, binary.BigEndian, uint64(len(prefix)))
	_, _ = h.Write(prefix)
	_ = binary.Write(h, binary.BigEndian, uint64(declared.BlockCount))
	var ordinal, encoded, decoded int64
	for rows.Next() {
		var b importer.SourceBlock
		if err := rows.Scan(&b.Ordinal, &b.Encoding, &b.EncodedBytes, &b.DecodedBytes, &b.EncodedSHA256, &b.DecodedSHA256); err != nil {
			return err
		}
		if b.Ordinal != ordinal || ordinal >= declared.BlockCount || ordinal < declared.BlockCount-1 && b.DecodedBytes != importer.SourceBlockBytes {
			return apierr.New(409, "import source block order is incomplete")
		}
		if err := importer.WriteBlockDescriptor(h, b); err != nil {
			return err
		}
		ordinal++
		encoded += b.EncodedBytes
		decoded += b.DecodedBytes
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if ordinal != declared.BlockCount || encoded != declared.EncodedBytes || decoded != declared.DecodedBytes || hex.EncodeToString(h.Sum(nil)) != declared.BlocksSHA256 {
		return apierr.New(409, "import source descriptor digest mismatch")
	}
	return nil
}

// A failed attempt can own a full unregistered object. A replacement gets its
// own encoded-byte reservation before any new bytes leave the service.
func (m *importManager) reserveImportRetryTx(ctx context.Context, tx *sql.Tx, j storedImportJob, bytes int64) error {
	limits := m.sourceLimits.withDefaults()
	for _, scope := range []struct {
		name  string
		limit int64
	}{{"global", limits.GlobalEncodedBytes}, {"tenant:" + j.TenantID, limits.TenantEncodedBytes}, {"project:" + j.ProjectID, limits.ProjectEncodedBytes}} {
		result, err := tx.ExecContext(ctx, `UPDATE import_source_capacity SET encoded_bytes=encoded_bytes+$1 WHERE scope=$2 AND encoded_bytes+metadata_bytes<=CAST($3 AS BIGINT)-CAST($1 AS BIGINT)`, bytes, scope.name, scope.limit)
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n != 1 {
			return apierr.New(429, "import source retry capacity reached")
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE import_uploads SET reserved_encoded_bytes=reserved_encoded_bytes+$1 WHERE id=$2`, bytes, j.ID); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE import_source_cleanup SET encoded_bytes=encoded_bytes+$1 WHERE project_id=$2 AND job_id=$3 AND source_generation=$4 AND state='active'`, bytes, j.ProjectID, j.ID, j.SourceScope.Generation)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return apierr.New(409, "import cleanup has fenced source writes")
	}
	return nil
}
