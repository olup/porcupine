package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/importer"
	ingestfmt "github.com/olup/porcupine/internal/ingest"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/usage"
)

const importChunkCommitTimeout = 30 * time.Second

func (m *importManager) commitJournalBatch(ctx context.Context, job storedImportJob, batch importer.Batch) error {
	ctx, cancel := context.WithTimeout(ctx, importChunkCommitTimeout)
	defer cancel()
	uuids := make([]string, 0, len(batch.Rows))
	for _, row := range batch.Rows {
		uuids = append(uuids, row.Event.UUID)
	}
	known, release, err := m.rules.receipts.BeginAdmission(ctx, job.ProjectID, uuids)
	if errors.Is(err, acceptance.ErrReceiptLookup) {
		return apierr.New(503, "import receipt storage unavailable")
	}
	if err != nil {
		return err
	}
	defer release()
	if m.rules.prepareAcceptance != nil {
		if err = m.rules.prepareAcceptance(ctx, job.ProjectID); err != nil {
			return err
		}
	}
	// This recheck occurs after parsing and receipt lookup, immediately before
	// opening the transaction whose commit is the durable acceptance boundary.
	if err = m.checkImportExecution(ctx, job); err != nil {
		return err
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = m.writeLock(ctx, tx); err != nil {
		return err
	}
	var revision, generation, offset int64
	var state string
	err = tx.QueryRowContext(ctx, `SELECT j.revision,j.state,f.generation,f.offset_bytes FROM import_uploads j JOIN import_upload_files f ON f.job_id=j.id WHERE j.project_id=$1 AND j.id=$2 AND f.id=$3`, job.ProjectID, job.ID, job.Progress.FileID).Scan(&revision, &state, &generation, &offset)
	if err != nil {
		return err
	}
	if revision != job.Revision || generation != job.Progress.Generation || offset != job.Progress.DecodedOffset || state != "queued" && state != "processing" {
		return apierr.New(409, "import progress changed")
	}
	for i, row := range batch.Rows {
		if _, err = tx.ExecContext(ctx, `SAVEPOINT import_row`); err != nil {
			return err
		}
		result, rowErr := m.rules.AcceptHistoricalTx(ctx, tx, job.ProjectID, row, known)
		if errors.Is(rowErr, importer.ErrRow) {
			if _, err = tx.ExecContext(ctx, `ROLLBACK TO import_row; RELEASE import_row`); err != nil {
				return err
			}
			batch.State.Counts.Invalid++
			appendImportSample(&batch, batch.Positions[i], "invalid_row")
			continue
		}
		if rowErr != nil {
			var budget *tenantIngestionError
			if errors.As(rowErr, &budget) {
				return tenantIngestionProblem(rowErr)
			}
			return rowErr
		}
		if _, err = tx.ExecContext(ctx, `RELEASE import_row`); err != nil {
			return err
		}
		counts := &batch.State.Counts
		counts.Accepted += result.Accepted
		counts.Duplicates += result.Duplicates
		counts.Ignored += result.Ignored
		counts.Unresolved += result.Unresolved
		if result.Unresolved > 0 {
			appendImportSample(&batch, batch.Positions[i], "unresolved_identity")
		} else if result.Ignored > 0 {
			appendImportSample(&batch, batch.Positions[i], "ignored_row")
		}
	}
	if err = m.commitJournalProgressTx(ctx, tx, job, batch); err != nil {
		return err
	}
	accepted := batch.State.Counts.Accepted - job.Progress.Checkpoint.Counts.Accepted
	if m.rules.usage != nil {
		if err = m.rules.usage.AddTx(ctx, tx, job.ProjectID, m.rules.clock(), usage.Counters{Import: accepted}, 0); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if accepted > 0 && m.wakeDelivery != nil {
		m.wakeDelivery()
	}
	return nil
}

func (m *importManager) commitJournalProgressTx(ctx context.Context, tx *sql.Tx, job storedImportJob, batch importer.Batch) error {
	file, err := importJobFile(job)
	if err != nil {
		return err
	}
	offset := job.Progress.DecodedOffset + batch.ConsumedBytes
	if offset > file.DecodedBytes || batch.Final && offset != file.DecodedBytes {
		return errors.New("invalid import checkpoint")
	}
	state := "processing"
	if batch.Final {
		state = "completed"
		batch.State.Tail = nil
		batch.State.Discarding = false
	}
	tail := batch.State.Tail
	if tail == nil {
		tail = []byte{}
	}
	c := batch.State.Counts
	result, err := tx.ExecContext(ctx, `UPDATE import_upload_files SET offset_bytes=$1,line_number=$2,generation=generation+1,tail=$3,discarding=$4,rows=$5,accepted=$6,duplicates=$7,ignored=$8,unresolved=$9,invalid=$10,state=$11 WHERE job_id=$12 AND id=$13 AND generation=$14 AND offset_bytes=$15`, offset, batch.State.LineNumber, tail, batch.State.Discarding, c.Rows, c.Accepted, c.Duplicates, c.Ignored, c.Unresolved, c.Invalid, state, job.ID, file.ID, job.Progress.Generation, job.Progress.DecodedOffset)
	if err != nil {
		return err
	}
	if n, e := result.RowsAffected(); e != nil || n != 1 {
		return errors.Join(e, errors.New("import checkpoint changed"))
	}
	for _, sample := range batch.Samples {
		if _, err = tx.ExecContext(ctx, `INSERT INTO import_upload_samples(job_id,file_id,row_number,reason) SELECT $1,$2,$3,$4 WHERE (SELECT count(*) FROM import_upload_samples WHERE job_id=$1)<$5 ON CONFLICT(job_id,file_id,row_number) DO NOTHING`, job.ID, file.ID, sample.RowNumber, sample.Reason, importer.MaxSamples); err != nil {
			return err
		}
	}
	var remaining int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM import_upload_files WHERE job_id=$1 AND state!='completed'`, job.ID).Scan(&remaining); err != nil {
		return err
	}
	jobState, cleanup, completed := "processing", "none", ""
	if remaining == 0 {
		jobState, cleanup, completed = "completed", "pending", m.importTime()
	}
	result, err = tx.ExecContext(ctx, `UPDATE import_uploads SET state=$1,cleanup_state=$2,completed_at=$3,wait_reason='',retry_at_ms=0,updated_at=$4,revision=revision+1,delivery_cursor=max(delivery_cursor,coalesce((SELECT max(id) FROM events WHERE project_id=$5),0)) WHERE id=$6 AND revision=$7 AND state IN ('queued','processing')`, jobState, cleanup, completed, m.importTime(), job.ProjectID, job.ID, job.Revision)
	if err != nil {
		return err
	}
	if n, e := result.RowsAffected(); e != nil || n != 1 {
		return errors.Join(e, errors.New("import job changed"))
	}
	return nil
}
func appendImportSample(batch *importer.Batch, position int64, reason string) {
	if len(batch.Samples) < importer.MaxSamples {
		batch.Samples = append(batch.Samples, importer.ImportRowSample{FileID: batch.State.FileID, RowNumber: position, Reason: reason})
	}
}

func prepareImportUploadSource(project, source string, rows []importer.Row) error {
	for i := range rows {
		if rows[i].Ingestion != nil {
			event := rows[i].Event
			event.ProjectID = project
			if err := prepareIngestionMetadata(&event, rows[i].Ingestion, source); err != nil {
				return err
			}
			rows[i].Event = event
			continue
		}
		if source == "posthog" {
			continue
		}
		event := lakeapi.EventWithMetadata(rows[i].Event)
		event.ProjectID = project
		if rows[i].Kind == "persons" {
			event.EventType = "identify"
		}
		metadata := ingestfmt.Metadata{Protocol: "posthog", MessageID: event.UUID, EventType: event.EventType, Context: event.Context}
		if err := prepareIngestionMetadata(&event, &metadata, source); err != nil {
			return err
		}
		rows[i].Event = event
	}
	return nil
}
func prepareImportBatchSource(project, source string, batch *importer.Batch) error {
	if source == "" || !validSourceID(source) {
		return errors.New("invalid configured import source")
	}
	rows, positions := batch.Rows, batch.Positions
	batch.Rows = rows[:0]
	batch.Positions = positions[:0]
	for i := range rows {
		if err := prepareImportUploadSource(project, source, rows[i:i+1]); err != nil {
			batch.State.Counts.Invalid++
			batch.Failures = append(batch.Failures, importer.RowFailure{Position: positions[i], Reason: "invalid_metadata"})
			appendImportSample(batch, positions[i], "invalid_metadata")
			continue
		}
		batch.Rows = append(batch.Rows, rows[i])
		batch.Positions = append(batch.Positions, positions[i])
	}
	return nil
}
