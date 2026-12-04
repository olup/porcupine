package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/importer"
	"time"
)

func importWriteLock(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `UPDATE metadata SET value=value WHERE key='initialized'`); err != nil {
		return apierr.New(503, "import storage unavailable")
	}
	return nil
}

func addImportCounts(target *importer.ImportCounts, delta importer.ImportCounts) {
	target.Rows += delta.Rows
	target.Accepted += delta.Accepted
	target.Duplicates += delta.Duplicates
	target.Ignored += delta.Ignored
	target.Unresolved += delta.Unresolved
	target.Invalid += delta.Invalid
}

func importLookupError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return apierr.New(404, "import not found")
	}
	return apierr.New(503, "import storage unavailable")
}

func (m *importManager) importTime() string { return m.rules.clock().UTC().Format(time.RFC3339Nano) }

// ImportJob separates durable source receipts, published classification and the
// delivery watermark. It never includes credentials or storage object keys.
type ImportJob struct {
	ID             string                     `json:"id"`
	ProjectID      string                     `json:"project_id"`
	State          string                     `json:"state"`
	Manifest       importer.SourceManifest    `json:"manifest"`
	ManifestSHA256 string                     `json:"manifest_sha256"`
	Files          []ImportFile               `json:"files"`
	Source         ImportSourceProgress       `json:"source"`
	Processing     ImportProcessingProgress   `json:"processing"`
	Counts         importer.ImportCounts      `json:"counts"`
	Samples        []importer.ImportRowSample `json:"samples,omitempty"`
	Delivery       ImportDeliveryProgress     `json:"delivery"`
	Authority      ImportAuthorityStatus      `json:"authority"`
	CreatedAt      string                     `json:"created_at"`
	UpdatedAt      string                     `json:"updated_at"`
	CompletedAt    string                     `json:"completed_at,omitempty"`
	SubmittedAt    string                     `json:"submitted_at,omitempty"`
	ExpiresAt      time.Time                  `json:"expires_at"`
	WaitReason     string                     `json:"wait_reason,omitempty"`
	RetryAt        *time.Time                 `json:"retry_at,omitempty"`
	CleanupState   string                     `json:"cleanup_state"`
	Error          string                     `json:"error,omitempty"`
}
type ImportFile struct {
	importer.SourceFile
	ID         string                   `json:"id"`
	State      string                   `json:"state"`
	Source     ImportSourceProgress     `json:"source"`
	Processing ImportProcessingProgress `json:"processing"`
	Counts     importer.ImportCounts    `json:"counts"`
}
type ImportSourceProgress struct {
	UploadedBlocks       int64 `json:"uploaded_blocks"`
	UploadedEncodedBytes int64 `json:"uploaded_encoded_bytes"`
	TotalEncodedBytes    int64 `json:"total_encoded_bytes"`
	Complete             bool  `json:"complete"`
}
type ImportProcessingProgress struct {
	DecodedBytes int64 `json:"decoded_bytes"`
	Rows         int64 `json:"rows"`
	Complete     bool  `json:"complete"`
}
type ImportDeliveryProgress struct {
	Enabled                  bool  `json:"enabled"`
	Ready                    bool  `json:"ready"`
	PendingThroughCursor     int64 `json:"pending_through_cursor"`
	QuarantinedThroughCursor int64 `json:"quarantined_through_cursor"`
}
type ImportAuthorityStatus struct {
	Kind      string     `json:"kind"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Revision  int64      `json:"revision"`
	Revoked   bool       `json:"revoked"`
}

func (m *importManager) importOutput(ctx context.Context, stored storedImportJob) (*ImportUploadOutput, error) {
	job := ImportJob{ID: stored.ID, ProjectID: stored.ProjectID, State: stored.State, Manifest: stored.Manifest, ManifestSHA256: stored.ManifestSHA256, Files: []ImportFile{}, CreatedAt: stored.CreatedAt, UpdatedAt: stored.UpdatedAt, CompletedAt: stored.CompletedAt, SubmittedAt: stored.SubmittedAt, ExpiresAt: stored.ExpiresAt, WaitReason: stored.WaitReason, CleanupState: stored.CleanupState, Error: stored.Error, Authority: ImportAuthorityStatus{Kind: stored.Authority.Kind, Revision: stored.Authority.Revision, Revoked: stored.Authority.Revoked}}
	if !stored.RetryAt.IsZero() {
		retry := stored.RetryAt
		job.RetryAt = &retry
	}
	if !stored.Authority.ExpiresAt.IsZero() {
		expiry := stored.Authority.ExpiresAt
		job.Authority.ExpiresAt = &expiry
	}
	job.Source.Complete = true
	job.Processing.Complete = true
	for _, file := range stored.Files {
		view := ImportFile{ID: file.ID, State: file.State, SourceFile: file.SourceFile, Counts: file.Counts, Source: ImportSourceProgress{UploadedBlocks: file.UploadedBlocks, UploadedEncodedBytes: file.UploadedEncodedBytes, TotalEncodedBytes: file.EncodedBytes, Complete: file.UploadedBlocks == file.BlockCount && file.UploadedEncodedBytes == file.EncodedBytes}, Processing: ImportProcessingProgress{DecodedBytes: file.Progress.DecodedOffset, Rows: file.Counts.Rows, Complete: file.State == "completed"}}
		job.Files = append(job.Files, view)
		job.Source.UploadedBlocks += view.Source.UploadedBlocks
		job.Source.UploadedEncodedBytes += view.Source.UploadedEncodedBytes
		job.Source.TotalEncodedBytes += view.Source.TotalEncodedBytes
		job.Source.Complete = job.Source.Complete && view.Source.Complete
		job.Processing.DecodedBytes += view.Processing.DecodedBytes
		job.Processing.Rows += view.Processing.Rows
		job.Processing.Complete = job.Processing.Complete && view.Processing.Complete
		addImportCounts(&job.Counts, file.Counts)
		for _, sample := range file.Progress.Checkpoint.Samples {
			if len(job.Samples) < importer.MaxSamples {
				job.Samples = append(job.Samples, sample)
			}
		}
	}
	job.Processing.Complete = job.Processing.Complete && stored.State == "completed"
	job.Delivery.Enabled = m.deliveryEnabled
	if m.hosted != nil {
		job.Delivery.Enabled = true
		job.Delivery.Ready = job.Processing.Complete
	} else {
		if err := m.db.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(EXISTS(SELECT 1 FROM delivery_quarantine q WHERE q.event_id=e.id)),0) FROM events e WHERE project_id=$1 AND id<=$2 AND delivered=0`, stored.ProjectID, stored.DeliveryCursor).Scan(&job.Delivery.PendingThroughCursor, &job.Delivery.QuarantinedThroughCursor); err != nil {
			return nil, apierr.New(503, "import delivery status unavailable")
		}
		job.Delivery.Ready = job.Processing.Complete && job.Delivery.Enabled && job.Delivery.PendingThroughCursor == 0
	}
	return &ImportUploadOutput{Body: job}, nil
}
