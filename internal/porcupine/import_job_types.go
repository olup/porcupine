package porcupine

import (
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

type importCreateRequest struct {
	Manifest       importer.SourceManifest
	IdempotencyKey string
	ExecutionTTL   time.Duration
}

type importBlockWrite struct {
	IntentID, StoreID string
	Scope             importsource.Scope
	FileID            string
	Block             importer.SourceBlock
	Revision          int64
	Deadline          time.Time
	// Registered retries use the original immutable ref after the handler has
	// verified the bounded retry body against the entire descriptor.
	Registered bool
	Ref        importsource.Ref
}

type importProgress struct {
	FileID                                string
	Generation, DecodedOffset, LineNumber int64
	Checkpoint                            lakeapi.ImportFileCheckpoint
}

type storedImportSourceFile struct {
	importer.SourceFile
	ID, State                                                  string
	Ordinal                                                    int64
	UploadedBlocks, UploadedEncodedBytes, UploadedDecodedBytes int64
	Progress                                                   importProgress
	Counts                                                     importer.ImportCounts
	ChunkState                                                 importer.ChunkState
}

type storedImportJob struct {
	ID, ProjectID, TenantID, ActorID, SourceID, State, ManifestSHA256 string
	SourceScope                                                       importsource.Scope
	SourceStoreID                                                     string
	Manifest                                                          importer.SourceManifest
	Policy                                                            importer.BatchPolicy
	Authority                                                         importExecutionAuthority
	Progress                                                          importProgress
	Revision                                                          int64
	Files                                                             []storedImportSourceFile
	CreatedAt, UpdatedAt, CompletedAt, SubmittedAt, Error, WaitReason string
	ExpiresAt, RetryAt                                                time.Time
	UploadedEncodedBytes, UploadedDecodedBytes                        int64
	CleanupState                                                      string
	DeliveryCursor                                                    int64
}

// Limits include the retained descriptor/intent allowance in encoded capacity.
// A zero configuration selects defaults large enough for the documented source.
type importSourceLimits struct {
	GlobalEncodedBytes, GlobalDecodedBytes   int64
	TenantEncodedBytes, TenantDecodedBytes   int64
	ProjectEncodedBytes, ProjectDecodedBytes int64
	ActiveJobs                               int64
	Retention                                time.Duration
}

func defaultImportSourceLimits() importSourceLimits {
	return importSourceLimits{
		GlobalEncodedBytes: 256 << 30, GlobalDecodedBytes: 2 << 40,
		TenantEncodedBytes: 128 << 30, TenantDecodedBytes: 1 << 40,
		ProjectEncodedBytes: 64 << 30, ProjectDecodedBytes: 512 << 30,
		ActiveJobs: 4, Retention: 7 * 24 * time.Hour,
	}
}

func (l importSourceLimits) withDefaults() importSourceLimits {
	d := defaultImportSourceLimits()
	if l.GlobalEncodedBytes > 0 {
		d.GlobalEncodedBytes = l.GlobalEncodedBytes
	}
	if l.GlobalDecodedBytes > 0 {
		d.GlobalDecodedBytes = l.GlobalDecodedBytes
	}
	if l.TenantEncodedBytes > 0 {
		d.TenantEncodedBytes = l.TenantEncodedBytes
	}
	if l.TenantDecodedBytes > 0 {
		d.TenantDecodedBytes = l.TenantDecodedBytes
	}
	if l.ProjectEncodedBytes > 0 {
		d.ProjectEncodedBytes = l.ProjectEncodedBytes
	}
	if l.ProjectDecodedBytes > 0 {
		d.ProjectDecodedBytes = l.ProjectDecodedBytes
	}
	if l.ActiveJobs > 0 {
		d.ActiveJobs = l.ActiveJobs
	}
	if l.Retention > 0 {
		d.Retention = l.Retention
	}
	return d
}
