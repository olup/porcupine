package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// HostedCompactionJob identifies one leased attempt. The current scheduler
// wakes a project; planning selects one bounded existing partition group.
type HostedCompactionJob struct {
	ID, ProjectID, LeaseOwner          string
	Kind                               string
	UnitKey, ActivityID, UploadAttempt string
	LeaseExpiresAt                     time.Time
	ClaimMS                            float64
	reservation                        *hostedCompactionClaimReply
	forceNative                        bool
	nativeReason                       string
	Attempt                            int64
	PeriodKey                          string
	InputRef                           string
}

var ErrHostedCompactionConflict = errDirectSnapshotConflict

// Closed-event jobs extend the original three-minute prefix reservation
// before beginning their longer preparation.
const hostedCompactionJobTimeout = 2 * time.Minute

// A job's maximum lifetime is strictly shorter than the upload cleanup delay.
// Preparation needs no project write fence. An interrupted PUT remains
// in the existing durable ledger for fenced reconciliation.
const hostedCompactionJobUploadsRegistryStep = `
ALTER TABLE pc_native_direct_uploads
 ADD COLUMN job_id text,
 ADD COLUMN job_attempt bigint,
 ADD COLUMN object_prefix boolean NOT NULL DEFAULT false,
 ADD CHECK (NOT object_prefix OR (job_id IS NOT NULL AND state='started' AND witnessed_at IS NULL)),
 ADD CHECK ((job_id IS NULL AND job_attempt IS NULL) OR
            (job_id IS NOT NULL AND job_attempt IS NOT NULL AND job_attempt>0));`

// CompactHostedJob plans and stages one direct compaction off-fence. The
// callbacks authorize the current job attempt and finish it on the very same
// PostgreSQL transaction as the native commit. The native-engine compatibility
// fallback still uses its bounded maintenance protocol; it can safely rerun
// if a crash occurs before completing the queue entry.
func (s *DuckLakeStore) CompactHostedJob(ctx context.Context, coordinator *PostgresProjectCoordinator, job HostedCompactionJob,
	assert func(context.Context, *sql.Tx) error, record func(context.Context, *sql.Tx, string) error, finish func(context.Context, *sql.Tx, string, bool) error) (stats DuckLakeMaintenanceStats, err error) {
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok || coordinator == nil || s.SharedCatalog == nil || s.Remote == nil || assert == nil || record == nil || finish == nil ||
		job.ID == "" || job.ProjectID == "" || job.LeaseOwner == "" || job.Attempt <= 0 {
		return stats, ErrHostedProjectNotReady
	}
	ctx, cancel := context.WithTimeout(ctx, hostedCompactionJobTimeout)
	defer cancel()
	started := time.Now()
	defer func() { stats.CompactMS = float64(time.Since(started)) / float64(time.Millisecond) }()
	claim, err := s.claimHostedCompactionJob(ctx, registry.source, job, assert)
	if err != nil {
		return stats, err
	}
	key := ProjectWriteKey{SourceID: registry.source, ProjectID: job.ProjectID}
	sweep := !claim.sweep.After(started)
	native := job.forceNative || claim.nativePending || s.Config.Encrypted
	var raw hostedCompactionRawSchedule
	if !native {
		var unit hostedCompactionUnit
		unit, raw, err = registry.planHostedCompaction(ctx, claim.catalogID, started, sweep)
		if errors.Is(err, ErrDirectLiveUnsupported) {
			native, err = true, nil
		}
		if err != nil {
			return stats, err
		}
		if len(unit.fileIDs) > 0 {
			p := &preparedHostedCompaction{}
			defer func() { p.catalog.releaseBuffers() }()
			err = s.stageHostedCompaction(ctx, hostedCompactionPlan{key: key, units: []hostedCompactionUnit{unit}}, p)
			if err == nil {
				err = s.uploadHostedCompactionJob(ctx, job, p, unit, assert, record)
			}
			if err == nil {
				return s.commitHostedCompactionJob(ctx, coordinator, job, claim, p, assert, finish)
			}
			if !errors.Is(err, ErrDirectLiveUnsupported) {
				return stats, err
			}
			native = true
		} else if sweep || claim.threshold {
			native, err = registry.hostedCompactionNeedsNative(ctx, claim.catalogID, false)
			if errors.Is(err, ErrDirectLiveUnsupported) {
				native, err = true, nil
			}
			if err != nil {
				return stats, err
			}
		}
	}
	usedNative := native
	if native {
		// Unsupported catalog layouts require the DuckLake engine's native
		// rewriting protocol. The old writer fence still protects this route.
		stats, err = runHostedCompaction(ctx, coordinator, key, func(ctx context.Context, session *ProjectWriteSession) (DuckLakeMaintenanceStats, error) {
			// Check the job again after obtaining the compatibility fence.
			// The engine's commit still uses its own native transaction.
			tx, err := s.SharedCatalog.BeginTx(ctx, nil)
			if err != nil {
				return DuckLakeMaintenanceStats{}, err
			}
			defer tx.Rollback()
			if err := assert(ctx, tx); err != nil {
				return DuckLakeMaintenanceStats{}, err
			}
			input, err := json.Marshal(struct {
				Native bool   `json:"native_fallback"`
				Reason string `json:"native_reason,omitempty"`
			}{true, job.nativeReason})
			if err != nil {
				return DuckLakeMaintenanceStats{}, err
			}
			if err := record(ctx, tx, string(input)); err != nil {
				return DuckLakeMaintenanceStats{}, err
			}
			if err := tx.Commit(); err != nil {
				return DuckLakeMaintenanceStats{}, err
			}
			return s.MaintainHostedProject(ctx, session)
		})
		if err != nil {
			return stats, err
		}
		native = stats.More
	}
	tx, err := s.SharedCatalog.BeginTx(ctx, nil)
	if err != nil {
		return stats, err
	}
	defer tx.Rollback()
	if err = assert(ctx, tx); err != nil {
		return stats, err
	}
	if err = finishHostedCompactionJobSchedule(ctx, tx, key.SourceID, claim, hostedCompactionOutcome{stats: stats, raw: raw}, native); err != nil {
		return stats, err
	}
	manifest, err := json.Marshal(struct {
		FilesProcessed int64 `json:"files_processed"`
		FilesCreated   int64 `json:"files_created"`
		NativeFallback bool  `json:"native_fallback,omitempty"`
	}{stats.FilesProcessed, stats.FilesCreated, usedNative})
	if err != nil {
		return stats, err
	}
	if err = finish(ctx, tx, string(manifest), stats.FilesProcessed > 0 || stats.More); err != nil {
		return stats, err
	}
	err = tx.Commit()
	stats.Completed = err == nil
	return stats, err
}

func (s *DuckLakeStore) claimHostedCompactionJob(ctx context.Context, source string, job HostedCompactionJob, assert func(context.Context, *sql.Tx) error) (hostedGroupedCompactionClaim, error) {
	claim := hostedGroupedCompactionClaim{
		nativeCleanupAttempt: nativeCleanupAttempt{ProjectID: job.ProjectID, ID: fmt.Sprintf("%s:%d", job.ID, job.Attempt)},
	}
	tx, err := s.SharedCatalog.BeginTx(ctx, nil)
	if err != nil {
		return claim, err
	}
	defer tx.Rollback()
	if err := assert(ctx, tx); err != nil {
		return claim, err
	}
	var sweep int64
	err = tx.QueryRowContext(ctx, `
WITH candidate AS MATERIALIZED (
 SELECT p.catalog_id,c.sweep_after,c.native_pending,
        c.pending_files >= $6 OR c.pending_weight >= $7 OR c.state='running' AS threshold
 FROM pc_native_projects p JOIN pc_native_compaction c USING(source_id,project_id)
 WHERE p.source_id=$1 AND p.project_id=$2 AND p.ready=1 AND p.deleted=0
 FOR UPDATE OF c
)
UPDATE pc_native_compaction c SET attempt_id=$3,last_attempt=$4,next_attempt=$5,state='running',
 pending_files=0,pending_weight=0 FROM candidate p
WHERE c.source_id=$1 AND c.project_id=$2
RETURNING p.catalog_id,p.sweep_after,p.native_pending,p.threshold`,
		source, job.ProjectID, claim.ID, time.Now().UnixMilli(), time.Now().Add(hostedCompactionClaimTTL).UnixMilli(),
		hostedCompactionTierOneFiles, hostedCompactionGroupBytes).Scan(&claim.catalogID, &sweep, &claim.nativePending, &claim.threshold)
	if err != nil {
		return claim, err
	}
	if claim.catalogID != SharedNativeCatalogID(source, job.ProjectID) {
		return claim, ErrProjectWriteFenceStale
	}
	claim.sweep = time.UnixMilli(sweep)
	return claim, tx.Commit()
}

func finishHostedCompactionJobSchedule(ctx context.Context, tx *sql.Tx, source string, claim hostedGroupedCompactionClaim, result hostedCompactionOutcome, native bool) error {
	now := time.Now()
	_, finished := scheduleHostedCompactionResult(ctx, now, claim, result, native)
	encoded, err := json.Marshal([]hostedCompactionScheduleResult{finished})
	if err != nil {
		return err
	}
	changed, err := tx.ExecContext(ctx, finishHostedCompactionGroupSQL,
		source, claim.ID, string(encoded), now.UnixMilli(), hostedCompactionTierOneFiles,
		hostedCompactionGroupBytes, hostedCompactionDispatchSpread.Milliseconds(), hostedCompactionTierOneAge.Milliseconds())
	return directUploadRowCount(changed, err, 1)
}

// Register the immutable new object keys under the active lease and the
// native project seal before PUT, without taking its write fence. A successor
// fence can retire abandoned live uploads but cannot retire an in-flight job.
func (s *DuckLakeStore) uploadHostedCompactionJob(ctx context.Context, job HostedCompactionJob, p *preparedHostedCompaction, unit hostedCompactionUnit, assert func(context.Context, *sql.Tx) error, record func(context.Context, *sql.Tx, string) error) error {
	if len(p.replacements) != 1 {
		return errors.New("compaction job requires one bounded input group")
	}
	replacement := p.replacements[0]
	if len(replacement.inputs) == 0 || len(replacement.outputs) == 0 ||
		(unit.table != "current_events" && len(replacement.inputs) < 2) {
		return errors.New("compaction job requires event files or at least two files of another table")
	}
	attemptID := job.UploadAttempt
	if job.reservation == nil {
		// The old callback path registers exact immutable keys after preparing
		// a unit, while a claimed job already owns an attempt prefix.
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		attemptID = id.String()
	}
	intent := directUploadIntent{
		ProjectID: p.scope.Key.ProjectID, CatalogID: p.scope.CatalogID, StreamID: p.scope.StreamID,
		Epoch: 1, Nonce: job.ID, AttemptID: attemptID,
	}
	files := replacement.outputs
	for _, f := range files {
		if err := f.validateStagedObject(); err != nil {
			return err
		}
		key, err := s.directUploadKey(p.scope, f.uri)
		if err != nil {
			return err
		}
		intent.Keys = append(intent.Keys, key)
	}
	if job.reservation != nil {
		for _, key := range intent.Keys {
			if job.reservation.ObjectPrefix == "" || !strings.HasPrefix(key, job.reservation.ObjectPrefix) {
				return ErrProjectWriteFenceStale
			}
		}
	} else {
		tx, err := s.SharedCatalog.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := assert(ctx, tx); err != nil {
			return err
		}
		var one int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM pc_native_projects p
JOIN pc_native_hosted_streams h USING(source_id,project_id)
WHERE p.source_id=$1 AND p.project_id=$2 AND p.catalog_id=$3 AND p.ready=1 AND p.deleted=0
AND h.catalog_id=$3 AND h.stream_id=$4 AND h.identity_ready AND h.state='open'
AND NOT p.direct_uploads_sealed
AND NOT EXISTS (SELECT 1 FROM pc_native_hosted_deletion d WHERE d.source_id=p.source_id AND d.project_id=p.project_id)
FOR UPDATE OF p`, p.scope.Key.SourceID, intent.ProjectID, intent.CatalogID, intent.StreamID).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrProjectWriteFenceStale
		}
		if err != nil {
			return err
		}
		fileIDs := make([]int64, 0, len(replacement.inputs))
		for _, input := range replacement.inputs {
			fileIDs = append(fileIDs, input.id)
		}
		inputRef, err := json.Marshal(struct {
			Snapshot   int64    `json:"snapshot"`
			Table      string   `json:"table"`
			Tier       int      `json:"tier"`
			Partitions []string `json:"partitions,omitempty"`
			Files      []int64  `json:"file_ids"`
		}{p.catalog.snapshot.id, unit.table, unit.tier, replacement.inputs[0].partitions, fileIDs})
		if err != nil {
			return err
		}
		if err := record(ctx, tx, string(inputRef)); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO pc_native_direct_uploads
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,object_key,state,job_id,job_attempt,next_check_at)
SELECT $1,$2,$3,$4,1,$5,$6,k,'started',$5,$7,clock_timestamp()+interval '3 minutes'
FROM unnest($8::text[]) AS keys(k)`,
			p.scope.Key.SourceID, intent.ProjectID, intent.CatalogID, intent.StreamID, job.ID, intent.AttemptID, job.Attempt, intent.Keys)
		if err := directUploadRowCount(res, err, len(files)); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	if unit.isClosedEventCompaction() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, directClosedUploadBudget)
		defer cancel()
	}
	u := &directGroupUpload{ctx: ctx, catalog: p.catalog, intent: intent, files: files, prepared: unit.isClosedEventCompaction(),
		putCtx: ctx, results: make([]directGroupPUTResult, len(files))}
	p.upload = u
	s.runDirectGroupPUTs([]*directGroupUpload{u})
	var stats DirectLiveCycleStats
	u.recordPUTs(&stats)
	// All-success settlement can ride on the catalog commit: the ledger
	// remains started until that transaction consumes it. On a failed or
	// ambiguous PUT, distinguish known uploads and never-started requests.
	if u.err == nil {
		return nil
	}
	// Claimed jobs reserve one prefix, not the final list of files.
	// Keep that reservation for reconciliation even when only some PUTs
	// were attempted or completed.
	if job.reservation == nil && (len(u.intent.Uploaded) > 0 || len(u.intent.Pending) > 0) {
		settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		registry := s.registry.(*postgresNativeRegistry)
		_, err := registry.writeDirectUploadGroup(settle, settleDirectUploadGroupSQL, []directUploadIntent{u.intent})
		if err != nil {
			return errors.Join(u.err, err)
		}
	}
	return u.err
}

func (s *DuckLakeStore) commitHostedCompactionJob(ctx context.Context, coordinator *PostgresProjectCoordinator, job HostedCompactionJob,
	claim hostedGroupedCompactionClaim, p *preparedHostedCompaction, assert func(context.Context, *sql.Tx) error,
	finish func(context.Context, *sql.Tx, string, bool) error) (stats DuckLakeMaintenanceStats, err error) {
	if p.upload == nil || p.upload.err != nil || len(p.upload.intent.Uploaded) != len(p.upload.files) {
		return stats, ErrProjectWriteFenceStale
	}
	locked, cancel := context.WithTimeout(ctx, directCompactionLockBudget)
	defer cancel()
	started := time.Now()
	group, err := coordinator.TryAcquireGroup(locked, []ProjectWriteKey{p.scope.Key})
	if err != nil {
		return stats, err
	}
	defer func() {
		err = errors.Join(err, group.Release())
		stats.LockHeldMS = float64(time.Since(started)) / float64(time.Millisecond)
	}()
	p.session = group.Session(p.scope.Key)
	if p.session == nil {
		return stats, ErrProjectWriteBusy
	}
	p.fence = p.session.Fence(p.scope.StreamID)
	var delta queryOwnedDelta
	err = group.runControlTx(locked, "750ms", func(ctx context.Context, tx *sql.Tx, held map[int64]bool) error {
		if err := assert(ctx, tx); err != nil {
			return err
		}
		stream, install, err := s.revalidateHostedCompaction(ctx, group, tx, held, p)
		if err != nil {
			return err
		}
		scope, err := stream.openScope(false)
		if err != nil || scope != p.scope || stream.Epoch >= p.fence.Epoch {
			return ErrProjectWriteFenceStale
		}
		delta, err = writeDirectCompactionMetadata(ctx, install, stream, p.fence)
		if err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `DELETE FROM pc_native_direct_uploads
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND catalog_id=$4
 AND job_id=$5 AND job_attempt=$6 AND attempt_id=$7 AND NOT retired
 AND state='started' AND object_key=ANY($8::text[])`,
			scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, scope.CatalogID, job.ID, job.Attempt, p.upload.intent.AttemptID, install.objectKeys)
		if err := directUploadRowCount(result, err, len(install.objectKeys)); err != nil {
			return err
		}
		for _, replacement := range p.replacements {
			stats.FilesProcessed += int64(len(replacement.inputs))
			stats.FilesCreated += int64(len(replacement.outputs))
			for _, input := range replacement.inputs {
				stats.RowsCompacted += input.rows
			}
		}
		if err := finishHostedCompactionJobSchedule(ctx, tx, scope.Key.SourceID, claim, hostedCompactionOutcome{stats: stats}, claim.nativePending); err != nil {
			return err
		}
		manifest, err := json.Marshal(struct {
			Snapshot int64    `json:"snapshot"`
			Objects  []string `json:"objects"`
		}{delta.after.id, install.objectKeys})
		if err != nil {
			return err
		}
		return finish(ctx, tx, string(manifest), stats.FilesProcessed > 0 || stats.More)
	})
	if err != nil {
		stats.FilesProcessed, stats.FilesCreated, stats.RowsCompacted = 0, 0, 0
		return stats, err
	}
	s.publishQueryOwnedDelta(delta)
	stats.Completed = true
	stats.More = true
	return stats, nil
}

// A closed singleton exceeding its hard preparation budget, or a closed
// group with no fitting prefix at claim, must not retry forever on this runner.
// Complete only its queue entry and schedule a sweep; the catalog and any
// reserved prefix remain untouched.
func (s *DuckLakeStore) deferClosedCompactionJob(ctx context.Context, job HostedCompactionJob, claim hostedGroupedCompactionClaim, unit hostedCompactionUnit, reason string,
	assert func(context.Context, *sql.Tx) error, finish func(context.Context, *sql.Tx, string, bool) error) (stats DuckLakeMaintenanceStats, err error) {
	if !unit.isClosedEventCompaction() || len(unit.fileIDs) == 0 ||
		(reason != "runner_budget" && (reason != "input_budget" || len(unit.fileIDs) != 1)) ||
		claim.ProjectID != job.ProjectID ||
		claim.ID != fmt.Sprintf("%s:%d", job.ID, job.Attempt) ||
		claim.catalogID != SharedNativeCatalogID(s.Config.SharedSourceID, job.ProjectID) {
		return stats, ErrProjectWriteFenceStale
	}
	ctx, cancel := context.WithTimeout(ctx, directCompactionLockBudget)
	defer cancel()
	tx, err := s.SharedCatalog.BeginTx(ctx, nil)
	if err != nil {
		return stats, err
	}
	defer tx.Rollback()
	if err := assert(ctx, tx); err != nil {
		return stats, err
	}
	if err := finishHostedCompactionJobSchedule(ctx, tx, s.Config.SharedSourceID, claim, hostedCompactionOutcome{}, false); err != nil {
		return stats, err
	}
	manifest, err := json.Marshal(struct {
		Deferred bool    `json:"deferred"`
		Reason   string  `json:"reason"`
		Files    []int64 `json:"input_file_ids"`
	}{true, reason, unit.fileIDs})
	if err != nil {
		return stats, err
	}
	if err := finish(ctx, tx, string(manifest), false); err != nil {
		return stats, err
	}
	if err := tx.Commit(); err != nil {
		return stats, err
	}
	// The service returns the activity ticket after this zero-output
	// attempt, as it does for the normal callback completion.
	stats.Completed = true
	return stats, nil
}

// Closed jobs can outlive the initial three-minute cleanup delay. Extend
// the reserved prefix under the same lease and before any object operation.
// A retired reservation cannot be revived by a paused or replaced runner.
func (s *DuckLakeStore) extendClosedJobUploadReservation(ctx context.Context, job HostedCompactionJob, assert func(context.Context, *sql.Tx) error) error {
	if job.reservation == nil || job.UploadAttempt == "" || job.reservation.ObjectPrefix == "" {
		return ErrProjectWriteFenceStale
	}
	key := ProjectWriteKey{SourceID: s.Config.SharedSourceID, ProjectID: job.ProjectID}
	scope := HostedProjectScope{Key: key, CatalogID: job.reservation.Catalog, StreamID: job.reservation.Stream}
	if err := s.validateDirectUploadCleanupPrefix(scope, job.reservation.ObjectPrefix, job.UploadAttempt); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	tx, err := s.SharedCatalog.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := assert(ctx, tx); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE pc_native_direct_uploads
SET next_check_at=greatest(next_check_at,clock_timestamp()+$8::bigint*interval '1 millisecond')
WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4
AND job_id=$5 AND job_attempt=$6 AND attempt_id=$7 AND object_key=$9
AND object_prefix AND state='started' AND NOT retired`,
		key.SourceID, key.ProjectID, scope.CatalogID, scope.StreamID, job.ID, job.Attempt, job.UploadAttempt,
		(directClosedCompactionTimeout + time.Minute).Milliseconds(), job.reservation.ObjectPrefix)
	if err := directUploadRowCount(res, err, 1); err != nil {
		return err
	}
	return tx.Commit()
}

func hostedCompactionJobBudget(ref hostedCompactionInputRef) time.Duration {
	if (hostedCompactionUnit{table: ref.Table, tier: ref.Tier}).isClosedEventCompaction() {
		return directClosedCompactionTimeout
	}
	return hostedCompactionJobTimeout
}
