package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type hostedCompactionClaimReply struct {
	Job struct {
		ID             string    `json:"id"`
		Kind           string    `json:"kind"`
		ProjectID      string    `json:"project_id"`
		UnitKey        string    `json:"unit_key"`
		PeriodKey      *string   `json:"period_key"`
		Attempt        int64     `json:"attempt"`
		LeaseOwner     string    `json:"lease_owner"`
		InputRef       string    `json:"input_ref"`
		LeaseExpiresAt time.Time `json:"lease_expires_at"`
	} `json:"job"`
	Catalog       string              `json:"catalog"`
	Stream        string              `json:"stream"`
	Sweep         int64               `json:"sweep"`
	NativePending bool                `json:"native_pending"`
	Threshold     bool                `json:"threshold"`
	Status        string              `json:"status"`
	NativeReason  string              `json:"native_reason"`
	Options       []json.RawMessage   `json:"options"`
	Layout        []json.RawMessage   `json:"layout"`
	Inputs        [][]json.RawMessage `json:"inputs"`
	ObjectPrefix  string              `json:"object_prefix"`
}

type hostedCompactionInputRef struct {
	Table   string  `json:"table"`
	Tier    int     `json:"tier"`
	FileIDs []int64 `json:"file_ids"`
	Bytes   int64   `json:"bytes"`
}

// Convert the existing catalog projections to positional JSON rows for the
// single claim call. Decode with the same validation as the old path.
func hostedCompactionProjection(query string, count int, many bool) string {
	columns := make([]string, count)
	for i := range columns {
		columns[i] = "col" + strconv.Itoa(i)
	}
	names := strings.Join(columns, ",")
	projection := "jsonb_build_array(" + names + ")"
	if many {
		projection = "coalesce(jsonb_agg(" + projection + " ORDER BY col0),'[]'::jsonb)"
	}
	return "SELECT " + projection + " FROM (" + query + ") AS metadata(" + names + ")"
}

func (s *DuckLakeStore) ClaimHostedCompactionJob(ctx context.Context, owner string, lease time.Duration) (HostedCompactionJob, bool, error) {
	return s.ClaimHostedMaintenanceJob(ctx, owner, lease, []string{"compact"})
}

func (s *DuckLakeStore) ClaimHostedMaintenanceJob(ctx context.Context, owner string, lease time.Duration, kinds []string) (HostedCompactionJob, bool, error) {
	started := time.Now()
	if s.SharedCatalog == nil || s.Remote == nil || owner == "" || lease.Milliseconds() <= 0 {
		return HostedCompactionJob{}, false, ErrHostedProjectNotReady
	}
	attempt, err := uuid.NewV7()
	if err != nil {
		return HostedCompactionJob{}, false, err
	}
	activity := attempt.String()
	var raw []byte
	at := time.Now()
	limits := hostedCompactionPlanArgs(at, false)
	// The scheduler's worker cannot predict the runner's memory budget.
	// Bound claim-time selection by the decoder workspace. The planner
	// prefers a smaller compressed-event prefix and reserves half the
	// decoded workspace for variable-width values.
	_, inputBytes := s.directCompactionMemory()
	claimBytes, eventsRows, headsRows := hostedCompactionClaimLimits(inputBytes)
	args := []any{pgx.QueryExecModeExec, owner, lease.Milliseconds(), s.Config.SharedSourceID, activity, attempt.String(), s.Remote.Namespace,
		s.Config.Encrypted,
		hostedCompactionProjection(directCompactionCatalogOptionsSQL, 5, false),
		hostedCompactionProjection(directCatalogLayoutSQL("$1", ""), 8, false),
		hostedCompactionProjection(directCompactionInputsSQL, 18, true),
		s.closedCompactionClaimLimits().sql()}
	args = append(args, limits[:7]...)
	args = append(args, limits[8:]...)
	closedLimits := s.closedCompactionClaimLimits()
	args = append(args, claimBytes, eventsRows, headsRows, kinds, closedLimits.bytes, closedLimits.rows, closedLimits.files)
	err = s.SharedCatalog.QueryRowContext(ctx, `SELECT claim_hosted_compaction_job(
$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32)`,
		args...).Scan(&raw)

	if err != nil {
		// Return the prospective ticket even if the database reply was lost:
		// no object operation will be dispatched, so the caller may release it.
		return HostedCompactionJob{ActivityID: activity, LeaseOwner: owner}, false, err
	}
	if len(raw) == 0 {
		return HostedCompactionJob{}, false, nil
	}
	var reply hostedCompactionClaimReply
	if err = json.Unmarshal(raw, &reply); err != nil {
		return HostedCompactionJob{ActivityID: activity, LeaseOwner: owner}, false, err
	}
	job := HostedCompactionJob{ID: reply.Job.ID, Kind: reply.Job.Kind, ProjectID: reply.Job.ProjectID, UnitKey: reply.Job.UnitKey,
		LeaseOwner: reply.Job.LeaseOwner, Attempt: reply.Job.Attempt, InputRef: reply.Job.InputRef, LeaseExpiresAt: reply.Job.LeaseExpiresAt,
		ActivityID: activity, UploadAttempt: attempt.String(), reservation: &reply}
	if reply.Job.PeriodKey != nil {
		job.PeriodKey = *reply.Job.PeriodKey
	}
	job.ClaimMS = float64(time.Since(started)) / float64(time.Millisecond)
	return job, true, nil
}

func (s *DuckLakeStore) prepareClaimedHostedCompaction(ctx context.Context, job HostedCompactionJob, p *preparedHostedCompaction) (hostedCompactionUnit, error) {
	reply := job.reservation
	key := ProjectWriteKey{SourceID: s.Config.SharedSourceID, ProjectID: job.ProjectID}
	var ref hostedCompactionInputRef
	if err := json.Unmarshal([]byte(job.InputRef), &ref); err != nil {
		return hostedCompactionUnit{}, err
	}
	unit := hostedCompactionUnit{table: ref.Table, tier: ref.Tier, fileIDs: ref.FileIDs, bytes: ref.Bytes}
	if reply.Catalog != SharedNativeCatalogID(key.SourceID, key.ProjectID) || reply.Stream == "" {
		return unit, ErrProjectWriteFenceStale
	}
	if err := s.checkDirectLiveCatalog(key); err != nil {
		return unit, err
	}
	scope := HostedProjectScope{Key: key, CatalogID: reply.Catalog, StreamID: reply.Stream}
	catalog, err := newDirectCatalog(s, scope, nil)
	if err != nil {
		return unit, err
	}
	p.scope, p.catalog = scope, catalog
	_, catalog.compactionInputBytes = s.directCompactionMemory()
	var options directCatalogOptions
	if err := decodeDirectLiveTrainBookkeeping(reply.Options, options.fields()); err != nil {
		return unit, err
	}
	if err := options.validate(catalog.dataPath); err != nil {
		return unit, err
	}
	var layout directCatalogLayout
	if err := decodeDirectLiveTrainBookkeeping(reply.Layout, layout.fields()); err != nil {
		return unit, err
	}
	if err := layout.apply(catalog); err != nil {
		return unit, err
	}
	catalog.compactionLayoutColumns, catalog.compactionLayoutPartitions = layout.columns, layout.partitions
	rows := reply.Inputs
	inputs, err := catalog.decodeCompactionInputs(unit, func(fields []any) (bool, error) {
		if len(rows) == 0 {
			return false, nil
		}
		row := rows[0]
		rows = rows[1:]
		return true, decodeDirectLiveTrainBookkeeping(row, fields)
	})
	if err != nil {
		return unit, err
	}
	if unit.table == "current_events" {
		// Identity metadata is pinned once, before any object is read. The
		// job input inventory is immutable and checked again at commit.
		tx, err := s.SharedCatalog.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			return unit, err
		}
		pinned, err := openDirectCatalogWithOptions(ctx, s, scope, tx, nil, directCompactionCatalogOptionsSQL)
		if err == nil {
			catalog.compactionPersons, err = s.loadDirectCompactionPersons(ctx, tx, scope, pinned, unit.isClosedEventCompaction())
		}
		if err = errors.Join(err, tx.Rollback()); err != nil {
			return unit, err
		}
		defer catalog.releaseCompactionPersonMap()
	}
	if job.Kind == "squash" && catalog.compactionPersons == nil {
		return unit, directUnsupported(directFallbackLayout, "squash requires pinned person resolution")
	}
	if unit.isClosedEventCompaction() {
		sortBytes, release, err := s.reserveClosedCompactionMemory(ctx)
		if err != nil {
			return unit, err
		}
		defer release()
		catalog.compactionSortBytes = sortBytes
		limits := s.closedCompactionClaimLimits()
		if limits.bytes < directClosedCompactionInputBytes {
			// Keep the output comfortably inside the same runner's input
			// budget for the next period tier.
			catalog.compactionFileTarget = limits.bytes / 2
			catalog.compactionRowGroupRows = min(directClosedCompactionRowGroupRows, int(limits.rows/4))
		}
		catalog.compactionCheckPressure = s.memoryBudget.UnderPressure
		if err := catalog.enableImportScratch(s.Root); err != nil {
			return unit, err
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, directClosedPrepareBudget)
		defer cancel()
	}
	replacement := directCompactionReplacement{tier: unit.tier, inputs: inputs}
	for {
		replacement.outputs, err = catalog.stageCompactionAttempt(ctx, replacement.inputs, unit.tier, job.UploadAttempt)
		if err == nil {
			break
		}
		// Match the phase 2 worker compactor: the decoder may find a
		// smaller safe event prefix than the catalog sizes predict.
		if ctx.Err() != nil || unit.table != "current_events" || !errors.Is(err, errDirectCompactionInputBudget) || len(unit.fileIDs) <= 1 {
			return unit, err
		}
		if unit.isClosedEventCompaction() {
			catalog.releaseBuffers()
			if err := catalog.enableImportScratch(s.Root); err != nil {
				return unit, err
			}
		}
		unit.fileIDs, replacement.inputs = shrinkDirectCompactionInputs(unit.fileIDs, replacement.inputs)
		unit.bytes = 0
		for _, input := range replacement.inputs {
			unit.bytes += input.size
		}
	}
	// The immutable output namespace was reserved before any object
	// operation. Every output must remain within that namespace.
	if reply.ObjectPrefix == "" {
		return unit, ErrProjectWriteFenceStale
	}
	for _, output := range replacement.outputs {
		actual, err := s.directUploadKey(scope, output.uri)
		if err != nil {
			return unit, err
		}
		if !strings.HasPrefix(actual, reply.ObjectPrefix) || len(actual) > directTypedPropertyPathLimit {
			return unit, directUnsupported(directFallbackLayout, "compaction output does not match reserved prefix")
		}
	}
	p.replacements = []directCompactionReplacement{replacement}
	return unit, nil
}

func (s *DuckLakeStore) CompactClaimedHostedJob(ctx context.Context, coordinator *PostgresProjectCoordinator, job HostedCompactionJob,
	assert func(context.Context, *sql.Tx) error, record func(context.Context, *sql.Tx, string) error, finish func(context.Context, *sql.Tx, string, bool) error) (stats DuckLakeMaintenanceStats, err error) {
	if job.reservation == nil {
		return stats, errors.New("compaction job has no claim")
	}
	if job.reservation.Status == "stale" {
		return DuckLakeMaintenanceStats{Completed: true, JobRoute: "stale"}, nil
	}
	budget := hostedCompactionJobTimeout
	var ref hostedCompactionInputRef
	if job.reservation.Status == "direct" || job.reservation.NativeReason == "runner_budget" {
		if err := json.Unmarshal([]byte(job.InputRef), &ref); err != nil {
			return stats, err
		}
		if job.reservation.Status == "direct" {
			budget = hostedCompactionJobBudget(ref)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	start := time.Now()
	defer func() { stats.CompactMS = float64(time.Since(start)) / float64(time.Millisecond) }()
	trace := &hostedCompactionTiming{}
	route, reason, stage := "native", boundedCompactionNativeReason(job.reservation.NativeReason), "claim"
	defer func() {
		stats.JobRoute, stats.JobFallbackReason, stats.JobFallbackStage = route, reason, stage
		stats.JobTiming = trace.snapshot()
	}()
	claim := hostedGroupedCompactionClaim{nativeCleanupAttempt: nativeCleanupAttempt{ProjectID: job.ProjectID, ID: fmt.Sprintf("%s:%d", job.ID, job.Attempt)},
		catalogID: job.reservation.Catalog, sweep: time.UnixMilli(job.reservation.Sweep), nativePending: job.reservation.NativePending, threshold: job.reservation.Threshold}
	if job.Kind == "squash" && job.reservation.Status != "direct" {
		return stats, directUnsupported(directFallbackLayout, "squash job requires a direct bounded input set")
	}
	if job.reservation.Status == "native" && job.reservation.NativeReason == "runner_budget" {
		unit := hostedCompactionUnit{table: ref.Table, tier: ref.Tier, fileIDs: ref.FileIDs}
		if unit.isClosedEventCompaction() {
			// No fitting prefix, including small-layout-only upgrades on a
			// small runner. Do not launch an unbounded native rewrite.
			route, reason, stage = "deferred", "runner_budget", "claim"
			phaseStarted := time.Now()
			stats, err = s.deferClosedCompactionJob(ctx, job, claim, unit, "runner_budget", assert, finish)
			trace.phases.Commit = time.Since(phaseStarted)
			return stats, err
		}
	}
	if job.reservation.Status == "direct" {
		route, reason, stage = "direct", "", ""
		p := &preparedHostedCompaction{}
		defer func() { p.catalog.releaseBuffers() }()
		directStage := "prepare"
		phaseStarted := time.Now()
		if budget > hostedCompactionJobTimeout {
			if err := s.extendClosedJobUploadReservation(ctx, job, assert); err != nil {
				return stats, err
			}
		}
		unit, err := s.prepareClaimedHostedCompaction(withHostedCompactionTiming(ctx, trace), job, p)
		trace.recordPrepare(time.Since(phaseStarted))
		if job.Kind != "squash" && ctx.Err() == nil && unit.isClosedEventCompaction() && len(unit.fileIDs) == 1 && errors.Is(err, errDirectCompactionInputBudget) {
			// Neither a smaller prefix nor a retry of the identical unit
			// can help this singleton. Leave the file active and defer it
			// to the next sweep or new publication hint.
			p.catalog.releaseBuffers()
			route, reason, stage = "deferred", "runner_budget", "prepare"
			phaseStarted = time.Now()
			stats, err = s.deferClosedCompactionJob(ctx, job, claim, unit, "input_budget", assert, finish)
			trace.phases.Commit = time.Since(phaseStarted)
			return stats, err
		}
		if err == nil {
			directStage = "upload"
			phaseStarted = time.Now()
			err = s.uploadHostedCompactionJob(ctx, job, p, unit, assert, record)
			trace.phases.Upload = time.Since(phaseStarted)
		}
		if err == nil {
			directStage = "commit"
			phaseStarted = time.Now()
			stats, err = s.commitHostedCompactionJobBatch(ctx, job, claim, p)
			trace.phases.Commit = time.Since(phaseStarted)
			if err == nil {
				return stats, nil
			}
		}
		if job.Kind == "squash" || !errors.Is(err, ErrDirectLiveUnsupported) || (unit.isClosedEventCompaction() && errors.Is(err, errDirectCompactionInputBudget)) {
			return stats, err
		}
		route, reason, stage = "native", boundedCompactionNativeReason(DirectLiveFallbackReason(err)), directStage
		p.catalog.releaseBuffers()
		p.catalog, p.replacements, p.upload = nil, nil, nil
	}
	job.forceNative = true
	job.nativeReason = reason
	nativeStarted := time.Now()
	stats, err = s.CompactHostedJob(ctx, coordinator, job, assert, record, finish)
	trace.phases.Native = time.Since(nativeStarted)
	return stats, err
}

// Claim labels originate from the scheduler, claim function or a persisted
// retry. Never emit raw input_ref content or unbounded error text.
func boundedCompactionNativeReason(reason string) string {
	switch reason {
	case directFallbackEncrypted, directFallbackVersion, directFallbackOptions,
		directFallbackLayout, directFallbackParquet, directFallbackFileSize,
		"native_inventory", "runner_budget", "claim_scope", "native_catchup":
		return reason
	default:
		return "native_requested"
	}
}

// ClaimOutcome distinguishes cheap stale rechecks and native fallback claims
// from jobs whose immutable output was reserved.
func (job HostedCompactionJob) ClaimOutcome() string {
	if job.reservation == nil {
		return "empty"
	}
	return job.reservation.Status
}

// Successful direct publication has already acknowledged this activity in the
// commit. All other exits acknowledge the exact ticket on actual return.
func (job HostedCompactionJob) NeedsActivityAcknowledgement(stats DuckLakeMaintenanceStats) bool {
	return job.reservation != nil && job.reservation.Status != "stale" && !stats.CompletedByJobCommit
}
