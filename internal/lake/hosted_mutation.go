package lake

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
)

var ErrHostedMutationConflict = errors.New("native mutation input conflicts with the original operation")

const (
	maxHostedEventMutationTargets   = 1000
	MaxHostedEventDeletionTargets   = maxHostedEventMutationTargets
	MaxHostedEventCorrectionTargets = maxHostedEventMutationTargets
)

type HostedMutationInput struct {
	Scope            HostedProjectScope
	TenantID         string
	MutationID       string
	ExpectedRevision uint64
	Projection       EventProjection
	Deletion         *HostedEventDeletion   `json:",omitempty"`
	Correction       *HostedEventCorrection `json:",omitempty"`
}

type HostedEventDeletion struct {
	Revision uint64
	Targets  []HostedEventDeletionTarget
}

type HostedEventDeletionTarget struct {
	UUID             string
	ExpectedRevision uint64
}

type HostedEventCorrection struct {
	Revision uint64
	Targets  []HostedEventCorrectionTarget
}

type HostedEventCorrectionTarget struct {
	ExpectedRevision uint64
	Projection       EventProjection
}

type HostedMutationOutcome struct {
	Revision     uint64
	Deleted      bool
	ErrorCode    string
	MatchedCount *int `json:",omitempty"`
}

func (o HostedMutationOutcome) valid() bool {
	return o.Revision > 0 && o.Revision <= math.MaxInt64 && (o.ErrorCode == "" || o.ErrorCode == "head_conflict") &&
		(o.MatchedCount == nil || *o.MatchedCount >= 0 && *o.MatchedCount <= maxHostedEventMutationTargets)
}

// HostedMutationFingerprint identifies the exact immutable intent bytes.
func HostedMutationFingerprint(input HostedMutationInput) (string, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return "", err
	}
	return nativeDigest(raw), nil
}

// LoadHostedEvent reads the existing catalog without creating it on a cold worker.
func (s *DuckLakeStore) LoadHostedEvent(ctx context.Context, scope HostedProjectScope, uuid string) (EventProjection, error) {
	p, release, err := s.leaseHostedProjectExisting(ctx, scope.Key.ProjectID)
	if err != nil {
		return EventProjection{}, err
	}
	defer release()
	bookkeeping, state, err := s.beginHostedCommitRead(ctx, scope)
	if err != nil {
		return EventProjection{}, err
	}
	defer bookkeeping.Rollback()
	if _, err := state.openScope(false); err != nil {
		return EventProjection{}, err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return EventProjection{}, err
	}
	defer tx.Rollback()
	if err := requireHostedMutationCatalog(ctx, tx); err != nil {
		return EventProjection{}, err
	}
	return loadEventProjection(ctx, tx, scope.Key.ProjectID, uuid)
}

// CommitHostedMutation records the original outcome and logical projection in
// the common native transaction. The caller must own a durably Ready intent.
func (s *DuckLakeStore) CommitHostedMutation(ctx context.Context, fence ProjectWriteFence, input HostedMutationInput) (NativeCommitEvidence, error) {
	scope, projection := input.Scope, input.Projection
	if s.SharedCatalog == nil || !validProjectWriteFence(fence) || fence.Key != scope.Key || fence.StreamID != scope.StreamID || scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || fence.Key.SourceID != s.Config.SharedSourceID {
		return NativeCommitEvidence{}, ErrProjectWriteFenceStale
	}
	if input.MutationID == "" || len(input.MutationID) > 200 || input.TenantID == "" {
		return NativeCommitEvidence{}, errors.New("invalid native mutation input")
	}
	var prepared PreparedLakeProjection
	switch {
	case input.Correction != nil:
		if input.Deletion != nil || !input.Correction.Valid(scope.Key.ProjectID, input.ExpectedRevision) {
			return NativeCommitEvidence{}, errors.New("invalid native event correction")
		}
	case input.Deletion != nil:
		if !input.Deletion.Valid(input.ExpectedRevision) {
			return NativeCommitEvidence{}, errors.New("invalid native event deletion")
		}
	default:
		if projection.ProjectID != scope.Key.ProjectID || !ValidStoredEventUUID(projection.UUID) || projection.Revision <= input.ExpectedRevision || projection.Revision > math.MaxInt64 || projection.IdentitySnapshot != "" {
			return NativeCommitEvidence{}, errors.New("invalid native mutation projection")
		}
		var err error
		prepared, err = PrepareLakeProjection(projection)
		if err != nil {
			return NativeCommitEvidence{}, err
		}
	}
	fingerprint, err := HostedMutationFingerprint(input)
	if err != nil {
		return NativeCommitEvidence{}, err
	}
	p, release, err := s.leaseHostedProjectExisting(ctx, scope.Key.ProjectID)
	if err != nil {
		return NativeCommitEvidence{}, err
	}
	defer release()
	if err := p.write.Lock(ctx); err != nil {
		return NativeCommitEvidence{}, err
	}
	defer p.write.Unlock()

	var result NativeCommitEvidence
	var attemptedCommit bool
	err = retryNativeTransaction(ctx, func() error {
		bookkeeping, state, err := s.beginHostedCommitRead(ctx, scope)
		if err != nil {
			return err
		}
		defer bookkeeping.Rollback()
		prior, found, err := readHostedProof(ctx, bookkeeping, scope, input.MutationID)
		if err != nil {
			return err
		}
		if found {
			if prior.Sequence > state.High {
				return ErrNativeEvidenceGap
			}
			if prior.Kind != NativeCommitMutation || prior.InputFingerprint != fingerprint || prior.TenantID != input.TenantID {
				return ErrHostedMutationConflict
			}
			result = prior
			return nil
		}
		sequence, err := validateHostedIngestionWrite(ctx, bookkeeping, state, fence, input.TenantID, false)
		if err != nil {
			return err
		}
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := requireHostedMutationCatalog(ctx, tx); err != nil {
			return err
		}
		if err := checkNativeProjectNotDeleted(ctx, tx); err != nil {
			return err
		}
		outcome, err := applyHostedMutation(ctx, tx, input, prepared)
		if err != nil {
			return err
		}
		at := s.liveCommitTime()
		totals, err := readHostedTotals(ctx, bookkeeping, scope, sequence, at, 0, 0)
		if err != nil {
			return err
		}
		result = NativeCommitEvidence{Kind: NativeCommitMutation, Scope: scope, TenantID: input.TenantID, Sequence: sequence, OperationID: input.MutationID, InputFingerprint: fingerprint, FenceEpoch: fence.Epoch, AccountedAt: at, Mutation: &outcome, Totals: totals}
		result.ProofFingerprint, err = nativeEvidenceFingerprint(result)
		if err != nil {
			return err
		}
		if outcome.ErrorCode != "" || outcome.MatchedCount != nil && *outcome.MatchedCount == 0 {
			// A persisted conflict or empty mutation has no analytical rows.
			if err := forceHostedDuckDBSnapshot(ctx, tx, result.ProofFingerprint); err != nil {
				return err
			}
		}
		if err := stageHostedDuckDBCommit(ctx, tx, fence, state, result, false); err != nil {
			return err
		}
		attemptedCommit = true
		return commitHostedDuckDB(tx)
	})
	if attemptedCommit && s.queryMirror != nil {
		// A failed commit response may still have installed a positional delete.
		s.invalidateHostedQuery(context.WithoutCancel(ctx), scope.Key.ProjectID)
	}
	if err != nil {
		return NativeCommitEvidence{}, err
	}
	return result, nil
}

func (d HostedEventDeletion) Valid(expected uint64) bool {
	if d.Revision <= expected || d.Revision > math.MaxInt64 || len(d.Targets) > MaxHostedEventDeletionTargets {
		return false
	}
	seen := make(map[string]struct{}, len(d.Targets))
	var latest uint64
	for _, target := range d.Targets {
		if _, duplicate := seen[target.UUID]; duplicate || !ValidStoredEventUUID(target.UUID) {
			return false
		}
		seen[target.UUID] = struct{}{}
		latest = max(latest, target.ExpectedRevision)
	}
	return latest == expected
}

func (c HostedEventCorrection) Valid(project string, expected uint64) bool {
	if project == "" || c.Revision <= expected || c.Revision > math.MaxInt64 || len(c.Targets) > MaxHostedEventCorrectionTargets {
		return false
	}
	seen := make(map[string]struct{}, len(c.Targets))
	var latest uint64
	for _, target := range c.Targets {
		p := target.Projection
		if _, duplicate := seen[p.UUID]; duplicate || !ValidStoredEventUUID(p.UUID) || p.ID <= 0 || p.ProjectID != project || p.Revision != c.Revision || p.IsDeleted || p.IdentitySnapshot != "" {
			return false
		}
		seen[p.UUID] = struct{}{}
		latest = max(latest, target.ExpectedRevision)
	}
	return latest == expected
}

func applyHostedMutation(ctx context.Context, tx *sql.Tx, input HostedMutationInput, prepared PreparedLakeProjection) (HostedMutationOutcome, error) {
	project, projection := input.Scope.Key.ProjectID, input.Projection
	if d := input.Deletion; d != nil {
		count := len(d.Targets)
		outcome := HostedMutationOutcome{Revision: d.Revision, Deleted: true, MatchedCount: &count}
		matched, err := applyHostedEventDeletion(ctx, tx, project, *d)
		if !matched {
			outcome.ErrorCode = "head_conflict"
		}
		return outcome, err
	}
	if c := input.Correction; c != nil {
		count := len(c.Targets)
		outcome := HostedMutationOutcome{Revision: c.Revision, MatchedCount: &count}
		matched, err := applyHostedEventCorrection(ctx, tx, project, *c)
		if !matched {
			outcome.ErrorCode = "head_conflict"
		}
		return outcome, err
	}
	outcome := HostedMutationOutcome{Revision: projection.Revision, Deleted: projection.IsDeleted}
	old, err := loadEventProjection(ctx, tx, project, projection.UUID)
	if errors.Is(err, ErrEventNotFound) || errors.Is(err, ErrEventHeadAmbiguous) {
		outcome.ErrorCode = "head_conflict"
		return outcome, nil
	}
	if err != nil {
		return outcome, err
	}
	if !hostedMutationHeadMatches(old, prepared, input.ExpectedRevision) {
		outcome.ErrorCode = "head_conflict"
		return outcome, nil
	}
	row, err := hostedMutationProjectionRow(old, prepared)
	if err != nil {
		return outcome, err
	}
	return outcome, applyHostedMutationProjections(ctx, tx, []lakeProjectionRow{row})
}

func hostedMutationHeadMatches(old EventProjection, edited PreparedLakeProjection, expected uint64) bool {
	return !old.IsDeleted && old.IdentitySnapshot == "" && old.ID == edited.projection.ID && old.Revision == expected && old.ReceivedAt == edited.projection.ReceivedAt
}

func applyHostedEventCorrection(ctx context.Context, tx *sql.Tx, project string, correction HostedEventCorrection) (bool, error) {
	if len(correction.Targets) == 0 {
		return true, nil
	}
	uuids := make([]string, len(correction.Targets))
	revisions := make([]uint64, len(correction.Targets))
	for i, target := range correction.Targets {
		uuids[i], revisions[i] = target.Projection.UUID, target.ExpectedRevision
	}
	if ambiguous, err := hasAmbiguousEventHeads(ctx, tx, uuids); err != nil || ambiguous {
		return false, err
	}
	heads, err := loadEventProjections(ctx, tx, project, uuids, revisions)
	if err != nil || len(heads) != len(uuids) {
		return false, err
	}
	prepared := make([]PreparedLakeProjection, len(correction.Targets))
	for i, target := range correction.Targets {
		edited, err := PrepareLakeProjection(target.Projection)
		if err != nil {
			return false, err
		}
		if !hostedMutationHeadMatches(heads[uuids[i]], edited, target.ExpectedRevision) {
			return false, nil
		}
		prepared[i] = edited
	}
	rows := make([]lakeProjectionRow, len(prepared))
	for i, edited := range prepared {
		row, err := hostedMutationProjectionRow(heads[uuids[i]], edited)
		if err != nil {
			return false, err
		}
		rows[i] = row
	}
	return true, applyHostedMutationProjections(ctx, tx, rows)
}

func applyHostedEventDeletion(ctx context.Context, tx *sql.Tx, project string, deletion HostedEventDeletion) (bool, error) {
	if len(deletion.Targets) == 0 {
		return true, nil
	}
	uuids := make([]string, len(deletion.Targets))
	revisions := make([]uint64, len(deletion.Targets))
	for i, target := range deletion.Targets {
		uuids[i], revisions[i] = target.UUID, target.ExpectedRevision
	}
	if ambiguous, err := hasAmbiguousEventHeads(ctx, tx, uuids); err != nil || ambiguous {
		return false, err
	}
	var matched, distinct int
	err := tx.QueryRowContext(ctx, `WITH targets AS (
 SELECT unnest(CAST(? AS VARCHAR[])) AS uuid, unnest(CAST(? AS UBIGINT[])) AS revision
)
SELECT count(*),count(DISTINCT t.uuid) FROM targets t
JOIN lake.heads h ON h.uuid=t.uuid AND h.revision=t.revision AND NOT h.is_deleted
JOIN lake.current_events e ON e.uuid=h.uuid AND e.id=h.event_id AND e.revision=h.revision AND e.received_at=h.received_at
WHERE e.project_id=? AND e.identity_snapshot=''`, uuids, revisions, project).Scan(&matched, &distinct)
	if err != nil || matched != len(uuids) || distinct != len(uuids) {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM lake.current_events WHERE project_id=? AND identity_snapshot='' AND uuid IN (SELECT unnest(CAST(? AS VARCHAR[])))`, project, uuids); err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake.heads SET revision=?,is_deleted=true WHERE uuid IN (SELECT unnest(CAST(? AS VARCHAR[])))`, int64(deletion.Revision), uuids)
	return err == nil, err
}

func hasAmbiguousEventHeads(ctx context.Context, tx *sql.Tx, uuids []string) (bool, error) {
	var ambiguous bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT h.uuid FROM lake.heads h
 SEMI JOIN UNNEST(CAST(? AS VARCHAR[])) AS targets(uuid) ON h.uuid=targets.uuid
 GROUP BY h.uuid HAVING count(*)>1
)`, uuids).Scan(&ambiguous)
	return ambiguous, err
}

func requireHostedMutationCatalog(ctx context.Context, tx *sql.Tx) error {
	var version int
	if err := tx.QueryRowContext(ctx, "SELECT version FROM lake.schema_version").Scan(&version); err != nil {
		return err
	}
	if version < hostedMutationSchemaVersion {
		return ErrHostedProjectNotReady
	}
	return nil
}

func hostedMutationProjectionRow(old EventProjection, edited PreparedLakeProjection) (lakeProjectionRow, error) {
	row := edited.row()
	if row.Deleted {
		row.EventTime, row.TimestampMS = "1970-01-01T00:00:00Z", 0
		return row, nil
	}
	original := old.OriginalSnapshot
	if original == "" {
		var err error
		original, err = OriginalSnapshot(old.Event)
		if err != nil {
			return lakeProjectionRow{}, err
		}
	}
	storedContext := old.Context
	if !bytes.Equal(edited.projection.Context, storedContext) {
		// The immutable intent's encoding can compact and escape raw context.
		encodedContext, err := json.Marshal(storedContext)
		if err != nil {
			return lakeProjectionRow{}, err
		}
		storedContext = encodedContext
	}
	if row.OriginalSnapshot != original || row.SourceID != old.SourceID || row.MessageID != old.MessageID || row.EventType != old.EventType || row.Imported != boolByte(old.Imported) || !bytes.Equal(edited.projection.Context, storedContext) {
		return lakeProjectionRow{}, errors.New("native mutation changed immutable event metadata")
	}
	row.Context = string(old.Context)
	return row, nil
}

func applyHostedMutationProjections(ctx context.Context, tx *sql.Tx, rows []lakeProjectionRow) error {
	raw, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, lakeStageProjections, string(raw)); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM lake.current_events WHERE uuid IN (SELECT uuid FROM _pc_incoming);
DELETE FROM lake.heads WHERE uuid IN (SELECT uuid FROM _pc_incoming);
INSERT INTO lake.heads (uuid,event_id,revision,is_deleted,received_at) SELECT uuid,id,revision,is_deleted,received_at FROM _pc_incoming;
INSERT INTO lake.current_events (id,project_id,uuid,event,distinct_id,properties,timestamp,timestamp_ms,event_time,received_at,received_at_ms,revision,source_id,message_id,event_type,context,is_imported,identity_snapshot,original_snapshot)
 SELECT id,project_id,uuid,event,distinct_id,properties,timestamp,timestamp_ms,event_time,received_at,received_at_ms,revision,source_id,message_id,event_type,context,is_imported,identity_snapshot,original_snapshot FROM _pc_incoming WHERE NOT is_deleted;
DROP TABLE _pc_incoming`)
	return err
}
