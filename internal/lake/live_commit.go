package lake

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/event"
)

// CommitLive owns the native transaction. It never acknowledges volatile input
// or publishes PG jobs; its proof makes those later effects recoverable.
func (s *DuckLakeStore) CommitLive(ctx context.Context, fence ProjectWriteFence, batch LiveCommitBatch, reservation EventIDReservation, stager LiveEffectStager) (LiveCommitResult, error) {
	return s.commitLive(ctx, fence, batch, reservation, stager, nil, func(_ context.Context, commit func() error) error { return commit() }, nil)
}

// NativeEffectCheckpoint is the last publication committed by the control store.
type NativeEffectCheckpoint struct {
	Sequence    int64
	Fingerprint string
}

// ErrNativeEffectsPending means a successor must reconcile committed evidence
// before attempting another live batch.
var ErrNativeEffectsPending = errors.New("native effects await publication")

// ErrInvalidLiveProjection means the validated input cannot form a native row.
var ErrInvalidLiveProjection = errors.New("invalid hosted live projection")

// ValidateLiveProjection checks admitted fields without a reserved event ID or identity state.
func ValidateLiveProjection(e event.Event) error {
	if !validLiveEventUUID(e.UUID) {
		return ErrInvalidLiveProjection
	}
	e.ID = 1
	_, err := PrepareLakeProjection(EventProjection{Event: e})
	return err
}

// LiveCommitPhase identifies a native step within one live transaction attempt.
type LiveCommitPhase string

const (
	LiveCommitPredecessor LiveCommitPhase = "native_predecessor"
	LiveCommitProofLookup LiveCommitPhase = "native_proof_lookup"
	LiveCommitFence       LiveCommitPhase = "native_fence"
	LiveCommitHeads       LiveCommitPhase = "native_heads"
	LiveCommitTotals      LiveCommitPhase = "native_totals"
	LiveCommitEventRows   LiveCommitPhase = "native_event_rows"
	LiveCommitProofInsert LiveCommitPhase = "native_proof_insert"
	LiveCommitTransaction LiveCommitPhase = "native_commit"
)

// LiveCommitObserver reports each reached phase synchronously, including failed
// calls and repeats across native retries. A nil observer disables reporting.
type LiveCommitObserver func(LiveCommitPhase, time.Duration)

func (observe LiveCommitObserver) since(phase LiveCommitPhase, started time.Time) {
	if observe != nil {
		observe(phase, time.Since(started))
	}
}

// CommitLiveFromCheckpoint advances the write fence and acknowledges the
// published predecessor in the same transaction as the next live outcome.
// The guard checks the control fence and invokes COMMIT synchronously,
// at most once.
func (s *DuckLakeStore) CommitLiveFromCheckpoint(ctx context.Context, fence ProjectWriteFence, batch LiveCommitBatch, reservation EventIDReservation, stager LiveEffectStager, checkpoint NativeEffectCheckpoint, guard func(context.Context, func() error) error, observe LiveCommitObserver) (LiveCommitResult, error) {
	if guard == nil {
		return nil, errors.New("hosted live commit requires a control fence guard")
	}
	return s.commitLive(ctx, fence, batch, reservation, stager, &checkpoint, guard, observe)
}

func (s *DuckLakeStore) commitLive(ctx context.Context, fence ProjectWriteFence, batch LiveCommitBatch, reservation EventIDReservation, stager LiveEffectStager, checkpoint *NativeEffectCheckpoint, guard func(context.Context, func() error) error, observe LiveCommitObserver) (LiveCommitResult, error) {
	if !reservation.matches(fence, batch.ID, len(batch.Inputs)) {
		return nil, errors.New("invalid hosted live event ID reservation")
	}
	fingerprint, err := validateLiveCommitBatch(fence, batch)
	if err != nil {
		return nil, err
	}
	if stager == nil || s.Remote == nil || s.SharedCatalog == nil {
		return nil, errors.New("hosted live commit requires immutable effects storage and shared native metadata")
	}
	p, release, err := s.leaseHostedProjectExisting(ctx, fence.Key.ProjectID)
	if err != nil {
		return nil, err
	}
	defer release()
	if err := p.write.Lock(ctx); err != nil {
		return nil, err
	}
	defer p.write.Unlock()
	var result LiveCommitResult
	err = retryNativeTransaction(ctx, func() error {
		bookkeeping, state, err := s.beginHostedCommitRead(ctx, batch.Scope)
		if err != nil {
			return err
		}
		defer bookkeeping.Rollback()
		if checkpoint != nil {
			started := time.Now()
			err := verifyHostedPredecessor(ctx, bookkeeping, state, *checkpoint)
			observe.since(LiveCommitPredecessor, started)
			if err != nil {
				return err
			}
		}
		started := time.Now()
		prior, found, err := readLiveBatchProof(ctx, bookkeeping, batch, fingerprint)
		var duplicate bool
		if err == nil && !found {
			duplicate, err = readLiveDuplicateReceipt(ctx, bookkeeping, batch, fingerprint)
		}
		observe.since(LiveCommitProofLookup, started)
		if err != nil {
			return err
		}
		if found {
			if prior.Sequence > state.High {
				return ErrNativeEvidenceGap
			}
			result = CommittedLiveBatch{Evidence: prior}
			return nil
		}
		if duplicate {
			result = DuplicateLiveBatch{}
			return nil
		}
		started = time.Now()
		sequence, err := validateHostedIngestionWrite(ctx, bookkeeping, state, fence, batch.TenantID, checkpoint != nil)
		observe.since(LiveCommitFence, started)
		if err != nil {
			return err
		}
		conn, err := p.DB.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := checkNativeProjectNotDeleted(ctx, tx); err != nil {
			return err
		}
		started = time.Now()
		known, err := liveHeads(ctx, tx, batch.Inputs)
		observe.since(LiveCommitHeads, started)
		if err != nil {
			return err
		}
		positions := make([]int, 0, len(batch.Inputs))
		for position, input := range batch.Inputs {
			if !known[input.Event.UUID] {
				known[input.Event.UUID] = true
				positions = append(positions, position)
			}
		}
		if len(positions) == 0 {
			// There is no snapshot commit to check the generation on this path.
			// A newer DuckLake snapshot may have added these heads after our
			// PostgreSQL read, so confirm the fence and predecessor are current.
			if err := bookkeeping.Rollback(); err != nil {
				return err
			}
			current, err := readHostedStream(ctx, s.SharedCatalog, state.Scope.Key)
			if err != nil {
				return err
			}
			if current.Scope != state.Scope || current.Generation != state.Generation {
				return errHostedReadViewChanged
			}
			result = DuplicateLiveBatch{}
			return nil
		}
		identities, err := loadLiveIdentities(ctx, tx, batch.Inputs, positions)
		if err != nil {
			return err
		}
		var exceptions int64
		selected := make([]PreparedLakeProjection, 0, len(positions))
		eligible := make([]event.Event, 0, len(positions))
		for _, position := range positions {
			input := batch.Inputs[position]
			canonical := input.Event
			canonical.ID = reservation.ids[position]
			if input.Identity != nil {
				canonical.IdentitySnapshot, err = identities.apply(ctx, canonical.ID, *input.Identity)
				if err != nil {
					return err
				}
			}
			prepared, err := PrepareLakeProjection(EventProjection{Event: canonical})
			if err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidLiveProjection, err)
			}
			if input.Identity == nil {
				eligible = append(eligible, prepared.projection.Event)
			}
			if canonical.Event == "$exception" {
				exceptions++
			}
			selected = append(selected, prepared)
		}
		if err := identities.write(ctx, tx); err != nil {
			return err
		}
		effects, err := stager.StageLiveEffects(ctx, SelectedLiveEffects{Scope: batch.Scope, TenantID: batch.TenantID, BatchID: batch.ID, Sequence: sequence, Events: eligible})
		if err != nil {
			return err
		}
		if err := s.validateStagedEffects(batch.Scope, effects); err != nil {
			return err
		}
		accountedAt := s.liveCommitTime()
		started = time.Now()
		totals, err := readHostedTotals(ctx, bookkeeping, batch.Scope, sequence, accountedAt, int64(len(selected)), 0)
		observe.since(LiveCommitTotals, started)
		if err != nil {
			return err
		}
		started = time.Now()
		err = insertLiveEventRows(ctx, conn, tx, selected)
		observe.since(LiveCommitEventRows, started)
		if err != nil {
			return err
		}
		started = time.Now()
		evidence := NativeCommitEvidence{Kind: NativeCommitLive, Scope: batch.Scope, TenantID: batch.TenantID, Sequence: sequence, OperationID: batch.ID, InputFingerprint: fingerprint, FenceEpoch: fence.Epoch, AccountedAt: accountedAt, AcceptedLive: int64(len(selected)), AcceptedExceptions: exceptions, Effects: effects, Totals: totals}
		evidence.ProofFingerprint, err = nativeEvidenceFingerprint(evidence)
		if err == nil {
			err = stageHostedDuckDBCommit(ctx, tx, fence, state, evidence, checkpoint != nil)
		}
		observe.since(LiveCommitProofInsert, started)
		if err != nil {
			return err
		}
		if err := guard(ctx, func() error {
			started := time.Now()
			err := commitHostedDuckDB(tx)
			observe.since(LiveCommitTransaction, started)
			return err
		}); err != nil {
			return err
		}
		result = CommittedLiveBatch{Evidence: evidence, Fresh: true}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, committed := result.(CommittedLiveBatch); committed {
		s.refreshQueryOwnedAfterCommit(batch.Scope)
	}
	return result, nil
}
func (s *DuckLakeStore) liveCommitTime() time.Time {
	if s.liveClock != nil {
		return s.liveClock().UTC()
	}
	return time.Now().UTC()
}
func validateLiveCommitBatch(fence ProjectWriteFence, batch LiveCommitBatch) (string, error) {
	if !validProjectWriteFence(fence) || batch.ID == "" || len(batch.ID) > 200 || batch.TenantID == "" || batch.Scope.Key != fence.Key || batch.Scope.StreamID != fence.StreamID || batch.Scope.CatalogID != SharedNativeCatalogID(fence.Key.SourceID, fence.Key.ProjectID) || len(batch.Inputs) == 0 || len(batch.Inputs) > 100000 {
		return "", errors.New("invalid hosted live batch scope or size")
	}
	for _, input := range batch.Inputs {
		e := input.Event
		control := e.Event == "$identify" || e.Event == "$set"
		if e.ID != 0 || e.ProjectID != fence.Key.ProjectID || !validLiveEventUUID(e.UUID) || e.Imported || e.Delivered || e.IdentitySnapshot != "" || control != (input.Identity != nil) {
			return "", errors.New("invalid validated live event state")
		}
		if control && (e.DistinctID != "" || string(e.Properties) != "{}") {
			return "", errors.New("identity command inputs must be separate from canonical event fields")
		}
	}
	// Reserved IDs and attempt clocks are deliberately absent from this versioned
	// fingerprint. Input order, canonical commands and authoritative scope remain.
	raw, err := json.Marshal(struct {
		Version  int
		Scope    HostedProjectScope
		TenantID string
		Inputs   []LiveCommitInput
	}{1, batch.Scope, batch.TenantID, batch.Inputs})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}
func liveHeads(ctx context.Context, tx *sql.Tx, inputs []LiveCommitInput) (map[string]bool, error) {
	known := make(map[string]bool, len(inputs))
	if len(inputs) == 0 {
		return known, nil
	}
	uuids := make([]string, len(inputs))
	for i, input := range inputs {
		uuids[i] = input.Event.UUID
	}
	// Look up the whole batch in one scan. Deleted heads still count.
	rows, err := tx.QueryContext(ctx, `
		SELECT h.uuid FROM lake.heads AS h
		SEMI JOIN UNNEST(CAST(? AS VARCHAR[])) AS batch(uuid) ON h.uuid = batch.uuid
	`, uuids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var uuid string
		if err := rows.Scan(&uuid); err != nil {
			return nil, err
		}
		known[uuid] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return known, nil
}

func boolToUint8(value bool) uint8 {
	if value {
		return 1
	}
	return 0
}

func insertCanonicalEvents(ctx context.Context, tx *sql.Tx, events []PreparedLakeProjection) error {
	if len(events) == 0 {
		return nil
	}
	rows := make([]lakeProjectionRow, 0, len(events))
	for _, prepared := range events {
		e := prepared.projection.Event
		rows = append(rows, lakeProjectionRow{UUID: e.UUID, ID: e.ID, ProjectID: e.ProjectID, Event: e.Event, DistinctID: e.DistinctID, Properties: string(e.Properties), Timestamp: e.Timestamp, TimestampMS: prepared.timestamp.UnixMilli(), EventTime: prepared.timestamp.Format(time.RFC3339Nano), ReceivedAt: e.ReceivedAt, ReceivedAtMS: prepared.received.UnixMilli(), SourceID: e.SourceID, MessageID: e.MessageID, EventType: e.EventType, Context: string(e.Context), Imported: boolToUint8(e.Imported), Identity: e.IdentitySnapshot})
	}
	encoded, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, lakeStageProjections, string(encoded)); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, insertCanonicalEventRows)
	return err
}

const insertCanonicalEventRows = `INSERT INTO lake.heads (uuid,event_id,revision,is_deleted,received_at) SELECT uuid,id,0,false,received_at FROM _pc_incoming;
INSERT INTO lake.current_events (id,project_id,uuid,event,distinct_id,properties,timestamp,timestamp_ms,event_time,received_at,received_at_ms,revision,source_id,message_id,event_type,context,is_imported,identity_snapshot,original_snapshot)
 SELECT id,project_id,uuid,event,distinct_id,properties,timestamp,timestamp_ms,event_time,received_at,received_at_ms,0,source_id,message_id,event_type,context,is_imported,identity_snapshot,'' FROM _pc_incoming;
DROP TABLE _pc_incoming`

func (s *DuckLakeStore) validateStagedEffects(scope HostedProjectScope, effects StagedLiveEffects) error {
	if effects.PlanID == "" || effects.OutputCount < 0 {
		return errors.New("immutable effect plan is unavailable")
	}
	ref := effects.Manifest
	if effects.OutputCount == 0 && ref.Key == "" && ref.Bytes == 0 && ref.SHA256 == "" && ref.VersionID == "" {
		return nil
	}
	digest, err := hex.DecodeString(ref.SHA256)
	if err != nil || len(digest) != sha256.Size || ref.Bytes <= 0 || !strings.HasPrefix(ref.Key, s.Remote.ProjectPrefix(scope.Key.ProjectID)+"effects/"+scope.StreamID+"/") {
		return errors.New("invalid immutable effect manifest reference")
	}
	return nil
}
