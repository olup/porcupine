package lake

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"time"

	"github.com/olup/porcupine/internal/importer"
)

var ErrImportChunkConflict = errors.New("native import chunk input or predecessor conflicts with original outcome")

func importInputFingerprint(input ImportChunkInput) (string, error) {
	// Physical version pins returned by PUT and candidate receipt times are
	// excluded from logical identity. The original outcome retains actual pins.
	input.Previous.Parser.VersionID = ""
	input.Parser.VersionID = ""
	if input.Key.PolicyVersion == 2 {
		// Each JSON value is newline-delimited. Keep the exact logical input
		// binding without allocating a second full source span in memory.
		h := sha256.New()
		encoder := json.NewEncoder(h)
		candidates := input.Candidates
		input.Candidates = nil
		if err := encoder.Encode(struct {
			Version int
			Input   ImportChunkInput
		}{2, input}); err != nil {
			return "", err
		}
		for _, candidate := range candidates {
			candidate.Row.Event.ID = 0
			candidate.Row.Event.ReceivedAt = ""
			if err := encoder.Encode(candidate); err != nil {
				return "", err
			}
		}
		return fmt.Sprintf("%x", h.Sum(nil)), nil
	}
	input.Candidates = append([]ImportCandidate(nil), input.Candidates...)
	for i := range input.Candidates {
		input.Candidates[i].Row.Event.ID = 0
		input.Candidates[i].Row.Event.ReceivedAt = ""
	}
	raw, err := json.Marshal(struct {
		Version int
		Input   ImportChunkInput
	}{1, input})
	if err != nil {
		return "", err
	}
	return nativeDigest(raw), nil
}
func validateImportInput(fence ProjectWriteFence, input ImportChunkInput, ids EventIDReservation) (string, error) {
	k := input.Key
	if k.PolicyVersion != 0 && k.PolicyVersion != 2 {
		return "", errors.New("unsupported import policy version")
	}
	bounds := importBounds(k.PolicyVersion)
	if !validProjectWriteFence(fence) || k.Scope.Key != fence.Key || k.Scope.StreamID != fence.StreamID || k.Scope.CatalogID != SharedNativeCatalogID(fence.Key.SourceID, fence.Key.ProjectID) {
		return "", ErrProjectWriteFenceStale
	}
	if k.JobID == "" || len(k.JobID) > 200 || k.FileID == "" || len(k.FileID) > 200 || input.TenantID == "" || input.SourceID == "" || len(input.SourceID) > 200 {
		return "", errors.New("invalid native import identity")
	}
	if k.Start < 0 || k.ExpectedEnd < k.Start || k.ExpectedEnd-k.Start > bounds.bytes || !((k.Phase == "bytes" || k.Phase == "final-bytes") && k.ExpectedEnd > k.Start || k.Phase == "finalize" && k.ExpectedEnd == k.Start) {
		return "", errors.New("invalid native import range or phase")
	}
	if !(input.Format == "native" || input.Format == "segment" || input.Format == "posthog") || !validNativeHash(input.ManifestSHA256) || !validNativeHash(input.InputSHA256) || !validImportParserRef(input.Parser) {
		return "", errors.New("invalid native import format, digest or parser reference")
	}
	if input.Previous.Generation < 0 || input.Previous.Generation == math.MaxInt64 || input.Previous.Offset != k.Start || input.Previous.Completed || input.Previous.LineNumber < 0 || input.LineNumber == math.MaxInt64 || input.LineNumber < input.Previous.LineNumber || !validImportCounts(input.Previous.Counts) || len(input.Previous.Samples) > importer.MaxSamples {
		return "", errors.New("invalid native import predecessor")
	}
	if len(input.Candidates) > bounds.rows || len(input.Samples) > importer.MaxSamples || input.Parsed.Rows != input.Parsed.Invalid+int64(len(input.Candidates)) || input.Parsed.Rows > int64(bounds.rows) || input.Parsed.Invalid != int64(len(input.Failures)) || input.Parsed.Accepted != 0 || input.Parsed.Duplicates != 0 || input.Parsed.Ignored != 0 || input.Parsed.Unresolved != 0 {
		return "", errors.New("invalid native import parsed counts")
	}
	if k.Phase == "finalize" && input.InputSHA256 != nativeDigest(nil) {
		return "", errors.New("finalize requires empty input digest")
	}
	if input.Previous.Generation == 0 && (k.Start != 0 || input.Previous.Parser != (ImmutableObjectRef{}) || input.Previous.LineNumber != 0 || input.Previous.Counts != (importer.ImportCounts{}) || len(input.Previous.Samples) != 0) {
		return "", ErrImportChunkConflict
	}
	if len(input.Candidates) > 0 && !ids.matches(fence, k.ID(), len(input.Candidates)) {
		return "", errors.New("invalid native import ID reservation")
	}
	lastFailure := int64(0)
	positions := map[int64]bool{}
	for _, failure := range input.Failures {
		if failure.Position <= lastFailure || failure.Position <= input.Previous.LineNumber || failure.Position > input.LineNumber+1 || !(failure.Reason == "invalid_row" || failure.Reason == "row_too_large" || failure.Reason == "invalid_metadata") {
			return "", errors.New("invalid native parse-failure position")
		}
		positions[failure.Position] = true
		lastFailure = failure.Position
	}
	last := int64(0)
	proofBudget := len(input.Failures) * importer.NativeImportProofRowBudget("")
	for _, c := range input.Candidates {
		e := c.Row.Event
		if positions[c.Position] || c.Position <= last || c.Position <= input.Previous.LineNumber || c.Position > input.LineNumber+1 || !(c.InvalidReason == "" || c.InvalidReason == "invalid_metadata" || c.InvalidReason == "invalid_row") || c.Row.Kind != "events" && c.Row.Kind != "persons" || c.Row.Kind == "persons" && input.Format != "posthog" || e.ID != 0 || e.ProjectID != k.Scope.Key.ProjectID || !ValidStoredEventUUID(e.UUID) || e.SourceID != input.SourceID || e.Delivered || e.IdentitySnapshot != "" {
			return "", errors.New("invalid native import candidate")
		}
		last = c.Position
		if k.PolicyVersion == 2 {
			proofBudget += importer.NativeImportProofRowBudget(e.UUID)
		}
	}
	if k.PolicyVersion == 2 && proofBudget > importer.MaxNativeImportProofRowBudget {
		return "", ErrImportBatchCapacity
	}
	for _, sample := range input.Samples {
		if sample.FileID != k.FileID || sample.RowNumber <= input.Previous.LineNumber || sample.RowNumber > input.LineNumber+1 || !(sample.Reason == "invalid_row" || sample.Reason == "row_too_large" || sample.Reason == "invalid_metadata") {
			return "", errors.New("invalid import parser sample")
		}
	}
	if _, _, err := historicalBatchInputsBounded(input.Candidates, bounds); err != nil {
		return "", err
	}
	return importInputFingerprint(input)
}
func nativeDigest(raw []byte) string { sum := sha256.Sum256(raw); return fmt.Sprintf("%x", sum) }
func validImportCounts(c importer.ImportCounts) bool {
	return c.Rows >= 0 && c.Accepted >= 0 && c.Duplicates >= 0 && c.Invalid >= 0 && c.Ignored >= 0 && c.Unresolved >= 0 && c.Accepted <= c.Rows && c.Duplicates <= c.Rows-c.Accepted && c.Invalid <= c.Rows-c.Accepted-c.Duplicates && c.Ignored == c.Rows-c.Accepted-c.Duplicates-c.Invalid && c.Unresolved <= c.Accepted+c.Ignored
}
func addImportCounts(a, b importer.ImportCounts) (importer.ImportCounts, error) {
	av := []int64{a.Rows, a.Accepted, a.Duplicates, a.Ignored, a.Unresolved, a.Invalid}
	bv := []int64{b.Rows, b.Accepted, b.Duplicates, b.Ignored, b.Unresolved, b.Invalid}
	for i := range av {
		if bv[i] < 0 || av[i] > math.MaxInt64-bv[i] {
			return importer.ImportCounts{}, errors.New("import count exhausted")
		}
		av[i] += bv[i]
	}
	return importer.ImportCounts{Rows: av[0], Accepted: av[1], Duplicates: av[2], Ignored: av[3], Unresolved: av[4], Invalid: av[5]}, nil
}
func validateImportOutcome(o ImportChunkOutcome) error {
	if o.Key.PolicyVersion != 0 && o.Key.PolicyVersion != 2 && o.Key.PolicyVersion != 3 {
		return errors.New("unsupported original import policy version")
	}
	bounds := importBounds(o.Key.PolicyVersion)
	if o.Key.JobID == "" || len(o.Key.JobID) > 200 || o.Key.FileID == "" || len(o.Key.FileID) > 200 || !validNativeHash(o.ManifestSHA256) || !validNativeHash(o.InputSHA256) || o.SourceID == "" || o.AccountedAt.IsZero() {
		return errors.New("invalid original native import identity")
	}
	if o.Key.Start < 0 || o.Previous.Offset != o.Key.Start || o.Key.ExpectedEnd < o.Key.Start || o.Key.ExpectedEnd-o.Key.Start > bounds.bytes || !((o.Key.Phase == "bytes" || o.Key.Phase == "final-bytes") && o.Key.ExpectedEnd > o.Key.Start || o.Key.Phase == "finalize" && o.Key.ExpectedEnd == o.Key.Start && o.InputSHA256 == importFinalizeDigest(o.Key)) {
		return errors.New("invalid original native import range")
	}
	if o.Previous.Generation < 0 || o.Previous.Generation == math.MaxInt64 || o.Previous.Completed || o.Next.Generation != o.Previous.Generation+1 || o.Next.Offset != o.Key.ExpectedEnd || o.Previous.LineNumber < 0 || o.Next.LineNumber == math.MaxInt64 || o.Next.LineNumber < o.Previous.LineNumber || o.Next.Completed != (o.Key.Phase != "bytes") || !validImportParserRef(o.Next.Parser) || (o.Previous.Generation > 0 && !validImportParserRef(o.Previous.Parser)) {
		return errors.New("invalid original native import checkpoint")
	}
	if o.Delta.Rows > int64(bounds.rows) || len(o.Samples) > importer.MaxSamples || len(o.Next.Samples) > importer.MaxSamples || !validImportCounts(o.Previous.Counts) || !validImportCounts(o.Delta) || !validImportCounts(o.Next.Counts) {
		return errors.New("invalid original native import counts")
	}
	expected, err := addImportCounts(o.Previous.Counts, o.Delta)
	if err != nil || expected != o.Next.Counts {
		return errors.New("invalid original import cumulative counts")
	}
	if o.Key.PolicyVersion == 3 {
		return validateImportReceiptPages(o)
	}
	if len(o.ReceiptPages) != 0 || len(o.Rows) > bounds.rows || int64(len(o.Rows)) != o.Delta.Rows {
		return errors.New("invalid original native import rows")
	}
	var accepted, duplicates, ignored, unresolved, invalid int64
	last := int64(0)
	for _, r := range o.Rows {
		if r.Position <= last || r.Position <= o.Previous.LineNumber || r.Position > o.Next.LineNumber+1 || (r.UUID != "" && !ValidStoredEventUUID(r.UUID)) || (r.UUID == "" && r.Counts.Invalid != 1) || r.Counts.Rows != 1 || !validImportCounts(r.Counts) || !r.ReceivedAt.Equal(o.AccountedAt) || !validImportReason(r.Reason) || (r.Counts.Accepted+r.Counts.Duplicates > 0 && r.EventID <= 0) {
			return errors.New("invalid original import row outcome")
		}
		last = r.Position
		accepted += r.Counts.Accepted
		duplicates += r.Counts.Duplicates
		ignored += r.Counts.Ignored
		unresolved += r.Counts.Unresolved
		invalid += r.Counts.Invalid
	}
	if accepted != o.Delta.Accepted || duplicates != o.Delta.Duplicates || ignored != o.Delta.Ignored || unresolved != o.Delta.Unresolved || invalid != o.Delta.Invalid {
		return errors.New("import row totals disagree with outcome")
	}
	return nil
}

// CommitImportChunk returns the exact original result before any reclassification.
// The integration caller must preflight its shared PG cursor before this call.
// The outcome, imported canonical records, identity and common usage/proof commit
// together. It publishes no output and never advances the control cursor itself.
func (s *DuckLakeStore) CommitImportChunk(ctx context.Context, fence ProjectWriteFence, input ImportChunkInput, ids EventIDReservation, checkExceptions func(context.Context, int64) error) (NativeCommitEvidence, error) {
	fingerprint, err := validateImportInput(fence, input, ids)
	if err != nil {
		return NativeCommitEvidence{}, err
	}
	if s.Remote == nil || s.SharedCatalog == nil {
		return NativeCommitEvidence{}, errors.New("native imports require shared metadata and immutable checkpoints")
	}
	p, release, err := s.leaseHostedProjectExisting(ctx, fence.Key.ProjectID)
	if err != nil {
		return NativeCommitEvidence{}, err
	}
	defer release()
	if err = p.write.Lock(ctx); err != nil {
		return NativeCommitEvidence{}, err
	}
	defer p.write.Unlock()
	var result NativeCommitEvidence
	err = retryNativeTransaction(ctx, func() error {
		bookkeeping, state, err := s.beginHostedCommitRead(ctx, input.Key.Scope)
		if err != nil {
			return err
		}
		defer bookkeeping.Rollback()
		prior, found, err := readHostedProof(ctx, bookkeeping, input.Key.Scope, input.Key.ID())
		if err != nil {
			return err
		}
		if found {
			if prior.Sequence > state.High {
				return ErrNativeEvidenceGap
			}
			if prior.Kind != NativeCommitImport || prior.InputFingerprint != fingerprint || prior.TenantID != input.TenantID {
				return ErrImportChunkConflict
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
		if err := checkNativeProjectNotDeleted(ctx, tx); err != nil {
			return err
		}
		if err = matchImportPredecessor(ctx, tx, bookkeeping, state.High, input); err != nil {
			return err
		}
		// Validate exact immutable parser state, including optional physical pins,
		// before recording its reference. Original retries keep their original refs.
		if _, err = s.Remote.ReadImmutableImportCheckpoint(ctx, input.Key.Scope, input.Key.JobID, input.Key.FileID, input.Parser); err != nil {
			return err
		}
		at := s.liveCommitTime()
		outcome, accepted, identities, exceptions, err := prepareHistoricalImport(ctx, tx, input, ids, at, nil)
		if err != nil {
			return err
		}
		if err = identities.Write(ctx, tx); err != nil {
			return err
		}
		if err = insertImportCanonicalEvents(ctx, tx, accepted); err != nil {
			return err
		}
		if exceptions > 0 && checkExceptions != nil {
			if err := checkExceptions(ctx, exceptions); err != nil {
				return err
			}
		}
		totals, err := readHostedTotals(ctx, bookkeeping, input.Key.Scope, sequence, at, 0, outcome.Delta.Accepted)
		if err != nil {
			return err
		}
		result = NativeCommitEvidence{Kind: NativeCommitImport, Scope: input.Key.Scope, TenantID: input.TenantID, Sequence: sequence, OperationID: input.Key.ID(), InputFingerprint: fingerprint, FenceEpoch: fence.Epoch, AccountedAt: at, AcceptedImport: outcome.Delta.Accepted, AcceptedExceptions: exceptions, Import: &outcome, Totals: totals}
		result.ProofFingerprint, err = nativeEvidenceFingerprint(result)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(outcome.Next)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake.import_file_heads WHERE job_id=? AND file_id=?`, input.Key.JobID, input.Key.FileID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake.import_file_heads VALUES(?,?,?,?,?,?,?)`, input.Key.JobID, input.Key.FileID, input.ManifestSHA256, input.SourceID, input.Format, sequence, string(raw)); err != nil {
			return err
		}
		if err = stageHostedDuckDBCommit(ctx, tx, fence, state, result, false); err != nil {
			return err
		}
		return commitHostedDuckDB(tx)
	})
	if err != nil {
		return NativeCommitEvidence{}, err
	}
	return result, nil
}

// prepareHistoricalImport reduces rows in source order; sorting output files must
// never change the UUID or identity decisions recorded in this outcome.
func prepareHistoricalImport(ctx context.Context, tx *sql.Tx, input ImportChunkInput, ids EventIDReservation, at time.Time, knownIDs map[string]int64) (ImportChunkOutcome, []PreparedLakeProjection, *historicalBatchState, int64, error) {
	if knownIDs == nil {
		var err error
		knownIDs, err = loadNativeImportHeads(ctx, tx, input.Candidates)
		if err != nil {
			return ImportChunkOutcome{}, nil, nil, 0, err
		}
	}
	bounds := importBounds(input.Key.PolicyVersion)
	stateIDs, retained, err := historicalBatchInputsBounded(input.Candidates, bounds)
	if err != nil {
		return ImportChunkOutcome{}, nil, nil, 0, err
	}
	eligible := make([]ImportCandidate, 0, len(input.Candidates))
	for _, c := range input.Candidates {
		if knownIDs[c.Row.Event.UUID] == 0 && c.InvalidReason == "" {
			eligible = append(eligible, c)
		}
	}
	stateIDs, _, err = historicalBatchInputsBounded(eligible, bounds)
	if err != nil {
		return ImportChunkOutcome{}, nil, nil, 0, err
	}
	identities, err := loadHistoricalBatchStateRetained(ctx, tx, stateIDs, retained, bounds)
	if err != nil {
		return ImportChunkOutcome{}, nil, nil, 0, err
	}
	budget, err := importSampleBudget(ctx, tx, input.Key.JobID)
	if err != nil {
		return ImportChunkOutcome{}, nil, nil, 0, err
	}
	return reduceHistoricalImport(input, ids, at, knownIDs, identities, budget)
}

func reduceHistoricalImport(input ImportChunkInput, ids EventIDReservation, at time.Time, knownIDs map[string]int64, identities *historicalBatchState, budget int) (ImportChunkOutcome, []PreparedLakeProjection, *historicalBatchState, int64, error) {
	outcome := ImportChunkOutcome{Key: input.Key, ManifestSHA256: input.ManifestSHA256, SourceID: input.SourceID, Format: input.Format, InputSHA256: input.InputSHA256, Previous: input.Previous, AccountedAt: at, Delta: input.Parsed, Rows: []ImportRowOutcome{}, Samples: append([]importer.ImportRowSample(nil), input.Samples...)}
	outcome.Next = ImportFileCheckpoint{Generation: input.Previous.Generation + 1, Offset: input.Key.ExpectedEnd, LineNumber: input.LineNumber, Completed: input.Key.Phase != "bytes", Parser: input.Parser, Samples: append([]importer.ImportRowSample(nil), input.Previous.Samples...)}
	var exceptions int64
	accepted := make([]PreparedLakeProjection, 0, len(input.Candidates))
	var err error
	for position, c := range input.Candidates {
		rowResult := ImportRowOutcome{Position: c.Position, UUID: c.Row.Event.UUID, ReceivedAt: at, Counts: importer.ImportCounts{Rows: 1}}
		// Canonical writes are deferred, but later rows still deduplicate against
		// accepted predecessors in this transaction.
		existing, found := knownIDs[c.Row.Event.UUID]
		switch {
		case found:
			rowResult.EventID = existing
			rowResult.Counts.Duplicates = 1
		case c.InvalidReason != "":
			rowResult.Counts.Invalid = 1
			rowResult.Reason = c.InvalidReason
			outcome.Samples = appendImportSample(outcome.Samples, input.Key.FileID, c.Position, c.InvalidReason)
		default:
			target, anonymous := importer.HistoricalStateIDs(c.Row)
			state := identities.State(target, anonymous)
			decision, e := importer.ReduceHistorical(c.Row, state, at)
			if errors.Is(e, importer.ErrRow) {
				rowResult.Counts.Invalid = 1
				rowResult.Reason = "invalid_row"
				outcome.Samples = appendImportSample(outcome.Samples, input.Key.FileID, c.Position, "invalid_row")
				break
			}
			if e != nil {
				return ImportChunkOutcome{}, nil, nil, 0, e
			}
			rowResult.Counts.Accepted, rowResult.Counts.Ignored, rowResult.Counts.Unresolved = decision.Accepted, decision.Ignored, decision.Unresolved
			if decision.Accepted > 0 {
				canonical := decision.Event
				canonical.ID = ids.ids[position]
				canonical.ReceivedAt = at.Format(time.RFC3339Nano)
				canonical, err = identities.Apply(canonical, decision)
				if err != nil {
					return ImportChunkOutcome{}, nil, nil, 0, err
				}
				prepared, e := PrepareLakeProjection(EventProjection{Event: EventWithMetadata(canonical)})
				if e != nil {
					return ImportChunkOutcome{}, nil, nil, 0, e
				}
				accepted = append(accepted, prepared)
				knownIDs[canonical.UUID] = canonical.ID
				if canonical.Event == "$exception" {
					exceptions++
				}
				rowResult.EventID = canonical.ID
			} else if decision.Person != nil {
				if err = identities.savePerson(target, *decision.Person, 0); err != nil {
					return ImportChunkOutcome{}, nil, nil, 0, err
				}
			}
			if decision.Unresolved > 0 {
				rowResult.Reason = "unresolved_identity"
				outcome.Samples = appendImportSample(outcome.Samples, input.Key.FileID, c.Position, "unresolved_identity")
			} else if decision.Ignored > 0 {
				rowResult.Reason = "ignored_row"
				outcome.Samples = appendImportSample(outcome.Samples, input.Key.FileID, c.Position, "ignored_row")
			}
		}
		// Parsed.Rows already includes every candidate; only its classification is new.
		delta := rowResult.Counts
		delta.Rows = 0
		outcome.Delta, err = addImportCounts(outcome.Delta, delta)
		if err != nil {
			return ImportChunkOutcome{}, nil, nil, 0, err
		}
		outcome.Rows = append(outcome.Rows, rowResult)
	}
	for _, failure := range input.Failures {
		outcome.Rows = append(outcome.Rows, ImportRowOutcome{Position: failure.Position, Reason: failure.Reason, Counts: importer.ImportCounts{Rows: 1, Invalid: 1}, ReceivedAt: at})
	}
	sort.Slice(outcome.Rows, func(i, j int) bool { return outcome.Rows[i].Position < outcome.Rows[j].Position })
	outcome.Next.Counts, err = addImportCounts(input.Previous.Counts, outcome.Delta)
	if err != nil {
		return ImportChunkOutcome{}, nil, nil, 0, err
	}
	outcome.Samples = outcome.Samples[:min(len(outcome.Samples), budget)]
	sort.Slice(outcome.Samples, func(i, j int) bool { return outcome.Samples[i].RowNumber < outcome.Samples[j].RowNumber })
	outcome.Next.Samples = append(outcome.Next.Samples, outcome.Samples...)
	return outcome, accepted, identities, exceptions, nil
}

func loadNativeImportHeads(ctx context.Context, tx *sql.Tx, candidates []ImportCandidate) (map[string]int64, error) {
	known := make(map[string]int64, len(candidates))
	if len(candidates) == 0 {
		return known, nil
	}
	uuids := make([]string, len(candidates))
	for i, candidate := range candidates {
		uuids[i] = candidate.Row.Event.UUID
	}
	// Deleted events still own their UUIDs. Include invalid candidates too:
	// a previously accepted UUID takes precedence over reclassification.
	rows, err := tx.QueryContext(ctx, `SELECT uuid,event_id FROM lake.heads WHERE uuid IN (SELECT unnest(CAST(? AS VARCHAR[])))`, uuids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var uuid string
		var id int64
		if err := rows.Scan(&uuid, &id); err != nil {
			return nil, err
		}
		if id <= 0 || known[uuid] != 0 && known[uuid] != id {
			return nil, errors.New("invalid DuckLake event receipt")
		}
		known[uuid] = id
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	return known, nil
}

func validImportReason(reason string) bool {
	return reason == "" || reason == "invalid_row" || reason == "invalid_metadata" || reason == "row_too_large" || reason == "unresolved_identity" || reason == "ignored_row"
}
func validImportParserRef(ref ImmutableObjectRef) bool {
	return ref.Key != "" && len(ref.Key) <= 4096 && len(ref.VersionID) <= 1024 && validNativeHash(ref.SHA256) && ref.Bytes > 0 && ref.Bytes <= MaxImmutableImportCheckpointBytes
}
func appendImportSample(samples []importer.ImportRowSample, file string, position int64, reason string) []importer.ImportRowSample {
	if len(samples) < importer.MaxSamples {
		return append(samples, importer.ImportRowSample{FileID: file, RowNumber: position, Reason: reason})
	}
	return samples
}
func importSampleBudget(ctx context.Context, tx *sql.Tx, job string) (int, error) {
	rows, err := tx.QueryContext(ctx, `SELECT checkpoint_json FROM lake.import_file_heads WHERE job_id=?`, job)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	used := 0
	for rows.Next() {
		var raw string
		var c ImportFileCheckpoint
		if err = rows.Scan(&raw); err != nil {
			return 0, err
		}
		if err = json.Unmarshal([]byte(raw), &c); err != nil {
			return 0, err
		}
		used += len(c.Samples)
		if used > importer.MaxSamples {
			return 0, errors.New("invalid native import sample history")
		}
	}
	return importer.MaxSamples - used, rows.Err()
}
func matchImportPredecessor(ctx context.Context, tx, bookkeeping *sql.Tx, high int64, input ImportChunkInput) error {
	var raw, manifest, source, format string
	var sequence int64
	err := tx.QueryRowContext(ctx, `SELECT manifest_sha256,source_id,format,effect_seq,checkpoint_json FROM lake.import_file_heads WHERE job_id=? AND file_id=?`, input.Key.JobID, input.Key.FileID).Scan(&manifest, &source, &format, &sequence, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		if input.Previous.Generation != 0 {
			return ErrImportChunkConflict
		}
		return nil
	}
	if err != nil {
		return err
	}
	if sequence > high {
		return errHostedReadViewChanged
	}
	var checkpoint ImportFileCheckpoint
	if err = json.Unmarshal([]byte(raw), &checkpoint); err != nil {
		return err
	}
	if manifest != input.ManifestSHA256 || source != input.SourceID || format != input.Format || !reflect.DeepEqual(checkpoint, input.Previous) {
		return ErrImportChunkConflict
	}
	proof, err := readHostedProofAt(ctx, bookkeeping, input.Key.Scope, sequence)
	if err != nil {
		return err
	}
	if proof.Kind != NativeCommitImport || proof.Import.Key.JobID != input.Key.JobID || proof.Import.Key.FileID != input.Key.FileID || !reflect.DeepEqual(proof.Import.Next, checkpoint) {
		return ErrImportChunkConflict
	}
	return nil
}

// FindImportChunk checks retained proof continuity and returns the original
// outcome. Sealed recovery does not require allocating candidate IDs.
func (s *DuckLakeStore) FindImportChunk(ctx context.Context, fence ProjectWriteFence, input ImportChunkInput) (NativeCommitEvidence, bool, error) {
	fingerprint, err := validateImportInput(fence, input, EventIDReservation{fence: fence, batchID: input.Key.ID(), ids: make([]int64, len(input.Candidates))})
	if err != nil {
		return NativeCommitEvidence{}, false, err
	}
	return s.findImportProof(ctx, input.Key, input.TenantID, fingerprint)
}

// A prepared chunk has already validated and hashed its logical input. The
// final writer needs only the proof lookup, not another pass over payloads.
func (s *DuckLakeStore) FindPreparedImportChunk(ctx context.Context, fence ProjectWriteFence, p *PreparedImportChunk) (NativeCommitEvidence, bool, error) {
	if p == nil || p.released || p.store != s || !validProjectWriteFence(fence) || p.key.Scope.Key != fence.Key || p.key.Scope.StreamID != fence.StreamID {
		return NativeCommitEvidence{}, false, ErrProjectWriteFenceStale
	}
	return s.findImportProof(ctx, p.key, p.tenant, p.fingerprint)
}

func (s *DuckLakeStore) findImportProof(ctx context.Context, key ImportChunkKey, tenant, fingerprint string) (NativeCommitEvidence, bool, error) {
	tx, state, err := s.beginHostedCommitRead(ctx, key.Scope)
	if err != nil {
		return NativeCommitEvidence{}, false, err
	}
	defer tx.Rollback()
	if _, err := state.openScope(true); err != nil {
		return NativeCommitEvidence{}, false, err
	}
	if err = auditHostedProofs(ctx, tx, state.Scope, state.High); err != nil {
		return NativeCommitEvidence{}, false, err
	}
	e, found, err := readHostedProof(ctx, tx, state.Scope, key.ID())
	if err == nil && found && (e.Kind != NativeCommitImport || e.TenantID != tenant || e.InputFingerprint != fingerprint) {
		err = ErrImportChunkConflict
	}
	return e, found, err
}
