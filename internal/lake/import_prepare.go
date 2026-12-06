package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
)

var ErrImportPreparationStale = errors.New("historical import preparation snapshot changed")

// PreparedImportChunk owns bounded Parquet buffers until Release. Its immutable
// objects are uploaded outside the writer fence, under a bounded ledger attempt.
// A writer must atomically claim that inventory to install the chunk.
type PreparedImportChunk struct {
	store            *DuckLakeStore
	key              ImportChunkKey
	tenant           string
	fingerprint      string
	high             int64
	outcome          ImportChunkOutcome
	exceptions       int64
	catalog          *directCatalog
	files            []directFile
	deletes          []directDelete
	upload           preparedImportUpload
	released         bool
	receiptIndex     *importReceiptIndex
	receiptCommitted bool
	receiptEntries   []importReceiptEntry
}

// UsesReceiptCache reports whether preparation used the exact scratch index.
func (p *PreparedImportChunk) UsesReceiptCache() bool {
	return p != nil && p.receiptIndex != nil
}

func (p *PreparedImportChunk) Release() {
	if p == nil || p.released {
		return
	}
	p.released = true
	if p.receiptIndex != nil {
		if p.key.PolicyVersion == 3 {
			if p.receiptCommitted {
				p.store.importReceipts.completeWindow(p.receiptIndex, p.high, p.catalog.importScratch.dir)
			}
		} else {
			p.store.importReceipts.complete(p.receiptIndex, p.high, p.receiptCommitted, p.receiptEntries)
		}
		p.receiptIndex, p.receiptEntries = nil, nil
	}
	p.catalog.releaseBuffers()
	p.files, p.deletes = nil, nil
}

// PrepareImportChunk pins one native snapshot. Reserve candidate IDs after
// pinning it: installation requires the same logical high water mark and
// either the pinned snapshot or a proven compaction-only advancement, so a
// newer identity version cannot be overwritten by an earlier reservation.
func (s *DuckLakeStore) PrepareImportChunk(ctx context.Context, input ImportChunkInput) (_ *PreparedImportChunk, err error) {
	scope := input.Key.Scope
	// Validation binds the logical input to its scope. This placeholder is
	// never used to authorize a write or record a fence in the proof.
	shape := ProjectWriteFence{Key: scope.Key, StreamID: scope.StreamID, Epoch: 1, AcquisitionID: "preparation"}
	ids := EventIDReservation{fence: shape, batchID: input.Key.ID(), ids: make([]int64, len(input.Candidates))}
	fingerprint, err := validateImportInput(shape, input, ids)
	if err != nil {
		return nil, err
	}
	return s.prepareImport(ctx, input, fingerprint, nil)
}

func (s *DuckLakeStore) prepareImport(ctx context.Context, input ImportChunkInput, fingerprint string, window *ImportWindowInput) (_ *PreparedImportChunk, err error) {
	scope := input.Key.Scope
	ids := EventIDReservation{ids: make([]int64, len(input.Candidates))}
	var starts []int64
	if err := s.checkDirectLiveCatalog(scope.Key); err != nil {
		return nil, err
	}
	bookkeeping, state, err := s.beginHostedCommitRead(ctx, scope)
	if err != nil {
		return nil, err
	}
	defer bookkeeping.Rollback()
	p := &PreparedImportChunk{store: s, key: input.Key, tenant: input.TenantID, fingerprint: fingerprint, high: state.High}
	defer func() {
		if err != nil {
			p.Release()
		}
	}()
	if err = auditHostedProofs(ctx, bookkeeping, scope, state.High); err != nil {
		return nil, err
	}
	prior, found, err := readHostedProof(ctx, bookkeeping, scope, input.Key.ID())
	if err != nil {
		return nil, err
	}
	if found {
		if prior.Kind != NativeCommitImport || prior.InputFingerprint != fingerprint || prior.TenantID != input.TenantID {
			return nil, ErrImportChunkConflict
		}
		// The installer always re-reads this proof under the current fence.
		return p, nil
	}
	if _, err = state.openScope(false); err != nil {
		return nil, err
	}
	if state.Tenant.Valid && state.Tenant.String != input.TenantID {
		return nil, ErrProjectWriteFenceStale
	}
	p.catalog, err = openDirectCatalog(ctx, s, scope, bookkeeping, nil)
	if err != nil {
		return nil, err
	}
	if p.catalog.tables["import_file_heads"] == nil {
		return nil, directUnsupported(directFallbackLayout, "requires import cursor table")
	}
	if _, err = s.Remote.ReadImmutableImportCheckpoint(ctx, scope, input.Key.JobID, input.Key.FileID, input.Parser); err != nil {
		return nil, err
	}
	if window != nil {
		starts, err = reservePreparedImportBlocks(ctx, s.SharedCatalog, window.Candidates)
	} else {
		err = reservePreparedImportIDs(ctx, s.SharedCatalog, ids.ids)
	}
	if err != nil {
		return nil, err
	}
	project, release, err := s.leaseHostedProjectExisting(ctx, scope.Key.ProjectID)
	if err != nil {
		return nil, err
	}
	defer release()
	tx, err := project.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var snapshot int64
	if err = tx.QueryRowContext(ctx, "SELECT id FROM ducklake_current_snapshot('lake')").Scan(&snapshot); err != nil {
		return nil, err
	}
	if snapshot != p.catalog.snapshot.id {
		return nil, ErrImportPreparationStale
	}
	if err = checkNativeProjectNotDeleted(ctx, tx); err != nil {
		return nil, err
	}
	if err = matchImportPredecessor(ctx, tx, bookkeeping, state.High, input); err != nil {
		return nil, err
	}
	var accepted []PreparedLakeProjection
	var identities *historicalBatchState
	var identityFiles []directFile
	deletions := make(directDeletions)
	if window != nil {
		p.files, deletions, err = s.reduceImportWindow(ctx, tx, p, *window, starts)
		if err != nil {
			return nil, err
		}
	} else {
		var knownIDs map[string]int64
		knownIDs, p.receiptIndex = s.importReceipts.lookup(ctx, tx, scope, state.High, input.Candidates)
		p.outcome, accepted, identities, p.exceptions, err = prepareHistoricalImport(ctx, tx, input, ids, s.liveCommitTime(), knownIDs)
		if err != nil {
			return nil, err
		}
		if p.receiptIndex != nil {
			p.receiptEntries = make([]importReceiptEntry, len(accepted))
			for i, row := range accepted {
				p.receiptEntries[i] = importReceiptEntry{key: importReceiptKey(row.projection.UUID), id: row.projection.ID}
			}
		}
	}
	// Ensure the native reader actually reduced the same pinned state.
	if err = tx.QueryRowContext(ctx, "SELECT id FROM ducklake_current_snapshot('lake')").Scan(&snapshot); err != nil {
		return nil, err
	}
	if snapshot != p.catalog.snapshot.id {
		return nil, ErrImportPreparationStale
	}
	if err = tx.Rollback(); err != nil {
		return nil, err
	}

	if input.Key.PolicyVersion == 2 {
		if err := p.catalog.enableImportScratch(s.Root); err != nil {
			return nil, err
		}
	}
	if window == nil {
		identityFiles, err = identities.stageHistoricalImport(ctx, p.catalog, deletions)
		if err != nil {
			return nil, err
		}
	}
	fileHead, err := p.catalog.stageImportFileHead(ctx, input, p.outcome, state.High+1, deletions)
	if err != nil {
		return nil, err
	}
	p.deletes, err = deletions.stage(ctx, p.catalog)
	if err != nil {
		return nil, err
	}
	if err := bookkeeping.Rollback(); err != nil {
		return nil, err
	}
	p.catalog.tx = nil
	if window != nil {
		p.files = append(p.files, fileHead)
		if len(p.files)+len(p.deletes) > maxImportWindowFiles {
			return nil, ErrImportBatchCapacity
		}
		err = s.prepareImportUpload(ctx, p)
	} else if input.Key.PolicyVersion == 2 {
		err = s.prepareImportPeriodUpload(ctx, p, append(identityFiles, fileHead), accepted)
	} else {
		p.files, err = p.catalog.stageDirectEventsLayout(ctx, accepted, true)
		if err == nil {
			p.files = append(p.files, identityFiles...)
			p.files = append(p.files, fileHead)
			err = s.prepareImportUpload(ctx, p)
		}
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

// nextval is nontransactional. A stale preparation consumes its unused blocks,
// just like a failed fenced reservation; IDs are never reused.
func reservePreparedImportIDs(ctx context.Context, db *sql.DB, ids []int64) error {
	starts, err := reservePreparedImportBlocks(ctx, db, len(ids))
	if err != nil {
		return err
	}
	for i := range ids {
		ids[i] = starts[i/int(SharedEventIDBlockSize)] + int64(i)%SharedEventIDBlockSize
	}
	return nil
}

func reservePreparedImportBlocks(ctx context.Context, db *sql.DB, count int) ([]int64, error) {
	if count == 0 {
		return nil, nil
	}
	blocks := (int64(count) + SharedEventIDBlockSize - 1) / SharedEventIDBlockSize
	rows, err := db.QueryContext(ctx, `
WITH checked AS MATERIALIZED (
 SELECT to_regclass(format('%I.%I',schemaname,sequencename)) AS sequence
 FROM pg_catalog.pg_sequences WHERE schemaname=current_schema() AND sequencename='shared_event_id_sequence'
 AND increment_by=$1 AND cache_size=1 AND NOT cycle
)
SELECT nextval(sequence) FROM checked CROSS JOIN generate_series(1::bigint,$2) ORDER BY 1`, SharedEventIDBlockSize, blocks)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	starts := make([]int64, 0, blocks)
	var prior int64
	for rows.Next() {
		var start int64
		if err := rows.Scan(&start); err != nil {
			return nil, err
		}
		if !validEventIDBlock(start) || prior != 0 && start-prior < SharedEventIDBlockSize || int64(len(starts)) == blocks {
			return nil, errNativeEventIDRange
		}
		starts = append(starts, start)
		prior = start
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if int64(len(starts)) != blocks {
		return nil, errNativeEventIDRange
	}
	return starts, nil
}

func (s *historicalBatchState) stageHistoricalImport(ctx context.Context, c *directCatalog, deletes directDeletions) ([]directFile, error) {
	return s.stageHistoricalImportWithBatches(ctx, c, deletes, false)
}

func (s *historicalBatchState) stageHistoricalImportWithBatches(ctx context.Context, c *directCatalog, deletes directDeletions, split bool) ([]directFile, error) {
	var files []directFile
	for _, change := range []struct {
		table    string
		key      string
		dirty    map[string]bool
		row      func(string) []any
		existing map[string]bool
	}{
		{"identity_profiles", "identified_id", s.profiles, func(id string) []any {
			v := s.values[id]
			return []any{id, v.ProfileVersion, string(v.Profile.Traits), v.Profile.Identified}
		}, s.existingProfiles},
		{"identity_links", "anonymous_id", s.links, func(id string) []any {
			v := s.values[id].Link
			return []any{id, v.Target, v.Version}
		}, nil},
		{"import_person_state", "distinct_id", s.persons, func(id string) []any {
			v := s.values[id].Person
			return []any{id, v.PersonID, v.PersonVersion, v.MappingVersion, v.ProfileVersion, v.Deleted, v.SourceID}
		}, s.existingPersons},
	} {
		if len(change.dirty) == 0 {
			continue
		}
		if len(change.existing) > 0 {
			// The pinned identity overlay already established whether a row
			// exists. New identities have no physical delete targets.
			matches := make(map[string]bool)
			for id := range change.dirty {
				if change.existing[id] {
					matches[id] = true
				}
			}
			if err := c.readMatching(ctx, change.table, change.key, matches, func(row directReadRow) error {
				deletes.add(row)
				return nil
			}); err != nil {
				return nil, err
			}
		}
		rows := make([][]any, 0, len(change.dirty))
		for _, id := range slices.Sorted(maps.Keys(change.dirty)) {
			rows = append(rows, change.row(id))
		}
		table := c.tables[change.table]
		if split {
			batch, err := c.stageImportParquetBatch(ctx, table, rows, nil)
			if err != nil {
				return nil, err
			}
			files = append(files, batch...)
			continue
		}
		f, err := c.stageParquetWithProperties(ctx, table, table.columns, rows, nil, false, directCompactionParquetWriterProperties(table.columns))
		if err != nil {
			return nil, err
		}
		files = append(files, f)
	}
	return files, nil
}

func (c *directCatalog) stageImportFileHead(ctx context.Context, input ImportChunkInput, outcome ImportChunkOutcome, sequence int64, deletes directDeletions) (directFile, error) {
	found := false
	err := c.readRows(ctx, "import_file_heads", []string{"file_id", "job_id"}, []string{input.Key.FileID}, func(row directReadRow) error {
		if row.Values[0] != input.Key.FileID || row.Values[1] != input.Key.JobID {
			return nil
		}
		if found || input.Previous.Generation == 0 {
			return ErrImportChunkConflict
		}
		found = true
		deletes.add(row)
		return nil
	})
	if err != nil {
		return directFile{}, err
	}
	if found != (input.Previous.Generation > 0) {
		return directFile{}, ErrImportPreparationStale
	}
	raw, err := json.Marshal(outcome.Next)
	if err != nil {
		return directFile{}, err
	}
	return c.stage(ctx, "import_file_heads", [][]any{{input.Key.JobID, input.Key.FileID, input.ManifestSHA256, input.SourceID, input.Format, sequence, string(raw)}})
}

func (s *DuckLakeStore) CommitPreparedImportChunk(ctx context.Context, session *ProjectWriteSession, fence ProjectWriteFence, p *PreparedImportChunk, checkExceptions func(context.Context, int64) error) (NativeCommitEvidence, error) {
	if p == nil || p.released || p.store != s || session == nil || session.Fence(p.key.Scope.StreamID) != fence {
		return NativeCommitEvidence{}, ErrProjectWriteFenceStale
	}
	scope := p.key.Scope
	var result NativeCommitEvidence
	validate := func(ctx context.Context, tx *sql.Tx) (hostedStreamState, *directCatalog, bool, error) {
		state, err := readHostedStream(ctx, tx, scope.Key)
		if err != nil {
			return state, nil, false, err
		}
		if state.Scope != scope {
			return state, nil, false, ErrProjectWriteFenceStale
		}
		prior, found, err := readHostedProof(ctx, tx, scope, p.key.ID())
		if err != nil {
			return state, nil, false, err
		}
		if found {
			if prior.Sequence > state.High || prior.Kind != NativeCommitImport || prior.InputFingerprint != p.fingerprint || prior.TenantID != p.tenant {
				return state, nil, false, ErrImportChunkConflict
			}
			if err := auditHostedProofs(ctx, tx, scope, state.High); err != nil {
				return state, nil, false, err
			}
			result = prior
			return state, nil, true, nil
		}
		if _, err := validateHostedIngestionWrite(ctx, tx, state, fence, p.tenant, false); err != nil {
			return state, nil, false, err
		}
		if p.catalog == nil || p.high != state.High {
			return state, nil, false, ErrImportPreparationStale
		}
		c, err := p.catalogForInstall(ctx, tx)
		return state, c, false, err
	}

	// Validate once before asking policy about the prepared exceptions.
	// The final metadata transaction repeats the check and claims the ledger
	// inventory on the backend that owns the project lock.
	var found bool
	err := session.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, _, prior, err := validate(ctx, tx)
		found = prior
		return err
	})
	if err != nil || found {
		return result, err
	}
	if p.exceptions > 0 && checkExceptions != nil {
		if err := checkExceptions(ctx, p.exceptions); err != nil {
			return NativeCommitEvidence{}, err
		}
	}
	var installed bool
	err = session.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		state, c, found, err := validate(ctx, tx)
		if err != nil || found {
			return err
		}
		if err := claimPreparedImportUpload(ctx, tx, scope, p.upload); err != nil {
			return err
		}
		sequence := state.High + 1
		outcome := p.outcome
		totals, err := readHostedTotals(ctx, tx, scope, sequence, outcome.AccountedAt, 0, outcome.Delta.Accepted)
		if err != nil {
			return err
		}
		result = NativeCommitEvidence{Kind: NativeCommitImport, Scope: scope, TenantID: p.tenant, Sequence: sequence,
			OperationID: p.key.ID(), InputFingerprint: p.fingerprint, FenceEpoch: fence.Epoch, AccountedAt: outcome.AccountedAt,
			AcceptedImport: outcome.Delta.Accepted, AcceptedExceptions: p.exceptions, Import: &outcome, Totals: totals}
		result.ProofFingerprint, err = nativeEvidenceFingerprint(result)
		if err != nil {
			return err
		}
		c.bookkeepingChange, err = encodeHostedBookkeepingChange(fence, state, &result, false)
		if err != nil {
			return err
		}
		if err := c.commitSnapshot(ctx, p.files, p.deletes); err != nil {
			return err
		}
		installed = true
		return nil
	})
	if errors.Is(err, errDirectSnapshotConflict) {
		err = fmt.Errorf("%w: %v", ErrImportPreparationStale, err)
	}
	if err != nil {
		return NativeCommitEvidence{}, err
	}
	p.receiptCommitted = installed
	s.refreshQueryOwnedAfterCommit(scope)
	return result, nil
}
