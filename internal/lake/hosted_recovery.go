package lake

import (
	"context"
	"database/sql"
	"errors"
)

var ErrHostedProjectNotReady = errors.New("existing hosted project is not ready for recovery")

func (s *DuckLakeStore) existingHostedRecord(ctx context.Context, project string) (nativeProjectRecord, error) {
	if s.SharedCatalog == nil {
		return nativeProjectRecord{}, ErrHostedProjectNotReady
	}
	record, err := s.registry.lookup(ctx, project)
	if err != nil {
		return nativeProjectRecord{}, err
	}
	if record.Deleted {
		return nativeProjectRecord{}, errSharedNativeDeleted
	}
	if !record.Ready {
		return nativeProjectRecord{}, ErrHostedProjectNotReady
	}
	return record, nil
}

func (s *DuckLakeStore) leaseHostedProjectExisting(ctx context.Context, project string) (*ProjectLake, func(), error) {
	return s.leaseHostedProjectExistingMode(ctx, project, leaseExistingProject)
}

func (s *DuckLakeStore) leaseHostedProjectExistingMode(ctx context.Context, project string, mode projectLeaseMode) (*ProjectLake, func(), error) {
	if project == "" || len(project) > 1000 {
		return nil, nil, ErrHostedProjectNotReady
	}
	if err := s.Mu.Lock(ctx); err != nil {
		return nil, nil, err
	}
	defer s.Mu.Unlock()
	return s.leaseProjectModeLocked(ctx, project, mode)
}

// LookupHostedProjectExisting never bootstraps a registry record, schema, or
// stream. Sealed streams remain discoverable until their catalog is removed.
func (s *DuckLakeStore) LookupHostedProjectExisting(ctx context.Context, key ProjectWriteKey) (HostedProjectScope, error) {
	return s.lookupHostedProjectScope(ctx, key, true)
}

func (s *DuckLakeStore) lookupHostedProjectScope(ctx context.Context, key ProjectWriteKey, sealedAllowed bool) (HostedProjectScope, error) {
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || key.SourceID != r.source {
		return HostedProjectScope{}, ErrProjectWriteFenceStale
	}
	if key.ProjectID == "" || len(key.ProjectID) > 1000 {
		return HostedProjectScope{}, ErrHostedProjectNotReady
	}
	stream, err := s.lookupHostedStream(ctx, key)
	if err != nil {
		return HostedProjectScope{}, err
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	scope, err := stream.openScope(sealedAllowed)
	if err != nil {
		return HostedProjectScope{}, err
	}
	var exists bool
	if err := r.db.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, SharedNativeSchema(scope.CatalogID)+".ducklake_snapshot").Scan(&exists); err != nil {
		return HostedProjectScope{}, err
	}
	if !exists {
		return HostedProjectScope{}, ErrHostedProjectNotReady
	}
	return scope, nil
}

// HostedProjectCatalogAbsent verifies that neither a registry row nor the
// deterministic metadata schema exists. Call with the project coordinator held
// and initialization drained. A failed lookup inside a catalog is not absence.
func (s *DuckLakeStore) HostedProjectCatalogAbsent(ctx context.Context, key ProjectWriteKey) (bool, error) {
	if s.SharedCatalog == nil || key.SourceID != s.Config.SharedSourceID || key.ProjectID == "" {
		return false, ErrProjectWriteFenceStale
	}
	if _, err := s.SourceID(ctx); err != nil {
		return false, err
	}
	var absent bool
	err := s.SharedCatalog.QueryRowContext(ctx, `SELECT NOT EXISTS (
SELECT 1 FROM pc_native_projects WHERE source_id=$1 AND project_id=$2)
AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$3)`,
		key.SourceID, key.ProjectID, SharedNativeSchema(SharedNativeCatalogID(key.SourceID, key.ProjectID))).Scan(&absent)
	return absent, err
}

// AdvanceRecoveryFence also accepts a sealed stream. It cannot reopen one or
// authorize event mutations. Call under the already acquired project session.
func (s *DuckLakeStore) AdvanceRecoveryFence(ctx context.Context, fence ProjectWriteFence) error {
	return s.advanceWriteFence(ctx, fence, true)
}

type HostedProjectSeal struct {
	Scope                              HostedProjectScope
	FinalSequence, AcknowledgedThrough int64
}

// SealHostedProject waits for writers on the resident engine and cuts the
// stream under the same PostgreSQL row lock as native commits. A retry retains
// the same cut even when a previous owner still has native work in flight.
func (s *DuckLakeStore) SealHostedProject(ctx context.Context, fence ProjectWriteFence) (HostedProjectSeal, error) {
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || !validProjectWriteFence(fence) || fence.Key.SourceID != r.source {
		return HostedProjectSeal{}, ErrProjectWriteFenceStale
	}
	release, err := s.lockResidentHostedWriter(ctx, fence.Key.ProjectID)
	if err != nil {
		return HostedProjectSeal{}, err
	}
	defer release()
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return HostedProjectSeal{}, err
	}
	defer tx.Rollback()
	scope := HostedProjectScope{Key: fence.Key, CatalogID: SharedNativeCatalogID(fence.Key.SourceID, fence.Key.ProjectID), StreamID: fence.StreamID}
	result := HostedProjectSeal{Scope: scope}
	var high int64
	err = tx.QueryRowContext(ctx, `UPDATE pc_native_hosted_streams h
SET generation=h.generation+1,state='sealed',sealed_effect_seq=coalesce(h.sealed_effect_seq,h.next_effect_seq)
WHERE `+ownedHostedStream+`
RETURNING h.sealed_effect_seq,h.next_effect_seq,h.ack_effect_seq`, scope.Key.SourceID, scope.Key.ProjectID,
		scope.CatalogID, scope.StreamID, fence.Epoch, fence.AcquisitionID).Scan(&result.FinalSequence, &high, &result.AcknowledgedThrough)
	if errors.Is(err, sql.ErrNoRows) {
		return HostedProjectSeal{}, ErrProjectWriteFenceStale
	}
	if err != nil {
		return HostedProjectSeal{}, err
	}
	if result.FinalSequence != high || result.AcknowledgedThrough < 0 || result.AcknowledgedThrough > high {
		return HostedProjectSeal{}, ErrNativeEvidenceGap
	}
	if err := auditHostedProofs(ctx, tx, scope, high); err != nil {
		return HostedProjectSeal{}, err
	}
	finishQueryCommit := s.queryMirror.beginCommit(scope)
	err = tx.Commit()
	s.invalidateHostedQuery(context.WithoutCancel(ctx), fence.Key.ProjectID)
	// The eligible catalog was discarded even if the seal response is uncertain.
	finishQueryCommit(nil, true)
	if err != nil {
		return HostedProjectSeal{}, err
	}
	return result, nil
}

func (s *DuckLakeStore) lockResidentHostedWriter(ctx context.Context, project string) (func(), error) {
	if err := s.Mu.Lock(ctx); err != nil {
		return nil, err
	}
	if s.closed {
		s.Mu.Unlock()
		return nil, errors.New("DuckLake is closed")
	}
	p := s.Projects[project]
	if p == nil {
		s.Mu.Unlock()
		return func() {}, nil
	}
	release, err := s.leaseResidentProjectLocked(p)
	s.Mu.Unlock()
	if err != nil {
		return nil, err
	}
	if err := p.write.Lock(ctx); err != nil {
		release()
		return nil, err
	}
	return func() {
		p.write.Unlock()
		release()
	}, nil
}

// AcknowledgeNativeEffects records confirmed external publication coverage only.
// It retains all proofs and tombstones. The caller must first commit its output,
// usage and checkpoint transaction; ACK is not permission to prune or drop.
func (s *DuckLakeStore) AcknowledgeNativeEffects(ctx context.Context, fence ProjectWriteFence, scope HostedProjectScope, through int64) error {
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || !validProjectWriteFence(fence) || scope.Key != fence.Key || scope.StreamID != fence.StreamID || scope.Key.SourceID != r.source || through < 0 {
		return ErrProjectWriteFenceStale
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var high, ack int64
	// Clamp the provisional update to the stream bounds. The row stays locked
	// through the history audit, and a future acknowledgement rolls it back.
	err = tx.QueryRowContext(ctx, `UPDATE pc_native_hosted_streams h
SET generation=h.generation+1,ack_effect_seq=greatest(h.ack_effect_seq,least($7,h.next_effect_seq))
WHERE `+ownedHostedStream+`
RETURNING h.next_effect_seq,h.ack_effect_seq`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID,
		fence.Epoch, fence.AcquisitionID, through).Scan(&high, &ack)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrProjectWriteFenceStale
	}
	if err != nil {
		return err
	}
	if through > high || ack < 0 || ack > high {
		return ErrNativeEvidenceGap
	}
	if err := auditHostedProofs(ctx, tx, scope, high); err != nil {
		return err
	}
	return tx.Commit()
}

var ErrHostedNativeGuardRequired = errors.New("hosted native operation requires the common fenced lifecycle and durable outcome protocol")

func rejectHostedLegacyOperation(ctx context.Context, query interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) error {
	var hosted bool
	if err := query.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM duckdb_tables() WHERE database_name='lake' AND schema_name='main' AND table_name='hosted_write_guard')`).Scan(&hosted); err != nil {
		return err
	}
	if hosted {
		return ErrHostedNativeGuardRequired
	}
	return nil
}
