package lake

import (
	"context"
	"errors"
	"time"
)

func (s *DuckLakeStore) inventorySealedDirectUploads(ctx context.Context, r *postgresNativeRegistry, scope HostedProjectScope) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT object_key,state,witnessed_at,attempt_id,object_prefix FROM pc_native_direct_uploads
WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4 AND retired`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []directUploadCandidate
	for rows.Next() {
		var c directUploadCandidate
		if err := rows.Scan(&c.key, &c.state, &c.witness, &c.attempt, &c.prefix); err != nil {
			return nil, err
		}
		candidates = append(candidates, c)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(candidates))
	for _, c := range candidates {
		if c.prefix {
			if err := s.validateDirectUploadCleanupPrefix(scope, c.key, c.attempt); err != nil {
				return nil, err
			}
			discovered, err := s.Remote.directUploadPrefixKeys(ctx, c.key)
			if err != nil {
				return nil, err
			}
			keys = append(keys, discovered...)
			continue
		}
		if err := s.validateDirectUploadCleanupKey(scope, c.key); err != nil {
			return nil, err
		}
		if c.state == "started" && !c.witness.Valid {
			settled, err := s.Remote.directUploadAppeared(ctx, c.key)
			if err != nil {
				return nil, err
			}
			// Sealing prevents new authorizations. Keep an unresolved key in
			// the tombstone ledger even if it appears after this inventory.
			if settled {
				if _, err := r.db.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET state='uploaded'
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND object_key=$4 AND retired AND state='started'`,
					scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, c.key); err != nil {
					return nil, err
				}
			}
		}
		keys = append(keys, c.key)
	}
	return keys, nil
}

// CleanupHostedRetiredDirectUploads observes interrupted PUTs after project
// deletion. The native registry tombstone and deletion authorization survive
// the atomic schema drop. Previously unknown objects still need a witnessed
// restore floor (unless explicitly disabled) and grace before an exact-version deletion. A full batch
// signals that additional work may be available at the next maintenance tick.
func (s *DuckLakeStore) CleanupHostedRetiredDirectUploads(ctx context.Context, now, floor time.Time) (bool, error) {
	_, fileBefore, err := HostedCleanupHorizon(s.Config, now, floor)
	if err != nil {
		return false, err
	}
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || s.Remote == nil || !s.Config.Hosted {
		return false, ErrHostedProjectNotReady
	}
	ctx, cancel := context.WithTimeout(ctx, hostedCompactionTimeout)
	defer cancel()
	candidates, err := r.claimRetiredDirectUploads(ctx, now, fileBefore)
	if err != nil {
		return false, err
	}
	for _, candidate := range candidates {
		scope := candidate.scope
		if scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || s.Remote.sourceID != scope.Key.SourceID {
			return false, ErrProjectWriteFenceStale
		}
		validate := s.validateDirectUploadCleanupKey(scope, candidate.key)
		if candidate.prefix {
			validate = s.validateDirectUploadCleanupPrefix(scope, candidate.key, candidate.attempt)
		}
		if err := validate; err != nil {
			return false, err
		}
		if _, err := s.reconcileDirectUpload(ctx, r, scope, candidate.directUploadCandidate, now); err != nil {
			return false, err
		}
	}
	return len(candidates) == directUploadSweepSize, nil
}

type retiredDirectUpload struct {
	scope HostedProjectScope
	directUploadCandidate
}

func (r *postgresNativeRegistry) claimRetiredDirectUploads(ctx context.Context, now, fileBefore time.Time) ([]retiredDirectUpload, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	rows, err := r.db.QueryContext(ctx, `WITH eligible AS (
 SELECT u.project_id,u.object_key FROM pc_native_direct_uploads u
 JOIN pc_native_projects p USING(source_id,project_id)
 JOIN pc_native_hosted_deletion d USING(source_id,project_id)
 WHERE u.source_id=$1 AND p.deleted=1 AND p.catalog_id=u.catalog_id AND d.stream_id=u.stream_id
 AND u.retired AND u.state='started' AND u.next_check_at<=$2 AND (u.witnessed_at IS NULL OR u.witnessed_at<$3)
 ORDER BY u.next_check_at,u.project_id,u.object_key LIMIT $4
 FOR UPDATE OF u SKIP LOCKED
)
UPDATE pc_native_direct_uploads u SET next_check_at=clock_timestamp()+INTERVAL '1 minute' FROM eligible
WHERE u.source_id=$1 AND u.project_id=eligible.project_id AND u.object_key=eligible.object_key
RETURNING u.project_id,u.catalog_id,u.stream_id,u.object_key,u.state,u.witnessed_at,u.attempt_id,u.object_prefix`,
		r.source, now, fileBefore, directUploadSweepSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []retiredDirectUpload
	for rows.Next() {
		c := retiredDirectUpload{scope: HostedProjectScope{Key: ProjectWriteKey{SourceID: r.source}}}
		if err := rows.Scan(&c.scope.Key.ProjectID, &c.scope.CatalogID, &c.scope.StreamID, &c.key, &c.state, &c.witness, &c.attempt, &c.prefix); err != nil {
			return nil, err
		}
		candidates = append(candidates, c)
	}
	return candidates, rows.Err()
}
