package lake

import "context"

func validProjectWriteFence(fence ProjectWriteFence) bool {
	return fence.Key.SourceID != "" && fence.Key.ProjectID != "" && fence.StreamID != "" && fence.Epoch > 0 && fence.AcquisitionID != ""
}

// AdvanceWriteFence commits ownership before long native work begins. A delayed
// owner cannot lower an epoch. Equality is accepted only for the same acquisition
// nonce, allowing a retry after a lost response without reusing another owner.
func (s *DuckLakeStore) AdvanceWriteFence(ctx context.Context, fence ProjectWriteFence) error {
	return s.advanceWriteFence(ctx, fence, false)
}

func (s *DuckLakeStore) advanceWriteFence(ctx context.Context, fence ProjectWriteFence, sealedAllowed bool) error {
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || !validProjectWriteFence(fence) || fence.Key.SourceID != r.source {
		return ErrProjectWriteFenceStale
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	result, err := r.db.ExecContext(ctx, `UPDATE pc_native_hosted_streams h
SET fence_epoch=$5,fence_nonce=$6,generation=h.generation+1
WHERE `+readyHostedStream+`
AND `+nativeHostedCatalogPresent+`
AND (h.state='open' OR ($7 AND h.state='sealed'))
AND (h.fence_epoch<$5 OR (h.fence_epoch=$5 AND h.fence_nonce=$6))`,
		fence.Key.SourceID, fence.Key.ProjectID, SharedNativeCatalogID(fence.Key.SourceID, fence.Key.ProjectID),
		fence.StreamID, fence.Epoch, fence.AcquisitionID, sealedAllowed)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count != 1 {
		return ErrProjectWriteFenceStale
	}
	return err
}

const readyHostedStream = `h.source_id=$1 AND h.project_id=$2 AND h.catalog_id=$3 AND h.stream_id=$4 AND h.identity_ready
AND EXISTS (SELECT 1 FROM pc_native_projects p WHERE p.source_id=h.source_id AND p.project_id=h.project_id
 AND p.catalog_id=h.catalog_id AND p.ready=1 AND p.deleted=0)`

const nativeHostedCatalogPresent = `to_regclass('pc_lake_' || replace(h.catalog_id,'-','') || '.ducklake_snapshot') IS NOT NULL`

const ownedHostedStream = readyHostedStream + ` AND ` + nativeHostedCatalogPresent + ` AND h.fence_epoch=$5 AND h.fence_nonce=$6 AND h.state IN ('open','sealed')`
