package lake

import (
	"context"
	"database/sql"
	"errors"
)

// LookupDirectHostedProjectExisting discovers the stream from its current
// catalog snapshot without opening a DuckDB project engine.
func (s *DuckLakeStore) LookupDirectHostedProjectExisting(ctx context.Context, key ProjectWriteKey) (HostedProjectScope, error) {
	if err := s.checkDirectLiveCatalog(key); err != nil {
		return HostedProjectScope{}, err
	}
	scope := HostedProjectScope{Key: key, CatalogID: SharedNativeCatalogID(key.SourceID, key.ProjectID)}
	tx, err := s.SharedCatalog.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return HostedProjectScope{}, err
	}
	defer tx.Rollback()
	if err := checkDirectLiveRegistry(ctx, tx, scope, nil); err != nil {
		return HostedProjectScope{}, err
	}
	catalog, err := openDirectCatalog(ctx, s, scope, tx, nil)
	if err != nil {
		return HostedProjectScope{}, err
	}
	err = catalog.read(ctx, "hosted_write_guard", []string{"id", "source_id", "project_id", "catalog_id", "stream_id", "state", "identity_ready"}, func(row directReadRow) error {
		v := row.Values
		if scope.StreamID != "" || v[0] != int32(1) || v[1] != key.SourceID || v[2] != key.ProjectID || v[3] != scope.CatalogID {
			return ErrProjectWriteFenceStale
		}
		stream, ok := v[4].(string)
		if !ok || stream == "" {
			return ErrProjectWriteFenceStale
		}
		if v[5] != "open" && v[5] != "sealed" {
			return errors.New("invalid hosted native stream state")
		}
		if v[6] != true {
			return errors.New("hosted identity authority is not ready")
		}
		scope.StreamID = stream
		return nil
	})
	if err != nil {
		return HostedProjectScope{}, err
	}
	if scope.StreamID == "" {
		return HostedProjectScope{}, ErrProjectWriteFenceStale
	}
	return scope, nil
}

func (s *DuckLakeStore) checkDirectLiveCatalog(key ProjectWriteKey) error {
	if s.SharedCatalog == nil || s.Remote == nil || key.SourceID != s.Config.SharedSourceID || key.ProjectID == "" {
		return ErrProjectWriteFenceStale
	}
	if s.Config.Encrypted {
		return directUnsupported(directFallbackEncrypted, "encrypted analytics storage")
	}
	return nil
}

func checkDirectLiveRegistry(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, stats *DirectLiveCycleStats) error {
	var catalogID string
	var ready, deleted bool
	if stats != nil {
		stats.AttemptedPGStatements++
	}
	err := tx.QueryRowContext(ctx, `SELECT catalog_id,ready<>0,deleted<>0 FROM pc_native_projects WHERE source_id=$1 AND project_id=$2`,
		scope.Key.SourceID, scope.Key.ProjectID).Scan(&catalogID, &ready, &deleted)
	switch {
	case err != nil:
		return err
	case deleted:
		return errSharedNativeDeleted
	case !ready:
		return ErrHostedProjectNotReady
	case catalogID != scope.CatalogID:
		return ErrProjectWriteFenceStale
	}
	return nil
}
