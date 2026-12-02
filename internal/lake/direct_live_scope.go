package lake

import "context"

// LookupDirectHostedProjectExisting discovers the registered stream without opening a
// DuckDB engine or fetching any Parquet files. Preparation validates its layout.
func (s *DuckLakeStore) LookupDirectHostedProjectExisting(ctx context.Context, key ProjectWriteKey) (HostedProjectScope, error) {
	if err := s.checkDirectLiveCatalog(key); err != nil {
		return HostedProjectScope{}, err
	}
	state, err := s.lookupHostedStream(ctx, key)
	if err != nil {
		return HostedProjectScope{}, err
	}
	return state.openScope(true)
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
