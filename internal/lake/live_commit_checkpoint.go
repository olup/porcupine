package lake

import (
	"context"
	"database/sql"
	"errors"
	"math"
)

func (s *DuckLakeStore) beginHostedCommitRead(ctx context.Context, scope HostedProjectScope) (*sql.Tx, hostedStreamState, error) {
	if s.SharedCatalog == nil || scope.Key.SourceID != s.Config.SharedSourceID {
		return nil, hostedStreamState{}, ErrProjectWriteFenceStale
	}
	tx, err := s.beginHostedBookkeepingRead(ctx)
	if err != nil {
		return nil, hostedStreamState{}, err
	}
	// Pin the PostgreSQL snapshot before DuckDB reads any event or import state.
	// The commit compares the generation to reject a concurrent hosted write.
	state, err := readHostedStream(ctx, tx, scope.Key)
	if err == nil && state.Scope != scope {
		err = ErrProjectWriteFenceStale
	}
	if err != nil {
		tx.Rollback()
		return nil, hostedStreamState{}, err
	}
	return tx, state, nil
}

func validateHostedIngestionWrite(ctx context.Context, tx *sql.Tx, state hostedStreamState, fence ProjectWriteFence, tenant string, checkpointed bool) (int64, error) {
	if err := state.authorize(fence, tenant, checkpointed); err != nil {
		return 0, err
	}
	if !checkpointed {
		if err := auditHostedProofs(ctx, tx, state.Scope, state.High); err != nil {
			return 0, err
		}
	}
	if state.High == math.MaxInt64 {
		return 0, errors.New("native effect sequence exhausted")
	}
	return state.High + 1, nil
}
