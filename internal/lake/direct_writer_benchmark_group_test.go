//go:build darwin && direct_writer_benchmark

package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

func directBenchmarkGrouped(ctx context.Context, store *DuckLakeStore, coordinator *PostgresProjectCoordinator, batches []LiveCommitBatch, projects []directBenchmarkProject, checkpoints []NativeEffectCheckpoint) (err error) {
	keys := make([]ProjectWriteKey, len(batches))
	for i, batch := range batches {
		keys[i] = batch.Scope.Key
	}
	group, err := coordinator.TryAcquireGroup(ctx, keys)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, group.Release()) }()
	members := make([]DirectLiveMember, len(batches))
	for i, batch := range batches {
		session := group.Session(batch.Scope.Key)
		if session == nil {
			return fmt.Errorf("benchmark project %q is busy", batch.Scope.Key.ProjectID)
		}
		scope, err := store.LookupDirectHostedProjectExisting(ctx, batch.Scope.Key)
		if err != nil {
			return err
		}
		if scope != batch.Scope {
			return ErrProjectWriteFenceStale
		}
		reservation, err := session.ReserveEventIDs(ctx, batch.Scope.StreamID, batch.ID, len(batch.Inputs))
		if err != nil {
			return err
		}
		members[i] = DirectLiveMember{
			Session: session, Batch: batch, Reservation: reservation, Checkpoint: projects[i].Checkpoint,
			Stager:    directBenchmarkStager{objects: store.Remote, attempt: session.Fence(batch.Scope.StreamID).AcquisitionID},
			Authorize: func(context.Context, *sql.Tx) error { return nil },
		}
	}
	outcomes, _ := store.CommitDirectLiveGroup(ctx, group, members)
	if len(outcomes) != len(batches) {
		return fmt.Errorf("direct group returned %d results for %d projects", len(outcomes), len(batches))
	}
	for i, outcome := range outcomes {
		if outcome.Err != nil {
			return fmt.Errorf("direct %s: %w", batches[i].Scope.Key.ProjectID, outcome.Err)
		}
		checkpoints[i], err = directBenchmarkCheckpoint(batches[i], projects[i].Checkpoint, outcome.Result)
		if err != nil {
			return err
		}
	}
	return nil
}
