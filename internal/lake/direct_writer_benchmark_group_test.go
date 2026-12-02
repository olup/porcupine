//go:build darwin && direct_writer_benchmark

package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"
)

func directBenchmarkGrouped(ctx context.Context, store *DuckLakeStore, coordinator *PostgresProjectCoordinator, batches []LiveCommitBatch, projects []directBenchmarkProject, checkpoints []NativeEffectCheckpoint, hostedLimits bool) (err error) {
	if hostedLimits {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
	}
	keys := make([]ProjectWriteKey, len(batches))
	for i, batch := range batches {
		keys[i] = batch.Scope.Key
	}
	group, err := coordinator.TryAcquireGroup(ctx, keys)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, group.Release()) }()
	if hostedLimits {
		lookups, lookupCtx := errgroup.WithContext(ctx)
		lookups.SetLimit(4)
		for _, batch := range batches {
			lookups.Go(func() error { return directBenchmarkLookup(lookupCtx, store, batch.Scope) })
		}
		if err := lookups.Wait(); err != nil {
			return err
		}
	}
	members := make([]DirectLiveMember, len(batches))
	for i, batch := range batches {
		session := group.Session(batch.Scope.Key)
		if session == nil {
			return fmt.Errorf("benchmark project %q is busy", batch.Scope.Key.ProjectID)
		}
		if !hostedLimits {
			if err := directBenchmarkLookup(ctx, store, batch.Scope); err != nil {
				return err
			}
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
	outcomes, stats := store.CommitDirectLiveGroup(ctx, group, members)
	if len(outcomes) != len(batches) {
		return fmt.Errorf("direct group returned %d results for %d projects", len(outcomes), len(batches))
	}
	for i, outcome := range outcomes {
		if outcome.Err != nil {
			return fmt.Errorf("direct %s: %w (prepare %s, upload %s, catalog commit %s)", batches[i].Scope.Key.ProjectID, outcome.Err, stats.PrepareDuration, stats.UploadDuration, stats.CommitDuration)
		}
		checkpoints[i], err = directBenchmarkCheckpoint(batches[i], projects[i].Checkpoint, outcome.Result)
		if err != nil {
			return err
		}
	}
	return nil
}

func directBenchmarkLookup(ctx context.Context, store *DuckLakeStore, expected HostedProjectScope) error {
	scope, err := store.LookupDirectHostedProjectExisting(ctx, expected.Key)
	if err != nil {
		return err
	}
	if scope != expected {
		return ErrProjectWriteFenceStale
	}
	return nil
}
