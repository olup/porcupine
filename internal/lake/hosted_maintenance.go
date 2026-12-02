package lake

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// MaintainHostedProject compacts an existing open hosted catalog under the caller's
// already-held coordinator session. Callers own the maintenance cadence and must
// not call Release inside it. CleanupHostedProject owns history expiry.
// One extra engine per store is allowed while cleanup is held. Its normal resource
// limits apply, and its resident project lease prevents store close until it returns.
//
// The pass runs bounded units, each one guarded native transaction: merges of at
// most about hostedMergeUnitFiles input files, then one rewrite of files with
// deleted rows. Once the pass has changed files, it stops before the next unit
// if another writer waits for the project or the pass budget is spent, and
// reports More. A live flush therefore waits for at most one unit that changes
// files. That first unit always runs, so constant ingestion cannot starve
// compaction.
func (s *DuckLakeStore) MaintainHostedProject(ctx context.Context, session *ProjectWriteSession) (stats DuckLakeMaintenanceStats, err error) {
	err = s.runHostedMaintenance(ctx, session, func(ctx context.Context, p *ProjectLake, fence ProjectWriteFence, scope HostedProjectScope) error {
		registry, ok := s.registry.(*postgresNativeRegistry)
		if !ok {
			return ErrHostedProjectNotReady
		}
		started := time.Now()
		defer func() { stats.CompactMS = float64(time.Since(started)) / float64(time.Millisecond) }()
		yield := func() (bool, error) {
			if stats.FilesProcessed == 0 {
				return false, nil
			}
			if time.Since(started) >= hostedCompactionBudget {
				return true, nil
			}
			return session.Contended(ctx)
		}
		schema := `"` + SharedNativeSchema(scope.CatalogID) + `"`
		for window := hostedMergeUnitFiles; ; {
			if stop, err := yield(); err != nil || stop {
				stats.More = err == nil
				return err
			}
			older, limited, err := registry.hostedMergeWindow(ctx, schema, window)
			if err != nil {
				return err
			}
			processed := stats.FilesProcessed
			if !limited || older.Valid {
				statement := fmt.Sprintf("CALL ducklake_merge_adjacent_files('lake',max_compacted_files=>1,max_file_size=>%d", hostedMergeFileSize)
				if limited {
					statement += ",older_than=>TIMESTAMPTZ " + LakeLiteral(older.Time.UTC().Format(time.RFC3339Nano))
				}
				if err := p.hostedMaintenanceStatement(ctx, session, fence, statement+")", false, &stats); err != nil {
					return err
				}
			}
			if stats.FilesProcessed > processed {
				window = hostedMergeUnitFiles
				continue
			}
			if !limited {
				break
			}
			// Nothing in the window could merge, for example one file per
			// partition. Widen it rather than stall behind those files.
			window *= 2
		}
		if stop, err := yield(); err != nil || stop {
			stats.More = err == nil
			return err
		}
		return p.hostedMaintenanceStatement(ctx, session, fence, "CALL ducklake_rewrite_data_files('lake',delete_threshold=>0,max_compacted_files=>1)", false, &stats)
	})
	stats.Completed = err == nil
	return stats, err
}

// runHostedMaintenance advances the session's fence and opens a private engine.
// Every native transaction rereads the PostgreSQL fence and checks it at commit.
func (s *DuckLakeStore) runHostedMaintenance(ctx context.Context, session *ProjectWriteSession, work func(context.Context, *ProjectLake, ProjectWriteFence, HostedProjectScope) error) error {
	if session == nil || s.SharedCatalog == nil || session.key.SourceID != s.Config.SharedSourceID {
		return ErrProjectWriteFenceStale
	}
	ctx, cancel := context.WithTimeout(ctx, hostedCompactionTimeout)
	defer cancel()
	return session.RunNative(ctx, func(nativeCtx context.Context) (err error) {
		if err := s.cleanup.Lock(nativeCtx); err != nil {
			return err
		}
		defer s.cleanup.Unlock()
		scope, err := s.LookupHostedProjectExisting(nativeCtx, session.key)
		if err != nil {
			return err
		}
		fence := session.Fence(scope.StreamID)
		if err := s.AdvanceWriteFence(nativeCtx, fence); err != nil {
			return err
		}
		_, release, err := s.leaseHostedProjectExisting(nativeCtx, scope.Key.ProjectID)
		if err != nil {
			return err
		}
		defer release()
		p, err := s.openProjectEngine(nativeCtx, scope.Key.ProjectID, nil, true, true)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, p.DB.Close()) }()
		return work(nativeCtx, p, fence, scope)
	})
}

func (p *ProjectLake) hostedMaintenanceStatement(ctx context.Context, session *ProjectWriteSession, fence ProjectWriteFence, statement string, forceSnapshot bool, stats *DuckLakeMaintenanceStats) error {
	return retryNativeTransaction(ctx, func() error {
		return session.RunNative(ctx, func(attemptCtx context.Context) error {
			next := *stats
			if err := p.hostedMaintenanceAttempt(attemptCtx, fence, statement, forceSnapshot, &next); err != nil {
				return err
			}
			*stats = next
			return nil
		})
	})
}

// Every changed catalog snapshot checks its PostgreSQL guard at commit. A
// native retry could refresh the analytical snapshot without rereading the
// guard. External retry revalidates the session and opens both reads again.
func (p *ProjectLake) hostedMaintenanceAttempt(ctx context.Context, fence ProjectWriteFence, statement string, forceSnapshot bool, stats *DuckLakeMaintenanceStats) error {
	if !validProjectWriteFence(fence) || !p.shared || p.projectID != fence.Key.ProjectID || p.sharedStore.Config.SharedSourceID != fence.Key.SourceID {
		return ErrProjectWriteFenceStale
	}
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var retries int
	if err := conn.QueryRowContext(ctx, `SELECT current_setting('ducklake_max_retry_count')`).Scan(&retries); err != nil {
		return err
	}
	if retries != 0 {
		return errors.New("hosted maintenance requires native commit retries disabled")
	}
	var engine, extension string
	if err := conn.QueryRowContext(ctx, `SELECT version(),extension_version FROM ducklake_settings('lake')`).Scan(&engine, &extension); err != nil {
		return err
	}
	if engine != "v2.0.0" || extension != "417a9117f5" {
		return errors.New("hosted maintenance requires the verified DuckDB v2.0.0 and DuckLake 417a9117f5 engine contract")
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var guardedSnapshot, afterSnapshot int64
	if err := tx.QueryRowContext(ctx, `SELECT id FROM ducklake_current_snapshot('lake')`).Scan(&guardedSnapshot); err != nil {
		return err
	}
	state, err := readHostedStream(ctx, p.sharedStore.SharedCatalog, fence.Key)
	if err != nil {
		return err
	}
	if err := stageHostedDuckDBFence(ctx, tx, fence, state); err != nil {
		return err
	}
	// Expiry and old-file cleanup write metadata without a new snapshot.
	// Their commit must also run the snapshot's PostgreSQL fence check.
	if forceSnapshot {
		if err := forceHostedDuckDBSnapshot(ctx, tx, fmt.Sprintf("maintenance:%d", state.Generation)); err != nil {
			return err
		}
	}
	next := *stats
	if err := runLakeMaintenanceCommand(ctx, tx, statement, &next); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM ducklake_current_snapshot('lake')`).Scan(&afterSnapshot); err != nil {
		return err
	}
	if guardedSnapshot != afterSnapshot {
		return errors.New("native maintenance changed its guarded snapshot")
	}
	if err := commitHostedDuckDB(tx); err != nil {
		return err
	}
	*stats = next
	return nil
}
