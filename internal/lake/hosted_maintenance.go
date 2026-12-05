package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const hostedRewriteDeletes = "CALL ducklake_rewrite_data_files('lake',delete_threshold=>0,max_compacted_files=>1)"

// MaintainHostedProject compacts an existing open hosted catalog under the caller's
// already-held coordinator session. Callers own the maintenance cadence and must
// not call Release inside it. CleanupHostedProject owns history expiry.
// The store limits maintenance to one private engine at a time.
//
// The pass runs bounded units, each one guarded native transaction: merges of at
// most about hostedMergeUnitFiles input files, then one rewrite of files with
// deleted rows. Once the pass has changed files, it stops before the next unit
// if another writer waits for the project or the pass budget is spent, and
// reports More. A live flush therefore waits for at most one unit that changes
// files. That first unit always runs, so constant ingestion cannot starve
// compaction.
func (s *DuckLakeStore) MaintainHostedProject(ctx context.Context, session *ProjectWriteSession) (stats DuckLakeMaintenanceStats, err error) {
	err = s.runHostedMaintenance(ctx, session, func(ctx context.Context, fence ProjectWriteFence, scope HostedProjectScope, open func() (*ProjectLake, error)) error {
		registry, ok := s.registry.(*postgresNativeRegistry)
		if !ok {
			return ErrHostedProjectNotReady
		}
		rewrite, merge, err := registry.hostedMaintenanceCandidates(ctx, scope, fence, true)
		if err != nil || (!rewrite && !merge) {
			return err
		}
		p, err := open()
		if err != nil {
			return err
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
		for window := hostedMergeUnitFiles; merge; {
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
		if !rewrite {
			return nil
		}
		if stop, err := yield(); err != nil || stop {
			stats.More = err == nil
			return err
		}
		return p.hostedMaintenanceStatement(ctx, session, fence, hostedRewriteDeletes, false, &stats)
	})
	stats.Completed = err == nil
	return stats, err
}

// runHostedMaintenance advances the session's fence before reading candidates.
// Work opens a private engine only when it needs a DuckLake command. Every native
// transaction rereads the PostgreSQL fence and checks it at commit.
func (s *DuckLakeStore) runHostedMaintenance(ctx context.Context, session *ProjectWriteSession, work func(context.Context, ProjectWriteFence, HostedProjectScope, func() (*ProjectLake, error)) error) error {
	return s.runHostedMaintenanceBounded(ctx, session, hostedCompactionTimeout, work)
}

func (s *DuckLakeStore) runHostedMaintenanceBounded(ctx context.Context, session *ProjectWriteSession, timeout time.Duration, work func(context.Context, ProjectWriteFence, HostedProjectScope, func() (*ProjectLake, error)) error) error {
	if session == nil || s.SharedCatalog == nil || session.key.SourceID != s.Config.SharedSourceID {
		return ErrProjectWriteFenceStale
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return session.RunNative(ctx, func(nativeCtx context.Context) (err error) {
		if err := s.cleanup.Lock(nativeCtx); err != nil {
			return err
		}
		defer s.cleanup.Unlock()
		if err := s.Mu.Lock(nativeCtx); err != nil {
			return err
		}
		_, err = s.sourceIDLocked(nativeCtx)
		if err == nil {
			s.maintaining = session.key.ProjectID
		}
		s.Mu.Unlock()
		if err != nil {
			return err
		}
		defer func() {
			_ = s.Mu.Lock(context.Background())
			s.maintaining = ""
			s.Mu.Unlock()
		}()
		scope, err := s.LookupHostedProjectExisting(nativeCtx, session.key)
		if err != nil {
			return err
		}
		fence := session.Fence(scope.StreamID)
		if err := s.AdvanceWriteFence(nativeCtx, fence); err != nil {
			return err
		}
		var p *ProjectLake
		defer func() {
			if p != nil {
				err = errors.Join(err, p.DB.Close())
				_ = s.Mu.Lock(context.Background())
				s.privateEngines--
				s.Mu.Unlock()
			}
		}()
		open := func() (*ProjectLake, error) {
			if p != nil {
				return p, nil
			}
			// The coordinator and maintenance marker protect the project. Leasing
			// an unused resident engine would reserve a second full engine budget.
			if err := s.Mu.Lock(nativeCtx); err != nil {
				return nil, err
			}
			err = s.reserveHostedEngineLocked(nil, true)
			if err == nil {
				s.privateEngines++
			}
			s.Mu.Unlock()
			if err != nil {
				return nil, err
			}
			p, err = s.openProjectEngine(nativeCtx, scope.Key.ProjectID, nil, true, true)
			if err != nil {
				_ = s.Mu.Lock(context.Background())
				s.privateEngines--
				s.Mu.Unlock()
				return nil, err
			}
			return p, nil
		}
		if err := work(nativeCtx, fence, scope, open); err != nil {
			return err
		}
		return nativeCtx.Err()
	})
}

// DuckLake 1.1 needs an active delete file or inlined file deletions to rewrite,
// and at least two active files below its merge size limit in one table.
// These are necessary conditions. DuckLake checks the remaining eligibility.
func (r *postgresNativeRegistry) hostedMaintenanceCandidates(ctx context.Context, scope HostedProjectScope, fence ProjectWriteFence, checkMerge bool) (rewrite, merge bool, err error) {
	bounded, cancel := r.metadataContext(ctx)
	defer cancel()
	schema := SharedNativeSchema(scope.CatalogID)
	var known bool
	err = r.db.QueryRowContext(bounded, strings.ReplaceAll(`
SELECT coalesce((SELECT count(*)=1 AND bool_and(value='1.1') FROM meta.ducklake_metadata
                 WHERE scope IS NULL AND key='version'),false),
       EXISTS (SELECT 1 FROM meta.ducklake_delete_file WHERE end_snapshot IS NULL)
       OR EXISTS (SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                  WHERE n.nspname=$8 AND starts_with(c.relname,'ducklake_inlined_delete_')),
       $7 AND EXISTS (
           SELECT 1 FROM meta.ducklake_data_file WHERE end_snapshot IS NULL AND file_size_bytes<$9
           GROUP BY table_id HAVING count(*)>=2)
FROM pc_native_hosted_streams h WHERE `+ownedHostedStream+` AND h.state='open'`, "meta.", `"`+schema+`".`),
		directCatalogArgs([]any{scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID,
			fence.Epoch, fence.AcquisitionID, checkMerge, schema, hostedMergeFileSize})...).Scan(&known, &rewrite, &merge)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, ErrProjectWriteFenceStale
	}
	if ctx.Err() != nil {
		return false, false, ctx.Err()
	}
	if err != nil || !known {
		// Metadata we cannot interpret does not prove that the pass is idle.
		return true, checkMerge, nil
	}
	return rewrite, merge, nil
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
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Check the engine contract on the same attached catalog transaction as
	// the snapshot read. A separate autocommit read can borrow and reset an
	// additional PostgreSQL session for each maintenance unit.
	var guardedSnapshot, afterSnapshot int64
	var retries int
	var engine, extension string
	if err := tx.QueryRowContext(ctx, `SELECT current_setting('ducklake_max_retry_count'), version(), settings.extension_version, head.id
FROM ducklake_settings('lake') settings CROSS JOIN ducklake_current_snapshot('lake') head`).
		Scan(&retries, &engine, &extension, &guardedSnapshot); err != nil {
		return err
	}
	if retries != 0 {
		return errors.New("hosted maintenance requires native commit retries disabled")
	}
	if engine != "v2.0.0" || extension != "417a9117f5" {
		return errors.New("hosted maintenance requires the verified DuckDB v2.0.0 and DuckLake 417a9117f5 engine contract")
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
	if forceSnapshot || next.FilesProcessed != stats.FilesProcessed || next.FilesCreated != stats.FilesCreated {
		p.sharedStore.refreshQueryOwnedAfterCommit(state.Scope)
	}
	*stats = next
	return nil
}
