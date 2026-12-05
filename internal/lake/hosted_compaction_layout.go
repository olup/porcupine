package lake

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// HostedCompactionLayout is an offline experiment layout for the existing
// native compaction path. It does not change scheduled maintenance defaults.
type HostedCompactionLayout struct {
	TargetMiB    int
	Sort         string
	RowGroupRows int
}

func (l HostedCompactionLayout) validate() error {
	switch l.TargetMiB {
	case 32, 128, 512:
	default:
		return errors.New("layout target must be 32, 128 or 512 MiB")
	}
	switch l.Sort {
	case "time", "event-time":
	default:
		return errors.New("layout sort must be time or event-time")
	}
	if l.RowGroupRows < 0 || l.RowGroupRows > 1_048_576 {
		return errors.New("layout row group rows must be zero (native default) or at most 1048576")
	}
	return nil
}

func (l HostedCompactionLayout) sortStatement() string {
	if l.Sort == "event-time" {
		return "ALTER TABLE lake.current_events SET SORTED BY (event, event_time)"
	}
	return "ALTER TABLE lake.current_events SET SORTED BY (event_time)"
}

func layoutMergeStatement(maxBytes int64) string {
	return fmt.Sprintf("CALL ducklake_merge_adjacent_files('lake','current_events',max_compacted_files=>1,max_file_size=>%d)", maxBytes)
}

// MaintainHostedProjectLayout runs a bounded native maintenance pass on just
// current_events in a stopped-worker benchmark fixture. The caller must own
// the project write session and start each layout from the same restored seed.
// On the first pass it records the experiment-local table options/sort order;
// subsequent passes reuse those table options and sort order. Restore the
// baseline before restarting normal ingest. An idle pass reports no processed files; a
// non-idle pass can report More when the normal maintenance budget expires.
func (s *DuckLakeStore) MaintainHostedProjectLayout(ctx context.Context, session *ProjectWriteSession, layout HostedCompactionLayout, configure bool) (stats DuckLakeMaintenanceStats, err error) {
	if err := layout.validate(); err != nil {
		return stats, err
	}
	if !s.Config.Hosted {
		return stats, errors.New("layout compaction requires hosted maintenance")
	}
	// The stopped-worker experiment has no waiting live writer. A 30 s
	// online unit deadline prevented larger layouts from reaching steady state.
	err = s.runHostedMaintenanceBounded(ctx, session, 5*time.Minute, func(ctx context.Context, fence ProjectWriteFence, scope HostedProjectScope, open func() (*ProjectLake, error)) error {
		p, err := open()
		if err != nil {
			return err
		}
		if configure {
			// A sort metadata change uses the same guarded snapshot path as
			// other native maintenance. Options are persisted only in this
			// disposable project catalog, not in worker configuration.
			if err := p.hostedMaintenanceStatement(ctx, session, fence, layout.sortStatement(), true, &stats); err != nil {
				return fmt.Errorf("configure layout sort: %w", err)
			}
			// The private maintenance engine has already locked its DuckDB
			// configuration. Set the target on this table in the catalog
			// instead of changing the connection's configuration.
			statement := fmt.Sprintf("CALL ducklake_set_option('lake','target_file_size','%dMiB',table_name=>'current_events')", layout.TargetMiB)
			if err := p.hostedMaintenanceStatement(ctx, session, fence, statement, true, &stats); err != nil {
				return fmt.Errorf("configure layout target: %w", err)
			}
			if layout.RowGroupRows > 0 {
				statement := fmt.Sprintf("CALL ducklake_set_option('lake','parquet_row_group_size','%d',table_name=>'current_events')", layout.RowGroupRows)
				if err := p.hostedMaintenanceStatement(ctx, session, fence, statement, true, &stats); err != nil {
					return fmt.Errorf("configure layout row groups: %w", err)
				}
			}
		}
		started := time.Now()
		defer func() { stats.CompactMS = float64(time.Since(started)) / float64(time.Millisecond) }()
		target := int64(layout.TargetMiB) << 20
		filters := []int64{target, target * 3 / 4, target / 2, target / 4}
		for filter := 0; filter < len(filters); {
			processed, created := stats.FilesProcessed, stats.FilesCreated
			if err := p.hostedMaintenanceStatement(ctx, session, fence, layoutMergeStatement(filters[filter]), false, &stats); err != nil {
				return fmt.Errorf("merge layout files: %w", err)
			}
			if processed == stats.FilesProcessed {
				// DuckLake counts singleton candidate bins against its
				// one-group limit. Narrow the input-size filter to skip a
				// near-target singleton before treating the pass as idle.
				filter++
				continue
			}
			if stats.FilesCreated-created >= stats.FilesProcessed-processed {
				return errors.New("layout merge did not reduce the active file count")
			}
			filter = 0
			contended, err := session.Contended(ctx)
			if err != nil {
				return err
			}
			if contended || time.Since(started) >= hostedCompactionBudget {
				stats.More = true
				return nil
			}
		}
		return nil
	})
	stats.Completed = err == nil
	return stats, err
}
