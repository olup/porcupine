package porcupine

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// The scheduler shares the durable native deadlines with the publication
// trigger. One source-wide sweep per minute handles age, retry and daily work.
func (s *Service) enqueueDueHostedCompactions(ctx context.Context, now time.Time) error {
	_, err := s.control.ExecContext(ctx, `SELECT pc_native_schedule_compaction_jobs($1,$2)`, pgx.QueryExecModeExec, s.hosted.native.Config.SharedSourceID, now.UTC())
	return err
}
