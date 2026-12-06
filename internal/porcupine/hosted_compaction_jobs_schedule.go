package porcupine

import (
	"context"
	"time"
)

// The source-wide 20-second scheduler is the only producer of compaction jobs.
// Publication maintains the same durable deadlines as before jobs existed.
func (s *Service) enqueueDueHostedCompactions(ctx context.Context, now time.Time) error {
	return s.hosted.native.ScheduleHostedCompactionJobs(ctx, now)
}
