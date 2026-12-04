package porcupine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/lake"
)

const hostedLiveCycleLog = "hosted live flush cycle"

type hostedLiveTraceProject struct {
	Project        string `json:"project_id"`
	Batch          string `json:"batch_id"`
	BatchEvents    int    `json:"batch_events"`
	BatchBytes     int64  `json:"batch_bytes"`
	BufferedEvents int    `json:"buffered_events"`
	BufferedBytes  int64  `json:"buffered_bytes"`
	Outcome        string `json:"outcome"`
	lake.DirectLiveMemberTiming
}

type hostedLiveTrace struct {
	boarding                    *acceptance.FlushBoarding
	projects                    []hostedLiveTraceProject
	preflight, publish, cleanup time.Duration
}

func newHostedLiveTrace(ctx context.Context, batches []acceptance.FlushBatch) *hostedLiveTrace {
	boarding := acceptance.LiveFlushBoarding(ctx)
	if boarding == nil {
		return nil
	}
	trace := &hostedLiveTrace{boarding: boarding, projects: make([]hostedLiveTraceProject, len(batches))}
	for i, batch := range batches {
		state := boarding.Projects[batch.ProjectID]
		trace.projects[i] = hostedLiveTraceProject{
			Project: batch.ProjectID, Batch: batch.ID, BatchEvents: len(batch.Events), BatchBytes: state.BatchBytes,
			BufferedEvents: state.Events, BufferedBytes: state.Bytes,
		}
	}
	return trace
}

func (t *hostedLiveTrace) log(ctx context.Context, writer string, started time.Time, stats lake.DirectLiveCycleStats, results []error, fallbacks []string) {
	for i := range t.projects {
		switch {
		case len(fallbacks) > 0 && fallbacks[i] != "":
			t.projects[i].Outcome = "fallback"
		case results[i] == nil:
			t.projects[i].Outcome = "success"
		case errors.Is(results[i], acceptance.ErrFlushDeferred):
			t.projects[i].Outcome = "deferred"
		default:
			t.projects[i].Outcome = "failed"
		}
	}
	slog.LogAttrs(ctx, slog.LevelInfo, hostedLiveCycleLog,
		slog.String("writer", writer),
		slog.Time("boarded_at", t.boarding.At), slog.Time("started_at", started),
		slog.Int("worker_events", t.boarding.WorkerEvents), slog.Int64("worker_bytes", t.boarding.WorkerBytes),
		slog.Int64("cycle_ns", time.Since(started).Nanoseconds()),
		slog.Int64("preflight_ns", t.preflight.Nanoseconds()),
		slog.Int64("prepare_ns", stats.PrepareDuration.Nanoseconds()),
		slog.Int64("stage_effects_ns", stats.StageDuration.Nanoseconds()),
		slog.Int64("upload_ns", stats.UploadDuration.Nanoseconds()),
		slog.Int64("commit_ns", stats.CommitDuration.Nanoseconds()),
		slog.Int64("publish_ns", t.publish.Nanoseconds()),
		slog.Int64("cleanup_ns", t.cleanup.Nanoseconds()),
		slog.Any("projects", t.projects),
	)
}
