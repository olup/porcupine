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
	batches                     []acceptance.FlushBatch
	projects                    []hostedLiveTraceProject
	existing                    []int
	preflight, publish, cleanup time.Duration
	postgres                    lake.DirectLiveTrainTiming
}

func newHostedLiveTrace(ctx context.Context, batches []acceptance.FlushBatch) *hostedLiveTrace {
	boarding := acceptance.LiveFlushBoarding(ctx)
	if boarding == nil {
		return nil
	}
	trace := &hostedLiveTrace{boarding: boarding, batches: batches, projects: make([]hostedLiveTraceProject, len(batches))}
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
	finished := time.Now()
	latency := make(map[int]int)
	for _, index := range t.existing {
		t.projects[index].Outcome = "existing_path"
	}
	for i := range t.projects {
		switch {
		case t.projects[i].Outcome != "":
			continue
		case len(fallbacks) > 0 && fallbacks[i] != "":
			t.projects[i].Outcome = "fallback"
		case results[i] == nil:
			t.projects[i].Outcome = "success"
			for _, event := range t.batches[i].Events {
				elapsed := max(time.Duration(0), finished.Sub(event.AdmittedAt))
				seconds := int(min(elapsed, 121*time.Second) / time.Second)
				if seconds < 121 && elapsed%time.Second != 0 {
					seconds++
				}
				latency[seconds]++
			}
		case errors.Is(results[i], acceptance.ErrFlushDeferred):
			t.projects[i].Outcome = "deferred"
		default:
			t.projects[i].Outcome = "failed"
		}
	}
	attrs := []slog.Attr{
		slog.String("writer", writer),
		slog.Time("boarded_at", t.boarding.At), slog.Time("started_at", started),
		slog.Int("worker_events", t.boarding.WorkerEvents), slog.Int64("worker_bytes", t.boarding.WorkerBytes),
		slog.Int64("cycle_ns", finished.Sub(started).Nanoseconds()),
		slog.Int64("preflight_ns", t.preflight.Nanoseconds()),
		slog.Int64("prepare_ns", stats.PrepareDuration.Nanoseconds()),
		slog.Int64("stage_effects_ns", stats.StageDuration.Nanoseconds()),
		slog.Int64("upload_ns", stats.UploadDuration.Nanoseconds()),
		slog.Int64("commit_ns", stats.CommitDuration.Nanoseconds()),
		slog.Int64("publish_ns", t.publish.Nanoseconds()),
		slog.Int64("cleanup_ns", t.cleanup.Nanoseconds()),
		slog.Int64("attempted_pg_statements", stats.AttemptedPGStatements),
		// Bucket 121 covers everything past 120 seconds. Admission is
		// timestamped before the journal write, and a successful writer may
		// return after SQL visibility, so these are upper bounds.
		slog.Any("admission_to_publication_upper_bounds_s", latency),
		slog.Any("projects", t.projects),
	}
	if writer == "direct_train" {
		attrs = append(attrs, slog.Any("postgres", t.postgres))
	}
	if d := t.boarding.Departure; d != nil && (writer == "direct" || writer == "direct_train") {
		attrs = append(attrs, slog.String("departure_trigger", d.Trigger), slog.String("closure", d.Closure),
			slog.Int("train_events", d.Events), slog.Int64("train_bytes", d.Bytes),
			slog.Int64("train_interval_ms", d.Interval.Milliseconds()), slog.Int("train_left_behind", d.LeftBehind))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, hostedLiveCycleLog, attrs...)
}
