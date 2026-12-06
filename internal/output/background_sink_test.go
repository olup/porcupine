package output

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestHostedSinksYieldAtOutputBoundaries(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"export", "scheduled"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				permit := make(chan struct{})
				wait := func(ctx context.Context) error {
					select {
					case <-permit:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				var sink *outputSink
				if kind == "export" {
					sink = newExportSink(ctx, &ExportJobs{waitBackground: wait}, storedExport{ExportJob: ExportJob{Format: "jsonl"}}).outputSink
				} else {
					sink = newPipelineS3Sink(ctx, &PipelineJobs{waitBackground: wait},
						&s3PipelineWork{spec: S3PipelineSpec{Format: "jsonl"}}, &hostedScheduledWork{}, nil).outputSink
				}
				done := make(chan error, 2)
				assertWaiting := func() {
					t.Helper()
					synctest.Wait()
					select {
					case err := <-done:
						t.Fatalf("sink bypassed the background gate: %v", err)
					default:
					}
				}
				columns := []lakeapi.AnalyticsResultColumn{{Name: "event", Type: "VARCHAR"}}
				go func() { done <- sink.setColumns(columns) }()
				assertWaiting()
				permit <- struct{}{}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				go func() { done <- sink.writeRow([]json.RawMessage{json.RawMessage(`"test"`)}) }()
				assertWaiting()
				if sink.rows != 0 || sink.files != 0 {
					t.Fatal("a paused sink started a file")
				}
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Fatalf("paused row not canceled: %v", err)
				}
				if err := sink.finish(); !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled finalization: %v", err)
				}
			})
		})
	}
}
