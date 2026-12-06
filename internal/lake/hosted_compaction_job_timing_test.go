package lake

import (
	"bytes"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func TestHostedCompactionJobTiming(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	if hostedCompactionTimingFrom(ctx) != nil {
		t.Fatal("timing must be opt-in")
	}
	trace := &hostedCompactionTiming{}
	ctx = withHostedCompactionTiming(ctx, trace)
	if hostedCompactionTimingFrom(ctx) != trace {
		t.Fatal("timing trace was not propagated")
	}
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			trace.downloadWork.Add(int64(9 * time.Millisecond))
			trace.decodeWork.Add(int64(8 * time.Millisecond))
		})
	}
	workers.Wait()
	trace.phases.Download = 20 * time.Millisecond
	trace.phases.Merge = 10 * time.Millisecond
	trace.phases.Upload = 5 * time.Millisecond
	trace.phases.Commit = 3 * time.Millisecond
	trace.recordPrepare(32 * time.Millisecond)
	got := trace.snapshot()
	if got.Prepare != 2*time.Millisecond ||
		got.DownloadWork != 36*time.Millisecond || got.DecodeWork != 32*time.Millisecond ||
		got.Prepare+got.Download+got.Merge+got.Upload+got.Commit != 40*time.Millisecond {
		t.Fatalf("elapsed phases must not double count reader work: %+v", got)
	}
	encoded, err := json.Marshal(DuckLakeMaintenanceStats{JobTiming: got})
	baseline, baselineErr := json.Marshal(DuckLakeMaintenanceStats{})
	if err != nil || baselineErr != nil || !bytes.Equal(encoded, baseline) {
		t.Fatalf("job timing leaked into maintenance API: %s %v", encoded, err)
	}
}
