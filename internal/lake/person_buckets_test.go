package lake

import (
	"context"
	"math"
	"testing"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

func TestPersonBucketCount(t *testing.T) {
	t.Parallel()
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := &QueryTimeRange{From: from, To: from.Add(30 * 24 * time.Hour)}
	manifest := &queryOwnedManifest{files: map[int64]queryOwnedFile{
		1: {table: "current_events", rows: 9_400_000, minTime: from, maxTime: window.To},
		2: {table: "current_events", rows: 90_600_000, minTime: from.AddDate(0, 2, 0), maxTime: from.AddDate(1, 0, 0)},
		3: {table: "identity_links", rows: 1_000_000},
	}}
	for _, test := range []struct {
		name           string
		window         *QueryTimeRange
		memoryMB, want int
	}{
		{"short window", window, 768, 1},
		{"all time", nil, 768, 9},
		{"smaller engine", window, 256, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := personBucketCount(manifest, test.window, test.memoryMB); got != test.want {
				t.Fatalf("buckets = %d, want %d", got, test.want)
			}
		})
	}
	huge := &queryOwnedManifest{files: map[int64]queryOwnedFile{
		1: {table: "current_events", rows: math.MaxInt64},
		2: {table: "current_events", rows: math.MaxInt64},
	}}
	if got := personBucketCount(huge, nil, 768); got != 128 {
		t.Fatalf("huge project bucket count = %d, want 128", got)
	}
	if got := personBucketCount(&queryOwnedManifest{}, nil, 768); got != 1 {
		t.Fatalf("empty project bucket count = %d, want 1", got)
	}
}

func TestPersonBucketRetryPartitions(t *testing.T) {
	t.Parallel()
	oom := &duckdb.Error{Type: duckdb.ErrorTypeOutOfMemory}
	var completed [1008]int
	for bucket := range 3 {
		err := runPersonBucket(t.Context(), bucket, 3, func(i, n int) error {
			if (i == 1 && n == 3) || (i == 4 && n == 6) {
				return oom
			}
			for j := i; j < len(completed); j += n {
				completed[j]++
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for i, seen := range completed {
		if seen != 1 {
			t.Fatalf("hash %d visited %d times", i, seen)
		}
	}
	var attempts int
	err := runPersonBucket(t.Context(), 0, maxPersonBuckets, func(i, n int) error {
		attempts++
		return oom
	})
	if err != oom || attempts != 1 {
		t.Fatalf("retry limit: %v, %d attempts", err, attempts)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = runPersonBucket(ctx, 0, 2, func(i, n int) error {
		t.Fatal("called with cancelled context")
		return nil
	})
	if err != context.Canceled {
		t.Fatal(err)
	}
}

func TestPersonBucketWindow(t *testing.T) {
	t.Parallel()
	from := time.Date(2026, 1, 1, 0, 0, 0, 123, time.UTC)
	to := from.AddDate(0, 1, 0)
	template, ok := identifyPersonBucketTemplate(bucketDailyVolumeSQL)
	if !ok {
		t.Fatal("daily volume template missing")
	}
	params := map[string]string{"start": from.Format(time.RFC3339Nano), "end": to.Format(time.RFC3339Nano)}
	got := personBucketWindow(template, nil, params)
	if !got.From.Equal(from.Truncate(time.Microsecond)) || !got.To.Equal(to.Truncate(time.Microsecond).Add(time.Microsecond)) {
		t.Fatalf("unexpected estimated window: %v", got)
	}
	narrow := &QueryTimeRange{From: from.Add(time.Hour), To: to.Add(-time.Hour)}
	if got := personBucketWindow(template, narrow, params); *got != *narrow {
		t.Fatalf("expected intersected window %v, got %v", narrow, got)
	}
	if got := personBucketWindow(template, narrow, nil); got != narrow {
		t.Fatalf("invalid params changed window")
	}
}
