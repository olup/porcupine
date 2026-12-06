package porcupine

import (
	"log/slog"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestHostedJobTimingAttrs(t *testing.T) {
	t.Parallel()
	attrs := hostedJobTimingAttrs(1.5, lakeapi.HostedCompactionJobTiming{
		Prepare: 2 * time.Millisecond, Download: 3 * time.Millisecond,
		Merge: 4 * time.Millisecond, Upload: 5 * time.Millisecond,
		Commit: 6 * time.Millisecond, Native: 7 * time.Millisecond,
		DownloadWork: 8 * time.Millisecond, DecodeWork: 9 * time.Millisecond,
	})
	want := map[string]float64{
		"claim_ms": 1.5, "prepare_ms": 2, "download_ms": 3, "merge_ms": 4,
		"upload_ms": 5, "commit_ms": 6, "native_ms": 7, "download_work_ms": 8, "decode_work_ms": 9,
	}
	for _, attr := range attrs {
		expected, found := want[attr.Key]
		if !found || attr.Value.Kind() != slog.KindFloat64 || attr.Value.Float64() != expected {
			t.Fatalf("unexpected timing attr: %v", attr)
		}
		delete(want, attr.Key)
	}
	if len(want) != 0 {
		t.Fatalf("missing timing attrs: %v", want)
	}
}
