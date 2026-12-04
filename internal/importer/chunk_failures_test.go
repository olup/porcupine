package importer

import (
	"bytes"
	"context"
	"testing"
)

func TestBatchFailurePositionsOutliveSampleBound(t *testing.T) {
	t.Parallel()
	data := bytes.Repeat([]byte("invalid\n"), MaxSamples+5)
	chunk, err := BuildBatch(context.Background(), bytes.NewReader(data), ChunkState{FileID: "file", Kind: "events", Format: "native"}, int64(len(data)), DefaultBatchPolicy())
	if err != nil || len(chunk.Samples) != MaxSamples || len(chunk.Failures) != MaxSamples+5 || chunk.State.Counts.Invalid != int64(MaxSamples+5) {
		t.Fatal(chunk, err)
	}
	for i, failure := range chunk.Failures {
		if failure.Position != int64(i)+1 || failure.Reason != "invalid_row" {
			t.Fatal(failure)
		}
	}
	maxRows := DefaultBatchPolicy().MaxRows
	maximumData := bytes.Repeat([]byte("x\n"), maxRows)
	maximum, err := BuildBatch(context.Background(), bytes.NewReader(maximumData), ChunkState{FileID: "maximum", Kind: "events", Format: "native"}, int64(len(maximumData)), DefaultBatchPolicy())
	if err != nil || len(maximum.Failures) != maxRows || maximum.State.Counts.Rows != int64(maxRows) {
		t.Fatal("valid maximum invalid rows rejected", len(maximum.Failures), err)
	}
	more := []byte("more\ninvalid\n")
	source := append(bytes.Repeat([]byte("x"), MaxRowBytes+1), more...)
	policy := DefaultBatchPolicy()
	policy.MaxDecodedBytes = MaxRowBytes + 1
	oversized, err := BuildBatch(context.Background(), bytes.NewReader(source), ChunkState{FileID: "large", Kind: "events", Format: "native"}, int64(len(source)), policy)
	if err != nil || len(oversized.Failures) != 1 || oversized.Failures[0] != (RowFailure{Position: 1, Reason: "row_too_large"}) || !oversized.State.Discarding {
		t.Fatal(oversized, err)
	}
	continued, err := BuildBatch(context.Background(), bytes.NewReader(more), oversized.State, int64(len(more)), DefaultBatchPolicy())
	if err != nil || len(continued.Failures) != 1 || continued.Failures[0] != (RowFailure{Position: 2, Reason: "invalid_row"}) {
		t.Fatal(continued, err)
	}
}
