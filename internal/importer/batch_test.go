package importer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

const batchEvent = `{"uuid":"fixture","event":"view","distinct_id":"visitor","timestamp":"2024-01-02T03:04:05Z","properties":{}}`
const batchIdentify = `{"uuid":"fixture-identify","event":"$identify","distinct_id":"user","timestamp":"2024-01-02T03:04:05Z","properties":{"$anon_distinct_id":"anon"}}`

func collectBatches(t *testing.T, data []byte, policy BatchPolicy) []Batch {
	t.Helper()
	state := ChunkState{FileID: "file", Kind: "events", Format: "posthog"}
	var offset int64
	var out []Batch
	for i := 0; i < 10000; i++ {
		b, err := BuildBatch(context.Background(), bytes.NewReader(data[offset:]), state, int64(len(data))-offset, policy)
		if err != nil {
			t.Fatal(err)
		}
		if b.InputSHA256 != sourceDigest(data[offset:offset+b.ConsumedBytes]) {
			t.Fatal("range digest mismatch")
		}
		// Checkpoint serialization/restart must preserve the next planning boundary.
		encoded, err := json.Marshal(b.State)
		if err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(encoded, &state); err != nil {
			t.Fatal(err)
		}
		out = append(out, b)
		offset += b.ConsumedBytes
		if b.Final {
			if offset != int64(len(data)) || len(b.State.Tail) != 0 || b.State.Discarding {
				t.Fatal("invalid EOF state")
			}
			return out
		}
		if b.ConsumedBytes == 0 {
			t.Fatal("nonterminal batch made no progress")
		}
	}
	t.Fatal("too many batches")
	return nil
}

func TestBuildBatchBudgetsRestartAndEOF(t *testing.T) {
	t.Parallel()
	data := []byte("\n" + batchEvent + "\ninvalid\n" + batchEvent)
	for _, size := range []int64{1, 17, 256, 1 << 20} {
		t.Run(strconv.FormatInt(size, 10), func(t *testing.T) {
			t.Parallel()
			policy := DefaultBatchPolicy()
			policy.MaxDecodedBytes = size
			policy.MaxRows = 2
			batches := collectBatches(t, data, policy)
			var positions []int64
			var failures []RowFailure
			for _, b := range batches {
				positions = append(positions, b.Positions...)
				failures = append(failures, b.Failures...)
				if b.ConsumedBytes > size || len(b.Rows)+len(b.Failures) > 2 {
					t.Fatal("budget exceeded")
				}
			}
			if !reflect.DeepEqual(positions, []int64{2, 4}) || !reflect.DeepEqual(failures, []RowFailure{{Position: 3, Reason: "invalid_row"}}) {
				t.Fatal(positions, failures)
			}
			last := batches[len(batches)-1]
			if last.ConsumedBytes == 0 || last.State.Counts.Rows != 3 || last.State.Counts.Invalid != 1 {
				t.Fatal("EOF requires redundant finalize", last)
			}
		})
	}
	empty := collectBatches(t, nil, DefaultBatchPolicy())
	if len(empty) != 1 || !empty[0].Final || empty[0].ConsumedBytes != 0 {
		t.Fatal("empty EOF incorrect")
	}
}

func TestBuildBatchOversizeExactlyOnce(t *testing.T) {
	t.Parallel()
	policy := DefaultBatchPolicy()
	policy.MaxDecodedBytes = MaxRowBytes / 3
	policy.MaxRows = 1
	data := append(bytes.Repeat([]byte("x"), MaxRowBytes*2), []byte("\n\n"+batchEvent+"\n")...)
	batches := collectBatches(t, data, policy)
	var failures []RowFailure
	var positions []int64
	for _, b := range batches {
		if len(b.State.Tail) > MaxRowBytes {
			t.Fatal("unbounded tail")
		}
		failures = append(failures, b.Failures...)
		positions = append(positions, b.Positions...)
	}
	if !reflect.DeepEqual(failures, []RowFailure{{Position: 1, Reason: "row_too_large"}}) || !reflect.DeepEqual(positions, []int64{3}) {
		t.Fatal(failures, positions)
	}
}

func TestBuildBatchIdentityAndRetainedBudgets(t *testing.T) {
	t.Parallel()
	data := []byte(batchIdentify + "\n" + batchIdentify + "\n" + batchEvent)
	policy := DefaultBatchPolicy()
	policy.MaxIdentityRows = 1
	batches := collectBatches(t, data, policy)
	if len(batches) != 2 || len(batches[0].Rows) != 1 || len(batches[1].Rows) != 2 {
		t.Fatal("identity row budget not enforced")
	}
	second := strings.ReplaceAll(batchIdentify, "user", "other")
	policy = DefaultBatchPolicy()
	policy.MaxIdentityIDs = 2
	batches = collectBatches(t, []byte(batchIdentify+"\n"+second), policy)
	if len(batches) != 2 {
		t.Fatal("identity ID budget not enforced")
	}
	policy = DefaultBatchPolicy()
	row, err := ParseRow([]byte(batchEvent), "events", "posthog")
	if err != nil {
		t.Fatal(err)
	}
	policy.MaxRetainedBytes = int64(len(batchEvent)) + 256 + BatchRowRetainedBytes(row)
	batches = collectBatches(t, []byte(batchEvent+"\n"+batchEvent), policy)
	if len(batches) != 2 {
		t.Fatal("retained budget not enforced")
	}
	policy.MaxRetainedBytes--
	if _, err := BuildBatch(context.Background(), strings.NewReader(batchEvent), ChunkState{Kind: "events", Format: "posthog"}, int64(len(batchEvent)), policy); !errors.Is(err, ErrBatchCapacity) {
		t.Fatal("unfit row must fail explicitly")
	}
}

func TestBuildBatchCrossFramesAndFormerLimits(t *testing.T) {
	t.Parallel()
	line := batchEvent + "\n"
	data := []byte(strings.Repeat(line, 4000))
	split := len(line)*1700 + 20
	reader := io.MultiReader(bytes.NewReader(data[:split]), bytes.NewReader(data[split:]))
	b, err := BuildBatch(context.Background(), reader, ChunkState{Kind: "events", Format: "posthog"}, int64(len(data)), DefaultBatchPolicy())
	if err != nil || !b.Final || len(b.Rows) != 4000 || b.ConsumedBytes <= 256<<10 {
		t.Fatal("former chunk limits still bind", len(b.Rows), b.ConsumedBytes, err)
	}
}

func TestBuildBatchEOFStateAndErrors(t *testing.T) {
	t.Parallel()
	state := ChunkState{Kind: "events", Format: "posthog", Tail: []byte(batchEvent), LineNumber: 7}
	b, err := BuildBatch(context.Background(), strings.NewReader(""), state, 0, DefaultBatchPolicy())
	if err != nil || !b.Final || len(b.Rows) != 1 || b.Positions[0] != 8 {
		t.Fatal("pending EOF tail lost", err)
	}
	if !bytes.Equal(state.Tail, []byte(batchEvent)) {
		t.Fatal("input state mutated")
	}
	_, err = BuildBatch(context.Background(), strings.NewReader("short"), ChunkState{}, 100, DefaultBatchPolicy())
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("truncated reader accepted", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := BuildBatch(ctx, strings.NewReader(""), ChunkState{}, 0, DefaultBatchPolicy()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func BenchmarkBuildBatch(b *testing.B) {
	line := strings.Replace(batchEvent, `"properties":{}`, `"properties":{"synthetic":"`+strings.Repeat("x", 4000)+`"}`, 1) + "\n"
	data := []byte(strings.Repeat(line, 16000))
	for _, size := range []int64{8 << 20, 16 << 20, 32 << 20} {
		b.Run(strconv.FormatInt(size>>20, 10)+"MiB", func(b *testing.B) {
			p := DefaultBatchPolicy()
			p.MaxDecodedBytes = size
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				var offset int64
				state := ChunkState{Kind: "events", Format: "posthog"}
				for offset < int64(len(data)) {
					batch, err := BuildBatch(context.Background(), bytes.NewReader(data[offset:]), state, int64(len(data))-offset, p)
					if err != nil {
						b.Fatal(err)
					}
					offset += batch.ConsumedBytes
					state = batch.State
				}
			}
		})
	}
}

func TestBuildBatchTruncatedDiscardAndBoundedTail(t *testing.T) {
	t.Parallel()
	state := ChunkState{Kind: "events", Format: "posthog", Discarding: true}
	if _, err := BuildBatch(context.Background(), strings.NewReader("x"), state, 2, DefaultBatchPolicy()); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("truncated discard stream accepted", err)
	}
	policy := DefaultBatchPolicy()
	policy.MaxDecodedBytes = 10
	policy.MaxRetainedBytes = 260
	if _, err := BuildBatch(context.Background(), strings.NewReader(strings.Repeat("x", 20)), ChunkState{}, 20, policy); !errors.Is(err, ErrBatchCapacity) {
		t.Fatal("partial tail exceeds retained budget")
	}
}

func TestBuildBatchMatchesHistoricalParser(t *testing.T) {
	t.Parallel()
	for _, suffix := range []string{"", "\n"} {
		data := []byte(" \n" + batchEvent + "\r\ninvalid\n" + batchIdentify + suffix)
		old, err := parseHistoricalReference(context.Background(), ChunkState{FileID: "f", Kind: "events", Format: "posthog"}, data, true)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := BuildBatch(context.Background(), bytes.NewReader(data), ChunkState{FileID: "f", Kind: "events", Format: "posthog"}, int64(len(data)), DefaultBatchPolicy())
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(old, batch.Chunk) || !batch.Final {
			t.Fatal("historical parser semantics changed")
		}
	}
}
