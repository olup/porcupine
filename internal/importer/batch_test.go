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
	"time"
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

func TestHostedBatchPolicyVersionAndLargerPrefix(t *testing.T) {
	t.Parallel()
	old, hosted := DefaultBatchPolicy(), HostedBatchPolicy()
	if old.Version != 1 || hosted.Version != 2 || hosted.MaxRows != 100000 {
		t.Fatal(old, hosted)
	}
	for _, policy := range []BatchPolicy{old, hosted} {
		if err := ValidateBatchPolicy(policy); err != nil {
			t.Fatal(err)
		}
	}
	invalid := hosted
	invalid.Version = 1
	if ValidateBatchPolicy(invalid) == nil {
		t.Fatal("v1 must not accept v2 bounds")
	}
	invalid = hosted
	invalid.MaxDecodedBytes++
	if ValidateBatchPolicy(invalid) == nil {
		t.Fatal("v2 bounds must be enforced")
	}
	const rows = 10000
	line := strings.Replace(batchEvent, "fixture", "01234567-89ab-cdef-0123-456789abcdef", 1) + "\n"
	data := []byte(strings.Repeat(line, rows))
	state := ChunkState{Kind: "events", Format: "posthog"}
	oldBatch, err := BuildBatchForSource(t.Context(), bytes.NewReader(data), state, int64(len(data)), old, "posthog")
	if err != nil || len(oldBatch.Rows) != 8192 || oldBatch.Final {
		t.Fatalf("v1 frozen cut changed: rows=%d final=%v error=%v", len(oldBatch.Rows), oldBatch.Final, err)
	}
	newBatch, err := BuildBatchForSource(t.Context(), bytes.NewReader(data), state, int64(len(data)), hosted, "posthog")
	if err != nil || len(newBatch.Rows) != rows || !newBatch.Final || newBatch.InputSHA256 != sourceDigest(data) {
		t.Fatalf("v2 larger span: rows=%d final=%v error=%v", len(newBatch.Rows), newBatch.Final, err)
	}
}

func TestHostedNativeProofBudgetAndMonthBound(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		id   string
		want int
	}{
		{"", 22},
		{"01234567-89ab-cdef-0123-456789abcdef", 38},
		{"01234567-89AB-cdef-0123-456789abcdef", 58},
		{"porcupine-ingest-v1:" + strings.Repeat("f", 128), 86},
		{PostHogPersonUUIDPrefix + strings.Repeat("a", 128), 86},
		{PostHogPersonUUIDPrefix + strings.Repeat("A", 128), 22 + len(PostHogPersonUUIDPrefix) + 128},
	} {
		if got := NativeImportProofRowBudget(test.id); got != test.want {
			t.Fatalf("proof budget=%d want=%d for %q", got, test.want, test.id)
		}
	}
	var data strings.Builder
	line := batchEvent + "\n"
	for i := 0; i < 65; i++ {
		at := time.Date(2024, 1+time.Month(i), 2, 3, 4, 5, 0, time.UTC)
		data.WriteString(strings.Replace(line, "2024-01-02T03:04:05Z", at.Format(time.RFC3339), 1))
	}
	// Restart from the exact next range, ensuring the 65th month is not
	// discarded or reordered and the first prefix digest excludes it.
	batches := collectBatches(t, []byte(data.String()), HostedBatchPolicy())
	if len(batches) != 2 || len(batches[0].Rows) != 64 || len(batches[1].Rows) != 1 || batches[1].Positions[0] != 65 {
		t.Fatalf("unexpected month-bound cuts: %d", len(batches))
	}
}

func TestHostedProofBudgetStopsAtSourcePrefix(t *testing.T) {
	t.Parallel()
	id := strings.Repeat("x", 128)
	row := strings.Replace(batchEvent, "fixture", id, 1) + "\n"
	capacity := MaxNativeImportProofRowBudget / NativeImportProofRowBudget(id)
	data := []byte(strings.Repeat(row, capacity+1))
	state := ChunkState{Kind: "events", Format: "posthog"}
	batch, err := BuildBatchForSource(t.Context(), bytes.NewReader(data), state, int64(len(data)), HostedBatchPolicy(), "posthog")
	if err != nil || len(batch.Rows) != capacity || batch.Final || batch.ConsumedBytes != int64(capacity*len(row)) || batch.InputSHA256 != sourceDigest(data[:batch.ConsumedBytes]) {
		t.Fatalf("proof cut: rows=%d final=%v offset=%d error=%v", len(batch.Rows), batch.Final, batch.ConsumedBytes, err)
	}
	second, err := BuildBatchForSource(t.Context(), bytes.NewReader(data[batch.ConsumedBytes:]), batch.State, int64(len(data))-batch.ConsumedBytes, HostedBatchPolicy(), "posthog")
	if err != nil || len(second.Rows) != 1 || !second.Final || second.Positions[0] != int64(capacity+1) {
		t.Fatalf("resume proof cut: rows=%d final=%v error=%v", len(second.Rows), second.Final, err)
	}
}

func TestBuildBatchForSourceAheadAbortNotACut(t *testing.T) {
	t.Parallel()
	data := []byte(batchEvent + "\ninvalid\n" + batchEvent + "\n" + batchEvent)
	state := ChunkState{Kind: "events", Format: "posthog", LineNumber: 42, Counts: ImportCounts{Rows: 13, Accepted: 12, Invalid: 1}}
	policy := HostedBatchPolicy()
	policy.MaxRows = 3
	want, err := BuildBatchForSource(t.Context(), bytes.NewReader(data), state, int64(len(data)), policy, "posthog")
	if err != nil || want.Final {
		t.Fatal(want, err)
	}
	got, err := BuildBatchForSourceAhead(t.Context(), bytes.NewReader(data), state, int64(len(data)), policy, "posthog", 96<<20)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal("successful speculation changed frozen range", got, want, err)
	}
	got, err = BuildBatchForSourceAhead(t.Context(), bytes.NewReader(data), state, int64(len(data)), policy, "posthog", 1024)
	if !errors.Is(err, ErrSourceAheadCapacity) || !reflect.DeepEqual(got, Batch{}) {
		t.Fatal("memory pressure must abort, not shorten the frozen cut", got, err)
	}
}

func TestSourceAheadHeavyNativeRowEstimate(t *testing.T) {
	t.Parallel()
	// The heavy-2 generator emits this shape (track rows and ten properties).
	// The packed proof normally cuts the range around 60,963 digest UUIDs.
	raw := []byte(`{"type":"track","message_id":"heavy-v1-2-000012345678","timestamp":"2026-11-15T09:12:00Z","actor_id":"anonymous-0123456","name":"product_viewed","properties":{"$current_url":"https://shop.example.com/products/123456?variant=4","plan":"enterprise","country":"FR","language":"fr","amount":123.45,"session_id":"heavy-2-12345678","device":"desktop","referrer":"organic_search","screen_width":1920,"browser":"Firefox"}}`)
	row, err := ParseRow(raw, "events", "native")
	if err != nil {
		t.Fatal(err)
	}
	cost := sourceAheadRowBytes(row)
	t.Logf("representative heavy track retained estimate: %d bytes/row, %.2f MiB/60,963 rows", cost, float64(cost*60963)/(1<<20))
	if cost*60963 > 96<<20 {
		t.Fatal("representative native range cannot fit the speculative budget")
	}
}
