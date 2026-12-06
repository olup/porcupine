package importer

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// A single reader must return the exact same cuts/state/digests as rereading
// v2 at each consumed offset, including lookahead and discarded long rows.
func TestWindowReaderMatchesV2Cuts(t *testing.T) {
	t.Parallel()
	raw := []byte("\n" + batchEvent + "\n" + batchIdentify + "\ninvalid\n" + strings.Repeat("x", 2*MaxRowBytes) + "\n" + batchEvent)
	for _, limit := range []int64{64 << 10, 2 << 20} {
		p := HostedWindowPolicy(0)
		p.MaxRows = 3
		p.MaxIdentityRows = 1
		p.MaxDecodedBytes = limit
		p.MaxRetainedBytes = 2 << 20
		legacy := p
		legacy.Version = 2
		legacy.WindowRows, legacy.WindowDecodedBytes, legacy.WindowScratchBytes, legacy.WindowRanges = 0, 0, 0, 0
		reader := NewWindowReader(bytes.NewReader(raw))
		state := ChunkState{FileID: "file", Kind: "events", Format: "posthog"}
		var offset int64
		for range 128 {
			got, err := reader.BuildRange(t.Context(), state, int64(len(raw))-offset, p, "posthog", p.WindowRows, p.WindowDecodedBytes)
			if err != nil {
				t.Fatal(err)
			}
			want, err := BuildBatchForSource(t.Context(), bytes.NewReader(raw[offset:]), state, int64(len(raw))-offset, legacy, "posthog")
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("range mismatch at offset %d: %v %v", offset, got.ConsumedBytes, want.ConsumedBytes)
			}
			digest := sha256.Sum256(raw[offset : offset+got.ConsumedBytes])
			if got.InputSHA256 != hex.EncodeToString(digest[:]) {
				t.Fatal("incorrect range hash")
			}
			offset, state = offset+got.ConsumedBytes, got.State
			if got.Final {
				break
			}
			if got.ConsumedBytes <= 0 {
				t.Fatal("nonterminal range without progress")
			}
		}
		if offset != int64(len(raw)) || state.Counts.Rows != 5 || state.Counts.Invalid != 2 || state.Discarding || len(state.Tail) != 0 {
			t.Fatalf("bad final state %+v at %d/%d", state, offset, len(raw))
		}
	}
}

func TestWindowReaderClipsRowsAndBytes(t *testing.T) {
	t.Parallel()
	raw := []byte(batchEvent + "\n" + batchEvent + "\n")
	p := HostedWindowPolicy(MinWindowRows)
	reader := NewWindowReader(bytes.NewReader(raw))
	state := ChunkState{FileID: "file", Kind: "events", Format: "posthog"}
	first, err := reader.BuildRange(t.Context(), state, int64(len(raw)), p, "posthog", 2, 1)
	if err != nil || first.ConsumedBytes != 1 || first.Final || len(first.State.Tail) != 1 {
		t.Fatal("byte clip", first, err)
	}
	second, err := reader.BuildRange(t.Context(), first.State, int64(len(raw))-1, p, "posthog", 1, p.WindowDecodedBytes)
	if err != nil || second.State.Counts.Rows != 1 || second.ConsumedBytes != int64(len(batchEvent)) || second.Final {
		t.Fatal("row clip", second, err)
	}
	last, err := reader.BuildRange(t.Context(), second.State, int64(len(raw))-1-second.ConsumedBytes, p, "posthog", 2, p.WindowDecodedBytes)
	if err != nil || !last.Final || last.State.Counts.Rows != 2 || len(last.State.Tail) != 0 {
		t.Fatal("final range", last, err)
	}
	empty, err := NewWindowReader(bytes.NewReader(nil)).BuildRange(t.Context(), state, 0, p, "posthog", 1, 1)
	if err != nil || !empty.Final || empty.ConsumedBytes != 0 {
		t.Fatal("empty EOF", empty, err)
	}
}

func TestWindowPolicyAndDigest(t *testing.T) {
	t.Parallel()
	for _, p := range []BatchPolicy{DefaultBatchPolicy(), HostedBatchPolicy(), HostedWindowPolicy(0), HostedWindowPolicy(MaxWindowRows)} {
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		if p.Version < 3 && bytes.Contains(raw, []byte("Window")) {
			t.Fatal("legacy serialized fields changed")
		}
		var decoded BatchPolicy
		if err := json.Unmarshal(raw, &decoded); err != nil || decoded != p || ValidateBatchPolicy(decoded) != nil {
			t.Fatal("policy round trip", decoded, err)
		}
	}
	for _, rows := range []int{1, MaxWindowRows + 1} {
		if ValidateBatchPolicy(HostedWindowPolicy(rows)) == nil {
			t.Fatal("invalid rows accepted")
		}
	}
	sumA, sumB := sha256.Sum256([]byte("abc")), sha256.Sum256([]byte("def"))
	a, b := hex.EncodeToString(sumA[:]), hex.EncodeToString(sumB[:])
	d := NewWindowDigest()
	if err := d.Add(0, 3, a); err != nil {
		t.Fatal(err)
	}
	if err := d.Add(3, 6, b); err != nil {
		t.Fatal(err)
	}
	other := NewWindowDigest()
	_ = other.Add(0, 3, b)
	_ = other.Add(3, 6, a)
	if d.Sum() == other.Sum() {
		t.Fatal("digest did not bind order")
	}
	if d.Add(4, 3, a) == nil || d.Add(0, 3, "not a digest") == nil || d.Add(0, 3, strings.ToUpper(a)) == nil {
		t.Fatal("invalid digest input accepted")
	}
}
