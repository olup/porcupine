package porcupine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/ingest"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

const windowTestEvent = `{"uuid":"fixture","event":"view","distinct_id":"visitor","timestamp":"2024-01-02T03:04:05Z","properties":{}}`

func TestImportWindowSpool(t *testing.T) {
	t.Parallel()
	raw := []byte(windowTestEvent + "\ninvalid\n" + windowTestEvent + "\n" + windowTestEvent)
	p := importer.HostedWindowPolicy(0)
	p.MaxRows = 2
	file := storedImportSourceFile{ID: "file", SourceFile: importer.SourceFile{Kind: "events", DecodedBytes: int64(len(raw))}}
	job := storedImportJob{ProjectID: "project", SourceID: "posthog", Policy: p, Manifest: importer.SourceManifest{Format: "posthog"}}
	spool, err := newImportWindowSpool(t.TempDir(), p.WindowScratchBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	aggregate, n, err := spoolImportWindow(t.Context(), job, file, bytes.NewReader(raw), spool)
	if err != nil {
		t.Fatal(err)
	}
	if !aggregate.Final || aggregate.ConsumedBytes != int64(len(raw)) || aggregate.State.Counts.Rows != 4 || aggregate.State.Counts.Invalid != 1 || n != 3 || len(aggregate.Rows) != 0 || len(spool.files) != 2 {
		t.Fatalf("unexpected aggregate: %+v candidates %d ranges %d", aggregate, n, len(spool.files))
	}
	var ranges []lakeapi.ImportWindowRange
	digest := importer.NewWindowDigest()
	var offset int64
	check := func(r lakeapi.ImportWindowRange) error {
		if r.Start != offset || r.End < offset || r.InputSHA256 != importTestSHA(raw[r.Start:r.End]) {
			t.Fatal("source range not contiguous/verifiable")
		}
		if err := digest.Add(r.Start, r.End, r.InputSHA256); err != nil {
			t.Fatal(err)
		}
		for _, candidate := range r.Candidates {
			if candidate.Row.Event.ProjectID != "project" || candidate.Row.Event.SourceID != "posthog" {
				t.Fatal("source scope not bound")
			}
		}
		offset = r.End
		ranges = append(ranges, r)
		return nil
	}
	if err := spool.replay(t.Context(), check); err != nil {
		t.Fatal(err)
	}
	if aggregate.InputSHA256 != digest.Sum() || offset != int64(len(raw)) {
		t.Fatal("aggregate digest mismatch")
	}
	i := 0
	if err := spool.replay(t.Context(), func(r lakeapi.ImportWindowRange) error {
		if !reflect.DeepEqual(r, ranges[i]) {
			t.Fatal("scratch replay changed range")
		}
		i++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if i != len(ranges) {
		t.Fatal("scratch replay count changed")
	}
	// Force the second range to exceed the aggregate scratch budget. The first
	// complete range stays replayable and the final parser/cursor excludes all
	// speculative bytes and counts from the second.
	firstInfo, err := os.Stat(spool.files[0])
	if err != nil {
		t.Fatal(err)
	}
	bounded, err := newImportWindowSpool(t.TempDir(), firstInfo.Size())
	if err != nil {
		t.Fatal(err)
	}
	defer bounded.close()
	cut, n, err := spoolImportWindow(t.Context(), job, file, bytes.NewReader(raw), bounded)
	if err != nil || cut.Final || cut.ConsumedBytes != ranges[0].End || cut.State.Counts.Rows != 2 || n != 1 || len(bounded.files) != 1 {
		t.Fatalf("unexpected bounded cut: %+v candidates=%d err=%v", cut, n, err)
	}
	entries, err := os.ReadDir(bounded.dir)
	if err != nil || len(entries) != 1 {
		t.Fatal("partial scratch file left behind", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := bounded.replay(ctx, func(lakeapi.ImportWindowRange) error { t.Fatal("canceled replay invoked callback"); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestImportWindowSpoolEmptyAndByteCuts(t *testing.T) {
	t.Parallel()
	p := importer.HostedWindowPolicy(0)
	p.WindowDecodedBytes = 1
	job := storedImportJob{ProjectID: "project", SourceID: "posthog", Policy: p, Manifest: importer.SourceManifest{Format: "posthog"}}
	for _, raw := range []string{"", windowTestEvent} {
		spool, err := newImportWindowSpool(t.TempDir(), p.WindowScratchBytes)
		if err != nil {
			t.Fatal(err)
		}
		file := storedImportSourceFile{ID: "f", SourceFile: importer.SourceFile{Kind: "events", DecodedBytes: int64(len(raw))}}
		batch, n, err := spoolImportWindow(t.Context(), job, file, strings.NewReader(raw), spool)
		if err != nil || batch.Final != (raw == "") || n != 0 || batch.ConsumedBytes != min(1, int64(len(raw))) || len(batch.State.Tail) != min(1, len(raw)) || len(spool.files) != 1 {
			t.Fatal(batch, n, err)
		}
		if err := spool.close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestImportWindowFallbackPolicyFrozen(t *testing.T) {
	t.Parallel()
	p2, p3 := importer.HostedBatchPolicy(), importer.HostedWindowPolicy(importer.MaxWindowRows)
	bound := fallbackImportBatchPolicy(p2)
	if fallbackImportBatchPolicy(p3) != bound || importer.ValidateBatchPolicy(bound) != nil {
		t.Fatal("v3 fallback changed v2 prefix bounds")
	}
	if p3.Version != 3 || p3.WindowRows != importer.MaxWindowRows {
		t.Fatal("job policy was mutated")
	}
	m := importManager{hosted: &hostedLiveFlusher{}, windowRows: importer.MaxWindowRows}
	if m.importBatchPolicy() != p3 {
		t.Fatal("configured policy not selected")
	}
	m.windowRows = 0
	if m.importBatchPolicy().WindowRows != importer.MinWindowRows {
		t.Fatal("wrong default window ceiling")
	}
	m.hosted.native = &lakeapi.DuckLakeStore{Config: lakeapi.DuckLakeConfig{Encrypted: true}}
	if m.importBatchPolicy() != p2 {
		t.Fatal("encrypted jobs must freeze legacy policy")
	}
}

func TestImportWindowScratchPreservesSourceBytes(t *testing.T) {
	t.Parallel()
	raw := json.RawMessage("{  \"key\": \"<>&\", \"number\": 9007199254740993 }")
	r := lakeapi.ImportWindowRange{Candidates: []lakeapi.ImportCandidate{
		{Position: 1, Row: importer.Row{Kind: "events",
			Event:     event.Event{Properties: raw, Context: raw},
			Ingestion: &ingest.Metadata{Protocol: "native", Context: raw},
		}},
		{Position: 2, Row: importer.Row{Kind: "persons",
			Person: importer.Person{Properties: raw, DistinctIDs: []string{"first", "second"}},
		}},
	}}
	var first, second bytes.Buffer
	if err := encodeImportSpoolRange(&first, r); err != nil {
		t.Fatal(err)
	}
	if err := encodeImportSpoolRange(&second, r); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.Bytes(), second.Bytes()) {
		t.Fatal("scratch encoding nondeterministic")
	}
	got, err := decodeImportSpoolRange(t.Context(), &first)
	if err != nil || !reflect.DeepEqual(got, r) {
		t.Fatalf("scratch changed raw data: %+v %v", got, err)
	}
}

func TestImportWindowFallbackErrors(t *testing.T) {
	t.Parallel()
	for version := 1; version <= 3; version++ {
		if got := importNeedsPrefixFallback(version, importer.ErrBatchCapacity); got != (version == 3) {
			t.Fatalf("version %d source capacity fallback = %v", version, got)
		}
		if got := importNeedsPrefixFallback(version, lakeapi.ErrImportBatchCapacity); got != (version >= 2) {
			t.Fatalf("version %d native capacity fallback = %v", version, got)
		}
		if importNeedsPrefixFallback(version, context.Canceled) || importNeedsPrefixFallback(version, nil) {
			t.Fatalf("version %d fallback on unrelated error", version)
		}
	}
}
