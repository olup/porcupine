package porcupine

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func seedImportAhead(t *testing.T) (*importManager, storedImportJob, importsource.Ref) {
	t.Helper()
	ctx := t.Context()
	m, actor, _ := importMetadataFixture(t, false)
	policy := importer.HostedBatchPolicy()
	policy.MaxRows = 2
	m.batchPolicyOverride = &policy
	data := append(importTestRow("first"), []byte("invalid\n")...)
	data = append(data, importTestRow("first")...)
	data = append(data, importTestRow("second")...)
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job, err := m.createJob(ctx, "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "ahead"})
	if err != nil {
		t.Fatal(err)
	}
	write, err := m.beginBlockWrite(ctx, "p", job.ID, job.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := m.sourceStore.PutImmutable(ctx, importsource.Write{Scope: write.Scope, IntentID: write.IntentID, FileID: write.FileID, Ordinal: block.Ordinal, SHA256: block.EncodedSHA256, Bytes: block.EncodedBytes}, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.registerBlock(ctx, write, ref, actor); err != nil {
		t.Fatal(err)
	}
	if err := m.submitJob(ctx, "p", job.ID, actor); err != nil {
		t.Fatal(err)
	}
	job, err = m.loadJob(ctx, "p", job.ID)
	if err != nil {
		t.Fatal(err)
	}
	return m, job, ref
}

func TestImportSourceAheadPublishedPrefixAndCounts(t *testing.T) {
	t.Parallel()
	m, job, _ := seedImportAhead(t)
	first, err := m.buildImportBatch(t.Context(), job)
	if err != nil || first.Final {
		t.Fatal(first, err)
	}
	ahead := m.startImportSourceAhead(t.Context(), time.Now().Add(5*time.Second), job, first)
	if ahead == nil {
		t.Fatal("no speculative range")
	}
	defer ahead.discard()
	<-ahead.done
	if ahead.err != nil {
		t.Fatal(ahead.err)
	}
	unchanged, err := m.loadJob(t.Context(), job.ProjectID, job.ID)
	if err != nil || unchanged.Progress.Generation != job.Progress.Generation || unchanged.Revision != job.Revision {
		t.Fatal("speculation published progress", err)
	}
	proof := &lakeapi.ImportChunkOutcome{Key: lakeapi.ImportChunkKey{JobID: job.ID, FileID: job.Progress.FileID}, Next: ahead.plan.Progress.Checkpoint}
	proof.Next.Counts.Accepted = 1
	proof.Next.Parser = lakeapi.ImmutableObjectRef{Key: "parser", SHA256: "proof"}
	proof.Next.Samples = first.Samples
	parsed := ahead.finish(proof)
	if parsed == nil {
		t.Fatal("published prefix did not unlock source read-ahead")
	}
	if _, ok := parsed.use(job); ok {
		t.Fatal("unpublished cursor reused speculative rows")
	}
	current := ahead.plan
	current.Progress.Checkpoint = proof.Next
	current.State = "processing"
	for _, alter := range []func(*storedImportJob){
		func(j *storedImportJob) { j.ProjectID = "q" },
		func(j *storedImportJob) { j.Revision++ },
		func(j *storedImportJob) { j.State = "cancelled" },
		func(j *storedImportJob) { j.SourceScope.Generation = "other-source" },
		func(j *storedImportJob) { j.Progress.Checkpoint.Parser.Key = "other-parser" },
		func(j *storedImportJob) { j.Progress.Checkpoint.Samples = nil },
		func(j *storedImportJob) { j.Policy.MaxRows++ },
	} {
		changed := current
		alter(&changed)
		if _, ok := parsed.use(changed); ok {
			t.Fatal("stale or cross-project cursor reused speculative rows")
		}
	}
	got, ok := parsed.use(current)
	if !ok {
		t.Fatal("exact published cursor did not reuse speculation")
	}
	if err := prepareImportBatchSource(current.ProjectID, current.SourceID, &got); err != nil {
		t.Fatal(err)
	}
	want, err := m.buildImportBatch(t.Context(), current)
	if err != nil || !reflect.DeepEqual(want, got) {
		t.Fatalf("speculative range differs from fresh parser: got %+v, want %+v, err %v", got, want, err)
	}
}

func TestImportSourceAheadFailedCommitDrains(t *testing.T) {
	t.Parallel()
	m, job, ref := seedImportAhead(t)
	first, err := m.buildImportBatch(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	store := &prefetchTestStore{Store: m.sourceStore, gates: map[string]chan struct{}{ref.Key: make(chan struct{})}, entered: make(chan string, 1)}
	m.sourceStore = store
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ahead := m.startImportSourceAhead(ctx, time.Now().Add(5*time.Second), job, first)
	defer ahead.discard()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-store.entered:
	}
	if cached := ahead.finish(nil); cached != nil || store.active.Load() != 0 {
		t.Fatalf("failed proof did not cancel and join read-ahead: active=%d", store.active.Load())
	}
	if stored, err := m.loadJob(ctx, job.ProjectID, job.ID); err != nil || stored.Progress.Generation != 0 || stored.Revision != job.Revision {
		t.Fatal("failed commit advanced durable prefix", err)
	}
	// Restart uses the original source prefix, not speculative state.
	m.sourceStore = store.Store
	fresh, err := m.buildImportBatch(ctx, job)
	if err != nil || !reflect.DeepEqual(first, fresh) {
		t.Fatal("restart changed uncommitted source range", err)
	}
}

func TestImportSourceAheadCorruptSourceNotReused(t *testing.T) {
	t.Parallel()
	m, job, ref := seedImportAhead(t)
	first, err := m.buildImportBatch(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	m.sourceStore = &prefetchTestStore{Store: m.sourceStore, corrupt: ref.Key, entered: make(chan string, 1)}
	ahead := m.startImportSourceAhead(t.Context(), time.Now().Add(5*time.Second), job, first)
	defer ahead.discard()
	proof := &lakeapi.ImportChunkOutcome{Key: lakeapi.ImportChunkKey{JobID: job.ID, FileID: job.Progress.FileID}, Next: ahead.plan.Progress.Checkpoint}
	if got := ahead.finish(proof); got != nil || !errors.Is(ahead.err, importer.ErrSourceIntegrity) {
		t.Fatalf("corrupt speculation reusable: %v %v", got, ahead.err)
	}
}
