package porcupine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3SharedPostgresHostedFlushConcurrency(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	for _, writer := range []struct {
		name  string
		value HostedLiveWriter
	}{{name: "default"}, {name: "duckdb", value: HostedLiveWriterDuckDB}} {
		t.Run(writer.name, func(t *testing.T) {
			t.Parallel()
			checkHostedFlushConcurrency(t, writer.value)
		})
	}
}

func checkHostedFlushConcurrency(t *testing.T, writer HostedLiveWriter) {
	t.Helper()
	const concurrency = 6
	fixture := nativeS3Fixture(t)
	config := hostedJourneyConfig(t, sharedPostgresDSN(t), fixture)
	config.HostedLiveWriter = writer
	config.HostedFlushConcurrency = concurrency
	config.HostedFlushInterval = time.Second
	config.DuckLake.MaxOpenProjects = concurrency
	buffer := defaultBufferConfig(config)
	wantConcurrent := concurrency
	if writer == "" {
		// Trigger a direct cycle immediately and hold it while other projects queue.
		buffer.ProjectMaxEvents = 1
		wantConcurrent = 1
	}
	worker, err := open(config, buffer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := worker.Close(); err != nil {
			t.Error("close hosted worker", err)
		}
	})
	// Hold each buffer worker after it acquires its PostgreSQL project session.
	entered, resume := make(chan struct{}, concurrency), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	flusher := worker.hosted.flusher
	begin := flusher.beginLiveFlush
	flusher.beginLiveFlush = func() func() {
		end := begin()
		select {
		case entered <- struct{}{}:
		case <-resume:
		}
		<-resume
		return end
	}
	host := httptest.NewServer(worker.Handler())
	t.Cleanup(host.Close)

	type testProject struct{ id, token, event string }
	var projects [concurrency]testProject
	for i := range projects {
		name := fmt.Sprintf("flush project %d", i+1)
		id, token := sharedJourneyProject(t, host.URL, defaultTenantID, name)
		projects[i] = testProject{id: id, token: token, event: name}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	enteredCount := 0
	for i, project := range projects {
		body := fmt.Sprintf(`{"type":"track","message_id":"one","name":%q,"actor_id":"test"}`, project.event)
		ack := sharedJourneyNative(t, host.URL, project.token, body, http.StatusOK)
		if ack["durability"] != "buffered" || ack["received"] != float64(1) {
			t.Fatalf("expected one buffered event for project %s, got %v", project.id, ack)
		}
		if writer == "" && i == 0 {
			select {
			case <-entered:
				enteredCount++
			case <-ctx.Done():
				t.Fatal("first project did not start its direct flush")
			}
		}
	}
	for ; enteredCount < wantConcurrent; enteredCount++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatalf("%d of %d live flushes acquired a project session together", enteredCount, wantConcurrent)
		}
	}
	if writer == "" {
		if snapshot := worker.hosted.buffer.Snapshot(); snapshot.Events != concurrency || snapshot.Inflight != 1 {
			t.Fatalf("direct flush did not leave the later projects queued: %+v", snapshot)
		}
	}
	release()

	commitCtx, stop := context.WithTimeout(t.Context(), 45*time.Second)
	defer stop()
	if err := worker.hosted.buffer.Drain(commitCtx); err != nil {
		t.Fatal("drain hosted buffer", err)
	}
	for _, project := range projects {
		pitrAssertEvent(t, host.URL, project.id, adminToken, project.event)
		key := lakeapi.ProjectWriteKey{SourceID: worker.lake.Config.SharedSourceID, ProjectID: project.id}
		scope, err := worker.lake.LookupHostedProjectExisting(commitCtx, key)
		if err != nil {
			t.Fatal(err)
		}
		proofs, err := worker.lake.PendingNativeEffects(commitCtx, scope, 0, 2)
		if err != nil || len(proofs.Evidence) != 1 || proofs.Evidence[0].AcceptedLive != 1 {
			t.Fatalf("expected one committed live event for project %s, got %+v (%v)", project.id, proofs, err)
		}
		proof := proofs.Evidence[0]
		seq, hash, err := flusher.publisher.checkpoint(commitCtx, scope, defaultTenantID)
		if err != nil || seq != proof.Sequence || hash != proof.ProofFingerprint {
			t.Fatalf("project %s publication checkpoint %d/%s does not match commit %d/%s (%v)",
				project.id, seq, hash, proof.Sequence, proof.ProofFingerprint, err)
		}
	}
}
