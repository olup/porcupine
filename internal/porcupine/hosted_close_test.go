package porcupine

import (
	"context"
	"database/sql"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/catalog"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/query"
)

func TestSharedHostedCloseDrainsBufferBeforeStuckAnalytics(t *testing.T) {
	t.Parallel()
	flushed := make(chan acceptance.FlushBatch, 4)
	lifetime, stopBuffer := context.WithCancel(context.Background())
	t.Cleanup(stopBuffer)
	buffer, err := acceptance.NewBuffer(lifetime, testBufferConfig(), func(ctx context.Context, batch acceptance.FlushBatch) error {
		// A flush still in progress when Close returns is lost with the process.
		time.Sleep(200 * time.Millisecond)
		flushed <- batch
		return nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buffer.Accept(t.Context(), testBufferBatch(t, "project", 3), acceptance.Peer{}, false); err != nil {
		t.Fatal(err)
	}
	_, s, _ := sharedQueryTestFixture(t)
	s.hosted = &hostedRuntime{buffer: buffer, stopBuffer: stopBuffer, nativeGrace: 100 * time.Millisecond}
	// A read that ignores cancellation remains active during Close.
	native, _, release, err := s.holdQuery(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	started := time.Now()
	err = s.Close()
	elapsed := time.Since(started)
	select {
	case batch := <-flushed:
		if batch.ProjectID != "project" || len(batch.Events) != 3 {
			t.Fatal("drain flushed the wrong batch", batch.ProjectID, len(batch.Events))
		}
	default:
		t.Fatal("close returned before flushing buffered events behind a stuck analytical call", err)
	}
	if err == nil || !strings.Contains(err.Error(), "analytics execution is still active") {
		t.Fatal("close hid a native call that is still running", err)
	}
	if elapsed > 5*time.Second {
		t.Fatal("close waited without a bound for a stuck analytical call", elapsed)
	}
	select {
	case <-native.Done():
	default:
		t.Fatal("drain did not cancel the analytical call")
	}
	if snapshot := buffer.Snapshot(); snapshot.Events != 0 || !snapshot.Stopped {
		t.Fatal("buffer retained events after close", snapshot)
	}
	if _, err := buffer.Accept(t.Context(), testBufferBatch(t, "project", 1), acceptance.Peer{}, false); err == nil {
		t.Fatal("closed worker admitted new events")
	}
}

func TestSharedHostedCloseDrainsBufferBeforeWaitingForCatalogRefresh(t *testing.T) {
	t.Parallel()
	_, s, _ := sharedQueryTestFixture(t)
	store, err := lakeapi.NewDuckLake(lakeapi.DuckLakeConfig{
		Directory: filepath.Join(t.TempDir(), "lake"), MemoryLimitMB: 64, Threads: 1, MaxOpenProjects: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	s.lake = store
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, release, err := store.LeaseProject(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	release()
	if _, err := s.control.ExecContext(ctx, `INSERT INTO catalog_refresh_state(project_id,eligible_at_ms) VALUES('a',0)`); err != nil {
		t.Fatal(err)
	}

	refreshEntered := make(chan context.Context, 1)
	releaseRefresh, resumeRefresh := context.WithCancel(t.Context())
	defer resumeRefresh()
	held := false
	refresh := catalog.Start(s.control, store, s.queries, time.Now, func(ctx context.Context, tx *sql.Tx, project string) error {
		// The background refresh has finished its native read and still owns
		// its publication transaction. Simulate a callback slow to return.
		if !held {
			held = true
			refreshEntered <- ctx
			<-releaseRefresh.Done()
		}
		return lockHostedControlProject(ctx, tx, project)
	})
	s.eventCatalogRefresh = refresh
	t.Cleanup(func() {
		refresh.Stop()
		<-refresh.Done()
	})
	var publication context.Context
	select {
	case publication = <-refreshEntered:
	case <-ctx.Done():
		t.Fatal("catalog refresh did not reach publication", ctx.Err())
	}

	lifetime, stopBuffer := context.WithCancel(context.Background())
	defer stopBuffer()
	releaseFlush, resumeFlush := context.WithCancel(t.Context())
	defer resumeFlush()
	flushStarted := make(chan struct{})
	flushed := make(chan time.Time, 1)
	buffer, err := acceptance.NewBuffer(lifetime, testBufferConfig(), func(_ context.Context, batch acceptance.FlushBatch) error {
		close(flushStarted)
		<-releaseFlush.Done()
		if batch.ProjectID != "a" || len(batch.Events) != 1 {
			t.Error("drain flushed the wrong batch", batch.ProjectID, len(batch.Events))
		}
		flushed <- time.Now()
		return nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = buffer.Accept(ctx, testBufferBatch(t, "a", 1), acceptance.Peer{}, false); err != nil {
		t.Fatal(err)
	}
	const grace = 100 * time.Millisecond
	s.hosted = &hostedRuntime{buffer: buffer, stopBuffer: stopBuffer, nativeGrace: grace}
	type closeResult struct {
		err error
		at  time.Time
	}
	closed := make(chan closeResult, 1)
	go func() {
		err := s.Close()
		closed <- closeResult{err: err, at: time.Now()}
	}()
	select {
	case <-flushStarted:
	case got := <-closed:
		t.Fatal("close returned before draining accepted events", got.err)
	case <-ctx.Done():
		t.Fatal("in-flight catalog refresh prevented the ingest drain from starting")
	}
	select {
	case <-publication.Done():
	default:
		t.Fatal("drain did not cancel the active catalog refresh")
	}
	select {
	case <-refresh.Done():
		t.Fatal("catalog refresh reported completion while publication was held")
	case <-time.After(2 * grace):
	}
	resumeFlush()
	var got closeResult
	select {
	case got = <-closed:
	case <-ctx.Done():
		t.Fatal("close did not bound the wait for the catalog refresh")
	}
	select {
	case at := <-flushed:
		if got.at.Sub(at) < grace {
			t.Fatal("close spent the catalog return grace before the ingest drain finished")
		}
	default:
		t.Fatal("close returned before the ingest drain finished")
	}
	if got.err == nil || !strings.Contains(got.err.Error(), "hosted catalog refresh is still running") {
		t.Fatal("close hid the catalog refresh that is still running", got.err)
	}
	if snapshot := buffer.Snapshot(); snapshot.Events != 0 || !snapshot.Stopped {
		t.Fatal("buffer retained events after close", snapshot)
	}
	resumeRefresh()
	select {
	case <-refresh.Done():
	case <-ctx.Done():
		t.Fatal("catalog refresh did not return after publication resumed")
	}
}

// heldNativeQuery keeps a real project engine lease and DuckDB connection, as
// a native call blocked in I/O would, until the test resumes it.
type heldNativeQuery struct {
	query.HostedReader
	store   *lakeapi.DuckLakeStore
	project string
	entered chan struct{}
	resume  chan struct{}
}

func (q *heldNativeQuery) Query(ctx context.Context, project, sql string, parameters map[string]string, limits lakeapi.QueryExecutionLimits) (lakeapi.AnalyticsResult, error) {
	if project != q.project {
		return q.HostedReader.Query(ctx, project, sql, parameters, limits)
	}
	p, release, err := q.store.LeaseProject(context.Background(), project)
	if err != nil {
		close(q.entered)
		return lakeapi.AnalyticsResult{}, err
	}
	defer release()
	conn, err := p.DB.Conn(context.Background())
	if err != nil {
		close(q.entered)
		return lakeapi.AnalyticsResult{}, err
	}
	defer conn.Close()
	close(q.entered)
	<-q.resume
	return lakeapi.AnalyticsResult{}, lakeapi.DuckLakeQueryError(ctx, ctx.Err())
}

func TestSharedHostedCloseFlushesBehindStuckNativeQuery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	a, b := hostedDrainReaderPair(t)
	stopHostedUsageLoops(a)
	project, ingest := sharedJourneyProject(t, a.host.URL, defaultTenantID, "Stuck query drain")
	other, otherIngest := sharedJourneyProject(t, a.host.URL, defaultTenantID, "Second drained project")
	hostedCleanupWrite(t, a.service, project, "warm")
	_, reader := sharedJourneyKey(t, b.host.URL, project, []string{"events:read"})
	_, otherReader := sharedJourneyKey(t, b.host.URL, other, []string{"events:read"})
	stuck := &heldNativeQuery{HostedReader: a.service.hostedReader, store: a.service.hosted.native, project: project, entered: make(chan struct{}), resume: make(chan struct{})}
	a.service.hostedReader = stuck
	unblocked := false
	unblock := func() {
		if !unblocked {
			unblocked = true
			close(stuck.resume)
		}
	}
	t.Cleanup(unblock)
	// Keep accepted events in memory until shutdown starts the drain.
	buffer := a.service.hosted.buffer
	response := httptest.NewRecorder()
	request := httptest.NewRequest("POST", "/api/v1/projects/"+project+"/query", strings.NewReader(`{"sql":"SELECT count(*) FROM events"}`))
	request.Header.Set("Authorization", "Bearer "+adminToken)
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.service.Handler().ServeHTTP(response, request)
	}()
	select {
	case <-stuck.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("query did not enter the simulated native call")
	}
	first := sharedJourneyNative(t, a.host.URL, ingest, `{"type":"track","message_id":"behind-stuck-query","name":"drained","actor_id":"test","timestamp":"2020-01-01T12:00:00Z"}`, 200)
	second := sharedJourneyNative(t, a.host.URL, otherIngest, `{"type":"track","message_id":"other-project","name":"drained","actor_id":"test","timestamp":"2020-01-01T12:00:00Z"}`, 200)
	if snapshot := buffer.Snapshot(); snapshot.Events != 2 {
		t.Fatal("events were not held in the buffer", snapshot)
	}
	started := time.Now()
	err := a.service.Close()
	// The process exits once Close returns, so the flush must be complete here.
	if snapshot := buffer.Snapshot(); snapshot.Events != 0 || !snapshot.Stopped {
		t.Fatal("close returned before the buffer drain committed", snapshot, err)
	}
	if elapsed := time.Since(started); elapsed > hostedDrainTimeout {
		t.Fatal("close did not bound the stuck analytical call", elapsed)
	}
	if err == nil || !strings.Contains(err.Error(), "analytics execution is still active") {
		t.Fatal("close hid a native call that is still running", err)
	}
	if err := a.service.control.PingContext(t.Context()); err != nil {
		t.Fatal("close discarded the permit keeper's PostgreSQL pool", err)
	}
	for _, target := range []struct {
		project, key string
		ack          map[string]any
	}{{project, reader, first}, {other, otherReader, second}} {
		want := target.ack["receipts"].([]any)[0].(map[string]any)["uuid"].(string)
		waitHostedRemoteQueryUUIDs(t, b.service, func() []string {
			result := sharedJourneyQuery(t, b.host.URL, target.project, target.key, "SELECT uuid FROM events WHERE event='drained'", 200)
			return hostedEventUUIDs(result["result"].(map[string]any)["data"].([]any))
		}, want)
	}
	unblock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("returned native call retained its HTTP scope")
	}
	if active := a.service.queries.Status().Active; active != 0 {
		t.Fatal("returned native call stayed active", active)
	}
}
