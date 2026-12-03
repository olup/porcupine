package lake

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHostedCleanupHorizonGuard(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	policy := DuckLakeConfig{SnapshotRetention: 7 * 24 * time.Hour, CleanupGrace: 240 * time.Hour,
		RestoreWindow: 168 * time.Hour, RestoreMaxReaderTime: time.Hour, RestoreSafetyMargin: 24 * time.Hour}
	recent, old := now.Add(-time.Hour), now.Add(-30*24*time.Hour)
	for _, test := range []struct {
		name   string
		change func(*DuckLakeConfig)
		floor  time.Time
		file   time.Time
	}{
		{name: "grace limits deletion", floor: recent, file: now.Add(-240 * time.Hour)},
		{name: "older floor limits deletion", floor: old, file: old},
		{name: "grace below window, readers and margin", change: func(c *DuckLakeConfig) { c.CleanupGrace = 192 * time.Hour }, floor: recent},
		{name: "missing restore window", change: func(c *DuckLakeConfig) { c.RestoreWindow = 0 }, floor: recent},
		{name: "missing reader time", change: func(c *DuckLakeConfig) { c.RestoreMaxReaderTime = 0 }, floor: recent},
		{name: "missing safety margin", change: func(c *DuckLakeConfig) { c.RestoreSafetyMargin = 0 }, floor: recent},
		{name: "cleanup disabled", change: func(c *DuckLakeConfig) { c.DisableCleanup = true }, floor: recent},
		{name: "unverified floor"},
		{name: "future floor", floor: now.Add(time.Second)},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			config := policy
			if test.change != nil {
				test.change(&config)
			}
			snapshots, files, err := HostedCleanupHorizon(config, now, test.floor)
			if test.file.IsZero() {
				if !errors.Is(err, ErrHostedCleanupGuard) || !snapshots.IsZero() || !files.IsZero() {
					t.Fatalf("guard permitted cleanup: %v %v %v", snapshots, files, err)
				}
				return
			}
			if err != nil || !files.Equal(test.file) || !snapshots.Equal(now.Add(-config.SnapshotRetention)) {
				t.Fatalf("horizon snapshots=%v files=%v err=%v, want files %v", snapshots, files, err, test.file)
			}
		})
	}
}

func TestDuckLakeS3SharedPostgresHostedCleanupBatches(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	dsn, fixture := sharedPostgresDSN(t), nativeS3Fixture(t)
	upstream, err := url.Parse(fixture.storage.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(upstream)
	forward.Transport = fixture.client.Options().HTTPClient.(*http.Client).Transport
	var observe atomic.Bool
	var failLast atomic.Bool
	var singleDeletes atomic.Int64
	batches := make(chan []string, 8)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !observe.Load() {
			forward.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, ".parquet") && !r.URL.Query().Has("uploadId") {
			singleDeletes.Add(1)
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
			body, err := io.ReadAll(r.Body)
			var request struct {
				Keys []string `xml:"Object>Key"`
			}
			if err != nil || xml.Unmarshal(body, &request) != nil {
				http.Error(w, "invalid DeleteObjects request", http.StatusBadRequest)
				return
			}
			select {
			case batches <- request.Keys:
			default:
				http.Error(w, "unexpected DeleteObjects requests", http.StatusBadRequest)
				return
			}
			if len(request.Keys) == 1 && failLast.CompareAndSwap(true, false) {
				w.Header().Set("Content-Type", "application/xml")
				io.WriteString(w, `<DeleteResult><Error><Key>`)
				xml.EscapeText(w, []byte(request.Keys[0]))
				io.WriteString(w, `</Key><Code>AccessDenied</Code></Error></DeleteResult>`)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(proxy.Close)
	proxied := fixture
	proxied.storage.Endpoint, proxied.storage.CACertFile = proxy.URL, ""
	store, _, config := openSharedNativeStores(t, dsn, proxied)
	ctx := t.Context()
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "cleanup-batches"}
	scope, err := store.InitializeHostedProject(ctx, key)
	s3FixtureError(t, fixture, "initialize hosted project", err)
	coordinator := directLiveTestCoordinator(t, store.SharedCatalog)
	session := acquireFenceSession(t, coordinator, key)
	defer session.Release()
	fence := session.Fence(scope.StreamID)
	s3FixtureError(t, fixture, "advance cleanup fixture fence", store.AdvanceWriteFence(ctx, fence))
	for _, marker := range []string{"one", "two", "three"} {
		s3FixtureError(t, fixture, "write compactable file", fenceWitnessTx(ctx, store.Projects[key.ProjectID], fence, marker, nil, nil, nil))
	}
	prefix := store.Remote.ProjectPrefix(key.ProjectID)
	headsPrefix := prefix + "main/heads/"
	inputs := fixture.keys(t, headsPrefix)
	neighbor := store.Remote.ProjectPrefix("neighbor") + "kept.parquet"
	fixture.put(t, neighbor, "neighbor")
	started := time.Now()
	now := started.Add(time.Hour)
	prepareDirectLiveTestCleanup(t, store, key)
	store.Config.SnapshotRetention = 2 * time.Hour
	err = store.runHostedMaintenance(ctx, session, func(ctx context.Context, p *ProjectLake, fence ProjectWriteFence, _ HostedProjectScope) error {
		var stats DuckLakeMaintenanceStats
		if err := p.hostedMaintenanceStatement(ctx, session, fence, "CALL ducklake_merge_adjacent_files('lake',max_compacted_files=>1)", false, &stats); err != nil {
			return err
		}
		return p.hostedMaintenanceStatement(ctx, session, fence, "CALL ducklake_expire_snapshots('lake',older_than=>TIMESTAMPTZ "+LakeLiteral(now.UTC().Format(time.RFC3339Nano))+")", true, &stats)
	})
	s3FixtureError(t, fixture, "compact files and expire old snapshots", err)
	schedule := SharedNativeSchema(scope.CatalogID) + ".ducklake_files_scheduled_for_deletion"
	countScheduled := func() (count int) {
		t.Helper()
		s3FixtureError(t, fixture, "count scheduled files", store.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM `+schedule).Scan(&count))
		return count
	}
	old := countScheduled()
	if len(inputs) < 2 || old < len(inputs) {
		t.Fatalf("expected compaction inputs on the deletion schedule, got %d from %v", old, inputs)
	}
	// Merge and expiry can schedule files in separate transactions. Put them
	// in one group, then add absent keys to exercise the S3 request limit.
	_, err = store.SharedCatalog.ExecContext(ctx, `UPDATE `+schedule+` SET schedule_start=(SELECT max(schedule_start) FROM `+schedule+`)`)
	s3FixtureError(t, fixture, "combine fixture schedule groups", err)
	const total = 1001
	_, err = store.SharedCatalog.ExecContext(ctx, `WITH batch AS (SELECT max(data_file_id) AS last_id, min(schedule_start) AS started FROM `+schedule+`)
INSERT INTO `+schedule+` (data_file_id,path,path_is_relative,schedule_start)
SELECT last_id+i, 'absent-' || i || '.parquet', true, started FROM batch, generate_series(1,$1::bigint) i`, total-old)
	s3FixtureError(t, fixture, "seed oversized schedule group", err)
	observe.Store(true)
	stats, err := store.CleanupHostedProject(ctx, session, now, now)
	if err != nil || stats.FilesDeleted != 0 {
		t.Fatalf("witness pass deleted files: %+v, %v", stats, err)
	}
	stats, err = store.CleanupHostedProject(ctx, session, now, started)
	if !errors.Is(err, ErrHostedCleanupGuard) || stats.FilesDeleted != 0 || len(batches) != 0 || singleDeletes.Load() != 0 {
		t.Fatalf("restore guard: got %d bulk and %d single deletes, stats %+v, error %v", len(batches), singleDeletes.Load(), stats, err)
	}
	checkRequests := func() {
		t.Helper()
		if len(batches) != 2 || singleDeletes.Load() != 0 {
			t.Fatalf("got %d bulk and %d single deletes, want two bulk deletes", len(batches), singleDeletes.Load())
		}
		first, second := <-batches, <-batches
		if len(first) != 1000 || len(second) != 1 {
			t.Fatalf("DeleteObjects batch sizes = %d, %d", len(first), len(second))
		}
		keys := append(first, second...)
		for _, key := range keys {
			if !strings.HasPrefix(key, prefix) {
				t.Fatalf("DeleteObjects escaped the compacted project's prefix: %q", key)
			}
		}
		for _, input := range inputs {
			if !slices.Contains(keys, input) {
				t.Fatalf("DeleteObjects omitted compaction input %q", input)
			}
		}
	}
	failLast.Store(true)
	stats, err = store.CleanupHostedProject(ctx, session, now, now)
	if scheduled := countScheduled(); err == nil || !strings.Contains(err.Error(), "AccessDenied") || stats.FilesDeleted != 0 || scheduled != total {
		t.Fatalf("after per-object failure, got %d scheduled files, stats %+v, error %v", scheduled, stats, err)
	}
	checkRequests()
	stats, err = store.CleanupHostedProject(ctx, session, now, now)
	if err != nil || stats.FilesDeleted != total || countScheduled() != 0 {
		t.Fatalf("cleanup retry did not drain the schedule: %+v, %v", stats, err)
	}
	checkRequests()
	if remaining := fixture.keys(t, headsPrefix); len(remaining) != 1 || slices.Contains(inputs, remaining[0]) {
		t.Fatalf("expected only the compacted output, got %v", remaining)
	}
	if keys := fixture.keys(t, neighbor); !slices.Equal(keys, []string{neighbor}) {
		t.Fatalf("cleanup removed a neighboring object: %v", keys)
	}
}
