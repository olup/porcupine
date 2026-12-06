package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPreparedImportPUTSlotsLeaveRoomForLive(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan string, 8)
	var inflight, peak atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if !strings.Contains(r.URL.Path, "live") {
			n := inflight.Add(1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			defer inflight.Add(-1)
		}
		started <- r.URL.Path
		if !strings.Contains(r.URL.Path, "live") {
			<-ctx.Done()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	defer cancel()
	remote, err := newDuckLakeObjectStore(ctx, DuckLakeS3Config{
		Bucket: "bucket", Prefix: "archive", Region: "us-east-1", Endpoint: server.URL, RequestTimeoutSeconds: 5,
		AccessKeyID: "test-id", SecretAccessKey: "test-secret", UsePathStyle: true,
	}, "53618192-534e-44cd-8faf-d47d100b138c")
	if err != nil {
		t.Fatal(err)
	}
	defer remote.transport.CloseIdleConnections()
	s := &DuckLakeStore{directPUTSlots: make(chan struct{}, 3), importPUTSlots: make(chan struct{}, 2)}
	newUpload := func(prefix string, count int, limited bool) *directGroupUpload {
		u := &directGroupUpload{catalog: &directCatalog{remote: remote}, putCtx: ctx, results: make([]directGroupPUTResult, count)}
		if limited {
			u.putSlots = s.importPUTSlots
		}
		for i := range count {
			u.files = append(u.files, directFile{data: []byte("test"), size: 4})
			u.intent.Keys = append(u.intent.Keys, fmt.Sprintf("%s-%d", prefix, i))
		}
		return u
	}
	first, second := newUpload("first", 3, true), newUpload("second", 3, true)
	live := newUpload("live", 1, false)
	var done = make(chan struct{}, 3)
	launch := func(u *directGroupUpload) {
		go func() {
			s.runDirectGroupPUTs([]*directGroupUpload{u})
			done <- struct{}{}
		}()
	}
	launch(first)
	launch(second)
	// Do not let the test finish before workers drain, including on failure.
	launched := 2
	defer func() {
		cancel()
		for range launched {
			<-done
		}
		if len(s.importPUTSlots) != 0 || len(s.directPUTSlots) != 0 {
			t.Error("cancellation leaked PUT slots")
		}
	}()
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("import PUTs did not start")
		}
	}
	launch(live)
	launched++
	select {
	case path := <-started:
		if !strings.Contains(path, "live") {
			t.Fatal("import took reserved live slot", path)
		}
	case <-ctx.Done():
		t.Fatal("live could not upload while import waves were active")
	}
	if peak.Load() != 2 || len(s.importPUTSlots) != 2 {
		t.Fatalf("import cap not enforced: peak=%d slots=%d", peak.Load(), len(s.importPUTSlots))
	}
}

func TestSharedNativePreparedImportUploadWaves(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, registry := directUploadTestStore(t)
	scope, _ := directUploadTestProject(t, s, registry, "waves")
	if _, err := registry.db.ExecContext(ctx, `INSERT INTO pc_native_hosted_streams
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,generation,state,next_effect_seq,ack_effect_seq,identity_ready)
VALUES($1,$2,$3,$4,0,'',0,'open',0,0,true)`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID); err != nil {
		t.Fatal(err)
	}
	late := make(chan struct{}, 2)
	earlyStarted := make(chan struct{})
	var overlapped atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		key := strings.TrimPrefix(r.URL.Path, "/fixture/")
		var state string
		if err := registry.db.QueryRowContext(r.Context(), `SELECT state FROM pc_native_direct_uploads WHERE source_id=$1 AND project_id=$2 AND object_key=$3`, scope.Key.SourceID, scope.Key.ProjectID, key).Scan(&state); err != nil || state != "started" {
			t.Error("PUT lacked prior exact ledger authorization", state, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if strings.Contains(key, "import_file_heads") {
			close(earlyStarted)
			select {
			case <-late:
			case <-r.Context().Done():
			}
		} else {
			select {
			case <-earlyStarted:
				overlapped.Store(true)
				late <- struct{}{}
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	remote, err := newDuckLakeObjectStore(ctx, DuckLakeS3Config{
		Bucket: "fixture", Prefix: "test", Region: "us-east-1", Endpoint: server.URL, RequestTimeoutSeconds: 5,
		AccessKeyID: "test-id", SecretAccessKey: "test-secret", UsePathStyle: true,
	}, scope.Key.SourceID)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.transport.CloseIdleConnections()
	s.Remote = remote
	s.directPUTSlots = make(chan struct{}, directGroupUploadWorkers)
	s.importPUTSlots = make(chan struct{}, preparedImportPUTWorkers)
	c := newPeriodParquetCatalog(t)
	c.remote, c.dataPath = remote, remote.projectPath(scope.Key.ProjectID)
	for _, table := range c.tables {
		table.path = c.dataPath + table.name + "/"
	}
	c.tables["import_file_heads"] = &directTable{name: "import_file_heads", path: c.dataPath + "import_file_heads/", columns: []directColumn{{id: 1, name: "cursor", kind: "varchar"}}}
	head, err := c.stage(ctx, "import_file_heads", [][]any{{"cursor"}})
	if err != nil {
		t.Fatal(err)
	}
	p := &PreparedImportChunk{catalog: c, key: ImportChunkKey{Scope: scope, PolicyVersion: 2}, tenant: "tenant"}
	accepted := []PreparedLakeProjection{periodParquetProjection(t, 1, time.January, 1, "a")}
	if err := s.prepareImportPeriodUpload(ctx, p, []directFile{head}, accepted); err != nil {
		t.Fatal(err)
	}
	if !overlapped.Load() || len(p.files) != 3 || len(p.upload.keys) != len(p.files) {
		t.Fatal("waves failed to overlap or omitted inventory", overlapped.Load(), len(p.files), len(p.upload.keys))
	}
	var count, expirations int
	if err := registry.db.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT prepared_until) FROM pc_native_direct_uploads WHERE attempt_id=$1 AND state='uploaded'`, p.upload.attempt).Scan(&count, &expirations); err != nil || count != len(p.files) || expirations != 1 {
		t.Fatal("waves do not share one uploaded inventory and expiry", count, expirations, err)
	}
	// A partial attempt must not be usable for installation. After rollback,
	// the complete attempt still installs atomically.
	owner := acquireFenceSession(t, directLiveTestCoordinator(t, registry.db), scope.Key)
	defer owner.Release()
	if _, err := registry.db.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET prepared_until=clock_timestamp()-INTERVAL '1 second' WHERE attempt_id=$1 AND object_key=$2`, p.upload.attempt, p.upload.keys[0]); err != nil {
		t.Fatal(err)
	}
	if err := owner.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return claimPreparedImportUpload(ctx, tx, scope, p.upload)
	}); !errors.Is(err, ErrImportPreparationStale) {
		t.Fatal("expired first wave did not reject whole attempt", err)
	}
	newKey := strings.Replace(p.upload.keys[0], ".parquet", "-delete.parquet", 1)
	next := preparedImportUpload{attempt: p.upload.attempt, keys: []string{newKey}}
	if err := registry.registerPreparedImportUploadBatch(ctx, scope, "tenant", 0, next, p.upload.keys); !errors.Is(err, ErrImportPreparationStale) {
		t.Fatal("expired attempt could register a late wave", err)
	}
	if err := registry.db.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1`, p.upload.attempt).Scan(&count); err != nil || count != len(p.upload.keys) {
		t.Fatal("failed claim changed inventory or late wave was registered", count, err)
	}
	// Restore the expiry only as a test fixture; the full claim succeeds.
	if _, err := registry.db.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET prepared_until=clock_timestamp()+INTERVAL '1 minute' WHERE attempt_id=$1`, p.upload.attempt); err != nil {
		t.Fatal(err)
	}
	if err := owner.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return claimPreparedImportUpload(ctx, tx, scope, p.upload)
	}); err != nil {
		t.Fatal("complete two-wave upload inventory could not be claimed", err)
	}
}
