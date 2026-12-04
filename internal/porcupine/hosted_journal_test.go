package porcupine

import (
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/syncx"
)

func TestHostedJournalExclusiveAndBoundToSource(t *testing.T) {
	t.Parallel()
	if !syncx.FileLockSupported() {
		t.Skip("worker journal requires flock")
	}
	path := filepath.Join(t.TempDir(), "worker", "queue.sqlite")
	db, unlock, err := openHostedJournal(t.Context(), path, "first")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := openHostedJournal(t.Context(), path, "first"); err == nil {
		t.Fatal("a second worker acquired the same journal")
	}
	for pragma, expected := range map[string]string{"journal_mode": "wal", "synchronous": "2"} {
		var value string
		if err := db.QueryRow("PRAGMA " + pragma).Scan(&value); err != nil || value != expected {
			t.Errorf("%s=%q, want %q: %v", pragma, value, expected, err)
		}
	}
	_ = db.Close()
	unlock()
	if _, _, err := openHostedJournal(t.Context(), path, "different"); err == nil {
		t.Fatal("journal reopened against another shared source")
	}
	db, unlock, err = openHostedJournal(t.Context(), path, "first")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unlock(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(func() { _ = db.Close() })
}

func TestHostedJournalRestoresSplitBatches(t *testing.T) {
	t.Parallel()
	if !syncx.FileLockSupported() {
		t.Skip("worker journal requires flock")
	}
	path := filepath.Join(t.TempDir(), "queue.sqlite")
	cfg := acceptance.DefaultBufferConfig()
	cfg.ProjectMaxEvents = 9
	cfg.FlushInterval = time.Hour
	start := func(ctx context.Context, write acceptance.FlushFunc) *acceptance.Buffer {
		t.Helper()
		db, unlock, err := openHostedJournal(ctx, path, "source")
		if err != nil {
			t.Fatal(err)
		}
		buffer, err := acceptance.NewJournalBuffer(ctx, ctx, cfg, write, nil, nil, db, unlock)
		if err != nil {
			_ = db.Close()
			unlock()
			t.Fatal(err)
		}
		return buffer
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	started := make(chan acceptance.FlushBatch, 1)
	first := start(ctx, func(ctx context.Context, batch acceptance.FlushBatch) error {
		if batch.CanSplit() {
			return acceptance.ErrBatchTooLarge
		}
		started <- batch
		<-ctx.Done()
		return ctx.Err()
	})
	properties := `{ "section": "welcome" }`
	for _, id := range []string{"one", "two", "three"} {
		batch := acceptance.Batch{ProjectID: "project", Events: []acceptance.Input{
			{Event: eventapi.Event{ProjectID: "project", UUID: id, Event: "click", Properties: []byte(properties)}},
		}}
		if _, err := first.Accept(t.Context(), batch, acceptance.Peer{}, true); err != nil {
			t.Fatal(err)
		}
	}
	var left acceptance.FlushBatch
	select {
	case left = <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("did not split the journaled requests")
	}
	stop()
	deadline, finish := context.WithTimeout(t.Context(), 5*time.Second)
	defer finish()
	if err := first.Drain(deadline); err == nil || deadline.Err() != nil {
		t.Fatalf("expected a stopped worker with pending batches: %v", err)
	}
	replayed := make(chan acceptance.FlushBatch, 3)
	second := start(deadline, func(_ context.Context, batch acceptance.FlushBatch) error {
		replayed <- batch
		return nil
	})
	if err := second.Drain(deadline); err != nil {
		t.Fatal(err)
	}
	if len(replayed) != 2 {
		t.Fatal("recovery did not preserve the two sealed children")
	}
	firstChild, secondChild := <-replayed, <-replayed
	if firstChild.ID != left.ID || secondChild.ID == firstChild.ID {
		t.Fatal("recovery changed sealed batch identity")
	}
	var order []string
	for _, batch := range []acceptance.FlushBatch{firstChild, secondChild} {
		for _, ev := range batch.Events {
			order = append(order, ev.Input.Event.UUID)
			if string(ev.Input.Event.Properties) != properties {
				t.Fatal("recovery changed raw properties")
			}
		}
	}
	if got := strings.Join(order, ","); got != "one,two,three" {
		t.Fatal("recovery changed request order or count", got)
	}
}

func TestDuckLakeS3SharedPostgresHostedJournalCrashRecovery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	runHostedJournalCrashRecovery(t, false)
}

func TestDuckLakeS3SharedPostgresHostedJournalWriterSwitch(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	runHostedJournalCrashRecovery(t, true)
}

func runHostedJournalCrashRecovery(t *testing.T, switchWriter bool) {
	t.Helper()
	fixture := nativeS3Fixture(t)
	dsn := sharedPostgresDSN(t)
	server := filepath.Join(t.TempDir(), "porcupine-server")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", server, "./cmd/porcupine")
	build.Dir, build.Env = "../..", append(os.Environ(), "CGO_ENABLED=1")
	if result, err := build.CombinedOutput(); err != nil {
		t.Fatal("build server", err, string(result))
	}
	journal := filepath.Join(t.TempDir(), "worker.sqlite")
	launch := func(interval string, writer HostedLiveWriter) *sharedJourneyProcess {
		t.Helper()
		return startHostedProfileBinary(t, server, dsn, t.TempDir(), fixture, func(config map[string]any) {
			acceptance := map[string]string{"mode": "durable", "flush_interval": interval}
			if writer != "" {
				acceptance["live_writer"] = string(writer)
			}
			config["acceptance"] = acceptance
			config["storage"].(map[string]string)["journal"] = journal
		})
	}
	interval := "30s"
	if switchWriter {
		interval = "1s"
	}
	first := launch(interval, HostedLiveWriterDuckDB)
	project, ingest := sharedJourneyProject(t, first.origin, defaultTenantID, "persistent worker")
	other, otherIngest := sharedJourneyProject(t, first.origin, defaultTenantID, "other project")
	_, reader := sharedJourneyKey(t, first.origin, project, []string{"events:read"})
	_, otherReader := sharedJourneyKey(t, first.origin, other, []string{"events:read"})
	control, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	usageIs := func(want int) bool {
		t.Helper()
		var first, second int
		err := control.QueryRow(`SELECT coalesce(sum(live_events) FILTER (WHERE project_id=$1),0),
coalesce(sum(live_events) FILTER (WHERE project_id=$2),0) FROM usage_rollups`, project, other).Scan(&first, &second)
		if err != nil {
			t.Fatal(err)
		}
		return first == want && second == want
	}
	wait := func(description string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(25 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatal(description)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	const history = `{"type":"track","message_id":"baseline","name":"baseline event","actor_id":"test","timestamp":"2020-01-01T12:00:00Z"}`
	if switchWriter {
		for _, key := range []string{ingest, otherIngest} {
			sharedJourneyNative(t, first.origin, key, history, 200)
		}
		wait("DuckDB seed events did not publish", func() bool { return usageIs(1) })
		// Finish seed recovery before restarting. Otherwise it can hold a project
		// lock when the direct writer tries to flush both restored lots together.
		wait("DuckDB seed recovery did not finish", func() bool {
			var pending bool
			if err := control.QueryRow(`SELECT EXISTS(
SELECT 1 FROM hosted_recovery_pending WHERE project_id IN ($1,$2))`, project, other).Scan(&pending); err != nil {
				t.Fatal(err)
			}
			return !pending
		})
		first.stopProcess(t, false)
		first = launch("30s", HostedLiveWriterDuckDB)
	}

	input := `[
		{"type":"track","message_id":"replay","name":"journal event","actor_id":"test","timestamp":"2020-01-01T12:00:00Z"},
		{"type":"track","message_id":"replay-sibling","name":"journal sibling","actor_id":"test","timestamp":"2020-01-01T12:00:00Z"}
	]`
	schema := sharedJourneyHTTP(t, first.origin, "GET", "/ingest/v1/schema", "", nil, nil, 200)
	description := schema["x-porcupine-acknowledgment"].(map[string]any)
	if description["durability"] != "durable" || len(description["receipt_fields"].([]any)) != 2 {
		t.Fatal("native discovery did not describe hosted durable admission", description)
	}
	for _, key := range []string{ingest, ingest, otherIngest} {
		ack := sharedJourneyNative(t, first.origin, key, input, 200)
		receipts := ack["receipts"].([]any)
		if ack["durability"] != "durable" || ack["received"] != float64(2) || ack["duplicates"] != nil || len(receipts) != 2 ||
			len(receipts[0].(map[string]any)) != 2 || len(receipts[1].(map[string]any)) != 2 {
			t.Fatal("hosted acknowledgment was not journaled", ack)
		}
	}
	pending, published := 3, 2
	wantNames := []string{"journal event", "journal sibling"}
	if switchWriter {
		for _, key := range []string{ingest, otherIngest} {
			sharedJourneyNative(t, first.origin, key, history, 200)
		}
		pending, published = 5, 3
		wantNames = append([]string{"baseline event"}, wantNames...)
	}
	first.stopProcess(t, true)

	db, err := openLocalSQLite(journal)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var rows, completeBatches int
	if err := db.QueryRow(`SELECT count(*),sum(json_array_length(CAST(payload AS TEXT))=2) FROM requests WHERE batch_id IS NULL`).Scan(&rows, &completeBatches); err != nil || rows != pending || completeBatches != 3 {
		t.Fatalf("after SIGKILL before native flush, pending rows = %d, complete two-event batches = %d: %v", rows, completeBatches, err)
	}
	// Hold the journal at the exact boundary after publication.
	if _, err := db.Exec(`CREATE TRIGGER hold_ack BEFORE DELETE ON requests BEGIN SELECT RAISE(FAIL, 'test crash boundary'); END`); err != nil {
		t.Fatal(err)
	}

	schemas := make(map[string]string, 2)
	replayWriter := HostedLiveWriterDuckDB
	if switchWriter {
		replayWriter = ""
		var source string
		if err := control.QueryRow(`SELECT value FROM metadata WHERE key='shared_source_id'`).Scan(&source); err != nil {
			t.Fatal(err)
		}
		// Savepoints can give rows different xmin values inside one commit.
		// Capture the top-level transaction ID on each catalog insertion.
		if _, err := control.Exec(`CREATE TABLE direct_live_test_xacts (catalog text, snapshot bigint, xid xid8);
CREATE FUNCTION direct_live_test_capture() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO direct_live_test_xacts VALUES (TG_TABLE_SCHEMA, NEW.snapshot_id, pg_current_xact_id());
 RETURN NEW;
END $$`); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{project, other} {
			schema := lakeapi.SharedNativeSchema(lakeapi.SharedNativeCatalogID(source, id))
			schemas[id] = schema
			if _, err := control.Exec(`CREATE TRIGGER test_capture_live_snapshot AFTER INSERT ON ` + schema +
				`.ducklake_snapshot FOR EACH ROW EXECUTE FUNCTION direct_live_test_capture()`); err != nil {
				t.Fatal(err)
			}
		}
	}
	second := launch("1s", replayWriter)
	defer second.stopProcess(t, true)
	wait("recovered lots were not published", func() bool { return usageIs(published) })
	if switchWriter {
		catalogTransaction := func(project string) string {
			t.Helper()
			schema := schemas[project]
			var xid string
			err := control.QueryRow(`SELECT s.xid::text FROM direct_live_test_xacts s
JOIN `+schema+`.ducklake_data_file d ON d.begin_snapshot=s.snapshot
JOIN `+schema+`.ducklake_table t USING (table_id)
WHERE s.catalog=$1 AND t.table_name='current_events' ORDER BY s.snapshot LIMIT 1`, schema).Scan(&xid)
			if err != nil {
				t.Fatal("read current_events snapshot transaction:", err)
			}
			return xid
		}
		first, second := catalogTransaction(project), catalogTransaction(other)
		if first != second {
			t.Fatalf("catalog snapshots committed in different PostgreSQL transactions: %s vs %s", first, second)
		}
	}
	var sealed int
	if err := db.QueryRow("SELECT count(DISTINCT batch_id) FROM requests").Scan(&sealed); err != nil || sealed != 2 {
		t.Fatalf("published lots were not retained for replay: %d: %v", sealed, err)
	}
	second.stopProcess(t, true)
	if _, err := db.Exec("DROP TRIGGER hold_ack"); err != nil {
		t.Fatal(err)
	}

	third := launch("1s", HostedLiveWriterDuckDB)
	wait("replayed lots were not removed after native publication", func() bool {
		if err := db.QueryRow("SELECT count(*) FROM requests").Scan(&rows); err != nil {
			t.Fatal(err)
		}
		return rows == 0
	})
	if !usageIs(published) {
		t.Fatal("replay duplicated published usage")
	}
	if switchWriter {
		for _, key := range []string{ingest, otherIngest} {
			sharedJourneyNative(t, third.origin, key, `{"type":"track","message_id":"rollback","name":"rollback event","actor_id":"test"}`, 200)
		}
		wait("new DuckDB writes did not publish after switching back", func() bool { return usageIs(published + 1) })
		wantNames = append(wantNames, "rollback event")
	}
	for _, scope := range []struct{ project, key string }{{project, reader}, {other, otherReader}} {
		result := sharedJourneyQuery(t, third.origin, scope.project, scope.key, "SELECT project_id,event FROM events ORDER BY event", 200)
		data := result["result"].(map[string]any)["data"].([]any)
		var names []string
		for _, value := range data {
			row := value.(map[string]any)
			if row["project_id"] != scope.project {
				t.Fatalf("project %s returned a foreign event: %v", scope.project, row)
			}
			names = append(names, row["event"].(string))
		}
		if !slices.Equal(names, wantNames) {
			t.Fatalf("replay lost or duplicated events for %s: got %v, want %v", scope.project, names, wantNames)
		}
	}
}
