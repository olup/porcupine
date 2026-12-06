package lake

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestQueryOwnedNoticeRetainsLocalDeltaPredecessor(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cache := &queryOwnedMetadata{
		projects: make(map[string]*queryOwnedEntry), pending: make(map[string]*queryOwnedHydration),
		prefetch: make(chan struct{}), demand: make(chan struct{}), ctx: ctx, interval: time.Second,
	}
	t.Cleanup(func() {
		cancel()
		cache.workers.Wait()
	})
	s := &DuckLakeStore{queryOwned: cache, Remote: &DuckLakeObjectStore{}}
	scope := func(project string) HostedProjectScope {
		key := ProjectWriteKey{SourceID: "source", ProjectID: project}
		return HostedProjectScope{Key: key, CatalogID: SharedNativeCatalogID(key.SourceID, project), StreamID: "stream"}
	}
	selected, sibling, cold := scope("selected"), scope("sibling"), scope("cold")
	before := directSnapshot{id: 5, time: time.Now(), nextCatalogID: 1}
	after := before
	after.id++
	after.time = after.time.Add(time.Second)
	publish := func(scope HostedProjectScope) *queryOwnedEntry {
		head := hostedQueryHead{scope: scope, snapshot: before.id, witness: before}
		entry := &queryOwnedEntry{head: head, manifest: &queryOwnedManifest{head: head}, checked: time.Now()}
		if err := cache.publishLocked(scope.Key.ProjectID, entry); err != nil {
			t.Fatal(err)
		}
		return entry
	}
	initial := publish(selected)
	peer := publish(sibling)
	s.noticeQueryOwnedHead(cold, after.id)
	s.prefetchQueryOwnedManifest(cold)
	s.refreshQueryOwnedAfterCommit(cold)
	s.publishQueryOwnedDelta(queryOwnedDelta{scope: cold, before: before, after: after})
	if cache.pending["cold"] != nil || cache.projects["cold"] != nil {
		t.Fatal("untracked project was admitted without a query")
	}
	s.noticeQueryOwnedHead(selected, after.id)
	if cache.get("selected") != nil {
		t.Fatal("known superseded head remains admissible")
	}
	cache.mu.Lock()
	entry, job := cache.projects["selected"], cache.pending["selected"]
	cache.mu.Unlock()
	if entry.manifest != initial.manifest || job == nil || job.snapshot != after.id {
		t.Fatal("notice lost the predecessor or failed to queue the new head")
	}
	s.publishQueryOwnedDelta(queryOwnedDelta{scope: selected, before: before, after: after})
	if got := cache.get("selected"); got == nil || got.head.snapshot != after.id {
		t.Fatal("local exact delta did not publish after notice")
	}
	s.noticeQueryOwnedHead(selected, before.id)
	cache.mu.Lock()
	current := cache.projects["selected"]
	peerUnchanged := cache.projects["sibling"] == peer
	cache.mu.Unlock()
	if current.generation == initial.generation || !peerUnchanged {
		t.Fatal("selected update failed to publish or changed the sibling")
	}
	s.noticeQueryOwnedHead(HostedProjectScope{Key: selected.Key}, -2)
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.projects["selected"] != nil || cache.pending["selected"] != nil {
		t.Fatal("terminal notice retained a manifest or scheduled a doomed hydration")
	}
	if cache.projects["sibling"] != peer {
		t.Fatal("terminal notice evicted the sibling")
	}
}

func TestQueryOwnedPollWithNoTrackedProjects(t *testing.T) {
	t.Parallel()
	// A nil registry proves the empty poll never opens PostgreSQL.
	heads, err := (&DuckLakeStore{}).pollQueryOwnedHeads(t.Context(), nil)
	if err != nil || len(heads) != 0 {
		t.Fatalf("empty poll: %v, %v", heads, err)
	}
}

func TestSharedNativeRegistryQueryHeadNotifications(t *testing.T) {
	t.Parallel()
	db, dsn := registryTestDB(t)
	ctx := t.Context()
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Model a running installation that predates notices, including an
	// existing hosted stream with its previous bookkeeping trigger.
	for i, step := range nativeRegistrySteps[:len(nativeRegistrySteps)-1] {
		exec(step)
		exec(`INSERT INTO pc_native_registry_version VALUES(1,$1) ON CONFLICT(id) DO UPDATE SET version=excluded.version`, i+1)
	}
	exec(`INSERT INTO pc_native_sources(source_id,fingerprint) VALUES('source','binding')`)
	createCatalog := func(project string) HostedProjectScope {
		t.Helper()
		const source, stream = "source", "stream"
		catalog := SharedNativeCatalogID(source, project)
		schema := SharedNativeSchema(catalog)
		exec(`INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready) VALUES($1,$2,$3,1)`, source, project, catalog)
		exec(`INSERT INTO pc_native_hosted_streams
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,generation,state,next_effect_seq,ack_effect_seq,identity_ready)
VALUES($1,$2,$3,$4,0,'',0,'open',0,0,true)`, source, project, catalog, stream)
		exec(fmt.Sprintf(`CREATE SCHEMA %s;
CREATE TABLE %s.ducklake_snapshot(snapshot_id bigint);
CREATE TABLE %s.ducklake_snapshot_changes(author text,commit_extra_info text);
CREATE TABLE %s.ducklake_metadata(key text,value text)`, schema, schema, schema, schema))
		exec(`SELECT pc_native_install_hosted_commit_trigger($1)`, schema)
		return HostedProjectScope{Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: catalog, StreamID: stream}
	}
	existing := createCatalog("existing")
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	future := createCatalog("future")
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	if _, err = conn.Exec(ctx, "LISTEN pc_native_query_head"); err != nil {
		t.Fatal(err)
	}
	expect := func(wantScope HostedProjectScope, wantHead int64) {
		t.Helper()
		wait, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		n, err := conn.WaitForNotification(wait)
		if err != nil {
			t.Fatal(err)
		}
		scope, head, ok := parseQueryOwnedNotice(n.Payload)
		if !ok || scope != wantScope || head != wantHead {
			t.Fatalf("notice = %v %d %t, want %v %d", scope, head, ok, wantScope, wantHead)
		}
	}
	for _, scope := range []HostedProjectScope{existing, future} {
		schema := SharedNativeSchema(scope.CatalogID)
		insert := "INSERT INTO " + schema + ".ducklake_snapshot VALUES($1)"
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, insert, 9); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		exec(insert, 10)
		expect(scope, 10) // rollback emitted no notice
		exec("INSERT INTO " + schema + ".ducklake_metadata VALUES('option','new')")
		expect(scope, -1)
	}
	// A replayed bookkeeping cutover may leave both query triggers in place.
	// Rebind them to the current stream rather than failing on a duplicate
	// trigger or retaining the old stream's identity.
	schema := SharedNativeSchema(existing.CatalogID)
	exec("DROP TRIGGER pc_native_hosted_commit ON " + schema + ".ducklake_snapshot_changes")
	exec(`UPDATE pc_native_hosted_streams SET stream_id='replacement' WHERE project_id='existing'`)
	expect(HostedProjectScope{Key: existing.Key}, -1)
	existing.StreamID = "replacement"
	exec(`SELECT pc_native_install_hosted_commit_trigger($1)`, schema)
	exec("INSERT INTO " + schema + ".ducklake_snapshot VALUES(11)")
	expect(existing, 11)
	exec("INSERT INTO " + schema + ".ducklake_metadata VALUES('another_option','new')")
	expect(existing, -1)

	exec(`UPDATE pc_native_hosted_streams SET state='sealed',sealed_effect_seq=0 WHERE project_id='existing'`)
	expect(HostedProjectScope{Key: existing.Key}, -2)
	exec(`UPDATE pc_native_projects SET deleted=1 WHERE project_id='future'`)
	expect(HostedProjectScope{Key: future.Key}, -2)
}
