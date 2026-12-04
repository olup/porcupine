package lake

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestDuckLakeS3SharedPostgresDirectCatalogVersion(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "catalog-version"}
	scope, err := reader.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := writer.SharedCatalog.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	catalog, err := openDirectCatalog(ctx, writer, scope, tx, nil)
	if err != nil {
		t.Fatal("DuckLake 1.1 compatibility", err)
	}
	for _, version := range []string{"1.0", "1.2"} {
		if _, err := tx.ExecContext(ctx, catalog.sql(`UPDATE meta.ducklake_metadata SET value=$1 WHERE scope IS NULL AND key='version'`), version); err != nil {
			t.Fatal(err)
		}
		_, err := openDirectCatalog(ctx, writer, scope, tx, nil)
		if reason := DirectLiveFallbackReason(err); reason != directFallbackVersion {
			t.Fatalf("DuckLake %s fallback = %q: %v", version, reason, err)
		}
	}
}

func TestDuckLakeS3SharedPostgresDirectCatalogBatch(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "catalog-batch"}
	scope, err := reader.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	db := writer.SharedCatalog
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var stats DirectLiveCycleStats
	c, err := openDirectCatalog(ctx, writer, scope, tx, &stats)
	if err != nil {
		t.Fatal(err)
	}
	if stats.AttemptedPGStatements != 2 {
		t.Fatalf("catalog layout used %d statements, want 2", stats.AttemptedPGStatements)
	}
	firstID := c.snapshot.nextFileID
	commit := func(files []directFile, deletes []directDelete, statements int64) int64 {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		c.tx = tx
		c.snapshot, err = c.latest(ctx)
		if err != nil {
			t.Fatal(err)
		}
		stats.AttemptedPGStatements = 0
		if err := c.commitSnapshot(ctx, files, deletes); err != nil {
			t.Fatal(err)
		}
		if stats.AttemptedPGStatements != statements {
			t.Fatalf("catalog statements = %d, want %d", stats.AttemptedPGStatements, statements)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return c.snapshot.id + 1
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	file := func(table *directTable, path string, rows int64, partition ...string) directFile {
		return directFile{table: table, path: path, rows: rows, size: rows * 100, footer: 25, groups: 1,
			partitions: partition, stats: make([]directColumnStats, len(table.columns))}
	}
	events := c.tables["current_events"]
	a := file(events, "a", 4, "2026", "1")
	b := file(events, "b", 5, "2026", "2")
	d := file(events, "d", 6, "2026", "3")
	e := file(events, "e", 7, "2026", "4")
	head := file(c.tables["heads"], "head", 22)
	minimum, maximum := "13", "23"
	b.stats[0] = directColumnStats{size: 50, nulls: 1, min: &minimum, max: &maximum}
	a.id, b.id, d.id, e.id = firstID, firstID+2, firstID+3, firstID+4
	seed := commit([]directFile{a, head, b, d, e}, nil, 2)
	deletion := func(target directFile, path string, begin int64, rows int64, replaces ...directFile) directDelete {
		return directDelete{target: target, file: directFile{path: path, begin: begin, rows: rows, size: 100, footer: 25, groups: 1}, replaces: replaces}
	}
	old := commit(nil, []directDelete{
		deletion(a, "old-a", seed+1, 1), deletion(b, "old-b", seed+1, 1), deletion(d, "old-d", seed+1, 1),
	}, 3)
	oldA := directFile{id: firstID + 5, uri: "s3://bucket/project/old-a"}
	oldB := directFile{id: firstID + 6, uri: "s3://bucket/project/old-b"}
	latest := commit([]directFile{file(events, "new-1", 8, "2026", "5"), file(events, "new-2", 9, "2026", "6")}, []directDelete{
		deletion(a, "new-a", old, 2, oldA), deletion(b, "new-b", old, 3, oldB),
		{target: d, wholeFile: true}, deletion(e, "new-e", old+1, 1),
	}, 3)
	stale, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Rollback()
	c.tx = stale
	stats.AttemptedPGStatements = 0
	if err := c.commitSnapshot(ctx, []directFile{head}, nil); !errors.Is(err, errDirectSnapshotConflict) || stats.AttemptedPGStatements != 1 {
		t.Fatalf("stale catalog commit used %d statements: %v", stats.AttemptedPGStatements, err)
	}
	if err := stale.Rollback(); err != nil {
		t.Fatal(err)
	}
	expect := func(query string, want ...string) {
		t.Helper()
		if got := directLiveTestRows(t, db, c.sql(query)); !slices.Equal(got, want) {
			t.Fatalf("catalog rows = %v, want %v", got, want)
		}
	}
	expect(`SELECT concat_ws(':',d.path,d.row_id_start,d.record_count,d.end_snapshot,
 (SELECT string_agg(p.partition_value,',' ORDER BY p.partition_key_index)
  FROM meta.ducklake_file_partition_value p WHERE p.data_file_id=d.data_file_id))
FROM meta.ducklake_data_file d WHERE d.path IN ('a','head','b','d','e','new-1','new-2') ORDER BY d.data_file_id`,
		"a:0:4:2026,1", "head:0:22", "b:4:5:2026,2", fmt.Sprintf("d:9:6:%d:2026,3", latest), "e:15:7:2026,4", "new-1:22:8:2026,5", "new-2:30:9:2026,6")
	expect(`SELECT concat_ws(':',record_count,next_row_id,file_size_bytes) FROM meta.ducklake_table_stats
WHERE table_id=(SELECT table_id FROM meta.ducklake_table WHERE table_name='current_events' AND end_snapshot IS NULL)`, "33:39:3300")
	expect(fmt.Sprintf(`SELECT concat_ws(':',d.path,s.column_size_bytes,s.value_count,s.null_count,s.min_value,s.max_value,s.min_is_exact,s.max_is_exact)
FROM meta.ducklake_file_column_stats s JOIN meta.ducklake_data_file d USING(data_file_id,table_id)
WHERE d.path IN ('a','b') AND s.column_id=%d ORDER BY d.data_file_id`, events.columns[0].id), "a:0:4:0", "b:50:4:1:13:23:t:t")
	expect(`SELECT concat_ws(':',path,begin_snapshot,delete_count,partial_max,end_snapshot)
FROM meta.ducklake_delete_file WHERE path IN ('old-a','old-b','old-d','new-a','new-b','new-e') ORDER BY delete_file_id`,
		fmt.Sprintf("old-d:%d:1:%d", old, latest), fmt.Sprintf("new-a:%d:2:%d", old, latest),
		fmt.Sprintf("new-b:%d:3:%d", old, latest), fmt.Sprintf("new-e:%d:1", latest))
	expect(`SELECT path FROM meta.ducklake_files_scheduled_for_deletion
WHERE NOT path_is_relative AND path LIKE 's3://bucket/project/old-%' ORDER BY path`, oldA.uri, oldB.uri)
}

func TestDuckLakeS3SharedPostgresDirectCatalogSavepoint(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	db := writer.SharedCatalog
	coordinator := directLiveTestCoordinator(t, db)
	keys := []ProjectWriteKey{{SourceID: config.SharedSourceID, ProjectID: "a-rejected"}, {SourceID: config.SharedSourceID, ProjectID: "b-peer"}}
	scopes := make([]HostedProjectScope, len(keys))
	for i, key := range keys {
		var err error
		scopes[i], err = reader.InitializeHostedProject(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
	}
	snapshot := func(scope HostedProjectScope) int64 {
		t.Helper()
		catalog := directCatalog{meta: SharedNativeSchema(scope.CatalogID)}
		var value int64
		if err := db.QueryRowContext(ctx, catalog.sql(`SELECT max(snapshot_id) FROM meta.ducklake_snapshot`)).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	beforePeer := snapshot(scopes[1])
	beforeFiles := [][]string{directLiveTestParquetKeys(t, writer, keys[0].ProjectID), directLiveTestParquetKeys(t, writer, keys[1].ProjectID)}
	catalog := directCatalog{meta: SharedNativeSchema(scopes[0].CatalogID)}
	state := func() []string {
		t.Helper()
		return directLiveTestRows(t, db, catalog.sql(`SELECT concat_ws(':',
 (SELECT max(snapshot_id) FROM meta.ducklake_snapshot),
 (SELECT count(*) FROM meta.ducklake_snapshot_changes),
 (SELECT count(*) FROM meta.ducklake_data_file),
 (SELECT count(*) FROM meta.ducklake_table_column_stats))`))
	}
	beforeRejected := state()
	// This constraint fails file registration after the member claims a snapshot
	// and stages its proof.
	if _, err := db.ExecContext(ctx, catalog.sql(fmt.Sprintf(`ALTER TABLE meta.ducklake_data_file ADD CONSTRAINT fixture_reject_file
 CHECK (begin_snapshot <= %d)`, snapshot(scopes[0])))); err != nil {
		t.Fatal(err)
	}
	group := acquireDirectLiveTestGroup(t, coordinator, keys...)
	members := make([]DirectLiveMember, len(keys))
	for i, key := range keys {
		batch := LiveCommitBatch{ID: "catalog-savepoint", TenantID: "tenant", Scope: scopes[i], Inputs: []LiveCommitInput{
			newLiveInput(t, key.ProjectID, "page", "shared-uuid", "person", `{}`),
		}}
		batch.Inputs[0].AdmittedAt = writer.liveCommitTime()
		session := group.Session(key)
		members[i] = DirectLiveMember{Session: session, Batch: batch, Reservation: reserveDirectLiveTestIDs(t, session, batch),
			Authorize: authorizeDirectLiveTest,
			Stager:    &liveProofStager{objects: writer.Remote, attempt: session.Fence(scopes[i].StreamID).AcquisitionID}}
	}
	outcomes, _ := writer.CommitDirectLiveGroup(ctx, group, members)
	var pg *pgconn.PgError
	if outcomes[0].Result != nil || outcomes[0].FallbackReason != "" || !errors.As(outcomes[0].Err, &pg) || pg.Code != "23514" || pg.ConstraintName != "fixture_reject_file" {
		t.Fatalf("rejected member = %+v", outcomes[0])
	}
	if commit, ok := outcomes[1].Result.(CommittedLiveBatch); outcomes[1].Err != nil || !ok || !commit.Fresh || snapshot(scopes[1]) != beforePeer+1 {
		t.Fatalf("peer member = %+v", outcomes[1])
	}
	if got := state(); !slices.Equal(got, beforeRejected) {
		t.Fatalf("rejected catalog = %v, want %v", got, beforeRejected)
	}
	orphans := newDirectLiveTestParquetKeys(t, writer, keys[0].ProjectID, beforeFiles[0])
	registered := newDirectLiveTestParquetKeys(t, writer, keys[1].ProjectID, beforeFiles[1])
	if len(orphans) == 0 || len(registered) == 0 {
		t.Fatalf("staged files missing: rejected=%v peer=%v", orphans, registered)
	}
	releaseDirectLiveTestGroup(t, group)
	if _, err := db.ExecContext(ctx, catalog.sql(`ALTER TABLE meta.ducklake_data_file DROP CONSTRAINT fixture_reject_file`)); err != nil {
		t.Fatal(err)
	}
	assertDirectLiveTestOrphanCleanup(t, reader, coordinator, keys[0], orphans, registered)
}
