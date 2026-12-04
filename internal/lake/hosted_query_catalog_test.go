package lake

import (
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/olup/porcupine/internal/event"
)

func TestHostedQueryMetadataBudget(t *testing.T) {
	t.Parallel()
	rows := hostedQueryMetadataBudget{rows: hostedQueryMaxMetadataRows - 1}
	if !rows.add(nil) || rows.add(nil) {
		t.Fatal("row limit did not accept exactly its capacity")
	}
	bytes := hostedQueryMetadataBudget{bytes: hostedQueryMaxMetadataBytes - 2}
	if !bytes.add([][]byte{{1}, nil, {2}}) || bytes.add([][]byte{{3}}) {
		t.Fatal("byte limit did not accept exactly its capacity")
	}
}

func TestSharedHostedQueryCatalogRefresh(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	dsn := sharedPostgresDSN(t)
	metadata, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = metadata.Close() })
	if err := migrateNativeRegistry(ctx, metadata); err != nil {
		t.Fatal(err)
	}
	source, project, stream := event.NewID(), "query-catalog", event.NewID()
	catalogID := SharedNativeCatalogID(source, project)
	schema := SharedNativeSchema(catalogID)
	store := &DuckLakeStore{
		SharedCatalog: metadata,
		Config:        DuckLakeConfig{PostgresURL: dsn, SharedSourceID: source, MetadataTimeoutSeconds: 10, Encrypted: true},
		Remote:        &DuckLakeObjectStore{Namespace: "native/" + source + "/", Config: DuckLakeS3Config{Bucket: "fixture"}},
		registry:      &postgresNativeRegistry{db: metadata, source: source, fingerprint: "fixture"},
	}
	store.queryImages, err = newHostedQueryImages(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	image := store.queryImages.allocate()
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO pc_native_sources(source_id,fingerprint,encrypted) VALUES($1,'fixture',true)`, []any{source}},
		{`INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready) VALUES($1,$2,$3,1)`, []any{source, project, catalogID}},
		{`INSERT INTO pc_native_hosted_streams VALUES($1,$2,$3,$4,0,'',0,'open',0,0,NULL,true,NULL)`, []any{source, project, catalogID, stream}},
	} {
		if _, err := metadata.ExecContext(ctx, stmt.sql, stmt.args...); err != nil {
			t.Fatal(err)
		}
	}
	open := func(extensions ...string) *sql.DB {
		t.Helper()
		db, err := openDuckDB(ctx, "?async_threads=0", extensions...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if _, err := db.ExecContext(ctx, `SET threads=1; LOAD ducklake; LOAD httpfs`); err != nil {
			t.Fatal(err)
		}
		return db
	}
	writer := open("ducklake", "httpfs", "postgres")
	if _, err := writer.ExecContext(ctx, `LOAD postgres`); err != nil {
		t.Fatal(err)
	}
	if err := store.ConfigureSharedPostgres(ctx, writer); err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	write := func(query string) {
		t.Helper()
		if _, err := writer.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	write(store.sharedNativeAttach(directory, catalogID, true))
	write(`CREATE TABLE lake.current_events(id BIGINT, kind VARCHAR); CREATE TABLE lake.native_commit_proofs(id BIGINT)`)
	write(`INSERT INTO lake.current_events VALUES (1,'live'), (2,'remove'), (3,'live'); INSERT INTO lake.native_commit_proofs VALUES (1)`)
	write(`ALTER TABLE lake.current_events SET PARTITIONED BY (kind)`)
	if _, err := metadata.ExecContext(ctx, `UPDATE `+schema+`.ducklake_metadata SET value=$1 WHERE key='data_path'`, store.Remote.projectPath(project)); err != nil {
		t.Fatal(err)
	}
	latest := func() hostedQueryHead {
		t.Helper()
		head, err := store.lookupHostedQueryHead(ctx, project)
		if err != nil {
			t.Fatal(err)
		}
		return head
	}
	old := latest()
	reader := open("ducklake", "httpfs")
	// Move the data out of reach while attaching. The initial mirror only reads PostgreSQL.
	if err := os.Rename(directory, directory+"-hidden"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Rename(directory+"-hidden", directory) })
	catalog, err := newHostedQueryCatalog(ctx, reader, store, old, directory, nil, image)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(directory+"-hidden", directory); err != nil {
		t.Fatal(err)
	}
	check := func(query string, expected int64) {
		t.Helper()
		var got int64
		if err := reader.QueryRowContext(ctx, query).Scan(&got); err != nil || got != expected {
			t.Fatalf("%s = %d, want %d, error %v", query, got, expected, err)
		}
	}
	check(`SELECT sum(id) FROM lake.current_events`, 6)
	check(`SELECT count(*) FROM query_metadata.ducklake_snapshot`, 1)
	check(`SELECT count(*) FROM query_metadata.ducklake_snapshot_changes`, 0)
	check(`SELECT count(*) FROM query_metadata.ducklake_data_file d JOIN query_metadata.ducklake_table t USING(table_id) WHERE t.table_name='native_commit_proofs'`, 0)
	const definitionOID = `SELECT table_oid FROM duckdb_tables() WHERE database_name='query_metadata' AND table_name='ducklake_table'`
	var retainedDefinition int64
	if err := reader.QueryRowContext(ctx, definitionOID).Scan(&retainedDefinition); err != nil {
		t.Fatal(err)
	}
	write(`DELETE FROM lake.current_events WHERE id=2`)
	stale := latest()
	write(`INSERT INTO lake.current_events VALUES (8,'new')`)
	if stale.witness.nextFileID <= old.witness.nextFileID {
		t.Fatal("test needs a stale head that would otherwise qualify for refresh")
	}
	if err := catalog.refresh(ctx, reader, stale); !errors.Is(err, errHostedQueryCatalog) {
		t.Fatalf("stale snapshot refresh returned %v", err)
	}
	check(`SELECT sum(id) FROM lake.current_events`, 6)
	if err := catalog.refresh(ctx, reader, latest()); err != nil {
		t.Fatal(err)
	}
	check(`SELECT sum(id) FROM lake.current_events`, 12)
	check(`SELECT sum(id) FROM lake.current_events WHERE kind='new'`, 8)
	check(`SELECT count(*) FROM query_metadata.ducklake_file_partition_value`, 1)
	check(`SELECT count(*) FROM query_metadata.ducklake_delete_file WHERE encryption_key IS NOT NULL`, 1)
	check(`SELECT count(*) FROM query_metadata.ducklake_data_file WHERE encryption_key IS NOT NULL`, 2)
	write(`INSERT INTO lake.current_events VALUES (9,'new')`)
	if _, err := metadata.ExecContext(ctx, `ALTER TABLE `+schema+`.ducklake_sort_expression ADD COLUMN unsupported_type NUMERIC`); err != nil {
		t.Fatal(err)
	}
	if err := catalog.refresh(ctx, reader, latest()); err == nil {
		t.Fatal("refresh accepted unsupported metadata")
	}
	check(`SELECT sum(id) FROM lake.current_events`, 12)
	if _, err := metadata.ExecContext(ctx, `ALTER TABLE `+schema+`.ducklake_sort_expression DROP COLUMN unsupported_type`); err != nil {
		t.Fatal(err)
	}
	if err := catalog.refresh(ctx, reader, latest()); err != nil {
		t.Fatal(err)
	}
	check(`SELECT sum(id) FROM lake.current_events`, 21)
	beforeRewrite := latest()
	write(`CALL ducklake_rewrite_data_files('lake','current_events',delete_threshold=>0)`)
	afterRewrite := latest()
	if afterRewrite.snapshot <= beforeRewrite.snapshot {
		t.Fatal("test did not rewrite an active file")
	}
	if err := catalog.refresh(ctx, reader, afterRewrite); err != nil {
		t.Fatal(err)
	}
	check(`SELECT sum(id) FROM lake.current_events`, 21)
	check(`SELECT count(*) FROM query_metadata.ducklake_delete_file`, 0)
	check(`SELECT count(*) FROM query_metadata.ducklake_data_file`, 3)
	check(definitionOID, retainedDefinition)

	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	image.head, image.clone = catalog.head, catalog.clone
	image.basePath, image.rebase = catalog.basePath, true
	store.queryImages.keep(image)
	// A cold image match must not borrow a PostgreSQL connection.
	if err := metadata.Close(); err != nil {
		t.Fatal(err)
	}
	reader = open("ducklake", "httpfs")
	if _, err := newHostedQueryCatalog(ctx, reader, store, afterRewrite, directory, nil, store.queryImages.take(project)); err != nil {
		t.Fatal("reattach encrypted DuckLake catalog", err)
	}
	check(`SELECT sum(id) FROM lake.current_events`, 21)
	check(`SELECT count(*) FROM query_metadata.ducklake_data_file`, 3)
	t.Run("encrypted image WAL", func(t *testing.T) {
		t.Parallel()
		testHostedQueryCatalogImageRoundTrip(t, true)
	})
}
