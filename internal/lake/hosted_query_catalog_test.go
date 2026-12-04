package lake

import (
	"database/sql"
	"fmt"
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
	mirror, err := newHostedQueryMirror(metadata, source, "fixture", true, store.Remote.projectPath, hostedQueryMirrorOptions{dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mirror.close)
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
	write(`CREATE TABLE lake.current_events(id BIGINT, kind VARCHAR, obsolete VARCHAR); CREATE TABLE lake.native_commit_proofs(id BIGINT)`)
	write(`INSERT INTO lake.current_events VALUES (1,'live','preserved'), (2,'remove',NULL), (3,'live',NULL); INSERT INTO lake.native_commit_proofs VALUES (1)`)
	write(`ALTER TABLE lake.current_events RENAME COLUMN obsolete TO retained`)
	write(`ALTER TABLE lake.current_events SET PARTITIONED BY (kind)`)
	if _, err := metadata.ExecContext(ctx, `UPDATE `+schema+`.ducklake_metadata SET value=$1 WHERE key='data_path'`, store.Remote.projectPath(project)); err != nil {
		t.Fatal(err)
	}
	openReader := func(image *hostedQueryMetadata) *sql.DB {
		t.Helper()
		reader := open("ducklake", "httpfs")
		if err := attachHostedQueryMetadata(ctx, reader, image, false); err != nil {
			t.Fatal("attach writable metadata", err)
		}
		attach := fmt.Sprintf(`ATTACH %s AS lake (READ_ONLY, METADATA_CATALOG 'query_metadata', METADATA_SCHEMA 'main',
 DATA_PATH %s, OVERRIDE_DATA_PATH true, CREATE_IF_NOT_EXISTS false, AUTOMATIC_MIGRATION false,
 DUCKLAKE_VERSION '1.1', DATA_INLINING_ROW_LIMIT 0, ENCRYPTED true, META_ENCRYPTION_KEY %s)`,
			LakeLiteral("ducklake:"+image.path), LakeLiteral(directory), LakeLiteral(image.key))
		if _, err := reader.ExecContext(ctx, attach); err != nil {
			t.Fatal("attach encrypted mirror", err)
		}
		image.db = reader
		return reader
	}
	lease := func(force bool) *hostedQueryMetadata {
		t.Helper()
		image, release, err := mirror.get(ctx, project, force)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(release)
		return image
	}
	check := func(reader *sql.DB, query string, expected int64) {
		t.Helper()
		var got int64
		if err := reader.QueryRowContext(ctx, query).Scan(&got); err != nil || got != expected {
			t.Fatalf("%s = %d, want %d, error %v", query, got, expected, err)
		}
	}

	// Creating the metadata mirror requires no access to the data files.
	if err := os.Rename(directory, directory+"-hidden"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Rename(directory+"-hidden", directory) })
	old := lease(false)
	reader := openReader(old)
	initialSnapshot := old.head.snapshot
	if err := os.Rename(directory+"-hidden", directory); err != nil {
		t.Fatal(err)
	}
	check(reader, `SELECT sum(id) FROM lake.current_events`, 6)
	check(reader, `SELECT count(*) FROM lake.current_events WHERE retained='preserved'`, 1)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_column WHERE column_name='obsolete'`, 0)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_schema_versions`, 0)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_snapshot`, 1)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_snapshot_changes`, 0)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_data_file d JOIN query_metadata.ducklake_table t USING(table_id) WHERE t.table_name='native_commit_proofs'`, 0)

	write(`DELETE FROM lake.current_events WHERE id=2`)
	write(`INSERT INTO lake.current_events VALUES (8,'new',NULL)`)
	if stillOld := lease(false); stillOld != old {
		t.Fatal("an ordinary read refreshed the project without a poll")
	}
	refreshed := lease(true)
	if refreshed != old || refreshed.head.snapshot <= initialSnapshot {
		t.Fatal("the forced probe did not advance the existing catalog")
	}
	check(reader, `SELECT sum(id) FROM lake.current_events`, 12)
	check(reader, `SELECT sum(id) FROM lake.current_events WHERE kind='new'`, 8)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_file_partition_value`, 1)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_delete_file WHERE encryption_key IS NOT NULL`, 1)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_data_file WHERE encryption_key IS NOT NULL`, 2)

	write(`INSERT INTO lake.current_events VALUES (9,'new',NULL)`)
	if _, err := metadata.ExecContext(ctx, `ALTER TABLE `+schema+`.ducklake_sort_expression ADD COLUMN unsupported_type NUMERIC`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mirror.get(ctx, project, true); err == nil {
		t.Fatal("refresh accepted unsupported metadata")
	}
	if _, _, err := mirror.get(ctx, project, false); err == nil {
		t.Fatal("ordinary lease admitted a previously rejected catalog")
	}
	if _, err := metadata.ExecContext(ctx, `ALTER TABLE `+schema+`.ducklake_sort_expression DROP COLUMN unsupported_type`); err != nil {
		t.Fatal(err)
	}
	if recovered := lease(true); recovered != old {
		t.Fatal("a rolled-back metadata refresh replaced the catalog")
	}
	check(reader, `SELECT sum(id) FROM lake.current_events`, 21)

	write(`CALL ducklake_rewrite_data_files('lake','current_events',delete_threshold=>0)`)
	mirror.poll(ctx)
	afterRewrite := lease(false)
	if afterRewrite != old {
		t.Fatal("rewrite replaced the catalog")
	}
	check(reader, `SELECT sum(id) FROM lake.current_events`, 21)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_delete_file`, 0)
	check(reader, `SELECT count(*) FROM query_metadata.ducklake_data_file`, 3)

	// A cold engine can reopen the current local catalog with PostgreSQL offline.
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	afterRewrite.db = nil
	if err := metadata.Close(); err != nil {
		t.Fatal(err)
	}
	if got := lease(false); got != afterRewrite {
		t.Fatal("metadata mirror changed after closing PostgreSQL")
	}
	reader = openReader(afterRewrite)
	check(reader, `SELECT sum(id) FROM lake.current_events`, 21)
}
