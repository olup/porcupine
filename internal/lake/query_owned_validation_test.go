package lake

import (
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/buildinfo"
)

func TestQueryOwnedEncryptionKeyLayout(t *testing.T) {
	t.Parallel()
	c := directCatalog{dataPath: "s3://bucket/project/"}
	table := queryOwnedTable{path: c.dataPath + "current_events/"}
	key := base64.StdEncoding.EncodeToString(make([]byte, 16))
	if _, err := queryOwnedObjectPath(&c, table, "file.parquet", true, 1, sql.NullString{String: key, Valid: true}, true); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{key + "\n", "envelope:" + key, base64.StdEncoding.EncodeToString(make([]byte, 17))} {
		_, err := queryOwnedObjectPath(&c, table, "file.parquet", true, 1, sql.NullString{String: invalid, Valid: true}, true)
		if !errors.Is(err, errQueryOwnedUnsupported) || strings.Contains(err.Error(), invalid) {
			t.Fatalf("invalid encryption key yielded %v", err)
		}
	}
}

func TestDuckLakeS3SharedPostgresQueryOwnedCatalogValidation(t *testing.T) {
	t.Parallel()
	skipInShort(t)

	ctx, writer, cold, config := sharedNativeStores(t)
	selected := newCompactionTestProject(t, writer, config.SharedSourceID, "marker-selected")
	sibling := newCompactionTestProject(t, writer, config.SharedSourceID, "marker-sibling")
	project := selected.Key.ProjectID
	writeQueryOwnedRound7(t, ctx, writer, project, queryOwnedRound7Seed, 0, 120, 7, time.Now().UTC(), project)
	writeQueryOwnedRound7(t, ctx, writer, project, `DELETE FROM lake.current_events WHERE id=2`)
	store := openQueryOwnedRound7Reader(t, config, true).store
	load := func(scope HostedProjectScope, previous *queryOwnedManifest, want error, detail string) *queryOwnedManifest {
		t.Helper()
		heads, err := store.checkQueryOwnedHeads(ctx, []HostedProjectScope{scope})
		if err != nil || len(heads) != 1 {
			t.Fatalf("lookup %s catalog head: %v, %v", scope.Key.ProjectID, heads, err)
		}
		m, err := store.loadQueryOwnedManifest(ctx, heads[0], previous)
		if !errors.Is(err, want) || (want == nil) != (m != nil) || detail != "" && !strings.Contains(err.Error(), detail) {
			t.Fatalf("load %s catalog returned manifest %t, %v, want %v (%s)", scope.Key.ProjectID, m != nil, err, want, detail)
		}
		return m
	}
	previous := load(selected, nil, nil, "")
	peer := load(sibling, nil, nil, "")
	exec := func(statement string) {
		t.Helper()
		if _, err := writer.SharedCatalog.ExecContext(ctx, compactionTestSQL(selected, statement)); err != nil {
			t.Fatal(err)
		}
	}
	const currentEventsFiles = ` WHERE end_snapshot IS NULL AND table_id=(SELECT table_id FROM meta.ducklake_table WHERE table_name='current_events' AND end_snapshot IS NULL)`
	for _, mutation := range []struct{ apply, reset, detail string }{
		{
			`UPDATE meta.ducklake_data_file SET mapping_id=0` + currentEventsFiles,
			`UPDATE meta.ducklake_data_file SET mapping_id=NULL` + currentEventsFiles,
			"mapped data file",
		},
		{
			`UPDATE meta.ducklake_data_file SET encryption_key='no-key'` + currentEventsFiles,
			`UPDATE meta.ducklake_data_file SET encryption_key=NULL` + currentEventsFiles,
			"file encryption mode",
		},
		{
			`UPDATE meta.ducklake_delete_file SET format='puffin'` + currentEventsFiles,
			`UPDATE meta.ducklake_delete_file SET format='parquet'` + currentEventsFiles,
			"delete file format",
		},
		{
			`CREATE TABLE meta.ducklake_inlined_delete_987 (file_id bigint, row_id bigint, begin_snapshot bigint)`,
			`DROP TABLE meta.ducklake_inlined_delete_987`,
			"inlined data or deletes",
		},
	} {
		exec(mutation.apply)
		load(selected, previous, errQueryOwnedUnsupported, mutation.detail)
		exec(mutation.reset)
	}
	load(selected, previous, nil, "")

	p, release, err := writer.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	write := func(statement string, args ...any) {
		t.Helper()
		if _, err := p.DB.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	write(`UPDATE lake.catalog_identity SET id=?`, sibling.CatalogID)
	load(selected, previous, errQueryOwnedIntegrity, "project catalog identity")
	write(`UPDATE lake.catalog_identity SET id=?`, selected.CatalogID)
	previous = load(selected, previous, nil, "")
	write(`INSERT INTO lake.catalog_identity VALUES (?)`, selected.CatalogID)
	load(selected, previous, errQueryOwnedIntegrity, "project catalog identity")
	write(`DELETE FROM lake.catalog_identity; INSERT INTO lake.catalog_identity VALUES (` + LakeLiteral(selected.CatalogID) + `)`)
	previous = load(selected, previous, nil, "")
	write(`UPDATE lake.schema_version SET version=?`, hostedLakeSchemaVersion+1)
	want := fmt.Sprintf("DuckLake catalog schema version %d is newer than Porcupine %s supports (%d); this database was upgraded by a newer Porcupine; restore the pre-upgrade recovery point or run the newer version", hostedLakeSchemaVersion+1, buildinfo.Version, hostedLakeSchemaVersion)
	snapshot := compactionTestSnapshot(t, writer, selected)
	if _, release, err := cold.LeaseProject(ctx, project); err == nil {
		release()
		t.Fatal("cold shared worker accepted the future catalog")
	} else if err.Error() != want {
		t.Fatalf("cold shared worker: got %v, want %q", err, want)
	}
	attached := openQueryOwnedRound7Reader(t, config, false)
	if _, release, err := attached.leaseDuckLakeQuery(ctx, project); err == nil {
		release()
		t.Fatal("hosted query attachment accepted the future catalog")
	} else if err.Error() != want {
		t.Fatalf("hosted query attachment: got %v, want %q", err, want)
	}
	want = "invalid query-owned catalog: " + want
	heads, err := store.checkQueryOwnedHeads(ctx, []HostedProjectScope{selected})
	if err != nil || len(heads) != 1 {
		t.Fatal("lookup future schema head", heads, err)
	}
	manifest, err := store.loadQueryOwnedManifest(ctx, heads[0], previous)
	if manifest != nil || !errors.Is(err, errQueryOwnedIntegrity) || err.Error() != want {
		t.Fatalf("future schema refusal: got manifest %t, %v, want %q", manifest != nil, err, want)
	}
	after, err := store.checkQueryOwnedHeads(ctx, []HostedProjectScope{selected})
	if err != nil || len(after) != 1 || !sameQueryOwnedHead(heads[0], after[0]) {
		t.Fatal("refusing future schema modified catalog head", after, err)
	}
	var stored int
	if err := p.DB.QueryRowContext(ctx, `SELECT version FROM lake.schema_version`).Scan(&stored); err != nil || stored != hostedLakeSchemaVersion+1 || compactionTestSnapshot(t, writer, selected) != snapshot {
		t.Fatal("refusing future schema modified catalog", stored, err)
	}
	write(`UPDATE lake.schema_version SET version=?`, hostedLakeSchemaVersion)
	load(selected, previous, nil, "")
	load(sibling, peer, nil, "")
}
