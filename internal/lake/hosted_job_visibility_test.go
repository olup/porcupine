package lake

import (
	"database/sql"
	"fmt"
	"reflect"
	"testing"

	"github.com/olup/porcupine/internal/testfixtures/postgresfixture"
)

func TestSharedPostgresHostedActiveFileCountsAcrossCatalogs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("pgx", postgresfixture.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, source := range []string{"source", "other"} {
		exec(`INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'fixture')`, source)
	}
	register := func(source, project string, ready, deleted int, files string) {
		t.Helper()
		catalog := SharedNativeCatalogID(source, project)
		exec(`INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready,deleted) VALUES($1,$2,$3,$4,$5)`,
			source, project, catalog, ready, deleted)
		schema := SharedNativeSchema(catalog)
		// Minimal DuckLake metadata for the count query: NULL end_snapshot
		// marks active data files. No event engines or object reads are needed.
		exec(fmt.Sprintf(`CREATE SCHEMA "%s"; CREATE TABLE "%s".ducklake_data_file(end_snapshot bigint)`, schema, schema))
		if files != "" {
			exec(fmt.Sprintf(`INSERT INTO "%s".ducklake_data_file VALUES %s`, schema, files))
		}
	}
	register("source", "one", 1, 0, "(NULL),(NULL),(3)")
	register("source", "two", 1, 0, "(NULL)")
	register("source", "empty", 1, 0, "")
	register("source", "unready", 0, 0, "(NULL)")
	register("source", "deleted", 1, 1, "(NULL)")
	register("other", "other-project", 1, 0, "(NULL)")
	store := &DuckLakeStore{Config: DuckLakeConfig{Hosted: true}, registry: &postgresNativeRegistry{db: db, source: "source"}}
	check := func(want map[string]int64) {
		t.Helper()
		got, err := store.HostedActiveFileCounts(ctx)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("active file counts = %v, %v; want %v", got, err, want)
		}
	}
	check(map[string]int64{"one": 2, "two": 1, "empty": 0})
	exec(`UPDATE pc_native_projects SET deleted=1 WHERE source_id='source' AND project_id='two'`)
	check(map[string]int64{"one": 2, "empty": 0})
	exec(fmt.Sprintf(`DROP SCHEMA "%s" CASCADE`, SharedNativeSchema(SharedNativeCatalogID("source", "one"))))
	if counts, err := store.HostedActiveFileCounts(ctx); err == nil || counts != nil {
		t.Fatalf("missing ready catalog must fail rather than produce a partial count: %v, %v", counts, err)
	}
}
