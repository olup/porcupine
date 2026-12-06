package lake

import (
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/nativequery"
)

func TestQueryOwnedMaterializedMixedParquet(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, "SET TimeZone='UTC'"); err != nil {
		t.Fatal(err)
	}
	table := queryOwnedTable{columns: []directColumn{
		{id: 1, name: "id", kind: "int64"},
		{id: 2, name: "properties", kind: "varchar", nullable: true},
		{id: 3, name: "event_time", kind: "timestamptz"},
		{id: 4, name: "project_id", kind: "varchar"},
	}}
	day := time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC)
	at := day.Add(23*time.Hour + 59*time.Minute + 59999999*time.Microsecond)
	next := day.Add(24*time.Hour + time.Microsecond)
	dir := t.TempDir()
	paths := make(map[string]string)
	write := func(name string, columns []directColumn, rows [][]any) queryOwnedObject {
		t.Helper()
		data := directParquetBuffer{limit: maxDirectStagedBytes}
		if _, err := encodeDirectParquet(ctx, columns, rows, &data, nil); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data.data, 0600); err != nil {
			t.Fatal(err)
		}
		paths[name] = path
		return queryOwnedObject{path: name, size: int64(len(data.data))}
	}
	materializer, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer materializer.close()
	typedFile := func(keys []string, rows [][]any) queryOwnedFile {
		t.Helper()
		id, err := uuid.NewV7()
		if err != nil {
			t.Fatal(err)
		}
		name := "ducklake-" + id.String() + directTypedPropertySuffix(keys) + "-period-2.parquet"
		columns := append(slices.Clone(table.columns), directCompactionDayColumn)
		for i, key := range keys {
			columns = append(columns, directTypedPropertyColumn(i, key))
		}
		for i := range rows {
			rows[i] = append(rows[i], directCompactionPeriod(rows[i][2].(time.Time), 2))
		}
		materialized, gotKeys, err := materializer.materialize(ctx, rows, 1, keys, maxDirectParquetFileBytes)
		if err != nil || !slices.Equal(gotKeys, keys) {
			t.Fatalf("materialize fixture: %v %v", gotKeys, err)
		}
		return queryOwnedFile{queryOwnedObject: write(name, columns, materialized), rows: int64(len(rows)), table: "current_events"}
	}
	rawRows := [][]any{
		{int64(1), `{"plan":"free","x":{"a":1}}`, at, "a"},
		{int64(2), `{"plan":null,"odd.key":"雪","quo'te":"quoted"}`, next, "a"},
		{int64(3), `{"x":true}`, at, "a"},
	}
	rawFile := queryOwnedFile{queryOwnedObject: write("raw.parquet", table.columns, rawRows), rows: int64(len(rawRows)), table: "current_events"}
	first := typedFile([]string{"plan", "odd.key", "quo'te"}, [][]any{
		{int64(4), `{"plan":true,"odd.key":"雪","quo'te":false}`, at, "a"},
		{int64(5), `{"plan":3.14,"odd.key":"gone"}`, next, "a"},
		{int64(6), `{"plan": [1,null,"two"],"quo'te":{"x":2}}`, at, "a"},
		{int64(7), `{"plan":"neighbor"}`, next, "b"},
	})
	first.deletes = []queryOwnedObject{write("delete.parquet", directDeleteColumns, [][]any{{first.path, int64(1)}})}
	second := typedFile([]string{"x", "plan"}, [][]any{
		{int64(8), `{"plan":{"o":1},"x":12,"odd.key":"untyped"}`, next, "a"},
		{int64(9), `{"plan":"null","quo'te":"untyped"}`, next, "a"},
	})
	third := typedFile([]string{"x"}, [][]any{
		{int64(10), `{"plan":42,"x":"typed"}`, at, "a"},
	})
	files := []queryOwnedFile{rawFile, first, second, third}

	canonicalView := func(expressions []nativequery.MaterializedExpression) {
		t.Helper()
		read := queryOwnedMaterializedTableSQL(table, files, paths, 10, expressions)
		if _, err := db.ExecContext(ctx, "CREATE OR REPLACE TEMP VIEW events AS SELECT * FROM ("+read+") WHERE project_id='a'"); err != nil {
			t.Fatal(err)
		}
	}
	read := func(query string) []string {
		t.Helper()
		rows, err := db.QueryContext(ctx, "SELECT to_json(e)::VARCHAR FROM ("+query+") e")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var result []string
		for rows.Next() {
			var row string
			if err := rows.Scan(&row); err != nil {
				t.Fatal(err)
			}
			result = append(result, row)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return result
	}
	for _, query := range []string{
		`SELECT date_trunc('day',event_time) AS day,json_extract_string(properties,'$.plan') AS plan,count(*) AS n FROM events GROUP BY day,plan ORDER BY day,plan`,
		`SELECT id,e.properties->>'plan' AS plan,e.properties->>'odd.key' AS odd,e.properties->>'quo''te' AS quote FROM events e ORDER BY id`,
		`SELECT id FROM events WHERE (properties->>'plan') IS NULL ORDER BY id`,
	} {
		canonicalView(nil)
		canonical, _, statement, err := nativequery.PrepareQuery(ctx, db, query, nil)
		if err != nil {
			t.Fatal(err)
		}
		want := read(canonical)
		rewritten, expressions := statement.RewriteMaterializedExpressions(ctx, db, map[string]bool{"plan": true, "odd.key": true, "quo'te": true}, true)
		if rewritten == "" {
			t.Fatalf("query did not rewrite: %s", canonical)
		}
		canonicalView(expressions)
		if got := read(rewritten); !reflect.DeepEqual(want, got) {
			t.Fatalf("query %s: want %v, got %v", query, want, got)
		}
	}
	// The marker promises a specific physical field; no default NULL may
	// mask a missing column.
	broken := rawFile
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	broken.path = "ducklake-" + id.String() + directTypedPropertySuffix([]string{"plan"}) + "-period-2.parquet"
	paths[broken.path] = paths[rawFile.path]
	sel := queryOwnedMaterializedTableSQL(table, []queryOwnedFile{broken}, paths, 10, []nativequery.MaterializedExpression{{Property: "plan"}})
	if _, err := db.ExecContext(ctx, "CREATE TEMP VIEW broken AS "+sel); err == nil {
		t.Fatal("advertised but absent typed field silently bound")
	}
}
