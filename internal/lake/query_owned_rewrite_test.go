package lake

import (
	"database/sql"
	"reflect"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/nativequery"
)

func TestMaterializedExpressionRewrite(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	available := map[string]bool{"plan": true, "odd.key": true, "quo'te": true}
	for _, tc := range []struct {
		raw  string
		keys []nativequery.MaterializedExpression
	}{
		{`SELECT date_trunc('day',event_time) AS day, json_extract_string(e.properties,'$.plan') AS plan,count(*) AS n FROM events e GROUP BY day,plan ORDER BY day,plan`, []nativequery.MaterializedExpression{{UTCDay: true}, {Property: "plan"}}},
		{`SELECT count(*) FROM events WHERE (properties->>'plan')=$plan`, []nativequery.MaterializedExpression{{Property: "plan"}}},
		{`SELECT (e.properties->>'odd.key') AS a, (e.properties->>'quo''te') AS b FROM events e`, []nativequery.MaterializedExpression{{Property: "odd.key"}, {Property: "quo'te"}}},
		{`SELECT "Ü".properties->>'plan' AS plan FROM events "Ü"`, []nativequery.MaterializedExpression{{Property: "plan"}}},
		{`SELECT properties->>'plan' FROM events`, nil},
		{`SELECT count(*) FROM events WHERE json_extract_string(properties,'$.odd.key')='x'`, nil},
		{`SELECT count(*) FROM events WHERE json_extract_string(properties,$path)='x'`, nil},
		{`SELECT count(*) FROM events WHERE json_extract_string(person_properties,'$.plan')='x'`, nil},
		{`SELECT count(*) FROM events WHERE date_trunc('day',CAST(event_time AS TIMESTAMP))=current_date`, nil},
		{`SELECT count(*) FROM events WHERE date_trunc('hour',event_time)=now()`, nil},
		{`SELECT *, (properties->>'plan') AS plan FROM events`, nil},
		{`SELECT to_json(e) AS row_json, e.properties->>'plan' AS plan FROM events e`, nil},
		{`SELECT properties->>'plan' AS plan, _pc_typed_0 FROM events`, nil},
		{`SELECT 'x' AS properties, properties->>'plan' AS plan FROM events`, nil},
		{`SELECT current_timestamp AS event_time, date_trunc('day',event_time) AS day FROM events`, nil},
		{`SELECT e.properties->>'plan' AS plan FROM events e JOIN events f ON e.id=f.id`, nil},
		{`SELECT count(*) FROM events WHERE id IN (SELECT id FROM events WHERE (properties->>'plan')='x')`, nil},
		{`WITH x AS (SELECT * FROM events) SELECT properties->>'plan' AS plan FROM x`, nil},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			stmt, err := nativequery.Inspect(t.Context(), db, tc.raw)
			if err != nil {
				t.Fatal(err)
			}
			rewritten, keys := stmt.RewriteMaterializedExpressions(t.Context(), db, available, true)
			if !reflect.DeepEqual(keys, tc.keys) || (rewritten != "") != (len(keys) > 0) {
				t.Fatalf("keys=%+v, SQL=%q, want %+v", keys, rewritten, tc.keys)
			}
			for i := range keys {
				if !strings.Contains(rewritten, nativequery.MaterializedColumnName(i)) {
					t.Fatal(rewritten)
				}
			}
		})
	}
}
