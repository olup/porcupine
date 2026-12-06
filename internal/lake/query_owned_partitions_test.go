package lake

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
)

func TestQueryOwnedPartitionEligibilityAndMerge(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, statement := range []string{
		"SET TimeZone='UTC'",
		"CREATE TEMP TABLE events (id BIGINT,event VARCHAR,properties VARCHAR,event_time TIMESTAMPTZ,revision UBIGINT)",
		`INSERT INTO events VALUES (1,'z','{"plan":"x"}','2026-01-03',10),(2,'a','{}','2026-01-03',10),(3,'z','{"plan":"x"}','2026-01-03',20),(4,'a','{}','2026-02-01',30),(5,'a','{"plan":"雪"}','2026-02-01',40),(6,'a','{"plan":"雪"}','2026-02-01',40),(7,'a',NULL,'2026-01-03',50)`,
	} {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	var zone, order, nullOrder, collation string
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('TimeZone'),current_setting('default_order'),current_setting('default_null_order'),current_setting('default_collation')").Scan(&zone, &order, &nullOrder, &collation); err != nil ||
		zone != "UTC" || order != "ASCENDING" || nullOrder != "NULLS_LAST" || collation != "" {
		t.Fatalf("settings zone=%q order=%q null=%q coll=%q err=%v", zone, order, nullOrder, collation, err)
	}
	eligible := []string{
		"SELECT count(*) FROM events",
		"SELECT sum(id) AS s,min(id) AS l,max(revision) AS h,count(id) AS n FROM events WHERE event='missing'",
		"SELECT event,count(*) AS n FROM events GROUP BY 1 ORDER BY 1",
		"SELECT event,count(*) AS n,sum(id) AS s,min(id) AS lo,max(revision) AS hi FROM events GROUP BY event ORDER BY n DESC,event",
		"SELECT date_trunc('day',event_time) AS day,json_extract_string(properties,'$.plan') AS plan,count(*) AS views FROM events GROUP BY 1,2 ORDER BY 1,2",
		"SELECT date_trunc('day',event_time) AS day,json_extract_string(properties,'$.plan') AS plan,count(*) AS views FROM events GROUP BY day,plan ORDER BY day,plan DESC",
		"SELECT json_extract_string(properties,'$.plan') AS plan,count(*) AS n FROM events GROUP BY plan ORDER BY plan DESC NULLS FIRST",
	}
	for _, query := range eligible {
		t.Run(query, func(t *testing.T) {
			canonical, args, statement, err := nativequery.PrepareQuery(ctx, db, query, nil)
			if err != nil {
				t.Fatal(err)
			}
			plan, ok := statement.PartitionPlan()
			if !ok {
				t.Fatal("missing exact plan")
			}
			columns, types, err := duckLakeResultColumns(ctx, conn, "", canonical, args)
			if err != nil {
				t.Fatal(err)
			}
			partitioned := newQueryOwnedMerge(plan, columns, types)
			if partitioned == nil {
				t.Fatalf("types unsupported: %v %v", columns, types)
			}
			p := analyticalProject{ProjectLake: &ProjectLake{}}
			if err := partitioned.bindNameBytes(ctx, conn); err != nil {
				t.Fatal(err)
			}
			rows, err := conn.QueryContext(ctx, "SELECT CAST(to_json(_pc_whole) AS VARCHAR) FROM ("+canonical+") _pc_whole", args...)
			if err != nil {
				t.Fatal(err)
			}
			want := AnalyticsResult{Meta: columns, Data: []map[string]json.RawMessage{}}
			for rows.Next() {
				var raw string
				if err := rows.Scan(&raw); err != nil {
					t.Fatal(err)
				}
				fields, err := exportJSONObject([]byte(raw))
				if err != nil {
					t.Fatal(err)
				}
				rawBytes := partitioned.nameBytes
				for i, column := range columns {
					rawBytes += len(fields[column.Name])
					fields[column.Name], err = duckLakeResultValue(fields[column.Name], types[i], 0)
					if err != nil {
						t.Fatal(err)
					}
				}
				if rawBytes != len(raw) {
					t.Fatalf("raw byte count = %d want %d", rawBytes, len(raw))
				}
				want.Data = append(want.Data, fields)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			rows.Close()
			want.Rows = uint64(len(want.Data))
			if _, err := conn.ExecContext(ctx, "ALTER TABLE events RENAME TO fixture"); err != nil {
				t.Fatal(err)
			}
			defer conn.ExecContext(ctx, "ALTER TABLE fixture RENAME TO events")
			for _, predicate := range []string{"id%2=0", "id%2=1"} {
				if _, err := conn.ExecContext(ctx, "CREATE TEMP VIEW events AS SELECT * FROM fixture WHERE "+predicate); err != nil {
					t.Fatal(err)
				}
				err := p.queryOwnedPartial(ctx, conn, "", canonical, args, partitioned, 1000)
				if _, err := conn.ExecContext(ctx, "DROP VIEW events"); err != nil {
					t.Fatal(err)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			got, err := partitioned.result(ctx, DefaultQueryExecutionLimits())
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("got %v (%v), want %v", got, err, want)
			}
		})
	}
	for _, query := range []string{
		"SELECT count(DISTINCT id) FROM events",
		"SELECT sum(CAST(id AS DOUBLE)) FROM events",
		"SELECT avg(id) FROM events",
		"SELECT count(*) FROM events WHERE event_time<now()",
		"SELECT event,count(*) FROM events GROUP BY event,properties",
		"SELECT event,count(*) FROM events GROUP BY event LIMIT 1",
		"SELECT event,count(*) FROM events GROUP BY event HAVING count(*)>1",
		"SELECT count(*) FROM events a JOIN events b ON a.id=b.id",
		"SELECT count(*) FROM events WHERE id IN (SELECT id FROM events)",
		"SELECT count(*) FROM events GROUP BY GROUPING SETS ((),(event))",
	} {
		t.Run(query, func(t *testing.T) {
			statement, err := nativequery.Inspect(ctx, db, query)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := statement.PartitionPlan(); ok {
				t.Fatal("unsafe query partitioned")
			}
		})
	}
}

func TestQueryOwnedExecutionUnitsAndResidual(t *testing.T) {
	t.Parallel()
	jan := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mar := jan.AddDate(0, 2, 0)
	file := func(from, to time.Time, size int64) queryOwnedFile {
		return queryOwnedFile{queryOwnedObject: queryOwnedObject{size: size}, table: "current_events", rows: 10, minTime: from, maxTime: to, timeNonNull: true}
	}
	one := int64(queryOwnedPartitionBytesPerThread)
	interior := file(jan, jan.AddDate(0, 0, 10), one)
	window := &QueryTimeRange{From: jan, To: mar}
	if !interior.inside(window) {
		t.Fatal("aligned interior needs no predicate")
	}
	for _, tc := range []struct {
		file   queryOwnedFile
		window *QueryTimeRange
	}{
		{file(jan, mar, one), window},
		{file(jan, jan.AddDate(0, 0, 1), one), &QueryTimeRange{From: jan.Add(time.Nanosecond), To: mar}},
		{file(jan, mar, one), &QueryTimeRange{From: jan, To: mar.Add(time.Nanosecond)}},
		{queryOwnedFile{minTime: jan, maxTime: mar.Add(-time.Hour)}, window},
		{queryOwnedFile{timeNonNull: true}, window},
	} {
		if tc.file.inside(tc.window) {
			t.Fatalf("unsafe residual %v %v", tc.file, tc.window)
		}
	}
	m := queryOwnedManifest{files: map[int64]queryOwnedFile{
		1: interior,
		2: file(jan.AddDate(0, 0, 4), jan.AddDate(0, 0, 5), one),
		3: file(jan.AddDate(0, 1, 5), jan.AddDate(0, 1, 6), one),
		4: file(jan.Add(-time.Hour), jan.Add(time.Hour), one),
		5: file(mar.Add(time.Hour), mar.AddDate(0, 0, 1), one),
		6: {queryOwnedObject: queryOwnedObject{size: one}, table: "current_events", rows: 1},
		7: {queryOwnedObject: queryOwnedObject{size: one}, table: "identity_links", rows: 1},
	}}
	m.head.witness.time = mar.AddDate(0, 0, 20)
	for _, threads := range []int{1, 2} {
		got := m.executionUnits(window, nil, threads)
		seen := map[int64]bool{}
		for _, unit := range got {
			for id := range unit {
				if seen[id] {
					t.Fatalf("file %d duplicated", id)
				}
				seen[id] = true
			}
			if len(unit) > threads {
				t.Fatalf("unit %v exceeds bytes per core", unit)
			}
		}
		want := map[int64]bool{1: true, 2: true, 3: true, 4: true, 6: true}
		if !reflect.DeepEqual(seen, want) {
			t.Fatalf("seen %v, want %v", seen, want)
		}
	}
}

func TestQueryOwnedResidualRealParquet(t *testing.T) {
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
		{id: 2, name: "event_time", kind: "timestamptz", nullable: true},
		{id: 3, name: "timestamp", kind: "varchar"},
	}}
	dir := t.TempDir()
	paths := make(map[string]string)
	jan, feb := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	write := func(name string, rows [][]any, lower, upper time.Time, nonNull bool) queryOwnedFile {
		t.Helper()
		data := directParquetBuffer{limit: maxDirectStagedBytes}
		if _, err := encodeDirectParquet(ctx, table.columns, rows, &data, nil); err != nil {
			t.Fatal(err)
		}
		local := filepath.Join(dir, name+".parquet")
		if err := os.WriteFile(local, data.data, 0600); err != nil {
			t.Fatal(err)
		}
		paths[name] = local
		return queryOwnedFile{queryOwnedObject: queryOwnedObject{path: name, size: int64(len(data.data))}, table: "current_events", rows: int64(len(rows)), minTime: lower, maxTime: upper, timeNonNull: nonNull}
	}
	row := func(id int64, at time.Time) []any {
		return []any{id, at.Truncate(time.Microsecond), at.Format(time.RFC3339Nano)}
	}
	middle := jan.AddDate(0, 0, 12)
	files := []queryOwnedFile{
		write("inside", [][]any{row(1, middle)}, middle, middle, true),
		write("lower-edge", [][]any{row(2, jan), row(3, jan.Add(2*time.Nanosecond))}, jan, jan, true),
		write("upper-edge", [][]any{row(4, feb), row(5, feb.Add(time.Nanosecond))}, feb, feb, true),
		write("null", [][]any{{int64(6), nil, middle.Format(time.RFC3339Nano)}, row(7, middle)}, middle, middle, false),
		write("unknown", [][]any{row(8, middle)}, time.Time{}, time.Time{}, false),
	}
	window := &QueryTimeRange{From: jan.Add(time.Nanosecond), To: feb.Add(time.Nanosecond)}
	statement := queryOwnedWindowTableSQL(table, files, paths, 1, nil, window)
	for _, branch := range strings.Split(statement, " UNION ALL ") {
		if strings.Contains(branch, paths["inside"]) && (strings.Contains(branch, " WHERE ") || strings.Contains(branch, paths["lower-edge"])) {
			t.Fatalf("inside scan still filters timestamps: %s", branch)
		}
	}
	read := func(sql string) []int64 {
		t.Helper()
		rows, err := db.QueryContext(ctx, "SELECT id FROM ("+sql+") ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return ids
	}
	got := read(statement)
	want := read("SELECT * FROM (" + queryOwnedTableSQL(table, files, paths, 1) + ") WHERE " + eventTimeBound(window.From, true) + " AND " + eventTimeBound(window.To, false))
	if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(got, []int64{1, 3, 4, 7, 8}) {
		t.Fatalf("residual %v, ordinary %v", got, want)
	}
}
