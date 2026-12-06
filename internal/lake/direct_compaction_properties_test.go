package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

func TestDirectPropertyCounterStreamsPresence(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rows := [][]any{
		{`{"plan": "free", "plan": "pro", "nested": {"plan": true}, "country": null}`},
		{`{"plan": "not counted", invalid}`},
		{`{"plan": "` + strings.Repeat("x", 65<<10) + `", "plan": null, "country": true}`},
		{nil},
	}
	counter := newDirectPropertyCounter(.5, 50)
	for _, row := range rows {
		if err := counter.add(ctx, [][]any{row}, 0); err != nil {
			t.Fatal(err)
		}
	}
	if got := counter.keys(); !slices.Equal(got, []string{"country", "plan"}) {
		t.Fatalf("streamed keys = %v", got)
	}
	if counter.counts["plan"].count != 2 {
		t.Fatal("duplicate members counted more than once per row")
	}
	if got := selectDirectTypedProperties(ctx, rows, 0, .5, 50); !slices.Equal(got, counter.keys()) {
		t.Fatalf("single batch keys = %v, want %v", got, counter.keys())
	}
}

func TestDirectPropertyCounterWideObjectBound(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var wide strings.Builder
	wide.WriteByte('{')
	for i := 0; i < 32769; i++ {
		if i != 0 {
			wide.WriteByte(',')
		}
		fmt.Fprintf(&wide, `"p%d":null`, i)
	}
	wide.WriteByte('}')
	counter := newDirectPropertyCounter(.01, 50)
	if err := counter.add(ctx, [][]any{{wide.String()}}, 0); err != nil {
		t.Fatal(err)
	}
	if err := counter.add(ctx, [][]any{{`{"plan":"pro"}`}}, 0); err != nil {
		t.Fatal(err)
	}
	if counter.counts != nil || len(counter.keys()) != 0 {
		t.Fatal("unbounded key statistics were not discarded")
	}
}

func TestDirectPropertyBatchesRetainEverySelectedKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	keys := []string{"plan", "nested", "absent"}
	const value = "premium"
	const budget int64 = 300
	const n = 8201 // Exceeds the internal extraction row limit.
	rows := make([][]any, n)
	for i := range rows {
		rows[i] = []any{int64(i), `{"plan":"` + value + `","nested":[1, 2]}`}
	}
	next, batches := 0, 0
	err = m.materializeBatches(ctx, rows, 1, keys, budget, func(batch [][]any) error {
		batches++
		var bytes int64
		for _, row := range batch {
			bytes += directParquetRowBytes(row)
			if len(row) != 5 || row[0] != int64(next) || row[1] != rows[next][1] || row[2] != value || row[3] != "[1,2]" || row[4] != nil {
				t.Fatalf("row %d = %#v", next, row)
			}
			next++
		}
		if bytes > budget {
			t.Fatalf("batch bytes = %d, budget = %d", bytes, budget)
		}
		return nil
	})
	if err != nil || next != n || batches < 2 {
		t.Fatalf("stream: %d rows, %d batches, error = %v", next, batches, err)
	}
	if len(rows[0]) != 2 {
		t.Fatal("source row mutated")
	}
}

func TestDirectPropertyBatchesIndivisibleWideRow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	keys := make([]string, directTypedPropertyLimit)
	for i := range keys {
		keys[i] = fmt.Sprintf("p%d", i)
	}
	rows := [][]any{{`{"p0":"first","p99":"last"}`}, {nil}}
	seen := 0
	err = m.materializeBatches(ctx, rows, 0, keys, 32, func(batch [][]any) error {
		if len(batch) != 1 || len(batch[0]) != 1+len(keys) {
			t.Fatalf("indivisible row dropped properties: %v", batch)
		}
		row := batch[0]
		if row[0] != rows[seen][0] || (seen == 0 && (row[1] != "first" || row[len(row)-1] != "last")) || (seen == 1 && row[1] != nil) {
			t.Fatalf("wrong materialized wide row: %v", row)
		}
		seen++
		return nil
	})
	if err != nil || seen != 2 {
		t.Fatalf("wide stream: %d rows, error %v", seen, err)
	}
}

func TestDirectPropertyBatchesMalformedJSON(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	good := [][]any{{nil}, {`{"plan": "pro"}`}}
	bad := [][]any{{`{fixture-secret-property`}}
	for _, tc := range []struct {
		rows [][]any
		want bool
	}{{good, true}, {bad, false}, {good, true}} {
		got, err := m.validJSON(ctx, tc.rows, 0)
		if err != nil || got != tc.want {
			t.Fatalf("JSON validation: %v, want %v, error %v", got, tc.want, err)
		}
	}
	if err := m.materializeBatches(ctx, bad, 0, []string{"plan"}, 1024, func(_ [][]any) error {
		t.Fatal("emitted malformed JSON as a shadow")
		return nil
	}); !errors.Is(err, errDirectPropertyMalformedJSON) {
		t.Fatalf("malformed typed extraction error = %v", err)
	}
	if err := m.materializeBatches(ctx, good, 0, []string{"plan"}, 1024, func(batch [][]any) error {
		if len(batch) != 2 || batch[0][1] != nil || batch[1][1] != "pro" {
			t.Fatalf("materializer did not recover: %v", batch)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDirectCompactionClosedFilename(t *testing.T) {
	t.Parallel()
	const base = "year=2026/month=12/ducklake-0192d438-4775-7b8f-a5cc-113457906334"
	for _, prefix := range []string{base, base + "-0192d438-4775-7b8f-a5cc-113457906335"} {
		for tier := 2; tier <= 4; tier++ {
			for _, marker := range []string{directClosedCompactionSortMarker, directClosedCompactionSmallMarker} {
				for _, keys := range [][]string{nil, {"plan", "country"}} {
					name := prefix + marker + directTypedPropertySuffix(keys) + fmt.Sprintf("-period-%d.parquet", tier)
					gotTier, gotKeys := directCompactionFilename(name)
					if gotTier != tier || !slices.Equal(gotKeys, keys) {
						t.Fatalf("closed filename %q: got %d, %v", name, gotTier, gotKeys)
					}
				}
			}
		}
	}
	for _, suffix := range []string{
		"-closed-v1-period-1.parquet",
		"-closed-small-v1-period-1.parquet",
		"-closed-small-v2-period-2.parquet",
		"-closed-small-v1-closed-v1-period-3.parquet",
		"-closed-v2-period-2.parquet",
		"-closed-v1-closed-v1-period-3.parquet",
		"-closed-v11-period-3.parquet",
		"-props-v1-cGxhbg-closed-v1-period-4.parquet",
	} {
		if tier, keys := directCompactionFilename(base + suffix); tier != 0 || keys != nil {
			t.Fatalf("recognized noncanonical marker %q", suffix)
		}
	}
}

func TestDirectPropertyBatchesWideYearFixture(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const (
		keyCount   = 50
		rowCount   = 16_384
		sourceRows = 1024
	)
	keys := make([]string, keyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("property_%02d", i)
	}
	// Cycle varied, ordinary year-like event properties rather than one
	// pathological expanded path. Include nested values, numeric exponent
	// formatting, and SQL NULL rows, and validate each shadow in source order.
	fixtures := make([]string, 32)
	want := make([][]any, len(fixtures))
	for i := range fixtures {
		var raw strings.Builder
		raw.WriteByte('{')
		want[i] = make([]any, keyCount)
		for j, key := range keys {
			if j > 0 {
				raw.WriteByte(',')
			}
			value := "null"
			switch j % 5 {
			case 0:
				text := fmt.Sprintf("value-%02d-%02d-é", i, j)
				value, want[i][j] = fmt.Sprintf("%q", text), text
			case 1:
				value, want[i][j] = "1e+03", "1000.0"
			case 2:
				value, want[i][j] = "true", "true"
			case 3:
				value, want[i][j] = `{"x": [1, 2]}`, `{"x":[1,2]}`
			}
			fmt.Fprintf(&raw, `%q:%s`, key, value)
		}
		raw.WriteByte('}')
		fixtures[i] = raw.String()
	}
	for _, tc := range []struct {
		name string
		open func(context.Context) (*directPropertyMaterializer, error)
	}{{"hourly-32MiB", openDirectPropertyMaterializer}, {"closed-128MiB", openDirectClosedPropertyMaterializer}} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := tc.open(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer m.close()
			seen := 0
			for start := 0; start < rowCount; start += sourceRows {
				rows := make([][]any, sourceRows)
				for i := range rows {
					index := start + i
					var raw any = fixtures[index%len(fixtures)]
					if index%31 == 0 {
						raw = nil
					}
					rows[i] = []any{int64(index), raw}
				}
				err := m.materializeBatches(ctx, rows, 1, keys, 2<<20, func(batch [][]any) error {
					for _, row := range batch {
						if len(row) != 2+keyCount || row[0] != int64(seen) {
							t.Fatalf("expected full row %d; got %v", seen, row)
						}
						for j, shadow := range row[2:] {
							var expected any
							if seen%31 != 0 {
								expected = want[seen%len(fixtures)][j]
							}
							if shadow != expected {
								t.Fatalf("row %d, key %s = %#v, want %#v", seen, keys[j], shadow, expected)
							}
						}
						seen++
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			if seen != rowCount {
				t.Fatalf("materialized %d/%d rows", seen, rowCount)
			}
		})
	}
}

func TestDirectPropertyListExtractionChecksPositions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	rows := [][]any{{`{"p":"first"}`}, {`{"p":"second"}`}}
	for _, tc := range []struct {
		name, position, order string
		wantError             bool
	}{
		{"reordered", "pos", " ORDER BY pos DESC", false},
		{"duplicate", "0::BIGINT", "", true},
		{"out-of-range", "pos + 10", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := m.conn.PrepareContext(ctx, "SELECT "+tc.position+", json_extract_string(properties, ['p']) FROM _pc_shred"+tc.order)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			got, err := m.extract(ctx, stmt, rows, 0, 1)
			if tc.wantError {
				if err == nil {
					t.Fatal("invalid position accepted")
				}
			} else if err != nil || got[0][1] != "first" || got[1][1] != "second" {
				t.Fatalf("unexpected indexed result: %v, error %v", got, err)
			}
			if _, err := m.conn.ExecContext(ctx, "TRUNCATE _pc_shred"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDirectPropertyListExtractionExactRootScalars(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	keys := []string{"p", "$", "/0", "/1"}
	rows := [][]any{{nil}, {`null`}, {`42`}, {`[]`}, {`"hi"`}, {`[null,"x"]`}, {`{"p":false}`}}
	typed, _, err := m.materialize(ctx, rows, 0, keys, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for i, row := range rows {
		for j, key := range keys {
			var want sql.NullString
			if err := m.conn.QueryRowContext(ctx, "SELECT ?::VARCHAR->>?::VARCHAR", row[0], key).Scan(&want); err != nil {
				t.Fatal(err)
			}
			var expected any
			if want.Valid {
				expected = want.String
			}
			if got := typed[i][j+1]; got != expected {
				t.Fatalf("row %d, key %s = %#v, want %#v", i, key, got, expected)
			}
		}
	}
}

func TestDirectPropertyErrorsAreSanitizedBySubstage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const secret = "fixture-private-property"
	for _, tc := range []struct{ stage, message, category string }{
		{"close appender", "", "empty"},
		{"append row", "unmapped: failed to pin block " + secret, "memory"},
		{"query", "Interrupted while processing " + secret, "interrupt"},
		{"scan result", "unmapped internal exception " + secret, "internal"},
		{"iterate result", "unexpected private text " + secret, "unknown"},
	} {
		native := &duckdb.Error{Type: duckdb.ErrorTypeInvalid, Msg: tc.message}
		wrapped := directPropertyAt(tc.stage, native)
		if !directPropertyErrorType(wrapped, duckdb.ErrorTypeInvalid, "") {
			t.Fatal("substage obscured native classification")
		}
		for _, message := range []string{wrapped.Error(), directPropertyEngineError(ctx, "extract batch", wrapped).Error()} {
			if strings.Contains(message, secret) || !strings.Contains(message, tc.stage) {
				t.Fatalf("unsafe or missing operation: %q", message)
			}
		}
		if got := directPropertyEngineError(ctx, "extract batch", wrapped).Error(); !strings.Contains(got, "category "+tc.category) {
			t.Fatalf("missing fixed native category %s: %q", tc.category, got)
		}
	}
}

func TestDirectPropertyRepeatedNativeBatches(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectClosedPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	const batches, rowsPerBatch = 512, 64
	keys := []string{"plan", "country", "device", "browser", "path", "session", "amount", "active", "nested", "optional"}
	logMemory := func(n int) {
		rows, err := m.conn.QueryContext(ctx, "SELECT tag, memory_usage_bytes FROM duckdb_memory() WHERE memory_usage_bytes > 0 ORDER BY tag")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var stats []string
		for rows.Next() {
			var tag string
			var bytes int64
			if err := rows.Scan(&tag, &bytes); err != nil {
				t.Fatal(err)
			}
			stats = append(stats, fmt.Sprintf("%s=%d", tag, bytes))
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		t.Logf("native tracked memory after %d batches: %v", n, stats)
	}
	seen := 0
	logMemory(0)
	for n := 0; n < batches; n++ {
		rows := make([][]any, rowsPerBatch)
		for i := range rows {
			id := n*rowsPerBatch + i
			rows[i] = []any{int64(id), fmt.Sprintf(`{"plan":"pro","country":"FR","device":"mobile","browser":"Firefox","path":"/product/%d","session":"session-%d","amount":19.95,"active":true,"nested":{"x":[1,2]},"optional":null}`, id, id)}
		}
		if err := m.materializeBatches(ctx, rows, 1, keys, 1<<20, func(batch [][]any) error {
			for _, row := range batch {
				if len(row) != 2+len(keys) || row[0] != int64(seen) || row[2] != "pro" || row[6] != fmt.Sprintf("/product/%d", seen) || row[11] != nil {
					t.Fatalf("wrong shadow row at position %d: %#v", seen, row)
				}
				seen++
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if (n+1)%128 == 0 {
			logMemory(n + 1)
		}
	}
	if seen != batches*rowsPerBatch || m.extractionAttempts != batches || m.generation != 4 || m.nativeBatches != directPropertyRecycleBatches {
		t.Fatalf("materialized %d rows over %d attempts, generation %d, current batches %d", seen, m.extractionAttempts, m.generation, m.nativeBatches)
	}
}

func TestDirectPropertyRecyclePayloadBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	// Exercise the raw-byte boundary without allocating a large fixture.
	const text = "long-enough-to-fill-the-test-recycling-budget"
	raw := `{"p":"` + text + `"}`
	m.rawRecycleLimit = int64(len(raw)) + 1
	rows := [][]any{{raw}}
	keys := []string{"p", "missing"}
	for i := 0; i < 3; i++ {
		valid, err := m.validJSON(ctx, rows, 0)
		if err != nil || !valid {
			t.Fatalf("validation after recycle: %v, error %v", valid, err)
		}
		typed, gotKeys, err := m.materialize(ctx, rows, 0, keys, 1<<20)
		if err != nil || !slices.Equal(gotKeys, keys) || typed[0][1] != text || typed[0][2] != nil {
			t.Fatalf("typed output after recycle: %v, keys %v, error %v", typed, gotKeys, err)
		}
	}
	if m.generation != 6 || m.extractionAttempts != 3 || m.nativeBatches != 1 {
		t.Fatalf("expected 6 isolated native payloads: generation %d, attempts %d, current batches %d", m.generation, m.extractionAttempts, m.nativeBatches)
	}
}

func TestDirectPropertyNativeMemoryReopensBeforeEmission(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	// Force the existing engine below one native block while retaining its
	// configured normal cap for re-open. Recovery must emit the row once.
	if _, err := m.conn.ExecContext(ctx, "SET memory_limit='128KiB'"); err != nil {
		t.Fatal(err)
	}
	text := strings.Repeat("x", 32<<10)
	rows := [][]any{{`{"p":"` + text + `"}`}}
	keys := []string{"p", "absent"}
	seen := 0
	if err := m.materializeBatches(ctx, rows, 0, keys, 1<<20, func(batch [][]any) error {
		if len(batch) != 1 || len(batch[0]) != 3 || batch[0][1] != text || batch[0][2] != nil {
			t.Fatal("native memory recovery emitted incorrect shadows")
		}
		seen += len(batch)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seen != 1 || m.generation != 2 || m.extractionAttempts != 2 {
		t.Fatalf("expected one retry and one output: %d rows, generation %d, attempts %d", seen, m.generation, m.extractionAttempts)
	}
}
