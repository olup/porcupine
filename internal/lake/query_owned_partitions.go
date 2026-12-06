package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"maps"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/nativequery"
)

const (
	queryOwnedPartitionMinWindow      = 30 * 24 * time.Hour
	queryOwnedPartitionBytesPerThread = 256 << 20
	queryOwnedPartitionMergeBytes     = 64 << 20
)

// Files are immutable and each file belongs to exactly one execution unit.
// Closed months are kept separate; unknown and boundary-spanning files join
// the open-period units and retain the request's residual predicate.
func (m *queryOwnedManifest) executionUnits(window *QueryTimeRange, event *string, threads int) []map[int64]bool {
	if window != nil && window.To.Sub(window.From) <= queryOwnedPartitionMinWindow {
		return nil
	}
	months := make(map[time.Time][]int64)
	var earliest, latest time.Time
	var totalRows int64
	for _, id := range slices.Sorted(maps.Keys(m.files)) {
		file := m.files[id]
		if file.table != "current_events" || !file.overlaps(window) || !file.matchesEvent(event) {
			continue
		}
		if file.rows <= 0 || totalRows > math.MaxInt64-file.rows {
			return nil
		}
		totalRows += file.rows
		var month time.Time
		if !file.minTime.IsZero() && !file.maxTime.IsZero() {
			if earliest.IsZero() || file.minTime.Before(earliest) {
				earliest = file.minTime
			}
			if latest.IsZero() || file.maxTime.After(latest) {
				latest = file.maxTime
			}
			first := file.minTime.UTC()
			start := time.Date(first.Year(), first.Month(), 1, 0, 0, 0, 0, time.UTC)
			next := start.AddDate(0, 1, 0)
			if file.maxTime.Before(next) && !next.After(m.head.witness.time) {
				month = start
			}
		}
		months[month] = append(months[month], id)
	}
	if window == nil && (earliest.IsZero() || latest.Sub(earliest) <= queryOwnedPartitionMinWindow) {
		return nil
	}
	// A single oversized file is one indivisible unit. All other units
	// contain at most the byte target, including positional deletes.
	target := int64(max(1, threads)) * queryOwnedPartitionBytesPerThread
	var units []map[int64]bool
	for _, month := range slices.SortedFunc(maps.Keys(months), func(a, b time.Time) int { return a.Compare(b) }) {
		var unit map[int64]bool
		var bytes int64
		for _, id := range months[month] {
			file := m.files[id]
			size := file.size
			for _, ref := range file.deletes {
				if size > math.MaxInt64-ref.size {
					size = math.MaxInt64
					break
				}
				size += ref.size
			}
			if len(unit) != 0 && size > target-bytes {
				units = append(units, unit)
				unit, bytes = nil, 0
			}
			if unit == nil {
				unit = make(map[int64]bool)
			}
			unit[id] = true
			bytes += size
		}
		if len(unit) != 0 {
			units = append(units, unit)
		}
	}
	if len(units) < 2 {
		return nil
	}
	return units
}

func (p analyticalProject) queryOwnedPartitions(ctx context.Context, conn *sql.Conn, statement nativequery.Statement, canonical, rewritten string, args []any, event *string, materialized []nativequery.MaterializedExpression, limits QueryExecutionLimits, start time.Time) (AnalyticsResult, bool, error) {
	if limits.TimeRange != nil && limits.TimeRange.To.Sub(limits.TimeRange.From) <= queryOwnedPartitionMinWindow {
		return AnalyticsResult{}, false, nil
	}
	plan, ok := statement.PartitionPlan()
	if !ok {
		return AnalyticsResult{}, false, nil
	}
	units := p.manifest.executionUnits(limits.TimeRange, event, p.sharedStore.Config.Threads)
	if len(units) == 0 {
		return AnalyticsResult{}, false, nil
	}
	// The partition planner relies on these execution-connection defaults for
	// binary VARCHAR comparisons, UTC timestamps and SQL's default ORDER BY.
	var zone, order, nullOrder, collation string
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('TimeZone'),current_setting('default_order'),current_setting('default_null_order'),current_setting('default_collation')").Scan(&zone, &order, &nullOrder, &collation); err != nil ||
		zone != "UTC" || !strings.EqualFold(order, "ASCENDING") || !strings.EqualFold(nullOrder, "NULLS_LAST") || collation != "" {
		return AnalyticsResult{}, false, nil
	}
	prefix := queryOwnedEventsCTE(false)
	partial := canonical
	if rewritten != "" {
		partial = rewritten
	}
	// Bind the canonical query against the manifest's typed empty relation.
	// A hit need not open even one Parquet footer. Each miss still executes
	// against its checked physical schema.
	unbind, err := p.bindQueryOwnedViewsSelected(ctx, conn, limits.TimeRange, event, false, true, map[int64]bool{}, true)
	if err != nil {
		return AnalyticsResult{}, false, nil
	}
	HostedQueryPhase(ctx, "bind_result_columns", p.engineID)
	columns, types, err := duckLakeResultColumns(ctx, conn, prefix, canonical, args)
	unbind()
	if err != nil {
		return AnalyticsResult{}, true, DuckLakeQueryError(ctx, err)
	}
	merged := newQueryOwnedMerge(plan, columns, types)
	if merged == nil {
		return AnalyticsResult{}, false, nil
	}
	merged.cap = min(queryOwnedPartitionMergeBytes, p.sharedStore.Config.MemoryLimitMB<<17)
	if merged.bindNameBytes(ctx, conn) != nil {
		return AnalyticsResult{}, false, nil
	}
	cache := p.queryOwnedPartialFingerprint(canonical, args, limits)
	for _, unit := range units {
		key := cache.key(unit)
		var captured *queryOwnedPartialRows
		if key != "" {
			if rows, ok := p.readQueryOwnedPartial(ctx, key, merged, limits.MaxRows); ok {
				HostedQueryPhase(ctx, "query_owned_partial_hit", p.engineID)
				if err := mergeQueryOwnedPartialRows(merged, rows, limits.MaxRows); err != nil {
					if err == errQueryOwnedMergeUnsupported {
						return AnalyticsResult{}, false, nil
					}
					return AnalyticsResult{}, true, err
				}
				continue
			}
			HostedQueryPhase(ctx, "query_owned_partial_miss", p.engineID)
			captured = &queryOwnedPartialRows{}
		}
		HostedQueryPhase(ctx, "query_owned_partition", p.engineID)
		unbind, err := p.bindQueryOwnedViewsSelected(ctx, conn, limits.TimeRange, event, false, true, unit, true, materialized...)
		if err != nil {
			return AnalyticsResult{}, true, DuckLakeQueryError(ctx, err)
		}
		err = p.queryOwnedPartial(ctx, conn, prefix, partial, args, merged, limits.MaxRows, captured)
		unbind()
		if err != nil {
			if err == errQueryOwnedMergeUnsupported {
				return AnalyticsResult{}, false, nil
			}
			return AnalyticsResult{}, true, DuckLakeQueryError(ctx, err)
		}
		if captured != nil {
			p.writeQueryOwnedPartial(ctx, key, merged, captured)
		}
	}
	result, err := merged.result(ctx, limits)
	if err == errQueryOwnedMergeUnsupported {
		return AnalyticsResult{}, false, nil
	}
	result.Statistics.Elapsed = time.Since(start).Seconds()
	return result, true, err
}

func (p analyticalProject) queryOwnedPartial(ctx context.Context, conn *sql.Conn, prefix, partial string, args []any, merger *queryOwnedMerge, maxRows int, capture ...*queryOwnedPartialRows) error {
	// Fixed positional output aliases prevent user-supplied names from
	// colliding with the internal struct alias used by to_json.
	names := make([]string, len(merger.columns))
	for i := range names {
		names[i] = "_pc_partial_" + strconv.Itoa(i)
	}
	HostedQueryPhase(ctx, "native_execute", p.engineID)
	rows, err := conn.QueryContext(ctx, prefix+"SELECT CAST(to_json(_pc_partial) AS VARCHAR) FROM ("+partial+") AS _pc_partial("+strings.Join(names, ",")+") LIMIT "+strconv.Itoa(maxRows+1), args...)
	if err != nil {
		return err
	}
	defer func() {
		HostedQueryPhase(ctx, "native_rows_close", p.engineID)
		_ = rows.Close()
	}()
	HostedQueryPhase(ctx, "native_result_read", p.engineID)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		if len(raw) > merger.cap {
			return errQueryOwnedMergeUnsupported
		}
		fields, err := exportJSONObject([]byte(raw))
		if err != nil || len(fields) != len(names) {
			return errQueryOwnedMergeUnsupported
		}
		values := make([]json.RawMessage, len(names))
		for i, name := range names {
			if values[i] = fields[name]; len(values[i]) == 0 {
				return errQueryOwnedMergeUnsupported
			}
		}
		if err := merger.add(values, maxRows); err != nil {
			return err
		}
		if len(capture) != 0 && capture[0] != nil {
			capture[0].append(values)
		}
	}
	return rows.Err()
}

var errQueryOwnedMergeUnsupported = apierr.New(503, "unsupported partition aggregate state")

type queryOwnedMerge struct {
	plan      nativequery.PartitionPlan
	columns   []AnalyticsResultColumn
	types     []duckdb.TypeInfo
	groups    map[string][]json.RawMessage
	bytes     int
	cap       int
	nameBytes int
}

func queryOwnedExactType(t duckdb.Type) bool {
	switch t {
	case duckdb.TYPE_TINYINT, duckdb.TYPE_SMALLINT, duckdb.TYPE_INTEGER, duckdb.TYPE_BIGINT, duckdb.TYPE_HUGEINT,
		duckdb.TYPE_UTINYINT, duckdb.TYPE_USMALLINT, duckdb.TYPE_UINTEGER, duckdb.TYPE_UBIGINT, duckdb.TYPE_UHUGEINT,
		duckdb.TYPE_VARCHAR, duckdb.TYPE_BOOLEAN, duckdb.TYPE_TIMESTAMP_TZ:
		return true
	default:
		return false
	}
}

func newQueryOwnedMerge(plan nativequery.PartitionPlan, columns []AnalyticsResultColumn, types []duckdb.TypeInfo) *queryOwnedMerge {
	if len(columns) != len(plan.Columns) || len(types) != len(columns) {
		return nil
	}
	for i, typ := range types {
		if typ.Alias() != "" || !queryOwnedExactType(typ.InternalType()) {
			return nil
		}
		switch plan.Columns[i] {
		case nativequery.PartitionCount:
			if typ.InternalType() != duckdb.TYPE_BIGINT {
				return nil
			}
		case nativequery.PartitionSum:
			if typ.InternalType() != duckdb.TYPE_HUGEINT {
				return nil
			}
		}
	}
	return &queryOwnedMerge{plan: plan, columns: columns, types: types, groups: make(map[string][]json.RawMessage), cap: queryOwnedPartitionMergeBytes}
}

// Obtain the raw field-label lengths from DuckDB's own JSON encoder. The
// ordinary query path enforces a raw byte limit before type conversion too.
func (m *queryOwnedMerge) bindNameBytes(ctx context.Context, conn *sql.Conn) error {
	terms := make([]string, len(m.columns))
	args := make([]any, len(m.columns))
	for i, column := range m.columns {
		// octet_length counts UTF-8 bytes (length on VARCHAR counts characters).
		terms[i] = "octet_length(encode(CAST(to_json(?::VARCHAR) AS VARCHAR)))"
		args[i] = column.Name
	}
	var length int
	if err := conn.QueryRowContext(ctx, "SELECT "+strings.Join(terms, "+"), args...).Scan(&length); err != nil {
		return err
	}
	m.nameBytes = length + len(m.columns)*2 + 1 // delimiters, colon, braces
	return nil
}

func queryOwnedRowLimit() error {
	return apierr.Detailed(429, "result_row_limit", "analytics result row limit reached", "Reduce the result or use create-event-export for a larger CSV or JSONL export.", "")
}

func queryOwnedByteLimit() error {
	return apierr.Detailed(429, "result_byte_limit", "analytics result byte limit reached", "Select fewer columns or use create-event-export for a larger result.", "")
}

func (m *queryOwnedMerge) add(values []json.RawMessage, maxRows int) error {
	var key strings.Builder
	for i, kind := range m.plan.Columns {
		switch kind {
		case "":
			// A length prefix prevents ambiguous multi-column tuple keys.
			key.WriteString(strconv.Itoa(len(values[i])))
			key.WriteByte(':')
			key.Write(values[i])
		}
		if _, ok := queryOwnedCompare(values[i], values[i], m.types[i].InternalType()); !ok {
			return errQueryOwnedMergeUnsupported
		}
	}
	groupKey := key.String()
	row := m.groups[groupKey]
	if row == nil {
		// With no HAVING, DISTINCT or LIMIT in a partitionable query, each
		// observed group must appear in the global answer.
		if len(m.groups) >= maxRows {
			return queryOwnedRowLimit()
		}
		m.bytes += len(groupKey) + 128 + len(values)*32
		for _, value := range values {
			m.bytes += len(value)
		}
		m.groups[groupKey] = values
	} else {
		for i, kind := range m.plan.Columns {
			v := values[i]
			if kind == "" || string(v) == "null" {
				continue
			}
			next := row[i]
			if string(next) == "null" {
				next = v
			} else {
				switch kind {
				case nativequery.PartitionSum, nativequery.PartitionCount:
					a, aOK := new(big.Int).SetString(string(next), 10)
					b, bOK := new(big.Int).SetString(string(v), 10)
					if !aOK || !bOK {
						return errQueryOwnedMergeUnsupported
					}
					next = json.RawMessage(a.Add(a, b).String())
				case nativequery.PartitionMin, nativequery.PartitionMax:
					cmp, ok := queryOwnedCompare(v, next, m.types[i].InternalType())
					if !ok {
						return errQueryOwnedMergeUnsupported
					}
					if kind == nativequery.PartitionMin && cmp < 0 || kind == nativequery.PartitionMax && cmp > 0 {
						next = v
					}
				}
			}
			m.bytes += len(next) - len(row[i])
			row[i] = next
		}
	}
	if m.bytes > m.cap {
		return errQueryOwnedMergeUnsupported
	}
	return nil
}

// The merge admits only scalar types with an exact comparison in Go. JSON
// numeric tokens remain unrounded, and UTC timestamp strings are parsed
// rather than compared lexicographically. Unsupported values fall back.
func queryOwnedCompare(a, b json.RawMessage, typ duckdb.Type) (int, bool) {
	if string(a) == "null" || string(b) == "null" {
		return strings.Compare(string(a), string(b)), true
	}
	switch typ {
	case duckdb.TYPE_VARCHAR, duckdb.TYPE_TIMESTAMP_TZ:
		var x, y string
		if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
			return 0, false
		}
		if typ == duckdb.TYPE_VARCHAR {
			return strings.Compare(x, y), true
		}
		tx, errX := time.Parse(time.RFC3339Nano, x)
		ty, errY := time.Parse(time.RFC3339Nano, y)
		if errX != nil || errY != nil {
			// DuckDB emits a space and +00, not necessarily RFC3339.
			tx, errX = time.Parse("2006-01-02 15:04:05.999999999-07", x)
			ty, errY = time.Parse("2006-01-02 15:04:05.999999999-07", y)
		}
		return tx.Compare(ty), errX == nil && errY == nil
	case duckdb.TYPE_BOOLEAN:
		return strings.Compare(string(a), string(b)), true
	default:
		x, okX := new(big.Int).SetString(string(a), 10)
		y, okY := new(big.Int).SetString(string(b), 10)
		if !okX || !okY {
			return 0, false
		}
		return x.Cmp(y), true
	}
}

func (m *queryOwnedMerge) result(ctx context.Context, limits QueryExecutionLimits) (AnalyticsResult, error) {
	result := AnalyticsResult{Meta: m.columns, Data: []map[string]json.RawMessage{}}
	metadata, _ := json.Marshal(result.Meta)
	bytes := len(metadata) + 256
	if bytes > limits.MaxResultBytes {
		return AnalyticsResult{}, queryOwnedByteLimit()
	}
	values := slices.Collect(maps.Values(m.groups))
	if len(m.plan.Order) != 0 {
		slices.SortStableFunc(values, func(a, b []json.RawMessage) int {
			for _, field := range m.plan.Order {
				x, y := a[field.Column], b[field.Column]
				if string(x) == "null" || string(y) == "null" {
					if string(x) == string(y) {
						continue
					}
					if (string(x) == "null") == field.NullsFirst {
						return -1
					}
					return 1
				}
				cmp, _ := queryOwnedCompare(x, y, m.types[field.Column].InternalType())
				if cmp != 0 {
					if field.Descending {
						return -cmp
					}
					return cmp
				}
			}
			return 0
		})
	}
	for _, values := range values {
		if ctx.Err() != nil {
			return AnalyticsResult{}, DuckLakeQueryError(ctx, ctx.Err())
		}
		rawBytes := m.nameBytes
		for _, value := range values {
			rawBytes += len(value)
		}
		if rawBytes > limits.MaxResultBytes-bytes {
			return AnalyticsResult{}, queryOwnedByteLimit()
		}
		row := make(map[string]json.RawMessage, len(m.columns))
		for i, column := range m.columns {
			value, err := duckLakeResultValue(values[i], m.types[i], 0)
			if err != nil {
				return AnalyticsResult{}, errQueryOwnedMergeUnsupported
			}
			row[column.Name] = value
		}
		encoded, err := json.Marshal(row)
		if err != nil {
			return AnalyticsResult{}, errQueryOwnedMergeUnsupported
		}
		bytes += len(encoded) + 1
		if bytes > limits.MaxResultBytes {
			return AnalyticsResult{}, queryOwnedByteLimit()
		}
		result.Data = append(result.Data, row)
	}
	result.Rows = uint64(len(result.Data))
	return result, nil
}
