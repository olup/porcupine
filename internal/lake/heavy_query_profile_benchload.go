//go:build benchload

package lake

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/olup/porcupine/internal/nativequery"
)

// HeavyQueryProfileResult exposes no SQL, filenames, values, or driver error text.
type HeavyQueryProfileResult struct {
	Owned              bool                `json:"owned"`
	ManifestFiles      int                 `json:"manifest_files"`
	ManifestBytes      int64               `json:"manifest_bytes"`
	SelectedEventFiles int                 `json:"selected_event_files"`
	SelectedEventBytes int64               `json:"selected_event_bytes"`
	DownloadedBytes    uint64              `json:"downloaded_bytes"`
	BypassedBytes      uint64              `json:"bypassed_bytes"`
	CacheBytes         int64               `json:"cache_bytes"`
	Phases             []HeavyQueryPhase   `json:"phases"`
	Elapsed            float64             `json:"elapsed_seconds"`
	Rows               int                 `json:"rows"`
	Hash               string              `json:"result_sha256,omitempty"`
	ProfileMode        string              `json:"profile_mode,omitempty"`
	Profile            *HeavyQueryOperator `json:"profile,omitempty"`
	DriverProfile      *HeavyQueryOperator `json:"driver_profile,omitempty"`
	Failure            string              `json:"failure,omitempty"`
}

type HeavyQueryPhase struct {
	Name    string  `json:"name"`
	Seconds float64 `json:"seconds"`
}

type HeavyQueryOperator struct {
	Metrics  map[string]any       `json:"metrics,omitempty"`
	Children []HeavyQueryOperator `json:"children,omitempty"`
	Shape    *HeavyProfileShape   `json:"shape,omitempty"`
}

// HeavyProfileShape contains only allowlisted structural labels and counts.
// Empty output remains distinguishable from an unfamiliar nested format.
type HeavyProfileShape struct {
	Kind    string   `json:"kind"`
	Fields  []string `json:"known_fields,omitempty"`
	Unknown int      `json:"unknown_fields,omitempty"`
	Length  int      `json:"length,omitempty"`
}

// HeavyQueryNativeProfile uses the production owned lease, SQL policy, view
// binding and row wrapper. It is intentionally separate from interactive API
// admission, and refuses a fallback attachment so the fixture evidence cannot
// accidentally describe the wrong runtime.
func (r *HostedReader) HeavyQueryNativeProfile(ctx context.Context, project, raw string, limits QueryExecutionLimits, stageOnly bool) (result HeavyQueryProfileResult, err error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()
	phase := "lease"
	cache := r.store.queryParquet
	downloaded, bypassed := cache.downloadBytes.Load(), cache.bypassedBytes.Load()
	defer func() {
		result.DownloadedBytes = cache.downloadBytes.Load() - downloaded
		result.BypassedBytes = cache.bypassedBytes.Load() - bypassed
		cache.mu.Lock()
		result.CacheBytes = cache.usedBytes
		cache.mu.Unlock()
		result.Elapsed = time.Since(start).Seconds()
		if err != nil {
			result.Failure = phase + ":" + heavyProfileError(ctx, err)
			err = errors.New(result.Failure)
		}
	}()
	record := func(name string) {
		result.Phases = append(result.Phases, HeavyQueryPhase{Name: name, Seconds: time.Since(start).Seconds()})
	}
	stamp := func(name string) {
		phase = name
		record(name)
	}
	ctx = WithHostedQueryTrace(ctx, func(name string, _ uint64) {
		result.Phases = append(result.Phases, HeavyQueryPhase{Name: name, Seconds: time.Since(start).Seconds()})
	})

	p, release, err := r.leaseInteractive(ctx, project)
	if err != nil {
		return result, err
	}
	defer release()
	result.Owned = p.manifest != nil
	if p.manifest == nil {
		return result, errors.New("owned manifest unavailable")
	}
	for _, file := range p.manifest.files {
		result.ManifestFiles++
		result.ManifestBytes += file.size
		for _, ref := range file.deletes {
			result.ManifestFiles++
			result.ManifestBytes += ref.size
		}
	}
	stamp("prepare_sql")
	canonical, args, statement, err := nativequery.PrepareQuery(ctx, p.DB, raw, nil)
	if err != nil {
		return result, err
	}
	if !statement.UsesEvents() {
		return result, errors.New("expected events query")
	}

	prefix := ""
	if !statement.NeedsPerson() {
		prefix = eventQueryCTE("_pc_events_core", limits.TimeRange)
	} else if limits.TimeRange != nil {
		prefix = eventQueryCTE("events", limits.TimeRange)
	}
	stamp("native_connection")
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return result, err
	}
	defer func() {
		record("native_connection_close")
		_ = conn.Close()
	}()
	stamp("bind_views")
	eventFilter := statement.RequiredEvent()
	for _, file := range p.manifest.files {
		if file.table == "current_events" && file.overlaps(limits.TimeRange) && file.matchesEvent(eventFilter) {
			result.SelectedEventFiles++
			result.SelectedEventBytes += file.size
		}
	}
	unbind, err := p.bindQueryOwnedViewsForEvent(ctx, conn, limits.TimeRange, eventFilter, statement.NeedsPerson(), true)
	if err != nil {
		return result, err
	}
	defer func() {
		record("unbind_views")
		unbind()
	}()
	stamp("views_bound")
	if stageOnly {
		return result, nil
	}
	prefix = strings.ReplaceAll(prefix, "FROM main.", "FROM temp.main.")
	if prefix == "" {
		prefix = "WITH events AS NOT MATERIALIZED (SELECT * FROM temp.main.events) "
	}

	stamp("bind_result_columns")
	columns, types, err := duckLakeResultColumns(ctx, conn, prefix, canonical, args)
	if err != nil {
		return result, err
	}
	alias := "_pc_result"
	for i := 0; ; i++ {
		conflict := false
		for _, c := range columns {
			if strings.EqualFold(alias, c.Name) {
				conflict = true
				break
			}
		}
		if !conflict {
			break
		}
		alias = "_pc_result_" + strconv.Itoa(i+1)
	}
	wrapped := prefix + "SELECT CAST(to_json(" + alias + ") AS VARCHAR) FROM (" + canonical + ") AS " + alias + " LIMIT " + strconv.Itoa(limits.MaxRows+1)

	stamp("enable_profiler")
	_, enableErr := conn.ExecContext(ctx, "SET enable_profiling='no_output'")
	if enableErr == nil {
		result.ProfileMode = "actual_query"
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			_, _ = conn.ExecContext(cleanup, "PRAGMA disable_profiling")
		}()
	} else {
		// Locked native configuration can reject profiling settings. Do not
		// execute the query twice: EXPLAIN ANALYZE runs the exact wrapper but
		// cannot provide the actual result hash.
		result.ProfileMode = "explain_analyze"
		stamp("native_explain_analyze")
		var label, raw string
		if err := conn.QueryRowContext(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+wrapped, args...).Scan(&label, &raw); err != nil {
			return result, err
		}
		stamp("collect_profile")
		// EXPLAIN ANALYZE may itself publish profiling info on this
		// connection even when profiling settings are locked. Reading it
		// does not execute any additional native statement.
		if info, err := duckdb.GetProfilingInfo(conn); err == nil {
			node := heavyProfileDriverNode(info)
			result.DriverProfile = &node
		}
		node, err := heavyProfileJSON(raw)
		if err != nil {
			return result, err
		}
		result.Profile = &node
		stamp("profile_complete")
		return result, nil
	}

	stamp("native_execute")
	rows, err := conn.QueryContext(ctx, wrapped, args...)
	if err != nil {
		return result, err
	}
	stamp("native_result_read")
	data := []map[string]json.RawMessage{}
	meta, _ := json.Marshal(columns)
	bytes := len(meta) + 256
	for rows.Next() {
		var raw string
		if err = rows.Scan(&raw); err != nil {
			break
		}
		if len(data) >= limits.MaxRows || len(raw) > limits.MaxResultBytes-bytes {
			err = errors.New("result limit")
			break
		}
		var fields map[string]json.RawMessage
		fields, err = exportJSONObject([]byte(raw))
		if err != nil {
			break
		}
		row := make(map[string]json.RawMessage, len(columns))
		for i, column := range columns {
			value, ok := fields[column.Name]
			if !ok {
				err = errors.New("invalid result")
				break
			}
			row[column.Name], err = duckLakeResultValue(value, types[i], 0)
			if err != nil {
				break
			}
		}
		if err != nil {
			break
		}
		encoded, _ := json.Marshal(row)
		bytes += len(encoded) + 1
		if bytes > limits.MaxResultBytes {
			err = errors.New("result limit")
			break
		}
		data = append(data, row)
	}
	if err == nil {
		err = rows.Err()
	}
	record("native_rows_close")
	closeErr := rows.Close()
	if err != nil {
		return result, err
	}
	if closeErr != nil {
		return result, closeErr
	}

	result.Rows = len(data)
	encoded, err := json.Marshal(data)
	if err != nil {
		return result, err
	}
	digest := sha256.Sum256(encoded)
	result.Hash = hex.EncodeToString(digest[:])

	stamp("collect_profile")
	info, e := duckdb.GetProfilingInfo(conn)
	if e != nil {
		return result, e
	}
	node := heavyProfileDriverNode(info)
	result.Profile = &node
	stamp("profile_complete")
	return result, nil
}

func heavyProfileError(ctx context.Context, err error) string {
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "out of memory"), strings.Contains(lower, "interrupt"):
		return "resource"
	case strings.Contains(lower, "unsupported"), strings.Contains(lower, "not implemented"), strings.Contains(lower, "not supported"), strings.Contains(lower, "parser error"):
		return "unsupported"
	default:
		return "unavailable"
	}
}

func heavyProfileDriverNode(info duckdb.ProfilingInfo) HeavyQueryOperator {
	node := HeavyQueryOperator{Metrics: map[string]any{}}
	for k, v := range info.Metrics {
		heavyProfileMetric(node.Metrics, k, v)
	}
	for _, child := range info.Children {
		node.Children = append(node.Children, heavyProfileDriverNode(child))
	}
	return node
}

func heavyProfileJSON(raw string) (HeavyQueryOperator, error) {
	var parsed any
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&parsed); err != nil {
		return HeavyQueryOperator{}, err
	}
	var sanitize func(any, int) HeavyQueryOperator
	sanitize = func(value any, depth int) HeavyQueryOperator {
		node := HeavyQueryOperator{Metrics: map[string]any{}}
		if depth > 64 {
			node.Shape = &HeavyProfileShape{Kind: "depth_limit"}
			return node
		}
		switch item := value.(type) {
		case []any:
			node.Shape = &HeavyProfileShape{Kind: "array", Length: len(item)}
			for _, child := range item {
				node.Children = append(node.Children, sanitize(child, depth+1))
			}
		case map[string]any:
			node.Shape = &HeavyProfileShape{Kind: "object", Length: len(item)}
			// Some profilers represent metric names and values as fields
			// rather than object keys. Accept only the same metric allowlist.
			for _, key := range []string{"name", "metric", "metric_name", "key"} {
				if name, ok := item[key].(string); ok {
					if v, ok := item["value"]; ok {
						heavyProfileMetric(node.Metrics, name, fmt.Sprint(v))
					}
				}
			}
			for _, k := range slices.Sorted(maps.Keys(item)) {
				v := item[k]
				key := strings.ToLower(k)
				// Never traverse potentially sensitive free-form metadata
				// objects or strings, even if they contain JSON.
				switch key {
				case "extra_info", "query_name", "query_text", "sql", "filters", "filter", "projections",
					"paths", "path", "filename", "files", "encryption_config", "parameters", "arguments":
					node.Shape.Fields = append(node.Shape.Fields, key)
					continue
				}
				before := len(node.Metrics)
				heavyProfileMetric(node.Metrics, key, fmt.Sprint(v))
				if len(node.Metrics) != before {
					node.Shape.Fields = append(node.Shape.Fields, key)
					continue
				}
				switch key {
				case "children", "operators", "operator", "metrics", "metric", "metric_name", "key", "value",
					"result", "results", "profile", "profiling", "query", "plan", "data", "name", "type",
					"groups", "nodes", "pipelines", "execution", "execution_plan", "operator_name", "operator_type",
					"system", "io", "storage", "optimizer", "planner", "parser", "physical_planner":
					node.Shape.Fields = append(node.Shape.Fields, key)
				default:
					node.Shape.Unknown++
				}
				switch child := v.(type) {
				case []any, map[string]any:
					node.Children = append(node.Children, sanitize(child, depth+1))
				case string:
					// Only known profile containers may have a second JSON
					// encoding. Data values and unknown strings are ignored.
					switch key {
					case "result", "results", "profile", "profiling", "plan", "data", "children", "operators", "metrics":
						appendEncoded := strings.TrimSpace(child)
						if strings.HasPrefix(appendEncoded, "{") || strings.HasPrefix(appendEncoded, "[") {
							var nested any
							d := json.NewDecoder(strings.NewReader(appendEncoded))
							d.UseNumber()
							if d.Decode(&nested) == nil {
								node.Children = append(node.Children, sanitize(nested, depth+1))
							}
						}
					}
				}
			}
		default:
			node.Shape = &HeavyProfileShape{Kind: "scalar"}
		}
		return node
	}
	return sanitize(parsed, 0), nil
}

// Do not serialize extra_info, query text, projection expressions, filters,
// paths, encryption configuration or any other unconstrained driver strings.
func heavyProfileMetric(dest map[string]any, key, value string) {
	key = strings.ToLower(key)
	switch key {
	case "operator_name", "operator_type", "operator", "name", "type", "operator.type":
		switch strings.TrimSpace(strings.ToUpper(value)) {
		case "READ_PARQUET", "PARQUET_SCAN", "TABLE_SCAN", "SEQ_SCAN", "FILTER", "PROJECTION", "HASH_GROUP_BY",
			"PERFECT_HASH_GROUP_BY", "UNGROUPED_AGGREGATE", "ORDER_BY", "TOP_N", "LIMIT", "STREAMING_LIMIT",
			"EXPLAIN_ANALYZE", "QUERY", "RESULT_COLLECTOR", "HASH_JOIN", "UNION", "EMPTY_RESULT", "DUMMY_SCAN",
			"WINDOW", "CTE", "CTE_SCAN", "COLUMN_DATA_SCAN", "PARQUET", "MULTI_FILE_SCAN", "MERGE_JOIN",
			"NESTED_LOOP_JOIN", "DELIM_SCAN", "PIECEWISE_MERGE_JOIN", "LEFT_DELIM_JOIN", "RIGHT_DELIM_JOIN",
			"COMPARISON_JOIN", "CROSS_PRODUCT", "ART_INDEX_SCAN", "DISTINCT", "MATERIALIZED_CTE":
			dest[key] = strings.TrimSpace(strings.ToUpper(value))
		}
	case "operator_cardinality", "operator_rows_scanned", "operator_timing", "operator_time", "operator_latency",
		"cardinality", "rows_scanned", "timing", "latency", "cpu_time", "cumulative_cardinality", "cumulative_rows_scanned",
		"rows_returned", "result_set_size", "total_bytes_read", "total_bytes_written", "system_peak_buffer_memory",
		"system_peak_temp_dir_size", "blocked_thread_time", "operator_result_set_size", "query_latency", "execution_time",
		"cumulative_operator_timing", "planner", "planner_binding", "optimizer", "physical_planner",
		"time", "duration", "duration_seconds", "seconds", "operator_cpu_time", "operator_wall_time", "execution_time_seconds",
		"rows", "output_rows", "input_rows", "estimated_cardinality", "actual_cardinality", "bytes_read", "bytes_written",
		"files_read", "total_files_read", "row_groups_read", "row_groups_scanned", "row_groups_pruned",
		"query.latency", "query.cpu_time", "query.rows_returned", "query.total_bytes_read", "query.system_peak_buffer_memory",
		"query.system_peak_temp_dir_size", "operator.cardinality", "operator.rows_scanned", "operator.timing",
		"operator.time", "operator.cpu_time", "operator.latency", "operator.rows", "operator.result_set_size",
		"total_time", "total_intermediate_rows", "total_intermediate_size_bytes", "total_row_groups_scanned",
		"total_row_groups_to_scan", "total_rows_scanned", "peak_buffer_memory", "peak_streaming_buffer_size",
		"peak_temp_dir_size", "total_memory_allocated", "intermediate_rows", "intermediate_size_bytes",
		"binding_time", "column_binding", "create_plan", "resolve_types",
		"query.total_time", "query.total_intermediate_rows", "query.total_intermediate_size_bytes",
		"query.total_row_groups_scanned", "query.total_row_groups_to_scan", "query.total_rows_scanned",
		"system.blocked_thread_time", "system.peak_buffer_memory", "system.peak_streaming_buffer_size",
		"system.peak_temp_dir_size", "system.total_memory_allocated", "io.total_bytes_read", "io.total_bytes_written",
		"operator.intermediate_rows", "operator.intermediate_size_bytes", "operator.row_groups_scanned",
		"operator.total_row_groups_to_scan", "optimizer.total_time", "parser.total_time", "planner.binding_time",
		"planner.total_time", "physical_planner.column_binding", "physical_planner.create_plan",
		"physical_planner.resolve_types", "physical_planner.total_time":
		if _, err := strconv.ParseFloat(value, 64); err == nil {
			dest[key] = value
		}
	}
}
