package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/nativequery"
)

func (s *DuckLakeStore) Query(ctx context.Context, project, rawSQL string, parameters map[string]string, limits QueryExecutionLimits) (AnalyticsResult, error) {
	return queryProject(ctx, attachedProjectLease(s.LeaseProject), project, rawSQL, parameters, limits)
}

func queryProject(ctx context.Context, lease analyticalProjectLease, project, rawSQL string, parameters map[string]string, limits QueryExecutionLimits) (AnalyticsResult, error) {
	if limits.Timeout <= 0 || limits.MaxRows < 1 || limits.MaxRows > 100000 || limits.MaxResultBytes < 256 || limits.MaxResultBytes > 64<<20 {
		return AnalyticsResult{}, apierr.New(500, "invalid interactive execution limits")
	}
	ctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()
	p, release, err := lease(ctx, project)
	if err != nil {
		return AnalyticsResult{}, duckLakeProjectError(ctx, err)
	}
	defer release()
	prepare := nativequery.PrepareQuery
	maxRows := limits.MaxRows
	selection := limits.EventSelection
	correction := selection != nil && selection.PropertiesSQL != nil
	if selection != nil {
		if selection.MaxMatches <= 0 {
			return AnalyticsResult{}, apierr.New(500, "invalid event selection limits")
		}
		prepare = nativequery.PrepareEventSelection
		if correction {
			prepare = func(ctx context.Context, db *sql.DB, predicate string, params map[string]string) (string, []any, nativequery.Statement, error) {
				return nativequery.PrepareEventCorrectionSelection(ctx, db, predicate, *selection.PropertiesSQL, params)
			}
		}
		maxRows = min(maxRows, selection.MaxMatches)
	} else if limits.InternalParameter != "" {
		prepare = func(ctx context.Context, db *sql.DB, raw string, params map[string]string) (string, []any, nativequery.Statement, error) {
			return nativequery.PrepareQueryWithInternalParameter(ctx, db, raw, params, limits.InternalParameter)
		}
	}
	HostedQueryPhase(ctx, "prepare_sql", p.engineID)
	canonical, args, statement, err := prepare(ctx, p.DB, rawSQL, parameters)
	if err != nil {
		if ctx.Err() != nil {
			return AnalyticsResult{}, apierr.New(429, "analytics execution time limit reached")
		}
		return AnalyticsResult{}, duckLakeValidationError(ctx, err)
	}
	prefix := ""
	if statement.UsesEvents() && !statement.NeedsPerson() {
		prefix = eventQueryCTE("_pc_events_core", limits.TimeRange)
	} else if limits.TimeRange != nil {
		prefix = eventQueryCTE("events", limits.TimeRange)
	}
	start := time.Now()
	HostedQueryPhase(ctx, "native_connection", p.engineID)
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return AnalyticsResult{}, DuckLakeQueryError(ctx, err)
	}
	defer func() {
		HostedQueryPhase(ctx, "native_connection_close", p.engineID)
		_ = conn.Close()
	}()
	rewritten := ""
	var indexedPlan *queryOwnedPersonPlan
	if p.manifest != nil {
		if statement.UsesEvents() {
			var materialized []nativequery.MaterializedExpression
			var event *string
			if selection == nil {
				event = statement.RequiredEvent()
				rewritten, materialized = p.rewriteQueryOwnedExpressions(ctx, conn, statement, limits.TimeRange)
			}
			var plan **queryOwnedPersonPlan
			if selection == nil && limits.InternalParameter == "" && statement.NeedsPerson() {
				if _, ok := identifyPersonBucketTemplate(rawSQL); ok {
					plan = &indexedPlan
				}
			}
			unbind, err := p.bindQueryOwnedViewsWithPersonPlan(ctx, conn, limits.TimeRange, event, statement.NeedsPerson(), true, plan, materialized...)
			if err != nil {
				return AnalyticsResult{}, DuckLakeQueryError(ctx, err)
			}
			defer unbind()
			if day := queryOwnedAlignedDayColumn(limits.TimeRange, materialized); day != "" {
				source := "_pc_events_core"
				if statement.NeedsPerson() {
					source = "events"
				}
				prefix = eventQueryCTEForColumn(source, limits.TimeRange, day)
			}
			prefix = strings.ReplaceAll(prefix, "FROM main.", "FROM temp.main.")
			if prefix == "" {
				prefix = "WITH events AS NOT MATERIALIZED (SELECT * FROM temp.main.events) "
			}
		} else {
			prefix = ""
		}
	}
	var columns []AnalyticsResultColumn
	var types []duckdb.TypeInfo
	if correction {
		// The trusted projection fixes these types even when parameter-driven
		// overloads leave DuckDB's prepared statement metadata unresolved.
		columns = []AnalyticsResultColumn{
			{Name: "uuid", Type: "VARCHAR"},
			{Name: "revision", Type: "VARCHAR"},
			{Name: "new_properties", Type: "JSON"},
		}
	} else {
		HostedQueryPhase(ctx, "bind_result_columns", p.engineID)
		columns, types, err = duckLakeResultColumns(ctx, conn, prefix, canonical, args)
		if err != nil {
			return AnalyticsResult{}, DuckLakeQueryError(ctx, err)
		}
	}
	if p.manifest != nil && selection == nil && limits.InternalParameter == "" && statement.NeedsPerson() {
		if template, ok := identifyPersonBucketTemplate(rawSQL); ok {
			window := personBucketWindow(template, limits.TimeRange, parameters)
			buckets := personBucketInitialCount(template, p.manifest, window, p.sharedStore.Config.MemoryLimitMB)
			if indexedPlan != nil || template.name != "daily-volume" || buckets > 1 {
				if indexedPlan != nil {
					HostedQueryPhase(ctx, "query_owned_person_index", p.engineID)
				}
				result, err := executePersonBuckets(ctx, conn, p.engineID, "temp.main.events", canonical, args, columns, types, limits, template, buckets, indexedPlan)
				if err != nil {
					return AnalyticsResult{}, err
				}
				result.Statistics.Elapsed = time.Since(start).Seconds()
				return result, nil
			}
		}
	}
	if rewritten != "" {
		canonical = rewritten
	}
	result, err := executeAnalyticsRows(ctx, conn, p.engineID, prefix, canonical, args, columns, types, limits, maxRows, correction)
	if err != nil {
		return AnalyticsResult{}, DuckLakeQueryError(ctx, err)
	}
	result.Statistics.Elapsed = time.Since(start).Seconds()
	return result, nil
}

func personBucketInitialCount(template personBucketTemplate, manifest *queryOwnedManifest, window *QueryTimeRange, memoryMB int) int {
	base := personBucketCount(manifest, window, memoryMB)
	switch template.name {
	case "daily-volume":
		return base
	case "heavy-distinct", "retention", "heavy-retention", "heavy-retention-profile":
		// These plans aggregate raw actors before joining identity links. Start
		// with one scan; split on a native resource error if cardinality is high.
		return 1
	case "ordered-funnel", "round7-funnel-three-original", "round7-funnel-four-original", "round7-funnel-four", "heavy-funnel", "heavy-funnel-profile":
		// The funnel buffers only rows matching a step, with a timestamp and
		// compact mask. Use fewer initial buckets than the full-event plan;
		// the adaptive split still handles unusually dense step activity.
		return (base + 2) / 3
	default:
		return base
	}
}

func executeAnalyticsRows(ctx context.Context, conn *sql.Conn, engineID uint64, prefix, canonical string, args []any, columns []AnalyticsResultColumn, types []duckdb.TypeInfo, limits QueryExecutionLimits, maxRows int, correction bool) (AnalyticsResult, error) {
	selection := limits.EventSelection
	columnAliases := ""
	if correction {
		columnAliases = "(uuid,revision,new_properties)"
	}
	alias := "_pc_result"
	for suffix := 0; ; suffix++ {
		conflict := false
		for _, column := range columns {
			if strings.EqualFold(alias, column.Name) {
				conflict = true
				break
			}
		}
		if !conflict {
			break
		}
		alias = "_pc_result_" + strconv.Itoa(suffix+1)
	}
	result := AnalyticsResult{Meta: columns, Data: []map[string]json.RawMessage{}}
	metadata, _ := json.Marshal(result.Meta)
	bytes := len(metadata) + 256
	if bytes > limits.MaxResultBytes {
		return AnalyticsResult{}, apierr.Detailed(429, "result_byte_limit", "analytics result byte limit reached", "Select fewer columns or use create-event-export for a larger result.", "")
	}
	HostedQueryPhase(ctx, "native_execute", engineID)
	rows, err := conn.QueryContext(ctx, prefix+"SELECT CAST(to_json("+alias+") AS VARCHAR) FROM ("+canonical+") AS "+alias+columnAliases+" LIMIT "+strconv.Itoa(maxRows+1), args...)
	if err != nil {
		return AnalyticsResult{}, err
	}
	defer func() {
		HostedQueryPhase(ctx, "native_rows_close", engineID)
		_ = rows.Close()
	}()
	HostedQueryPhase(ctx, "native_result_read", engineID)
	for rows.Next() {
		if selection != nil && len(result.Data) >= selection.MaxMatches {
			if correction {
				return AnalyticsResult{}, apierr.Detailed(422, "event_correction_match_limit", "Too many events match the correction query", "Narrow where or time_range and retry.", "where")
			}
			return AnalyticsResult{}, apierr.Detailed(422, "event_deletion_match_limit", "Too many events match the deletion query", "Narrow where or time_range and retry.", "where")
		}
		if len(result.Data) >= maxRows {
			return AnalyticsResult{}, apierr.Detailed(429, "result_row_limit", "analytics result row limit reached", "Reduce the result or use create-event-export for a larger CSV or JSONL export.", "")
		}
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return AnalyticsResult{}, err
		}
		if len(raw) > limits.MaxResultBytes-bytes {
			return AnalyticsResult{}, apierr.Detailed(429, "result_byte_limit", "analytics result byte limit reached", "Select fewer columns or use create-event-export for a larger result.", "")
		}
		fields, err := exportJSONObject([]byte(raw))
		if err != nil {
			return AnalyticsResult{}, apierr.New(400, "unsupported analytics result value")
		}
		if len(fields) != len(columns) {
			return AnalyticsResult{}, apierr.New(503, "invalid DuckLake result")
		}
		row := make(map[string]json.RawMessage, len(columns))
		for i, column := range columns {
			value, ok := fields[column.Name]
			if !ok {
				return AnalyticsResult{}, apierr.New(503, "invalid DuckLake result")
			}
			if !correction {
				value, err = duckLakeResultValue(value, types[i], 0)
				if err != nil {
					return AnalyticsResult{}, apierr.New(400, "unsupported analytics result value")
				}
			}
			row[column.Name] = value
		}
		encoded, err := json.Marshal(row)
		if err != nil {
			return AnalyticsResult{}, apierr.New(503, "invalid DuckLake result")
		}
		bytes += len(encoded) + 1
		if bytes > limits.MaxResultBytes {
			return AnalyticsResult{}, apierr.Detailed(429, "result_byte_limit", "analytics result byte limit reached", "Select fewer columns or use create-event-export for a larger result.", "")
		}
		result.Data = append(result.Data, row)
	}
	if err := rows.Err(); err != nil {
		return AnalyticsResult{}, err
	}
	result.Rows = uint64(len(result.Data))
	return result, nil
}

// The SQL policy reserves the unqualified events name. This statement-local
// CTE supplies that relation to every user query node without changing the
// project view or the connection. Keep it inline so scans can push filters down.
func eventQueryCTE(source string, window *QueryTimeRange) string {
	return eventQueryCTEForColumn(source, window, "")
}

func queryOwnedAlignedDayColumn(window *QueryTimeRange, expressions []nativequery.MaterializedExpression) string {
	if window == nil || !window.From.Equal(window.From.UTC().Truncate(24*time.Hour)) ||
		!window.To.Equal(window.To.UTC().Truncate(24*time.Hour)) {
		return ""
	}
	for i, expression := range expressions {
		if expression.UTCDay {
			return nativequery.MaterializedColumnName(i)
		}
	}
	return ""
}

func eventQueryCTEForColumn(source string, window *QueryTimeRange, day string) string {
	query := "WITH events AS NOT MATERIALIZED (SELECT * FROM main." + source
	if window != nil {
		if day != "" {
			// Only exact UTC-midnight bounds may use the equivalent day column.
			query += " WHERE " + day + " >= make_timestamptz(" + strconv.FormatInt(window.From.UnixMicro(), 10) + ") AND " +
				day + " < make_timestamptz(" + strconv.FormatInt(window.To.UnixMicro(), 10) + ")"
		} else {
			query += " WHERE " + eventTimeBound(window.From, true) + " AND " + eventTimeBound(window.To, false)
		}
	}
	return query + ") "
}

func eventTimeBound(bound time.Time, inclusive bool) string {
	microseconds := bound.UnixMicro()
	instant := "make_timestamptz(" + strconv.FormatInt(microseconds, 10) + ")"
	if bound.Nanosecond()%1000 == 0 {
		if inclusive {
			return "event_time >= " + instant
		}
		return "event_time < " + instant
	}

	// TIMESTAMPTZ stores microseconds. For rows in the endpoint microsecond,
	// compare the original UTC timestamp's fractional seconds at full precision.
	fraction := "rpad(rtrim(substr(timestamp, 21), 'Z'), 9, '0')"
	nanoseconds := LakeLiteral(bound.Format(".000000000")[1:])
	if inclusive {
		return "event_time >= " + instant + " AND (event_time > " + instant + " OR " + fraction + " >= " + nanoseconds + ")"
	}
	next := "make_timestamptz(" + strconv.FormatInt(microseconds+1, 10) + ")"
	return "event_time < " + next + " AND (event_time < " + instant + " OR " + fraction + " < " + nanoseconds + ")"
}

func duckLakeValidationError(ctx context.Context, err error) error {
	var policy *nativequery.Error
	if errors.As(err, &policy) {
		return apierr.Detailed(400, policy.Code, policy.Message, policy.Hint, policy.Field)
	}
	var managed *apierr.Error
	if errors.As(err, &managed) {
		return managed
	}
	if ctx.Err() != nil {
		return DuckLakeQueryError(ctx, err)
	}
	return apierr.Detailed(400, "unsupported_sql", "Unsupported DuckDB SQL", "Use one SELECT against events. Read get-event-schema for supported sources, expressions and functions.", "")
}

func duckLakeProjectError(ctx context.Context, err error) error {
	var managed *apierr.Error
	if errors.As(err, &managed) {
		return managed
	}
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return DuckLakeQueryError(ctx, err)
	}
	return apierr.New(503, "DuckLake storage unavailable")
}

var duckLakeUnknownColumn = regexp.MustCompile(`Referenced column "([A-Za-z_][A-Za-z0-9_]{0,63})" not found`)

func DuckLakeQueryError(ctx context.Context, err error) error {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return apierr.New(429, "analytics execution time limit reached")
	}
	var managed *apierr.Error
	if errors.As(err, &managed) {
		return managed
	}
	var failure *duckdb.Error
	if errors.As(err, &failure) {
		switch failure.Type {
		case duckdb.ErrorTypeOutOfMemory, duckdb.ErrorTypeInterrupt:
			return apierr.New(429, "analytics resource limit reached")
		case duckdb.ErrorTypeBinder:
			firstLine := strings.SplitN(failure.Msg, "\n", 2)[0]
			if strings.Contains(firstLine, "Referenced column") && strings.Contains(firstLine, "not found") {
				field := ""
				if match := duckLakeUnknownColumn.FindStringSubmatch(firstLine); match != nil {
					field = match[1]
				}
				return apierr.Detailed(400, "unknown_column", "Unknown column in analytics query", "Read get-event-schema for columns. Custom properties use json_extract_string(properties,'$.key'). Check CTE and alias names as well.", field)
			}
			return apierr.Detailed(400, "type_mismatch", "Invalid argument types or query binding", "Check function argument types, casts, aliases and GROUP BY expressions. Read get-event-schema for column types.", "")
		case duckdb.ErrorTypeConversion, duckdb.ErrorTypeOutOfRange:
			return apierr.Detailed(400, "invalid_value", "Value cannot be converted to the requested type", "Check property values and casts. TRY_CAST returns NULL for values that cannot be converted.", "")
		case duckdb.ErrorTypeDivideByZero:
			return apierr.Detailed(400, "division_by_zero", "Division by zero in analytics query", "Use nullif(denominator,0) before division.", "")
		case duckdb.ErrorTypeParser:
			return apierr.Detailed(400, "invalid_sql", "Invalid DuckDB SQL syntax", "Use one SELECT and DuckDB $name placeholders; inspect the query against get-event-schema.", "")
		case duckdb.ErrorTypeCatalog:
			return apierr.Detailed(400, "unknown_reference", "Unknown analytics reference", "Read get-event-schema for the events table and allowed functions. Check CTE and alias names.", "")
		case duckdb.ErrorTypeInvalidInput, duckdb.ErrorTypeNotImplemented, duckdb.ErrorTypeInvalidType, duckdb.ErrorTypeMismatchType,
			duckdb.ErrorTypeParameterNotAllowed, duckdb.ErrorTypeParameterNotResolved:
			return apierr.Detailed(400, "invalid_query", "Invalid DuckDB analytics query", "Check function arguments, parameter values and casts against get-event-schema.", "")
		}
	}
	return apierr.New(503, "DuckLake query unavailable")
}

func (s *DuckLakeStore) Catalog(ctx context.Context, input EventCatalogInput) (EventCatalog, error) {
	return catalogProject(ctx, attachedProjectLease(s.LeaseProject), input)
}

// The writers keep at most one link per anonymous_id and one profile per
// identified_id, so the catalog can skip both joins.
const duckLakeCatalogVisibility = ` WHERE identity_snapshot=''`
const duckLakeCatalogRows = ` FROM lake.current_events` + duckLakeCatalogVisibility
const duckLakeCatalogAggregateColumns = `SELECT event, CAST(count(*) AS VARCHAR), min(id), max(id)`
const duckLakeCatalogAggregateSQL = duckLakeCatalogAggregateColumns + duckLakeCatalogRows
const duckLakeCatalogPointerColumns = `arg_min(received_at,id), arg_max(received_at,id), arg_max(uuid,id), arg_max(timestamp,id)`
const duckLakeCatalogDetailsSQL = `SELECT event, ` + duckLakeCatalogPointerColumns + duckLakeCatalogRows + ` AND id IN (?`
const duckLakeCatalogSampleBoundsSQL = `SELECT coalesce(min(id),0), coalesce(max(id),0) FROM (SELECT id` + duckLakeCatalogRows + ` AND event=? ORDER BY id DESC LIMIT 1000)`
const duckLakeCatalogSampleSQL = `SELECT uuid,received_at,properties` + duckLakeCatalogRows + ` AND event=? AND id BETWEEN ? AND ? ORDER BY id DESC LIMIT 1000`

func catalogProject(ctx context.Context, lease analyticalProjectLease, input EventCatalogInput) (EventCatalog, error) {
	input, err := NormalizeCatalogInput(input)
	if err != nil {
		return EventCatalog{}, err
	}
	project, event, limit, offset := input.ID, input.Event, input.Limit, input.Offset
	p, release, err := lease(ctx, project)
	if err != nil {
		return EventCatalog{}, duckLakeProjectError(ctx, err)
	}
	defer release()
	HostedQueryPhase(ctx, "begin_native_transaction", p.engineID)
	tx, unbind, err := p.beginAnalyticalRead(ctx)
	if err != nil {
		return EventCatalog{}, DuckLakeQueryError(ctx, err)
	}
	defer unbind()
	defer func() {
		HostedQueryPhase(ctx, "native_transaction_close", p.engineID)
		_ = tx.Rollback()
	}()
	query := duckLakeCatalogAggregateSQL
	args := []any{limit + 1, offset}
	if event != "" {
		query += " AND event=?"
		args = []any{event, limit + 1, offset}
	}
	query += " GROUP BY event ORDER BY max(id) DESC LIMIT ? OFFSET ?"
	HostedQueryPhase(ctx, "native_execute", p.engineID)
	rows, err := tx.QueryContext(ctx, p.analyticalSQL(query), args...)
	if err != nil {
		return EventCatalog{}, DuckLakeQueryError(ctx, err)
	}
	defer func(rows *sql.Rows) {
		HostedQueryPhase(ctx, "native_rows_close", p.engineID)
		_ = rows.Close()
	}(rows)
	HostedQueryPhase(ctx, "native_result_read", p.engineID)
	result := EventCatalog{Events: []EventCatalogEvent{}, Properties: []EventCatalogProperty{}, Sampling: EventCatalogSampling{
		PropertiesRequested: event != "", SampleEventLimit: 1000, KeysPerEventLimit: 200, MaxPropertyNameBytes: 200, PropertyLimit: input.PropertyLimit,
	}}
	var ids []any
	positions := make(map[string]int)
	for rows.Next() {
		var item EventCatalogEvent
		var firstID, lastID int64
		if err := rows.Scan(&item.Event, &item.Count, &firstID, &lastID); err != nil {
			return EventCatalog{}, DuckLakeQueryError(ctx, err)
		}
		ids = append(ids, firstID, lastID)
		positions[item.Event] = len(result.Events)
		result.Events = append(result.Events, item)
	}
	if err := rows.Err(); err != nil {
		return EventCatalog{}, DuckLakeQueryError(ctx, err)
	}
	if len(ids) > 0 {
		HostedQueryPhase(ctx, "native_execute", p.engineID)
		rows, err = tx.QueryContext(ctx, p.analyticalSQL(duckLakeCatalogDetailsSQL)+strings.Repeat(",?", len(ids)-1)+") GROUP BY event", ids...)
		if err != nil {
			return EventCatalog{}, DuckLakeQueryError(ctx, err)
		}
		defer func(rows *sql.Rows) {
			HostedQueryPhase(ctx, "native_rows_close", p.engineID)
			_ = rows.Close()
		}(rows)
		HostedQueryPhase(ctx, "native_result_read", p.engineID)
		for rows.Next() {
			var item EventCatalogEvent
			if err := rows.Scan(&item.Event, &item.FirstReceivedAt, &item.LastReceivedAt, &item.LatestEventUUID, &item.LatestEventTimestamp); err != nil {
				return EventCatalog{}, DuckLakeQueryError(ctx, err)
			}
			if i, ok := positions[item.Event]; ok {
				item.Count = result.Events[i].Count
				result.Events[i] = item
			}
		}
		if err := rows.Err(); err != nil {
			return EventCatalog{}, DuckLakeQueryError(ctx, err)
		}
	}
	if len(result.Events) > limit {
		result.Events = result.Events[:limit]
		next := offset + limit
		if next <= 10000 {
			result.NextOffset = &next
		} else {
			result.Sampling.PaginationTruncated = true
		}
	}
	if event == "" {
		return result, nil
	}
	var firstID, lastID int64
	HostedQueryPhase(ctx, "native_execute", p.engineID)
	if err := tx.QueryRowContext(ctx, p.analyticalSQL(duckLakeCatalogSampleBoundsSQL), event).Scan(&firstID, &lastID); err != nil {
		return EventCatalog{}, DuckLakeQueryError(ctx, err)
	}
	// Project event IDs are unique, so this interval selects the same top 1000 in this snapshot.
	rows, err = tx.QueryContext(ctx, p.analyticalSQL(duckLakeCatalogSampleSQL), event, firstID, lastID)
	if err != nil {
		return EventCatalog{}, DuckLakeQueryError(ctx, err)
	}
	defer func(rows *sql.Rows) {
		HostedQueryPhase(ctx, "native_rows_close", p.engineID)
		_ = rows.Close()
	}(rows)
	HostedQueryPhase(ctx, "native_result_read", p.engineID)
	type propertySample struct {
		count int
		types map[string]bool
		uuid  string
		at    string
	}
	properties := map[string]*propertySample{}
	for rows.Next() {
		var uuid, at, raw string
		if err := rows.Scan(&uuid, &at, &raw); err != nil {
			return EventCatalog{}, DuckLakeQueryError(ctx, err)
		}
		var object map[string]json.RawMessage
		if json.Unmarshal([]byte(raw), &object) != nil {
			return EventCatalog{}, apierr.New(503, "invalid DuckLake property sample")
		}
		keys := make([]string, 0, len(object))
		for key := range object {
			if catalogPropertyEligible(input, key) {
				keys = append(keys, key)
			}
		}
		slices.Sort(keys)
		for _, key := range keys[:min(len(keys), 200)] {
			sample := properties[key]
			if sample == nil {
				if len(properties) >= input.PropertyLimit+1 {
					maximum := ""
					for candidate := range properties {
						maximum = max(maximum, candidate)
					}
					if key >= maximum {
						continue
					}
					delete(properties, maximum)
				}
				sample = &propertySample{types: map[string]bool{}, uuid: uuid, at: at}
				properties[key] = sample
			}
			sample.count++
			sample.types[duckLakeJSONType(object[key])] = true
		}
	}
	if err := rows.Err(); err != nil {
		return EventCatalog{}, DuckLakeQueryError(ctx, err)
	}
	for _, key := range slices.Sorted(maps.Keys(properties)) {
		sample := properties[key]
		types := slices.Sorted(maps.Keys(sample.types))
		result.Properties = append(result.Properties, EventCatalogProperty{Key: key, Types: types, SampleOccurrences: strconv.Itoa(sample.count), LatestEventUUID: sample.uuid, LastReceivedAt: sample.at})
	}
	finishCatalogProperties(&result, input)
	return result, nil
}

func duckLakeJSONType(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return "Null"
	}
	switch s[0] {
	case '"':
		return "String"
	case '{':
		return "Object"
	case '[':
		return "Array"
	case 't', 'f':
		return "Bool"
	default:
		if strings.ContainsAny(s, ".eE") {
			return "Float64"
		}
		return "Int64"
	}
}
