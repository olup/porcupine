package lake

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"github.com/olup/porcupine/internal/nativequery"
)

func (p analyticalProject) rewriteQueryOwnedExpressions(ctx context.Context, conn *sql.Conn, statement nativequery.Statement, window *QueryTimeRange) (string, []nativequery.MaterializedExpression) {
	properties := make(map[string]bool)
	day := false
	for _, file := range p.manifest.files {
		if file.table != "current_events" || !file.overlaps(window) {
			continue
		}
		tier, keys := directCompactionFilename(file.path)
		for _, key := range keys {
			properties[key] = true
		}
		day = day || tier != 0
	}
	if day {
		// date_trunc on TIMESTAMPTZ is timezone dependent. Verify the setting
		// on the actual execution connection, not another pooled connection.
		var zone string
		day = conn.QueryRowContext(ctx, "SELECT current_setting('TimeZone')").Scan(&zone) == nil && zone == "UTC"
	}
	rewritten, expressions := statement.RewriteMaterializedExpressions(ctx, conn, properties, day)
	if len(expressions) > 0 {
		HostedQueryPhase(ctx, "query_owned_materialized", p.engineID)
	}
	return rewritten, expressions
}

func queryOwnedMaterializedProjection(file queryOwnedFile, schema, names string, expressions []nativequery.MaterializedExpression) (string, string, string) {
	if len(expressions) == 0 {
		return schema, names, ""
	}
	tier, keys := directCompactionFilename(file.path)
	period := tier != 0
	present := false
	for i, expression := range expressions {
		var value string
		if expression.UTCDay {
			if period {
				present = true
				value = queryOwnedCheckedTypedColumn(directCompactionDayColumn.name, "TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ")
			} else {
				value = "date_trunc('day',event_time)"
			}
		} else if index := slices.Index(keys, expression.Property); index >= 0 {
			present = true
			value = queryOwnedCheckedTypedColumn(directTypedPropertyColumn(index, expression.Property).name, "VARCHAR", "VARCHAR")
		} else {
			value = "(properties->>" + LakeLiteral(expression.Property) + ")"
		}
		names += "," + value + " AS " + nativequery.MaterializedColumnName(i)
	}
	if !present {
		return schema, names, ""
	}
	// The versioned direct-compaction filename describes the physical
	// columns, in order. Use a named scan of exactly this layout so a
	// missing advertised column fails binding rather than defaulting NULL.
	// The writer retains all canonical column names and types.
	return "", names, "typed:" + strings.Join(keys, "\x00")
}

// The Parquet scan binds physical types from the footer. Reject a mismatched
// typed field instead of allowing UNION ALL to silently widen its type.
func queryOwnedCheckedTypedColumn(name, physicalType, resultType string) string {
	column := `"` + name + `"`
	return "(CASE WHEN typeof(" + column + ")=" + LakeLiteral(physicalType) + " THEN CAST(" + column + " AS " + resultType + ") ELSE error('invalid materialized Parquet column type') END)"
}
