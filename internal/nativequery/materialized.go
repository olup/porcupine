package nativequery

import (
	"context"
	"database/sql"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// MaterializedColumnName names an internal projection, not a public SQL column.
func MaterializedColumnName(index int) string {
	return "_pc_typed_" + strconv.Itoa(index)
}

var simplePropertyKey = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

type MaterializedExpression struct {
	Property string
	UTCDay   bool
}

// RewriteMaterializedExpressions substitutes exact string extraction and UTC day expressions
// in a checked, single-source SELECT. All other statements retain their normal
// public relation. The caller still binds the original statement to discover
// result types and column names before executing the rewritten statement.
func (s Statement) RewriteMaterializedExpressions(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, available map[string]bool, utcDay bool) (string, []MaterializedExpression) {
	if (!utcDay && len(available) == 0) || !s.usesEvents {
		return "", nil
	}
	var parsed parsedSelect
	decoder := json.NewDecoder(strings.NewReader(s.serialized))
	decoder.UseNumber()
	if decoder.Decode(&parsed) != nil || len(parsed.Statements) != 1 {
		return "", nil
	}
	node, _ := parsed.Statements[0]["node"].(map[string]any)
	from, _ := node["from_table"].(map[string]any)
	ctes, _ := node["cte_map"].(map[string]any)
	if node["type"] != "SELECT_NODE" || nonemptyList(ctes["map"]) || from["type"] != "BASE_TABLE" ||
		!strings.EqualFold(stringField(from, "table_name"), "events") || nonemptyList(from["column_name_alias"]) {
		return "", nil
	}
	relation := stringField(from, "alias")
	if relation == "" {
		relation = "events"
	}
	if strings.EqualFold(relation, "properties") || strings.EqualFold(relation, "event_time") || strings.HasPrefix(strings.ToLower(relation), "_pc_typed_") {
		return "", nil
	}

	// Only this one table may bind the replacement. A star or whole-row
	// expression could reveal the implementation columns, and a projection
	// alias named properties could bind instead of the input column.
	if !materializedScopeSafe(node, relation) {
		return "", nil
	}
	selected, _ := node["select_list"].([]any)
	matches := make(map[MaterializedExpression][]map[string]any)
	for _, value := range selected {
		expr, _ := value.(map[string]any)
		if alias := stringField(expr, "alias"); strings.EqualFold(alias, "properties") || strings.EqualFold(alias, "event_time") {
			return "", nil
		}
		before := countMaterializedMatches(matches)
		collectMaterializedMatches(expr, relation, available, utcDay, matches)
		if countMaterializedMatches(matches) != before && stringField(expr, "alias") == "" {
			// An implicit expression label is part of the output schema and
			// can also be referenced in ORDER BY and GROUP BY.
			return "", nil
		}
	}
	for field, child := range node {
		if field != "select_list" {
			collectMaterializedMatches(child, relation, available, utcDay, matches)
		}
	}
	if len(matches) == 0 || len(matches) > 50 {
		return "", nil
	}
	keys := make([]MaterializedExpression, 0, len(matches))
	for key := range matches {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b MaterializedExpression) int { return strings.Compare(a.Property, b.Property) })
	for i, key := range keys {
		for _, expr := range matches[key] {
			alias := stringField(expr, "alias")
			clear(expr)
			expr["class"], expr["type"], expr["alias"] = "COLUMN_REF", "COLUMN_REF", alias
			expr["column_names"] = []any{relation, MaterializedColumnName(i)}
		}
	}
	serialized, err := json.Marshal(parsed)
	if err != nil {
		return "", nil
	}
	var rewritten string
	if err := db.QueryRowContext(ctx, "SELECT json_deserialize_sql(?)", string(serialized)).Scan(&rewritten); err != nil {
		return "", nil
	}
	return rewritten, keys
}

func stringField(node map[string]any, key string) string {
	s, _ := node[key].(string)
	return s
}

func materializedScopeSafe(node map[string]any, relation string) bool {
	kind, class := stringField(node, "type"), stringField(node, "class")
	if class == "STAR" || class == "SUBQUERY" || kind == "SET_OPERATION_NODE" {
		return false
	}
	if alias := strings.ToLower(stringField(node, "alias")); strings.HasPrefix(alias, "_pc_typed_") {
		return false
	}
	if class == "COLUMN_REF" {
		columns, _ := node["column_names"].([]any)
		for _, column := range columns {
			name, _ := column.(string)
			name = strings.ToLower(name)
			if strings.HasPrefix(name, "_pc_typed_") {
				return false
			}
		}
		if len(columns) == 1 {
			name, _ := columns[0].(string)
			if strings.EqualFold(name, relation) || strings.EqualFold(name, "events") {
				return false
			}
		} else {
			if len(columns) != 2 {
				return false
			}
			qualifier, _ := columns[0].(string)
			if !strings.EqualFold(qualifier, relation) {
				return false
			}
		}
	}
	for _, child := range node {
		if !materializedChildrenSafe(child, relation) {
			return false
		}
	}
	return true
}

func materializedChildrenSafe(value any, relation string) bool {
	switch node := value.(type) {
	case map[string]any:
		if stringField(node, "type") == "SELECT_NODE" {
			return false
		}
		return materializedScopeSafe(node, relation)
	case []any:
		for _, child := range node {
			if !materializedChildrenSafe(child, relation) {
				return false
			}
		}
	}
	return true
}

func countMaterializedMatches(matches map[MaterializedExpression][]map[string]any) int {
	n := 0
	for _, nodes := range matches {
		n += len(nodes)
	}
	return n
}

func collectMaterializedMatches(value any, relation string, available map[string]bool, utcDay bool, matches map[MaterializedExpression][]map[string]any) {
	switch node := value.(type) {
	case map[string]any:
		if key := materializedKey(node, relation); key.UTCDay && utcDay || key.Property != "" && available[key.Property] {
			matches[key] = append(matches[key], node)
			return
		}
		for _, child := range node {
			collectMaterializedMatches(child, relation, available, utcDay, matches)
		}
	case []any:
		for _, child := range node {
			collectMaterializedMatches(child, relation, available, utcDay, matches)
		}
	}
}

func materializedKey(node map[string]any, relation string) MaterializedExpression {
	if node["class"] != "FUNCTION" || node["distinct"] == true || node["filter"] != nil {
		return MaterializedExpression{}
	}
	name := strings.ToLower(stringField(node, "function_name"))
	if name != "->>" && name != "json_extract_string" && name != "date_trunc" {
		return MaterializedExpression{}
	}
	orders, _ := node["order_bys"].(map[string]any)
	if nonemptyList(orders["orders"]) {
		return MaterializedExpression{}
	}
	args, _ := node["arguments"].([]any)
	if len(args) != 2 {
		return MaterializedExpression{}
	}
	left, _ := args[0].(map[string]any)
	right, _ := args[1].(map[string]any)
	if stringField(left, "name") != "" || stringField(right, "name") != "" {
		return MaterializedExpression{}
	}
	base, _ := left["expression"].(map[string]any)
	path, _ := right["expression"].(map[string]any)
	column := "properties"
	if name == "date_trunc" {
		base, path = path, base
		column = "event_time"
	}
	if base["class"] != "COLUMN_REF" || path["class"] != "CONSTANT" {
		return MaterializedExpression{}
	}
	columns, _ := base["column_names"].([]any)
	if len(columns) != 1 && len(columns) != 2 {
		return MaterializedExpression{}
	}
	baseName, _ := columns[len(columns)-1].(string)
	if !strings.EqualFold(baseName, column) {
		return MaterializedExpression{}
	}
	if len(columns) == 2 {
		qualifier, _ := columns[0].(string)
		if !strings.EqualFold(qualifier, relation) {
			return MaterializedExpression{}
		}
	}
	literal, _ := path["literal"].(map[string]any)
	if literal["kind"] != "STRING" {
		return MaterializedExpression{}
	}
	key := stringField(literal, "text")
	if name == "date_trunc" {
		return MaterializedExpression{UTCDay: strings.EqualFold(key, "day")}
	}
	// The writer uses the bare arrow path. The equivalent $.key spelling
	// for a simple top-level name has no path syntax or escape ambiguities.
	if name == "json_extract_string" {
		var found bool
		key, found = strings.CutPrefix(key, "$.")
		if !found || !simplePropertyKey.MatchString(key) {
			return MaterializedExpression{}
		}
	}
	return MaterializedExpression{Property: key}
}
