package nativequery

import (
	"encoding/json"
	"strconv"
	"strings"
)

// PartitionAggregate identifies an exact, decomposable output column.
// A zero value is a projected group key.
type PartitionAggregate string

const (
	PartitionCount PartitionAggregate = "count"
	PartitionSum   PartitionAggregate = "sum"
	PartitionMin   PartitionAggregate = "min"
	PartitionMax   PartitionAggregate = "max"
)

type PartitionOrder struct {
	Column                 int
	Descending, NullsFirst bool
}

type PartitionPlan struct {
	Columns []PartitionAggregate
	Order   []PartitionOrder
}

// PartitionPlan recognizes simple, single-source aggregate queries only.
// Each grouping expression must be projected, and order may use projected
// names or ordinals. All other queries execute the original SQL unchanged.
func (s Statement) PartitionPlan() (PartitionPlan, bool) {
	var parsed parsedSelect
	decoder := json.NewDecoder(strings.NewReader(s.serialized))
	decoder.UseNumber()
	if decoder.Decode(&parsed) != nil || len(parsed.Statements) != 1 || !s.usesEvents || s.needsPerson {
		return PartitionPlan{}, false
	}
	node, _ := parsed.Statements[0]["node"].(map[string]any)
	from, _ := node["from_table"].(map[string]any)
	ctes, _ := node["cte_map"].(map[string]any)
	if node["type"] != "SELECT_NODE" || node["aggregate_handling"] != "STANDARD_HANDLING" ||
		nonemptyList(ctes["map"]) || from["type"] != "BASE_TABLE" ||
		!strings.EqualFold(stringField(from, "table_name"), "events") || nonemptyList(from["column_name_alias"]) ||
		node["having"] != nil || node["qualify"] != nil || !partitionRowExpression(node["where_clause"]) {
		return PartitionPlan{}, false
	}
	relation := stringField(from, "alias")
	if relation == "" {
		relation = "events"
	}
	selectList, _ := node["select_list"].([]any)
	var plan PartitionPlan
	names := make(map[string]int)
	var keyCount, aggregateCount int
	for i, value := range selectList {
		expr, _ := value.(map[string]any)
		alias := strings.ToLower(stringField(expr, "alias"))
		column := partitionColumn(expr, relation)
		if column != "" && !partitionEventColumns[column] {
			return PartitionPlan{}, false
		}
		if alias == "" {
			alias = column
		}
		if alias != "" {
			if _, exists := names[alias]; exists {
				return PartitionPlan{}, false
			}
			names[alias] = i
		}
		kind := PartitionAggregate("")
		if expr["class"] == "FUNCTION" {
			name := strings.ToLower(stringField(expr, "function_name"))
			switch name {
			case "count_star", "count", "sum", "min", "max":
				if expr["distinct"] != false || expr["filter"] != nil || expr["export_state"] == true {
					return PartitionPlan{}, false
				}
				order, _ := expr["order_bys"].(map[string]any)
				if nonemptyList(order["orders"]) {
					return PartitionPlan{}, false
				}
				args, _ := expr["arguments"].([]any)
				if name == "count_star" {
					if len(args) != 0 {
						return PartitionPlan{}, false
					}
					kind = PartitionCount
				} else {
					if len(args) != 1 {
						return PartitionPlan{}, false
					}
					arg, _ := args[0].(map[string]any)
					input, _ := arg["expression"].(map[string]any)
					col := partitionColumn(input, relation)
					// Integral source columns have at most 64 bits. A
					// total input of at most MaxInt64 rows cannot overflow
					// HUGEINT, including intermediate mixed-sign sums.
					if arg["name"] != "" || !partitionEventColumns[col] || name == "sum" && !partitionIntegerColumns[col] {
						return PartitionPlan{}, false
					}
					kind = PartitionAggregate(name)
				}
			}
		}
		if kind == "" {
			// Group keys may be direct columns or exact per-row day
			// and string extraction expressions recognized by the reader.
			if column == "" {
				expression := materializedKey(expr, relation)
				if !expression.UTCDay && expression.Property == "" {
					return PartitionPlan{}, false
				}
			}
			keyCount++
		} else {
			aggregateCount++
		}
		plan.Columns = append(plan.Columns, kind)
	}
	if aggregateCount == 0 {
		return PartitionPlan{}, false
	}
	groups, _ := node["group_expressions"].([]any)
	sets, _ := node["group_sets"].([]any)
	if len(groups) != keyCount || keyCount == 0 && len(sets) != 0 || keyCount != 0 && len(sets) != 1 {
		return PartitionPlan{}, false
	}
	seen := make(map[int]bool)
	if keyCount != 0 {
		set, _ := sets[0].([]any)
		if len(set) != keyCount {
			return PartitionPlan{}, false
		}
		for i, group := range groups {
			// A single grouping set must contain every expression.
			n, ok := set[i].(json.Number)
			if !ok || string(n) != strconv.Itoa(i) {
				return PartitionPlan{}, false
			}
			expr, _ := group.(map[string]any)
			index, ok := partitionOutputIndex(expr, names, len(selectList))
			if !ok || seen[index] || plan.Columns[index] != "" {
				return PartitionPlan{}, false
			}
			// DuckDB prefers a source column to a projection alias in
			// GROUP BY. A conflicting alias is safe only if it is that
			// very same direct-column expression.
			if name := partitionColumn(expr, ""); name != "" && partitionEventColumns[name] {
				selected, _ := selectList[index].(map[string]any)
				if partitionColumn(selected, relation) != name {
					return PartitionPlan{}, false
				}
			}
			seen[index] = true
		}
	}
	modifiers, _ := node["modifiers"].([]any)
	for _, mod := range modifiers {
		modifier, _ := mod.(map[string]any)
		if modifier["type"] != "ORDER_MODIFIER" || len(plan.Order) != 0 {
			return PartitionPlan{}, false
		}
		orders, _ := modifier["orders"].([]any)
		for _, order := range orders {
			order, _ := order.(map[string]any)
			expr, _ := order["expression"].(map[string]any)
			index, ok := partitionOutputIndex(expr, names, len(selectList))
			if !ok {
				return PartitionPlan{}, false
			}
			if name := partitionColumn(expr, ""); name != "" && partitionEventColumns[name] {
				selected, _ := selectList[index].(map[string]any)
				if partitionColumn(selected, relation) != name {
					return PartitionPlan{}, false
				}
			}
			switch order["type"] {
			case "ORDER_DEFAULT", "ASCENDING", "DESCENDING":
			default:
				return PartitionPlan{}, false
			}
			switch order["null_order"] {
			case "ORDER_DEFAULT", "NULLS FIRST", "NULLS LAST":
			default:
				return PartitionPlan{}, false
			}
			plan.Order = append(plan.Order, PartitionOrder{Column: index, Descending: order["type"] == "DESCENDING", NullsFirst: order["null_order"] == "NULLS FIRST"})
		}
	}
	return plan, true
}

var partitionIntegerColumns = map[string]bool{
	"id": true, "is_imported": true, "revision": true, "timestamp_ms": true, "received_at_ms": true,
}
var partitionEventColumns = func() map[string]bool {
	columns := map[string]bool{}
	for name := range partitionIntegerColumns {
		columns[name] = true
	}
	for _, name := range strings.Fields("source_id message_id event_type context project_id uuid event distinct_id properties timestamp event_time received_at person_id person_properties") {
		columns[name] = true
	}
	return columns
}()

func partitionColumn(expr map[string]any, relation string) string {
	if expr["class"] != "COLUMN_REF" {
		return ""
	}
	names, _ := expr["column_names"].([]any)
	if len(names) != 1 && (len(names) != 2 || relation == "" || !strings.EqualFold(names[0].(string), relation)) {
		return ""
	}
	name, _ := names[len(names)-1].(string)
	return strings.ToLower(name)
}

func partitionOutputIndex(expr map[string]any, names map[string]int, count int) (int, bool) {
	if name := partitionColumn(expr, ""); name != "" {
		index, ok := names[name]
		return index, ok
	}
	if expr["class"] == "CONSTANT" {
		literal, _ := expr["literal"].(map[string]any)
		if literal["kind"] == "INTEGER" {
			ordinal, err := strconv.Atoi(stringField(literal, "text"))
			return ordinal - 1, err == nil && ordinal > 0 && ordinal <= count
		}
	}
	return 0, false
}

var partitionRowFunctions = func() map[string]bool {
	functions := map[string]bool{}
	for _, name := range strings.Fields("json_extract json_extract_string json_value json_type json_valid json_exists ->> lower upper trim length contains starts_with ends_with date_trunc date_part year month day + - * / // % ~~ !~~ ~~* !~~* like_escape") {
		functions[name] = true
	}
	return functions
}()

func partitionRowExpression(value any) bool {
	switch node := value.(type) {
	case map[string]any:
		switch node["class"] {
		case nil, "", "CONSTANT", "TYPE", "COLUMN_REF", "PARAMETER", "CAST", "CASE", "COMPARISON", "CONJUNCTION", "OPERATOR", "BETWEEN":
		case "FUNCTION":
			if !partitionRowFunctions[strings.ToLower(stringField(node, "function_name"))] ||
				node["distinct"] != false || node["filter"] != nil {
				return false
			}
		default:
			return false
		}
		for _, child := range node {
			if !partitionRowExpression(child) {
				return false
			}
		}
	case []any:
		for _, child := range node {
			if !partitionRowExpression(child) {
				return false
			}
		}
	}
	return true
}
