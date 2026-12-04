package nativequery

import "strings"

// shareableQuery admits unordered reads only when the query returns at most
// one row. The validated AST must project a scalar aggregate over events.
func shareableQuery(statement map[string]any) bool {
	node, _ := statement["node"].(map[string]any)
	if node["type"] != "SELECT_NODE" || node["aggregate_handling"] == "FORCE_AGGREGATES" ||
		nonemptyList(node["group_expressions"]) || nonemptyList(node["group_sets"]) || nonemptyList(node["groups"]) {
		return false
	}
	source, _ := node["from_table"].(map[string]any)
	table, _ := source["table_name"].(string)
	if source["type"] != "BASE_TABLE" || !strings.EqualFold(table, "events") || nonemptyList(source["column_name_alias"]) {
		return false
	}
	columns, _ := node["select_list"].([]any)
	for _, value := range columns {
		expression, _ := value.(map[string]any)
		function, _ := expression["function_name"].(string)
		if expression["class"] != "FUNCTION" || !shareableAggregate(strings.ToLower(function)) {
			return false
		}
	}
	return len(columns) != 0
}

func shareableAggregate(name string) bool {
	switch name {
	case "count", "count_star", "count_if", "bool_and", "bool_or":
		return true
	}
	return false
}

func shareableFunction(name string) bool {
	switch name {
	case "if", "ifnull", "nullif", "coalesce", "lower", "upper", "length", "starts_with", "ends_with", "contains",
		"json_extract", "json_extract_string", "json_value", "json_type", "json_valid", "json_array_length",
		"+", "-", "*", "/", "//", "%", "||":
		return true
	}
	return shareableAggregate(name)
}
