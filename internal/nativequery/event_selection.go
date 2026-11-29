package nativequery

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
)

// PrepareEventSelection places a validated predicate in a fixed deletion SELECT.
func PrepareEventSelection(ctx context.Context, db *sql.DB, predicate string, parameters map[string]string) (string, []any, Statement, error) {
	return prepareQuery(ctx, db, predicate, parameters, "", func(ctx context.Context, db *sql.DB, predicate string) (Statement, error) {
		return inspectEventSelection(ctx, db, predicate, nil)
	})
}

// PrepareEventCorrectionSelection projects replacement JSON for each matching event.
func PrepareEventCorrectionSelection(ctx context.Context, db *sql.DB, predicate, propertiesSQL string, parameters map[string]string) (string, []any, Statement, error) {
	if len(propertiesSQL) == 0 || len(propertiesSQL) > MaxSQLBytes {
		return "", nil, Statement{}, invalidEventProperties()
	}
	return prepareQuery(ctx, db, predicate, parameters, "", func(ctx context.Context, db *sql.DB, predicate string) (Statement, error) {
		return inspectEventSelection(ctx, db, predicate, &propertiesSQL)
	})
}

const selectionPrefix = "SELECT uuid, revision, id, received_at, is_imported, "
const selectionSuffix = "\n, CAST(revision AS VARCHAR), CAST(TRUE AS JSON) FROM events"
const selectionExpressionIndex = 5

func inspectEventSelection(ctx context.Context, db *sql.DB, predicate string, propertiesSQL *string) (Statement, error) {
	template, _, err := parseSelect(ctx, db, selectionPrefix+"TRUE"+selectionSuffix)
	if err != nil {
		return Statement{}, err
	}
	node, _ := template.Statements[0]["node"].(map[string]any)
	columns, _ := node["select_list"].([]any)
	if len(columns) != selectionExpressionIndex+3 {
		return Statement{}, unsupportedSQL()
	}
	stripQueryLocations(node)
	where, err := parseEventExpression(ctx, db, predicate, node, columns, invalidEventPredicate)
	if err != nil {
		return Statement{}, err
	}
	if propertiesSQL == nil {
		node["select_list"] = columns[:selectionExpressionIndex]
	} else {
		properties, err := parseEventExpression(ctx, db, *propertiesSQL, node, columns, invalidEventProperties)
		if err != nil {
			return Statement{}, err
		}
		correctionColumns := columns[selectionExpressionIndex+1:]
		projected, ok := correctionColumns[1].(map[string]any)
		if !ok || projected["child"] == nil {
			return Statement{}, unsupportedSQL()
		}
		projected["child"] = properties
		node["select_list"] = append([]any{columns[0]}, correctionColumns...)
	}
	node["where_clause"] = where
	serialized, err := json.Marshal(template)
	if err != nil {
		return Statement{}, err
	}
	return inspectSelect(template, string(serialized))
}

// Parse each user fragment in its own SELECT. Only its expression node is
// copied into the final statement. Fragments never share a parse boundary.
func parseEventExpression(ctx context.Context, db *sql.DB, raw string, template map[string]any, templateColumns []any, invalid func() error) (map[string]any, error) {
	parsed, _, err := parseSelect(ctx, db, selectionPrefix+raw+selectionSuffix)
	if err != nil {
		return nil, err
	}
	node, _ := parsed.Statements[0]["node"].(map[string]any)
	columns, _ := node["select_list"].([]any)
	if len(columns) != len(templateColumns) {
		return nil, invalid()
	}
	expression, ok := columns[selectionExpressionIndex].(map[string]any)
	if !ok || expression["alias"] != "" {
		return nil, invalid()
	}
	// Source offsets vary with expression length; every other SQL clause
	// must match the trusted template after replacing the expression.
	stripQueryLocations(node)
	columns[selectionExpressionIndex] = templateColumns[selectionExpressionIndex]
	if !reflect.DeepEqual(node, template) {
		return nil, invalid()
	}
	return expression, nil
}

func stripQueryLocations(value any) {
	switch node := value.(type) {
	case map[string]any:
		delete(node, "query_location")
		for _, child := range node {
			stripQueryLocations(child)
		}
	case []any:
		for _, child := range node {
			stripQueryLocations(child)
		}
	}
}

func invalidEventPredicate() error {
	return policyError("invalid_predicate", "Expected one SQL predicate for where", "Supply a Boolean expression over events, without an outer SQL clause or statement.", "where")
}

func invalidEventProperties() error {
	return policyError("invalid_properties_sql", "Expected one SQL expression for properties_sql", "Supply a JSON object expression over events, without an outer SQL clause or statement.", "properties_sql")
}
