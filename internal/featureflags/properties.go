package featureflags

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

func matchesProperties(filters []Property, distinctID string, properties map[string]any) bool {
	for _, filter := range filters {
		value, present := properties[filter.Key]
		if !present && filter.Key == "distinct_id" {
			value, present = distinctID, true
		}
		if !matchesProperty(filter, value, present) {
			return false
		}
	}
	return true
}

func matchesProperty(filter Property, actual any, present bool) bool {
	switch filter.Operator {
	case "is_set":
		return present
	case "is_not_set":
		return !present
	}
	if filter.Value == nil {
		return false
	}
	switch filter.Operator {
	case "is_not", "not_icontains", "not_starts_with", "not_ends_with":
		if !present {
			return true
		}
	}
	if !present {
		return false
	}

	switch filter.Operator {
	case "", "exact":
		return exactMatch(filter.Value, actual)
	case "is_not":
		return !exactMatch(filter.Value, actual)
	case "gt", "gte", "lt", "lte":
		return compareNumbers(filter.Operator, filter.Value, actual)
	case "icontains", "not_icontains", "starts_with", "not_starts_with", "ends_with", "not_ends_with":
		want, got := asciiLower(propertyString(filter.Value)), asciiLower(propertyString(actual))
		switch filter.Operator {
		case "icontains", "not_icontains":
			return strings.Contains(got, want) == (filter.Operator == "icontains")
		case "starts_with", "not_starts_with":
			return strings.HasPrefix(got, want) == (filter.Operator == "starts_with")
		default:
			return strings.HasSuffix(got, want) == (filter.Operator == "ends_with")
		}
	default:
		return false
	}
}

func compareNumbers(operator string, want, got any) bool {
	left, leftOK := propertyNumber(got)
	right, rightOK := propertyNumber(want)
	if !leftOK || !rightOK {
		return false
	}
	switch operator {
	case "gt":
		return left > right
	case "gte":
		return left >= right
	case "lt":
		return left < right
	default:
		return left <= right
	}
}

func propertyNumber(value any) (float64, bool) {
	number, err := strconv.ParseFloat(propertyString(value), 64)
	return number, err == nil && !math.IsNaN(number) && !math.IsInf(number, 0)
}

// exactMatch preserves v1 truthiness before Unicode case-insensitive equality.
func exactMatch(want, got any) bool {
	if isBooleanFilter(want) {
		return isTruthy(want) == isTruthy(got)
	}
	caser := cases.Lower(language.Und)
	target := caser.String(propertyString(got))
	if alternatives, ok := want.([]any); ok {
		for _, alternative := range alternatives {
			if caser.String(propertyString(alternative)) == target {
				return true
			}
		}
		return false
	}
	return caser.String(propertyString(want)) == target
}

func isBooleanFilter(value any) bool {
	switch val := value.(type) {
	case bool:
		return true
	case string:
		lower := asciiLower(val)
		return lower == "true" || lower == "false"
	case []any:
		for _, item := range val {
			if !isBooleanFilter(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func isTruthy(value any) bool {
	switch val := value.(type) {
	case bool:
		return val
	case string:
		return asciiLower(val) == "true"
	case []any:
		for _, item := range val {
			if !isTruthy(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func asciiLower(value string) string {
	lowered := []byte(value)
	for i, c := range lowered {
		if c >= 'A' && c <= 'Z' {
			lowered[i] = c + ('a' - 'A')
		}
	}
	return string(lowered)
}

func propertyString(value any) string {
	if str, ok := value.(string); ok {
		return str
	}
	if number, ok := value.(json.Number); ok {
		return propertyJSONNumber(number)
	}
	var result strings.Builder
	appendPropertyJSON(&result, value)
	return result.String()
}

// appendPropertyJSON mirrors the JSON text representation used by the Rust flag
// service. json.Number retains the distinction between 1 and 1.0 on the wire.
func appendPropertyJSON(result *strings.Builder, value any) {
	switch val := value.(type) {
	case string:
		var buf bytes.Buffer
		encoder := json.NewEncoder(&buf)
		encoder.SetEscapeHTML(false)
		_ = encoder.Encode(val)
		// encoding/json escapes these two runes even with EscapeHTML off.
		// Serde leaves them in the JSON string.
		appendUnescapedLineSeparators(result, strings.TrimSuffix(buf.String(), "\n"))
	case json.Number:
		result.WriteString(propertyJSONNumber(val))
	case []any:
		result.WriteByte('[')
		for i, item := range val {
			if i > 0 {
				result.WriteByte(',')
			}
			appendPropertyJSON(result, item)
		}
		result.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(val))
		for key := range val {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		result.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				result.WriteByte(',')
			}
			appendPropertyJSON(result, key)
			result.WriteByte(':')
			appendPropertyJSON(result, val[key])
		}
		result.WriteByte('}')
	default:
		encoded, _ := json.Marshal(val)
		result.Write(encoded)
	}
}

func propertyJSONNumber(value json.Number) string {
	n := value.String()
	if !strings.ContainsAny(n, ".eE") && n != "-0" {
		if _, err := strconv.ParseInt(n, 10, 64); err == nil {
			return n
		}
		if _, err := strconv.ParseUint(n, 10, 64); err == nil {
			return n
		}
	}
	f, _ := value.Float64()
	return serdeFloatString(f)
}

func appendUnescapedLineSeparators(result *strings.Builder, quoted string) {
	for len(quoted) > 0 {
		before, after, found := strings.Cut(quoted, `\`)
		result.WriteString(before)
		if !found {
			break
		}
		switch {
		case strings.HasPrefix(after, "u2028"):
			result.WriteRune('\u2028')
			quoted = after[5:]
		case strings.HasPrefix(after, "u2029"):
			result.WriteRune('\u2029')
			quoted = after[5:]
		default:
			result.WriteByte('\\')
			result.WriteByte(after[0])
			quoted = after[1:]
		}
	}
}

func serdeFloatString(value float64) string {
	absolute := math.Abs(value)
	if absolute != 0 && (absolute < 1e-6 || absolute >= 1e16) {
		mantissa, exponent, _ := strings.Cut(strconv.FormatFloat(value, 'e', -1, 64), "e")
		n, _ := strconv.Atoi(exponent)
		return mantissa + "e" + fmt.Sprintf("%+d", n)
	}
	formatted := strconv.FormatFloat(value, 'f', -1, 64)
	if math.Trunc(value) == value {
		formatted += ".0"
	}
	return formatted
}
