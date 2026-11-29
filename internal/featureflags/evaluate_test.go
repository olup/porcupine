package featureflags

import (
	"encoding/json"
	"math"
	"testing"
)

func TestPostHogBucketing(t *testing.T) {
	t.Parallel()

	// Independent fixture calculation: parse the first 15 hex characters of
	// SHA-1(UTF-8(key+"."+id+salt)), then normalize by 0xfffffffffffffff.
	for _, test := range []struct {
		key, id          string
		rollout, variant float64
	}{
		{"flag-key", "123", 0.4236125903625588, 0.5383123311000334},
		{"checkout", "alice", 0.45732364427278427, 0.5026633346208694},
		{"checkout", "bob", 0.15686114784118715, 0.9162677192952718},
		{"checkout", "carol", 0.7136623971280339, 0.22462311232089271},
		{"expérience", "élève/🦔", 0.0011017471510847924, 0.8888799973634841},
		{"flag-key", "测试", 0.35506922231378174, 0.20182071731411078},
	} {
		if got := bucket(test.key, test.id, ""); got != test.rollout {
			t.Errorf("%s/%s rollout bucket = %.17g, want %.17g", test.key, test.id, got, test.rollout)
		}
		if got := bucket(test.key, test.id, "variant"); got != test.variant {
			t.Errorf("%s/%s variant bucket = %.17g, want %.17g", test.key, test.id, got, test.variant)
		}
	}
}

func TestRolloutIncludesBoundary(t *testing.T) {
	t.Parallel()

	percentage := 45.732364427278426
	flag := Flag{Key: "checkout", Active: true, Groups: []Group{{RolloutPercentage: &percentage}}}
	if !Evaluate(flag, "alice", nil).Enabled {
		t.Fatal("rollout must include a hash exactly at its threshold")
	}
	percentage = math.Nextafter(percentage, 0)
	if Evaluate(flag, "alice", nil).Enabled {
		t.Fatal("rollout must exclude a hash above its threshold")
	}
}

func TestPostHogVariants(t *testing.T) {
	t.Parallel()

	// Copied cases from the pinned Rust test_variants, also used by Python.
	flag := Flag{Key: "beta-feature", Active: true, Groups: []Group{{}}, Variants: []Variant{
		{"first-variant", 50},
		{"second-variant", 25},
		{"third-variant", 25},
	}}
	for _, test := range []struct {
		id, variant string
	}{
		{"11", "first-variant"},
		{"example_id", "second-variant"},
		{"3", "third-variant"},
	} {
		got := Evaluate(flag, test.id, nil)
		if !got.Enabled || got.Variant != test.variant {
			t.Errorf("Evaluate(%q) = %+v, want enabled variant %q", test.id, got, test.variant)
		}
	}

	variants := []Variant{{"zero-weight", 0}, {"control", 40}, {"test", 20}}
	if got := selectVariant(0, variants); got != "control" {
		t.Errorf("first bucket = %q, want control", got)
	}
	if got := selectVariant(math.Nextafter(0.4, 0), variants); got != "control" {
		t.Errorf("just before boundary = %q, want control", got)
	}
	if got := selectVariant(0.4, variants); got != "test" {
		t.Errorf("at boundary = %q, want test", got)
	}
	if got := selectVariant(0.7, variants); got != "" {
		t.Errorf("unallocated bucket = %q, want no variant", got)
	}
}

func TestRolloutPrecedenceAndPayloads(t *testing.T) {
	t.Parallel()

	zero, partial := 0.0, 20.0
	flag := Flag{
		Key: "checkout", Active: true,
		Groups: []Group{
			{RolloutPercentage: &partial, Properties: []Property{{Key: "plan", Value: []any{"pro", "trial"}}, {Key: "age", Operator: "gte", Value: 18}}},
			{Variant: "control"},
		},
		Variants: []Variant{{"control", 50}, {"new", 50}},
		Payloads: map[string]json.RawMessage{"control": json.RawMessage(`false`), "new": json.RawMessage(`{"label":"new"}`), "true": json.RawMessage(`0`)},
	}
	eligible := map[string]any{"plan": "PRO", "age": json.Number("18")}
	assert := func(id string, properties map[string]any, enabled bool, variant, payload string, condition int) {
		t.Helper()
		got := Evaluate(flag, id, properties)
		if got.Enabled != enabled || got.Variant != variant || string(got.Payload) != payload ||
			got.ConditionIndex == nil || *got.ConditionIndex != condition {
			t.Errorf("Evaluate(%q) = %+v payload %s, want %v %q %q condition %d", id, got, got.Payload, enabled, variant, payload, condition)
		}
	}

	assert("bob", eligible, true, "new", `{"label":"new"}`, 0)
	assert("alice", eligible, true, "control", `false`, 1)
	assert("bob", map[string]any{"plan": "PRO", "age": 17}, true, "control", `false`, 1)
	flag.StopEvaluationAtFirstMatchingConditionSet = true
	assert("alice", eligible, false, "", "", 0)
	assert("alice", nil, true, "control", `false`, 1)

	flag.Variants = []Variant{{"control", 40}}
	assert("bob", eligible, true, "", "0", 0)
	flag.Groups[0].RolloutPercentage = &zero
	assert("", eligible, true, "control", "false", 0)

	flag.Active = false
	if result := Evaluate(flag, "bob", eligible); result.Enabled || result.ConditionIndex != nil || result.Payload != nil {
		t.Errorf("inactive flag = %+v", result)
	}
}

func TestPostHogPropertyMatching(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name, operator string
		want, got      any
		present        bool
		match          bool
	}{
		{"unicode exact", "", "ΕΛΛΆΣ", "ελλάς", true, true},
		{"ascii contains", "icontains", "PROMO", "use Promo", true, true},
		{"contains preserves Unicode case", "icontains", "Å", "å", true, false},
		{"legacy boolean array compares truthiness", "exact", []any{true, false}, "unrelated", true, true},
		{"empty exact array uses truthiness", "exact", []any{}, "TRUE", true, true},
		{"exact matches array alternatives", "exact", []any{"free", "Pro"}, "PRO", true, true},
		{"numeric types preserved", "exact", json.Number("10"), json.Number("10.0"), true, false},
		{"numeric value and string", "exact", json.Number("1e1"), "10.0", true, true},
		{"numeric comparison", "gte", json.Number("10"), "10.0", true, true},
		{"unorderable value", "lt", 10.0, "eleven", true, false},
		{"negative with missing property", "is_not", "x", nil, false, true},
		{"presence with existing null", "is_set", nil, nil, true, true},
		{"absence with existing null", "is_not_set", nil, nil, true, false},
		{"absence with missing property", "is_not_set", nil, nil, false, true},
		{"nested JSON compared in canonical order", "exact", map[string]any{"a": []any{json.Number("1.0")}, "b": "<>"}, `{"a":[1.0],"b":"<>"}`, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := matchesProperty(Property{Operator: test.operator, Value: test.want}, test.got, test.present); got != test.match {
				t.Errorf("match = %v, want %v", got, test.match)
			}
		})
	}
}

func TestDistinctIDProperty(t *testing.T) {
	t.Parallel()

	flag := Flag{Key: "distinct", Active: true, Groups: []Group{{Properties: []Property{{Key: "distinct_id", Value: "alice"}}}}}
	if !Evaluate(flag, "alice", nil).Enabled {
		t.Fatal("missing distinct_id property did not use request ID")
	}
	if Evaluate(flag, "alice", map[string]any{"distinct_id": "bob"}).Enabled {
		t.Fatal("explicit distinct_id property did not override request ID for targeting")
	}
}

func TestValidate(t *testing.T) {
	t.Parallel()

	for _, flag := range []Flag{
		{Key: "\n"},
		{Key: "test", Groups: []Group{{Variant: "undeclared"}}},
		{Key: "test", Variants: []Variant{{"a", 99}, {"b", 2}}},
		{Key: "test", Variants: []Variant{{"a", math.Inf(1)}}},
		{Key: "test", Variants: []Variant{{"a", 10}, {"a", 10}}},
		{Key: "test", Groups: []Group{{Properties: []Property{{Key: "scope", Operator: "unsupported"}}}}},
		{Key: "test", Groups: []Group{{Properties: []Property{{Key: "age", Operator: "gte", Value: "old"}}}}},
		{Key: "test", Payloads: map[string]json.RawMessage{"unknown": json.RawMessage("null")}},
		{Key: "test", Payloads: map[string]json.RawMessage{"false": json.RawMessage("null")}},
		{Key: "test", Payloads: map[string]json.RawMessage{"true": json.RawMessage("{")}},
	} {
		if err := Validate(flag); err == nil {
			t.Errorf("Validate(%+v) succeeded, want error", flag)
		}
	}
	if err := Validate(Flag{
		Key: "test", Active: true, Groups: []Group{{Variant: "a"}},
		Variants: []Variant{{"a", 50}}, Payloads: map[string]json.RawMessage{"a": json.RawMessage("null")},
	}); err != nil {
		t.Errorf("Validate(valid flag) = %v", err)
	}
}

func BenchmarkRollout(b *testing.B) {
	percentage := 25.0
	flag := Flag{
		Key: "checkout", Active: true,
		Groups:   []Group{{RolloutPercentage: &percentage, Properties: []Property{{Key: "plan", Value: "pro"}}}},
		Variants: []Variant{{"original", 50}, {"new", 50}},
	}
	properties := map[string]any{"plan": "pro"}
	b.ReportAllocs()
	for b.Loop() {
		_ = Evaluate(flag, "bob", properties)
	}
}
