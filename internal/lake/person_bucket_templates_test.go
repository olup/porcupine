package lake

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/apierr"
)

func TestPersonBucketTemplateRecognition(t *testing.T) {
	t.Parallel()
	for _, template := range personBucketTemplates {
		for _, query := range []string{template.sql, "  \n" + strings.ReplaceAll(template.sql, "\n", "\r\n") + "; \t", "-- recipe: " + template.name + "\r\n-- parameters: {}\n" + template.sql} {
			matched, ok := identifyPersonBucketTemplate(query)
			if !ok || matched.name != template.name {
				t.Fatalf("did not recognize %s", template.name)
			}
		}
	}
	for _, query := range []string{
		"SELECT count(DISTINCT nullif( person_id, '' )) AS people FROM events",
		"SELECT count( DISTINCT nullif (person_id ,'' ) ) AS people FROM events;",
	} {
		if template, ok := identifyPersonBucketTemplate(query); !ok || template.name != "heavy-distinct" {
			t.Fatalf("did not recognize whitespace variant: %q", query)
		}
	}
	for _, query := range []string{
		strings.ReplaceAll(bucketOrderedFunnelSQL, "10 minutes", "10  minutes"),
		strings.ReplaceAll(bucketOrderedFunnelSQL, "10 minutes", "1 day"),
		strings.ReplaceAll(bucketOrderedFunnelSQL, "purchase_time>=signup_time", "purchase_time> =signup_time"),
		strings.ReplaceAll(bucketOrderedFunnelSQL, "$middle_event", "$wrong_event"),
		// Exclusions, arbitrary windows and breakdowns are general SQL, not
		// one of the exact additive funnel templates.
		strings.Replace(bucketOrderedFunnelSQL, "AND nullif(person_id,'') IS NOT NULL", "AND nullif(person_id,'') IS NOT NULL AND person_id NOT IN (SELECT person_id FROM events WHERE event='cancelled')", 1),
		strings.Replace(bucketOrderedFunnelSQL, "10 minutes", "30 minutes", 1),
		strings.Replace(bucketOrderedFunnelSQL, "FROM people", "FROM people GROUP BY person_id", 1),
		strings.ReplaceAll(bucketHeavyDistinctSQL, "person_id", "person _id"),
		strings.ReplaceAll(bucketHeavyDistinctSQL, "''", "' '"),
		strings.ReplaceAll(bucketHeavyDistinctSQL, "''", "'''"),
		strings.ReplaceAll(bucketHeavyDistinctSQL, "''", "'' ''"),
		strings.ReplaceAll(bucketHeavyDistinctSQL, "AS people", "AS PEOPLE"),
		bucketHeavyDistinctSQL + " LIMIT 1",
		bucketHeavyDistinctSQL + " UNION ALL SELECT 1",
		bucketHeavyDistinctSQL + " WHERE event='page_viewed'",
		bucketHeavyDistinctSQL + "; SELECT 1",
		"-- " + bucketHeavyDistinctSQL,
		"-- comment\rSELECT 1;\n" + bucketHeavyDistinctSQL,
	} {
		if _, ok := identifyPersonBucketTemplate(query); ok {
			t.Fatalf("recognized unsupported SQL: %q", query)
		}
	}
}

func TestPersonBucketInitialCount(t *testing.T) {
	t.Parallel()
	manifest := &queryOwnedManifest{files: map[int64]queryOwnedFile{
		1: {table: "current_events", rows: 100_000_000},
		2: {table: "identity_links", rows: 1_671_525},
	}}
	for _, template := range personBucketTemplates {
		want := 3
		switch template.name {
		case "daily-volume":
			want = 9
		case "heavy-distinct", "retention", "heavy-retention", "heavy-retention-profile":
			want = 1
		}
		if got := personBucketInitialCount(template, manifest, nil, 768); got != want {
			t.Errorf("%s: got %d initial buckets, want %d", template.name, got, want)
		}
	}
}

func personBucketTestResult(t *testing.T, template personBucketTemplate, values string) AnalyticsResult {
	t.Helper()
	result := AnalyticsResult{}
	for i, name := range template.groups {
		kind := "DATE"
		if i > 0 {
			kind = "BIGINT"
		}
		result.Meta = append(result.Meta, AnalyticsResultColumn{Name: name, Type: kind})
	}
	for _, name := range template.counts {
		result.Meta = append(result.Meta, AnalyticsResultColumn{Name: name, Type: "BIGINT"})
	}
	if err := json.Unmarshal([]byte(values), &result.Data); err != nil {
		t.Fatal(err)
	}
	result.Rows = uint64(len(result.Data))
	return result
}

func TestPersonBucketMergeExactAndSorted(t *testing.T) {
	t.Parallel()
	template, _ := identifyPersonBucketTemplate(bucketHeavyRetentionSQL)
	merger := newPersonBucketMerger(template, DefaultQueryExecutionLimits())
	a := personBucketTestResult(t, template, `[
  {"cohort_week":"2026-01-05","week_number":"10","people":"9007199254740993"},
  {"cohort_week":"2026-01-05","week_number":"2","people":"3"},
  {"cohort_week":"2026-01-12","week_number":"0","people":"4"}
 ]`)
	b := personBucketTestResult(t, template, `[
  {"cohort_week":"2026-01-05","week_number":"10","people":"9"},
  {"cohort_week":"2025-12-29","week_number":"1","people":"3"},
  {"cohort_week":"2026-01-05","week_number":null,"people":"2"},
  {"cohort_week":null,"week_number":null,"people":"4"}
 ]`)
	for _, partial := range []AnalyticsResult{a, b} {
		if err := merger.Add(partial); err != nil {
			t.Fatal(err)
		}
	}
	result, err := merger.Result()
	if err != nil {
		t.Fatal(err)
	}
	want := personBucketTestResult(t, template, `[
  {"cohort_week":"2025-12-29","week_number":"1","people":"3"},
  {"cohort_week":"2026-01-05","week_number":"2","people":"3"},
  {"cohort_week":"2026-01-05","week_number":"10","people":"9007199254741002"},
  {"cohort_week":"2026-01-05","week_number":null,"people":"2"},
  {"cohort_week":"2026-01-12","week_number":"0","people":"4"},
  {"cohort_week":null,"week_number":null,"people":"4"}
 ]`)
	if !reflect.DeepEqual(result, want) {
		gotJSON, _ := json.Marshal(result)
		wantJSON, _ := json.Marshal(want)
		t.Fatalf("got %s; want %s", gotJSON, wantJSON)
	}
}

func TestPersonBucketMergeLimits(t *testing.T) {
	t.Parallel()
	template, _ := identifyPersonBucketTemplate(bucketDailyVolumeSQL)
	limits := DefaultQueryExecutionLimits()
	a := personBucketTestResult(t, template, `[{"day":"2026-11-01","total":"2","people":"1"}]`)
	b := personBucketTestResult(t, template, `[{"day":"2026-11-02","total":"3","people":"2"}]`)
	limits.MaxRows = 1
	merger := newPersonBucketMerger(template, limits)
	if err := merger.Add(a); err != nil {
		t.Fatal(err)
	}
	assertLimit := func(err error, want string) {
		t.Helper()
		var apiError *apierr.Error
		if !errors.As(err, &apiError) || apiError.Code != want {
			t.Fatalf("wanted %s, got %v", want, err)
		}
	}
	assertLimit(merger.Add(b), "result_row_limit")

	limits.MaxRows = 10
	metadata, _ := json.Marshal(a.Meta)
	row, _ := json.Marshal(a.Data[0])
	limits.MaxResultBytes = len(metadata) + 256 + len(row) + 1
	merger = newPersonBucketMerger(template, limits)
	if err := merger.Add(a); err != nil {
		t.Fatal(err)
	}
	c := personBucketTestResult(t, template, `[{"day":"2026-11-01","total":"8","people":"2"}]`)
	assertLimit(merger.Add(c), "result_byte_limit")
}

func TestPersonBucketMergeEmptyAndInvalid(t *testing.T) {
	t.Parallel()
	template, _ := identifyPersonBucketTemplate(bucketHeavyRetentionSQL)
	merger := newPersonBucketMerger(template, DefaultQueryExecutionLimits())
	empty := personBucketTestResult(t, template, `[]`)
	if err := merger.Add(empty); err != nil {
		t.Fatal(err)
	}
	got, err := merger.Result()
	if err != nil || !reflect.DeepEqual(got, empty) {
		t.Fatalf("got %#v, %v; want %#v", got, err, empty)
	}

	template, _ = identifyPersonBucketTemplate(bucketHeavyDistinctSQL)
	merger = newPersonBucketMerger(template, DefaultQueryExecutionLimits())
	if err := merger.Add(personBucketTestResult(t, template, `[{"people":"9223372036854775807"}]`)); err != nil {
		t.Fatal(err)
	}
	if err := merger.Add(personBucketTestResult(t, template, `[{"people":"1"}]`)); err == nil {
		t.Fatal("accepted BIGINT overflow")
	}
	for _, invalid := range []string{`[{"people":null}]`, `[{"people":1}]`, `[{"people":"-1"}]`, `[]`, `[{"not_people":"1"}]`} {
		merger = newPersonBucketMerger(template, DefaultQueryExecutionLimits())
		if err := merger.Add(personBucketTestResult(t, template, invalid)); err == nil {
			t.Fatalf("accepted invalid result: %s", invalid)
		}
	}
}
