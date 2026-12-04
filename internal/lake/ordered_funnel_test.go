package lake

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestRound7OrderedFunnels(t *testing.T) {
	t.Parallel()
	store := openLakeStorageTest(t, t.TempDir(), 2)
	const project = "round7-funnel"
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}
	// The one-hour query crosses the Paris clock change from UTC+2 to UTC+1.
	from := time.Date(2026, 10, 25, 0, 55, 0, 0, time.UTC).In(paris)
	slot := from.Add(time.Hour)
	const (
		start    = "page_viewed"
		signup   = "signup"
		checkout = "checkout_started"
		purchase = "purchase"
		minute   = time.Minute
	)
	var batch []EventProjection
	add := func(project, person string, at time.Duration, names ...string) {
		for _, name := range names {
			id := int64(len(batch) + 1)
			projection := lakeStorageProjection(t, project, fmt.Sprintf("event-%d", id), id)
			projection.Event.Event = name
			projection.DistinctID = person
			projection.Timestamp = from.Add(at).Format(time.RFC3339Nano)
			batch = append(batch, projection)
		}
	}
	add(project, "ties-anonymous", 0, start, start)
	add(project, "ties", 0, signup, checkout, purchase, signup, purchase)
	add(project, "ties-anonymous", 0, "identify")
	batch[len(batch)-1].IdentitySnapshot = `{"version":"1","identified_id":"ties","traits":{},"links":[{"anonymous_id":"ties-anonymous","identified_id":"ties","version":"1"}]}`
	add(project, "deadline", 3*minute, signup)
	add(project, "deadline", 4*minute, start)
	add(project, "deadline", 13*minute, purchase)
	add(project, "deadline", 14*minute, signup, checkout, purchase)
	add(project, "late", 10*minute, start, signup, checkout)
	add(project, "late", 20*minute+time.Microsecond, purchase)
	add(project, "checkout-before-signup", 20*minute, start, checkout)
	add(project, "checkout-before-signup", 22*minute, signup)
	add(project, "checkout-before-signup", 23*minute, purchase)
	add(project, "purchase-before-checkout", 30*minute, start, signup)
	add(project, "purchase-before-checkout", 31*minute, purchase)
	add(project, "purchase-before-checkout", 32*minute, checkout)
	add(project, "no-restart", 0, start)
	add(project, "no-restart", 40*minute, start, signup, checkout, purchase)
	add(project, "earlier-start", -minute, start)
	add(project, "earlier-start", 45*minute, start, signup, checkout, purchase)
	add(project, "upper-bound", 58*minute, start, signup, checkout)
	add(project, "upper-bound", time.Hour, purchase)
	add(project, "excluded", time.Hour, start, signup, checkout, purchase)
	add(project, "earlier-day", -3*time.Hour, start, signup, checkout, purchase)
	add(project, "earlier-week", -72*time.Hour, start, signup, checkout, purchase)
	add(project, "no-start", 0, "noise", signup, checkout, purchase)
	add(project, "", 33*minute, start, signup, checkout, purchase)
	add("other-project", "different-person", 35*minute, start, signup, checkout, purchase)
	if err := store.Apply(t.Context(), batch); err != nil {
		t.Fatal(err)
	}

	readSQL := func(path string) string {
		t.Helper()
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(contents)
	}
	recipe := readSQL("../../docs/reference/duckdb-recipes.md")
	_, recipe, ok := strings.Cut(recipe, "-- recipe: ordered-funnel\n")
	_, recipe, hasParameters := strings.Cut(recipe, "\n")
	recipe, _, hasEnd := strings.Cut(recipe, "\n```")
	if !ok || !hasParameters || !hasEnd {
		t.Fatal("ordered-funnel recipe is missing or incomplete")
	}

	threeStepParams := map[string]string{"start_event": start, "middle_event": signup, "end_event": purchase}
	fourStepParams := maps.Clone(threeStepParams)
	fourStepParams["checkout_event"] = checkout
	for _, template := range []struct {
		name, original, candidate string
		params                    map[string]string
	}{
		{"three steps", readSQL("testdata/round7-funnel-three-original.sql"), recipe, threeStepParams},
		{"four steps", readSQL("testdata/round7-funnel-four-original.sql"), readSQL("testdata/round7-funnel-four.sql"), fourStepParams},
	} {
		t.Run(template.name, func(t *testing.T) {
			t.Parallel()
			for _, test := range []struct {
				name                          string
				from, to                      time.Time
				entered, signed, checked      int
				convertedThree, convertedFour int
				sameEvent                     bool
			}{
				{name: "one hour", from: from, to: slot, entered: 8, signed: 7, checked: 6, convertedThree: 5, convertedFour: 3},
				{name: "one day", from: slot.Add(-24 * time.Hour), to: slot, entered: 9, signed: 7, checked: 6, convertedThree: 5, convertedFour: 3},
				{name: "one week", from: slot.Add(-7 * 24 * time.Hour), to: slot, entered: 10, signed: 8, checked: 7, convertedThree: 6, convertedFour: 4},
				{name: "empty", from: slot.Add(time.Hour), to: slot.Add(2 * time.Hour)},
				{name: "reuse an event across steps", from: from, to: slot, entered: 8, signed: 8, checked: 8, convertedThree: 8, convertedFour: 8, sameEvent: true},
			} {
				t.Run(test.name, func(t *testing.T) {
					t.Parallel()
					limits := DefaultQueryExecutionLimits()
					limits.TimeRange = &QueryTimeRange{From: test.from, To: test.to}
					params := maps.Clone(template.params)
					converted := test.convertedThree
					expected := map[string]json.RawMessage{
						"entered":   json.RawMessage(fmt.Sprintf("\"%d\"", test.entered)),
						"signed_up": json.RawMessage(fmt.Sprintf("\"%d\"", test.signed)),
					}
					if _, hasCheckout := params["checkout_event"]; hasCheckout {
						expected["checked_out"] = json.RawMessage(fmt.Sprintf("\"%d\"", test.checked))
						converted = test.convertedFour
					}
					expected["converted"] = json.RawMessage(fmt.Sprintf("\"%d\"", converted))
					if test.sameEvent {
						for name := range params {
							params[name] = start
						}
					}
					original, err := store.Query(t.Context(), project, template.original, params, limits)
					if err != nil {
						t.Fatalf("run original query: %v", err)
					}
					if original.Rows != 1 || !reflect.DeepEqual(original.Data, []map[string]json.RawMessage{expected}) {
						t.Fatalf("original query returned %+v, want %+v", original.Data, expected)
					}
					candidate, err := store.Query(t.Context(), project, template.candidate, params, limits)
					if err != nil {
						t.Fatalf("run candidate query: %v", err)
					}
					if candidate.Rows != original.Rows || !reflect.DeepEqual(candidate.Meta, original.Meta) || !reflect.DeepEqual(candidate.Data, original.Data) {
						t.Fatalf("original query returned %v %v, candidate returned %v %v", original.Meta, original.Data, candidate.Meta, candidate.Data)
					}
				})
			}
		})
	}
}
