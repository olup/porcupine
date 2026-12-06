package lake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
)

func TestPersonFunnelScore(t *testing.T) {
	t.Parallel()
	const (
		start = uint8(1)
		sign  = uint8(2)
		check = uint8(4)
		end   = uint8(8)
	)
	at := func(offset time.Duration, mask uint8) map[string]any {
		return map[string]any{"t": time.UnixMicro(offset.Microseconds()), "mask": mask}
	}
	null := func(mask uint8) map[string]any {
		return map[string]any{"t": nil, "mask": mask}
	}
	for _, tc := range []struct {
		name        string
		events      []any
		includeNull bool
		want        uint8
	}{
		{"no start", []any{at(0, sign|check|end)}, true, 0},
		{"ties in reverse order", []any{at(0, end), at(0, check), at(0, sign), at(0, start)}, true, 4},
		{"same event all stages", []any{at(0, start|sign|check|end)}, true, 4},
		{"middle stages before start", []any{at(0, sign|check|end), at(time.Minute, start)}, true, 1},
		{"checkout before signup", []any{at(0, start|check), at(time.Minute, sign|end)}, true, 2},
		{"purchase before checkout", []any{at(0, start|sign|end), at(time.Minute, check)}, true, 3},
		{"inclusive deadline", []any{at(0, start), at(10*time.Minute, sign|check|end)}, true, 4},
		{"one microsecond beyond deadline", []any{at(0, start), at(10*time.Minute+time.Microsecond, sign|check|end)}, true, 1},
		{"no restart", []any{at(0, start), at(12*time.Minute, start|sign|check|end)}, true, 1},
		{"null-only start", []any{at(0, sign|check|end), null(start), null(sign | check | end)}, true, 1},
		{"null-only start excluded", []any{null(start | sign | check | end)}, false, 0},
		{"null-only continuation", []any{at(0, start), null(sign | check | end)}, true, 1},
		{"null starts ignored when real start exists", []any{at(0, start|sign|check|end), null(start)}, true, 4},
		{"null noise", []any{null(sign | check | end)}, true, 0},
	} {
		got, err := personFunnelScore(t.Context(), []driver.Value{tc.events, uint8(4), (10 * time.Minute).Microseconds(), tc.includeNull})
		if err != nil || got != tc.want {
			t.Errorf("%s: got %v/%v, want %d", tc.name, got, err, tc.want)
		}
	}
}

func TestPersonFunnelCancelled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := personFunnelScore(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want cancelled context", err)
	}
}

func TestPersonFunnelSQL(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(2)
	// The registering connection and the connection executing the UDF may
	// differ; engine registration must make the function available to both.
	if err := registerPersonFunnel(ctx, db); err != nil {
		t.Fatal(err)
	}
	first, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := db.ExecContext(ctx, `SET TimeZone='UTC';
CREATE TABLE events(person_id VARCHAR,event VARCHAR,event_time TIMESTAMPTZ);
INSERT INTO events VALUES
 ('ties','checkout_completed','2026-11-01 00:00:00+00'),
 ('ties','checkout_started','2026-11-01 00:00:00+00'),
 ('ties','signup_started','2026-11-01 00:00:00+00'),
 ('ties','page_viewed','2026-11-01 00:00:00+00'),
 ('deadline','page_viewed','2026-11-01 00:00:00+00'),
 ('deadline','signup_started','2026-11-01 00:10:00+00'),
 ('deadline','checkout_started','2026-11-01 00:10:00+00'),
 ('deadline','checkout_completed','2026-11-01 00:10:00+00'),
 ('late','page_viewed','2026-11-01 00:00:00+00'),
 ('late','signup_started','2026-11-01 00:10:00.000001+00'),
 ('late','checkout_started','2026-11-01 00:10:00.000001+00'),
 ('late','checkout_completed','2026-11-01 00:10:00.000001+00'),
 ('restart','page_viewed','2026-11-01 00:00:00+00'),
 ('restart','page_viewed','2026-11-03 00:00:00+00'),
 ('restart','signup_started','2026-11-03 00:00:00+00'),
 ('restart','checkout_started','2026-11-03 00:00:00+00'),
 ('restart','checkout_completed','2026-11-03 00:00:00+00'),
 ('day','page_viewed','2026-11-01 00:00:00+00'),
 ('day','signup_started','2026-11-02 00:00:00+00'),
 ('day','checkout_completed','2026-11-02 00:00:00+00'),
 ('beyond-day','page_viewed','2026-11-01 00:00:00+00'),
 ('beyond-day','signup_started','2026-11-02 00:00:00.000001+00'),
 ('beyond-day','checkout_completed','2026-11-02 00:00:00.000001+00'),
 ('null-only','page_viewed',NULL),
 ('null-only','signup_started',NULL),
 ('null-only','checkout_completed',NULL),
 ('null-signup','page_viewed','2026-11-01 00:00:00+00'),
 ('null-signup','signup_started',NULL),
 ('null-signup','checkout_started',NULL),
 ('null-signup','checkout_completed',NULL),
 ('real-start','page_viewed',NULL),
 ('real-start','page_viewed','2026-11-01 00:00:00+00'),
 ('real-start','signup_started','2026-11-01 00:00:00+00'),
 ('no-start','signup_started','2026-11-01 00:00:00+00'),
 ('','page_viewed','2026-11-01 00:00:00+00'),
 (NULL,'page_viewed','2026-11-01 00:00:00+00'),
 ('before-checkout','page_viewed','2026-11-01 00:00:00+00'),
 ('before-checkout','signup_started','2026-11-01 00:00:00+00'),
 ('before-checkout','checkout_completed','2026-11-01 00:01:00+00'),
 ('before-checkout','checkout_started','2026-11-01 00:02:00+00'),
 ('positive-infinity','page_viewed','infinity'),
 ('positive-infinity','signup_started','infinity'),
 ('positive-infinity','checkout_completed','infinity'),
 ('negative-infinity','page_viewed','-infinity'),
 ('negative-infinity','signup_started','-infinity'),
 ('negative-infinity','checkout_started','-infinity'),
 ('negative-infinity','checkout_completed','-infinity'),
 ('mixed-infinity','page_viewed','-infinity'),
 ('mixed-infinity','signup_started','2026-11-01 00:00:00+00'),
 ('mixed-infinity','checkout_completed','infinity')`); err != nil {
		t.Fatal(err)
	}

	funnels := 0
	for _, template := range personBucketTemplates {
		replacement, ok := personBucketFunnelSQL(template)
		if !ok {
			continue
		}
		funnels++
		for _, sameEvent := range []bool{false, true} {
			args := []any{}
			if template.name != "heavy-funnel-profile" {
				sign, checkout, end := "signup_started", "checkout_started", "checkout_completed"
				if sameEvent {
					sign, checkout, end = "page_viewed", "page_viewed", "page_viewed"
				}
				args = []any{sql.Named("start_event", "page_viewed"), sql.Named("middle_event", sign), sql.Named("end_event", end)}
				if len(template.counts) == 4 {
					args = append(args, sql.Named("checkout_event", checkout))
				}
			} else if sameEvent {
				continue
			}
			scan := func(query string) []int64 {
				t.Helper()
				values := make([]int64, len(template.counts))
				dest := make([]any, len(values))
				for i := range values {
					dest[i] = &values[i]
				}
				if err := db.QueryRowContext(ctx, query, args...).Scan(dest...); err != nil {
					t.Fatalf("%s: %v", template.name, err)
				}
				return values
			}
			want, got := scan(template.sql), scan(replacement)
			if !reflect.DeepEqual(want, got) {
				t.Errorf("%s (same event %t): baseline %v, optimized %v", template.name, sameEvent, want, got)
			}
		}
	}
	if funnels != 6 {
		t.Fatalf("covered %d funnel templates, want 6", funnels)
	}

	// The function is installed in DuckDB, but public queries must not call it.
	_, _, err = nativequery.Prepare(ctx, db, "SELECT "+personFunnelFunction+"(NULL,3,1,true) FROM events", nil)
	var policyErr *nativequery.Error
	if !errors.As(err, &policyErr) || policyErr.Code != "unsupported_function" || policyErr.Field != personFunnelFunction {
		t.Fatalf("private funnel scorer not rejected by public function policy: %v", err)
	}
}
