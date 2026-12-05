package lake

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPinnedQueryGeneration(t *testing.T) {
	t.Parallel()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	cache := &queryOwnedMetadata{projects: make(map[string]*queryOwnedEntry), ctx: ctx, interval: time.Hour}
	store := &DuckLakeStore{queryOwned: cache, queryParquet: &hostedQueryParquetCache{maxBytes: 1 << 20}}
	reader := &HostedReader{store: store}
	manifest := &queryOwnedManifest{}
	publish := func(project string, manifest *queryOwnedManifest, err error) {
		t.Helper()
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if got := cache.publishLocked(project, &queryOwnedEntry{manifest: manifest, checked: time.Now(), err: err}); got != err {
			t.Fatalf("publish: %v", got)
		}
	}
	pin := func(project string) *PinnedQuery {
		t.Helper()
		got, err := reader.PinQuery(ctx, project)
		if err != nil || got == nil || !got.Current() || got.Key() == 0 {
			t.Fatalf("pin %s: %v, %v", project, got, err)
		}
		return got
	}
	notCurrent := func(p *PinnedQuery) {
		t.Helper()
		if p.Current() {
			t.Fatal("old pin is still current")
		}
		if _, err := p.Query(ctx, "SELECT count(*) FROM events", nil, DefaultQueryExecutionLimits()); !errors.Is(err, ErrPinnedQueryStale) {
			t.Fatalf("stale query returned %v", err)
		}
	}
	publish("selected", manifest, nil)
	publish("peer", &queryOwnedManifest{}, nil)
	first, peer := pin("selected"), pin("peer")
	if first.Key() == peer.Key() || first.Key() != pin("selected").Key() {
		t.Fatal("unstable or shared snapshot key")
	}
	// An unchanged poll refreshes checked, preserving the publication identity.
	cache.mu.Lock()
	checked := *cache.projects["selected"]
	checked.checked = time.Now()
	cache.projects["selected"] = &checked
	cache.mu.Unlock()
	if !first.Current() || first.Key() != pin("selected").Key() {
		t.Fatal("unchanged poll changed the snapshot key")
	}
	publish("selected", &queryOwnedManifest{}, nil)
	notCurrent(first)
	second := pin("selected")
	if second.Key() == first.Key() || !peer.Current() {
		t.Fatal("publication did not isolate the selected project")
	}
	cache.invalidate("selected")
	notCurrent(second)
	// Even publication of the same pointer cannot resurrect a prior pin.
	publish("selected", manifest, nil)
	third := pin("selected")
	notCurrent(first)
	if third.Key() == first.Key() {
		t.Fatal("rehydration reused invalidated key")
	}
	cache.mu.Lock()
	cache.projects["selected"].checked = time.Now().Add(-3 * cache.interval)
	cache.mu.Unlock()
	notCurrent(third)

	publish("selected", nil, errQueryOwnedUnsupported)
	if got, err := reader.PinQuery(ctx, "selected"); got != nil || err != nil {
		t.Fatalf("unsupported manifest pin = %v, %v", got, err)
	}
	publish("selected", &queryOwnedManifest{files: map[int64]queryOwnedFile{1: {queryOwnedObject: queryOwnedObject{size: 2 << 20}}}}, nil)
	// The view binder can use byte ranges when the selection exceeds the disk budget.
	large := pin("selected")
	if large.Key() == third.Key() {
		t.Fatal("oversized manifest reused invalidated key")
	}
	stop()
	if peer.Current() {
		t.Fatal("store shutdown left a valid pin")
	}
}

func TestCacheableQueryText(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		"SELECT count(*) AS total FROM events WHERE event = $event",
		"SELECT CAST(event_time AS DATE), count(*) FROM events WHERE event_time >= CAST($start AS TIMESTAMPTZ) GROUP BY 1",
		"SELECT date_trunc('hour',event_time), count(*) FROM events GROUP BY 1",
		"SELECT date_diff('day',event_time,CAST($end AS TIMESTAMPTZ)) FROM events",
	} {
		if !CacheableQueryText(raw, map[string]string{"event": "page_viewed", "start": "2026-12-05T00:00:00Z", "end": "2026-12-06T00:00:00Z"}) {
			t.Errorf("deterministic query bypassed: %s", raw)
		}
	}
	for _, raw := range []string{
		"SELECT NOW()", "SELECT current_date", "SELECT current_timestamp", "SELECT today()",
		"SELECT age(event_time) FROM events", "SELECT \"now\" ()",
		"SELECT CAST('today' AS DATE)", "SELECT CAST('TOMORROW' AS TIMESTAMP)",
		"SELECT random()", "SELECT 1\x00", "SELECT '\\x27'", "\xff", strings.Repeat(" ", MaxSQLBytes+1),
	} {
		if CacheableQueryText(raw, nil) {
			t.Errorf("ineligible SQL cached: %q", raw)
		}
	}
	if CacheableQueryText("SELECT CAST($param AS TIMESTAMP)", map[string]string{"param": "now"}) {
		t.Fatal("relative time parameter did not bypass")
	}
}

// The fast eligibility check depends on relative temporal text not being
// evaluated against the wall clock by DuckDB's cast operators.
func TestCacheableQueryRelativeCasts(t *testing.T) {
	t.Parallel()
	db, err := openDuckDB(t.Context(), "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, typ := range []string{"DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ"} {
		for _, value := range []string{"now", "today", "tomorrow", "yesterday"} {
			var result any
			if err := db.QueryRowContext(t.Context(), "SELECT CAST(? AS "+typ+")", value).Scan(&result); err == nil {
				t.Errorf("relative cast %q AS %s became supported: %v", value, typ, result)
			}
		}
	}
}
