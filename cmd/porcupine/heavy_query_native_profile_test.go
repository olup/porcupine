//go:build benchload

package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

const heavyNativeProfileSQL = `SELECT date_trunc('day', event_time) AS day,
json_extract_string(properties,'$.plan') AS plan, count(*) AS views
FROM events WHERE event='page_viewed' GROUP BY 1,2 ORDER BY 1,2`

var heavyNativeProfileQueries = map[string]string{
	"trend": heavyNativeProfileSQL,
	"funnel": `WITH event_starts AS (
 SELECT person_id,event,event_time,
 min(event_time) FILTER (WHERE event='page_viewed') OVER (PARTITION BY person_id) AS start_time
 FROM events WHERE event IN ('page_viewed','signup_started','checkout_completed') AND nullif(person_id,'') IS NOT NULL
), people AS (
 SELECT person_id, min(event_time) FILTER (WHERE event='signup_started') AS signup_time,
 max(event_time) FILTER (WHERE event='checkout_completed') AS checkout_time
 FROM event_starts WHERE event_time BETWEEN start_time AND start_time+INTERVAL '1 day'
 GROUP BY person_id
)
SELECT count(*) AS entered,count(signup_time) AS signed_up,
 count(*) FILTER (WHERE checkout_time>=signup_time) AS converted FROM people`,
	"retention": `WITH activity AS (
 SELECT DISTINCT person_id,CAST(date_trunc('week',event_time) AS DATE) AS activity_week
 FROM events WHERE event='page_viewed' AND nullif(person_id,'') IS NOT NULL
), cohorts AS (
 SELECT person_id,min(activity_week) AS first_week FROM activity GROUP BY person_id
)
SELECT c.first_week AS cohort_week,date_diff('week',c.first_week,a.activity_week) AS week_number,
 count(DISTINCT a.person_id) AS people
FROM activity a JOIN cohorts c ON a.person_id=c.person_id
GROUP BY c.first_week,week_number ORDER BY cohort_week,week_number`,
	"distinct": `SELECT count(DISTINCT nullif(person_id,'')) AS people FROM events`,
	"url": `SELECT count(*) AS total FROM events WHERE event='page_viewed'
 AND json_extract_string(properties,'$."$current_url"') LIKE 'https://shop.example.com/products/000%'`,
	"latest": `SELECT event_time,uuid,event,person_id,properties FROM events
 WHERE event='page_viewed' AND json_extract_string(properties,'$.country')='US'
 ORDER BY event_time DESC,uuid LIMIT 100`,
	"group": `SELECT json_extract_string(properties,'$.plan') AS plan,
 json_extract_string(properties,'$.language') AS language,count(*) AS total,
 sum(TRY_CAST(json_extract_string(properties,'$.amount') AS DOUBLE)) AS amount
 FROM events GROUP BY plan,language ORDER BY total DESC,plan,language`,
}

func TestHeavyQueryNativeProfile(t *testing.T) {
	t.Parallel()

	path := os.Getenv("HEAVY_QUERY_CONFIG")
	if path == "" {
		t.Skip("opt-in offline heavy fixture profile")
	}
	name := os.Getenv("HEAVY_QUERY_PROFILE_PROJECT")
	if name == "" {
		name = "heavy-1"
	}
	if name != "heavy-1" && name != "year-1" {
		t.Fatal("profile requires designated heavy-1 or year-1 project")
	}
	if path != heavyLayoutConfigPath || os.Getenv("HEAVY_QUERY_LAYOUT_CONFIRM") != "offline-"+name {
		t.Fatal("stop the worker and set HEAVY_QUERY_LAYOUT_CONFIRM=offline-" + name)
	}
	queryName := os.Getenv("HEAVY_QUERY_PROFILE_QUERY")
	if queryName == "" {
		queryName = "trend"
	}
	query, ok := heavyNativeProfileQueries[queryName]
	if !ok || name != "year-1" && queryName != "trend" {
		t.Fatal("invalid query for selected benchmark fixture")
	}
	runs := heavyBulkInt(t, "HEAVY_QUERY_PROFILE_RUNS", 2, 2)
	timeout := time.Duration(heavyBulkInt(t, "HEAVY_QUERY_PROFILE_TIMEOUT_SECONDS", 120, 900)) * time.Second
	settings, err := loadSettings(path, true)
	if err != nil {
		t.Fatal("benchmark configuration unavailable")
	}
	_, cfg, err := settings.serviceConfig()
	if err != nil {
		t.Fatal("benchmark requires valid hosted shared configuration")
	}
	if err := validateHeavyLayoutConfig(path, cfg); err != nil {
		t.Fatal(err)
	}
	control, err := sql.Open("pgx", cfg.Shared.DatabaseURL)
	if err != nil {
		t.Fatal("benchmark control database unavailable")
	}
	t.Cleanup(func() { _ = control.Close() })
	lake := *cfg.DuckLake
	if err := control.QueryRowContext(t.Context(), "SELECT value FROM metadata WHERE key='shared_source_id'").Scan(&lake.SharedSourceID); err != nil {
		t.Fatal("benchmark source identity unavailable")
	}
	var project string
	if err := control.QueryRowContext(t.Context(), "SELECT id FROM projects WHERE name=$1", name).Scan(&project); err != nil {
		t.Fatal("benchmark project unavailable")
	}
	if want := os.Getenv("HEAVY_QUERY_PROJECT_ID"); want == "" || project != want {
		t.Fatal("HEAVY_QUERY_PROJECT_ID must match the selected project")
	}

	lake.Directory = t.TempDir()
	lake.DisableCleanup = true
	if os.Getenv("HEAVY_QUERY_PROFILE_THREADS") != "" {
		lake.Threads = heavyBulkInt(t, "HEAVY_QUERY_PROFILE_THREADS", 1, 4)
	}
	if os.Getenv("HEAVY_QUERY_PROFILE_CACHE_MB") != "" {
		lake.QueryParquetCacheMB = heavyBulkInt(t, "HEAVY_QUERY_PROFILE_CACHE_MB", 2048, lakeapi.MaxDuckLakeQueryParquetCacheMB)
	}
	if os.Getenv("HEAVY_QUERY_PROFILE_MEMORY_MB") != "" {
		lake.MemoryLimitMB = heavyBulkInt(t, "HEAVY_QUERY_PROFILE_MEMORY_MB", 256, 1536)
	}
	if !lake.QueryOwnedMetadataEnabled() {
		t.Fatal("query-owned metadata required for native profiling")
	}
	store, err := lakeapi.NewDuckLake(lake)
	if err != nil {
		t.Fatal("benchmark analytical store unavailable")
	}
	t.Cleanup(func() { _ = store.Close() })
	reader, err := lakeapi.NewHostedReader(store)
	if err != nil {
		t.Fatal("benchmark hosted reader unavailable")
	}
	limits := lakeapi.DefaultQueryExecutionLimits()
	limits.Timeout = timeout
	fromRaw, toRaw := os.Getenv("HEAVY_QUERY_PROFILE_FROM"), os.Getenv("HEAVY_QUERY_PROFILE_TO")
	if fromRaw != "" || toRaw != "" {
		from, fromErr := time.Parse(time.RFC3339Nano, fromRaw)
		to, toErr := time.Parse(time.RFC3339Nano, toRaw)
		if fromErr != nil || toErr != nil || !from.Before(to) {
			t.Fatal("profile window requires ordered RFC3339 FROM and TO")
		}
		limits.TimeRange = &lakeapi.QueryTimeRange{From: from.UTC(), To: to.UTC()}
	}
	// The year fixture exceeds the normal 1,000-row cap at 365*3 groups.
	// Keep the default unchanged for the 90-day fixture and explicitly
	// report a larger diagnostic row limit for the year fixture.
	if name == "year-1" {
		limits.MaxRows = 2000
	}
	emit := func(kind string, run int, result any) {
		t.Helper()
		data, err := json.Marshal(map[string]any{
			"kind": kind, "run": run, "result": result, "fixture": name, "query": queryName,
			"window": limits.TimeRange, "max_rows": limits.MaxRows,
			"threads": store.Config.Threads, "memory_mib": store.Config.MemoryLimitMB,
			"cache_mib": store.Config.QueryParquetCacheMB, "diagnostic_timeout_seconds": timeout.Seconds(),
		})
		if err != nil {
			t.Fatal("profile encoding failed")
		}
		fmt.Printf("HEAVY_QUERY_PROFILE %s\n", data)
	}
	switch os.Getenv("HEAVY_QUERY_PROFILE_PRESTAGE") {
	case "1":
		result, err := reader.HeavyQueryNativeProfile(t.Context(), project, query, limits, true)
		emit("prestage", 0, result)
		if err != nil {
			t.Fatal("benchmark prestage failed")
		}
	case "", "0":
	default:
		t.Fatal("invalid HEAVY_QUERY_PROFILE_PRESTAGE")
	}
	var expectedHash string
	failed := false
	for run := 1; run <= runs; run++ {
		result, err := reader.HeavyQueryNativeProfile(t.Context(), project, query, limits, false)
		emit("query", run, result)
		if err != nil {
			failed = true
		}
		if result.Hash == "" {
			continue
		}
		if expectedHash == "" {
			expectedHash = result.Hash
		} else if result.Hash != expectedHash {
			t.Fatal("native result hash changed between runs")
		}
	}
	if failed {
		t.Fatal("one or more benchmark native profile runs failed")
	}
}
