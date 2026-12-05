package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/porcupine"
)

const heavyLayoutConfigPath = "/var/lib/porcupine-bench/private/porcupine.json"

func validateHeavyLayoutConfig(path string, cfg porcupine.Config) error {
	if path != heavyLayoutConfigPath || cfg.Shared == nil || cfg.DuckLake == nil || !cfg.DuckLake.Hosted {
		return errors.New("layout requires designated hosted benchmark configuration")
	}
	validDatabase := func(raw string) bool {
		u, err := url.Parse(raw)
		return err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") &&
			u.Hostname() == "10.77.13.11" && u.Port() == "5432" && u.Path == "/porcupine" &&
			u.User != nil && u.User.Username() == "porcupine" &&
			(u.RawQuery == "" || u.RawQuery == "sslmode=disable") && u.Fragment == ""
	}
	if !validDatabase(cfg.Shared.DatabaseURL) || !validDatabase(cfg.DuckLake.PostgresURL) {
		return errors.New("layout requires designated benchmark PostgreSQL database")
	}
	s3 := cfg.DuckLake.S3
	if s3 == nil || !regexp.MustCompile("^porcupine-loadtest-bench-[a-z0-9]{6,32}$").MatchString(s3.Bucket) ||
		s3.Region != "gra" || s3.Endpoint != "https://s3.gra.io.cloud.ovh.net" || s3.Prefix != "fixture" {
		return errors.New("layout requires designated benchmark S3 bucket and fixture prefix")
	}
	return nil
}

type heavyLayoutInventory struct {
	Files, Rows, Bytes, MinBytes, MaxBytes, P50Bytes, P95Bytes, RowGroups int64
}

func heavyQueryLayoutInventory(t *testing.T, db *sql.DB, schema string) heavyLayoutInventory {
	t.Helper()
	var result heavyLayoutInventory
	err := db.QueryRowContext(t.Context(), `SELECT count(*), coalesce(sum(d.record_count),0),
coalesce(sum(d.file_size_bytes),0),coalesce(min(d.file_size_bytes),0),coalesce(max(d.file_size_bytes),0),
coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY d.file_size_bytes),0)::bigint,
coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY d.file_size_bytes),0)::bigint,
coalesce(sum(d.row_group_count),0)
FROM "`+schema+`".ducklake_data_file d
JOIN "`+schema+`".ducklake_table t USING(table_id)
WHERE t.table_name='current_events' AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL`).Scan(
		&result.Files, &result.Rows, &result.Bytes, &result.MinBytes, &result.MaxBytes, &result.P50Bytes, &result.P95Bytes, &result.RowGroups)
	if err != nil {
		t.Fatal("analytical layout inventory unavailable")
	}
	return result
}

// TestHeavyQueryLayout is an opt-in experiment against the designated
// heavy-1 fixture. Stop the service before running it and restore the same
// seed before each variant. It is not part of the regular test suite.
func TestHeavyQueryLayout(t *testing.T) {
	t.Parallel()
	path := os.Getenv("HEAVY_QUERY_CONFIG")
	if path == "" {
		t.Skip("set HEAVY_QUERY_CONFIG to the offline benchmark fixture configuration")
	}
	if path != heavyLayoutConfigPath || os.Getenv("HEAVY_QUERY_LAYOUT_CONFIRM") != "offline-heavy-1" {
		t.Fatal("stop the worker and set HEAVY_QUERY_LAYOUT_CONFIRM=offline-heavy-1")
	}
	intEnv := func(name string, fallback int) int {
		raw := os.Getenv(name)
		if raw == "" {
			return fallback
		}
		n, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatal("invalid " + name)
		}
		return n
	}
	layout := lakeapi.HostedCompactionLayout{
		TargetMiB:    intEnv("HEAVY_QUERY_LAYOUT_MIB", 32),
		Sort:         os.Getenv("HEAVY_QUERY_LAYOUT_SORT"),
		RowGroupRows: intEnv("HEAVY_QUERY_LAYOUT_ROW_GROUP_ROWS", 0),
	}
	if layout.Sort == "" {
		layout.Sort = "time"
	}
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
	if err := control.QueryRowContext(t.Context(), "SELECT id FROM projects WHERE name='heavy-1'").Scan(&project); err != nil {
		t.Fatal("benchmark heavy-1 project unavailable")
	}
	if want := os.Getenv("HEAVY_QUERY_PROJECT_ID"); want == "" || project != want {
		t.Fatal("HEAVY_QUERY_PROJECT_ID must match the heavy-1 project")
	}
	lake.Directory = t.TempDir()
	lake.DisableCleanup = true
	disabled := false
	lake.QueryOwnedMetadata = &disabled
	store, err := lakeapi.NewDuckLake(lake)
	if err != nil {
		t.Fatal("benchmark analytical store unavailable")
	}
	t.Cleanup(func() { _ = store.Close() })
	coordinator, err := lakeapi.NewPostgresProjectCoordinator(control, lakeapi.DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal("benchmark coordinator unavailable")
	}
	key := lakeapi.ProjectWriteKey{SourceID: lake.SharedSourceID, ProjectID: project}
	scope, err := store.LookupHostedProjectExisting(t.Context(), key)
	if err != nil {
		t.Fatal("heavy-1 analytical scope unavailable")
	}
	schema := lakeapi.SharedNativeSchema(scope.CatalogID)
	before := heavyQueryLayoutInventory(t, store.SharedCatalog, schema)
	if before.Rows == 0 {
		t.Fatal("heavy-1 analytical table is empty")
	}
	emit := func(phase string, counters any) {
		t.Helper()
		encoded, err := json.Marshal(map[string]any{"phase": phase, "layout": layout, "counters": counters})
		if err != nil {
			t.Fatal(err)
		}
		fmt.Printf("HEAVY_LAYOUT %s\n", encoded)
	}
	emit("before", before)
	started := time.Now()
	var totalProcessed, totalCreated int64
	for pass := 0; ; pass++ {
		session, err := coordinator.Acquire(t.Context(), key)
		if err != nil {
			t.Fatal("cannot acquire benchmark project")
		}
		stats, err := store.MaintainHostedProjectLayout(t.Context(), session, layout, pass == 0)
		releaseErr := session.Release()
		if err != nil || releaseErr != nil {
			// Avoid writing a raw driver error (which might contain a connection
			// string) to captured benchmark output.
			stage, reason := "native maintenance or release", "unknown"
			if err != nil {
				// Only allowlist bounded labels, never emit underlying driver data.
				lower := strings.ToLower(err.Error())
				switch {
				case strings.Contains(lower, "out of memory") || strings.Contains(lower, "out of memory error"):
					reason = "memory"
				case strings.Contains(lower, "deadline exceeded") || strings.Contains(lower, "interrupt"):
					reason = "deadline_or_interrupt"
				case strings.Contains(lower, "unrecognized configuration parameter") || strings.Contains(lower, "not supported"):
					reason = "unsupported"
				}
				for _, label := range []string{"configure layout sort", "configure layout row groups", "configure layout target", "merge layout files", "layout merge did not reduce"} {
					if strings.HasPrefix(err.Error(), label) {
						stage = label
						break
					}
				}
			}
			emit("failed", map[string]any{"stage": stage, "reason": reason, "pass": pass, "processed": stats.FilesProcessed, "created": stats.FilesCreated, "elapsed_seconds": time.Since(started).Seconds()})
			t.Fatal("bounded native layout pass or coordinator release failed")
		}
		totalProcessed += stats.FilesProcessed
		totalCreated += stats.FilesCreated
		emit("pass", map[string]any{"pass": pass, "processed": stats.FilesProcessed, "created": stats.FilesCreated, "more": stats.More, "elapsed_seconds": time.Since(started).Seconds()})
		if !stats.More {
			break
		}
	}
	after := heavyQueryLayoutInventory(t, store.SharedCatalog, schema)
	emit("after", map[string]any{"inventory": after, "processed": totalProcessed, "created": totalCreated, "elapsed_seconds": time.Since(started).Seconds()})
	if before.Rows != after.Rows || before.Files-totalProcessed+totalCreated != after.Files {
		t.Fatal("layout changed total records or unexpected file set")
	}
	if totalProcessed == 0 {
		t.Fatal("native merge produced no compacted files")
	}
}

func TestHeavyLayoutConfigGuard(t *testing.T) {
	t.Parallel()
	valid := func() porcupine.Config {
		const dsn = "postgres://porcupine:fake@10.77.13.11:5432/porcupine"
		return porcupine.Config{
			Shared: &porcupine.SharedConfig{DatabaseURL: dsn},
			DuckLake: &lakeapi.DuckLakeConfig{Hosted: true, PostgresURL: dsn, S3: &lakeapi.DuckLakeS3Config{
				Bucket: "porcupine-loadtest-bench-fixture123", Prefix: "fixture", Region: "gra", Endpoint: "https://s3.gra.io.cloud.ovh.net",
			}},
		}
	}
	if err := validateHeavyLayoutConfig(heavyLayoutConfigPath, valid()); err != nil {
		t.Fatal(err)
	}
	if err := validateHeavyLayoutConfig("/tmp/other.json", valid()); err == nil {
		t.Fatal("unrecognized configuration path accepted")
	}
	for _, change := range []func(*porcupine.Config){
		func(cfg *porcupine.Config) {
			cfg.Shared.DatabaseURL = "postgres://porcupine@10.77.13.99:5432/porcupine"
		},
		func(cfg *porcupine.Config) {
			cfg.DuckLake.PostgresURL = "postgres://porcupine@10.77.13.11:5432/production"
		},
		func(cfg *porcupine.Config) { cfg.DuckLake.PostgresURL += "?host=production" },
		func(cfg *porcupine.Config) { cfg.DuckLake.S3.Bucket = "production" },
		func(cfg *porcupine.Config) { cfg.DuckLake.S3.Prefix = "not-fixture" },
		func(cfg *porcupine.Config) { cfg.DuckLake.S3.Endpoint = "https://example.com" },
	} {
		cfg := valid()
		change(&cfg)
		if err := validateHeavyLayoutConfig(heavyLayoutConfigPath, cfg); err == nil {
			t.Fatal("unsafe benchmark resource accepted")
		}
	}
}
