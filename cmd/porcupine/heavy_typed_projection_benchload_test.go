//go:build benchload

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func heavyTypedFixture(t *testing.T) (*lakeapi.DuckLakeStore, *lakeapi.HostedReader, *lakeapi.ProjectWriteSession, string, string) {
	t.Helper()
	path := os.Getenv("HEAVY_QUERY_CONFIG")
	if path == "" {
		t.Skip("opt-in offline year-1 typed projection")
	}
	if path != heavyLayoutConfigPath || os.Getenv("HEAVY_QUERY_LAYOUT_CONFIRM") != "offline-year-1" {
		t.Fatal("stop the worker and set HEAVY_QUERY_LAYOUT_CONFIRM=offline-year-1")
	}
	manifest := os.Getenv("HEAVY_QUERY_TYPED_MANIFEST")
	if !strings.HasPrefix(manifest, "/var/lib/porcupine-bench/private/") || filepath.Dir(manifest) != filepath.Dir(heavyLayoutConfigPath) || filepath.Clean(manifest) != manifest || filepath.Ext(manifest) != ".json" || manifest == heavyLayoutConfigPath {
		t.Fatal("HEAVY_QUERY_TYPED_MANIFEST must designate a private diagnostic JSON receipt")
	}
	settings, err := loadSettings(path, true)
	if err != nil {
		t.Fatal("benchmark configuration unavailable")
	}
	_, cfg, err := settings.serviceConfig()
	if err != nil {
		t.Fatal("benchmark configuration unavailable")
	}
	if err := validateHeavyLayoutConfig(path, cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.DuckLake.Encrypted {
		t.Fatal("requires unencrypted benchmark")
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
	if err := control.QueryRowContext(t.Context(), `SELECT p.id FROM projects p JOIN tenants t ON t.id=p.tenant_id WHERE p.name='year-1' AND p.ingestion_mode='mixed' AND t.name='heavy-bench'`).Scan(&project); err != nil {
		t.Fatal("benchmark year-1 unavailable")
	}
	if want := os.Getenv("HEAVY_QUERY_PROJECT_ID"); want == "" || want != project {
		t.Fatal("HEAVY_QUERY_PROJECT_ID must match year-1")
	}
	coordinator, err := lakeapi.NewPostgresProjectCoordinator(control, lakeapi.DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal("benchmark coordinator unavailable")
	}
	session, err := coordinator.TryAcquire(t.Context(), lakeapi.ProjectWriteKey{SourceID: lake.SharedSourceID, ProjectID: project})
	if err != nil {
		t.Fatal("benchmark project lock unavailable")
	}
	t.Cleanup(func() {
		if err := session.Release(); err != nil {
			t.Error("benchmark coordinator release failed")
		}
	})
	lake.Directory = t.TempDir()
	lake.DisableCleanup = true
	lake.Threads = heavyBulkInt(t, "HEAVY_QUERY_PROFILE_THREADS", 2, 4)
	lake.MemoryLimitMB = heavyBulkInt(t, "HEAVY_QUERY_PROFILE_MEMORY_MB", 768, 1536)
	lake.QueryParquetCacheMB = heavyBulkInt(t, "HEAVY_QUERY_PROFILE_CACHE_MB", 16384, lakeapi.MaxDuckLakeQueryParquetCacheMB)
	if !lake.QueryOwnedMetadataEnabled() {
		t.Fatal("query-owned metadata required")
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
	return store, reader, session, project, manifest
}

func heavyTypedMode(t *testing.T) string {
	t.Helper()
	mode := os.Getenv("HEAVY_QUERY_TYPED_MODE")
	switch mode {
	case "":
		return "plan"
	case "plan", "day-plan":
		return mode
	default:
		t.Fatal("invalid HEAVY_QUERY_TYPED_MODE")
		return ""
	}
}

func TestHeavyTypedProjectionBuild(t *testing.T) {
	t.Parallel()
	_, reader, session, project, path := heavyTypedFixture(t)
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatal("diagnostic receipt must not exist before build")
	}
	period := os.Getenv("HEAVY_QUERY_TYPED_PERIOD")
	if period == "" {
		period = "weekly"
	}
	mode := heavyTypedMode(t)
	var manifest lakeapi.HeavyTypedManifest
	var result lakeapi.HeavyTypedBuildResult
	err := session.RunNative(t.Context(), func(ctx context.Context) error {
		var err error
		manifest, result, err = reader.BuildHeavyTypedProjection(ctx, project, period, mode)
		return err
	})
	data, _ := json.Marshal(result)
	fmt.Printf("HEAVY_TYPED_PROJECTION_BUILD %s\n", data)
	if err != nil {
		t.Fatalf("typed projection build stage %s failed (%s)", result.Stage, classifyHeavyTimeLayoutError(err))
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal("cannot create diagnostic receipt")
	}
	if err := json.NewEncoder(file).Encode(manifest); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		t.Fatal("diagnostic receipt encoding failed")
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		t.Fatal("diagnostic receipt sync failed")
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		t.Fatal("diagnostic receipt close failed")
	}
}

func TestHeavyTypedProjectionProfile(t *testing.T) {
	t.Parallel()
	store, reader, session, project, path := heavyTypedFixture(t)
	stat, err := os.Lstat(path)
	if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm() != 0600 || stat.Size() > 1<<20 {
		t.Fatal("diagnostic receipt requires protected regular file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal("diagnostic receipt unavailable")
	}
	var manifest lakeapi.HeavyTypedManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal("invalid diagnostic receipt")
	}
	if manifest.Mode == "" {
		manifest.Mode = "plan" // receipts from the original typed-plan harness
	}
	if manifest.Mode != heavyTypedMode(t) {
		t.Fatal("projection mode does not match HEAVY_QUERY_TYPED_MODE")
	}
	if err := reader.ValidateHeavyTypedProjection(t.Context(), project, manifest); err != nil {
		t.Fatal("typed projection validation failed")
	}
	limits := lakeapi.DefaultQueryExecutionLimits()
	limits.MaxRows = 2000
	limits.Timeout = time.Duration(heavyBulkInt(t, "HEAVY_QUERY_PROFILE_TIMEOUT_SECONDS", 120, 900)) * time.Second
	fromRaw, toRaw := os.Getenv("HEAVY_QUERY_PROFILE_FROM"), os.Getenv("HEAVY_QUERY_PROFILE_TO")
	if fromRaw != "" || toRaw != "" {
		from, fe := time.Parse(time.RFC3339Nano, fromRaw)
		to, te := time.Parse(time.RFC3339Nano, toRaw)
		if fe != nil || te != nil || !from.Before(to) {
			t.Fatal("profile window requires ordered RFC3339 FROM and TO")
		}
		limits.TimeRange = &lakeapi.QueryTimeRange{From: from.UTC(), To: to.UTC()}
	}
	emit := func(kind string, run int, result lakeapi.HeavyQueryProfileResult) {
		t.Helper()
		data, err := json.Marshal(map[string]any{"kind": kind, "run": run, "fixture": "year-1", "query": "trend", "physical_layout": "diagnostic row-level typed " + manifest.Mode, "mode": manifest.Mode, "period": manifest.Period, "result": result, "window": limits.TimeRange, "max_rows": limits.MaxRows, "threads": store.Config.Threads, "memory_mib": store.Config.MemoryLimitMB, "cache_mib": store.Config.QueryParquetCacheMB, "diagnostic_timeout_seconds": limits.Timeout.Seconds()})
		if err != nil {
			t.Fatal("profile encoding failed")
		}
		fmt.Printf("HEAVY_TYPED_PROJECTION_PROFILE %s\n", data)
	}
	execute := func(kind string, run int, typed, verify bool) lakeapi.HeavyQueryProfileResult {
		t.Helper()
		var result lakeapi.HeavyQueryProfileResult
		err := session.RunNative(t.Context(), func(ctx context.Context) error {
			var err error
			result, err = reader.HeavyTypedProjectionProfile(ctx, project, manifest, limits, typed, verify)
			return err
		})
		emit(kind, run, result)
		if err != nil {
			t.Fatal("typed diagnostic profile failed")
		}
		return result
	}
	switch os.Getenv("HEAVY_QUERY_TYPED_VERIFY") {
	case "1":
		// Verify exact grouped values against the authoritative query, never
		// use this run as timing evidence or mix it with cold/warm profiling.
		// Day-plan also supports checking aligned and partial-day windows.
		if manifest.Mode == "plan" && limits.TimeRange != nil {
			t.Fatal("typed-plan verification requires all history")
		}
		want := execute("verify_raw", 0, false, true)
		got := execute("verify_typed", 0, true, true)
		if want.Hash == "" || want.Hash != got.Hash || want.Rows != got.Rows {
			t.Fatal("typed and authoritative raw query results differ")
		}
		fmt.Println("HEAVY_TYPED_PROJECTION_PARITY exact grouped result hash matched")
	case "", "0":
		runs := heavyBulkInt(t, "HEAVY_QUERY_PROFILE_RUNS", 2, 2)
		for run := 1; run <= runs; run++ {
			execute("query", run, true, false)
		}
	default:
		t.Fatal("invalid HEAVY_QUERY_TYPED_VERIFY")
	}
}
