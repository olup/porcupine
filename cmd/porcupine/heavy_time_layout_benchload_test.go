//go:build benchload

package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

// TestHeavyTimeLayout replaces only the exact offline heavy-1 event table.
// Weekly mode requires the original 15-file event/time sorted baseline.
// Tiered mode requires the resulting 40-file weekly layout.
func TestHeavyTimeLayout(t *testing.T) {
	t.Parallel()
	path := os.Getenv("HEAVY_QUERY_CONFIG")
	if path == "" {
		t.Skip("set HEAVY_QUERY_CONFIG to the offline benchmark fixture configuration")
	}
	if path != heavyLayoutConfigPath || os.Getenv("HEAVY_QUERY_LAYOUT_CONFIRM") != "offline-heavy-1" {
		t.Fatal("stop the worker and set HEAVY_QUERY_LAYOUT_CONFIRM=offline-heavy-1")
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
	if err := control.QueryRowContext(t.Context(), `SELECT p.id FROM projects p JOIN tenants t ON t.id=p.tenant_id WHERE p.name='heavy-1' AND t.name='heavy-bench'`).Scan(&project); err != nil {
		t.Fatal("benchmark heavy-1 project unavailable")
	}
	if want := os.Getenv("HEAVY_QUERY_PROJECT_ID"); want == "" || project != want {
		t.Fatal("HEAVY_QUERY_PROJECT_ID must match the heavy-1 project")
	}
	lake.Directory = t.TempDir()
	// The offline rewrite does not coexist with worker queries or ingest.
	// NewDuckLake still caps this to the detected hosted engine budget.
	lake.MemoryLimitMB = 768
	lake.Threads = 2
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
	session, err := coordinator.Acquire(t.Context(), key)
	if err != nil {
		t.Fatal("cannot acquire benchmark project")
	}
	result, rewriteErr := store.RewriteHeavyTimeLayout(t.Context(), session, os.Getenv("HEAVY_QUERY_TIME_LAYOUT_MODE"))
	releaseErr := session.Release()
	if rewriteErr != nil {
		result.ErrorClass = classifyHeavyTimeLayoutError(rewriteErr)
	} else if releaseErr != nil {
		result.ErrorClass = "coordinator_release"
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal("cannot serialize layout result")
	}
	fmt.Printf("HEAVY_TIME_LAYOUT %s\n", encoded)
	if rewriteErr != nil {
		t.Fatalf("time layout stage %s failed (%s)", result.Stage, result.ErrorClass)
	}
	if releaseErr != nil {
		t.Fatal("benchmark coordinator release failed")
	}
}

// Never serialize raw driver errors, which can contain credentials or paths.
func classifyHeavyTimeLayoutError(err error) string {
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "out of memory"), strings.Contains(lower, "allocation"), strings.Contains(lower, "temp_directory_size"), strings.Contains(lower, "failed to pin block"), strings.Contains(lower, "spill"):
		return "memory_or_spill"
	case strings.Contains(lower, "deadline"), strings.Contains(lower, "interrupt"), strings.Contains(lower, "context canceled"):
		return "deadline_or_interrupt"
	case strings.Contains(lower, "permission"), strings.Contains(lower, "external access"), strings.Contains(lower, "allowed_directories"), strings.Contains(lower, "not allowed"), strings.Contains(lower, "disabled by configuration"):
		return "access_denied"
	case strings.Contains(lower, "http error"), strings.Contains(lower, "s3 error"), strings.Contains(lower, "httpfs"), strings.Contains(lower, "timeout"), strings.Contains(lower, "connection reset"), strings.Contains(lower, "failed to connect"):
		return "remote_io"
	case strings.Contains(lower, "no space left"), strings.Contains(lower, "disk full"):
		return "local_disk_full"
	case strings.Contains(lower, "io error"), strings.Contains(lower, "i/o error"), strings.Contains(lower, "cannot open file"), strings.Contains(lower, "failed to write"):
		return "io_error"
	case strings.Contains(lower, "not supported"), strings.Contains(lower, "not implemented"):
		return "unsupported"
	case strings.Contains(lower, "parser error"):
		return "parser"
	case strings.Contains(lower, "binder error"), strings.Contains(lower, "catalog error"):
		return "binder_or_catalog"
	case strings.Contains(lower, "invalid input"), strings.Contains(lower, "conversion error"):
		return "invalid_input"
	case strings.Contains(lower, "changed event content"), strings.Contains(lower, "count mismatch"), strings.Contains(lower, "bounded period layout"):
		return "verification"
	case strings.Contains(lower, "requires original"), strings.Contains(lower, "requires weekly"), strings.Contains(lower, "invalid heavy time layout mode"):
		return "baseline"
	case strings.Contains(lower, "transaction"), strings.Contains(lower, "guard changed"):
		return "transaction"
	default:
		return "unknown"
	}
}
