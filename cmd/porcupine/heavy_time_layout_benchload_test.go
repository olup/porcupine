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
// Restore the 15-file event/time sorted baseline before each repetition.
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
	result, rewriteErr := store.RewriteHeavyTimeLayout(t.Context(), session)
	releaseErr := session.Release()
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal("cannot serialize layout result")
	}
	fmt.Printf("HEAVY_TIME_LAYOUT %s\n", encoded)
	if rewriteErr != nil {
		// Do not print the underlying driver error, which can contain secrets
		// and private object paths. Allowlist only a bounded reason.
		reason := "unknown"
		lower := strings.ToLower(rewriteErr.Error())
		switch {
		case strings.Contains(lower, "out of memory"), strings.Contains(lower, "allocation"), strings.Contains(lower, "temp_directory_size"):
			reason = "memory_or_spill"
		case strings.Contains(lower, "deadline"), strings.Contains(lower, "interrupt"):
			reason = "deadline_or_interrupt"
		case strings.Contains(lower, "not supported"), strings.Contains(lower, "parser error"), strings.Contains(lower, "binder error"):
			reason = "unsupported"
		case strings.Contains(lower, "changed event content"), strings.Contains(lower, "count mismatch"), strings.Contains(lower, "bounded period layout"):
			reason = "verification"
		case strings.Contains(lower, "requires original"):
			reason = "baseline"
		}
		t.Fatalf("time layout stage %s failed (%s)", result.Stage, reason)
	}
	if releaseErr != nil {
		t.Fatal("benchmark coordinator release failed")
	}
}
