//go:build benchload

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/porcupine"
)

func yearSeedRead(t *testing.T, path string, value any) {
	t.Helper()
	if !filepath.IsAbs(path) {
		t.Fatal("year seed input must be an absolute protected path")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		t.Fatal("year seed input must be a protected regular file")
	}
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, value) != nil {
		t.Fatal("year seed input unavailable")
	}
}
func yearSeedWrite(t *testing.T, path string, value any) {
	t.Helper()
	if !filepath.IsAbs(path) {
		t.Fatal("year seed output must be an absolute path")
	}
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal("year seed encoding failed")
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal("year seed output must be new protected file")
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		t.Fatal("year seed write failed")
	}
	if err := f.Close(); err != nil {
		t.Fatal("year seed close failed")
	}
}
func TestYearSeed(t *testing.T) {
	t.Parallel()
	configPath := os.Getenv("HEAVY_QUERY_CONFIG")
	if configPath == "" {
		t.Skip("opt-in offline year-1 seed")
	}
	if configPath != porcupine.BenchLoadConfigPath || os.Getenv("HEAVY_QUERY_LAYOUT_CONFIRM") != "offline-year-1" {
		t.Fatal("year seed requires stopped worker and designated benchmark config")
	}
	info, err := os.Lstat(configPath)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		t.Fatal("configuration must be protected regular file")
	}
	project := os.Getenv("HEAVY_QUERY_PROJECT_ID")
	phase := os.Getenv("YEAR_SEED_PHASE")
	receiptPath := os.Getenv("YEAR_SEED_RECEIPT")
	manifestPath := os.Getenv("YEAR_SEED_MANIFEST")
	if project == "" || !filepath.IsAbs(receiptPath) || (phase != "export" && !filepath.IsAbs(manifestPath)) {
		t.Fatal("explicit project and protected receipt/manifest paths required")
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	settings, err := loadSettings(configPath, true)
	if err != nil {
		t.Fatal("benchmark config unavailable")
	}
	_, cfg, err := settings.serviceConfig()
	if err != nil || porcupine.ValidateBenchLoadConfig(configPath, cfg) != nil || cfg.DuckLake.Encrypted {
		t.Fatal("requires unencrypted benchmark config")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Duration(heavyBulkInt(t, "YEAR_SEED_MINUTES", 90, 240))*time.Minute)
	defer cancel()
	lake := *cfg.DuckLake
	started := time.Now()
	emit := func(values map[string]any) { raw, _ := json.Marshal(values); fmt.Printf("YEAR_SEED %s\n", raw) }
	openDB := func() *sql.DB {
		db, err := sql.Open("pgx", cfg.Shared.DatabaseURL)
		if err != nil {
			t.Fatal("benchmark database unavailable")
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	var r lakeapi.YearSeedReceipt
	if phase != "export" {
		yearSeedRead(t, receiptPath, &r)
		if r.Scope.Key.ProjectID != project {
			t.Fatal("receipt does not match selected project")
		}
	}
	switch phase {
	case "export":
		db := openDB()
		sourceKey := lakeapi.ProjectWriteKey{ProjectID: project}
		if err := db.QueryRowContext(ctx, `SELECT p.id,(SELECT value FROM metadata WHERE key='shared_source_id') FROM projects p JOIN tenants t ON t.id=p.tenant_id WHERE p.id=$1 AND p.name='year-1' AND p.ingestion_mode='mixed' AND t.name='heavy-bench'`, project).Scan(&sourceKey.ProjectID, &sourceKey.SourceID); err != nil {
			t.Fatal("designated year-1 project unavailable")
		}
		lake.SharedSourceID = sourceKey.SourceID
		lake.Directory = t.TempDir()
		lake.DisableCleanup = true
		disabled := false
		lake.QueryOwnedMetadata = &disabled
		store, err := lakeapi.NewDuckLake(lake)
		if err != nil {
			t.Fatal("benchmark store unavailable")
		}
		if _, err := store.InitializeHostedProject(ctx, sourceKey); err != nil {
			_ = store.Close()
			t.Fatal("benchmark project initialization failed")
		}
		_ = store.Close()
		r, err = lakeapi.ExportYearSeed(ctx, db, lake, project, int64(heavyBulkInt(t, "YEAR_SEED_ROWS", 100000000, 100000000)))
		if err != nil {
			t.Fatal("year seed export failed")
		}
		yearSeedWrite(t, receiptPath, r)
		emit(map[string]any{"phase": phase, "rows": r.Rows})
	case "generate":
		sortOrder := os.Getenv("YEAR_SEED_SORT")
		if sortOrder == "" {
			sortOrder = "event-time"
		}
		period := os.Getenv("YEAR_SEED_PERIOD")
		if period == "" {
			period = "week"
		}
		var last int64
		m, err := lakeapi.GenerateYearSeed(ctx, lake, r, heavyBulkInt(t, "YEAR_SEED_FILE_ROWS", 65000, 75000), heavyBulkInt(t, "YEAR_SEED_WORKERS", 2, 4), sortOrder, period, func(done int64, files int) {
			if done-last >= 1000000 || done == r.Rows {
				last = done
				emit(map[string]any{"phase": "progress", "rows": done, "files": files, "wall_seconds": time.Since(started).Seconds()})
			}
		})
		if err != nil {
			t.Fatalf("year seed generation failed: %s", lakeapi.DirectLiveFallbackReason(err))
		}
		yearSeedWrite(t, manifestPath, m)
		var bytes int64
		for _, f := range m.Files {
			bytes += f.Metadata.Size
		}
		counts := m.Counts(r)
		emit(map[string]any{"phase": phase, "rows": m.Rows, "event_counts": m.Events, "table_counts": counts, "visible_rows": m.Rows - m.Events["$identify"], "days": len(m.Days), "files": len(m.Files), "bytes": bytes, "file_rows": m.FileRows, "sort": m.Sort, "period": m.Period, "row_group_rows": m.RowGroupRows, "wall_seconds": time.Since(started).Seconds()})
	case "install":
		var m lakeapi.YearSeedManifest
		yearSeedRead(t, manifestPath, &m)
		if err := lakeapi.InstallYearSeed(ctx, openDB(), lake, project, r, m); err != nil {
			t.Fatalf("year seed install failed: %s", lakeapi.DirectLiveFallbackReason(err))
		}
		emit(map[string]any{"phase": phase, "rows": m.Rows, "files": len(m.Files), "wall_seconds": time.Since(started).Seconds()})
	case "verify":
		var m lakeapi.YearSeedManifest
		yearSeedRead(t, manifestPath, &m)
		result, err := lakeapi.VerifyYearSeed(ctx, lake, r, m, t.TempDir())
		emit(map[string]any{"phase": phase, "result": result})
		if err != nil {
			t.Fatal("year seed verification failed")
		}
	default:
		t.Fatal("YEAR_SEED_PHASE must be export, generate, install or verify")
	}
}
