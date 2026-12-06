package main

import (
	"testing"
	"time"
)

func TestAnalyticsConfiguration(t *testing.T) {
	for _, name := range []string{"PORCUPINE_DB", "PORCUPINE_DUCKLAKE_DIR", "PORCUPINE_DUCKLAKE_MEMORY_MB", "PORCUPINE_DUCKLAKE_THREADS", "PORCUPINE_DUCKLAKE_MAX_OPEN_PROJECTS", "PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_MB", "PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_PERCENT", "PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA", "PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE", "PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MAX_COLUMNS", "PORCUPINE_DUCKLAKE_MAINTENANCE_INTERVAL", "PORCUPINE_DUCKLAKE_SNAPSHOT_RETENTION", "PORCUPINE_DUCKLAKE_CLEANUP_GRACE", "PORCUPINE_DUCKLAKE_CLEANUP_INTERVAL", "PORCUPINE_DUCKLAKE_CLEANUP_ENABLED"} {
		t.Setenv(name, "")
	}
	t.Run("build default", func(t *testing.T) {
		t.Setenv("PORCUPINE_DB", "/srv/analytics/queue.db")
		lake, err := (settings{}).analyticsConfiguration()
		expected := defaultAnalyticsDirectory("/srv/analytics/queue.db")
		if err != nil || lake == nil || lake.Directory != expected {
			t.Fatalf("unexpected default: lake=%v err=%v", lake, err)
		}
	})
	for _, field := range []struct{ name, value string }{
		{"PORCUPINE_DUCKLAKE_MEMORY_MB", "63"}, {"PORCUPINE_DUCKLAKE_MEMORY_MB", "32769"},
		{"PORCUPINE_DUCKLAKE_THREADS", "5"}, {"PORCUPINE_DUCKLAKE_MAX_OPEN_PROJECTS", "0"}, {"PORCUPINE_DUCKLAKE_MAX_OPEN_PROJECTS", "65"},
		{"PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_MB", "-1"}, {"PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_MB", "65537"},
		{"PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_PERCENT", "0"}, {"PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_PERCENT", "91"},
		{"PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA", "invalid"},
		{"PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE", "0"}, {"PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE", "-0.01"},
		{"PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE", "1.01"}, {"PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE", "NaN"}, {"PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE", "+Inf"},
		{"PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MAX_COLUMNS", "-1"}, {"PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MAX_COLUMNS", "101"},
		{"PORCUPINE_DUCKLAKE_SNAPSHOT_RETENTION", "-1h"},
		{"PORCUPINE_DUCKLAKE_CLEANUP_GRACE", "500ms"},
		{"PORCUPINE_DUCKLAKE_CLEANUP_INTERVAL", "invalid"},
		{"PORCUPINE_DUCKLAKE_CLEANUP_ENABLED", "invalid"},
		{"PORCUPINE_DUCKLAKE_MAINTENANCE_INTERVAL", "0s"}, {"PORCUPINE_DUCKLAKE_MAINTENANCE_INTERVAL", "25h"},
	} {
		t.Run(field.name+field.value, func(t *testing.T) {
			t.Setenv("PORCUPINE_DUCKLAKE_DIR", t.TempDir())
			t.Setenv(field.name, field.value)
			if _, err := (settings{}).analyticsConfiguration(); err == nil {
				t.Fatal("invalid native budget accepted")
			}
		})
	}
	t.Run("restore floor environment override", func(t *testing.T) {
		t.Setenv("PORCUPINE_PROFILE", "hosted")
		t.Setenv("PORCUPINE_DUCKLAKE_RESTORE_FLOOR", "none")
		t.Setenv("PORCUPINE_DUCKLAKE_RESTORE_FLOOR_FILE", "")
		s := settings{"PORCUPINE_DUCKLAKE_RESTORE_FLOOR": "invalid"}
		if err := validateEnvironment(); err != nil {
			t.Fatal(err)
		}
		lake, err := s.analyticsConfiguration()
		if err != nil || !lake.RestoreFloorNone {
			t.Fatalf("environment override did not enable restore floor none: %v", err)
		}
		t.Setenv("PORCUPINE_DUCKLAKE_RESTORE_FLOOR_FILE", "/run/porcupine/restore-floor")
		if _, err := s.analyticsConfiguration(); err == nil {
			t.Fatal("conflicting environment restore floor settings accepted")
		}
	})
}

func TestAnalyticsCleanupConfiguration(t *testing.T) {
	t.Setenv("PORCUPINE_DUCKLAKE_DIR", t.TempDir())
	t.Setenv("PORCUPINE_DUCKLAKE_SNAPSHOT_RETENTION", "240h")
	t.Setenv("PORCUPINE_DUCKLAKE_CLEANUP_GRACE", "72h")
	t.Setenv("PORCUPINE_DUCKLAKE_CLEANUP_INTERVAL", "2h")
	t.Setenv("PORCUPINE_DUCKLAKE_CLEANUP_ENABLED", "false")
	lake, err := (settings{}).analyticsConfiguration()
	if err != nil || lake.SnapshotRetention != 240*time.Hour || lake.CleanupGrace != 72*time.Hour || lake.CleanupInterval != 2*time.Hour || !lake.DisableCleanup {
		t.Fatalf("cleanup policy not parsed: %+v %v", lake, err)
	}
}
