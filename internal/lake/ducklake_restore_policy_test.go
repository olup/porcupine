package lake

import (
	"testing"
	"time"
)

func TestDuckLakeRestorePolicy(t *testing.T) {
	t.Parallel()
	valid := DuckLakeConfig{
		PostgresURL:          "postgres://localhost/catalogs",
		S3:                   &DuckLakeS3Config{},
		CleanupGrace:         30 * 24 * time.Hour,
		RestoreWindow:        21 * 24 * time.Hour,
		RestoreMaxReaderTime: 7 * 24 * time.Hour,
		RestoreSafetyMargin:  2 * 24 * time.Hour,
	}
	for _, tc := range []struct {
		name      string
		change    func(*DuckLakeConfig)
		wantError bool
	}{
		{"exact grace", func(*DuckLakeConfig) {}, false},
		{"short grace", func(c *DuckLakeConfig) { c.CleanupGrace -= time.Second }, true},
		{"missing reader bound", func(c *DuckLakeConfig) { c.RestoreMaxReaderTime = 0 }, true},
		{"negative margin", func(c *DuckLakeConfig) { c.RestoreSafetyMargin = -time.Second }, true},
		{"local catalog", func(c *DuckLakeConfig) { c.PostgresURL = "" }, true},
		{"no S3", func(c *DuckLakeConfig) { c.S3 = nil }, true},
		{"overflowing sum", func(c *DuckLakeConfig) { c.RestoreWindow = time.Duration(1<<63 - 1) }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := valid
			tc.change(&config)
			if err := NormalizeDuckLakeCleanup(&config); (err != nil) != tc.wantError {
				t.Fatalf("want error %t, got %v", tc.wantError, err)
			}
		})
	}
}

func TestDuckLakeNoRestorePolicy(t *testing.T) {
	t.Parallel()
	valid := DuckLakeConfig{
		Hosted: true, RestoreFloorNone: true,
		PostgresURL: "postgres://localhost/catalogs", S3: &DuckLakeS3Config{},
		CleanupGrace: 2 * time.Hour, RestoreMaxReaderTime: time.Hour, RestoreSafetyMargin: time.Hour,
	}
	for _, tc := range []struct {
		name      string
		change    func(*DuckLakeConfig)
		wantError bool
	}{
		{"reader and safety margin exactly covered", func(*DuckLakeConfig) {}, false},
		{"positive window may be ignored", func(c *DuckLakeConfig) { c.RestoreWindow = 30 * 24 * time.Hour }, false},
		{"negative window", func(c *DuckLakeConfig) { c.RestoreWindow = -time.Second }, true},
		{"uncovered reader and margin", func(c *DuckLakeConfig) { c.CleanupGrace -= time.Second }, true},
		{"missing reader bound", func(c *DuckLakeConfig) { c.RestoreMaxReaderTime = 0 }, true},
		{"missing margin", func(c *DuckLakeConfig) { c.RestoreSafetyMargin = 0 }, true},
		{"not hosted", func(c *DuckLakeConfig) { c.Hosted = false }, true},
		{"no S3", func(c *DuckLakeConfig) { c.S3 = nil }, true},
		{"no PostgreSQL", func(c *DuckLakeConfig) { c.PostgresURL = "" }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config := valid
			tc.change(&config)
			if err := NormalizeDuckLakeCleanup(&config); (err != nil) != tc.wantError {
				t.Fatalf("want error %t, got %v", tc.wantError, err)
			}
		})
	}
}
