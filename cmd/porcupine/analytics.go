package main

import (
	"errors"
	"strconv"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func (s settings) analyticsConfiguration() (*lakeapi.DuckLakeConfig, error) {
	directory := s.get("PORCUPINE_DUCKLAKE_DIR")
	remote, err := s.duckLakeS3Configuration()
	if err != nil {
		return nil, err
	}
	if directory == "" && s.get("PORCUPINE_PROFILE") != "hosted" {
		directory = defaultAnalyticsDirectory(s.get("PORCUPINE_DB"))
	}
	config := &lakeapi.DuckLakeConfig{
		Directory: directory, S3: remote, Hosted: s.get("PORCUPINE_PROFILE") == "hosted",
	}
	switch s.get("PORCUPINE_DUCKLAKE_RESTORE_FLOOR") {
	case "":
	case "none":
		if !config.Hosted {
			return nil, errors.New("PORCUPINE_DUCKLAKE_RESTORE_FLOOR requires the hosted profile")
		}
		if s.get("PORCUPINE_DUCKLAKE_RESTORE_FLOOR_FILE") != "" {
			return nil, errors.New("PORCUPINE_DUCKLAKE_RESTORE_FLOOR and PORCUPINE_DUCKLAKE_RESTORE_FLOOR_FILE are mutually exclusive")
		}
		config.RestoreFloorNone = true
	default:
		return nil, errors.New("PORCUPINE_DUCKLAKE_RESTORE_FLOOR must be none or unset")
	}
	if raw := s.get("PORCUPINE_DUCKLAKE_ENCRYPTED"); raw != "" {
		encrypted, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, errors.New("invalid PORCUPINE_DUCKLAKE_ENCRYPTED")
		}
		config.Encrypted = encrypted
	}
	const queryOwnedMetadataSetting = "PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA"
	if raw := s.get(queryOwnedMetadataSetting); raw != "" {
		enabled, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, errors.New("invalid " + queryOwnedMetadataSetting)
		}
		config.QueryOwnedMetadata = &enabled
	}
	config.PostgresURL, err = s.secretSetting("PORCUPINE_DUCKLAKE_POSTGRES_URL")
	if err != nil {
		return nil, err
	}
	for _, field := range []struct {
		name     string
		target   *int
		min, max int
	}{
		{"PORCUPINE_DUCKLAKE_MEMORY_MB", &config.MemoryLimitMB, 64, 32768},
		{"PORCUPINE_DUCKLAKE_THREADS", &config.Threads, 1, 4},
		{"PORCUPINE_DUCKLAKE_MAX_OPEN_PROJECTS", &config.MaxOpenProjects, 1, lakeapi.MaxDuckLakeOpenProjects},
		{"PORCUPINE_DUCKLAKE_METADATA_TIMEOUT_SECONDS", &config.MetadataTimeoutSeconds, 2, 60},
	} {
		value, err := s.analyticsInteger(field.name, 0, field.min, field.max)
		if err != nil {
			return nil, err
		}
		*field.target = value
	}
	const queryParquetCacheSetting = "PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_MB"
	if raw := s.get(queryParquetCacheSetting); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 0 || value > lakeapi.MaxDuckLakeQueryParquetCacheMB {
			return nil, errors.New("invalid " + queryParquetCacheSetting)
		}
		if value == 0 {
			value = lakeapi.DisableDuckLakeQueryParquetCache
		}
		config.QueryParquetCacheMB = value
	}
	const typedPropertyMinShareSetting = "PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE"
	if raw := s.get(typedPropertyMinShareSetting); raw != "" {
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil || !(value > 0 && value <= 1) {
			return nil, errors.New("invalid " + typedPropertyMinShareSetting)
		}
		config.TypedPropertyMinShare = value
	}
	const typedPropertyMaxColumnsSetting = "PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MAX_COLUMNS"
	if raw := s.get(typedPropertyMaxColumnsSetting); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 0 || value > lakeapi.MaxDuckLakeTypedPropertyColumns {
			return nil, errors.New("invalid " + typedPropertyMaxColumnsSetting)
		}
		if value == 0 {
			value = lakeapi.DisableDuckLakeTypedPropertyColumns
		}
		config.TypedPropertyMaxColumns = value
	}
	const personBucketsSetting = "PORCUPINE_DUCKLAKE_EXPERIMENTAL_PERSON_BUCKETS"
	if raw := s.get(personBucketsSetting); raw != "" {
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, errors.New("invalid " + personBucketsSetting)
		}
		config.ExperimentalPersonBuckets = value
	}
	if raw := s.get("PORCUPINE_DUCKLAKE_MAINTENANCE_INTERVAL"); raw != "" {
		interval, err := time.ParseDuration(raw)
		if err != nil || interval < time.Second || interval > 24*time.Hour {
			return nil, errors.New("PORCUPINE_DUCKLAKE_MAINTENANCE_INTERVAL must be between 1s and 24h")
		}
		config.MaintenanceInterval = interval
	}
	for _, field := range []struct {
		name   string
		target *time.Duration
	}{
		{"PORCUPINE_DUCKLAKE_SNAPSHOT_RETENTION", &config.SnapshotRetention},
		{"PORCUPINE_DUCKLAKE_CLEANUP_GRACE", &config.CleanupGrace},
		{"PORCUPINE_DUCKLAKE_CLEANUP_INTERVAL", &config.CleanupInterval},
		{"PORCUPINE_DUCKLAKE_RESTORE_WINDOW", &config.RestoreWindow},
		{"PORCUPINE_DUCKLAKE_RESTORE_MAX_READER_TIME", &config.RestoreMaxReaderTime},
		{"PORCUPINE_DUCKLAKE_RESTORE_SAFETY_MARGIN", &config.RestoreSafetyMargin},
	} {
		if raw := s.get(field.name); raw != "" {
			duration, err := time.ParseDuration(raw)
			if config.RestoreFloorNone && field.target == &config.RestoreWindow {
				if err != nil || duration < 0 {
					return nil, errors.New(field.name + " must be a nonnegative duration")
				}
			} else if err != nil || duration < time.Second {
				return nil, errors.New(field.name + " must be a duration of at least 1s")
			}
			*field.target = duration
		}
	}
	if raw := s.get("PORCUPINE_DUCKLAKE_CLEANUP_ENABLED"); raw != "" {
		enabled, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, errors.New("invalid PORCUPINE_DUCKLAKE_CLEANUP_ENABLED")
		}
		config.DisableCleanup = !enabled
	}
	return config, nil
}

func (s settings) analyticsInteger(name string, fallback, min, max int) (int, error) {
	raw := s.get(name)
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < min || value > max {
		return 0, errors.New("invalid " + name)
	}
	return value, nil
}
