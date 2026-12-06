package lake

import (
	"cmp"
	"errors"
	"time"
)

// Standalone engine defaults favor a few query-heavy resident projects.
const (
	DefaultDuckLakeMemoryMB        = 512
	DefaultDuckLakeThreads         = 2
	DefaultDuckLakeMaxOpenProjects = 4
)

// Hosted engine defaults keep many active projects resident on a small
// worker. Reopening an engine costs more CPU than a small flush, and a second
// thread raised the measured CPU per accepted event. At 128 MiB, aged reads
// evicted their own cached Parquet blocks and repeated remote range requests.
const (
	DefaultHostedDuckLakeMemoryMB        = 256
	DefaultHostedDuckLakeThreads         = 1
	DefaultHostedDuckLakeMaxOpenProjects = MaxDuckLakeOpenProjects
)

// MaxDuckLakeOpenProjects bounds resident engines per process.
const MaxDuckLakeOpenProjects = 64

// Hosted query Parquet cache limits are per worker, in MiB.
const (
	DefaultHostedDuckLakeQueryParquetCacheMB      = 0 // Auto-size from available scratch disk.
	DefaultHostedDuckLakeQueryParquetCachePercent = 60
	MaxDuckLakeQueryParquetCachePercent           = 90
	MaxDuckLakeQueryParquetCacheMB                = 65536
	DisableDuckLakeQueryParquetCache              = -1
)

const (
	DefaultDuckLakeTypedPropertyMinShare   = 0.01
	DefaultDuckLakeTypedPropertyMaxColumns = 50
	MaxDuckLakeTypedPropertyColumns        = 100
	DisableDuckLakeTypedPropertyColumns    = -1
)

// DuckLakeCacheBudgetEngines bounds the remote Parquet blocks that resident
// engines cache together to this many engine memory limits. An idle engine
// keeps its cache until it closes, so many resident engines could otherwise
// hold several times the worker's memory.
const DuckLakeCacheBudgetEngines = DefaultDuckLakeMaxOpenProjects

// DuckLakeConfig selects native resource limits, a local working directory and
// optional shared PostgreSQL metadata with S3 analytical data.
type DuckLakeConfig struct {
	Directory            string
	MemoryLimitMB        int
	Threads              int
	MaxOpenProjects      int
	MaintenanceInterval  time.Duration
	SnapshotRetention    time.Duration
	CleanupGrace         time.Duration
	CleanupInterval      time.Duration
	RestoreWindow        time.Duration
	RestoreMaxReaderTime time.Duration
	RestoreSafetyMargin  time.Duration
	// RestoreFloorNone explicitly opts hosted cleanup out of point-in-time
	// restore protection. Reader time and safety margin are still required.
	RestoreFloorNone bool
	DisableCleanup   bool
	// Encrypted requires DuckLake Parquet encryption for this analytical source.
	Encrypted bool
	// Hosted selects the fenced history cleanup in CleanupHostedDue. The
	// unfenced CleanupDue path never runs for a hosted store.
	Hosted bool
	// HostedJobMemoryMB is the colocated child's total allocation, including
	// when it has to share the serving process's cgroup. Zero uses the cgroup.
	HostedJobMemoryMB      int
	S3                     *DuckLakeS3Config
	PostgresURL            string
	SharedSourceID         string
	MetadataTimeoutSeconds int
	// QueryParquetCacheMB uses automatic disk sizing at zero and disables the
	// cache at DisableDuckLakeQueryParquetCache. An explicit positive size
	// overrides the automatic percentage.
	QueryParquetCacheMB      int
	QueryParquetCachePercent int
	// QueryOwnedMetadata defaults to true for hosted analytics with a Parquet cache.
	QueryOwnedMetadata     *bool
	QueryOwnedPollInterval time.Duration
	// Typed properties are selected during hosted compaction, not capture.
	// Zero uses the defaults; DisableDuckLakeTypedPropertyColumns disables
	// the extra columns.
	TypedPropertyMinShare   float64
	TypedPropertyMaxColumns int
}

func (c DuckLakeConfig) QueryOwnedMetadataEnabled() bool {
	if c.QueryOwnedMetadata != nil {
		return *c.QueryOwnedMetadata
	}
	return c.Hosted && c.PostgresURL != "" && c.S3 != nil && c.QueryParquetCacheMB != DisableDuckLakeQueryParquetCache
}

// ApplyResourceDefaults fills unset resources with the profile default
// and reports whether the result is within the accepted ranges.
func (c *DuckLakeConfig) ApplyResourceDefaults() error {
	memory, threads, open := DefaultDuckLakeMemoryMB, DefaultDuckLakeThreads, DefaultDuckLakeMaxOpenProjects
	if c.Hosted {
		memory, threads, open = DefaultHostedDuckLakeMemoryMB, DefaultHostedDuckLakeThreads, DefaultHostedDuckLakeMaxOpenProjects
		c.QueryParquetCachePercent = cmp.Or(c.QueryParquetCachePercent, DefaultHostedDuckLakeQueryParquetCachePercent)
	}
	c.MemoryLimitMB = cmp.Or(c.MemoryLimitMB, memory)
	c.Threads = cmp.Or(c.Threads, threads)
	c.MaxOpenProjects = cmp.Or(c.MaxOpenProjects, open)
	if c.MemoryLimitMB < 64 || c.MemoryLimitMB > 32768 || c.Threads < 1 || c.Threads > 4 || c.MaxOpenProjects < 1 || c.MaxOpenProjects > MaxDuckLakeOpenProjects {
		return errors.New("invalid DuckLake resource configuration")
	}
	if c.HostedJobMemoryMB != 0 && (!c.Hosted || c.HostedJobMemoryMB < 192 || c.HostedJobMemoryMB > 32768) {
		return errors.New("invalid hosted jobs memory allocation")
	}
	if c.QueryParquetCacheMB < DisableDuckLakeQueryParquetCache || c.QueryParquetCacheMB > MaxDuckLakeQueryParquetCacheMB {
		return errors.New("invalid DuckLake query Parquet cache size")
	}
	if c.QueryParquetCachePercent < 0 || c.QueryParquetCachePercent > MaxDuckLakeQueryParquetCachePercent {
		return errors.New("invalid DuckLake query Parquet cache percent")
	}
	if c.QueryOwnedMetadataEnabled() && (!c.Hosted || c.PostgresURL == "" || c.S3 == nil || c.QueryParquetCacheMB == DisableDuckLakeQueryParquetCache || c.QueryOwnedPollInterval < 0) {
		return errors.New("query-owned metadata requires hosted DuckLake with shared storage and a local Parquet cache")
	}
	c.TypedPropertyMinShare = cmp.Or(c.TypedPropertyMinShare, DefaultDuckLakeTypedPropertyMinShare)
	c.TypedPropertyMaxColumns = cmp.Or(c.TypedPropertyMaxColumns, DefaultDuckLakeTypedPropertyMaxColumns)
	if !(c.TypedPropertyMinShare > 0 && c.TypedPropertyMinShare <= 1) {
		return errors.New("invalid DuckLake typed property minimum share")
	}
	if c.TypedPropertyMaxColumns < DisableDuckLakeTypedPropertyColumns || c.TypedPropertyMaxColumns > MaxDuckLakeTypedPropertyColumns {
		return errors.New("invalid DuckLake typed property maximum columns")
	}
	return nil
}

type AnalyticalWindow struct {
	StartMS int64
	EndMS   int64
}

// DuckLakeCleanupStatus describes scheduled history/file reclamation, not event retention.
type DuckLakeCleanupStatus struct {
	Enabled                  bool           `json:"enabled"`
	SnapshotRetentionSeconds int64          `json:"snapshot_retention_seconds"`
	ObsoleteFileGraceSeconds int64          `json:"obsolete_file_grace_seconds"`
	IntervalSeconds          int64          `json:"interval_seconds"`
	RegisteredCatalogs       int            `json:"registered_catalogs"`
	CompletedCatalogs        int            `json:"completed_catalogs" doc:"Catalogs with at least one completed cleanup cycle; not proof that all obsolete files have been removed."`
	FailedCatalogs           int            `json:"failed_catalogs"`
	RunningCatalogs          int            `json:"running_catalogs"`
	WaitingCatalogs          int            `json:"waiting_catalogs" doc:"Hosted catalogs waiting for a cleanup safety condition, excluding write contention."`
	WaitingReasons           map[string]int `json:"waiting_reasons,omitempty" doc:"Hosted catalogs grouped by the cleanup safety condition that blocked their latest pass."`
	LastAttempt              string         `json:"last_attempt,omitempty"`
	LastSuccess              string         `json:"last_success,omitempty"`
	SnapshotsExpired         int64          `json:"snapshots_expired,omitempty" doc:"Hosted profile: snapshots expired by completed passes in registered catalogs."`
	FilesDeleted             int64          `json:"files_deleted,omitempty" doc:"Hosted profile: obsolete DuckLake files deleted by completed passes in registered catalogs."`
	LastError                string         `json:"last_error,omitempty" doc:"Hosted profile: stable code (restore_guard, failed or interrupted) of the most recent unsuccessful pass that no later pass of the same catalog has cleared. restore_guard means a cleanup safety condition did not permit deletion."`
}

func NormalizeDuckLakeCleanup(c *DuckLakeConfig) error {
	if c.SnapshotRetention == 0 {
		c.SnapshotRetention = 7 * 24 * time.Hour
	}
	if c.CleanupGrace == 0 {
		c.CleanupGrace = 48 * time.Hour
	}
	if c.CleanupInterval == 0 {
		c.CleanupInterval = time.Hour
	}
	if c.SnapshotRetention < time.Second || c.CleanupGrace < time.Second || c.CleanupInterval < time.Second {
		return errors.New("DuckLake cleanup durations must be at least one second")
	}
	// An explicit policy checks the local deletion grace. Provider PITR and
	// object lifecycle settings are independent and require a provider drill.
	if c.RestoreFloorNone || c.RestoreWindow != 0 || c.RestoreMaxReaderTime != 0 || c.RestoreSafetyMargin != 0 {
		if c.PostgresURL == "" || c.S3 == nil {
			return errors.New("DuckLake restore policy requires PostgreSQL metadata and S3")
		}
		if c.RestoreFloorNone && !c.Hosted {
			return errors.New("DuckLake restore floor none requires hosted mode")
		}
		if c.RestoreFloorNone && (c.RestoreWindow < 0 || c.RestoreMaxReaderTime < time.Second || c.RestoreSafetyMargin < time.Second) {
			return errors.New("DuckLake restore floor none requires a nonnegative restore window and maximum reader time and safety margin of at least one second each")
		}
		if !c.RestoreFloorNone && (c.RestoreWindow < time.Second || c.RestoreMaxReaderTime < time.Second || c.RestoreSafetyMargin < time.Second) {
			return errors.New("DuckLake restore window, maximum reader time and safety margin must each be at least one second")
		}
		if !restoreGraceCovered(*c) {
			if c.RestoreFloorNone {
				return errors.New("DuckLake cleanup grace must cover the maximum reader time and safety margin")
			}
			return errors.New("DuckLake cleanup grace must cover the restore window, maximum reader time and safety margin")
		}
	}
	return nil
}

// restoreGraceCovered requires grace to cover reader time and safety margin,
// plus the restore window unless the floor is explicitly disabled.
func restoreGraceCovered(c DuckLakeConfig) bool {
	window := c.RestoreWindow
	if c.RestoreFloorNone && window >= 0 {
		window = 0
	} else if window < time.Second {
		return false
	}
	if c.CleanupGrace < window || c.RestoreMaxReaderTime < time.Second || c.RestoreSafetyMargin < time.Second {
		return false
	}
	// Subtract from the grace so large durations cannot wrap the sum.
	remaining := c.CleanupGrace - window
	return remaining >= c.RestoreMaxReaderTime && remaining-c.RestoreMaxReaderTime >= c.RestoreSafetyMargin
}
