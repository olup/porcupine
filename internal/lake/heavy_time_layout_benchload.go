//go:build benchload

package lake

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	heavyTimeAnchor       = "2026-12-05"
	heavyTimeRecentDays   = 35
	heavyTimeWeekly       = "weekly"
	heavyTimeTiered       = "tiered"
	heavyTimeFileRows     = 65_000
	heavyTimeRowGroupRows = 8_192
	heavyTimeDigestColumn = "_heavy_source_digest"
)

type HeavyTimeDigest struct {
	Rows      int64  `json:"rows"`
	SHA256Sum string `json:"sha256_sum_mod_2_256"`
}

type HeavyTimePeriod struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end_exclusive"`
	Rows  int64     `json:"rows"`
	Files int64     `json:"files"`
	Bytes int64     `json:"bytes"`
}

type HeavyTimeLayoutInventory struct {
	PeriodMode          string            `json:"period_mode"`
	WeeklySpanningFiles int64             `json:"weekly_spanning_files"`
	Files               int64             `json:"files"`
	Rows                int64             `json:"rows"`
	Bytes               int64             `json:"bytes"`
	RowGroups           int64             `json:"row_groups"`
	ExactEventBounds    int64             `json:"exact_event_bounds_files"`
	SingleEventFiles    int64             `json:"single_event_files"`
	MaxFileRows         int64             `json:"max_file_rows"`
	MinTime             time.Time         `json:"min_time"`
	MaxTime             time.Time         `json:"max_time"`
	SpanningFiles       int64             `json:"spanning_files"`
	Periods             []HeavyTimePeriod `json:"periods"`
}

type HeavyTimeLayoutResult struct {
	Mode            string                   `json:"mode"`
	Cutoff          string                   `json:"cutoff,omitempty"`
	Anchor          string                   `json:"anchor"`
	Sort            string                   `json:"sort"`
	TargetFileRows  int                      `json:"target_file_rows"`
	RowGroupRows    int                      `json:"row_group_rows"`
	Before          HeavyTimeLayoutInventory `json:"before"`
	After           HeavyTimeLayoutInventory `json:"after"`
	Source          HeavyTimeDigest          `json:"source"`
	Rewritten       HeavyTimeDigest          `json:"rewritten"`
	Inserts         int64                    `json:"inserts"`
	Committed       bool                     `json:"committed"`
	ElapsedSeconds  float64                  `json:"elapsed_seconds"`
	Stage           string                   `json:"stage"`
	EngineMemoryMiB int                      `json:"engine_memory_mib"`
	ErrorClass      string                   `json:"error_class,omitempty"`
}

type heavyTimeDigest struct {
	rows int64
	sum  [4]uint64
}

func (d *heavyTimeDigest) scan(rows *sql.Rows) error {
	defer rows.Close()
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		var digest [32]byte
		if n, err := hex.Decode(digest[:], []byte(raw)); err != nil || n != len(digest) {
			return errors.New("invalid event row digest")
		}
		var carry uint64
		for i := range d.sum {
			d.sum[i], carry = bits.Add64(d.sum[i], binary.LittleEndian.Uint64(digest[8*i:]), carry)
		}
		d.rows++
	}
	return rows.Err()
}

func (d heavyTimeDigest) result() HeavyTimeDigest {
	var sum [32]byte
	for i, word := range d.sum {
		binary.LittleEndian.PutUint64(sum[8*i:], word)
	}
	return HeavyTimeDigest{Rows: d.rows, SHA256Sum: hex.EncodeToString(sum[:])}
}

func heavyTimePeriodBounds(t time.Time, mode string) (start, end time.Time) {
	anchor, _ := time.Parse(time.DateOnly, heavyTimeAnchor)
	cutoff := anchor.AddDate(0, 0, -heavyTimeRecentDays)
	t = t.UTC()
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	monthStart := time.Date(day.Year(), day.Month(), 1, 0, 0, 0, 0, time.UTC)
	monthEnd := monthStart.AddDate(0, 1, 0)
	if mode == heavyTimeTiered && t.Before(cutoff) {
		end = monthEnd
		if cutoff.Before(end) {
			end = cutoff
		}
		return monthStart, end
	}

	// Anchor is Saturday. Modulo below works on either side of it.
	delta := (int(day.Weekday()) - int(anchor.Weekday()) + 7) % 7
	weekStart := day.AddDate(0, 0, -delta)
	start = weekStart
	if monthStart.After(start) {
		start = monthStart
	}
	if mode == heavyTimeTiered && cutoff.After(start) {
		start = cutoff
	}
	end = weekStart.AddDate(0, 0, 7)
	if monthEnd.Before(end) {
		end = monthEnd
	}
	return start, end
}

// InspectHeavyTimeLayout reads the exact stats consumed by the owned query
// engine. No filenames or event values are exported.
func (s *DuckLakeStore) InspectHeavyTimeLayout(ctx context.Context, scope HostedProjectScope, mode string) (result HeavyTimeLayoutInventory, err error) {
	result.PeriodMode = mode
	schema := `"` + SharedNativeSchema(scope.CatalogID) + `".`
	statement := strings.ReplaceAll(`
SELECT d.record_count,d.file_size_bytes,d.row_group_count,
 CASE WHEN st.min_is_exact THEN st.min_value END,
 CASE WHEN st.max_is_exact THEN st.max_value END,
 CASE WHEN es.min_is_exact THEN es.min_value END,
 CASE WHEN es.max_is_exact THEN es.max_value END,
 EXISTS (SELECT 1 FROM meta.ducklake_delete_file x WHERE x.data_file_id=d.data_file_id AND x.end_snapshot IS NULL)
FROM meta.ducklake_data_file d JOIN meta.ducklake_table t USING(table_id)
JOIN meta.ducklake_column col ON col.table_id=t.table_id AND col.column_name='event_time' AND col.end_snapshot IS NULL
JOIN meta.ducklake_column ec ON ec.table_id=t.table_id AND ec.column_name='event' AND ec.end_snapshot IS NULL
LEFT JOIN meta.ducklake_file_column_stats st ON st.data_file_id=d.data_file_id AND st.table_id=d.table_id AND st.column_id=col.column_id
LEFT JOIN meta.ducklake_file_column_stats es ON es.data_file_id=d.data_file_id AND es.table_id=d.table_id AND es.column_id=ec.column_id
WHERE t.table_name='current_events' AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL
ORDER BY d.data_file_id`, "meta.", schema)
	rows, err := s.SharedCatalog.QueryContext(ctx, statement)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var count, size, groups int64
		var minBound, maxBound, minEvent, maxEvent sql.NullString
		var deletes bool
		if err := rows.Scan(&count, &size, &groups, &minBound, &maxBound, &minEvent, &maxEvent, &deletes); err != nil {
			return result, err
		}
		if count <= 0 || size <= 0 || groups <= 0 || deletes {
			return result, errors.New("unexpected active event data or delete file")
		}
		minTime, maxTime := queryOwnedTimeBounds(minBound.String, maxBound.String)
		if minTime.IsZero() || maxTime.IsZero() {
			return result, errors.New("active file without exact time statistics")
		}
		minTime, maxTime = minTime.UTC(), maxTime.UTC()
		result.Files++
		result.Rows += count
		result.Bytes += size
		result.RowGroups += groups
		if minEvent.Valid && maxEvent.Valid && exactQueryOwnedEventBounds(minEvent.String, maxEvent.String).exact {
			result.ExactEventBounds++
			if minEvent.String == maxEvent.String {
				result.SingleEventFiles++
			}
		}
		result.MaxFileRows = max(result.MaxFileRows, count)
		if result.MinTime.IsZero() || minTime.Before(result.MinTime) {
			result.MinTime = minTime
		}
		if result.MaxTime.IsZero() || maxTime.After(result.MaxTime) {
			result.MaxTime = maxTime
		}
		_, weeklyEnd := heavyTimePeriodBounds(minTime, heavyTimeWeekly)
		if !maxTime.Before(weeklyEnd) {
			result.WeeklySpanningFiles++
		}
		start, end := heavyTimePeriodBounds(minTime, mode)
		if !maxTime.Before(end) {
			result.SpanningFiles++
			continue
		}
		found := false
		for i := range result.Periods {
			if result.Periods[i].Start.Equal(start) {
				result.Periods[i].Files++
				result.Periods[i].Rows += count
				result.Periods[i].Bytes += size
				found = true
				break
			}
		}
		if !found {
			result.Periods = append(result.Periods, HeavyTimePeriod{Start: start, End: end, Files: 1, Rows: count, Bytes: size})
		}
	}
	slices.SortFunc(result.Periods, func(a, b HeavyTimePeriod) int { return a.Start.Compare(b.Start) })
	return result, rows.Err()
}

func heavyTimeStageCopy(path string) string {
	return "COPY (SELECT e.*, sha256(to_json(e)) AS " + heavyTimeDigestColumn +
		" FROM lake.current_events e) TO " + LakeLiteral(path) +
		" (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)"
}

// RewriteHeavyTimeLayout is an offline destructive fixture experiment, not a
// maintenance algorithm. Preserve every current_events column and public ID;
// native DELETE/INSERT intentionally assigns new internal DuckLake row IDs.
// Old historical snapshots and their objects are not explicitly expired here.
func (s *DuckLakeStore) RewriteHeavyTimeLayout(ctx context.Context, session *ProjectWriteSession, mode string) (result HeavyTimeLayoutResult, err error) {
	if mode == "" {
		mode = heavyTimeWeekly
	}
	result.Mode = mode
	if mode != heavyTimeWeekly && mode != heavyTimeTiered {
		return result, errors.New("invalid heavy time layout mode")
	}
	if mode == heavyTimeTiered {
		anchor, _ := time.Parse(time.DateOnly, heavyTimeAnchor)
		result.Cutoff = anchor.AddDate(0, 0, -heavyTimeRecentDays).Format(time.DateOnly)
	}
	result.Anchor, result.Sort = heavyTimeAnchor, "event,event_time"
	result.TargetFileRows, result.RowGroupRows = heavyTimeFileRows, heavyTimeRowGroupRows
	result.EngineMemoryMiB = s.Config.MemoryLimitMB
	started := time.Now()
	defer func() { result.ElapsedSeconds = time.Since(started).Seconds() }()
	result.Stage = "guard"
	remote := s.Config.S3
	if !s.Config.Hosted || remote == nil || s.Config.Encrypted || !regexp.MustCompile("^porcupine-loadtest-bench-[a-z0-9]{6,32}$").MatchString(remote.Bucket) || remote.Region != "gra" || remote.Endpoint != "https://s3.gra.io.cloud.ovh.net" || remote.Prefix != "fixture" {
		return result, errors.New("time layout requires unencrypted hosted benchmark")
	}
	err = s.runHostedMaintenanceBounded(ctx, session, 10*time.Minute, func(ctx context.Context, fence ProjectWriteFence, scope HostedProjectScope, open func() (*ProjectLake, error)) error {
		result.Stage = "baseline_inventory"
		var err error
		result.Before, err = s.InspectHeavyTimeLayout(ctx, scope, heavyTimeWeekly)
		if err != nil {
			return err
		}
		if result.Before.Rows != 2_055_000 {
			return errors.New("time layout requires original 2055000-row fixture")
		}
		switch mode {
		case heavyTimeWeekly:
			if result.Before.Files != 15 || result.Before.SpanningFiles == 0 {
				return errors.New("time layout requires original 15-file fixture")
			}
		case heavyTimeTiered:
			if result.Before.Files != 40 || result.Before.SpanningFiles != 0 || result.Before.MaxFileRows > heavyTimeFileRows {
				return errors.New("time layout requires weekly 40-file fixture")
			}
		}
		p, err := open()
		if err != nil {
			return err
		}
		dir, err := os.MkdirTemp(p.directory, "heavy-time-layout-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		result.Stage = "configure"
		stats := DuckLakeMaintenanceStats{}
		// The inherited native layout is already sorted by event,event_time.
		// Configuring row group size uses the same guarded metadata operation.
		if err := p.hostedMaintenanceStatement(ctx, session, fence, fmt.Sprintf("CALL ducklake_set_option('lake','parquet_row_group_size','%d',table_name=>'current_events')", heavyTimeRowGroupRows), true, &stats); err != nil {
			return err
		}

		result.Stage = "begin"
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var snapshot int64
		var retry int
		var engine, extension string
		if err := tx.QueryRowContext(ctx, `SELECT current_setting('ducklake_max_retry_count'),version(), settings.extension_version, head.id FROM ducklake_settings('lake') settings CROSS JOIN ducklake_current_snapshot('lake') head`).Scan(&retry, &engine, &extension, &snapshot); err != nil {
			return err
		}
		if retry != 0 || engine != "v2.0.0" || extension != "417a9117f5" {
			return errors.New("unexpected native engine contract")
		}
		state, err := readHostedStream(ctx, s.SharedCatalog, fence.Key)
		if err != nil {
			return err
		}
		if err := stageHostedDuckDBFence(ctx, tx, fence, state); err != nil {
			return err
		}

		result.Stage = "probe_local_copy"
		probe := LakeLiteral(filepath.Join(dir, "probe.parquet"))
		if _, err := tx.ExecContext(ctx, "COPY (SELECT 1 AS n) TO "+probe+" (FORMAT PARQUET)"); err != nil {
			return err
		}
		var probeValue int
		if err := tx.QueryRowContext(ctx, "SELECT n FROM read_parquet("+probe+")").Scan(&probeValue); err != nil {
			return err
		}
		if probeValue != 1 {
			return errors.New("local staging probe mismatch")
		}

		// Stage once with a single Parquet writer. Partitioned COPY keeps
		// multiple encoders/buffers alive at once; a serial sequence of
		// local time-range filters instead bounds each sorting operation.
		staged := filepath.Join(dir, "source.parquet")
		result.Stage = "stage_source"
		if _, err := tx.ExecContext(ctx, heavyTimeStageCopy(staged)); err != nil {
			return err
		}
		readSource := "read_parquet(" + LakeLiteral(staged) + ",hive_partitioning=false)"
		result.Stage = "digest_source"
		rows, err := tx.QueryContext(ctx, "SELECT "+heavyTimeDigestColumn+" FROM "+readSource)
		if err != nil {
			return err
		}
		var source heavyTimeDigest
		if err := source.scan(rows); err != nil {
			return err
		}
		result.Source = source.result()
		if result.Source.Rows != result.Before.Rows {
			return errors.New("staging source row count mismatch")
		}
		type period struct {
			path  string
			count int64
		}
		var sorted []period
		var stagedCount int64
		start, end := heavyTimePeriodBounds(result.Before.MinTime, mode)
		for !start.After(result.Before.MaxTime) {
			result.Stage = "sort_period"
			filter := " WHERE event_time >= TIMESTAMPTZ " + LakeLiteral(start.Format(time.RFC3339Nano)) +
				" AND event_time < TIMESTAMPTZ " + LakeLiteral(end.Format(time.RFC3339Nano))
			var count int64
			if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM "+readSource+filter).Scan(&count); err != nil {
				return err
			}
			if count > 0 {
				path := filepath.Join(dir, fmt.Sprintf("sorted-%d.parquet", len(sorted)))
				statement := "COPY (SELECT * EXCLUDE (" + heavyTimeDigestColumn + ") FROM " + readSource + filter +
					" ORDER BY event,event_time,id,uuid) TO " + LakeLiteral(path) +
					" (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)"
				if _, err := tx.ExecContext(ctx, statement); err != nil {
					return err
				}
				sorted = append(sorted, period{path, count})
				stagedCount += count
			}
			start, end = heavyTimePeriodBounds(end, mode)
		}
		if stagedCount != result.Source.Rows {
			return errors.New("period staging row count mismatch")
		}

		result.Stage = "replace_events"
		if _, err := tx.ExecContext(ctx, "DELETE FROM lake.current_events"); err != nil {
			return err
		}
		for _, p := range sorted {
			read := "read_parquet(" + LakeLiteral(p.path) + ",file_row_number=true,hive_partitioning=false)"
			for first := int64(0); first < p.count; first += heavyTimeFileRows {
				statement := "INSERT INTO lake.current_events SELECT * EXCLUDE (file_row_number) FROM " + read + " WHERE file_row_number>=? AND file_row_number<? ORDER BY event,event_time,id,uuid"
				if _, err := tx.ExecContext(ctx, statement, first, min(first+heavyTimeFileRows, p.count)); err != nil {
					return err
				}
				result.Inserts++
			}
		}
		result.Stage = "verify_rows"
		rows, err = tx.QueryContext(ctx, `SELECT sha256(to_json(e)) FROM lake.current_events e`)
		if err != nil {
			return err
		}
		var rewrite heavyTimeDigest
		if err := rewrite.scan(rows); err != nil {
			return err
		}
		result.Rewritten = rewrite.result()
		if result.Source != result.Rewritten {
			return errors.New("rewrite changed event content")
		}
		var after int64
		if err := tx.QueryRowContext(ctx, "SELECT id FROM ducklake_current_snapshot('lake')").Scan(&after); err != nil {
			return err
		}
		if after != snapshot {
			return errors.New("rewrite changed guarded snapshot")
		}
		result.Stage = "commit"
		if err := commitHostedDuckDB(tx); err != nil {
			return err
		}
		result.Committed = true
		s.refreshQueryOwnedAfterCommit(scope)
		result.Stage = "verify_layout"
		result.After, err = s.InspectHeavyTimeLayout(ctx, scope, mode)
		if err != nil {
			return err
		}
		if result.After.Rows != result.Before.Rows || result.After.SpanningFiles != 0 || result.After.MaxFileRows > heavyTimeFileRows || (mode == heavyTimeTiered && result.After.WeeklySpanningFiles == 0) {
			return errors.New("committed files are not exact bounded period layout")
		}
		result.Stage = "complete"
		return nil
	})
	return result, err
}
