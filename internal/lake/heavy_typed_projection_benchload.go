//go:build benchload

package lake

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/olup/porcupine/internal/nativequery"
	"golang.org/x/sync/errgroup"
)

const heavyTypedRawSQL = "SELECT date_trunc('day', event_time) AS day, json_extract_string(properties,'$.plan') AS plan, count(*) AS views FROM events WHERE event='page_viewed' GROUP BY 1,2 ORDER BY 1,2"
const heavyTypedSQL = "SELECT date_trunc('day', event_time) AS day, _pc_typed_plan AS plan, count(*) AS views FROM events WHERE event='page_viewed' GROUP BY 1,2 ORDER BY 1,2"
const heavyTypedDaySQL = "SELECT _pc_typed_day AS day, _pc_typed_plan AS plan, count(*) AS views FROM events WHERE event='page_viewed' GROUP BY 1,2 ORDER BY 1,2"
const heavyTypedPrefix = "_diagnostic_cache/typed-plan-v1/"
const heavyTypedDayPrefix = "_diagnostic_cache/typed-day-plan-v1/"

func heavyTypedObjectPrefix(mode string) string {
	switch mode {
	case "plan", "":
		return heavyTypedPrefix
	case "day-plan":
		return heavyTypedDayPrefix
	default:
		return ""
	}
}

func heavyTypedRequireUTC(ctx context.Context, conn *sql.Conn) error {
	var zone string
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('TimeZone')").Scan(&zone); err != nil {
		return err
	}
	if zone != "UTC" {
		return errors.New("typed day projection requires UTC")
	}
	return nil
}

// For a whole UTC day boundary B and any microsecond timestamp T,
// date_trunc('day', T) >= B iff T >= B (and likewise for < B).
// Keep the original timestamp filter for windows with either partial day.
func heavyTypedEventCTE(mode string, window *QueryTimeRange) string {
	prefix := eventQueryCTE("_pc_events_core", window)
	if mode == "day-plan" && window != nil &&
		window.From.Equal(window.From.UTC().Truncate(24*time.Hour)) &&
		window.To.Equal(window.To.UTC().Truncate(24*time.Hour)) {
		prefix = strings.ReplaceAll(prefix, "event_time", "_pc_typed_day")
	}
	return strings.ReplaceAll(prefix, "FROM main.", "FROM temp.main.")
}

// This manifest is a protected, offline diagnostic receipt, not DuckLake
// metadata. It is scoped to one immutable authoritative catalog head.
type HeavyTypedManifest struct {
	Scope                                              HostedProjectScope
	Snapshot, SchemaVersion, NextCatalogID, NextFileID int64
	SnapshotTime                                       time.Time
	Settings                                           string
	Token                                              string
	Period, Mode                                       string
	SourceRows                                         int64
	Files                                              []HeavyTypedFile
}

type HeavyTypedFile struct {
	Path, ETag       string
	Rows, Bytes      int64
	MinTime, MaxTime time.Time
}

type HeavyTypedBuildResult struct {
	Period         string  `json:"period"`
	Mode           string  `json:"mode"`
	Rows           int64   `json:"page_rows"`
	Files          int     `json:"files"`
	Bytes          int64   `json:"bytes"`
	Stage          string  `json:"stage"`
	ElapsedSeconds float64 `json:"elapsed_seconds"`
}

func heavyTypedCheckHead(ctx context.Context, s *DuckLakeStore, m HeavyTypedManifest) error {
	head, err := s.lookupHostedQueryHead(ctx, m.Scope.Key.ProjectID)
	if err != nil {
		return err
	}
	expected := hostedQueryHead{scope: m.Scope, snapshot: m.Snapshot, settings: m.Settings,
		witness: directSnapshot{id: m.Snapshot, schemaVersion: m.SchemaVersion, nextCatalogID: m.NextCatalogID, nextFileID: m.NextFileID, time: m.SnapshotTime}}
	if !sameQueryOwnedHead(head, expected) {
		return errors.New("diagnostic projection head changed")
	}
	return nil
}

func heavyTypedGuard(s *DuckLakeStore) error {
	remote := s.Config.S3
	if !s.Config.Hosted || s.Config.Encrypted || remote == nil || s.queryOwned == nil ||
		remote.Region != "gra" || remote.Endpoint != "https://s3.gra.io.cloud.ovh.net" || remote.Prefix != "fixture" ||
		!regexp.MustCompile("^porcupine-loadtest-bench-[a-z0-9]{6,32}$").MatchString(remote.Bucket) {
		return errors.New("diagnostic projection requires designated benchmark")
	}
	return nil
}

func heavyTypedCountSource(m *queryOwnedManifest) (int64, error) {
	var rows int64
	for _, f := range m.files {
		if f.table != "current_events" {
			continue
		}
		if len(f.deletes) != 0 || f.rows <= 0 || f.minTime.Before(yearSeedEnd.AddDate(0, 0, -365)) || !f.maxTime.Before(yearSeedEnd) || f.minTime.IsZero() || f.maxTime.IsZero() {
			return 0, errors.New("unexpected authoritative year fixture")
		}
		rows += f.rows
	}
	if rows != yearSeedMaxRows {
		return 0, errors.New("diagnostic requires exactly 100M authoritative rows")
	}
	return rows, nil
}

func (r *HostedReader) BuildHeavyTypedProjection(ctx context.Context, project, period, mode string) (m HeavyTypedManifest, result HeavyTypedBuildResult, err error) {
	start := time.Now()
	defer func() { result.ElapsedSeconds = time.Since(start).Seconds() }()
	result.Period, result.Mode, result.Stage = period, mode, "guard"
	if mode == "" || heavyTypedObjectPrefix(mode) == "" {
		return m, result, errors.New("invalid projection mode")
	}
	if period != heavyTimeWeekly && period != heavyTimeTiered {
		return m, result, errors.New("invalid projection period")
	}
	if err = heavyTypedGuard(r.store); err != nil {
		return m, result, err
	}
	result.Stage = "lease"
	p, release, err := r.leaseInteractive(ctx, project)
	if err != nil {
		return m, result, err
	}
	defer release()
	if p.manifest == nil {
		return m, result, errors.New("owned manifest required")
	}
	head := p.manifest.head
	m = HeavyTypedManifest{Scope: head.scope, Snapshot: head.snapshot, SchemaVersion: head.witness.schemaVersion, NextCatalogID: head.witness.nextCatalogID, NextFileID: head.witness.nextFileID, SnapshotTime: head.witness.time, Settings: head.settings, Token: rand.Text(), Period: period, Mode: mode}
	m.SourceRows, err = heavyTypedCountSource(p.manifest)
	if err != nil {
		return m, result, err
	}
	if err = heavyTypedCheckHead(ctx, r.store, m); err != nil {
		return m, result, err
	}
	dir, err := os.MkdirTemp(p.directory, "typed-projection-")
	if err != nil {
		return m, result, err
	}
	defer os.RemoveAll(dir)
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return m, result, err
	}
	defer conn.Close()
	if m.Mode == "day-plan" {
		if err := heavyTypedRequireUTC(ctx, conn); err != nil {
			return m, result, err
		}
	}
	event := "page_viewed"
	for begin := yearSeedEnd.AddDate(0, 0, -365); begin.Before(yearSeedEnd); {
		_, end := heavyTimePeriodBounds(begin, period)
		end = minTime(end, yearSeedEnd)
		window := &QueryTimeRange{From: begin, To: end}
		result.Stage = "stage_period"
		file, err := r.buildHeavyTypedPeriod(ctx, p, conn, m, window, event, dir)
		if err != nil {
			return m, result, err
		}
		m.Files = append(m.Files, file)
		result.Rows += file.Rows
		result.Bytes += file.Bytes
		result.Files++
		begin = end
	}
	result.Stage = "head_verify"
	if err = heavyTypedCheckHead(ctx, r.store, m); err != nil {
		return m, result, err
	}
	result.Stage = "complete"
	return m, result, nil
}

func (r *HostedReader) buildHeavyTypedPeriod(ctx context.Context, p analyticalProject, conn *sql.Conn, m HeavyTypedManifest, window *QueryTimeRange, event, dir string) (file HeavyTypedFile, err error) {
	unbind, err := p.bindQueryOwnedViewsForEvent(ctx, conn, window, &event, false, false)
	if err != nil {
		return file, err
	}
	defer unbind()
	filter := " WHERE event='page_viewed' AND project_id=" + LakeLiteral(m.Scope.Key.ProjectID) + " AND " + eventTimeBound(window.From, true) + " AND " + eventTimeBound(window.To, false)
	source := " FROM " + queryOwnedEventsTable + filter
	var expected int64
	if err := conn.QueryRowContext(ctx, "SELECT count(*)"+source).Scan(&expected); err != nil {
		return file, err
	}
	if expected <= 0 {
		return file, errors.New("empty benchmark projection period")
	}
	local := filepath.Join(dir, "period.parquet")
	defer os.Remove(local)
	projection := "SELECT project_id,event,event_time,identity_snapshot,json_extract_string(properties,'$.plan') AS _pc_typed_plan"
	order := " ORDER BY event_time"
	if m.Mode == "day-plan" {
		projection += ",date_trunc('day',event_time) AS _pc_typed_day"
		order = " ORDER BY _pc_typed_day,_pc_typed_plan,event_time"
	}
	selectSQL := projection + source + order
	if _, err := conn.ExecContext(ctx, "COPY ("+selectSQL+") TO "+LakeLiteral(local)+" (FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE 8192)"); err != nil {
		return file, err
	}
	if err = os.Chmod(local, 0600); err != nil {
		return file, err
	}
	read := "read_parquet(" + LakeLiteral(local) + ",hive_partitioning=false)"
	if err := conn.QueryRowContext(ctx, "SELECT count(*),min(event_time),max(event_time) FROM "+read).Scan(&file.Rows, &file.MinTime, &file.MaxTime); err != nil {
		return file, err
	}
	if file.Rows != expected || file.MinTime.Before(window.From) || !file.MaxTime.Before(window.To) {
		return file, errors.New("typed projection row count or time bounds mismatch")
	}
	if m.Mode == "day-plan" {
		var mismatches int64
		if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM "+read+" WHERE _pc_typed_day IS DISTINCT FROM date_trunc('day',event_time)").Scan(&mismatches); err != nil {
			return file, err
		}
		if mismatches != 0 {
			return file, errors.New("typed day projection differs from UTC date_trunc")
		}
	}
	f, err := os.Open(local)
	if err != nil {
		return file, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return file, err
	}
	file.Bytes = info.Size()
	file.Path = heavyTypedObjectPrefix(m.Mode) + m.Token + "/" + window.From.Format(time.DateOnly) + ".parquet"
	remote := r.store.Remote
	key := remote.ProjectPrefix(m.Scope.Key.ProjectID) + file.Path
	put, err := remote.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(remote.Config.Bucket), Key: aws.String(key), Body: f, ContentLength: aws.Int64(file.Bytes), IfNoneMatch: aws.String("*")})
	if err != nil {
		return file, err
	}
	file.ETag = aws.ToString(put.ETag)
	if file.ETag == "" {
		return file, errors.New("typed upload missing object ETag")
	}
	return file, nil
}

// Validate protected receipt and immutable object identities outside timed runs.
func (r *HostedReader) ValidateHeavyTypedProjection(ctx context.Context, project string, m HeavyTypedManifest) error {
	if err := heavyTypedGuard(r.store); err != nil {
		return err
	}
	if m.Scope.Key.ProjectID != project || m.Scope.Key.SourceID != r.store.Config.SharedSourceID || m.Scope.CatalogID != SharedNativeCatalogID(m.Scope.Key.SourceID, project) || m.Scope.StreamID == "" || m.SourceRows != yearSeedMaxRows || len(m.Token) != 26 || len(m.Files) < 12 || len(m.Files) > 65 || (m.Period != heavyTimeWeekly && m.Period != heavyTimeTiered) || heavyTypedObjectPrefix(m.Mode) == "" {
		return errors.New("invalid diagnostic projection manifest")
	}
	for _, ch := range m.Token {
		if (ch < 'A' || ch > 'Z') && (ch < '2' || ch > '7') {
			return errors.New("invalid diagnostic token")
		}
	}
	if err := heavyTypedCheckHead(ctx, r.store, m); err != nil {
		return err
	}
	begin := yearSeedEnd.AddDate(0, 0, -365)
	for _, f := range m.Files {
		if !begin.Before(yearSeedEnd) {
			return errors.New("extra diagnostic period")
		}
		_, end := heavyTimePeriodBounds(begin, m.Period)
		end = minTime(end, yearSeedEnd)
		if f.Path != heavyTypedObjectPrefix(m.Mode)+m.Token+"/"+begin.Format(time.DateOnly)+".parquet" || f.ETag == "" || f.Rows <= 0 || f.Bytes <= 0 || f.MinTime.Before(begin) || !f.MaxTime.Before(end) || f.MaxTime.Before(f.MinTime) {
			return errors.New("invalid diagnostic object")
		}
		begin = end
	}
	if !begin.Equal(yearSeedEnd) {
		return errors.New("missing diagnostic period")
	}
	g, work := errgroup.WithContext(ctx)
	g.SetLimit(8)
	for _, f := range m.Files {
		g.Go(func() error {
			remote := r.store.Remote
			h, err := remote.client.HeadObject(work, &s3.HeadObjectInput{Bucket: aws.String(remote.Config.Bucket), Key: aws.String(remote.ProjectPrefix(project) + f.Path)})
			if err != nil {
				return err
			}
			if aws.ToString(h.ETag) != f.ETag || aws.ToInt64(h.ContentLength) != f.Bytes {
				return errors.New("diagnostic object changed")
			}
			return nil
		})
	}
	return g.Wait()
}

func (r *HostedReader) bindHeavyTypedProjection(ctx context.Context, p analyticalProject, conn *sql.Conn, m HeavyTypedManifest, window *QueryTimeRange) (int, int64, func(), error) {
	HostedQueryPhase(ctx, "query_owned_bind", p.engineID)
	s := r.store
	var objects []queryOwnedObject
	var bytes int64
	for _, f := range m.Files {
		if window != nil && (f.MaxTime.Before(window.From.Truncate(time.Microsecond)) || f.MinTime.After(window.To)) {
			continue
		}
		objects = append(objects, queryOwnedObject{path: f.Path, size: f.Bytes})
		bytes += f.Bytes
	}
	var paths map[string]string
	var release func()
	useRanges := queryOwnedUseRanges(objects, s.queryParquet.maxBytes)
	if !useRanges {
		g, work := errgroup.WithContext(ctx)
		g.SetLimit(8)
		files := make([]*hostedQueryParquetFile, len(objects))
		for i, obj := range objects {
			g.Go(func() error { f, e := s.queryParquet.pinQueryOwnedFile(work, m.Scope, obj); files[i] = f; return e })
		}
		if e := g.Wait(); e != nil {
			s.queryParquet.unpinQueryOwnedFiles(files)
			if ctx.Err() != nil {
				return 0, 0, nil, ctx.Err()
			}
			useRanges = true
		} else {
			paths = make(map[string]string, len(files))
			for i, f := range files {
				paths[objects[i].path] = f.path
			}
			release = func() { s.queryParquet.unpinQueryOwnedFiles(files) }
		}
	}
	if useRanges {
		HostedQueryPhase(ctx, "query_owned_range", p.engineID)
		var err error
		paths, release, err = s.queryParquet.bindOwnedRanges(p.query.ownedDataPath, m.Scope, objects)
		if err != nil {
			return 0, 0, nil, err
		}
	}
	var read string
	if len(paths) == 0 {
		read = "(SELECT NULL::VARCHAR AS project_id,NULL::VARCHAR AS event,NULL::TIMESTAMPTZ AS event_time,NULL::VARCHAR AS identity_snapshot,NULL::VARCHAR AS _pc_typed_plan"
		if m.Mode == "day-plan" {
			read += ",NULL::TIMESTAMPTZ AS _pc_typed_day"
		}
		read += " WHERE false)"
	} else {
		var literals []string
		for _, k := range slices.Sorted(maps.Keys(paths)) {
			literals = append(literals, LakeLiteral(paths[k]))
		}
		read = "read_parquet([" + strings.Join(literals, ",") + "],hive_partitioning=false)"
	}
	columns := "event,event_time,_pc_typed_plan"
	if m.Mode == "day-plan" {
		columns += ",_pc_typed_day"
	}
	_, err := conn.ExecContext(ctx, "CREATE TEMP VIEW _pc_events_core AS SELECT "+columns+" FROM "+read+" WHERE project_id="+LakeLiteral(m.Scope.Key.ProjectID)+" AND identity_snapshot=''")
	if err != nil {
		release()
		return 0, 0, nil, err
	}
	cleanup := func() {
		defer release()
		dropCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = conn.ExecContext(dropCtx, "DROP VIEW IF EXISTS temp.main._pc_events_core")
	}
	return len(objects), bytes, cleanup, nil
}

// Profile runs only the fixed trend query, with the same policy and result
// wrapper as the native raw-profile harness. In verify mode don't enable the
// profiler: actual raw and typed results must be returned for comparison.
func (r *HostedReader) HeavyTypedProjectionProfile(ctx context.Context, project string, m HeavyTypedManifest, limits QueryExecutionLimits, typed, verify bool) (result HeavyQueryProfileResult, err error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()
	if limits.TimeRange != nil && (limits.TimeRange.From.Nanosecond()%1000 != 0 || limits.TimeRange.To.Nanosecond()%1000 != 0) {
		return result, errors.New("diagnostic projection requires microsecond-aligned time bounds")
	}
	cache := r.store.queryParquet
	downloaded, bypassed := cache.downloadBytes.Load(), cache.bypassedBytes.Load()
	phase := "head_verify"
	defer func() {
		result.DownloadedBytes = cache.downloadBytes.Load() - downloaded
		result.BypassedBytes = cache.bypassedBytes.Load() - bypassed
		cache.mu.Lock()
		result.CacheBytes = cache.usedBytes
		cache.mu.Unlock()
		result.Elapsed = time.Since(start).Seconds()
		if err != nil {
			result.Failure = phase + ":" + heavyProfileError(ctx, err)
			err = errors.New(result.Failure)
		}
	}()
	stamp := func(name string) {
		phase = name
		result.Phases = append(result.Phases, HeavyQueryPhase{Name: name, Seconds: time.Since(start).Seconds()})
	}
	ctx = WithHostedQueryTrace(ctx, func(name string, _ uint64) {
		result.Phases = append(result.Phases, HeavyQueryPhase{Name: name, Seconds: time.Since(start).Seconds()})
	})
	if err = heavyTypedCheckHead(ctx, r.store, m); err != nil {
		return result, err
	}
	stamp("lease")
	p, release, err := r.leaseInteractive(ctx, project)
	if err != nil {
		return result, err
	}
	defer release()
	if p.manifest == nil || p.manifest.head.scope != m.Scope || p.manifest.head.snapshot != m.Snapshot {
		return result, errors.New("owned manifest unavailable")
	}
	if _, err := heavyTypedCountSource(p.manifest); err != nil {
		return result, err
	}
	result.Owned = true
	stamp("prepare_sql")
	raw := heavyTypedRawSQL
	mode := ""
	if typed {
		mode = m.Mode
		raw = heavyTypedSQL
		if mode == "day-plan" {
			raw = heavyTypedDaySQL
		}
	}
	canonical, args, statement, err := nativequery.PrepareQuery(ctx, p.DB, raw, nil)
	if err != nil || !statement.UsesEvents() || statement.NeedsPerson() {
		return result, errors.New("invalid fixed query")
	}
	prefix := heavyTypedEventCTE(mode, limits.TimeRange)
	stamp("native_connection")
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return result, err
	}
	defer conn.Close()
	if m.Mode == "day-plan" {
		if err := heavyTypedRequireUTC(ctx, conn); err != nil {
			return result, err
		}
	}
	stamp("bind_views")
	var unbind func()
	if typed {
		for _, f := range m.Files {
			result.ManifestFiles++
			result.ManifestBytes += f.Bytes
		}
		result.SelectedEventFiles, result.SelectedEventBytes, unbind, err = r.bindHeavyTypedProjection(ctx, p, conn, m, limits.TimeRange)
	} else {
		for _, f := range p.manifest.files {
			result.ManifestFiles++
			result.ManifestBytes += f.size
			if f.table == "current_events" && f.overlaps(limits.TimeRange) && f.matchesEvent(statement.RequiredEvent()) {
				result.SelectedEventFiles++
				result.SelectedEventBytes += f.size
			}
		}
		unbind, err = p.bindQueryOwnedViewsForEvent(ctx, conn, limits.TimeRange, statement.RequiredEvent(), false, true)
	}
	if err != nil {
		return result, err
	}
	defer unbind()
	stamp("bind_result_columns")
	columns, types, err := duckLakeResultColumns(ctx, conn, prefix, canonical, args)
	if err != nil {
		return result, err
	}
	if m.Mode == "day-plan" && (len(types) != 3 ||
		columns[0].Name != "day" || types[0].InternalType() != duckdb.TYPE_TIMESTAMP_TZ ||
		columns[1].Name != "plan" || types[1].InternalType() != duckdb.TYPE_VARCHAR ||
		columns[2].Name != "views" || types[2].InternalType() != duckdb.TYPE_BIGINT) {
		return result, errors.New("unexpected trend result schema")
	}
	wrapped := prefix + "SELECT CAST(to_json(_pc_result) AS VARCHAR) FROM (" + canonical + ") AS _pc_result LIMIT " + strconv.Itoa(limits.MaxRows+1)
	if !verify {
		stamp("enable_profiler")
		if _, err := conn.ExecContext(ctx, "SET enable_profiling='no_output'"); err != nil {
			result.ProfileMode = "explain_analyze"
			stamp("native_explain_analyze")
			var label, raw string
			if err := conn.QueryRowContext(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+wrapped, args...).Scan(&label, &raw); err != nil {
				return result, err
			}
			stamp("collect_profile")
			if info, e := duckdb.GetProfilingInfo(conn); e == nil {
				node := heavyProfileDriverNode(info)
				result.DriverProfile = &node
			}
			node, e := heavyProfileJSON(raw)
			if e != nil {
				return result, e
			}
			result.Profile = &node
			stamp("profile_complete")
			return result, nil
		}
		result.ProfileMode = "actual_query"
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			_, _ = conn.ExecContext(cleanup, "PRAGMA disable_profiling")
		}()
	} else {
		result.ProfileMode = "verification"
	}
	stamp("native_execute")
	rows, err := conn.QueryContext(ctx, wrapped, args...)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	stamp("native_result_read")
	data := []map[string]json.RawMessage{}
	meta, _ := json.Marshal(columns)
	bytes := len(meta) + 256
	for rows.Next() {
		var raw string
		if err = rows.Scan(&raw); err != nil {
			return result, err
		}
		if len(data) >= limits.MaxRows || len(raw) > limits.MaxResultBytes-bytes {
			return result, errors.New("result limit")
		}
		fields, err := exportJSONObject([]byte(raw))
		if err != nil {
			return result, err
		}
		row := make(map[string]json.RawMessage, len(columns))
		for i, c := range columns {
			value, ok := fields[c.Name]
			if !ok {
				return result, errors.New("invalid result")
			}
			row[c.Name], err = duckLakeResultValue(value, types[i], 0)
			if err != nil {
				return result, err
			}
		}
		encoded, _ := json.Marshal(row)
		bytes += len(encoded) + 1
		if bytes > limits.MaxResultBytes {
			return result, errors.New("result limit")
		}
		data = append(data, row)
	}
	if err = rows.Err(); err != nil {
		return result, err
	}
	if err = rows.Close(); err != nil {
		return result, err
	}
	result.Rows = len(data)
	encoded, err := json.Marshal(data)
	if err != nil {
		return result, err
	}
	digest := sha256.Sum256(encoded)
	result.Hash = hex.EncodeToString(digest[:])
	if !verify {
		stamp("collect_profile")
		info, err := duckdb.GetProfilingInfo(conn)
		if err != nil {
			return result, err
		}
		node := heavyProfileDriverNode(info)
		result.Profile = &node
	}
	stamp("profile_complete")
	return result, nil
}
