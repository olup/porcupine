package lake

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/olup/porcupine/internal/apierr"
)

var ErrPinnedQueryStale = errors.New("pinned query snapshot no longer current")

// PinnedQuery identifies one published immutable manifest. It retains no
// engine lease or Parquet files until Query runs.
type PinnedQuery struct {
	reader     *HostedReader
	manifest   *queryOwnedManifest
	project    string
	generation uint64
}

// Clock-sensitive functions in the allowed SQL policy are conservatively
// excluded. Quoted identifiers and strings are not stripped: unnecessarily
// bypassing the cache is preferable to missing a clock dependency.
var queryCacheClockTerms = regexp.MustCompile(`(?i)\b(now|today|tomorrow|yesterday|age|current_date|current_timestamp|current_time|localtime|localtimestamp|sample|tablesample|random|uuidv4|uuidv7)\b`)

// CacheableQueryText does not authorize SQL. It only identifies requests that
// may share an answer on an immutable manifest. The ordinary SQL policy still
// validates every execution on a miss. Avoid wall-clock-dependent functions
// and possible relative date literals. DuckDB's DATE/TIMESTAMP casts do not
// recognize relative strings, so ordinary time buckets and casts are eligible.
func CacheableQueryText(raw string, parameters map[string]string) bool {
	if len(raw) == 0 || len(raw) > MaxSQLBytes || !utf8.ValidString(raw) ||
		strings.ContainsAny(raw, "\x00\\") || queryCacheClockTerms.MatchString(raw) {
		return false
	}
	for _, value := range parameters {
		if queryCacheClockTerms.MatchString(value) {
			return false
		}
	}
	return true
}

// PinQuery resolves the query-owned manifest without acquiring a query engine.
// A nil pin means the ordinary query path should be used (for example a
// project whose catalog layout is unsupported).
func (r *HostedReader) PinQuery(ctx context.Context, project string) (*PinnedQuery, error) {
	cache := r.store.queryOwned
	if cache == nil {
		return nil, nil
	}
	manifest, err := r.store.awaitQueryOwnedManifest(ctx, project)
	if err != nil {
		if ctx.Err() != nil {
			return nil, duckLakeProjectError(ctx, ctx.Err())
		}
		switch {
		case errors.Is(err, errQueryOwnedUnsupported), errors.Is(err, errQueryOwnedCapacity), errors.Is(err, ErrHostedProjectNotReady):
			return nil, nil
		default:
			HostedQueryPhase(ctx, "query_owned_metadata_unavailable", 0)
			return nil, duckLakeProjectError(ctx, err)
		}
	}
	if manifest == nil {
		return nil, nil
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	entry := cache.projects[project]
	if cache.ctx.Err() != nil || !cache.fresh(entry) || entry.manifest != manifest || entry.err != nil {
		return nil, nil
	}
	return &PinnedQuery{reader: r, manifest: manifest, project: project, generation: entry.generation}, nil
}

// Key is unique to this process and publication, including across catalogs
// and stores. It does not retain the manifest in a result-cache key.
func (p *PinnedQuery) Key() uint64 { return p.generation }

// Current checks the local metadata under the same lock used to publish or
// invalidate manifests. It performs no catalog or engine I/O.
func (p *PinnedQuery) Current() bool {
	cache := p.reader.store.queryOwned
	cache.mu.Lock()
	defer cache.mu.Unlock()
	entry := cache.projects[p.project]
	return cache.ctx.Err() == nil && cache.fresh(entry) && entry.err == nil &&
		entry.generation == p.generation && entry.manifest == p.manifest
}

// Query executes exactly this manifest, never fetching a replacement. A pin
// that has become stale before its engine lease is established must be
// resolved again by the caller.
func (p *PinnedQuery) Query(ctx context.Context, rawSQL string, parameters map[string]string, limits QueryExecutionLimits) (AnalyticsResult, error) {
	if limits.EventSelection != nil {
		return AnalyticsResult{}, apierr.New(500, "invalid pinned query execution limits")
	}
	var stale bool
	lease := func(ctx context.Context, _ string) (analyticalProject, func(), error) {
		if !p.Current() {
			stale = ctx.Err() == nil
			return analyticalProject{}, nil, ErrPinnedQueryStale
		}
		project, release, err := p.reader.leaseQueryOwnedManifest(ctx, p.manifest)
		if !p.Current() {
			if release != nil {
				release()
			}
			stale = ctx.Err() == nil
			return analyticalProject{}, nil, ErrPinnedQueryStale
		}
		return project, release, err
	}
	result, err := queryProject(ctx, lease, p.project, rawSQL, parameters, limits)
	if stale && ctx.Err() == nil {
		return AnalyticsResult{}, ErrPinnedQueryStale
	}
	return result, err
}
