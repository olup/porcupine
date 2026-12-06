package query

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/nativequery"
	"github.com/olup/porcupine/internal/usage"
)

// ConfigureHostedResults installs the optional, worker-local result coordinator
// during hosted runtime construction, before accepting requests.
func (r *Runtime) ConfigureHostedResults(config HostedResultConfig) {
	if !config.Coalesce && config.MaxBytes <= 0 {
		r.results = nil
		return
	}
	keys := config.MaxKeys
	if !config.Coalesce {
		keys = 0
	}
	r.metrics.initializeHostedResultCacheMetrics()
	r.results = newHostedResultCache(config.MaxEntries, config.MaxBytes, config.MaxResultBytes, keys, config.MaxWaiters, r.metrics.ObserveHostedResultCache)
}

type pinnedReader interface {
	PinQuery(context.Context, string) (*lake.PinnedQuery, error)
}

// resultSignature binds results to normalized statement text, scalar bindings,
// current authenticated scope and effective execution limits. JSON orders map
// keys; no SQL literal, identifier or parameter value is rewritten. Equivalent
// time ranges in different time zones have the same key.
func resultSignature(authority hostedAuthority, limits InteractiveQueryConfig, sql string, params map[string]string, timeRange *lake.QueryTimeRange) ([32]byte, bool) {
	if !utf8.ValidString(sql) || strings.ContainsRune(sql, '\x00') || len(sql) == 0 || len(sql) > nativequery.MaxSQLBytes || len(params) > nativequery.MaxParameterCount || !nativequery.ValidParameterEntries(params) {
		return [32]byte{}, false
	}
	for _, value := range params {
		if !utf8.ValidString(value) {
			return [32]byte{}, false
		}
	}
	// The raw limits and bytes are checked before removing ASCII outer whitespace.
	sql = strings.Trim(sql, " \t\r\n")
	if len(params) == 0 {
		params = nil
	}
	if timeRange != nil {
		timeRange = &lake.QueryTimeRange{From: timeRange.From.UTC(), To: timeRange.To.UTC()}
	}
	encoded, err := json.Marshal(struct {
		Tenant, Incarnation, Scope string
		Limits                     InteractiveQueryConfig
		SQL                        string
		Parameters                 map[string]string
		TimeRange                  *lake.QueryTimeRange
	}{authority.tenant, authority.incarnation, authority.scope, limits, sql, params, timeRange})
	if err != nil {
		return [32]byte{}, false
	}
	return sha256.Sum256(encoded), true
}

func (r *Runtime) checkSharedAuthority(ctx context.Context, authority hostedAuthority) (InteractiveQueryConfig, error) {
	if err := ctx.Err(); err != nil {
		return InteractiveQueryConfig{}, lake.DuckLakeQueryError(ctx, err)
	}
	if err := r.keeper.allow(authority.project); err != nil {
		return InteractiveQueryConfig{}, err
	}
	current, err := authority.check(ctx)
	if err != nil {
		return InteractiveQueryConfig{}, err
	}
	if err := ctx.Err(); err != nil {
		return InteractiveQueryConfig{}, lake.DuckLakeQueryError(ctx, err)
	}
	if err := r.keeper.allow(authority.project); err != nil {
		return InteractiveQueryConfig{}, err
	}
	return r.limits.Effective(current), nil
}

func (r *Runtime) sharedSQL(ctx context.Context, reader Reader, project, sql string, params map[string]string, timeRange *lake.QueryTimeRange) (handled bool, result lake.AnalyticsResult, bounds ResponseBounds, err error) {
	authority, authorized := r.authority(ctx, project)
	pinner, supported := reader.(pinnedReader)
	if r.results == nil {
		return false, result, bounds, nil
	}
	if !authorized || authority.scope == "" || !supported || !lake.CacheableQueryText(sql, params) {
		r.metrics.ObserveHostedResultCache("bypass")
		return false, result, bounds, nil
	}
	limits, err := r.checkSharedAuthority(ctx, authority)
	if err != nil {
		return true, result, bounds, err
	}
	// A flight may have many independently owned result copies. Keep elevated
	// per-tenant result ceilings on the ordinary capacity-limited path.
	if limits.MaxResultBytes > lake.AnalyticsMaxBytes {
		r.metrics.ObserveHostedResultCache("bypass")
		return false, result, bounds, nil
	}
	signature, valid := resultSignature(authority, limits, sql, params, timeRange)
	if !valid {
		r.metrics.ObserveHostedResultCache("bypass")
		return false, result, bounds, nil
	}
	// Pin the published snapshot before entering the worker admission queue.
	// Unsupported reads and an unavailable pin follow the ordinary read path.
	wait, cancel := context.WithTimeout(ctx, limits.timeout())
	defer cancel()
	pin, err := pinner.PinQuery(wait, project)
	if err != nil {
		return true, result, bounds, err
	}
	if pin == nil {
		r.metrics.ObserveHostedResultCache("bypass")
		return false, result, bounds, nil
	}
	current, err := r.checkSharedAuthority(wait, authority)
	if err != nil {
		return true, result, bounds, err
	}
	if current != limits {
		return true, result, bounds, apierr.New(503, "query limits changed during admission")
	}
	// The detached flight can outlive its first caller. Retain immutable input
	// values and do not reuse the first caller's mutable phase timing trace.
	params = maps.Clone(params)
	if timeRange != nil {
		copy := *timeRange
		timeRange = &copy
	}
	phase := activeQueryPhases(ctx)
	var recorded *usage.Execution
	defer func() {
		if recorded != nil {
			recorded.Finish()
		}
	}()
	admit := func() error {
		phase.enter(phaseUsageAdmission)
		if r.recorder != nil {
			record, err := r.recorder.StartExecution(wait, authority.tenant, project, opSQL.name())
			if err != nil {
				return apierr.New(503, "usage admission unavailable; query was not executed")
			}
			record.Begin()
			recorded = record
		}
		phase.enter(phaseRead)
		return nil
	}
	key := resultKey{project: project, snapshot: pin.Key(), signature: signature}
	execution := limits.executionLimits()
	execution.TimeRange = timeRange
	result, err = r.results.Do(wait, key, pin.Current, admit, func(shared context.Context) (result lake.AnalyticsResult, err error) {
		var nativePhases *phaseTiming
		if r.metrics.Registry != nil {
			nativePhases = newPhaseTiming(phaseOperationSharedSQL, phaseAdmission, time.Now())
			defer func() { nativePhases.finish(&r.metrics, time.Now()) }()
		}
		shared = context.WithValue(shared, activePhasesKey{}, nativePhases)
		_, err = r.runExecution(shared, project, opSQL, false, func(native context.Context, granted InteractiveQueryConfig) error {
			if granted != limits || !pin.Current() {
				return errResultStale
			}
			execution := execution
			execution.PartialCacheScope = r.partialCacheScope(native, project)
			result, err = pin.Query(native, sql, params, execution)
			return err
		})
		return result, err
	})
	// A stale publication never authorizes reuse. Fall back to the ordinary
	// bounded read once, preserving the same per-request usage record.
	if err == nil || errors.Is(err, errResultStale) || errors.Is(err, lake.ErrPinnedQueryStale) || errors.Is(err, errResultBypass) {
		current, checkErr := r.checkSharedAuthority(wait, authority)
		if checkErr != nil {
			return true, lake.AnalyticsResult{}, bounds, checkErr
		}
		if current != limits {
			return true, lake.AnalyticsResult{}, bounds, apierr.New(503, "query limits changed during admission")
		}
		if err != nil || !pin.Current() {
			result, err = lake.AnalyticsResult{}, nil
			_, err = r.runExecution(wait, project, opSQL, recorded == nil, func(native context.Context, granted InteractiveQueryConfig) error {
				if granted != limits {
					return apierr.New(503, "query limits changed during admission")
				}
				execution := execution
				execution.PartialCacheScope = r.partialCacheScope(native, project)
				result, err = reader.Query(native, project, sql, params, execution)
				return err
			})
			if err == nil {
				current, err = r.checkSharedAuthority(wait, authority)
				if err == nil && current != limits {
					err = apierr.New(503, "query limits changed during admission")
				}
			}
		}
	}
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			err = lake.DuckLakeQueryError(wait, err)
		}
		return true, lake.AnalyticsResult{}, bounds, err
	}
	if err := wait.Err(); err != nil {
		return true, lake.AnalyticsResult{}, bounds, lake.DuckLakeQueryError(wait, err)
	}
	phase.enter(phaseRelease)
	deadline, _ := wait.Deadline()
	return true, result, ResponseBounds{Deadline: deadline, MaxBytes: limits.MaxResultBytes}, nil
}
