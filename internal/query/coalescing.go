package query

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/nativequery"
)

// CredentialScope identifies a credential and its independently authorized grant.
type CredentialScope [sha256.Size]byte

type snapshotSQLReader interface {
	CurrentInteractiveSnapshot(context.Context, string) (lake.InteractiveSnapshot, error)
	QueryWithInteractiveSnapshot(context.Context, string, string, map[string]string, lake.QueryExecutionLimits) (lake.InteractiveSnapshotRead, error)
}

const (
	maxCoalescedWaiters    = 32
	maxCoalescingProbes    = 8
	coalescingProbeTimeout = 250 * time.Millisecond
)

// The native SQL policy checks the full parsed statement before publishing a
// shareable snapshot. This prefix keeps unrelated statements on the regular path.
var coalescingCandidate = regexp.MustCompile(`(?i)^SELECT[ \t\r\n]+(?:count|count_star|count_if|bool_and|bool_or)[ \t\r\n]*\(`)

type sqlReadKey struct {
	scope        CredentialScope
	project, sql string
	parameters   [sha256.Size]byte
	from, to     time.Time
}

func coalescingKey(scope CredentialScope, project, raw string, params map[string]string, window *lake.QueryTimeRange) (sqlReadKey, bool) {
	if scope == (CredentialScope{}) || len(raw) > nativequery.MaxSQLBytes || !utf8.ValidString(raw) || strings.ContainsRune(raw, 0) {
		return sqlReadKey{}, false
	}
	const space = " \t\r\n"
	statement := strings.Trim(strings.TrimSuffix(strings.Trim(raw, space), ";"), space)
	if !coalescingCandidate.MatchString(statement) || len(params) > nativequery.MaxParameterCount || !nativequery.ValidParameterEntries(params) {
		return sqlReadKey{}, false
	}
	var parameters []byte
	for _, name := range slices.Sorted(maps.Keys(params)) {
		parameters = strconv.AppendQuote(parameters, name)
		parameters = strconv.AppendQuote(parameters, params[name])
	}
	key := sqlReadKey{scope: scope, project: project, sql: statement, parameters: sha256.Sum256(parameters)}
	if window != nil {
		key.from, key.to = window.From.UTC(), window.To.UTC()
	}
	return key, true
}

type sqlCoalescer struct {
	mu     sync.Mutex
	reads  map[sqlReadKey]*coalescedSQL
	active int
	probes int
}

type coalescedSQL struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	proof   sqlShareProof
	result  lake.AnalyticsResult
	bounds  ResponseBounds
	err     error
}

type sqlShareProof struct {
	snapshot lake.InteractiveSnapshot
	limits   InteractiveQueryConfig
}

func (c *sqlCoalescer) join(ctx context.Context, key sqlReadKey, maxActive int, run func(context.Context, *coalescedSQL)) (*coalescedSQL, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if read := c.reads[key]; read != nil {
		if read.waiters >= maxCoalescedWaiters || c.probes >= maxCoalescingProbes {
			return nil, false
		}
		read.waiters++
		c.probes++
		return read, false
	}
	if c.active >= maxActive {
		return nil, false
	}
	if c.reads == nil {
		c.reads = make(map[sqlReadKey]*coalescedSQL)
	}
	// Each waiter can leave independently. Native admission and permit cleanup
	// remain responsible for the shared execution through its actual return.
	native, cancel := context.WithCancel(context.WithoutCancel(ctx))
	read := &coalescedSQL{done: make(chan struct{}), cancel: cancel, waiters: 1}
	c.reads[key] = read
	c.active++
	go func() {
		defer func() {
			if recover() != nil {
				slog.Error("panic during coalesced analytical read")
				read.err = apierr.New(500, "analytics execution failed")
			}
			cancel()
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.reads[key] == read {
				delete(c.reads, key)
			}
			c.active--
			close(read.done)
		}()
		run(native, read)
	}()
	return read, true
}

func (c *sqlCoalescer) leave(key sqlReadKey, read *coalescedSQL) {
	c.mu.Lock()
	defer c.mu.Unlock()
	read.waiters--
	if read.waiters == 0 {
		if c.reads[key] == read {
			delete(c.reads, key)
		}
		read.cancel()
	}
}

func (c *sqlCoalescer) finishProbe() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.probes--
}

func (r *Runtime) SQLForCredential(ctx context.Context, reader Reader, scope CredentialScope, project, raw string, params map[string]string, window *lake.QueryTimeRange) (lake.AnalyticsResult, ResponseBounds, error) {
	snapshots, ok := reader.(snapshotSQLReader)
	if !ok || r.hosted == nil {
		return r.SQL(ctx, reader, project, raw, params, window)
	}
	key, ok := coalescingKey(scope, project, raw, params, window)
	if !ok {
		return r.SQL(ctx, reader, project, raw, params, window)
	}
	if ctx.Err() != nil || r.keeper.allow(project) != nil {
		return r.SQL(ctx, reader, project, raw, params, window)
	}
	phases := r.startQueryPhases(ctx, PhaseSQL, phaseCoalescing, time.Now())
	bindings := maps.Clone(params)
	windowCopy := window
	if window != nil {
		copy := *window
		windowCopy = &copy
	}
	coordinator := &r.hosted.sqlReads
	read, owner := coordinator.join(ctx, key, r.limits.MaxConcurrent, func(native context.Context, read *coalescedSQL) {
		if phases != nil {
			native = context.WithValue(native, activePhasesKey{}, phases)
		}
		var canonicalDigest [sha256.Size]byte
		read.bounds, read.err = r.run(native, project, opSQL, func(native context.Context, limits InteractiveQueryConfig) error {
			execution := limits.executionLimits()
			execution.TimeRange = windowCopy
			result, err := snapshots.QueryWithInteractiveSnapshot(native, project, raw, bindings, execution)
			read.proof = sqlShareProof{snapshot: result.Snapshot, limits: limits}
			read.result = result.Result
			canonicalDigest = result.CanonicalSQLDigest
			return err
		})
		r.observeSnapshotRead(key, canonicalDigest, read.proof.snapshot, read.err)
	})
	if read != nil {
		result, bounds, use, err := r.waitForSQL(ctx, snapshots, key, read, owner, phases)
		coordinator.leave(key, read)
		if use || err != nil {
			if !owner && phases != nil {
				phases.finish(&r.metrics, time.Now())
			}
			return result, bounds, err
		}
	}
	if phases != nil {
		ctx = context.WithValue(ctx, activePhasesKey{}, phases)
	}
	return r.SQL(ctx, reader, project, raw, params, window)
}

func (r *Runtime) waitForSQL(ctx context.Context, snapshots snapshotSQLReader, key sqlReadKey, read *coalescedSQL, owner bool, phases *phaseTiming) (lake.AnalyticsResult, ResponseBounds, bool, error) {
	var proof sqlShareProof
	if !owner {
		phases.enter(phaseCoalescingProbe)
		probe, cancel := context.WithTimeout(ctx, min(coalescingProbeTimeout, r.limits.timeout()))
		_, limits, err := projectPolicy(probe, r.control, key.project)
		var snapshot lake.InteractiveSnapshot
		if err == nil {
			snapshot, err = snapshots.CurrentInteractiveSnapshot(probe, key.project)
		}
		cancel()
		r.hosted.sqlReads.finishProbe()
		if err != nil || !snapshot.Valid() {
			return lake.AnalyticsResult{}, ResponseBounds{}, false, nil
		}
		proof = sqlShareProof{snapshot: snapshot, limits: r.limits.Effective(limits)}
		phases.enter(phaseCoalescingWait)
	}
	select {
	case <-read.done:
	case <-ctx.Done():
	}
	if err := ctx.Err(); err != nil {
		return lake.AnalyticsResult{}, ResponseBounds{}, false, lake.DuckLakeQueryError(ctx, err)
	}
	if owner {
		return read.result, read.bounds, true, read.err
	}
	if read.err != nil || read.proof != proof || r.keeper.allow(key.project) != nil {
		return lake.AnalyticsResult{}, ResponseBounds{}, false, nil
	}
	if r.metrics.Registry != nil {
		r.metrics.Add("porcupine_query_coalesced_total", 1)
	}
	return read.result, read.bounds, true, nil
}
