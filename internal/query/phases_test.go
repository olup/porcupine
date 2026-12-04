package query

import (
	"context"
	"database/sql"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

func TestHostedQueryPhaseTiming(t *testing.T) {
	t.Parallel()
	m := metrics{Registry: observability.NewRegistry("hosted")}
	started := time.Now()
	phases := phaseTiming{started: started, changed: started, operation: PhaseSQL, phase: phaseAdmission}
	phases.transition(phaseEngineOpenWait, started.Add(time.Millisecond))
	phases.transition(phaseEngineReservation, started.Add(3*time.Millisecond))
	phases.transition(phaseEngineOpen, started.Add(6*time.Millisecond))
	phases.transition(phaseNativeExecute, started.Add(10*time.Millisecond))
	phases.trace("project-or-sql-text-is-never-a-label", 123456789)
	phases.transition(phaseNativeResultRead, started.Add(15*time.Millisecond))
	phases.transition(phaseNativeExecute, started.Add(21*time.Millisecond))
	phases.transition(phaseRelease, started.Add(28*time.Millisecond))
	phases.finish(&m, started.Add(36*time.Millisecond))

	var output strings.Builder
	m.Write(&output, nil)
	text := output.String()
	assertPhaseTotals(t, text, "sql", "cold", map[string]float64{
		"admission": .001, "engine_open_wait": .002, "engine_reservation": .003,
		"engine_open": .004, "native_execute": .012, "native_result_read": .006,
		"release": .008, "total": .036,
	})
	if strings.Contains(text, "123456789") || strings.Contains(text, "project-or-sql-text-is-never-a-label") {
		t.Fatal("an engine ID or unbounded trace value was exposed")
	}
}

func TestHostedQueryPhaseEnginePaths(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		engine phaseEngine
		marks  []string
	}{
		{phaseEngineNone, []string{"project_scope_lookup", "engine_lease"}},
		{phaseEngineWarm, []string{"engine_reservation", "engine_release"}},
		{phaseEngineWait, []string{"engine_open_wait", "engine_reservation", "engine_release"}},
		{phaseEngineWait, []string{"engine_open_wait"}},
		{phaseEngineCold, []string{"engine_open", "engine_open", "engine_publish", "engine_release"}},
		{phaseEngineCold, []string{"engine_open"}},
	} {
		started := time.Now()
		phases := phaseTiming{started: started, changed: started, phase: phaseAdmission}
		for i, mark := range tc.marks {
			phases.trace(mark, uint64(i+1))
		}
		if phases.engine != tc.engine {
			t.Errorf("marks %v classified as %s, wanted %s", tc.marks, phaseEngineNames[phases.engine], phaseEngineNames[tc.engine])
		}
	}
}

func TestHostedQueryPhaseFastPressureRefusal(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{refuseCPU, refuseCapture} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r := newHostedPhaseTestRuntime(t)
				if reason == refuseCPU {
					release, err := r.capacity.tryAcquire("", r.limits.MaxConcurrent)
					if err != nil {
						t.Fatal(err)
					}
					defer release()
					r.capacity.hosted.cpus = 2
					r.capacity.hosted.cpu = func() (bool, bool) { return true, true }
				} else {
					r.SetHostedCapturePressure(func() time.Duration { return time.Second })
				}
				ctx := WithPhaseOperation(t.Context(), PhaseVisibility)
				bounds, err := r.Catalog(ctx, "project", func(context.Context) error { return nil })
				requireHostedRefusal(t, err, "1")
				if bounds != (ResponseBounds{}) {
					t.Error("pressure refusal returned execution bounds")
				}
				var output strings.Builder
				r.metrics.Write(&output, nil)
				exposition := output.String()
				assertPhaseTotals(t, exposition, "visibility", "none", map[string]float64{
					"admission": 0, "total": 0,
				})
				for _, metric := range []string{"porcupine_query_queued_total", "porcupine_query_queue_wait_seconds"} {
					if strings.Contains(exposition, metric) {
						t.Errorf("fast refusal recorded %s", metric)
					}
				}
				refusal := `porcupine_query_admission_refusals_total{profile="hosted",operation="visibility",reason="` + reason + `"} 1`
				if !strings.Contains(exposition, refusal+"\n") {
					t.Errorf("missing metric %s", refusal)
				}
			})
		})
	}
}

func TestHostedQueryPhaseQueueCancellationAndRefusal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		wait time.Duration
		stop bool
	}{
		{"cancelled", 100 * time.Millisecond, true},
		{"capture pressure", hostedPressurePoll, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r := newHostedPhaseTestRuntime(t)
				r.capacity.hosted.memory = func(string) bool { return false }
				var capturePressure atomic.Bool
				r.SetHostedCapturePressure(func() time.Duration {
					if capturePressure.Load() {
						return time.Second
					}
					return 0
				})
				ctx, cancel := context.WithCancel(WithPhaseOperation(t.Context(), PhaseVisibility))
				defer cancel()
				result := make(chan error, 1)
				go func() {
					bounds, err := r.Catalog(ctx, "project", func(context.Context) error { return nil })
					if bounds != (ResponseBounds{}) {
						t.Error("queue rejection returned execution bounds")
					}
					result <- err
				}()
				synctest.Wait()
				r.capacity.mu.Lock()
				queued := r.capacity.waiting.size
				r.capacity.mu.Unlock()
				if queued != 1 {
					t.Fatal("query did not enter the hosted queue")
				}
				time.Sleep(100 * time.Millisecond)
				if tc.stop {
					cancel()
				} else {
					capturePressure.Store(true)
				}
				err := <-result
				if tc.stop {
					if err == nil {
						t.Fatal("queue cancellation returned success")
					}
				} else {
					requireHostedRefusal(t, err, "1")
				}
				var output strings.Builder
				r.metrics.Write(&output, nil)
				text := output.String()
				assertPhaseTotals(t, text, "visibility", "none", map[string]float64{
					"admission": 0, "admission_queue_wait": tc.wait.Seconds(), "total": tc.wait.Seconds(),
				})
				const refusalPrefix = `porcupine_query_admission_refusals_total{profile="hosted",operation="visibility",reason="`
				if tc.stop {
					if strings.Contains(text, refusalPrefix) {
						t.Error("queue cancellation recorded an admission refusal")
					}
				} else if !strings.Contains(text, refusalPrefix+refuseCapture+`"} 1`+"\n") {
					t.Error("missing capture-pressure refusal after queueing")
				}
				for _, sample := range []string{
					`porcupine_query_queued_total{profile="hosted"} 1`,
					`porcupine_query_queue_wait_seconds_count{profile="hosted"} 1`,
				} {
					if !strings.Contains(text, sample+"\n") {
						t.Errorf("missing metric %s", sample)
					}
				}
			})
		})
	}
}

func TestHostedQueryPhaseFollowerReturnAndCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newHostedPhaseTestRuntime(t)
		catalog := lake.SharedNativeCatalogID("source", "project")
		schema := lake.SharedNativeSchema(catalog)
		_, err := r.control.ExecContext(t.Context(), `
ATTACH DATABASE ':memory:' AS "`+schema+`";
CREATE TABLE "`+schema+`".ducklake_snapshot (snapshot_id INTEGER);
INSERT INTO "`+schema+`".ducklake_snapshot VALUES (1);
CREATE TABLE pc_native_projects (source_id TEXT, project_id TEXT, catalog_id TEXT, ready INT, deleted INT);
CREATE TABLE pc_native_hosted_streams (source_id TEXT, project_id TEXT, catalog_id TEXT, stream_id TEXT, state TEXT, identity_ready INT);
INSERT INTO pc_native_projects VALUES ('source', 'project', $1, 1, 0);
INSERT INTO pc_native_hosted_streams VALUES ('source', 'project', $1, 'stream', 'open', 1);`, catalog)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := lake.NewHostedReader(&lake.DuckLakeStore{
			Config: lake.DuckLakeConfig{SharedSourceID: "source"}, SharedCatalog: r.control,
		})
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := reader.CurrentInteractiveSnapshot(t.Context(), "project")
		if err != nil || !snapshot.Valid() {
			t.Fatalf("snapshot valid=%v, error=%v", snapshot.Valid(), err)
		}
		const statement = "SELECT count(*) FROM events"
		scope := CredentialScope{1}
		key, _ := coalescingKey(scope, "project", statement, nil, nil)
		finishOwner := make(chan struct{})
		owner, started := r.hosted.sqlReads.join(t.Context(), key, 1, func(_ context.Context, read *coalescedSQL) {
			<-finishOwner
			read.proof = sqlShareProof{snapshot: snapshot, limits: r.limits}
			read.result = lake.AnalyticsResult{Rows: 1}
		})
		if !started {
			t.Fatal("could not start a coalescing owner")
		}
		defer r.hosted.sqlReads.leave(key, owner)
		defer close(finishOwner)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		completed := make(chan bool, 1)
		cancelled := make(chan error, 1)
		go func() {
			result, _, err := r.SQLForCredential(WithPhaseOperation(t.Context(), PhaseTrends), reader, scope, "project", statement, nil, nil)
			completed <- err == nil && result.Rows == 1
		}()
		go func() {
			_, _, err := r.SQLForCredential(WithPhaseOperation(ctx, PhaseFunnel), reader, scope, "project", statement, nil, nil)
			cancelled <- err
		}()
		synctest.Wait()
		r.hosted.sqlReads.mu.Lock()
		waiters, probes := owner.waiters, r.hosted.sqlReads.probes
		r.hosted.sqlReads.mu.Unlock()
		if waiters != 3 || probes != 0 {
			t.Fatal("the two followers did not finish their probes and wait for the owner")
		}
		time.Sleep(10 * time.Millisecond)
		cancel()
		if err := <-cancelled; err == nil {
			t.Fatal("cancelled follower returned success")
		}
		time.Sleep(10 * time.Millisecond)
		finishOwner <- struct{}{}
		if !<-completed {
			t.Fatal("same-snapshot follower did not receive the owner's result")
		}
		var output strings.Builder
		r.metrics.Write(&output, nil)
		assertPhaseTotals(t, output.String(), "funnel", "none", map[string]float64{
			"coalescing": 0, "coalescing_probe": 0, "coalescing_wait": .01, "total": .01,
		})
		assertPhaseTotals(t, output.String(), "trends", "none", map[string]float64{
			"coalescing": 0, "coalescing_probe": 0, "coalescing_wait": .02, "total": .02,
		})
	})
}

func newHostedPhaseTestRuntime(t *testing.T) *Runtime {
	t.Helper()
	control, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "phase-control.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = control.Close() })
	control.SetMaxOpenConns(1)
	_, err = control.ExecContext(t.Context(), `
CREATE TABLE tenants (id TEXT, hot_query_max_concurrent INT, hot_query_timeout_ms INT, hot_query_max_rows INT, hot_query_max_result_bytes INT);
CREATE TABLE projects (id TEXT, tenant_id TEXT);
CREATE TABLE project_deletions (project_id TEXT);
INSERT INTO tenants VALUES ('tenant', 2, 6000, 1000, 1048576);
INSERT INTO projects VALUES ('project', 'tenant');`)
	if err != nil {
		t.Fatal(err)
	}
	limits := InteractiveQueryConfig{MaxConcurrent: 2, TimeoutMS: 6000, MaxRows: 1000, MaxResultBytes: 1048576}
	r := New(limits, time.Now, observability.NewRegistry("hosted"))
	r.Bind(control, "", 0)
	r.hosted = &hostedQueries{}
	r.capacity.hosted.metrics = r.metrics.Registry
	return r
}

func assertPhaseTotals(t *testing.T, exposition, operation, engine string, want map[string]float64) {
	t.Helper()
	const sumPrefix = phaseDurationMetric + `_sum{profile="hosted",operation="`
	const countPrefix = phaseDurationMetric + `_count{profile="hosted",operation="`
	parsed := make(map[string]float64)
	for line := range strings.SplitSeq(exposition, "\n") {
		series, ok := strings.CutPrefix(line, sumPrefix+operation+`",phase="`)
		if !ok {
			continue
		}
		phase, value, ok := strings.Cut(series, `",engine="`+engine+`"} `)
		if !ok {
			t.Fatalf("unexpected phase labels for %s: %s", operation, line)
		}
		sum, err := strconv.ParseFloat(value, 64)
		if err != nil {
			t.Fatal(err)
		}
		parsed[phase] = sum
		count := countPrefix + operation + `",phase="` + phase + `",engine="` + engine + `"} 1` + "\n"
		if !strings.Contains(exposition, count) {
			t.Fatalf("phase was observed more or less than once: %s", phase)
		}
	}
	if len(parsed) != len(want) {
		t.Fatalf("got phases %v, want %v", parsed, want)
	}
	var parts float64
	for phase, expected := range want {
		got, ok := parsed[phase]
		if !ok || math.Abs(got-expected) > 1e-9 {
			t.Errorf("phase %s sum is %g, wanted %g", phase, got, expected)
		}
		if phase != "total" {
			parts += got
		}
	}
	if math.Abs(parts-parsed["total"]) > 1e-9 {
		t.Errorf("phase durations add to %g, total is %g", parts, parsed["total"])
	}
}

func BenchmarkHostedQueryPhases(b *testing.B) {
	marks := []string{
		"read", "engine_lease", "engine_reservation", "project_scope_lookup", "prepare_sql", "native_connection",
		"pin_native_snapshot", "native_execute", "native_result_read", "bind_result_columns", "native_rows_close",
		"native_transaction_close", "native_connection_close", "engine_release",
	}
	for _, instrumented := range []bool{false, true} {
		name := "existing_trace"
		var registry *observability.Registry
		if instrumented {
			name = "with_phase_histogram"
			registry = observability.NewRegistry("hosted")
		}
		b.Run(name, func(b *testing.B) {
			r := New(InteractiveQueryConfig{}, time.Now, registry)
			r.hosted = &hostedQueries{}
			for b.Loop() {
				started := time.Now()
				ctx := b.Context()
				phases := r.startQueryPhases(ctx, PhaseSQL, phaseAdmission, started)
				if phases != nil {
					ctx = context.WithValue(ctx, activePhasesKey{}, phases)
				}
				phases.enter(phaseSharedPermit)
				phases.enter(phaseUsageAdmission)
				ctx = lake.WithHostedQueryTrace(ctx, func(name string, engineID uint64) { phases.trace(name, engineID) })
				for _, mark := range marks {
					lake.HostedQueryPhase(ctx, mark, 1)
				}
				if phases != nil {
					phases.enter(phaseRelease)
					phases.finish(&r.metrics, time.Now())
				}
			}
		})
	}
}
