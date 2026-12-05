package query

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

func TestHostedQueryPhaseTiming(t *testing.T) {
	t.Parallel()
	m := metrics{Registry: observability.NewRegistry("hosted")}
	started := time.Now()
	p := newPhaseTiming(PhaseFunnel, PhaseControlAuth, started)
	p.transition(phaseEngineOpenWait, started.Add(time.Millisecond))
	p.transition(phaseEngineOpen, started.Add(3*time.Millisecond))
	p.transition(phaseCatalogCacheFill, started.Add(6*time.Millisecond))
	p.transition(phaseNativeExecute, started.Add(10*time.Millisecond))
	p.trace("private-project-id")
	p.transition(phaseNativeResultRead, started.Add(15*time.Millisecond))
	p.transition(phaseNativeExecute, started.Add(21*time.Millisecond))
	p.transition(PhaseResultEncoding, started.Add(28*time.Millisecond))
	p.finish(&m, started.Add(36*time.Millisecond))

	var output strings.Builder
	m.Write(&output, nil)
	for _, sample := range []struct{ phase, duration string }{
		{"control_auth", "0.001"}, {"engine_open_wait", "0.002"}, {"engine_open", "0.003"},
		{"catalog_cache_fill", "0.004"}, {"native_execute", "0.012"}, {"native_result_read", "0.006"},
		{"result_encoding", "0.008"}, {"total", "0.036"},
	} {
		labels := `{profile="hosted",operation="funnel",phase="` + sample.phase + `",engine="cold"} `
		if !strings.Contains(output.String(), phaseDurationMetric+"_sum"+labels+sample.duration+"\n") ||
			!strings.Contains(output.String(), phaseDurationMetric+"_count"+labels+"1\n") {
			t.Errorf("unexpected phase sample for %q", sample.phase)
		}
	}
	if strings.Contains(output.String(), "private-project-id") {
		t.Error("an unbounded trace value was exposed")
	}
}

func TestQueryOwnedMetadataPhaseTiming(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		engine string
		phases []string
	}{
		{"none", []string{"query_owned_metadata_unavailable"}},
		{"warm", []string{"query_owned_metadata_hit", "query_owned_bind", "native_execute"}},
		{"cold", []string{"query_owned_metadata_hit", "engine_open", "query_owned_bind", "query_owned_range", "native_execute"}},
	} {
		t.Run(test.engine, func(t *testing.T) {
			t.Parallel()
			m := metrics{Registry: observability.NewRegistry("hosted")}
			p := newPhaseTiming(PhaseTrends, PhaseControlAuth, time.Now())
			for _, phase := range test.phases {
				p.trace(phase)
			}
			p.finish(&m, time.Now())
			var output strings.Builder
			m.Write(&output, nil)
			for _, phase := range test.phases {
				sample := phaseDurationMetric + `_count{profile="hosted",operation="trends",phase="` + phase + `",engine="` + test.engine + `"} 1`
				if !strings.Contains(output.String(), sample+"\n") {
					t.Errorf("missing phase sample %q", sample)
				}
			}
		})
	}
}

func TestHostedQueryPhaseAdmissionRefusals(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 1}, time.Now, observability.NewRegistry("hosted"))
		r.hosted = &hostedQueries{}
		defer r.BeginLiveFlush()()

		queued := make(chan error, 8)
		for range cap(queued) {
			go func() {
				ctx, finish := r.MeasureHostedRequest(t.Context(), PhaseRetention)
				defer finish()
				p := activeQueryPhases(ctx)
				p.enter(phaseAdmissionQueueWait)
				_, err := r.capacity.acquireHosted(ctx, time.Second)
				queued <- err
			}()
		}
		synctest.Wait()

		ctx, finish := r.MeasureHostedRequest(t.Context(), PhaseTrends)
		activeQueryPhases(ctx).enter(phaseAdmissionQueueWait)
		if _, err := r.capacity.acquireHosted(ctx, time.Second); !errors.Is(err, errWorkerFull) {
			t.Errorf("full queue returned %v", err)
		}
		finish()
		for range cap(queued) {
			if err := <-queued; !errors.Is(err, errWorkerFull) {
				t.Errorf("queue wait deadline returned %v", err)
			}
		}
		synctest.Wait()

		var output strings.Builder
		r.metrics.Write(&output, nil)
		for _, sample := range []string{
			`porcupine_query_admission_refusals_total{profile="hosted",operation="retention",reason="deadline"} 8`,
			`porcupine_query_admission_refusals_total{profile="hosted",operation="trends",reason="slot"} 1`,
			`porcupine_query_phase_duration_seconds_sum{profile="hosted",operation="retention",phase="admission_queue_wait",engine="none"} 8`,
			`porcupine_query_phase_duration_seconds_count{profile="hosted",operation="trends",phase="admission_queue_wait",engine="none"} 1`,
		} {
			if !strings.Contains(output.String(), sample+"\n") {
				t.Errorf("missing metric %q", sample)
			}
		}
	})
}
