package query

import (
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/observability"
)

func TestHostedResultCacheMetrics(t *testing.T) {
	t.Parallel()
	m := metrics{Registry: observability.NewRegistry("hosted")}
	m.initializeHostedResultCacheMetrics()
	m.ObserveHostedResultCache("hit")
	m.ObserveHostedResultCache("hit")
	m.ObserveHostedResultCache("coalesced")
	m.ObserveHostedResultCache("unknown")
	var out strings.Builder
	m.Registry.Write(&out, nil)
	for _, line := range []string{
		"# TYPE porcupine_hosted_query_result_cache_total counter",
		"porcupine_hosted_query_result_cache_total{profile=\"hosted\",outcome=\"hit\"} 2",
		"porcupine_hosted_query_result_cache_total{profile=\"hosted\",outcome=\"coalesced\"} 1",
		"porcupine_hosted_query_result_cache_total{profile=\"hosted\",outcome=\"miss\"} 0",
	} {
		if !strings.Contains(out.String(), line+"\n") {
			t.Fatalf("missing metric %s: %s", line, out.String())
		}
	}
	if strings.Contains(out.String(), "unknown") {
		t.Fatal("unknown outcome emitted")
	}
	var disabled metrics
	disabled.initializeHostedResultCacheMetrics()
	disabled.ObserveHostedResultCache("hit")
}

func TestHostedClosedPartialCacheMetrics(t *testing.T) {
	t.Parallel()
	m := metrics{Registry: observability.NewRegistry("hosted")}
	m.observeHostedPartialPhase("query_owned_partial_miss")
	m.observeHostedPartialPhase("query_owned_partial_fill")
	m.observeHostedPartialPhase("query_owned_partial_hit")
	m.observeHostedPartialPhase("query_owned_partial_hit")
	m.observeHostedPartialPhase("query_owned_bind")
	var out strings.Builder
	m.Registry.Write(&out, nil)
	for _, line := range []string{
		"porcupine_hosted_query_closed_partial_cache_total{profile=\"hosted\",outcome=\"hit\"} 2",
		"porcupine_hosted_query_closed_partial_cache_total{profile=\"hosted\",outcome=\"miss\"} 1",
		"porcupine_hosted_query_closed_partial_cache_total{profile=\"hosted\",outcome=\"fill\"} 1",
	} {
		if !strings.Contains(out.String(), line+"\n") {
			t.Fatalf("missing metric %s: %s", line, out.String())
		}
	}
	if strings.Contains(out.String(), "query_owned_bind") {
		t.Fatal("unrelated phase emitted as cache outcome")
	}
}
