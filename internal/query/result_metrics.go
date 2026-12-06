package query

import (
	"slices"

	"github.com/olup/porcupine/internal/observability"
)

const hostedResultCacheMetric = "porcupine_hosted_query_result_cache_total"

var hostedResultCacheOutcomes = [...]string{"hit", "miss", "coalesced", "bypass", "evicted", "oversized", "cancelled", "limited", "stale"}

func (m *metrics) initializeHostedResultCacheMetrics() {
	if m.Registry == nil {
		return
	}
	for _, outcome := range hostedResultCacheOutcomes {
		m.Add(hostedResultCacheMetric, 0, observability.Label{Name: "outcome", Value: outcome})
	}
}

func (m *metrics) ObserveHostedResultCache(outcome string) {
	if m.Registry != nil && slices.Contains(hostedResultCacheOutcomes[:], outcome) {
		m.Add(hostedResultCacheMetric, 1, observability.Label{Name: "outcome", Value: outcome})
	}
}

// Count each unit, not just requests that observe at least one matching phase.
func (m *metrics) observeHostedPartialPhase(phase string) {
	if m.Registry == nil {
		return
	}
	var outcome string
	switch phase {
	case "query_owned_partial_hit":
		outcome = "hit"
	case "query_owned_partial_miss":
		outcome = "miss"
	case "query_owned_partial_fill":
		outcome = "fill"
	default:
		return
	}
	m.Add("porcupine_hosted_query_closed_partial_cache_total", 1, observability.Label{Name: "outcome", Value: outcome})
}
