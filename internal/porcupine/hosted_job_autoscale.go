package porcupine

import "math"

const (
	hostedJobRateWindowMinutes = 5.0
	hostedJobDrainMinutes      = 1.0
	hostedJobStatementsPerUnit = 2.0
	hostedJobBootstrapSeconds  = 1.0
)

type hostedJobRecommendation struct {
	Runners         int
	PostgresCap     int
	UncappedRunners int
	CapReason       string
}

// recommendHostedJobRunners estimates a total runner count per queue kind,
// using the operator's residual PostgreSQL budget for jobs (after reserving
// capacity for capture and queries). It models successful direct units; it
// does not rate limit claims, renewals, retries, or fallback work.
func recommendHostedJobRunners(backlog []hostedJobBacklog, slotsPerRunner, maxRunners int, pgStatementsPerSecond float64) map[hostedJobKind]hostedJobRecommendation {
	byKind := make(map[hostedJobKind]hostedJobBacklog, len(backlog))
	for _, item := range backlog {
		byKind[item.Kind] = item
	}
	result := make(map[hostedJobKind]hostedJobRecommendation, len(backlog))
	remainingRunners := maxRunners
	remainingBudget := pgStatementsPerSecond
	slots := float64(slotsPerRunner)

	// The order reserves limited shared capacity for time-sensitive jobs
	// before deferrable compaction, regardless of SQL's result ordering.
	for _, kind := range []hostedJobKind{hostedJobImport, hostedJobExport, hostedJobBackfill, hostedJobCleanup, hostedJobCompact} {
		item := byKind[kind]
		if item.Pending == 0 && item.Running == 0 {
			result[kind] = hostedJobRecommendation{}
			continue
		}
		duration := item.MeanDurationSeconds
		demand := float64(item.Running)
		if duration > 0 {
			// Little's law for steady arrivals, with enough extra capacity
			// to drain the visible pending backlog over the next minute.
			demand = max(demand, (item.ArrivalsPerMinute+float64(item.Pending)/hostedJobDrainMinutes)*duration/60)
		} else {
			// Bootstrap cautiously when there is no successful duration
			// observation; budget one nominal unit per second per slot.
			duration = hostedJobBootstrapSeconds
		}
		uncapped := max(1, int(math.Ceil(demand/slots)))
		runnerCost := hostedJobStatementsPerUnit * slots / duration
		pgCap := int(math.Floor(remainingBudget / runnerCost))
		runners := min(uncapped, remainingRunners, pgCap)
		reason := ""
		if runners < uncapped {
			if pgCap <= remainingRunners {
				reason = "postgres_budget"
			} else {
				reason = "max_runners"
			}
		}
		result[kind] = hostedJobRecommendation{
			Runners: runners, PostgresCap: pgCap, UncappedRunners: uncapped, CapReason: reason,
		}
		remainingRunners -= runners
		remainingBudget = max(0, remainingBudget-float64(runners)*runnerCost)
	}
	return result
}
