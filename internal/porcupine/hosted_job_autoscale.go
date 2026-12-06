package porcupine

import (
	"math"
	"slices"
	"time"
)

const (
	hostedJobRateWindowMinutes    = 5.0
	hostedJobDrainMinutes         = 1.0
	hostedJobStatementsPerUnit    = 2.0
	hostedJobBootstrapSeconds     = 1.0
	hostedCompactionDrainMinutes  = 60.0
	hostedCompactionDownscaleHold = 5 * time.Minute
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
func recommendHostedJobRunners(backlog []hostedJobBacklog, compactSlotsPerRunner, exportSlotsPerRunner, maxRunners int, pgStatementsPerSecond float64, compactDemand int) map[hostedJobKind]hostedJobRecommendation {
	byKind := make(map[hostedJobKind]hostedJobBacklog, len(backlog))
	for _, item := range backlog {
		byKind[item.Kind] = item
	}
	// Compact and squash borrow the same runner slots. Estimate squash's
	// queue demand separately, then allocate capacity once for the shared lane.
	compact, squash := byKind[hostedJobCompact], byKind[hostedJobSquash]
	if squash.Pending > 0 || squash.Running > 0 {
		duration := squash.MeanDurationSeconds
		demand := float64(squash.Running)
		if duration > 0 {
			demand = max(demand, (squash.ArrivalsPerMinute+float64(squash.Pending)/hostedJobDrainMinutes)*duration/60)
		} else {
			duration = hostedJobBootstrapSeconds
		}
		// Budget at the higher statement rate when both workloads compete.
		if compactDemand > 0 || compact.Pending > 0 || compact.Running > 0 {
			compactDuration := compact.MeanDurationSeconds
			if compactDuration <= 0 {
				compactDuration = hostedJobBootstrapSeconds
			}
			duration = min(duration, compactDuration)
		}
		compactDemand += max(1, int(math.Ceil(demand/float64(compactSlotsPerRunner))))
		compact.Pending += squash.Pending
		compact.Running += squash.Running
		compact.MeanDurationSeconds = duration
		byKind[hostedJobCompact] = compact
	}
	result := make(map[hostedJobKind]hostedJobRecommendation, len(backlog))
	remainingRunners := maxRunners
	remainingBudget := pgStatementsPerSecond

	// The order reserves limited shared capacity for time-sensitive jobs
	// before deferrable compaction, regardless of SQL's result ordering.
	for _, kind := range []hostedJobKind{hostedJobImport, hostedJobExport, hostedJobBackfill, hostedJobCleanup, hostedJobCompact} {
		item := byKind[kind]
		slots := float64(compactSlotsPerRunner)
		if kind == hostedJobExport {
			slots = float64(exportSlotsPerRunner)
		}
		if item.Pending == 0 && item.Running == 0 && (kind != hostedJobCompact || compactDemand == 0) {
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
		if kind == hostedJobCompact {
			uncapped = max(compactDemand, int(math.Ceil(float64(item.Running)/slots)))
		}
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

// The compaction ledger records retired and replacement files for committed
// direct units. Net file retirement is measured, rather than inferred from
// queue admission or assuming every attempt performs physical work.
type CompactionSignals struct {
	CurrentRunners              int     `json:"current_runners" doc:"Unexpired worker incarnations advertising compaction slots at the recommendation sample."`
	FilesRetiredPerRunnerMinute float64 `json:"files_retired_per_runner_minute" doc:"Net files retired by committed direct units per sampled runner-minute; zero when not yet measured."`
	DebtGrowthFilesPerMinute    float64 `json:"debt_growth_files_per_minute" doc:"Net physical file debt growth per minute over the observation window."`
	DebtGrowthBytesPerMinute    float64 `json:"debt_growth_bytes_per_minute" doc:"Net physical byte debt growth per minute over the observation window."`
}

type hostedCompactionObservation struct {
	files   hostedActiveFileSample
	runners int
}

type hostedCompactionModel struct {
	history     []hostedCompactionObservation
	previous    int
	initialized bool
	lowerSince  time.Time
}

func countHostedCompactionRunners(workers []HostedWorkerRoles) int {
	n := 0
	for _, worker := range workers {
		// Count processes that advertise compaction capacity; export-only
		// workers and pre-capacity-advertisement workers contribute zero.
		if slices.Contains(worker.Roles, "jobs") && worker.CompactSlots > 0 {
			n++
		}
	}
	return n
}

// window returns the oldest continuous observation within the five-minute
// rate window. A failed or delayed sample breaks continuity.
func (m *hostedCompactionModel) window(at time.Time) []hostedCompactionObservation {
	if len(m.history) > 0 && at.Sub(m.history[len(m.history)-1].files.at) > 3*hostedJobSampleInterval/2 {
		m.history = nil
		m.lowerSince = time.Time{}
	}
	for len(m.history) > 0 && at.Sub(m.history[0].files.at) > time.Duration(hostedJobRateWindowMinutes*float64(time.Minute))+hostedJobSampleInterval/2 {
		m.history = m.history[1:]
	}
	return m.history
}

func (m *hostedCompactionModel) recommend(now hostedCompactionObservation, retired map[string]int64, backlog hostedJobBacklog) (int, CompactionSignals) {
	at := now.files.at
	history := m.window(at)
	signals := CompactionSignals{CurrentRunners: now.runners}
	nonempty := now.files.totalDebt.Files > 0 || backlog.Pending > 0 || backlog.Running > 0
	demand := 0
	falling := !nonempty
	if nonempty {
		// No measured capacity: awaken one runner when allowed, or keep
		// the current pool. Zero successful work is not a speed estimate.
		demand = max(1, now.runners)
	}
	if len(history) > 0 {
		old := history[0]
		minutes := at.Sub(old.files.at).Minutes()
		runnerMinutes := 0.0
		for i, earlier := range history {
			later := now
			if i+1 < len(history) {
				later = history[i+1]
			}
			runnerMinutes += float64(earlier.runners+later.runners) / 2 * later.files.at.Sub(earlier.files.at).Minutes()
		}
		if minutes > 0 {
			var sourceFiles, completedFiles, netGrowth, byteGrowth float64
			for project, debt := range now.files.debt {
				prior := old.files.debt[project]
				delta := float64(debt.Files - prior.Files)
				netGrowth += delta
				byteGrowth += float64(debt.Bytes - prior.Bytes)
				netRetired := float64(retired[project])
				completedFiles += netRetired
				// Estimate the source term separately for each project. A
				// cold project's falling debt cannot cancel another project's
				// newly arriving files. A delete is not retirement throughput.
				sourceFiles += max(0, netRetired+delta)
			}
			signals.DebtGrowthFilesPerMinute = netGrowth / minutes
			signals.DebtGrowthBytesPerMinute = byteGrowth / minutes
			falling = netGrowth < 0 && byteGrowth <= 0 || !nonempty
			if runnerMinutes > 0 && completedFiles > 0 {
				rate := completedFiles / runnerMinutes
				signals.FilesRetiredPerRunnerMinute = rate
				if nonempty {
					// Add enough throughput to drain all remaining file debt
					// over the target horizon, not just admitted queue units.
					work := sourceFiles/minutes + float64(now.files.totalDebt.Files)/hostedCompactionDrainMinutes
					demand = max(1, int(math.Ceil(work/rate)))
				}
			}
		}
	}
	// Do not downscale a newly observed pool before a full hold period.
	baseline := m.previous
	if !m.initialized {
		baseline = max(baseline, now.runners)
		m.initialized = true
	}
	if demand >= baseline {
		m.lowerSince = time.Time{}
	} else {
		if !falling {
			m.lowerSince = time.Time{}
		} else if m.lowerSince.IsZero() {
			m.lowerSince = at
		}
		if m.lowerSince.IsZero() || at.Sub(m.lowerSince) < hostedCompactionDownscaleHold {
			demand = baseline
		} else {
			m.lowerSince = time.Time{}
		}
	}
	m.previous = demand
	m.history = append(history, now)
	return demand, signals
}
