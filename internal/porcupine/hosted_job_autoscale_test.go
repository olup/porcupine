package porcupine

import (
	"testing"
	"time"
)

func TestHostedJobRecommendations(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		item       hostedJobBacklog
		slots, max int
		budget     float64
		want       hostedJobRecommendation
	}{
		{
			name:  "empty despite recent arrivals",
			item:  hostedJobBacklog{ArrivalsPerMinute: 100, MeanDurationSeconds: 3},
			slots: 4, max: 16, budget: 20,
		},
		{
			name:  "bootstrap without completed units",
			item:  hostedJobBacklog{Pending: 100, ArrivalsPerMinute: 100},
			slots: 4, max: 16, budget: 20,
			want: hostedJobRecommendation{Runners: 1, PostgresCap: 2, UncappedRunners: 1},
		},
		{
			name:  "backlog drain and steady arrivals",
			item:  hostedJobBacklog{Pending: 20, Running: 4, ArrivalsPerMinute: 66, CompletionsPerMinute: 66, MeanDurationSeconds: 3},
			slots: 4, max: 16, budget: 20,
			want: hostedJobRecommendation{Runners: 2, PostgresCap: 7, UncappedRunners: 2},
		},
		{
			name:  "old backlog without recent arrivals",
			item:  hostedJobBacklog{Pending: 40, MeanDurationSeconds: 12},
			slots: 2, max: 16, budget: 20,
			want: hostedJobRecommendation{Runners: 4, PostgresCap: 60, UncappedRunners: 4},
		},
		{
			name:  "running slots remain accounted for without recent completions",
			item:  hostedJobBacklog{Running: 5},
			slots: 2, max: 16, budget: 20,
			want: hostedJobRecommendation{Runners: 3, PostgresCap: 5, UncappedRunners: 3},
		},
		{
			name:  "operator maximum",
			item:  hostedJobBacklog{Pending: 100, ArrivalsPerMinute: 100, MeanDurationSeconds: 3},
			slots: 2, max: 2, budget: 20,
			want: hostedJobRecommendation{Runners: 2, PostgresCap: 15, UncappedRunners: 5, CapReason: "max_runners"},
		},
		{
			name:  "postgres budget rounds down",
			item:  hostedJobBacklog{Pending: 100, ArrivalsPerMinute: 100, MeanDurationSeconds: 3},
			slots: 2, max: 16, budget: 3,
			want: hostedJobRecommendation{Runners: 2, PostgresCap: 2, UncappedRunners: 5, CapReason: "postgres_budget"},
		},
		{
			name:  "budget cannot afford bootstrap",
			item:  hostedJobBacklog{Pending: 100},
			slots: 4, max: 16, budget: 7,
			want: hostedJobRecommendation{Runners: 0, PostgresCap: 0, UncappedRunners: 1, CapReason: "postgres_budget"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.item.Kind = hostedJobImport
			got := recommendHostedJobRunners([]hostedJobBacklog{tc.item}, tc.slots, tc.slots, tc.max, tc.budget, 0)
			if got[hostedJobImport] != tc.want {
				t.Fatalf("recommendation = %+v, want %+v", got[hostedJobImport], tc.want)
			}
		})
	}
}

func TestHostedJobRecommendationsShareCapacity(t *testing.T) {
	t.Parallel()
	items := []hostedJobBacklog{
		{Kind: hostedJobCompact, Pending: 100, MeanDurationSeconds: 4},
		{Kind: hostedJobExport, Pending: 20, MeanDurationSeconds: 6},
		{Kind: hostedJobImport, Pending: 40, MeanDurationSeconds: 6},
	}
	// Import needs two runners at 2/3 statements/s apiece, leaving
	// 2/3 statements/s for export's one runner and no budget for compact.
	recs := recommendHostedJobRunners(items, 2, 2, 16, 2, 4)
	if recs[hostedJobImport].Runners != 2 || recs[hostedJobExport].Runners != 1 ||
		recs[hostedJobCompact].Runners != 0 || recs[hostedJobCompact].CapReason != "postgres_budget" {
		t.Fatalf("shared postgres capacity: %+v", recs)
	}
	recs = recommendHostedJobRunners(items, 2, 2, 2, 100, 4)
	if recs[hostedJobImport].Runners != 2 || recs[hostedJobExport].Runners != 0 ||
		recs[hostedJobExport].CapReason != "max_runners" || recs[hostedJobCompact].Runners != 0 {
		t.Fatalf("shared runner capacity: %+v", recs)
	}
}

func TestHostedJobRecommendationsShareMaintenanceLane(t *testing.T) {
	t.Parallel()
	items := []hostedJobBacklog{
		{Kind: hostedJobSquash, Pending: 60, MeanDurationSeconds: 4},
	}
	recs := recommendHostedJobRunners(items, 2, 1, 16, 20, 0)
	if recs[hostedJobCompact].Runners != 2 || recs[hostedJobSquash].Runners != 0 {
		t.Fatalf("squash-only demand: %+v", recs)
	}
	items = append(items, hostedJobBacklog{Kind: hostedJobCompact, Pending: 40, MeanDurationSeconds: 2})
	recs = recommendHostedJobRunners(items, 2, 1, 16, 20, 3)
	if recs[hostedJobCompact].Runners != 5 || recs[hostedJobSquash].Runners != 0 {
		t.Fatalf("combined maintenance demand: %+v", recs)
	}
	recs = recommendHostedJobRunners(items, 2, 1, 16, 4, 3)
	if got := recs[hostedJobCompact]; got.Runners != 2 || got.UncappedRunners != 5 || got.CapReason != "postgres_budget" {
		t.Fatalf("combined maintenance budget: %+v", recs)
	}
}

func compactionObservation(at time.Time, runners int, debts map[string]CompactionDebt) hostedCompactionObservation {
	files := hostedActiveFileSample{at: at, debt: debts}
	for _, debt := range debts {
		files.totalDebt.Files += debt.Files
		files.totalDebt.Bytes += debt.Bytes
	}
	return hostedCompactionObservation{files: files, runners: runners}
}

func TestHostedCompactionDemandPhysicalDebt(t *testing.T) {
	t.Parallel()
	start := time.Unix(1800000000, 0)
	var model hostedCompactionModel
	observation := func(minute, runners int, loaded, cold int64) hostedCompactionObservation {
		return compactionObservation(start.Add(time.Duration(minute)*time.Minute), runners, map[string]CompactionDebt{
			"loaded": {Files: loaded, Bytes: loaded * 100},
			"cold":   {Files: cold, Bytes: cold * 100},
		})
	}
	backlog := hostedJobBacklog{Kind: hostedJobCompact, MeanDurationSeconds: 2}
	demand, signals := model.recommend(observation(0, 1, 500, 1500), nil, backlog)
	if demand != 1 || signals.FilesRetiredPerRunnerMinute != 0 {
		t.Fatalf("bootstrap: %d %+v", demand, signals)
	}
	// Queue is empty. Debt grows in the loaded project even while the
	// fleet total shrinks. The cold project's fall exceeds observed
	// net retirements there; don't treat that as negative arrival work.
	demand, signals = model.recommend(observation(1, 1, 550, 1300), map[string]int64{"loaded": 100}, backlog)
	if demand != 2 || signals.FilesRetiredPerRunnerMinute != 100 || signals.DebtGrowthFilesPerMinute != -150 || signals.DebtGrowthBytesPerMinute != -15000 {
		t.Fatalf("growth: %d %+v", demand, signals)
	}
	recs := recommendHostedJobRunners([]hostedJobBacklog{backlog}, 4, 4, 16, 20, demand)
	if recs[hostedJobCompact].Runners != 2 {
		t.Fatalf("physical debt recommendation %+v", recs)
	}
	recs = recommendHostedJobRunners([]hostedJobBacklog{backlog}, 4, 4, 16, 4, demand)
	if got := recs[hostedJobCompact]; got.Runners != 1 || got.UncappedRunners != 2 || got.CapReason != "postgres_budget" {
		t.Fatalf("postgres cap %+v", got)
	}
	recs = recommendHostedJobRunners([]hostedJobBacklog{backlog}, 4, 4, 1, 20, demand)
	if got := recs[hostedJobCompact]; got.Runners != 1 || got.CapReason != "max_runners" {
		t.Fatalf("fleet cap %+v", got)
	}
}

func TestHostedCompactionDemandDownscale(t *testing.T) {
	t.Parallel()
	start := time.Unix(1800000000, 0)
	var model hostedCompactionModel
	backlog := hostedJobBacklog{Kind: hostedJobCompact}
	observe := func(minute int, files int64, retired int64) int {
		now := compactionObservation(start.Add(time.Duration(minute)*time.Minute), 2, map[string]CompactionDebt{"a": {Files: files}})
		demand, _ := model.recommend(now, map[string]int64{"a": retired}, backlog)
		return demand
	}
	if got := observe(0, 1800, 0); got != 2 {
		t.Fatalf("initial actual pool %d", got)
	}
	for i := 1; i <= 7; i++ {
		// 200 files/min complete; debt shrinks by 180/min so one
		// runner has enough measured capacity to cover arrivals and drain.
		got := observe(i, int64(1800-180*i), int64(min(i, 5)*200))
		want := 2
		if i >= 6 {
			want = 1
		}
		if got != want {
			t.Fatalf("minute %d demand %d want %d", i, got, want)
		}
	}
}

func TestHostedCompactionDemandEmptyAndFailure(t *testing.T) {
	t.Parallel()
	start := time.Unix(1800000000, 0)
	var model hostedCompactionModel
	empty := compactionObservation(start, 0, nil)
	if got, _ := model.recommend(empty, nil, hostedJobBacklog{}); got != 0 {
		t.Fatalf("empty demand %d", got)
	}
	now := compactionObservation(start.Add(time.Minute), 0, map[string]CompactionDebt{"a": {Files: 100}})
	if got, _ := model.recommend(now, nil, hostedJobBacklog{}); got != 1 {
		t.Fatalf("zero runner bootstrap %d", got)
	}
	now = compactionObservation(start.Add(2*time.Minute), 1, map[string]CompactionDebt{"a": {Files: 200}})
	if got, signals := model.recommend(now, nil, hostedJobBacklog{}); got != 1 || signals.FilesRetiredPerRunnerMinute != 0 {
		t.Fatalf("no work sample %d %+v", got, signals)
	}
	// Start the empty-system hold before the outage.
	now = compactionObservation(start.Add(3*time.Minute), 1, nil)
	if got, _ := model.recommend(now, nil, hostedJobBacklog{}); got != 1 {
		t.Fatalf("premature downscale %d", got)
	}
	// The missing samples cannot satisfy a falling-debt hold.
	now = compactionObservation(start.Add(10*time.Minute), 1, nil)
	if got, _ := model.recommend(now, nil, hostedJobBacklog{}); got != 1 {
		t.Fatalf("outage downscaled demand %d", got)
	}
}

func TestHostedJobRecommendationsUseDedicatedSlots(t *testing.T) {
	t.Parallel()
	items := []hostedJobBacklog{
		{Kind: hostedJobCompact, Pending: 100, MeanDurationSeconds: 2},
		{Kind: hostedJobExport, Pending: 120, MeanDurationSeconds: 2},
	}
	recs := recommendHostedJobRunners(items, 4, 1, 16, 10, 2)
	// Export needs four dedicated runners at one statement/s each.
	// Compaction's four slots cost four statements/s, so only one
	// compaction runner fits in the remaining budget of six.
	if got := recs[hostedJobExport]; got.Runners != 4 || got.PostgresCap != 10 {
		t.Fatalf("export sized using wrong slots: %+v", got)
	}
	if got := recs[hostedJobCompact]; got.Runners != 1 || got.UncappedRunners != 2 || got.CapReason != "postgres_budget" {
		t.Fatalf("compact sized using wrong slots: %+v", got)
	}
}

func TestCountHostedCompactionRunners(t *testing.T) {
	t.Parallel()
	workers := []HostedWorkerRoles{
		{Roles: []string{"jobs"}, CompactSlots: 4, ExportSlots: 2},
		{Roles: []string{"jobs"}, CompactSlots: 1},
		{Roles: []string{"jobs"}, ExportSlots: 3},
		{Roles: []string{"jobs"}},
		{Roles: []string{"capture", "query"}},
	}
	if got := countHostedCompactionRunners(workers); got != 2 {
		t.Fatalf("compaction runner count = %d, want 2", got)
	}
}
