package porcupine

import "testing"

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
			tc.item.Kind = hostedJobCompact
			got := recommendHostedJobRunners([]hostedJobBacklog{tc.item}, tc.slots, tc.max, tc.budget)
			if got[hostedJobCompact] != tc.want {
				t.Fatalf("recommendation = %+v, want %+v", got[hostedJobCompact], tc.want)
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
	recs := recommendHostedJobRunners(items, 2, 16, 2)
	if recs[hostedJobImport].Runners != 2 || recs[hostedJobExport].Runners != 1 ||
		recs[hostedJobCompact].Runners != 0 || recs[hostedJobCompact].CapReason != "postgres_budget" {
		t.Fatalf("shared postgres capacity: %+v", recs)
	}
	recs = recommendHostedJobRunners(items, 2, 2, 100)
	if recs[hostedJobImport].Runners != 2 || recs[hostedJobExport].Runners != 0 ||
		recs[hostedJobExport].CapReason != "max_runners" || recs[hostedJobCompact].Runners != 0 {
		t.Fatalf("shared runner capacity: %+v", recs)
	}
}
