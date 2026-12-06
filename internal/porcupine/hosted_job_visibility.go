package porcupine

import (
	"context"
	"strings"
	"sync/atomic"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

const (
	hostedJobSampleInterval = time.Minute
	hostedFileSampleTimeout = 5 * time.Second
)

type JobKindBacklog struct {
	Kind                    string  `json:"kind" doc:"Background job kind. The jobs role executes compact, squash, and export units."`
	ConfiguredSlots         int64   `json:"configured_slots" doc:"Configured slots advertised by unexpired worker incarnations. Compact includes the slots shared with squash; squash is not counted twice. Excludes older workers that did not advertise per-kind capacity; may be paused or busy."`
	Pending                 int64   `json:"pending" doc:"Pending units, including expired running leases and units waiting for retry."`
	Running                 int64   `json:"running" doc:"Units with an unexpired running lease."`
	OldestPendingSeconds    float64 `json:"oldest_pending_seconds" doc:"Age of the oldest pending unit in seconds, or zero for an empty backlog."`
	ArrivalsPerMinute       float64 `json:"arrivals_per_minute" doc:"Newly enqueued units per minute in the last five minutes."`
	CompletionsPerMinute    float64 `json:"completions_per_minute" doc:"Units retired per minute in the last five minutes."`
	MeanUnitDurationSeconds float64 `json:"mean_unit_duration_seconds" doc:"Mean duration of successfully completed attempts in the last five minutes; zero if unavailable."`
	RecommendedRunners      int     `json:"recommended_runners" doc:"Recommended total runner count for this kind, constrained by the configured fleet maximum and PostgreSQL budget. Compact includes the shared squash lane."`
	UncappedRunners         int     `json:"uncapped_runners" doc:"Estimated runner demand before caps."`
	PostgresRunnerCap       int     `json:"postgres_runner_cap" doc:"Runner capacity at the residual PostgreSQL budget for this kind, assuming two statements per unit."`
	CapReason               string  `json:"cap_reason" doc:"Reason for a lower recommendation: postgres_budget, max_runners, or empty when not capped."`
}

type HostedWorkerRoles struct {
	IncarnationID string   `json:"incarnation_id" doc:"Active worker process incarnation ID."`
	Roles         []string `json:"roles" doc:"Enabled roles for this process."`
	CompactSlots  int      `json:"compact_slots" doc:"Configured slots shared by compact and squash, or zero if unselected or not advertised."`
	ExportSlots   int      `json:"export_slots" doc:"Configured export slots, or zero if unselected or not advertised."`
	ExpiresAt     string   `json:"expires_at" doc:"UTC lease expiry. An expired worker is omitted; the lease is not a liveness guarantee."`
}

type JobScalingConfig struct {
	SlotsPerRunner              int `json:"slots_per_runner" doc:"Configured shared compact/squash concurrency per runner; use the same setting on reporting workers and maintenance runners."`
	ExportSlotsPerRunner        int `json:"export_slots_per_runner" doc:"Configured export concurrency per runner; use the same setting on reporting workers and export runners."`
	MaxRunners                  int `json:"max_runners" doc:"Configured maximum recommended fleet size."`
	PostgresStatementsPerSecond int `json:"postgres_statements_per_second" doc:"Operator-assigned residual PostgreSQL statement budget for jobs, after reserving capacity for trains and other work."`
}

type CompactionDebt struct {
	Files int64 `json:"files" doc:"Active compaction input files below their current target level."`
	Bytes int64 `json:"bytes" doc:"Total on-disk bytes of those files."`
}

type JobBacklog struct {
	CheckedAt               string                    `json:"checked_at" doc:"UTC time of the backlog check."`
	Kinds                   []JobKindBacklog          `json:"kinds" doc:"Instance-wide queue counts by job kind."`
	ActiveFiles             map[string]int64          `json:"active_files" doc:"Data-file counts by project ID, across all ready non-deleted catalogs. Excludes retired data files and delete files."`
	CompactionDebt          map[string]CompactionDebt `json:"compaction_debt" doc:"Compaction debt by project ID."`
	CompactionDebtTotal     CompactionDebt            `json:"compaction_debt_total" doc:"Total compaction debt across ready projects."`
	Scaling                 JobScalingConfig          `json:"scaling" doc:"Settings used to calculate the runner recommendations."`
	RecommendationCheckedAt string                    `json:"recommendation_checked_at" doc:"UTC timestamp of the last complete recommendation sample, or empty before the first sample."`
	RecommendationFresh     bool                      `json:"recommendation_fresh" doc:"Whether the recommendation sample is available and no more than two minutes old; do not use stale counts to scale."`
	CompactionSignals       CompactionSignals         `json:"compaction_signals" doc:"Measured physical compaction throughput and debt trend from the recommendation sample."`
	Workers                 []HostedWorkerRoles       `json:"workers" doc:"Process incarnations with unexpired leases and their configured roles."`
}

type JobBacklogOutput struct{ Body JobBacklog }

func describeJobBacklog(backlog []hostedJobBacklog, at time.Time, recommendations map[hostedJobKind]hostedJobRecommendation) []JobKindBacklog {
	kinds := make([]JobKindBacklog, 0, len(backlog))
	for _, kind := range backlog {
		recommendation := recommendations[kind.Kind]
		result := JobKindBacklog{Kind: string(kind.Kind), ConfiguredSlots: kind.ConfiguredSlots, Pending: kind.Pending, Running: kind.Running,
			ArrivalsPerMinute: kind.ArrivalsPerMinute, CompletionsPerMinute: kind.CompletionsPerMinute, MeanUnitDurationSeconds: kind.MeanDurationSeconds,
			RecommendedRunners: recommendation.Runners, UncappedRunners: recommendation.UncappedRunners,
			PostgresRunnerCap: recommendation.PostgresCap, CapReason: recommendation.CapReason,
		}
		if !kind.OldestPendingAt.IsZero() {
			result.OldestPendingSeconds = max(0, at.Sub(kind.OldestPendingAt).Seconds())
		}
		kinds = append(kinds, result)
	}
	return kinds
}

func (s *Service) getJobBacklog(ctx context.Context, _ *struct{}) (*JobBacklogOutput, error) {
	if s.hosted == nil || s.lake == nil {
		return nil, apierr.New(503, "hosted background job queue is not configured")
	}
	select {
	case s.statusSlots <- struct{}{}:
		defer func() { <-s.statusSlots }()
	default:
		return nil, apierr.New(429, "an instance status check is already running")
	}
	bounded, cancel := context.WithTimeout(ctx, hostedFileSampleTimeout)
	defer cancel()
	queue := hostedJobQueue{control: s.control}
	backlog, err := queue.backlog(bounded)
	if err != nil {
		return nil, apierr.New(503, "background job backlog unavailable")
	}
	at := time.Now()
	workers, err := s.hostedWorkerRoles(bounded)
	if err != nil {
		return nil, apierr.New(503, "worker role inventory unavailable")
	}
	inventory, err := s.lake.HostedFileInventory(bounded)
	if err != nil {
		return nil, apierr.New(503, "active file counts unavailable")
	}
	files := describeFileInventory(inventory, at)
	result := JobBacklog{
		CheckedAt: at.UTC().Format(time.RFC3339Nano), ActiveFiles: files.counts, Workers: workers,
		CompactionDebt: files.debt, CompactionDebtTotal: files.totalDebt, Scaling: s.hosted.jobScaling,
	}
	var recommendations map[hostedJobKind]hostedJobRecommendation
	if sample := s.hosted.jobSampling.recommendation.Load(); sample != nil {
		result.RecommendationCheckedAt = sample.at.UTC().Format(time.RFC3339Nano)
		result.RecommendationFresh = time.Since(sample.at) <= 2*hostedJobSampleInterval
		result.CompactionSignals = sample.signals
		recommendations = sample.kinds
	}
	result.Kinds = describeJobBacklog(backlog, at, recommendations)
	return &JobBacklogOutput{Body: result}, nil
}

func (s *Service) hostedWorkerRoles(ctx context.Context) ([]HostedWorkerRoles, error) {
	rows, err := s.control.QueryContext(ctx, `SELECT incarnation_id,roles,expires_at,compact_slots,export_slots FROM hosted_worker_incarnations
WHERE expires_at>statement_timestamp() ORDER BY incarnation_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	workers := make([]HostedWorkerRoles, 0)
	for rows.Next() {
		var worker HostedWorkerRoles
		var roles string
		var expires time.Time
		if err := rows.Scan(&worker.IncarnationID, &roles, &expires, &worker.CompactSlots, &worker.ExportSlots); err != nil {
			return nil, err
		}
		worker.Roles = strings.Split(roles, ",")
		worker.ExpiresAt = expires.UTC().Format(time.RFC3339Nano)
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}

type hostedJobBacklogSample struct {
	at      time.Time
	kinds   []JobKindBacklog
	scaling JobScalingConfig
}

type hostedJobRecommendationSample struct {
	at      time.Time
	kinds   map[hostedJobKind]hostedJobRecommendation
	signals CompactionSignals
}

type hostedJobSampling struct {
	jobs           atomic.Pointer[hostedJobBacklogSample]
	activeFiles    atomic.Pointer[hostedActiveFileSample]
	recommendation atomic.Pointer[hostedJobRecommendationSample]
	stop           context.CancelFunc
	done           chan struct{}
}

type hostedActiveFileSample struct {
	at        time.Time
	counts    map[string]int64
	debt      map[string]CompactionDebt
	totalDebt CompactionDebt
}

func describeFileInventory(inventory map[string]lakeapi.HostedFileInventory, at time.Time) hostedActiveFileSample {
	sample := hostedActiveFileSample{at: at, counts: make(map[string]int64, len(inventory)), debt: make(map[string]CompactionDebt, len(inventory))}
	for project, files := range inventory {
		sample.counts[project] = files.ActiveFiles
		sample.debt[project] = CompactionDebt{Files: files.DebtFiles, Bytes: files.DebtBytes}
		sample.totalDebt.Files += files.DebtFiles
		sample.totalDebt.Bytes += files.DebtBytes
	}
	return sample
}

func (s *Service) startHostedJobSampling(lifetime context.Context) {
	sampling := &s.hosted.jobSampling
	if s.metrics != nil {
		s.metrics.hostedJobs = sampling
	}
	ctx, stop := context.WithCancel(lifetime)
	sampling.stop = stop
	sampling.done = make(chan struct{})
	go func() {
		defer close(sampling.done)
		ticker := time.NewTicker(hostedJobSampleInterval)
		defer ticker.Stop()
		var model hostedCompactionModel
		for ctx.Err() == nil {
			s.sampleHostedJobBacklog(ctx, &model)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (s *Service) stopHostedJobSampling() {
	if sampling := &s.hosted.jobSampling; sampling.stop != nil {
		sampling.stop()
		<-sampling.done
	}
}

func (s *Service) sampleHostedJobBacklog(parent context.Context, model *hostedCompactionModel) {
	sampling := &s.hosted.jobSampling
	scaling := s.hosted.jobScaling
	ctx, cancel := context.WithTimeout(parent, instanceProbeTimeout)
	queue := hostedJobQueue{control: s.control}
	backlog, queueErr := queue.backlog(ctx)
	cancel()
	if queueErr == nil {
		at := time.Now()
		sampling.jobs.Store(&hostedJobBacklogSample{at: at, kinds: describeJobBacklog(backlog, at, nil), scaling: scaling})
	}
	ctx, cancel = context.WithTimeout(parent, hostedFileSampleTimeout)
	inventory, fileErr := s.lake.HostedFileInventory(ctx)
	cancel()
	if fileErr != nil {
		return
	}
	files := describeFileInventory(inventory, time.Now())
	sampling.activeFiles.Store(&files)
	if queueErr != nil {
		return
	}
	ctx, cancel = context.WithTimeout(parent, instanceProbeTimeout)
	defer cancel()
	workers, err := s.hostedWorkerRoles(ctx)
	if err != nil {
		return
	}
	var retired map[string]int64
	if history := model.window(files.at); len(history) > 0 {
		retired, err = queue.directFilesRetired(ctx, history[0].files.at, files.at)
		if err != nil {
			return
		}
	}
	var compact hostedJobBacklog
	for _, item := range backlog {
		if item.Kind == hostedJobCompact {
			compact = item
		}
	}
	demand, signals := model.recommend(hostedCompactionObservation{files: files, runners: countHostedCompactionRunners(workers)}, retired, compact)
	recommendations := recommendHostedJobRunners(backlog, scaling.SlotsPerRunner, scaling.ExportSlotsPerRunner, scaling.MaxRunners, float64(scaling.PostgresStatementsPerSecond), demand)
	sampling.recommendation.Store(&hostedJobRecommendationSample{at: files.at, kinds: recommendations, signals: signals})
}

func (m *operationalMetrics) appendHostedJobGauges(gauges []observability.Gauge) []observability.Gauge {
	var queueAt, filesAt, recommendationAt float64
	if m.hostedJobs == nil {
		return gauges
	}
	if sample := m.hostedJobs.jobs.Load(); sample != nil {
		queueAt = float64(sample.at.Unix())
		gauges = append(gauges,
			observability.Gauge{Name: "porcupine_jobs_slots_per_runner", Value: float64(sample.scaling.SlotsPerRunner)},
			observability.Gauge{Name: "porcupine_jobs_export_slots_per_runner", Value: float64(sample.scaling.ExportSlotsPerRunner)},
			observability.Gauge{Name: "porcupine_jobs_max_recommended_runners", Value: float64(sample.scaling.MaxRunners)},
			observability.Gauge{Name: "porcupine_jobs_postgres_statements_per_second_budget", Value: float64(sample.scaling.PostgresStatementsPerSecond)},
		)
		for _, kind := range sample.kinds {
			label := []observability.Label{{Name: "kind", Value: kind.Kind}}
			gauges = append(gauges,
				observability.Gauge{Name: "porcupine_jobs_configured_slots", Value: float64(kind.ConfiguredSlots), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_pending", Value: float64(kind.Pending), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_running", Value: float64(kind.Running), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_oldest_pending_seconds", Value: kind.OldestPendingSeconds, Labels: label},
				observability.Gauge{Name: "porcupine_jobs_arrivals_per_minute", Value: kind.ArrivalsPerMinute, Labels: label},
				observability.Gauge{Name: "porcupine_jobs_completions_per_minute", Value: kind.CompletionsPerMinute, Labels: label},
				observability.Gauge{Name: "porcupine_jobs_mean_unit_duration_seconds", Value: kind.MeanUnitDurationSeconds, Labels: label},
			)
		}
	}
	if sample := m.hostedJobs.recommendation.Load(); sample != nil {
		recommendationAt = float64(sample.at.Unix())
		gauges = append(gauges,
			observability.Gauge{Name: "porcupine_jobs_current_runners", Value: float64(sample.signals.CurrentRunners)},
			observability.Gauge{Name: "porcupine_jobs_compaction_files_retired_per_runner_minute", Value: sample.signals.FilesRetiredPerRunnerMinute},
			observability.Gauge{Name: "porcupine_jobs_compaction_debt_growth_files_per_minute", Value: sample.signals.DebtGrowthFilesPerMinute},
			observability.Gauge{Name: "porcupine_jobs_compaction_debt_growth_bytes_per_minute", Value: sample.signals.DebtGrowthBytesPerMinute},
		)
		for kind, recommendation := range sample.kinds {
			label := []observability.Label{{Name: "kind", Value: string(kind)}}
			gauges = append(gauges,
				observability.Gauge{Name: "porcupine_jobs_recommended_runners", Value: float64(recommendation.Runners), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_uncapped_runners", Value: float64(recommendation.UncappedRunners), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_postgres_runner_cap", Value: float64(recommendation.PostgresCap), Labels: label},
			)
			reason := recommendation.CapReason
			if reason == "" {
				reason = "none"
			}
			gauges = append(gauges, observability.Gauge{Name: "porcupine_jobs_runner_cap_reason", Value: 1,
				Labels: []observability.Label{{Name: "kind", Value: string(kind)}, {Name: "reason", Value: reason}}})
		}
	}
	if sample := m.hostedJobs.activeFiles.Load(); sample != nil {
		filesAt = float64(sample.at.Unix())
		total := []observability.Label{{Name: "scope", Value: "total"}}
		gauges = append(gauges,
			observability.Gauge{Name: "porcupine_jobs_compaction_debt_files", Value: float64(sample.totalDebt.Files), Labels: total},
			observability.Gauge{Name: "porcupine_jobs_compaction_debt_bytes", Value: float64(sample.totalDebt.Bytes), Labels: total},
		)
		for project, debt := range sample.debt {
			label := []observability.Label{{Name: "project_id", Value: project}}
			gauges = append(gauges,
				observability.Gauge{Name: "porcupine_jobs_compaction_debt_files", Value: float64(debt.Files), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_compaction_debt_bytes", Value: float64(debt.Bytes), Labels: label},
			)
		}
		for project, count := range sample.counts {
			gauges = append(gauges, observability.Gauge{Name: "porcupine_jobs_active_files", Value: float64(count),
				Labels: []observability.Label{{Name: "project_id", Value: project}}})
		}
	}
	return append(gauges,
		observability.Gauge{Name: "porcupine_jobs_sample_timestamp_seconds", Value: queueAt},
		observability.Gauge{Name: "porcupine_jobs_active_files_sample_timestamp_seconds", Value: filesAt},
		observability.Gauge{Name: "porcupine_jobs_recommendation_sample_timestamp_seconds", Value: recommendationAt})
}
