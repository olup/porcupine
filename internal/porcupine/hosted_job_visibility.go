package porcupine

import (
	"context"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/observability"
)

const hostedJobSampleInterval = time.Minute

type JobKindBacklog struct {
	Kind                 string  `json:"kind" doc:"Background job kind. The jobs role executes compact and export units."`
	ConfiguredSlots      int64   `json:"configured_slots" doc:"Configured dedicated slots advertised by unexpired worker incarnations. Excludes older workers that did not advertise per-kind capacity; may be paused or busy."`
	Pending              int64   `json:"pending" doc:"Pending units, including expired running leases and units waiting for retry."`
	Running              int64   `json:"running" doc:"Units with an unexpired running lease."`
	OldestPendingSeconds float64 `json:"oldest_pending_seconds" doc:"Age of the oldest pending unit in seconds, or zero for an empty backlog."`
}

type HostedWorkerRoles struct {
	IncarnationID string   `json:"incarnation_id" doc:"Active worker process incarnation ID."`
	Roles         []string `json:"roles" doc:"Enabled roles for this process."`
	ExpiresAt     string   `json:"expires_at" doc:"UTC lease expiry. An expired worker is omitted; the lease is not a liveness guarantee."`
}

type JobBacklog struct {
	CheckedAt   string              `json:"checked_at" doc:"UTC time of the backlog check."`
	Kinds       []JobKindBacklog    `json:"kinds" doc:"Instance-wide queue counts by job kind."`
	ActiveFiles map[string]int64    `json:"active_files" doc:"Data-file counts by project ID, across all ready non-deleted catalogs. Excludes retired data files and delete files."`
	Workers     []HostedWorkerRoles `json:"workers" doc:"Process incarnations with unexpired leases and their configured roles."`
}

type JobBacklogOutput struct{ Body JobBacklog }

func describeJobBacklog(backlog []hostedJobBacklog, at time.Time) []JobKindBacklog {
	kinds := make([]JobKindBacklog, 0, len(backlog))
	for _, kind := range backlog {
		result := JobKindBacklog{Kind: string(kind.Kind), ConfiguredSlots: kind.ConfiguredSlots, Pending: kind.Pending, Running: kind.Running}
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
	bounded, cancel := context.WithTimeout(ctx, instanceProbeTimeout)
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
	files, err := s.lake.HostedActiveFileCounts(bounded)
	if err != nil {
		return nil, apierr.New(503, "active file counts unavailable")
	}
	return &JobBacklogOutput{Body: JobBacklog{
		CheckedAt: at.UTC().Format(time.RFC3339Nano), Kinds: describeJobBacklog(backlog, at), ActiveFiles: files, Workers: workers,
	}}, nil
}

func (s *Service) hostedWorkerRoles(ctx context.Context) ([]HostedWorkerRoles, error) {
	rows, err := s.control.QueryContext(ctx, `SELECT incarnation_id,roles,expires_at FROM hosted_worker_incarnations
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
		if err := rows.Scan(&worker.IncarnationID, &roles, &expires); err != nil {
			return nil, err
		}
		worker.Roles = strings.Split(roles, ",")
		worker.ExpiresAt = expires.UTC().Format(time.RFC3339Nano)
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}

type hostedJobBacklogSample struct {
	at    time.Time
	kinds []JobKindBacklog
}

type hostedActiveFileSample struct {
	at     time.Time
	counts map[string]int64
}

func (s *Service) startHostedJobSampling(lifetime context.Context) {
	m := s.metrics
	if m == nil {
		return
	}
	ctx, stop := context.WithCancel(lifetime)
	m.stopSampling = stop
	m.samplingDone = make(chan struct{})
	go func() {
		defer close(m.samplingDone)
		ticker := time.NewTicker(hostedJobSampleInterval)
		defer ticker.Stop()
		for ctx.Err() == nil {
			s.sampleHostedJobBacklog(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (s *Service) stopHostedJobSampling() {
	if m := s.metrics; m != nil && m.stopSampling != nil {
		m.stopSampling()
		<-m.samplingDone
	}
}

func (s *Service) sampleHostedJobBacklog(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, instanceProbeTimeout)
	queue := hostedJobQueue{control: s.control}
	backlog, err := queue.backlog(ctx)
	cancel()
	if err == nil {
		at := time.Now()
		s.metrics.jobs.Store(&hostedJobBacklogSample{at: at, kinds: describeJobBacklog(backlog, at)})
	}
	ctx, cancel = context.WithTimeout(parent, instanceProbeTimeout)
	files, err := s.lake.HostedActiveFileCounts(ctx)
	cancel()
	if err == nil {
		s.metrics.activeFiles.Store(&hostedActiveFileSample{at: time.Now(), counts: files})
	}
}

func (m *operationalMetrics) appendHostedJobGauges(gauges []observability.Gauge) []observability.Gauge {
	var queueAt, filesAt float64
	if sample := m.jobs.Load(); sample != nil {
		queueAt = float64(sample.at.Unix())
		for _, kind := range sample.kinds {
			label := []observability.Label{{Name: "kind", Value: kind.Kind}}
			gauges = append(gauges,
				observability.Gauge{Name: "porcupine_jobs_configured_slots", Value: float64(kind.ConfiguredSlots), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_pending", Value: float64(kind.Pending), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_running", Value: float64(kind.Running), Labels: label},
				observability.Gauge{Name: "porcupine_jobs_oldest_pending_seconds", Value: kind.OldestPendingSeconds, Labels: label})
		}
	}
	if sample := m.activeFiles.Load(); sample != nil {
		filesAt = float64(sample.at.Unix())
		for project, count := range sample.counts {
			gauges = append(gauges, observability.Gauge{Name: "porcupine_jobs_active_files", Value: float64(count),
				Labels: []observability.Label{{Name: "project_id", Value: project}}})
		}
	}
	return append(gauges,
		observability.Gauge{Name: "porcupine_jobs_sample_timestamp_seconds", Value: queueAt},
		observability.Gauge{Name: "porcupine_jobs_active_files_sample_timestamp_seconds", Value: filesAt})
}
