//go:build benchload

package porcupine

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/ingest"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

const BenchLoadConfigPath = "/var/lib/porcupine-bench/private/porcupine.json"

// ValidateBenchLoadConfig deliberately accepts only the disposable OVH fixture.
// Keep the same guard at the product adapter boundary as at the test command.
func ValidateBenchLoadConfig(path string, cfg Config) error {
	if path != BenchLoadConfigPath || cfg.Profile != ProfileHosted || cfg.Shared == nil || cfg.DuckLake == nil || !cfg.DuckLake.Hosted {
		return errors.New("bulk load requires the designated hosted benchmark configuration")
	}
	validDB := func(raw string) bool {
		u, err := url.Parse(raw)
		return err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") &&
			u.Host == "10.77.13.11:5432" && u.Path == "/porcupine" && u.User != nil &&
			u.User.Username() == "porcupine" && (u.RawQuery == "" || u.RawQuery == "sslmode=disable") && u.Fragment == ""
	}
	if !validDB(cfg.Shared.DatabaseURL) || !validDB(cfg.DuckLake.PostgresURL) || cfg.Shared.DatabaseURL != cfg.DuckLake.PostgresURL {
		return errors.New("bulk load requires designated benchmark PostgreSQL database")
	}
	s3 := cfg.DuckLake.S3
	if s3 == nil || !regexp.MustCompile("^porcupine-loadtest-bench-[a-z0-9]{6,32}$").MatchString(s3.Bucket) ||
		s3.Region != "gra" || s3.Endpoint != "https://s3.gra.io.cloud.ovh.net" || s3.Prefix != "fixture" {
		return errors.New("bulk load requires designated benchmark S3 bucket and fixture prefix")
	}
	if cfg.NativeBackup != nil || cfg.Exports != nil || (cfg.ImportSource != nil && (cfg.ImportSource.S3 != nil || cfg.ImportSource.Directory != "" || (cfg.ImportSource.Store != "" && cfg.ImportSource.Store != "s3"))) || cfg.Auth != nil && cfg.Auth.Mode == "external" {
		return errors.New("bulk load requires the default benchmark auxiliary providers")
	}
	return nil
}

type BenchLoader struct {
	service  *Service
	projects [2]string
	source   string
}

func OpenBenchLoader(ctx context.Context, path string, cfg Config, projects [2]string, scratch string) (*BenchLoader, error) {
	if err := ValidateBenchLoadConfig(path, cfg); err != nil {
		return nil, err
	}
	if projects[0] == "" || projects[1] == "" || projects[0] == projects[1] {
		return nil, errors.New("bulk load requires two explicit heavy project IDs")
	}
	control, err := sql.Open("pgx", cfg.Shared.DatabaseURL)
	if err != nil {
		return nil, errors.New("benchmark control database unavailable")
	}
	defer control.Close()
	for index, id := range projects {
		var found string
		err := control.QueryRowContext(ctx, `SELECT p.id FROM projects p JOIN tenants t ON t.id=p.tenant_id
WHERE p.id=$1 AND p.name=$2 AND p.ingestion_mode='mixed' AND t.name='heavy-bench'`, id, fmt.Sprintf("heavy-%d", index+1)).Scan(&found)
		if err != nil || found != id {
			return nil, errors.New("designated heavy benchmark project unavailable")
		}
	}
	// Do not open a production-style admission journal or change worker settings.
	// Only this process uses scratch, buffered admission (never invoked), and
	// disabled compaction/cleanup/owned query cache.
	cfg.DBPath = ""
	cfg.AcceptanceMode = AcceptanceModeBuffered
	cfg.HostedLiveWriter = HostedLiveWriterDirect
	cfg.MetricsEnabled = true
	lake := *cfg.DuckLake
	lake.Directory = scratch
	lake.MaintenanceInterval = 24 * time.Hour
	lake.DisableCleanup = true
	disabled := false
	lake.QueryOwnedMetadata = &disabled
	cfg.DuckLake = &lake
	service, err := Open(cfg)
	if err != nil {
		return nil, classifyBenchLoadError("open hosted service", err)
	}
	service.hosted.maintenance.stop()
	<-service.hosted.maintenance.done
	service.hosted.stopRecovery()
	<-service.hosted.recoveryDone
	// Live commits themselves still acquire the normal project coordinator and
	// check publication/recovery state, including prior native evidence.
	return &BenchLoader{service: service, projects: projects, source: service.hosted.native.Config.SharedSourceID}, nil
}

func (b *BenchLoader) Close() error {
	return classifyBenchLoadError("close hosted service", b.service.Close())
}

// Metrics reports only fixed-name writer measurements and their numeric
// totals, not arbitrary service logs or metadata.
func (b *BenchLoader) Metrics() map[string]float64 {
	var buffer bytes.Buffer
	b.service.metrics.Registry.Write(&buffer, nil)
	totals := make(map[string]float64)
	for _, line := range strings.Split(buffer.String(), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		metric, _, _ := strings.Cut(fields[0], "{")
		switch metric {
		case "porcupine_direct_live_phase_duration_seconds_sum", "porcupine_direct_live_phase_duration_seconds_count",
			"porcupine_direct_live_phase_timeouts_total", "porcupine_direct_live_fallbacks_total",
			"porcupine_flush_phase_duration_seconds_sum", "porcupine_flush_phase_duration_seconds_count",
			"porcupine_direct_live_parquet_bytes_total", "porcupine_direct_live_puts_total",
			"porcupine_direct_live_catalog_statements_total", "porcupine_direct_live_cycles_total":
			if value, err := strconv.ParseFloat(fields[1], 64); err == nil {
				totals[fields[0]] = value
			}
		}
	}
	return totals
}

func benchLoadOperation(project int, start int64, count int) string {
	return fmt.Sprintf("live-bench-heavy-v1-%d-%012d-%06d", project, start, count)
}

// Resume accepts only contiguous batches published by this fixture version.
// Old simulated arrivals may have left the product's bounded recent-UUID index;
// never overwrite or re-segment a previously committed range.
func (b *BenchLoader) Resume(ctx context.Context, project int) (int64, error) {
	if project < 1 || project > 2 {
		return 0, errors.New("invalid heavy project ordinal")
	}
	id := b.projects[project-1]
	pending, err := b.pendingPublication(ctx, id)
	if err != nil {
		return 0, err
	}
	if pending {
		if _, err := b.recoverAttempt(ctx, id, nil); err != nil {
			return 0, err
		}
		pending, err = b.pendingPublication(ctx, id)
		if err != nil {
			return 0, err
		}
		if pending {
			return 0, errors.New("native effects still pending after reconciliation")
		}
	}
	rows, err := b.service.control.QueryContext(ctx, `SELECT operation_id,kind,(evidence_json::jsonb->>'AcceptedLive')::bigint,(evidence_json::jsonb->>'AcceptedImport')::bigint
FROM pc_native_hosted_proofs WHERE source_id=$1 AND project_id=$2 ORDER BY effect_seq`, b.source, id)
	if err != nil {
		return 0, classifyBenchLoadError("read resume cursor", err)
	}
	defer rows.Close()
	var offset int64
	for rows.Next() {
		var operation, kind string
		var accepted, imported int64
		if err := rows.Scan(&operation, &kind, &accepted, &imported); err != nil {
			return 0, classifyBenchLoadError("read resume proof", err)
		}
		if kind != "live" || accepted <= 0 || accepted > 100000 || imported != 0 || operation != benchLoadOperation(project, offset, int(accepted)) {
			return 0, errors.New("heavy project has unexpected or noncontiguous native history; restore its original seed")
		}
		offset += accepted
	}
	if err := rows.Err(); err != nil {
		return 0, classifyBenchLoadError("read resume proofs", err)
	}
	return offset, nil
}

// Native acknowledgement may intentionally lag the last published commit.
// The pipeline effect checkpoint is the actual publication cursor.
func (b *BenchLoader) pendingPublication(ctx context.Context, id string) (bool, error) {
	var pending bool
	err := b.service.control.QueryRowContext(ctx, `SELECT h.next_effect_seq<>coalesce(p.sequence,0)
OR coalesce(p.proof_sha,'')<>coalesce(e.proof_fingerprint,'')
FROM pc_native_hosted_streams h
LEFT JOIN pipeline_effect_streams p ON p.source_id=h.source_id AND p.project_id=h.project_id AND p.catalog_id=h.catalog_id AND p.stream_id=h.stream_id
LEFT JOIN pc_native_hosted_proofs e ON e.source_id=h.source_id AND e.project_id=h.project_id AND e.stream_id=h.stream_id AND e.effect_seq=h.next_effect_seq
WHERE h.source_id=$1 AND h.project_id=$2`, b.source, id).Scan(&pending)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, classifyBenchLoadError("read stream checkpoint", err)
	}
	return pending, nil
}

// A retry may change the batch's boundaries only after the same normal
// successor-fence protocol used by the production flusher before splitting:
// reconcile durable effects and resolve the exact previous batch fingerprint.
var ErrBenchLoadRetry = errors.New("retry after proven absence")

func (b *BenchLoader) recoverAttempt(ctx context.Context, id string, attempt *acceptance.FlushBatch) (bool, error) {
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	f := b.service.hosted.flusher
	key := lakeapi.ProjectWriteKey{SourceID: b.source, ProjectID: id}
	session, err := f.coordinator.Acquire(work, key)
	if err != nil {
		return false, classifyBenchLoadError("acquire recovery session", err)
	}
	var committed bool
	err = f.runActiveHostedProject(work, session, id, func(ctx context.Context) error {
		var tenant string
		if err := f.publisher.control.QueryRowContext(ctx, `SELECT tenant_id FROM projects WHERE id=$1`, id).Scan(&tenant); err != nil {
			return err
		}
		scope, err := f.native.LookupHostedProjectExisting(ctx, key)
		if err != nil {
			return err
		}
		fence := session.Fence(scope.StreamID)
		if err := f.native.AdvanceRecoveryFence(ctx, fence); err != nil {
			return err
		}
		if err := f.reconcileHostedWrites(ctx, session, scope, fence, tenant); err != nil {
			return err
		}
		if attempt == nil {
			return nil
		}
		seq, hash, err := f.publisher.checkpoint(ctx, scope, tenant)
		if err != nil {
			return err
		}
		committed, err = f.native.PublishedLiveBatch(ctx, fence, hostedLiveCommitBatch(scope, *attempt, tenant),
			lakeapi.NativeEffectCheckpoint{Sequence: seq, Fingerprint: hash})
		return err
	})
	if err := errors.Join(err, session.Release()); err != nil {
		return false, classifyBenchLoadError("reconcile native attempt", err)
	}
	return committed, nil
}

func benchLoadRetryable(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, acceptance.ErrNativeFlushTimeout) ||
		errors.Is(err, acceptance.ErrFlushDeferred) || errors.Is(err, lakeapi.ErrProjectWriteBusy) ||
		errors.Is(err, lakeapi.ErrDirectBufferBusy)
}

// BenchLoad converts the deterministic native protocol records using the actual
// metadata and identity validation path. Historical simulated receipt times
// keep the 48h direct writer index representative of a long-running fixture;
// durable numeric IDs still come from the coordinator, heads and proof.
func (b *BenchLoader) BenchLoad(ctx context.Context, project int, start int64, messages []ingest.Message) error {
	if project < 1 || project > 2 || start < 0 || len(messages) == 0 || len(messages) > 100000 {
		return errors.New("invalid bulk load batch")
	}
	id := b.projects[project-1]
	batch := acceptance.FlushBatch{
		ID: benchLoadOperation(project, start, len(messages)), ProjectID: id,
		Events: make([]acceptance.BufferedEvent, 0, len(messages)),
	}
	for i, message := range messages {
		if message.MessageID != fmt.Sprintf("heavy-v1-%d-%012d", project, start+int64(i)) {
			return errors.New("noncontiguous fixture message IDs")
		}
		input, err := message.Normalize("native")
		if err != nil {
			return errors.New("invalid fixture event")
		}
		at, err := time.Parse(time.RFC3339Nano, input.Timestamp)
		if err != nil {
			return errors.New("invalid fixture timestamp")
		}
		admitted := at.Add(time.Second)
		properties, err := json.Marshal(input.Properties)
		if err != nil {
			return errors.New("invalid fixture properties")
		}
		e := eventapi.Event{
			ProjectID: id, Event: input.Event, DistinctID: input.DistinctID,
			Timestamp: at.Format(time.RFC3339Nano), ReceivedAt: admitted.Format(time.RFC3339Nano), Properties: properties,
		}
		if err := prepareIngestionMetadata(&e, input.Metadata, "native"); err != nil {
			return errors.New("invalid fixture provenance")
		}
		validated, err := acceptance.ValidateInput(e)
		if err != nil {
			return errors.New("invalid fixture identity command")
		}
		batch.Events = append(batch.Events, acceptance.BufferedEvent{Input: validated, AdmittedAt: admitted})
	}
	// Call the same native direct flusher as normal capture, including its
	// product fallback, without any request handling or journal.
	results := b.service.hosted.flusher.FlushLiveGroup(ctx, []acceptance.FlushBatch{batch})
	if len(results) != 1 {
		return errors.New("invalid bulk load flush response")
	}
	if err := results[0]; err != nil {
		committed, recoveryErr := b.recoverAttempt(ctx, id, &batch)
		if recoveryErr != nil {
			return recoveryErr
		}
		if !committed {
			classified := classifyBenchLoadError("flush native batch", err)
			if benchLoadRetryable(err) {
				return fmt.Errorf("%w: %s", ErrBenchLoadRetry, classified)
			}
			return classified
		}
	}
	var accepted int64
	err := b.service.control.QueryRowContext(ctx, `SELECT (evidence_json::jsonb->>'AcceptedLive')::bigint FROM pc_native_hosted_proofs
WHERE source_id=$1 AND project_id=$2 AND operation_id=$3 AND kind='live'`, b.source, id, batch.ID).Scan(&accepted)
	if err != nil || accepted != int64(len(messages)) {
		return errors.New("native batch proof does not account for every fixture record")
	}
	return nil
}

// Expose only bounded labels, not errors embedding driver connection strings,
// SQL arguments, credentials, endpoints, or payload contents.
func classifyBenchLoadError(stage string, err error) error {
	if err == nil {
		return nil
	}
	raw := strings.ToLower(err.Error())
	reason := "unknown"
	for _, pair := range [][2]string{
		{"deadline", "deadline"}, {"timeout", "timeout"}, {"out of memory", "memory"},
		{"deferred", "deferred"}, {"busy", "busy"}, {"permission", "authorization"},
		{"fenc", "fenced"}, {"conflict", "conflict"}, {"not supported", "unsupported"},
		{"does not exist", "missing"}, {"invalid", "invalid"}, {"failed", "failed"},
	} {
		if strings.Contains(raw, pair[0]) {
			reason = pair[1]
			break
		}
	}
	return errors.New(stage + ": " + reason)
}
