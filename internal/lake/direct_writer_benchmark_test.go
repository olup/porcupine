//go:build darwin && direct_writer_benchmark

package lake

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
	identityapi "github.com/olup/porcupine/internal/identity"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
)

const directBenchmarkEnabled = "PORCUPINE_MEASURE_DIRECT_WRITER"
const directBenchmarkChild = "PORCUPINE_DIRECT_WRITER_WORKER"
const directBenchmarkSource = "11111111-2222-4333-8444-555555555555"
const directBenchmarkResidentLimit = 12
const directBenchmarkSeedEvents = 64

type directBenchmarkProject struct {
	Scope      HostedProjectScope
	Checkpoint NativeEffectCheckpoint
	NextEvent  int
}

type directBenchmarkWork struct {
	Mode         string
	HostedLimits bool
	AdmittedAt   time.Time
	Events       int
	Projects     []directBenchmarkProject
}

type directBenchmarkSlice struct {
	WorkerCPU   float64                  `json:"worker_cpu_s"`
	Wall        float64                  `json:"wall_s"`
	PeakRSS     int64                    `json:"peak_rss_bytes"`
	Checkpoints []NativeEffectCheckpoint `json:"-"`
}

type directBenchmarkReply struct {
	Stats       directBenchmarkSlice
	Checkpoints []NativeEffectCheckpoint
}

type directBenchmarkSample struct {
	HostedLimits bool                   `json:"hosted_limits,omitempty"`
	Mode         string                 `json:"mode"`
	Projects     int                    `json:"projects"`
	Events       int                    `json:"events_per_project"`
	Delay        int                    `json:"s3_read_delay_ms"`
	Repeat       int                    `json:"repeat"`
	Slices       int                    `json:"slices"`
	Load         float64                `json:"load_average_1m"`
	Postgres     directBenchmarkPGStats `json:"postgres"`
	S3Puts       int64                  `json:"s3_puts"`
	S3Reads      int64                  `json:"s3_reads"`
	directBenchmarkSlice
}

type directBenchmarkStager struct {
	objects *DuckLakeObjectStore
	attempt string
}

func (s directBenchmarkStager) StageLiveEffects(ctx context.Context, selected SelectedLiveEffects) (StagedLiveEffects, error) {
	ref, err := s.objects.PutImmutableEffectObject(ctx, selected.Scope, s.attempt, []byte(`{"outputs":[]}`))
	return StagedLiveEffects{PlanID: "direct-writer-benchmark", Manifest: ref}, err
}

func directBenchmarkBatch(project directBenchmarkProject, count int, admitted time.Time) LiveCommitBatch {
	batch := LiveCommitBatch{
		ID: fmt.Sprintf("batch-%d", project.NextEvent), TenantID: "benchmark-tenant", Scope: project.Scope,
		Inputs: make([]LiveCommitInput, 0, count),
	}
	anchor := admitted.Add(-time.Minute)
	for i := range count {
		at := anchor.Add(time.Duration(project.NextEvent+i) * time.Millisecond).Format(time.RFC3339Nano)
		digest := sha256.Sum256([]byte(at))
		digest[6] = digest[6]&0xf | 0x40
		digest[8] = digest[8]&0x3f | 0x80
		input := LiveCommitInput{AdmittedAt: admitted, Event: event.Event{
			UUID:      fmt.Sprintf("%x-%x-%x-%x-%x", digest[:4], digest[4:6], digest[6:8], digest[8:10], digest[10:16]),
			ProjectID: project.Scope.Key.ProjectID, Event: "page", DistinctID: fmt.Sprintf("visitor-%d", i%100),
			Properties: json.RawMessage(`{"page":"/pricing","plan":"team"}`), Context: json.RawMessage(`{}`), Timestamp: at, ReceivedAt: at,
		}}
		if i == 0 {
			input.Event.Event, input.Event.DistinctID, input.Event.Properties = "$identify", "", json.RawMessage(`{}`)
			input.Identity = &identityapi.Command{
				Operation: identityapi.Identify, Anonymous: fmt.Sprintf("anon-%d", project.NextEvent),
				Target: fmt.Sprintf("person-%d", project.NextEvent), Set: json.RawMessage(`{"plan":"team"}`), SetOnce: json.RawMessage(`{}`),
			}
		}
		batch.Inputs = append(batch.Inputs, input)
	}
	return batch
}

func directBenchmarkStore(t *testing.T, dsn string, storage DuckLakeS3Config) *DuckLakeStore {
	t.Helper()
	store, err := NewDuckLake(DuckLakeConfig{
		Hosted: true, Directory: t.TempDir(), PostgresURL: dsn, SharedSourceID: directBenchmarkSource,
		S3: &storage, MaxOpenProjects: directBenchmarkResidentLimit, DisableCleanup: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	return store
}

func directBenchmarkControl(t *testing.T, dsn string) (*sql.DB, *PostgresProjectCoordinator) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal("could not configure benchmark control database")
	}
	t.Cleanup(func() { _ = db.Close() })
	cfg := DefaultProjectCoordinatorConfig()
	cfg.MaxConcurrent = 4
	coordinator, err := NewPostgresProjectCoordinator(db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return db, coordinator
}

func directBenchmarkNative(ctx context.Context, store *DuckLakeStore, coordinator *PostgresProjectCoordinator, batch LiveCommitBatch, prior NativeEffectCheckpoint) (NativeEffectCheckpoint, error) {
	session, err := coordinator.Acquire(ctx, batch.Scope.Key)
	if err != nil {
		return NativeEffectCheckpoint{}, err
	}
	var result LiveCommitResult
	err = session.RunNative(ctx, func(ctx context.Context) error {
		scope, err := store.LookupHostedProjectExisting(ctx, batch.Scope.Key)
		if err != nil {
			return err
		}
		if scope != batch.Scope {
			return ErrProjectWriteFenceStale
		}
		ids, err := session.ReserveEventIDs(ctx, batch.Scope.StreamID, batch.ID, len(batch.Inputs))
		if err != nil {
			return err
		}
		fence := session.Fence(batch.Scope.StreamID)
		stager := directBenchmarkStager{objects: store.Remote, attempt: fence.AcquisitionID}
		result, err = store.CommitLiveFromCheckpoint(ctx, fence, batch, ids, stager, prior, func(ctx context.Context, commit func() error) error {
			session.operations.Lock()
			err := session.checkPhysicalSession(ctx)
			session.operations.Unlock()
			if err != nil {
				return err
			}
			return commit()
		}, nil)
		return err
	})
	if err = errors.Join(err, session.Release()); err != nil {
		return NativeEffectCheckpoint{}, err
	}
	return directBenchmarkCheckpoint(batch, prior, result)
}

func directBenchmarkCheckpoint(batch LiveCommitBatch, prior NativeEffectCheckpoint, result LiveCommitResult) (NativeEffectCheckpoint, error) {
	committed, ok := result.(CommittedLiveBatch)
	if !ok || !committed.Fresh || committed.Evidence.Scope != batch.Scope ||
		committed.Evidence.OperationID != batch.ID || committed.Evidence.AcceptedLive != int64(len(batch.Inputs)) ||
		committed.Evidence.Sequence != prior.Sequence+1 || committed.Evidence.ProofFingerprint == "" {
		return NativeEffectCheckpoint{}, fmt.Errorf("%s: unexpected committed evidence %T, accepted %d, sequence %d",
			batch.Scope.Key.ProjectID, result, committed.Evidence.AcceptedLive, committed.Evidence.Sequence)
	}
	return NativeEffectCheckpoint{Sequence: committed.Evidence.Sequence, Fingerprint: committed.Evidence.ProofFingerprint}, nil
}

// The benchmark uses disposable loopback fixtures, and measures the workers in
// subprocesses so the proxies' CPU and the verification reads stay outside the
// worker measurements. 50/200-project resident samples sum bounded cohorts.
func TestDuckLakeS3SharedPostgresDirectWriterBenchmark(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	if os.Getenv(directBenchmarkEnabled) != "1" {
		t.Skip("set " + directBenchmarkEnabled + "=1")
	}
	repeats := directBenchmarkIntEnv(t, "PORCUPINE_DIRECT_WRITER_REPEATS", 3)
	projectsOnly := directBenchmarkIntEnv(t, "PORCUPINE_DIRECT_WRITER_PROJECTS", 0)
	if projectsOnly != 0 && !slices.Contains([]int{1, 2, 10, 50, 200}, projectsOnly) {
		t.Fatal("invalid benchmark project count")
	}
	modes := []string{"direct", "resident", "cold"}
	if only := os.Getenv("PORCUPINE_DIRECT_WRITER_MODE"); only != "" {
		if !slices.Contains(modes, only) {
			t.Fatal("invalid benchmark mode")
		}
		modes = []string{only}
	}
	hostedLimits := os.Getenv("PORCUPINE_DIRECT_WRITER_HOSTED_LIMITS") == "1"
	if hostedLimits && (len(modes) != 1 || modes[0] != "direct") {
		t.Fatal("hosted limits calibration requires direct-only mode")
	}
	delays := []int{0, 40}
	if os.Getenv("PORCUPINE_DIRECT_WRITER_DELAY_MS") != "" {
		delay := directBenchmarkIntEnv(t, "PORCUPINE_DIRECT_WRITER_DELAY_MS", 0)
		if !slices.Contains(delays, delay) {
			t.Fatal("invalid benchmark S3 read delay")
		}
		delays = []int{delay}
	}
	if repeats == 0 {
		t.Fatal("benchmark needs at least one sample")
	}
	var progress *json.Encoder
	if output := os.Getenv("PORCUPINE_DIRECT_WRITER_SAMPLES"); output != "" {
		file, err := os.Create(output)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		progress = json.NewEncoder(file)
	}
	rawDSN := os.Getenv("PORCUPINE_TEST_POSTGRES_DSN")
	target, err := url.Parse(rawDSN)
	if err != nil || !net.ParseIP(target.Hostname()).IsLoopback() || target.Port() == "" {
		t.Fatal("benchmark requires an isolated, loopback-only PostgreSQL fixture")
	}
	fixture := nativeS3Fixture(t)
	dsn := sharedPostgresDSN(t)
	pg := startDirectBenchmarkPGProxy(t, dsn)
	s3 := startDirectBenchmarkS3Proxy(t, &fixture)
	db, coordinator := directBenchmarkControl(t, dsn)
	if _, err := db.ExecContext(t.Context(), ProjectCoordinatorSchemaV1+`; CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	store := directBenchmarkStore(t, dsn, fixture.storage)
	admitted := time.Now().UTC()
	projectCount := projectsOnly
	if projectCount == 0 {
		projectCount = 202
	}
	projects := make([]directBenchmarkProject, projectCount)
	seed, seedCtx := errgroup.WithContext(t.Context())
	seed.SetLimit(4)
	for i := range projects {
		seed.Go(func() error {
			key := ProjectWriteKey{SourceID: directBenchmarkSource, ProjectID: fmt.Sprintf("project-%03d", i)}
			scope, err := store.InitializeHostedProject(seedCtx, key)
			if err != nil {
				return fmt.Errorf("initialize %s: %w", key.ProjectID, err)
			}
			project := directBenchmarkProject{Scope: scope}
			project.Checkpoint, err = directBenchmarkNative(seedCtx, store, coordinator, directBenchmarkBatch(project, directBenchmarkSeedEvents, admitted), NativeEffectCheckpoint{})
			if err != nil {
				return fmt.Errorf("seed %s: %w", key.ProjectID, err)
			}
			project.NextEvent = directBenchmarkSeedEvents
			projects[i] = project
			return nil
		})
	}
	if err := seed.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	for _, delay := range delays {
		for run := range repeats {
			for _, n := range []int{1, 10, 50, 200, 2} {
				if projectsOnly != 0 && projectsOnly != n {
					continue
				}
				active, events := projects[:n], 25
				if n == 2 {
					active, events = projects[len(projects)-2:], 3000
				}
				for idx := range modes {
					mode := modes[(run+idx)%len(modes)]
					work := directBenchmarkWork{Mode: mode, HostedLimits: hostedLimits, AdmittedAt: admitted, Events: events, Projects: active}
					sample := runDirectBenchmark(t, work, run, delay, pg, s3, fixture.storage)
					for i := range active {
						active[i].Checkpoint = sample.Checkpoints[i]
						active[i].NextEvent += events
					}
					raw, err := json.Marshal(sample)
					if err != nil {
						t.Fatal(err)
					}
					t.Logf("direct-writer-sample %s", raw)
					if progress != nil {
						if err := progress.Encode(sample); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
		}
	}
}

func directBenchmarkIntEnv(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		t.Fatalf("%s must be a nonnegative integer", name)
	}
	return n
}

func runDirectBenchmark(t *testing.T, work directBenchmarkWork, run, delay int, pg *directBenchmarkPGProxy, s3 *directBenchmarkS3Proxy, storage DuckLakeS3Config) directBenchmarkSample {
	t.Helper()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDirectWriterBenchmarkWorker$")
	child.Env = append(os.Environ(), directBenchmarkChild+"=1", "PORCUPINE_TEST_POSTGRES_DSN="+pg.dsn,
		"PORCUPINE_TEST_DUCKLAKE_S3_PREFIX="+storage.Prefix, "PORCUPINE_TEST_DUCKLAKE_S3_ENDPOINT="+storage.Endpoint,
		"PORCUPINE_TEST_DUCKLAKE_S3_CA_CERT_FILE=")
	stdin, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	child.Stderr = &stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = stdin.Close()
		_ = child.Process.Kill()
		_ = child.Wait()
	}()
	if err := json.NewEncoder(stdin).Encode(work); err != nil {
		t.Fatal(err)
	}
	out := bufio.NewReader(stdout)
	fail := func(line string, err error) {
		_ = stdin.Close()
		rest, _ := io.ReadAll(out)
		_ = child.Wait()
		target, _ := url.Parse(pg.dsn)
		password, _ := target.User.Password()
		log := strings.NewReplacer(password, "[redacted]", storage.AccessKeyID, "[redacted]", storage.SecretAccessKey, "[redacted]").Replace(line + string(rest) + stderr.String())
		t.Fatalf("%s %d projects × %d events, repeat %d, %d ms delay: %v\n%s", work.Mode, len(work.Projects), work.Events, run, delay, err, log)
	}
	result := directBenchmarkSample{Mode: work.Mode, HostedLimits: work.HostedLimits, Events: work.Events, Projects: len(work.Projects), Delay: delay, Repeat: run, Load: directBenchmarkLoadAverage()}
	for group := range slices.Chunk(work.Projects, directBenchmarkSliceSize(work)) {
		line, err := out.ReadString('\n')
		if err != nil || line != "ready\n" {
			fail(line, err)
		}
		s3.delay.Store(int64(time.Duration(delay) * time.Millisecond))
		beforePG, beforePuts, beforeReads := pg.snapshot(), s3.puts.Load(), s3.reads.Load()
		if _, err := stdin.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		line, err = out.ReadString('\n')
		s3.delay.Store(0)
		var reply directBenchmarkReply
		if err != nil || json.Unmarshal([]byte(line), &reply) != nil || len(reply.Checkpoints) != len(group) {
			fail(line, err)
		}
		postgres := pg.snapshot().subtract(beforePG)
		if postgres.Statements == 0 || postgres.RoundTrips == 0 {
			t.Fatalf("no PostgreSQL commands recorded: %+v", postgres)
		}
		result.Postgres.Statements += postgres.Statements
		result.Postgres.RoundTrips += postgres.RoundTrips
		result.Postgres.Startups += postgres.Startups
		result.Postgres.CPUNanos += postgres.CPUNanos
		result.Postgres.CPUErrors += postgres.CPUErrors
		result.Postgres.LastError = postgres.LastError
		result.S3Puts += s3.puts.Load() - beforePuts
		result.S3Reads += s3.reads.Load() - beforeReads
		result.WorkerCPU += reply.Stats.WorkerCPU
		result.Wall += reply.Stats.Wall
		result.PeakRSS = max(result.PeakRSS, reply.Stats.PeakRSS)
		result.Checkpoints = append(result.Checkpoints, reply.Checkpoints...)
		result.Slices++
		if _, err := stdin.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := child.Wait(); err != nil {
		fail("", err)
	}
	return result
}

func directBenchmarkSliceSize(work directBenchmarkWork) int {
	if work.Mode == "resident" {
		return directBenchmarkResidentLimit
	}
	return len(work.Projects)
}

func TestDirectWriterBenchmarkWorker(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	if os.Getenv(directBenchmarkChild) != "1" {
		t.Skip("standalone benchmark worker")
	}
	input := bufio.NewReader(os.Stdin)
	header, err := input.ReadBytes('\n')
	var work directBenchmarkWork
	if err != nil || json.Unmarshal(header, &work) != nil || len(work.Projects) == 0 {
		t.Fatal("missing benchmark work")
	}
	storage := DuckLakeS3Config{
		Bucket: os.Getenv("PORCUPINE_TEST_DUCKLAKE_S3_BUCKET"), Prefix: os.Getenv("PORCUPINE_TEST_DUCKLAKE_S3_PREFIX"),
		Endpoint: os.Getenv("PORCUPINE_TEST_DUCKLAKE_S3_ENDPOINT"), Region: os.Getenv("PORCUPINE_TEST_DUCKLAKE_S3_REGION"), UsePathStyle: true,
		AccessKeyID: os.Getenv("PORCUPINE_TEST_DUCKLAKE_S3_ACCESS_KEY_ID"), SecretAccessKey: os.Getenv("PORCUPINE_TEST_DUCKLAKE_S3_SECRET_ACCESS_KEY"),
	}
	dsn := os.Getenv("PORCUPINE_TEST_POSTGRES_DSN")
	store := directBenchmarkStore(t, dsn, storage)
	if work.HostedLimits {
		store.SharedCatalog.SetMaxIdleConns(DirectLivePrepareWorkers)
	}
	_, coordinator := directBenchmarkControl(t, dsn)
	for projects := range slices.Chunk(work.Projects, directBenchmarkSliceSize(work)) {
		batches := make([]LiveCommitBatch, len(projects))
		for i, project := range projects {
			batches[i] = directBenchmarkBatch(project, work.Events, work.AdmittedAt)
			if work.Mode == "resident" {
				_, release, err := store.leaseHostedProjectExisting(t.Context(), project.Scope.Key.ProjectID)
				if err != nil {
					t.Fatal(err)
				}
				release()
			}
		}
		fmt.Println("ready")
		directBenchmarkWait(t, input)
		var before, after unix.Rusage
		if err := unix.Getrusage(unix.RUSAGE_SELF, &before); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		checkpoints := make([]NativeEffectCheckpoint, len(projects))
		if work.Mode == "direct" {
			if err := directBenchmarkGrouped(t.Context(), store, coordinator, batches, projects, checkpoints, work.HostedLimits); err != nil {
				t.Fatalf("group after %s: %v", time.Since(start), err)
			}
			if len(store.Projects) != 0 {
				t.Fatal("direct writer opened a project DuckDB engine")
			}
		} else {
			native, ctx := errgroup.WithContext(t.Context())
			native.SetLimit(4)
			for i, batch := range batches {
				native.Go(func() error {
					var err error
					checkpoints[i], err = directBenchmarkNative(ctx, store, coordinator, batch, projects[i].Checkpoint)
					if err != nil {
						return fmt.Errorf("native %s: %w", batch.Scope.Key.ProjectID, err)
					}
					return nil
				})
			}
			if err := native.Wait(); err != nil {
				t.Fatal(err)
			}
		}
		wall := time.Since(start)
		if err := unix.Getrusage(unix.RUSAGE_SELF, &after); err != nil {
			t.Fatal(err)
		}
		reply := directBenchmarkReply{Stats: directBenchmarkSlice{
			WorkerCPU: float64(after.Utime.Nano()-before.Utime.Nano()+after.Stime.Nano()-before.Stime.Nano()) / 1e9,
			Wall:      wall.Seconds(), PeakRSS: after.Maxrss,
		}, Checkpoints: checkpoints}
		if err := json.NewEncoder(os.Stdout).Encode(reply); err != nil {
			t.Fatal(err)
		}
		directBenchmarkWait(t, input)
	}
}

func directBenchmarkWait(t *testing.T, input *bufio.Reader) {
	t.Helper()
	if signal, err := input.ReadByte(); err != nil || signal != 1 {
		t.Fatalf("benchmark synchronization failed: %v", err)
	}
}

type directBenchmarkS3Proxy struct {
	delay atomic.Int64
	puts  atomic.Int64
	reads atomic.Int64
}

func startDirectBenchmarkS3Proxy(t *testing.T, fixture *duckLakeS3Fixture) *directBenchmarkS3Proxy {
	t.Helper()
	target, err := url.Parse(fixture.storage.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	counts := &directBenchmarkS3Proxy{}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = fixture.client.Options().HTTPClient.(*http.Client).Transport
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			counts.puts.Add(1)
		case http.MethodGet, http.MethodHead:
			counts.reads.Add(1)
			if delay := time.Duration(counts.delay.Load()); delay > 0 {
				timer := time.NewTimer(delay)
				defer timer.Stop()
				select {
				case <-timer.C:
				case <-r.Context().Done():
					return
				}
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	fixture.storage.Endpoint, fixture.storage.CACertFile = server.URL, ""
	return counts
}
