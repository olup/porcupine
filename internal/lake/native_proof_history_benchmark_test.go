package lake

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/olup/porcupine/internal/event"
)

// Run with the isolated shared PostgreSQL and Silo fixtures, on an otherwise
// idle runner.
func TestDuckLakeS3SharedPostgresNativeProofHistoryPerformance(t *testing.T) {
	t.Parallel()
	if os.Getenv("PORCUPINE_TEST_NATIVE_PROOF_BENCH") != "1" {
		t.Skip("enable the opt-in comparative performance run")
	}
	fixture, requests, getBytes := countedNativeProofS3(t)
	dsn := sharedPostgresDSN(t)
	control, coordinator := nativeFenceControl(t)
	if _, err := control.ExecContext(t.Context(), `CREATE SEQUENCE IF NOT EXISTS shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	config := DuckLakeConfig{PostgresURL: dsn, SharedSourceID: event.NewID(), S3: &fixture.storage, MemoryLimitMB: 128, Threads: 1, MaxOpenProjects: 1, DisableCleanup: true}

	for _, rows := range []int64{4096, 65536, 262144} {
		t.Run(fmt.Sprintf("proofs_%d", rows), func(t *testing.T) {
			ctx := t.Context()
			config.Directory = t.TempDir()
			store, err := NewDuckLake(config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			})
			key := ProjectWriteKey{config.SharedSourceID, fmt.Sprintf("proof-history-%d", rows)}
			scope, err := store.InitializeHostedProject(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			session := acquireFenceSession(t, coordinator, key)
			fence := session.Fence(scope.StreamID)
			if err := store.AdvanceWriteFence(ctx, fence); err != nil {
				t.Fatal(err)
			}
			p, release, err := store.LeaseProject(ctx, key.ProjectID)
			if err != nil {
				t.Fatal(err)
			}
			defer release()

			const tenant = "benchmark-tenant"
			at := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
			store.liveClock = func() time.Time { return at }
			seedHostedProofHistory(t, store.SharedCatalog, scope, fence, tenant, at, rows, nil)
			var files int
			if err := p.DB.QueryRowContext(ctx, `SELECT count(*) FROM ducklake_list_files('lake','native_commit_proofs')`).Scan(&files); err != nil || files != 0 {
				t.Fatalf("expected no proof Parquet files, got %d: %v", files, err)
			}
			t.Logf("fixture proofs=%d parquet_files=%d", rows, files)

			measure := func(operation string, sample int, run func()) {
				t.Helper()
				beforeRequests, beforeBytes := requests.Load(), getBytes.Load()
				start := time.Now()
				run()
				t.Logf("proof_bench proofs=%d parquet_files_at_start=%d op=%s sample=%d elapsed_us=%d s3_requests=%d s3_get_response_bytes=%d",
					rows, files, operation, sample, time.Since(start).Microseconds(), requests.Load()-beforeRequests, getBytes.Load()-beforeBytes)
			}
			pending := func(after, ack int64, proof NativeCommitEvidence) {
				t.Helper()
				page, err := store.PendingNativeEffects(ctx, scope, after, 2)
				if err != nil || page.AcknowledgedThrough != ack {
					t.Fatal(page, err)
				}
				if proof.Sequence == 0 {
					if len(page.Evidence) != 0 || page.NativeHighWater != after {
						t.Fatal(page)
					}
				} else if len(page.Evidence) != 1 || page.NativeHighWater != proof.Sequence || page.Evidence[0].ProofFingerprint != proof.ProofFingerprint {
					t.Fatal(page)
				}
			}
			measure("cold_pending", 0, func() { pending(rows, rows, NativeCommitEvidence{}) })
			for sample := 1; sample <= 8; sample++ {
				previous := rows + int64(sample) - 1
				measure("warm_pending", sample, func() { pending(previous, previous, NativeCommitEvidence{}) })
				batch := LiveCommitBatch{ID: fmt.Sprintf("append-%02d", sample), TenantID: tenant, Scope: scope,
					Inputs: []LiveCommitInput{newLiveInput(t, key.ProjectID, "viewed", event.NewID(), "person", `{}`)}}
				stager := &liveProofStager{objects: store.Remote, attempt: fence.AcquisitionID}
				var proof NativeCommitEvidence
				measure("append", sample, func() {
					result, ok := commitLiveFixture(t, store, session, batch, stager).(CommittedLiveBatch)
					if !ok || !result.Fresh || result.Evidence.Sequence != previous+1 || result.Evidence.Totals[0].Live != previous+1 {
						t.Fatal(result)
					}
					proof = result.Evidence
				})
				measure("pending_after_append", sample, func() { pending(previous, previous, proof) })
				measure("ack", sample, func() {
					if err := store.AcknowledgeNativeEffects(ctx, fence, scope, proof.Sequence); err != nil {
						t.Fatal(err)
					}
				})
				measure("pending_after_ack", sample, func() { pending(proof.Sequence, proof.Sequence, NativeCommitEvidence{}) })
			}
		})
	}
}

func countedNativeProofS3(t *testing.T) (duckLakeS3Fixture, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	fixture := nativeS3Fixture(t)
	target, err := url.Parse(fixture.storage.Endpoint)
	if err != nil || target.Scheme != "http" {
		t.Fatalf("expected the loopback HTTP Silo fixture: %v", err)
	}
	var requests, getBytes atomic.Int64
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.Request.Method == http.MethodGet && response.StatusCode < 300 && response.ContentLength > 0 {
			getBytes.Add(response.ContentLength)
		}
		return nil
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	fixture.storage.Endpoint = server.URL
	return fixture, &requests, &getBytes
}

func seedHostedProofHistory(t *testing.T, db *sql.DB, scope HostedProjectScope, fence ProjectWriteFence, tenant string, at time.Time, count int64, operationID func(int64) string) {
	t.Helper()
	if operationID == nil {
		operationID = func(sequence int64) string { return fmt.Sprintf("retained-%08d", sequence) }
	}
	ctx := t.Context()
	day := at.UTC().Format("2006-01-02T00:00:00Z")
	records := pgx.CopyFromSlice(int(count), func(i int) ([]any, error) {
		sequence := int64(i) + 1
		operation := operationID(sequence)
		evidence := NativeCommitEvidence{
			Kind: NativeCommitLive, Scope: scope, TenantID: tenant, Sequence: sequence, OperationID: operation,
			InputFingerprint: nativeDigest([]byte(operation)), FenceEpoch: fence.Epoch,
			AccountedAt: at, AcceptedLive: 1, Effects: StagedLiveEffects{PlanID: "benchmark-seed"},
			Totals: []NativeSourceTotals{{Day: day, Revision: sequence, Live: sequence}},
		}
		fingerprint, err := nativeEvidenceFingerprint(evidence)
		if err != nil {
			return nil, err
		}
		evidence.ProofFingerprint = fingerprint
		raw, err := json.Marshal(evidence)
		if err != nil {
			return nil, err
		}
		return []any{scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, nativeProofVersion, sequence, operation,
			evidence.InputFingerprint, fingerprint, string(evidence.Kind), string(raw), day, sequence, int64(0)}, nil
	})
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Raw(func(raw any) error {
		tx, err := raw.(*stdlib.Conn).Conn().Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		n, err := tx.CopyFrom(ctx, pgx.Identifier{"pc_native_hosted_proofs"}, []string{
			"source_id", "project_id", "stream_id", "proof_version", "effect_seq", "operation_id",
			"input_fingerprint", "proof_fingerprint", "kind", "evidence_json", "day", "accepted_live", "accepted_import",
		}, records)
		if err != nil {
			return err
		}
		if n != count {
			return fmt.Errorf("seeded %d of %d proofs", n, count)
		}
		result, err := tx.Exec(ctx, `UPDATE pc_native_hosted_streams
SET generation=generation+1,next_effect_seq=$4,ack_effect_seq=$4,tenant_id=$5
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND next_effect_seq=0`,
			scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, count, tenant)
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return fmt.Errorf("proof benchmark expected one empty stream, updated %d", result.RowsAffected())
		}
		return tx.Commit(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []int64{1, count} {
		proof, err := readHostedProofAt(ctx, conn, scope, expected)
		if err != nil || proof.Sequence != expected {
			t.Fatal(proof, err)
		}
	}
}
