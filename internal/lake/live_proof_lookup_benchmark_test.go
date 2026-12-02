package lake

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/event"
)

func TestDuckLakeS3SharedPostgresLiveProofLookupPerformance(t *testing.T) {
	t.Parallel()
	if os.Getenv("PORCUPINE_TEST_LIVE_PROOF_LOOKUP_BENCH") != "1" {
		t.Skip("enable the opt-in live proof lookup performance run")
	}
	fixture, requests, getBytes := countedNativeProofS3(t)
	dsn := sharedPostgresDSN(t)
	control, coordinator := nativeFenceControl(t)
	if _, err := control.ExecContext(t.Context(), `CREATE SEQUENCE IF NOT EXISTS shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	const tenant = "benchmark-tenant"
	at := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	config := DuckLakeConfig{PostgresURL: dsn, SharedSourceID: event.NewID(), S3: &fixture.storage, MemoryLimitMB: 128, Threads: 1, MaxOpenProjects: 1, DisableCleanup: true}
	for _, count := range []int64{4096, 65536, 262144} {
		for _, layout := range []struct {
			name   string
			v4Rows int64
			prefix string
		}{
			{name: "v4", v4Rows: count},
			{name: "v7"},
			{name: "mixed_v7", v4Rows: count * 3 / 4},
			{name: "mixed_prefixed_v7", v4Rows: count * 3 / 4, prefix: "live-"},
		} {
			t.Run(fmt.Sprintf("proofs_%d/%s", count, layout.name), func(t *testing.T) {
				ctx := t.Context()
				open := func() *DuckLakeStore {
					t.Helper()
					config := config
					config.Directory = t.TempDir()
					store, err := NewDuckLake(config)
					if err != nil {
						t.Fatal(err)
					}
					store.liveClock = func() time.Time { return at }
					t.Cleanup(func() {
						if err := store.Close(); err != nil {
							t.Error(err)
						}
					})
					return store
				}
				store := open()
				key := ProjectWriteKey{config.SharedSourceID, fmt.Sprintf("proof-lookup-%d-%s", count, layout.name)}
				scope, err := store.InitializeHostedProject(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				session := acquireFenceSession(t, coordinator, key)
				fence := session.Fence(scope.StreamID)
				if err := store.AdvanceWriteFence(ctx, fence); err != nil {
					t.Fatal(err)
				}
				operationID := func(sequence int64) string {
					if layout.name == "v4" || sequence <= layout.v4Rows {
						return event.NewID()
					}
					return layout.prefix + proofBenchmarkV7(at.Add(time.Duration(sequence)*2*time.Second))
				}
				seedHostedProofHistory(t, store.SharedCatalog, scope, fence, tenant, at, count, operationID)
				last, err := readHostedProofAt(ctx, store.SharedCatalog, scope, count)
				if err != nil {
					t.Fatal(err)
				}
				checkpoint := NativeEffectCheckpoint{Sequence: last.Sequence, Fingerprint: last.ProofFingerprint}
				measure := func(operation string, sample int, run func()) {
					t.Helper()
					beforeRequests, beforeBytes := requests.Load(), getBytes.Load()
					start := time.Now()
					run()
					t.Logf("live_proof_bench history=%s proofs=%d v4_rows=%d proof_storage=postgres op=%s sample=%d elapsed_us=%d s3_requests=%d s3_get_response_bytes=%d",
						layout.name, count, layout.v4Rows, operation, sample, time.Since(start).Microseconds(), requests.Load()-beforeRequests, getBytes.Load()-beforeBytes)
				}

				reader := open()
				for sample := 1; sample <= 8; sample++ {
					id := operationID(count + int64(sample))
					measure("miss", sample, func() {
						tx, err := reader.beginHostedBookkeepingRead(ctx)
						if err != nil {
							t.Fatal(err)
						}
						defer tx.Rollback()
						if _, found, err := readHostedProof(ctx, tx, scope, id); found || err != nil {
							t.Fatal(found, err)
						}
					})
				}
				for sample := 1; sample <= 8; sample++ {
					batch := LiveCommitBatch{ID: operationID(count + int64(sample)), Scope: scope, TenantID: tenant,
						Inputs: []LiveCommitInput{newLiveInput(t, key.ProjectID, "viewed", event.NewID(), "person", `{}`)}}
					stager := &liveProofStager{objects: store.Remote, attempt: fence.AcquisitionID}
					measure("append", sample, func() {
						reservation, err := session.ReserveEventIDs(ctx, scope.StreamID, batch.ID, len(batch.Inputs))
						if err != nil {
							t.Fatal(err)
						}
						err = session.RunNative(ctx, func(ctx context.Context) error {
							result, err := store.CommitLiveFromCheckpoint(ctx, fence, batch, reservation, stager, checkpoint, func(_ context.Context, commit func() error) error { return commit() }, nil)
							if err != nil {
								return err
							}
							commit, ok := result.(CommittedLiveBatch)
							if !ok || !commit.Fresh || commit.Evidence.Sequence != checkpoint.Sequence+1 || commit.Evidence.OperationID != batch.ID {
								t.Fatalf("unexpected live outcome: %#v", result)
							}
							checkpoint = NativeEffectCheckpoint{Sequence: commit.Evidence.Sequence, Fingerprint: commit.Evidence.ProofFingerprint}
							return nil
						})
						if err != nil {
							t.Fatal(err)
						}
					})
				}
			})
		}
	}
}

func proofBenchmarkV7(at time.Time) string {
	id := uuid.New()
	var millis [8]byte
	binary.BigEndian.PutUint64(millis[:], uint64(at.UnixMilli()))
	copy(id[:6], millis[2:])
	id[6] = id[6]&0x0f | 0x70
	return id.String()
}
