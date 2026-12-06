package lake

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
)

// Replaying a contiguous mixed-month source span must have exactly the same
// semantics as smaller historical commits. In particular, month partitioning
// and occurrence-time sorting must happen after the source-order reducer.
func TestDuckLakeS3SharedPostgresHistoricalPeriodParityAndRecovery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	writer.Config.MemoryLimitMB = DefaultHostedDuckLakeMemoryMB
	reader.Config.MemoryLimitMB = DefaultHostedDuckLakeMemoryMB
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)

	at := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)
	writer.liveClock = func() time.Time { return at }
	reader.liveClock = func() time.Time { return at.Add(time.Hour) }

	buildRows := func(project string) []importer.Row {
		makeRow := func(uuid, name, target, timestamp string) importer.Row {
			r := nativeImportRow(project, uuid, name, target)
			r.Event.Timestamp = timestamp
			return r
		}
		person := func(uuid, id string, version uint64, deleted bool, traits, month string) importer.Row {
			r := makeRow(uuid, "$set", id, month)
			r.Kind = "persons"
			when, err := time.Parse(time.RFC3339Nano, month)
			if err != nil {
				t.Fatal(err)
			}
			r.Person = importer.Person{InternalID: "internal-" + id, IdentifiedID: id, PersonVersion: version, MappingVersion: 1, Timestamp: when, Properties: json.RawMessage(traits), Deleted: deleted}
			return r
		}
		const jan, feb, mar = "2001-01-01T00:00:00Z", "2001-02-01T00:00:00Z", "2001-03-01T00:00:00Z"
		rows := []importer.Row{
			makeRow("cross-month", "first-wins", "browser", mar),
			makeRow("invalid-first", "invalid", "browser", mar),
			makeRow("tombstoned", "do-not-resurrect", "browser", jan),
			person("person-target", "target", 1, false, `{"target":true}`, mar),
			person("person-anonymous", "anonymous", 1, false, `{"anonymous":true}`, feb),
			person("person-to-delete", "deleted", 1, false, `{"stale":true}`, mar),
		}
		months := []string{jan, feb, mar}
		for len(rows) < MaxNativeImportBatchRows {
			i := len(rows)
			rows = append(rows, makeRow(fmt.Sprintf("filler-%05d", i), "page", "browser", months[i%len(months)]))
		}
		identify := makeRow("identify-after-span", "$identify", "target", jan)
		identify.Event.Properties = json.RawMessage(`{"$anon_distinct_id":"anonymous","$set":{"must_not_apply":true}}`)
		rows = append(rows,
			makeRow("cross-month", "later-in-source", "browser", jan),
			makeRow("invalid-first", "valid-after-invalid", "browser", feb),
			identify,
			person("delete-person", "deleted", 2, true, `{}`, jan),
			person("stale-person", "deleted", 1, false, `{"stale":true}`, jan),
			makeRow("tombstoned", "still-deleted", "browser", feb),
			makeRow("exception-after-span", "$exception", "browser", feb),
		)
		return rows
	}

	install := func(store *DuckLakeStore, scope HostedProjectScope, prepared *PreparedImportChunk) NativeCommitEvidence {
		t.Helper()
		owner := acquireFenceSession(t, coordinator, scope.Key)
		fence := owner.Fence(scope.StreamID)
		if err := store.AdvanceWriteFence(ctx, fence); err != nil {
			t.Fatal(err)
		}
		got, err := store.CommitPreparedImportChunk(ctx, owner, fence, prepared, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := owner.Release(); err != nil {
			t.Fatal(err)
		}
		return got
	}

	type result struct {
		scope      HostedProjectScope
		outcomes   []ImportRowOutcome
		counts     importer.ImportCounts
		samples    []importer.ImportRowSample
		seedID     int64
		exceptions int64
	}
	run := func(project string, period bool) result {
		t.Helper()
		key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: project}
		scope, err := writer.InitializeHostedProject(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		out := result{scope: scope}
		seed := nativeImportInput(t, writer, scope, "seed", "events", ImportFileCheckpoint{}, "final-bytes", nativeImportRow(project, "tombstoned", "seed", "browser"))
		prepared, err := writer.PrepareImportChunk(ctx, seed)
		if err != nil {
			t.Fatal(err)
		}
		defer prepared.Release()
		seedProof := install(writer, scope, prepared)
		out.seedID = seedProof.Import.Rows[0].EventID
		prepared.Release()

		owner := acquireFenceSession(t, coordinator, key)
		fence := owner.Fence(scope.StreamID)
		if err := writer.AdvanceWriteFence(ctx, fence); err != nil {
			t.Fatal(err)
		}
		mutation := HostedMutationInput{Scope: scope, TenantID: seed.TenantID, MutationID: "delete-seed",
			Deletion: &HostedEventDeletion{Revision: 2, Targets: []HostedEventDeletionTarget{{UUID: "tombstoned"}}}}
		deleted, err := writer.CommitHostedMutation(ctx, fence, mutation)
		if err != nil || deleted.Mutation == nil || deleted.Mutation.ErrorCode != "" {
			t.Fatalf("seed tombstone: %v (%v)", deleted.Mutation, err)
		}
		if err := owner.Release(); err != nil {
			t.Fatal(err)
		}
		rows := buildRows(project)
		step := MaxNativeImportBatchRows
		if period {
			step = len(rows)
		}
		var previous ImportFileCheckpoint
		for start := 0; start < len(rows); start += step {
			end := min(start+step, len(rows))
			phase := "bytes"
			if end == len(rows) {
				phase = "final-bytes"
			}
			input := nativeImportInput(t, writer, scope, "job", "events", previous, phase, rows[start:end]...)
			input.Key.ExpectedEnd = input.Key.Start + int64(end-start)*1024
			if start == 0 {
				input.Candidates[1].InvalidReason = "invalid_metadata"
				input.Candidates[2].InvalidReason = "invalid_metadata" // known tombstone takes precedence
			}
			if period {
				input.Key.PolicyVersion = 2
			}
			prepared, err := writer.PrepareImportChunk(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			defer prepared.Release()
			store := writer
			var scratch []string
			if period {
				months := map[string]bool{}
				for _, f := range prepared.files {
					if f.table.name != "current_events" {
						continue
					}
					if f.scratchPath == "" || len(f.data) != 0 || len(f.partitions) != 2 {
						t.Fatal("period canonical object not staged by month on scratch", f.path)
					}
					scratch = append(scratch, f.scratchPath)
					months[f.partitions[0]+"/"+f.partitions[1]] = true
				}
				if len(months) != 3 {
					t.Fatal("period files do not cover occurrence months", months)
				}
				// Interrupt installation after immutable PUTs. The metadata
				// transaction must not publish a proof or consume the upload ledger.
				abandoned := prepared.upload
				var count int
				if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1 AND state='uploaded'`, abandoned.attempt).Scan(&count); err != nil || count != len(abandoned.keys) || count == 0 {
					t.Fatal("missing uploaded attempt before retry", count, err)
				}
				owner := acquireFenceSession(t, coordinator, key)
				fence := owner.Fence(scope.StreamID)
				if err := writer.AdvanceWriteFence(ctx, fence); err != nil {
					t.Fatal(err)
				}
				schema := SharedNativeSchema(scope.CatalogID)
				if _, err := writer.SharedCatalog.ExecContext(ctx, `CREATE FUNCTION `+schema+`.reject_period_install() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'interrupted period install'; END $$;
CREATE TRIGGER reject_period_install BEFORE INSERT ON `+schema+`.ducklake_snapshot FOR EACH ROW EXECUTE FUNCTION `+schema+`.reject_period_install()`); err != nil {
					t.Fatal(err)
				}
				if _, err := writer.CommitPreparedImportChunk(ctx, owner, fence, prepared, nil); err == nil {
					t.Fatal("interrupted period installed successfully")
				}
				if _, err := writer.SharedCatalog.ExecContext(ctx, `DROP TRIGGER reject_period_install ON `+schema+`.ducklake_snapshot; DROP FUNCTION `+schema+`.reject_period_install()`); err != nil {
					t.Fatal(err)
				}
				if err := owner.Release(); err != nil {
					t.Fatal(err)
				}
				page, err := reader.PendingNativeEffects(ctx, scope, deleted.Sequence, 1)
				if err != nil || page.NativeHighWater != deleted.Sequence || len(page.Evidence) != 0 {
					t.Fatal("interrupted period published a proof", err)
				}
				if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1 AND state='uploaded'`, abandoned.attempt).Scan(&count); err != nil || count != len(abandoned.keys) {
					t.Fatal("interrupted period lost uploaded inventory", count, err)
				}
				// The next worker creates a new attempt, not a new logical chunk.
				prepared.Release()
				for _, path := range scratch {
					if _, err := os.Stat(path); !os.IsNotExist(err) {
						t.Fatal("abandoned period leaked scratch object", path, err)
					}
				}
				store = reader
				prepared, err = store.PrepareImportChunk(ctx, input)
				if err != nil {
					t.Fatal(err)
				}
				defer prepared.Release()
				if prepared.upload.attempt == abandoned.attempt {
					t.Fatal("retry reused abandoned physical attempt")
				}
			}
			proof := install(store, scope, prepared)
			prepared.Release()
			out.outcomes = append(out.outcomes, proof.Import.Rows...)
			out.exceptions += proof.AcceptedExceptions
			previous = proof.Import.Next
			if period {
				var version, proofBytes int
				if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT proof_version,octet_length(evidence_json) FROM pc_native_hosted_proofs WHERE source_id=$1 AND project_id=$2 AND operation_id=$3`, key.SourceID, key.ProjectID, input.Key.ID()).Scan(&version, &proofBytes); err != nil || version != 2 || proofBytes >= 1<<20 || proofBytes <= 0 {
					t.Fatal("period proof not stored compactly", version, proofBytes, err)
				}
				// Lose the successful installation response as well. A fresh
				// fence on the old worker must recover the exact original proof.
				replayed, err := writer.PrepareImportChunk(ctx, input)
				if err != nil {
					t.Fatal(err)
				}
				defer replayed.Release()
				if len(replayed.upload.keys) != 0 {
					t.Fatal("committed chunk uploaded again on replay")
				}
				got := install(writer, scope, replayed)
				replayed.Release()
				if !reflect.DeepEqual(got, proof) {
					t.Fatal("retry changed original period proof")
				}
				page, err := writer.PendingNativeEffects(ctx, scope, proof.Sequence-1, 1)
				if err != nil || page.NativeHighWater != proof.Sequence || len(page.Evidence) != 1 || !reflect.DeepEqual(page.Evidence[0], proof) {
					t.Fatal("pending effect recovery changed period proof", err)
				}
			}
		}
		out.counts, out.samples = previous.Counts, previous.Samples
		return out
	}

	legacy := run("legacy-import", false)
	period := run("period-import", true)
	if legacy.counts != period.counts || !reflect.DeepEqual(legacy.samples, period.samples) || period.counts.Rows <= MaxNativeImportBatchRows || period.counts.Duplicates != 3 || period.counts.Invalid != 1 || period.counts.Ignored != 1 || legacy.exceptions != 1 || period.exceptions != 1 {
		t.Fatalf("import counts: legacy=%+v period=%+v", legacy.counts, period.counts)
	}
	if len(legacy.outcomes) != len(period.outcomes) {
		t.Fatal("missing row receipts")
	}
	for _, got := range []result{legacy, period} {
		known := map[string]int64{"tombstoned": got.seedID}
		for i, row := range got.outcomes {
			if row.Counts.Accepted == 1 {
				if known[row.UUID] != 0 || row.EventID <= 0 {
					t.Fatalf("accepted duplicate or missing ID at row %d", i)
				}
				known[row.UUID] = row.EventID
			} else if row.Counts.Duplicates == 1 {
				if row.EventID == 0 || row.EventID != known[row.UUID] {
					t.Fatalf("duplicate receipt changed owner at row %d", i)
				}
			} else if row.EventID != 0 {
				t.Fatalf("unaccepted row %d claimed UUID", i)
			}
		}
	}
	for i, want := range legacy.outcomes {
		got := period.outcomes[i]
		want.EventID, got.EventID = 0, 0
		want.ReceivedAt, got.ReceivedAt = time.Time{}, time.Time{}
		if want != got {
			t.Fatalf("row outcome mismatch at %d: want %+v got %+v", i, want, got)
		}
	}

	read := func(scope HostedProjectScope, query string) []string {
		t.Helper()
		p, release, err := writer.LeaseProject(ctx, scope.Key.ProjectID)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		return directLiveTestRows(t, p.DB, query)
	}
	for _, query := range []string{
		`SELECT to_json(e)::VARCHAR FROM (SELECT uuid,event,distinct_id,properties,timestamp,source_id,message_id,event_type,context,is_imported FROM lake.current_events ORDER BY id) e`,
		`SELECT to_json(h)::VARCHAR FROM (SELECT uuid,is_deleted FROM lake.heads ORDER BY uuid) h`,
		`SELECT to_json(p)::VARCHAR FROM (SELECT identified_id,traits,is_identified FROM lake.identity_profiles ORDER BY identified_id) p`,
		`SELECT to_json(l)::VARCHAR FROM (SELECT anonymous_id,identified_id FROM lake.identity_links ORDER BY anonymous_id) l`,
		`SELECT to_json(s)::VARCHAR FROM (SELECT distinct_id,person_id,person_version,mapping_version,deleted,source_id FROM lake.import_person_state ORDER BY distinct_id) s`,
	} {
		want, got := read(legacy.scope, query), read(period.scope, query)
		if len(want) == 0 || !slices.Equal(want, got) {
			t.Fatalf("different logical tables for %s: legacy rows=%d period rows=%d", query, len(want), len(got))
		}
	}
	if got := read(period.scope, `SELECT event FROM lake.current_events WHERE uuid='cross-month'`); !slices.Equal(got, []string{"first-wins"}) {
		t.Fatal("occurrence month changed the first accepted source row", got)
	}
	if got := read(period.scope, `SELECT event FROM lake.current_events WHERE uuid='invalid-first'`); !slices.Equal(got, []string{"valid-after-invalid"}) {
		t.Fatal("invalid predecessor incorrectly claimed UUID", got)
	}
	if got := read(period.scope, `SELECT identified_id FROM lake.identity_links WHERE anonymous_id='anonymous'`); !slices.Equal(got, []string{"target"}) {
		t.Fatal("identity merge across source spans missing", got)
	}
	if got := read(period.scope, `SELECT traits FROM lake.identity_profiles WHERE identified_id='target'`); !slices.Equal(got, []string{`{"anonymous":true,"target":true}`}) {
		t.Fatal("identity merge did not inherit exactly the archived traits", got)
	}
	if got := read(period.scope, `SELECT traits FROM lake.identity_profiles WHERE identified_id='deleted'`); !slices.Equal(got, []string{"{}"}) {
		t.Fatal("stale person resurrected its tombstone", got)
	}
	if got := read(period.scope, `SELECT count(*)::VARCHAR FROM lake.current_events WHERE uuid='tombstoned'`); !slices.Equal(got, []string{"0"}) {
		t.Fatal("import resurrected deleted event", got)
	}

	// Event-local identity snapshots must survive later source changes. Map
	// snapshot/link versions to their originating UUID to compare both layouts.
	normalizedSnapshots := func(got result) []string {
		versions := map[string]string{}
		for _, r := range got.outcomes {
			if r.Counts.Accepted == 1 {
				versions[strconv.FormatInt(r.EventID, 10)] = r.UUID
			}
		}
		var snapshots []string
		for _, raw := range read(got.scope, `SELECT identity_snapshot FROM lake.current_events WHERE event IN ('$set','$identify') ORDER BY id`) {
			var snapshot nativeLiveIdentitySnapshot
			if err := json.Unmarshal([]byte(raw), &snapshot); err != nil {
				t.Fatal(err)
			}
			snapshot.Version = versions[snapshot.Version]
			if snapshot.Version == "" {
				t.Fatal("snapshot lost original version")
			}
			for i, link := range snapshot.Links {
				snapshot.Links[i].Version = versions[link.Version]
				if snapshot.Links[i].Version == "" {
					t.Fatal("snapshot lost original link version")
				}
			}
			canonical, err := json.Marshal(snapshot)
			if err != nil {
				t.Fatal(err)
			}
			snapshots = append(snapshots, string(canonical))
		}
		return snapshots
	}
	if want, got := normalizedSnapshots(legacy), normalizedSnapshots(period); len(want) == 0 || !slices.Equal(want, got) {
		t.Fatal("period altered event-local identity snapshots", want, got)
	}
}
