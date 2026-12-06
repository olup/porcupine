package lake

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

// A merge that happens after compaction must affect every historical event,
// including events addressed by different anonymous IDs. The sibling project
// has identical IDs but must not inherit the selected project's links.
func TestDuckLakeS3SharedPostgresPersonLayoutRetroactiveIdentity(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	writer, _, config := openSharedNativeStores(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	selected := newCompactionTestProject(t, writer, config.SharedSourceID, "person-layout-selected")
	sibling := newCompactionTestProject(t, writer, config.SharedSourceID, "person-layout-sibling")
	checkpoints := map[string]NativeEffectCheckpoint{}
	commit := func(scope HostedProjectScope, sequence int, inputs ...LiveCommitInput) {
		t.Helper()
		group := acquireDirectLiveTestGroup(t, coordinator, scope.Key)
		defer releaseDirectLiveTestGroup(t, group)
		fence := group.Session(scope.Key).Fence(scope.StreamID)
		batch := LiveCommitBatch{Scope: scope, ID: fmt.Sprintf("layout-%d", sequence), TenantID: "tenant", Inputs: inputs}
		ids := make([]int64, len(inputs))
		for i := range inputs {
			ids[i] = int64(1000 + sequence*10 + i)
			batch.Inputs[i].AdmittedAt = writer.liveCommitTime()
		}
		reservation := EventIDReservation{fence: fence, batchID: batch.ID, ids: ids}
		result, err := commitDirectLiveTest(ctx, writer, group, batch, reservation, &liveProofStager{objects: writer.Remote, attempt: fence.AcquisitionID}, checkpoints[scope.Key.ProjectID])
		committed, ok := result.(CommittedLiveBatch)
		if err != nil || !ok || !committed.Fresh || committed.Evidence.AcceptedLive != int64(len(inputs)) {
			t.Fatalf("commit %s/%d: %#v, %v", scope.Key.ProjectID, sequence, result, err)
		}
		checkpoints[scope.Key.ProjectID] = NativeEffectCheckpoint{Sequence: committed.Evidence.Sequence, Fingerprint: committed.Evidence.ProofFingerprint}
	}
	input := func(scope HostedProjectScope, name, uuid, actor, date, properties string) LiveCommitInput {
		t.Helper()
		in := newLiveInput(t, scope.Key.ProjectID, name, uuid, actor, properties)
		in.Event.Timestamp = date
		return in
	}
	for _, scope := range []HostedProjectScope{selected, sibling} {
		commit(scope, 1, input(scope, "page_viewed", "start", "anon-a", "2026-01-05T00:00:00Z", `{}`))
		commit(scope, 2, input(scope, "signup", "middle", "anon-b", "2026-01-05T00:01:00Z", `{}`))
		commit(scope, 3, input(scope, "purchase", "end", "person", "2026-01-05T00:02:00Z", `{}`))
		plan := compactionTestPlan(t, writer, scope, "current_events", "1")
		assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	}

	baseline := openQueryOwnedRound7Reader(t, config, false)
	owned := openQueryOwnedRound7Reader(t, config, true)
	limits := DefaultQueryExecutionLimits()
	limits.TimeRange = &QueryTimeRange{From: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}
	limits.Timeout = 30 * time.Second
	queries := []queryOwnedRound7Query{
		{name: "distinct", statement: `SELECT count(DISTINCT nullif(person_id,'')) AS people FROM events`},
		{name: "detail", statement: `SELECT uuid,distinct_id,person_id,person_properties FROM events ORDER BY uuid`},
		{name: "person breakdown", statement: `SELECT person_id,count(*) AS total FROM events GROUP BY person_id ORDER BY person_id`},
	}
	for _, q := range queryOwnedRound7Workload(t) {
		if q.name == "funnel three steps" || q.name == "retention" {
			queries = append(queries, q)
		}
	}
	check := func(scope HostedProjectScope, distinct, converted string, indexed bool) {
		t.Helper()
		project := scope.Key.ProjectID
		if err := owned.store.refreshQueryOwnedMetadata(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := owned.store.awaitQueryOwnedManifest(ctx, project); err != nil {
			t.Fatal(err)
		}
		for _, q := range queries {
			want, err := baseline.Query(ctx, project, q.statement, q.params, limits)
			if err != nil {
				t.Fatalf("native %s/%s: %v", project, q.name, err)
			}
			var trace queryOwnedRound7Trace
			got, err := owned.Query(WithHostedQueryTrace(ctx, trace.mark), project, q.statement, q.params, limits)
			if err != nil || !trace.has("query_owned_metadata_hit") || (got.Rows != want.Rows || !reflect.DeepEqual(got.Meta, want.Meta) || !reflect.DeepEqual(got.Data, want.Data)) {
				t.Fatalf("owned %s/%s: %v, phases=%v, difference=%s", project, q.name, err, trace.phases, queryOwnedRound7Difference(want, got))
			}
			if q.name == "funnel three steps" && (len(got.Data) != 1 || string(got.Data[0]["converted"]) != converted) {
				t.Fatalf("%s: funnel=%v, want converted=%s", project, got.Data, converted)
			}
			if q.name == "distinct" {
				if len(got.Data) != 1 || string(got.Data[0]["people"]) != distinct {
					t.Fatalf("%s: distinct=%v, want %s", project, got.Data, distinct)
				}
				if indexed && !trace.has("query_owned_person_index") {
					t.Fatalf("%s did not read the indexed person template: %v", project, trace.phases)
				}
			}
		}
	}
	check(selected, `"3"`, `"0"`, true)
	check(sibling, `"3"`, `"0"`, true)
	// These controls land in February, outside the January window. Their
	// identity effects still apply retroactively to the January files.
	commit(selected, 4,
		input(selected, "$identify", "identify-a", "person", "2026-02-01T00:00:00Z", `{"$anon_distinct_id":"anon-a","$set":{"plan":"paid"}}`),
		input(selected, "$identify", "identify-b", "person", "2026-02-01T00:00:01Z", `{"$anon_distinct_id":"anon-b"}`))
	check(selected, `"1"`, `"1"`, true)
	check(sibling, `"3"`, `"0"`, true)
	// A late event is unindexed, but resolves to the same person as the
	// previously compacted historical rows.
	commit(selected, 5, input(selected, "page_viewed", "late", "anon-b", "2026-01-12T00:00:00Z", `{}`))
	check(selected, `"1"`, `"1"`, false)
	writeQueryOwnedRound7(t, ctx, writer, selected.Key.ProjectID, `DELETE FROM lake.current_events WHERE uuid='middle'`)
	check(selected, `"1"`, `"0"`, false)
	check(sibling, `"3"`, `"0"`, true)
	for _, statement := range []string{`SELECT person_idx FROM events`, `SELECT person_bucket FROM events`, `SELECT * FROM temp.main._pc_owned_current_events`} {
		if _, err := owned.Query(ctx, selected.Key.ProjectID, statement, nil, limits); err == nil {
			t.Fatalf("query exposed a private person layout: %s", statement)
		}
	}
}
