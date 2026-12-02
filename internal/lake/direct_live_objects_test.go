package lake

import (
	"context"
	"slices"
	"strings"
	"testing"
)

func TestDuckLakeS3SharedPostgresDirectLiveObjectCounts(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	writer, reader, _ := directLiveTestStores(t)
	ctx := t.Context()
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	key := ProjectWriteKey{SourceID: writer.Config.SharedSourceID, ProjectID: "object-counts"}
	scope, err := reader.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	group := acquireDirectLiveTestGroup(t, coordinator, key)
	session := group.Session(key)
	stager := directLiveTestStagerFunc(func(context.Context, SelectedLiveEffects) (StagedLiveEffects, error) {
		return StagedLiveEffects{PlanID: "no-outputs"}, nil
	})
	page := newLiveInput(t, key.ProjectID, "page", "page", "anon", `{}`)
	identify := newLiveInput(t, key.ProjectID, "$identify", "identify", "person", `{"$anon_distinct_id":"anon","$set":{"plan":"trial"}}`)
	repeat := identify
	repeat.Event.UUID = "repeat-identify"
	ignored := newLiveInput(t, key.ProjectID, "$identify", "ignored-identify", "anon", `{"$anon_distinct_id":"other"}`)
	base := []string{"current_events", "heads", "hosted_write_guard", "live_usage_totals", "native_commit_proofs"}
	withProfile := append(slices.Clone(base), "identity_profiles")
	withLink := append(slices.Clone(withProfile), "identity_links")
	var checkpoint NativeEffectCheckpoint
	var profileVersion, linkVersion uint64
	for _, tc := range []struct {
		batchID string
		input   LiveCommitInput
		tables  []string
	}{
		{"page", page, base},
		{"identify", identify, withLink},
		{"repeat-identify", repeat, withProfile},
		{"ignored-identify", ignored, base},
		{"duplicate", page, nil},
	} {
		tc.input.AdmittedAt = writer.liveCommitTime()
		batch := LiveCommitBatch{ID: tc.batchID, TenantID: "tenant", Scope: scope, Inputs: []LiveCommitInput{tc.input}}
		ids := reserveDirectLiveTestIDs(t, session, batch)
		before := directLiveTestParquetKeys(t, writer, key.ProjectID)
		outcomes, stats := writer.CommitDirectLiveGroup(ctx, group, []DirectLiveMember{{
			Session: session, Batch: batch, Reservation: ids, Stager: stager, Checkpoint: checkpoint, Authorize: authorizeDirectLiveTest,
		}})
		outcome := outcomes[0]
		if outcome.Err != nil {
			t.Fatalf("%s: %v", tc.batchID, outcome.Err)
		}
		if committed, ok := outcome.Result.(CommittedLiveBatch); len(tc.tables) > 0 {
			if !ok || !committed.Fresh || committed.Evidence.Sequence != checkpoint.Sequence+1 {
				t.Fatalf("%s: expected one committed effect, got %#v", tc.batchID, outcome.Result)
			}
			checkpoint = NativeEffectCheckpoint{Sequence: committed.Evidence.Sequence, Fingerprint: committed.Evidence.ProofFingerprint}
		} else if _, ok := outcome.Result.(DuplicateLiveBatch); !ok {
			t.Fatalf("%s: expected duplicate, got %#v", tc.batchID, outcome.Result)
		}
		switch tc.batchID {
		case "identify":
			linkVersion = uint64(ids.ids[0])
		case "repeat-identify":
			profileVersion = uint64(ids.ids[0])
		}
		keys := newDirectLiveTestParquetKeys(t, writer, key.ProjectID, before)
		got := make([]string, len(keys))
		for i, key := range keys {
			path, found := strings.CutPrefix(key, writer.Remote.ProjectPrefix(scope.Key.ProjectID)+"main/")
			if !found || strings.HasSuffix(path, "-delete.parquet") {
				t.Fatalf("%s: unexpected Parquet key %s", tc.batchID, key)
			}
			got[i], _, _ = strings.Cut(path, "/")
		}
		slices.Sort(got)
		want := slices.Clone(tc.tables)
		slices.Sort(want)
		if stats.AttemptedPUTs != int64(len(want)) || !slices.Equal(got, want) {
			t.Fatalf("%s: %d attempts, uploaded %v, want %v", tc.batchID, stats.AttemptedPUTs, got, want)
		}
	}
	project, release, err := reader.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var gotProfile, gotLink uint64
	var traits string
	err = project.DB.QueryRowContext(ctx, `SELECT p.version,l.version,p.traits
FROM lake.identity_profiles p JOIN lake.identity_links l USING(identified_id)
WHERE p.identified_id='person' AND l.anonymous_id='anon'`).Scan(&gotProfile, &gotLink, &traits)
	if err != nil || gotProfile != profileVersion || gotLink != linkVersion || traits != `{"plan":"trial"}` {
		t.Fatalf("profile version = %d, link version = %d, traits = %q, err = %v", gotProfile, gotLink, traits, err)
	}
}
