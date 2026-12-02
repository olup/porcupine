package lake

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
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
	set := newLiveInput(t, key.ProjectID, "$set", "unchanged-set", "anon", `{"$set":{"plan":"trial"}}`)
	newLink := newLiveInput(t, key.ProjectID, "$identify", "new-link", "person", `{"$anon_distinct_id":"second-anon"}`)
	ignored := newLiveInput(t, key.ProjectID, "$identify", "ignored-identify", "anon", `{"$anon_distinct_id":"other"}`)
	base := []string{"current_events", "heads"}
	withLink := append(slices.Clone(base), "identity_links")
	withProfileAndLink := append(slices.Clone(withLink), "identity_profiles")
	var checkpoint NativeEffectCheckpoint
	var profileVersion, newLinkVersion uint64
	snapshotVersions := make(map[string]int64)
	for _, tc := range []struct {
		batchID string
		input   LiveCommitInput
		tables  []string
	}{
		{"page", page, base},
		{"identify", identify, withProfileAndLink},
		{"repeat-identify", repeat, base},
		{"unchanged-set", set, base},
		{"new-link", newLink, withLink},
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
			profileVersion = uint64(ids.ids[0])
		case "new-link":
			newLinkVersion = uint64(ids.ids[0])
		}
		if tc.input.Identity != nil {
			snapshotVersions[tc.batchID] = ids.ids[0]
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
	if err != nil || gotProfile != profileVersion || gotLink != profileVersion || traits != `{"plan":"trial"}` {
		t.Fatalf("profile version = %d, link version = %d, traits = %q, err = %v", gotProfile, gotLink, traits, err)
	}
	var linkedTo string
	err = project.DB.QueryRowContext(ctx, `SELECT identified_id,version FROM lake.identity_links WHERE anonymous_id='second-anon'`).Scan(&linkedTo, &gotLink)
	if err != nil || linkedTo != "person" || gotLink != newLinkVersion {
		t.Fatalf("new link = %q @ %d, err = %v", linkedTo, gotLink, err)
	}
	for _, tc := range []struct {
		uuid, target, traits string
		links                []IdentityLinkSnapshot
	}{
		{"repeat-identify", "person", `{"plan":"trial"}`, []IdentityLinkSnapshot{{AnonymousID: "anon", IdentifiedID: "person", Version: strconv.FormatUint(profileVersion, 10)}}},
		{"unchanged-set", "person", `{"plan":"trial"}`, nil},
		{"new-link", "person", `{"plan":"trial"}`, []IdentityLinkSnapshot{{AnonymousID: "second-anon", IdentifiedID: "person", Version: strconv.FormatUint(newLinkVersion, 10)}}},
		{"ignored-identify", "", `{}`, nil},
	} {
		var raw string
		if err := project.DB.QueryRowContext(ctx, `SELECT identity_snapshot FROM lake.current_events WHERE uuid=?`, tc.uuid).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var snapshot nativeLiveIdentitySnapshot
		if err := json.Unmarshal([]byte(raw), &snapshot); err != nil {
			t.Fatal(err)
		}
		traits, err := json.Marshal(snapshot.Traits)
		if err != nil || string(traits) != tc.traits || snapshot.Version != strconv.FormatInt(snapshotVersions[tc.uuid], 10) ||
			snapshot.IdentifiedID != tc.target || snapshot.Identified != (tc.target != "") || !slices.Equal(snapshot.Links, tc.links) {
			t.Fatalf("%s snapshot = %s, err = %v", tc.uuid, raw, err)
		}
	}
}

func TestDuckLakeS3SharedPostgresLiveUnchangedSetTakesImportOwnership(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	writer, reader, _ := directLiveTestStores(t)
	ctx := t.Context()
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	for _, mode := range []string{"direct", "duckdb"} {
		t.Run(mode, func(t *testing.T) {
			key := ProjectWriteKey{SourceID: writer.Config.SharedSourceID, ProjectID: mode + "-import-ownership"}
			scope, err := reader.InitializeHostedProject(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			group := acquireDirectLiveTestGroup(t, coordinator, key)
			session := group.Session(key)
			if err := reader.AdvanceWriteFence(ctx, session.Fence(scope.StreamID)); err != nil {
				t.Fatal(err)
			}
			person := func(version uint64, properties string) importer.Row {
				row := nativeImportRow(key.ProjectID, event.NewID(), "$set", "person")
				row.Kind = "persons"
				row.Person = importer.Person{InternalID: "archived-person", IdentifiedID: "person", PersonVersion: version, MappingVersion: 1, Properties: json.RawMessage(properties)}
				return row
			}
			const archived = `{"plan":"trial"}`
			first := nativeImportInput(t, reader, scope, "persons", "people", ImportFileCheckpoint{}, "bytes", person(1, archived))
			imported := commitNativeImport(t, reader, session, first)
			if imported.AcceptedImport != 1 {
				t.Fatalf("seed import = %+v", imported)
			}
			checkpoint := NativeEffectCheckpoint{Sequence: imported.Sequence, Fingerprint: imported.ProofFingerprint}
			stager := directLiveTestStagerFunc(func(context.Context, SelectedLiveEffects) (StagedLiveEffects, error) {
				return StagedLiveEffects{PlanID: "no-outputs"}, nil
			})
			var ownerVersion uint64
			for i, name := range []string{"adopt", "repeat"} {
				live := newLiveInput(t, key.ProjectID, "$set", name, "person", `{"$set":{"plan":"trial"}}`)
				live.AdmittedAt = writer.liveCommitTime()
				batch := LiveCommitBatch{ID: name, TenantID: first.TenantID, Scope: scope, Inputs: []LiveCommitInput{live}}
				ids := reserveDirectLiveTestIDs(t, session, batch)
				var result LiveCommitResult
				var err error
				if mode == "direct" {
					outcomes, stats := writer.CommitDirectLiveGroup(ctx, group, []DirectLiveMember{{
						Session: session, Batch: batch, Reservation: ids, Stager: stager, Checkpoint: checkpoint, Authorize: authorizeDirectLiveTest,
					}})
					result, err = outcomes[0].Result, outcomes[0].Err
					if want := int64(3 - i); err == nil && stats.AttemptedPUTs != want {
						t.Fatalf("%s wrote %d objects, want %d", name, stats.AttemptedPUTs, want)
					}
				} else {
					result, err = commitNativeLiveTest(ctx, reader, session, batch, ids, stager, checkpoint)
				}
				committed, ok := result.(CommittedLiveBatch)
				if err != nil || !ok || !committed.Fresh {
					t.Fatalf("%s result = %#v, err = %v", name, result, err)
				}
				checkpoint = NativeEffectCheckpoint{Sequence: committed.Evidence.Sequence, Fingerprint: committed.Evidence.ProofFingerprint}
				if i == 0 {
					ownerVersion = uint64(ids.ids[0])
				}
			}
			second := nativeImportInput(t, reader, scope, "persons", "people", imported.Import.Next, "bytes", person(2, `{"plan":"archived"}`))
			protected := commitNativeImport(t, reader, session, second)
			if protected.AcceptedImport != 0 || protected.Import.Delta.Ignored != 1 {
				t.Fatalf("later import = %+v", protected.Import)
			}
			project, release, err := reader.LeaseProject(ctx, key.ProjectID)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			var version uint64
			var traits string
			var identified bool
			err = project.DB.QueryRowContext(ctx, `SELECT version,traits,is_identified FROM lake.identity_profiles WHERE identified_id='person'`).Scan(&version, &traits, &identified)
			if err != nil || version != ownerVersion || traits != archived || identified {
				t.Fatalf("adopted profile = %d, %s, %v, err = %v", version, traits, identified, err)
			}
		})
	}
}
