package lake

import (
	"maps"
	"testing"
	"time"
)

func TestQueryOwnedIndexedDeltaPublishesWithoutOptionalDictionary(t *testing.T) {
	t.Parallel()
	const project = "selected"
	now := time.Now()
	cache := &queryOwnedMetadata{
		ctx: t.Context(), interval: time.Minute,
		projects: make(map[string]*queryOwnedEntry),
		pending:  make(map[string]*queryOwnedHydration),
	}
	store := &DuckLakeStore{queryOwned: cache, Remote: &DuckLakeObjectStore{Namespace: "fixture/"}}
	// No PostgreSQL connection: optional registry refresh fails, but the
	// already committed exact file delta remains usable by the owned reader.
	scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: "source", ProjectID: project}, StreamID: "stream"}
	scope.CatalogID = SharedNativeCatalogID(scope.Key.SourceID, project)
	before := directSnapshot{id: 5, schemaVersion: 1, nextCatalogID: 3, nextFileID: 7, time: now}
	table := &directTable{id: 1, name: "current_events", path: store.Remote.projectPath(project) + "main/current_events/"}
	oldFile := queryOwnedFile{table: table.name, queryOwnedObject: queryOwnedObject{path: "main/current_events/old.parquet", size: 10}, rows: 2}
	head := hostedQueryHead{scope: scope, snapshot: before.id, witness: before}
	prior := &queryOwnedManifest{
		head: head, files: map[int64]queryOwnedFile{3: oldFile},
		tables: map[string]queryOwnedTable{table.name: {id: table.id, path: table.path}},
		bytes:  oldFile.metadataBytes(), personIndex: map[string]int64{"old": 1}, personBytes: 51,
	}
	initial := &queryOwnedEntry{head: head, manifest: prior, checked: now}
	if err := cache.publishLocked(project, initial); err != nil {
		t.Fatal(err)
	}
	sibling := &queryOwnedEntry{checked: now}
	cache.projects["sibling"] = sibling
	after := before
	after.id++
	after.nextFileID++
	after.time = now.Add(time.Second)
	store.publishQueryOwnedDelta(queryOwnedDelta{
		scope: scope, before: before, after: after,
		writes:  []directFile{{table: table, path: "ducklake-0192d438-4775-7b8f-a5cc-113457906334-person-full-v1-5-period-1.parquet", rows: 2, size: 20}},
		retired: map[int64]string{3: oldFile.path},
	})
	got := cache.get(project)
	if got == nil || got.head.snapshot != after.id || len(got.files) != 1 || got.files[before.nextFileID].rows != 2 {
		t.Fatalf("exact replacement was not immediately published: %+v", got)
	}
	if got.personIndex != nil || got.personBytes != 0 || !got.personRefresh || !cache.projects[project].personRefreshPending() {
		t.Fatal("stale registry survived the delta or retry was not marked")
	}
	if got.files[3].rows != 0 || !maps.Equal(prior.personIndex, map[string]int64{"old": 1}) || prior.files[3].queryOwnedObject != oldFile.queryOwnedObject {
		t.Fatal("publication changed the predecessor")
	}
	if cache.projects[project].generation == initial.generation || cache.projects["sibling"] != sibling {
		t.Fatal("publication did not isolate pin invalidation")
	}
	// A subsequent ordinary capture delta keeps the pending retry and the
	// owned path, without trying to load the registry on the capture path.
	next := after
	next.id++
	next.nextFileID++
	next.time = after.time.Add(time.Second)
	store.publishQueryOwnedDelta(queryOwnedDelta{
		scope: scope, before: after, after: next,
		writes: []directFile{{table: table, path: "late.parquet", rows: 1, size: 5}},
	})
	if got := cache.get(project); got == nil || got.head.snapshot != next.id || len(got.files) != 2 || !got.personRefresh || got.personIndex != nil {
		t.Fatalf("ordinary delta lost the exact fallback or its retry: %+v", got)
	}
}
