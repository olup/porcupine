package lake

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestDuckLakeHostedCorrectionAtomicTargets(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openLakeStorageTest(t, t.TempDir(), 2)
	const project = "project"
	first := lakeStorageProjection(t, project, "first", 1)
	first.OriginalSnapshot = ""
	first.Context = json.RawMessage(`{ "path": "<checkout>" }`)
	second := lakeStorageProjection(t, project, "second", 2)
	second.Revision, second.Imported, second.SourceID = 1, true, "archive"
	deleted := lakeStorageProjection(t, project, "deleted", 3)
	deleted.Revision, deleted.IsDeleted = 1, true
	control := lakeStorageProjection(t, project, "control", 4)
	control.IdentitySnapshot = `{"version":"1"}`
	foreign := lakeStorageProjection(t, "other-project", "foreign", 5)
	foreignFirst := lakeStorageProjection(t, "other-project", first.UUID, 6)
	if err := s.Apply(ctx, []EventProjection{first, second, deleted, control, foreign, foreignFirst}); err != nil {
		t.Fatal(err)
	}
	uuids := []string{first.UUID, second.UUID, deleted.UUID, control.UUID, foreign.UUID, first.UUID}
	load := func() map[string]EventProjection {
		t.Helper()
		heads, err := s.LoadEventProjections(ctx, project, uuids)
		if err != nil || len(heads) != 2 || heads[first.UUID].ID != first.ID || heads[second.UUID].ID != second.ID {
			t.Fatalf("unexpected visible heads: %+v, %v", heads, err)
		}
		return heads
	}
	heads := load()
	const revision = 2
	targets := make([]HostedEventCorrectionTarget, 0, 2)
	for _, uuid := range []string{first.UUID, second.UUID} {
		edited := heads[uuid]
		if edited.OriginalSnapshot == "" {
			var err error
			edited.OriginalSnapshot, err = OriginalSnapshot(edited.Event)
			if err != nil {
				t.Fatal(err)
			}
		}
		edited.Event.Event = "corrected"
		edited.DistinctID = "member"
		edited.Properties = json.RawMessage(`{"cohort":"active"}`)
		edited.Timestamp = "2026-12-13T10:00:00Z"
		edited.Revision = revision
		targets = append(targets, HostedEventCorrectionTarget{Projection: edited})
	}
	input := HostedMutationInput{Scope: HostedProjectScope{Key: ProjectWriteKey{ProjectID: project}}, Correction: &HostedEventCorrection{Revision: revision, Targets: targets}}
	p, release, err := s.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	apply := func(wantCode string, wantError bool) {
		t.Helper()
		if !input.Correction.Valid(project, input.ExpectedRevision) {
			t.Fatal("invalid correction fixture")
		}
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		var staged HostedMutationInput
		if err := json.Unmarshal(body, &staged); err != nil {
			t.Fatal(err)
		}
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		outcome, err := applyHostedMutation(ctx, tx, staged, PreparedLakeProjection{})
		if (err != nil) != wantError || !outcome.valid() || outcome.Deleted || outcome.Revision != revision || outcome.ErrorCode != wantCode || outcome.MatchedCount == nil || *outcome.MatchedCount != len(input.Correction.Targets) {
			t.Fatalf("outcome %+v, error %v, want code %q, error %t", outcome, err, wantCode, wantError)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	apply("head_conflict", false)
	if got := load()[first.UUID]; got.Revision != first.Revision || got.Event.Event != first.Event.Event {
		t.Fatalf("conflicting correction changed first head: %+v", got)
	}
	input.ExpectedRevision, targets[1].ExpectedRevision = second.Revision, second.Revision
	targets[1].Projection.SourceID = "forged"
	apply("head_conflict", true)
	if got := load()[first.UUID]; got.Revision != first.Revision {
		t.Fatalf("immutable metadata failure changed first head: %+v", got)
	}
	targets[1].Projection.SourceID = second.SourceID
	apply("", false)
	corrected := load()
	for _, target := range targets {
		want := target.Projection
		if got := corrected[want.UUID]; !reflect.DeepEqual(got, want) {
			t.Fatalf("corrected head %+v, want %+v", got, want)
		}
	}
	input.ExpectedRevision, input.Correction.Targets = 0, nil
	apply("", false)
}
