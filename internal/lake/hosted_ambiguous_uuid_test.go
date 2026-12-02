package lake

import (
	"errors"
	"testing"
)

func TestDuckLakeHostedMutationRejectsAmbiguousUUID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := openLakeStorageTest(t, t.TempDir(), 2)
	const project = "project"
	existing := lakeStorageProjection(t, project, "repeat", 1)
	existing.Revision = 1
	if err := store.Apply(ctx, []EventProjection{existing}); err != nil {
		t.Fatal(err)
	}
	p, release, err := store.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	repeated := existing.Event
	repeated.ID = 2
	row, err := PrepareLakeProjection(EventProjection{Event: repeated})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := insertCanonicalEvents(ctx, tx, []PreparedLakeProjection{row}); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if _, err := loadEventProjection(ctx, tx, project, existing.UUID); !errors.Is(err, ErrEventHeadAmbiguous) {
		t.Errorf("singular read returned %v, want an ambiguous UUID error", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	edited := existing
	edited.Revision = 2
	edited.Event.Event = "updated"
	for _, mutation := range []HostedMutationInput{
		{Correction: &HostedEventCorrection{Revision: 2, Targets: []HostedEventCorrectionTarget{
			{Projection: edited, ExpectedRevision: 1},
		}}},
		{Deletion: &HostedEventDeletion{Revision: 2, Targets: []HostedEventDeletionTarget{
			{UUID: existing.UUID, ExpectedRevision: 1},
		}}},
	} {
		mutation.Scope.Key.ProjectID = project
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		outcome, err := applyHostedMutation(ctx, tx, mutation, PreparedLakeProjection{})
		if err != nil || outcome.ErrorCode != "head_conflict" {
			t.Errorf("ambiguous target produced %+v and %v, want a head conflict", outcome, err)
		}
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM lake.current_events WHERE uuid=?`, existing.UUID).Scan(&n); err != nil || n != 2 {
			t.Errorf("ambiguous target left %d rows, error %v", n, err)
		}
		tx.Rollback()
	}
}
