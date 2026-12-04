package porcupine

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importsource"
)

func TestProjectDeletionCleansCompletedLocalImportWithoutUploadDeadline(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	selected, _ := project(t, s)
	neighbor, _ := project(t, s)
	data := importTestRow("delete-local-source")
	job := finishFormatImport(t, s, selected, adminToken, createFormatImport(t, s, selected, adminToken, "posthog", "selected", data), data)
	other := createFormatImport(t, s, neighbor, adminToken, "posthog", "neighbor", data)
	_, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	importTestPut(t, s, neighbor, other, other.Files[0], adminToken, block, data, 200)
	selectedScope := importTestStored(t, s, selected, job).SourceScope
	otherScope := importTestStored(t, s, neighbor, other).SourceScope
	var deadline int64
	if err := s.db.QueryRow(`SELECT write_deadline_ms FROM import_source_cleanup WHERE project_id=$1`, selected).Scan(&deadline); err != nil || deadline <= s.clock().UnixMilli() {
		t.Fatal("fixture did not retain the upload deadline", deadline, err)
	}
	for range 2 {
		request(t, s, "DELETE", "/api/v1/projects/"+selected, adminToken, "", 204)
	}
	page, err := s.imports.sourceStore.Inventory(t.Context(), selectedScope, "")
	if err != nil || len(page.Artifacts) != 0 {
		t.Fatal("deleted project source remains", page, err)
	}
	page, err = s.imports.sourceStore.Inventory(t.Context(), otherScope, "")
	if err != nil || len(page.Artifacts) != 1 {
		t.Fatal("neighbor source changed", page, err)
	}
	var state string
	var released int
	if err := s.db.QueryRow(`SELECT state,capacity_released FROM import_source_cleanup WHERE project_id=$1`, selected).Scan(&state, &released); err != nil || state != "purged" || released != 1 {
		t.Fatal("source tombstone lost or unsettled", state, released, err)
	}
}

func TestProjectDeletionWaitsForFinalLocalSourceWrite(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	selected, _ := project(t, s)
	neighbor, _ := project(t, s)
	data := importTestRow("last-local-write")
	job := createFormatImport(t, s, selected, adminToken, "posthog", "selected", data)
	scope := importTestStored(t, s, selected, job).SourceScope
	work, finish, err := s.imports.beginImportSourceActivity(t.Context(), selected)
	if err != nil {
		t.Fatal(err)
	}
	peer, finishPeer, err := s.imports.beginImportSourceActivity(t.Context(), neighbor)
	if err != nil {
		finish()
		t.Fatal(err)
	}
	defer finishPeer()
	deleted := make(chan error, 1)
	go func() { deleted <- s.deleteProject(t.Context(), selected) }()
	select {
	case <-work.Done():
	case <-time.After(5 * time.Second):
		finish()
		t.Fatal("deletion did not cancel local source activity")
	}
	select {
	case err := <-deleted:
		finish()
		t.Fatal("deletion passed an unfinished local write", err)
	default:
	}
	// Model a rename already past its cancellation check. Actual return remains
	// covered by the lifecycle ticket, so deletion must inventory this orphan.
	_, err = s.imports.sourceStore.PutImmutable(context.WithoutCancel(work), importsource.Write{Scope: scope, IntentID: "late-return", FileID: job.Files[0].ID, SHA256: importTestSHA(data), Bytes: int64(len(data))}, bytes.NewReader(data))
	finish()
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-deleted:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("drained local deletion did not finish")
	}
	if peer.Err() != nil {
		t.Fatal("neighbor activity was cancelled")
	}
	page, err := s.imports.sourceStore.Inventory(t.Context(), scope, "")
	if err != nil || len(page.Artifacts) != 0 {
		t.Fatal("late local source escaped cleanup", page, err)
	}
}

type asynchronousCleanupStore struct{ importsource.Store }

func TestProjectDrainDoesNotShortenExternalSourceWriteWindow(t *testing.T) {
	t.Parallel()
	m, clock, _ := sourceCleanupManager(t)
	scope := seedCleanupScope(t, m, "external")
	ref := putCleanupSource(t, m, scope, "put")
	deadline := clock.Add(importSourceWriteTimeout)
	if _, err := m.db.Exec(`UPDATE import_source_cleanup SET write_deadline_ms=$1 WHERE project_id=$2`, deadline.UnixMilli(), scope.ProjectID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.db.Exec(`INSERT INTO project_deletions(project_id,completed) VALUES($1,0)`, scope.ProjectID); err != nil {
		t.Fatal(err)
	}
	m.sourceStore = asynchronousCleanupStore{m.sourceStore}
	ctx := context.WithValue(t.Context(), drainedImportSourceProjectKey{}, scope.ProjectID)
	if err := m.cleanupProjectImportSources(ctx, scope.ProjectID); !errors.Is(err, errImportSourceCleanupPending) {
		t.Fatal(err)
	}
	var after int64
	if err := m.db.QueryRow(`SELECT after_ms FROM import_source_cleanup WHERE project_id=$1`, scope.ProjectID).Scan(&after); err != nil || after < deadline.Add(importSourceLateWriteWindow).UnixMilli() {
		t.Fatal("external late-write window shortened", after, err)
	}
	reader, err := m.sourceStore.Open(t.Context(), scope, ref)
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
}
