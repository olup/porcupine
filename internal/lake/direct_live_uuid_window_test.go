package lake

import (
	"database/sql"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestSharedNativeDirectLiveUUIDWindow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	source := event.NewID()
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'binding')`, source); err != nil {
		t.Fatal(err)
	}
	r := &postgresNativeRegistry{db: db, source: source}
	ensure := func(project string) HostedProjectScope {
		p, err := r.ensure(ctx, project)
		if err != nil {
			t.Fatal(err)
		}
		return HostedProjectScope{Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: p.CatalogID, StreamID: event.NewID()}
	}
	a, b := ensure("one"), ensure("two")
	window := 48 * time.Hour
	now := time.Date(2026, 12, 2, 14, 0, 0, 0, time.UTC)
	newInput := func(uuid string, at time.Time) LiveCommitInput {
		return LiveCommitInput{Event: event.Event{UUID: uuid}, AdmittedAt: at}
	}
	binary := newInput("binary\x00uuid", now.Add(-time.Hour))
	older := newInput(binary.Event.UUID, now.Add(-2*time.Hour))
	expired := newInput("expired", now.Add(-window-time.Second))
	withTx := func(run func(*sql.Tx)) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		run(tx)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	withTx(func(tx *sql.Tx) {
		if err := writeDirectLiveUUIDs(ctx, tx, a, []LiveCommitInput{binary, older, expired}, now, window, nil); err != nil {
			t.Fatal(err)
		}
		if err := writeDirectLiveUUIDSnapshot(ctx, tx, a, 17, window); err != nil {
			t.Fatal(err)
		}
		if err := writeDirectDuplicateReceipt(ctx, tx, a, "batch", "fingerprint"); err != nil {
			t.Fatal(err)
		}
	})
	withTx(func(tx *sql.Tx) {
		inputs := []LiveCommitInput{binary, expired}
		known, err := loadDirectLiveUUIDs(ctx, tx, a, inputs, now, window)
		if err != nil || len(known) != 1 || !known[binary.Event.UUID].Equal(binary.AdmittedAt) {
			t.Fatal("index lost binary UUID or used the wrong arrival", known, err)
		}
		if known, err := loadDirectLiveUUIDs(ctx, tx, b, inputs, now, window); err != nil || len(known) != 0 {
			t.Fatal("index crossed projects", known, err)
		}
		if snapshot, err := loadDirectLiveUUIDSnapshot(ctx, tx, a); err != nil || snapshot != 17 {
			t.Fatal("watermark was lost", snapshot, err)
		}
		if fingerprint, found, err := readDirectDuplicateReceipt(ctx, tx, b, "batch"); err != nil || found || fingerprint != "" {
			t.Fatal("duplicate receipt crossed projects", fingerprint, found, err)
		}
	})
	later := now.Add(window)
	if more, err := r.pruneHostedDirectLiveUUIDs(ctx, a, later); err != nil || more {
		t.Fatal("pruning did not finish one bounded batch", more, err)
	}
	withTx(func(tx *sql.Tx) {
		if known, err := loadDirectLiveUUIDs(ctx, tx, a, []LiveCommitInput{binary}, now, window); err != nil || len(known) != 0 {
			t.Fatal("expired row remained in the compact index", known, err)
		}
		if fingerprint, found, err := readDirectDuplicateReceipt(ctx, tx, a, "batch"); err != nil || !found || fingerprint != "fingerprint" {
			t.Fatal("independent duplicate receipt did not survive pruning", fingerprint, found, err)
		}
	})
}
