package featureflags

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func openSnapshotDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "control.db")+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, err = db.Exec(`
		CREATE TABLE projects (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL);
		CREATE TABLE project_deletions (project_id TEXT PRIMARY KEY);
		CREATE TABLE tenant_deletions (tenant_id TEXT PRIMARY KEY);
		INSERT INTO projects VALUES ('project', 'tenant'), ('other', 'other_tenant');
	` + Schema)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func writeSnapshot(t *testing.T, s *Store, db *sql.DB, project, key string, flag *Flag) error {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.Update(t.Context(), tx, project, key, flag); err != nil {
		return err
	}
	return tx.Commit()
}

func TestStoreConcurrentWriters(t *testing.T) {
	t.Parallel()
	db := openSnapshotDB(t)
	var s Store
	var writers sync.WaitGroup
	for i := range 8 {
		writers.Go(func() {
			key := fmt.Sprintf("flag-%d", i)
			if err := writeSnapshot(t, &s, db, "project", key, &Flag{Key: key}); err != nil {
				t.Error(err)
			}
		})
	}
	writers.Wait()
	revision, flags, err := loadSnapshot(t.Context(), db, "project")
	if err != nil || revision != 8 || len(flags) != 8 {
		t.Fatalf("snapshot = %d, %v, %v", revision, flags, err)
	}
	for i, flag := range flags {
		if flag.Key != fmt.Sprintf("flag-%d", i) {
			t.Fatalf("flag %d = %q", i, flag.Key)
		}
	}
}

func TestStoreCacheTracksCommittedRevisions(t *testing.T) {
	t.Parallel()
	db := openSnapshotDB(t)
	var writer, replica Store
	ctx := t.Context()
	if flags, err := replica.Active(ctx, nil, "project", 0); err != nil || len(flags) != 0 {
		t.Fatalf("empty Active = %v, %v", flags, err)
	}
	assertActive := func(revision int64, want ...string) {
		t.Helper()
		for _, worker := range []*Store{&writer, &replica} {
			flags, err := worker.Active(ctx, db, "project", revision)
			if err != nil || len(flags) != len(want) {
				t.Fatalf("Active at revision %d = %v, %v", revision, flags, err)
			}
			for i, flag := range flags {
				if flag.Key != want[i] {
					t.Fatalf("Active at revision %d: flag %d = %q, want %q", revision, i, flag.Key, want[i])
				}
			}
		}
	}
	assertRevision := func(want int64) {
		t.Helper()
		revision, _, err := loadSnapshot(ctx, db, "project")
		if err != nil || revision != want {
			t.Fatalf("stored revision = %d, %v, want %d", revision, err, want)
		}
	}
	flag := Flag{Key: "active", Active: true}
	if err := writeSnapshot(t, &writer, db, "project", flag.Key, &flag); err != nil {
		t.Fatal(err)
	}
	assertRevision(1)
	assertActive(1, "active")

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := writer.Update(ctx, tx, "project", flag.Key, nil); err != nil {
		t.Fatal(err)
	}
	assertRevision(1)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	assertRevision(1)
	assertActive(1, "active")
	if _, err := replica.Active(ctx, db, "project", 2); err == nil {
		t.Fatal("accepted a snapshot older than the requested revision")
	}

	if err := writeSnapshot(t, &writer, db, "project", flag.Key, nil); err != nil {
		t.Fatal(err)
	}
	assertRevision(2)
	assertActive(2)
	if err := writeSnapshot(t, &writer, db, "project", flag.Key, &flag); err != nil {
		t.Fatal(err)
	}
	assertRevision(3)
	assertActive(3, "active")

	var cold Store
	if flags, err := cold.Active(ctx, db, "project", 2); err != nil || len(flags) != 1 || flags[0].Key != flag.Key {
		t.Fatalf("newer snapshot = %v, %v", flags, err)
	}
	if flags, err := cold.Active(ctx, nil, "project", 3); err != nil || len(flags) != 1 {
		t.Fatalf("newer snapshot was not cached at its loaded revision: %v, %v", flags, err)
	}
	if _, err := cold.Active(ctx, db, "other", 1); err == nil {
		t.Fatal("accepted a missing snapshot for a positive revision")
	}
}

func TestStoreCacheTracksRevisionAfterRestore(t *testing.T) {
	t.Parallel()
	db := openSnapshotDB(t)
	var store Store
	ctx := t.Context()
	flag := Flag{Key: "removed-after-backup", Active: true}
	if err := writeSnapshot(t, &store, db, "project", flag.Key, &flag); err != nil {
		t.Fatal(err)
	}
	if err := writeSnapshot(t, &store, db, "project", flag.Key, nil); err != nil {
		t.Fatal(err)
	}
	if flags, err := store.Active(ctx, db, "project", 2); err != nil || len(flags) != 0 {
		t.Fatalf("Active before restore = %v, %v", flags, err)
	}

	if _, err := db.Exec(`UPDATE project_feature_flags SET revision=1,
		definition='[{"key":"removed-after-backup","active":true}]' WHERE project_id='project'`); err != nil {
		t.Fatal(err)
	}
	if flags, err := store.Active(ctx, db, "project", 1); err != nil || len(flags) != 1 || flags[0].Key != flag.Key {
		t.Fatalf("Active after restore = %v, %v", flags, err)
	}

	newFlag := Flag{Key: "added-after-restore", Active: true}
	if err := writeSnapshot(t, &store, db, "project", newFlag.Key, &newFlag); err != nil {
		t.Fatal(err)
	}
	if flags, err := store.Active(ctx, db, "project", 2); err != nil || len(flags) != 2 || flags[0].Key != newFlag.Key {
		t.Fatalf("Active at reused revision = %v, %v", flags, err)
	}
}

func TestStoreCacheDiscardsLoadSupersededByAbsentRevision(t *testing.T) {
	t.Parallel()
	db := openSnapshotDB(t)
	var store Store
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	flag := Flag{Key: "active", Active: true}
	if err := writeSnapshot(t, &store, db, "project", flag.Key, &flag); err != nil {
		t.Fatal(err)
	}

	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitCount := db.Stats().WaitCount

	loadResult := make(chan error, 1)
	go func() {
		_, err := store.Active(ctx, db, "project", 1)
		loadResult <- err
	}()
	for db.Stats().WaitCount == waitCount {
		select {
		case <-ctx.Done():
			t.Fatal("snapshot read never waited for the database connection")
		case <-time.After(time.Millisecond):
		}
	}

	waiter, cancelWaiter := context.WithCancel(ctx)
	cancelWaiter()
	if _, err := store.Active(waiter, db, "project", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cache waiter = %v", err)
	}
	if flags, err := store.Active(ctx, db, "project", 0); err != nil || len(flags) != 0 {
		t.Fatalf("Active at absent revision = %v, %v", flags, err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-loadResult; err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Active(ctx, db, "project", 1); err == nil {
		t.Fatal("a load superseded by an absent revision filled the cache")
	}
}

func TestStoreFences(t *testing.T) {
	t.Parallel()
	db := openSnapshotDB(t)
	var writer Store
	ctx := t.Context()
	flag := Flag{Key: "active", Active: true}
	if err := writeSnapshot(t, &writer, db, "project", flag.Key, &flag); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO project_deletions VALUES ('project'); INSERT INTO tenant_deletions VALUES ('other_tenant');`); err != nil {
		t.Fatal(err)
	}
	for _, project := range []string{"project", "other", "missing"} {
		if err := writeSnapshot(t, &writer, db, project, "active", &Flag{Key: "active"}); !errors.Is(err, ErrNotFound) {
			t.Fatalf("fenced %s update = %v", project, err)
		}
	}
	if _, err := db.Exec("DELETE FROM projects WHERE id='project'"); err != nil {
		t.Fatal(err)
	}
	if flags, err := writer.List(ctx, db, "project"); err != nil || len(flags) != 0 {
		t.Fatalf("List after cascade = %v, %v", flags, err)
	}
}

func TestWarmSnapshotDoesNotQueryStorage(t *testing.T) {
	t.Parallel()
	db := openSnapshotDB(t)
	var s Store
	ctx := t.Context()
	flag := Flag{Key: "warm", Active: true, Groups: []Group{{}}}
	if err := writeSnapshot(t, &s, db, "project", flag.Key, &flag); err != nil {
		t.Fatal(err)
	}
	inactive := Flag{Key: "inactive"}
	if err := writeSnapshot(t, &s, db, "project", inactive.Key, &inactive); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Active(ctx, db, "project", 2); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if flags, err := s.Active(ctx, db, "project", 2); err != nil || len(flags) != 1 || flags[0].Key != flag.Key {
		t.Fatalf("warm snapshot relied on storage: %v, %v", flags, err)
	}
	if _, err := s.Active(ctx, db, "project", 3); err == nil {
		t.Fatal("cold snapshot swallowed the storage failure")
	}
}

func TestStoreLimits(t *testing.T) {
	t.Parallel()
	db := openSnapshotDB(t)
	var s Store
	for i := range maxFlagsPerProject {
		key := fmt.Sprintf("flag-%02d", i)
		if err := writeSnapshot(t, &s, db, "project", key, &Flag{Key: key}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeSnapshot(t, &s, db, "project", "extra", &Flag{Key: "extra"}); !errors.Is(err, ErrLimit) {
		t.Fatalf("too many flags = %v", err)
	}
	payload := json.RawMessage("\"" + strings.Repeat("a", 15*1024) + "\"")
	for i := range 3 {
		key := fmt.Sprintf("large-%d", i)
		flag := Flag{Key: key, Variants: []Variant{{Key: "variant"}}, Payloads: map[string]json.RawMessage{"true": payload, "variant": payload}}
		err := writeSnapshot(t, &s, db, "other", key, &flag)
		if i < 2 && err != nil || i == 2 && !errors.Is(err, ErrLimit) {
			t.Fatalf("large flag %d = %v", i, err)
		}
	}
	if flags, err := s.List(t.Context(), db, "other"); err != nil || len(flags) != 2 {
		t.Fatalf("List after rejected update = %v, %v", flags, err)
	}
}
