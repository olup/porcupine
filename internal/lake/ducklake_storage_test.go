package lake

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func openLakeStorageTest(t *testing.T, directory string, maxOpen int) *DuckLakeStore {
	t.Helper()
	s, err := NewDuckLake(DuckLakeConfig{Directory: directory, MemoryLimitMB: 128, Threads: 1, MaxOpenProjects: maxOpen})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func lakeStorageProjection(t *testing.T, project, uuid string, id int64) EventProjection {
	t.Helper()
	e := event.Event{ID: id, ProjectID: project, UUID: uuid, Event: "page_viewed", DistinctID: "anonymous", Properties: json.RawMessage(`{"page":"/home"}`), Timestamp: "2026-11-13T10:00:00Z", ReceivedAt: "2026-11-13T10:00:01Z"}
	snapshot, err := OriginalSnapshot(e)
	if err != nil {
		t.Fatal(err)
	}
	return EventProjection{Event: e, OriginalSnapshot: snapshot}
}

func lakeStorageCount(t *testing.T, s *DuckLakeStore, project, table string) int {
	t.Helper()
	p, release, err := s.LeaseProject(context.Background(), project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var count int
	if err := p.DB.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestDuckLakeStorageRevisionsRestartAndIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	directory := t.TempDir()
	s := openLakeStorageTest(t, directory, 2)
	a := lakeStorageProjection(t, "project-a", "same-uuid", 1)
	b := lakeStorageProjection(t, "project-b", "same-uuid", 2)
	batch := []EventProjection{a, b}
	for range 2 {
		if err := s.Apply(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	for _, project := range []string{"project-a", "project-b"} {
		if n := lakeStorageCount(t, s, project, "events"); n != 1 {
			t.Fatalf("%s retry count=%d", project, n)
		}
	}
	edit := a
	edit.Revision = 1
	edit.Event.Event = "corrected"
	edit.Properties = json.RawMessage(`{"corrected":true}`)
	if err := s.Apply(ctx, []EventProjection{edit, a, edit}); err != nil {
		t.Fatal(err)
	}
	current, err := s.Load(ctx, "project-a", a.UUID)
	if err != nil || current.Revision != 1 || current.Event.Event != "corrected" {
		t.Fatalf("lost correction: %+v %v", current, err)
	}
	deleted := edit
	deleted.Revision = 2
	deleted.IsDeleted = true
	if err := s.Apply(ctx, []EventProjection{deleted, a, edit, deleted}); err != nil {
		t.Fatal(err)
	}
	current, err = s.Load(ctx, "project-a", a.UUID)
	if err != nil || !current.IsDeleted || current.ID != a.ID || current.Revision != 2 || len(current.Properties) != 0 || current.OriginalSnapshot != "" {
		t.Fatalf("invalid tombstone: %+v %v", current, err)
	}
	if n := lakeStorageCount(t, s, "project-a", "events"); n != 0 {
		t.Fatalf("deleted event visible: %d", n)
	}
	if n := lakeStorageCount(t, s, "project-a", "lake.current_events"); n != 0 {
		t.Fatalf("deleted payload still current: %d", n)
	}
	if n := lakeStorageCount(t, s, "project-a", "lake.heads"); n != 1 {
		t.Fatalf("missing retry fact: %d", n)
	}
	if n := lakeStorageCount(t, s, "project-b", "events"); n != 1 {
		t.Fatalf("other project affected: %d", n)
	}
	source, err := s.SourceID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Maintain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openLakeStorageTest(t, directory, 2)
	reopened, err := s.SourceID(ctx)
	if err != nil || reopened != source {
		t.Fatalf("source changed: %q %q %v", source, reopened, err)
	}
	if err := s.Apply(ctx, []EventProjection{a}); err != nil {
		t.Fatal(err)
	}
	current, err = s.Load(ctx, "project-a", a.UUID)
	if err != nil || !current.IsDeleted {
		t.Fatalf("restart resurrected event: %+v %v", current, err)
	}
	if err := s.DeleteProject(ctx, "project-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.ProjectDirectory("project-a")); !os.IsNotExist(err) {
		t.Fatalf("project files survived deletion: %v", err)
	}
	if n := lakeStorageCount(t, s, "project-b", "events"); n != 1 {
		t.Fatalf("project deletion crossed boundary: %d", n)
	}
}

func TestDuckLakeStorageIdentityVersioning(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := openLakeStorageTest(t, t.TempDir(), 2)
	page := lakeStorageProjection(t, "project-a", "page", 1)
	newer := lakeStorageProjection(t, "project-a", "identify-new", 3)
	newer.Event.Event = "$identify"
	newer.IdentitySnapshot = `{"version":"3","identified_id":"user-1","traits":{"plan":"paid"},"links":[{"anonymous_id":"anonymous","identified_id":"user-1","version":"3"}]}`
	older := lakeStorageProjection(t, "project-a", "identify-old", 2)
	older.Event.Event = "$identify"
	older.IdentitySnapshot = `{"version":"2","identified_id":"user-1","traits":{"plan":"free"},"links":[{"anonymous_id":"anonymous","identified_id":"user-1","version":"2"}]}`
	if err := s.Apply(ctx, []EventProjection{page, newer, older, newer}); err != nil {
		t.Fatal(err)
	}
	p, release, err := s.LeaseProject(ctx, "project-a")
	if err != nil {
		t.Fatal(err)
	}
	var person, traits string
	err = p.DB.QueryRow("SELECT person_id,person_properties FROM events").Scan(&person, &traits)
	release()
	if err != nil || person != "user-1" || traits != `{"plan":"paid"}` {
		t.Fatalf("identity regressed: %q %q %v", person, traits, err)
	}
	if n := lakeStorageCount(t, s, "project-a", "events"); n != 1 {
		t.Fatalf("identity controls leaked as events: %d", n)
	}
	other := lakeStorageProjection(t, "project-b", "page", 4)
	if err := s.Apply(ctx, []EventProjection{other}); err != nil {
		t.Fatal(err)
	}
	p, release, err = s.LeaseProject(ctx, "project-b")
	if err != nil {
		t.Fatal(err)
	}
	err = p.DB.QueryRow("SELECT person_id,person_properties FROM events").Scan(&person, &traits)
	release()
	if err != nil || person != "anonymous" || traits != "{}" {
		t.Fatalf("identity crossed project: %q %q %v", person, traits, err)
	}
}

func TestDuckLakeStorageCatalogContinuityAndWorkingSet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	directory := t.TempDir()
	s := openLakeStorageTest(t, directory, 1)
	if second, err := NewDuckLake(DuckLakeConfig{Directory: directory}); err == nil {
		second.Close()
		t.Fatal("second writer acquired same root")
	}
	a := lakeStorageProjection(t, "a", "a", 1)
	b := lakeStorageProjection(t, "b", "b", 2)
	if err := s.Apply(ctx, []EventProjection{a}); err != nil {
		t.Fatal(err)
	}
	_, release, err := s.LeaseProject(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(ctx, []EventProjection{b}); err == nil {
		release()
		t.Fatal("unbounded active project contexts")
	}
	release()
	if err := s.Apply(ctx, []EventProjection{b}); err != nil {
		t.Fatal(err)
	}
	if len(s.Projects) != 1 {
		t.Fatalf("working set grew: %d", len(s.Projects))
	}
	catalog := filepath.Join(s.ProjectDirectory("a"), "catalog.ducklake")
	if err := os.Rename(catalog, catalog+".removed"); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(ctx, []EventProjection{a}); err == nil {
		t.Fatal("missing archive recreated and acknowledged")
	}
	if n := lakeStorageCount(t, s, "b", "events"); n != 1 {
		t.Fatalf("failed archive affected other project: %d", n)
	}
}

func TestDuckLakeStorageChangedOpenCatalogAndLockdown(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := openLakeStorageTest(t, t.TempDir(), 1)
	a := lakeStorageProjection(t, "a", "a", 1)
	if err := s.Apply(ctx, []EventProjection{a}); err != nil {
		t.Fatal(err)
	}
	p, release, err := s.LeaseProject(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{"SELECT * FROM read_blob('/etc/passwd')", "SELECT * FROM read_parquet('https://example.com/data.parquet')", "SET enable_external_access=true"} {
		if _, err := p.DB.ExecContext(ctx, query); err == nil {
			release()
			t.Fatalf("native engine allowed escape: %s", query)
		}
	}
	release()
	catalog := filepath.Join(p.directory, "catalog.ducklake")
	if err := os.Rename(catalog, catalog+".removed"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(catalog, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(ctx, "a", "a"); err == nil {
		t.Fatal("open catalog replacement was ignored")
	}
}

func TestDuckLakeSealedEngineRefusesExtensionSQL(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openLakeStorageTest(t, t.TempDir(), 1)
	p, release, err := s.LeaseProject(ctx, "extensions")
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	inside := filepath.Join(p.directory, "httpfs.duckdb_extension")
	outside := filepath.Join(t.TempDir(), "httpfs.duckdb_extension")
	for _, path := range []string{inside, outside} {
		if err := os.WriteFile(path, []byte("extension sentinel"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var readable string
	if err := p.DB.QueryRowContext(ctx, "SELECT content FROM read_text("+LakeLiteral(inside)+")").Scan(&readable); err != nil || readable != "extension sentinel" {
		t.Fatalf("the test file must be readable under the engine's allowlist: %v", err)
	}
	for _, query := range []string{
		"LOAD " + LakeLiteral(inside),
		"LOAD " + LakeLiteral(outside),
		"INSTALL httpfs",
		"SET allow_unsigned_extensions=true",
		"SET allow_unsigned_extensions=false",
		"SET enable_external_access=true",
	} {
		t.Run(query, func(t *testing.T) {
			if _, err := p.DB.ExecContext(ctx, query); err == nil ||
				!strings.Contains(strings.ToLower(err.Error()), "configuration") {
				t.Fatalf("want DuckDB configuration rejection, got %v", err)
			}
		})
	}
	var unsigned, external, autoinstall, autoload, locked bool
	err = p.DB.QueryRowContext(ctx, `SELECT current_setting('allow_unsigned_extensions'),
		current_setting('enable_external_access'), current_setting('autoinstall_known_extensions'),
		current_setting('autoload_known_extensions'), current_setting('lock_configuration')`).
		Scan(&unsigned, &external, &autoinstall, &autoload, &locked)
	if err != nil || unsigned || external || autoinstall || autoload || !locked {
		t.Fatalf("unsafe sealed configuration: unsigned=%v external=%v autoinstall=%v autoload=%v locked=%v err=%v",
			unsigned, external, autoinstall, autoload, locked, err)
	}
	limits := QueryExecutionLimits{Timeout: time.Second, MaxRows: 10, MaxResultBytes: 4096}
	if _, err := s.Query(ctx, "extensions", "LOAD "+LakeLiteral(filepath.Join(p.directory, "ducklake.duckdb_extension")), nil, limits); err == nil {
		t.Fatal("client SQL allowed a LOAD for the name of an already-loaded extension")
	}
}

func TestDuckLakeStorageCatalogMarkerAndAtomicBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := openLakeStorageTest(t, t.TempDir(), 1)
	a := lakeStorageProjection(t, "a", "same", 1)
	conflict := a
	conflict.ID = 2
	if err := s.Apply(ctx, []EventProjection{a, conflict}); err == nil {
		t.Fatal("changed event identity accepted")
	}
	if n := lakeStorageCount(t, s, "a", "events"); n != 0 {
		t.Fatalf("failed project batch partially committed: %d", n)
	}
	if err := s.Apply(ctx, []EventProjection{a}); err != nil {
		t.Fatal(err)
	}
	p, release, err := s.LeaseProject(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.DB.ExecContext(ctx, "UPDATE lake.catalog_identity SET id='unrelated-catalog'")
	release()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(ctx, []EventProjection{lakeStorageProjection(t, "b", "b", 3)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(ctx, []EventProjection{a}); err == nil {
		t.Fatal("different catalog identity accepted after reopen")
	}
}

func TestDuckLakeStorageConcurrentLoadAndApply(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := openLakeStorageTest(t, t.TempDir(), 1)
	original := lakeStorageProjection(t, "a", "same", 1)
	if err := s.Apply(ctx, []EventProjection{original}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 2)
	wg.Go(func() {
		for revision := uint64(1); revision <= 30; revision++ {
			edited := original
			edited.Revision = revision
			if err := s.Apply(ctx, []EventProjection{edited}); err != nil {
				failures <- err
				return
			}
		}
	})
	wg.Go(func() {
		for range 100 {
			if _, err := s.Load(ctx, "a", original.UUID); err != nil {
				failures <- err
				return
			}
		}
	})
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
}

func TestDuckLakeStorageRegistryReplacementFailsClosed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := openLakeStorageTest(t, t.TempDir(), 1)
	a := lakeStorageProjection(t, "a", "a", 1)
	if err := s.Apply(ctx, []EventProjection{a}); err != nil {
		t.Fatal(err)
	}
	registry := filepath.Join(s.Root, "registry.sqlite")
	if err := os.Rename(registry, registry+".replaced"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(registry, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(ctx, []EventProjection{a}); err == nil {
		t.Fatal("projection accepted replaced source registry")
	}
	if _, err := s.Load(ctx, "a", "a"); err == nil {
		t.Fatal("read accepted replaced source registry")
	}
	if err := s.DeleteProject(ctx, "a"); err == nil {
		t.Fatal("project purge accepted replaced source registry")
	}
	if err := s.Maintain(ctx); err == nil {
		t.Fatal("maintenance accepted replaced source registry")
	}
}

func TestDuckLakeStorageDeadlineWhileCatalogOpening(t *testing.T) {
	// Run this wall-clock cancellation probe before the parallel native fixtures.
	s := openLakeStorageTest(t, t.TempDir(), 1)
	if err := s.Mu.Lock(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Mu.Unlock()
	for name, operation := range map[string]func(context.Context) error{
		"source":      func(ctx context.Context) error { _, err := s.SourceID(ctx); return err },
		"project":     func(ctx context.Context) error { _, _, err := s.LeaseProject(ctx, "blocked"); return err },
		"delete":      func(ctx context.Context) error { return s.DeleteProject(ctx, "blocked") },
		"maintenance": s.Maintain,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- operation(ctx) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected deadline, got %v", err)
				}
			case <-time.After(100 * time.Millisecond):
				t.Error("catalog opening hid the caller deadline")
			}
		})
	}
}
