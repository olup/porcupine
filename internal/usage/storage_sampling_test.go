package usage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestSampleLocalStorageKeepsScopeAndUnknownCoverage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	journal := usageDB(t, JournalSchema)
	control := usageDB(t, ControlSchema)
	for _, db := range []*sql.DB{journal, control} {
		if _, err := db.ExecContext(ctx, `INSERT INTO tenants VALUES('other');INSERT INTO projects VALUES('q','other','2026-11-01T00:00:00Z')`); err != nil {
			t.Fatal(err)
		}
	}
	s := NewStore(control, false, config(), clock)
	var visited []string
	if err := s.SampleLocalStorage(ctx, journal, func(_ context.Context, project string) (int64, error) {
		visited = append(visited, project)
		if project == "p" {
			return 123, nil
		}
		return 0, sql.ErrNoRows
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(visited, []string{"p", "q"}) {
		t.Fatal(visited)
	}
	var tenant, project, observed string
	var bytes int64
	if err := control.QueryRowContext(ctx, `SELECT tenant_id,project_id,observed_at,bytes FROM usage_storage_samples`).Scan(&tenant, &project, &observed, &bytes); err != nil {
		t.Fatal(err)
	}
	if tenant != "t" || project != "p" || observed != Stamp(clock()) || bytes != 123 {
		t.Fatalf("unexpected sample: %s %s %s %d", tenant, project, observed, bytes)
	}
	var count int
	if err := control.QueryRowContext(ctx, `SELECT COUNT(*) FROM usage_storage_samples`).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	// A native read may race with deletion of the project's control anchor.
	if err := s.SampleLocalStorage(ctx, journal, func(ctx context.Context, project string) (int64, error) {
		if project == "q" {
			if _, err := control.ExecContext(ctx, `DELETE FROM projects WHERE id='q'`); err != nil {
				t.Fatal(err)
			}
		}
		return 456, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := control.QueryRowContext(ctx, `SELECT COUNT(*) FROM usage_storage_samples WHERE project_id='q'`).Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := s.SampleLocalStorage(canceled, journal, func(ctx context.Context, _ string) (int64, error) {
		cancel()
		return 0, ctx.Err()
	}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSampleHostedStoragePagesOnlyStaleOrMissingProjects(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// The selection query also works on SQLite. Keep all native reads
	// unsuccessful here; hosted PostgreSQL publication is covered separately.
	control := usageDB(t, ControlSchema)
	for i := 0; i < hostedStorageSampleBatch+1; i++ {
		if _, err := control.ExecContext(ctx, `INSERT INTO projects VALUES($1,'t','2026-11-01T00:00:00Z')`, fmt.Sprintf("q%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	s := NewStore(control, false, config(), clock)
	if err := s.RecordStorageSample(ctx, StorageSample{TenantID: "t", ProjectID: "p", Day: Day(clock()), ObservedAt: Stamp(clock()), Bytes: 100}); err != nil {
		t.Fatal(err)
	}
	var visited []string
	read := func(ctx context.Context, project string) (int64, error) {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > HostedStorageSampleTimeout-2*time.Second {
			t.Fatal("native read not separately bounded")
		}
		visited = append(visited, project)
		return 0, sql.ErrNoRows
	}
	next, err := s.SampleHostedStorage(ctx, "", read)
	if err != nil || next != "q31" || len(visited) != hostedStorageSampleBatch || visited[0] != "q00" {
		t.Fatal(next, err, visited)
	}
	visited = nil
	next, err = s.SampleHostedStorage(ctx, next, read)
	if err != nil || next != "" || !reflect.DeepEqual(visited, []string{"q32"}) {
		t.Fatal(next, err, visited)
	}
}
