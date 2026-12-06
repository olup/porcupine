package lake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestDuckLakeExportRetainsAdmissionSnapshot(t *testing.T) {
	t.Parallel()
	store := openLakeStorageTest(t, t.TempDir(), 2)
	ctx := context.Background()
	initial := lakeStorageProjection(t, "a", "present", 1)
	if err := store.Apply(ctx, []EventProjection{initial, lakeStorageProjection(t, "b", "private", 2)}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := store.CaptureExportSnapshot(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	initial.Revision, initial.IsDeleted = 2, true
	if err := store.Apply(ctx, []EventProjection{initial, lakeStorageProjection(t, "a", "later", 3)}); err != nil {
		t.Fatal(err)
	}
	var uuid string
	callbacks := ExportStreamCallbacks{
		Columns: func([]AnalyticsResultColumn) error { return nil },
		Row: func(row []json.RawMessage) error {
			return json.Unmarshal(row[0], &uuid)
		},
	}
	result, err := store.ExportAtSnapshot(ctx, "a", "SELECT uuid, person_id FROM events", nil, snapshot, 1024, callbacks)
	if err != nil || result.Rows != 1 || uuid != "present" {
		t.Fatalf("retained export: rows=%d uuid=%q err=%v", result.Rows, uuid, err)
	}
	result, err = store.Export(ctx, "a", "SELECT uuid FROM events", nil, nil, 1024, callbacks)
	if err != nil || result.Rows != 1 || uuid != "later" {
		t.Fatalf("current read after retained export: rows=%d uuid=%q err=%v", result.Rows, uuid, err)
	}
	_, err = store.ExportAtSnapshot(ctx, "b", "SELECT uuid FROM events", nil, snapshot, 1024, callbacks)
	if !errors.Is(err, ErrExportSnapshotUnavailable) {
		t.Fatalf("cross-project catalog accepted: %v", err)
	}
}

func TestDuckLakeScheduledWindowAtSnapshot(t *testing.T) {
	t.Parallel()
	store := openLakeStorageTest(t, t.TempDir(), 2)
	ctx := t.Context()
	start := time.Date(2026, 11, 13, 10, 0, 1, 0, time.UTC)
	end := start.Add(time.Minute)
	initial := lakeStorageProjection(t, "a", "initial", 1)
	outside := lakeStorageProjection(t, "a", "outside", 2)
	outside.Event.ReceivedAt = "2026-11-13T10:01:01Z"
	imported := lakeStorageProjection(t, "a", "imported", 3)
	imported.Event.Imported = true
	if err := store.Apply(ctx, []EventProjection{initial, outside, imported}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := store.CaptureExportSnapshot(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	initial.Revision, initial.IsDeleted = 2, true
	if err := store.Apply(ctx, []EventProjection{initial, lakeStorageProjection(t, "a", "late", 4)}); err != nil {
		t.Fatal(err)
	}
	var seen []string
	result, err := store.ExportWindowAtSnapshot(ctx, "a", "SELECT uuid FROM events WHERE received_at_ms >= CAST($window_start AS BIGINT)", nil,
		AnalyticalWindow{StartMS: start.UnixMilli(), EndMS: end.UnixMilli()}, snapshot, 1024, ExportStreamCallbacks{
			Columns: func([]AnalyticsResultColumn) error { return nil },
			Row: func(row []json.RawMessage) error {
				var uuid string
				if err := json.Unmarshal(row[0], &uuid); err != nil {
					return err
				}
				seen = append(seen, uuid)
				return nil
			},
		})
	if err != nil || result.Rows != 1 || len(seen) != 1 || seen[0] != "initial" {
		t.Fatalf("retained window rows=%d seen=%q err=%v", result.Rows, seen, err)
	}
}

func TestRetainedExportDoesNotStageSmallFiles(t *testing.T) {
	t.Parallel()
	// Even if an event filter would otherwise need to inspect a large file,
	// the export's safe equality hint may eliminate that file. Reevaluate
	// range eligibility after pruning, not against the unfiltered manifest.
	head := hostedQueryHead{
		scope: HostedProjectScope{Key: ProjectWriteKey{ProjectID: "selected"}},
	}
	store := &DuckLakeStore{queryParquet: &hostedQueryParquetCache{maxBytes: 256 << 20}}
	project := analyticalProject{
		ProjectLake: &ProjectLake{sharedStore: store, query: &hostedQueryEngine{head: head}},
		manifest: &queryOwnedManifest{head: head, files: map[int64]queryOwnedFile{
			1: {
				queryOwnedObject: queryOwnedObject{path: "purchase.parquet", size: 1 << 20},
				table:            "current_events",
				eventBounds:      queryOwnedEventBounds{min: "purchase", max: "purchase", exact: true},
			},
			2: {
				queryOwnedObject: queryOwnedObject{path: "signup.parquet", size: 64 << 20},
				table:            "current_events",
				eventBounds:      queryOwnedEventBounds{min: "signup", max: "signup", exact: true},
			},
		}},
	}
	// Neither a cache fill nor native view creation is allowed for this
	// selection. A nil connection makes any accidental bind fail the test.
	unbind, err := project.bindQueryOwnedExportViews(t.Context(), nil, new("purchase"), false)
	if unbind != nil || !errors.Is(err, errQueryOwnedExportRanges) {
		t.Fatalf("small retained export did not fall back: %v", err)
	}
}

func TestRetainedExportRangeSelectionBudget(t *testing.T) {
	t.Parallel()
	head := hostedQueryHead{scope: HostedProjectScope{Key: ProjectWriteKey{ProjectID: "selected"}}}
	store := &DuckLakeStore{
		Config:       DuckLakeConfig{MemoryLimitMB: 64},
		queryParquet: &hostedQueryParquetCache{maxBytes: 256 << 20},
	}
	sharedDelete := queryOwnedObject{path: "deletes.parquet", size: 8 << 20}
	project := analyticalProject{
		ProjectLake: &ProjectLake{sharedStore: store, query: &hostedQueryEngine{head: head}},
		manifest: &queryOwnedManifest{head: head, files: map[int64]queryOwnedFile{
			1: {queryOwnedObject: queryOwnedObject{path: "a.parquet", size: 40 << 20}, table: "current_events", deletes: []queryOwnedObject{sharedDelete}},
			2: {queryOwnedObject: queryOwnedObject{path: "b.parquet", size: 16 << 20}, table: "current_events", deletes: []queryOwnedObject{sharedDelete}},
			3: {queryOwnedObject: queryOwnedObject{path: "links.parquet", size: 1 << 20}, table: "identity_links"},
		}},
	}
	// Exactly 64 MiB of distinct objects: eligible for ranges, although a
	// repeated delete reference would put the raw sum over the budget.
	var trace queryOwnedRound7Trace
	unbind, err := project.bindQueryOwnedExportViews(WithHostedQueryTrace(t.Context(), trace.mark), nil, nil, false)
	// With no registered HTTP route the bind must fail safely, but only
	// after reaching the range reader.
	if unbind != nil || !errors.Is(err, errQueryOwnedMetadata) || !trace.has("query_owned_range") || trace.has("export_owned_selection_budget") {
		t.Fatalf("bounded export did not reach the range path: %v, %v", err, trace.phases)
	}

	// Including identity data exceeds the budget. It must fall back before
	// binding data views or touching the range route.
	trace = queryOwnedRound7Trace{}
	unbind, err = project.bindQueryOwnedExportViews(WithHostedQueryTrace(t.Context(), trace.mark), nil, nil, true)
	if unbind != nil || !errors.Is(err, errQueryOwnedExportBudget) || !trace.has("export_owned_selection_budget") || trace.has("query_owned_range") {
		t.Fatalf("oversized export reached the range reader: %v, %v", err, trace.phases)
	}

	// Even if the engine has room, a colocated export must not churn its
	// smaller, separate range cache for an oversized retained selection.
	store.Config.HostedJobMemoryMB = 512
	store.queryParquet.maxBytes = 32 << 20
	trace = queryOwnedRound7Trace{}
	unbind, err = project.bindQueryOwnedExportViews(WithHostedQueryTrace(t.Context(), trace.mark), nil, nil, false)
	if unbind != nil || !errors.Is(err, errQueryOwnedExportBudget) || !trace.has("export_owned_selection_budget") || trace.has("query_owned_range") {
		t.Fatalf("selection above child cache reached range reader: %v, %v", err, trace.phases)
	}

	t.Run("safe default", func(t *testing.T) {
		t.Parallel()
		object := queryOwnedObject{path: "default.parquet", size: int64(DefaultHostedDuckLakeMemoryMB) << 20}
		if !queryOwnedExportWithinBudget([]queryOwnedObject{object}, 0) {
			t.Fatal("default bound rejected exact budget")
		}
		object.size++
		if queryOwnedExportWithinBudget([]queryOwnedObject{object}, 0) {
			t.Fatal("default bound admitted oversized selection")
		}
	})
}

func TestDuckLakeS3SharedPostgresRetainedExportOwnedSnapshot(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, baseline, config := sharedNativeStores(t)
	projects := []string{"export-selected", "export-sibling"}
	start := time.Date(2026, 11, 13, 10, 0, 1, 0, time.UTC)
	window := AnalyticalWindow{StartMS: start.UnixMilli(), EndMS: start.Add(time.Minute).UnixMilli()}
	snapshots := make(map[string]ExportSnapshot)
	for _, project := range projects {
		newCompactionTestProject(t, writer, config.SharedSourceID, project)
		writeQueryOwnedRound7(t, ctx, writer, project, queryOwnedRound7RangeSeed, 0, 120, 7, start, project)
		writeQueryOwnedRound7(t, ctx, writer, project, "UPDATE lake.current_events SET is_imported=1 WHERE id=2")
		writeQueryOwnedRound7(t, ctx, writer, project, "UPDATE lake.current_events SET received_at_ms=? WHERE id=3", window.StartMS-1)
		writeQueryOwnedRound7(t, ctx, writer, project, "UPDATE lake.current_events SET received_at_ms=? WHERE id=4", window.EndMS)
		writeQueryOwnedRound7(t, ctx, writer, project, "UPDATE lake.current_events SET identity_snapshot='hidden' WHERE id=5")
		writeQueryOwnedRound7(t, ctx, writer, project, "DELETE FROM lake.current_events WHERE id=6")
		writeQueryOwnedRound7(t, ctx, writer, project, "INSERT INTO lake.identity_links VALUES ('round12-seed-user-0',?,1)", project+"-person")
		writeQueryOwnedRound7(t, ctx, writer, project, "INSERT INTO lake.identity_profiles (identified_id,version,traits,is_identified) VALUES (?,1,?,true)", project+"-person", `{"stage":"before"}`)
		snapshot, err := writer.CaptureExportSnapshot(ctx, project)
		if err != nil {
			t.Fatal(err)
		}
		snapshots[project] = snapshot
	}
	owned := openQueryOwnedRound7RangeReader(t, config, projects...).store
	if err := owned.refreshQueryOwnedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	// Evict one publication after bootstrap, with polling suspended for an
	// hour. Its first retained export must hydrate on demand, without a query.
	owned.queryOwned.invalidate(projects[0])
	if owned.queryOwned.get(projects[0]) != nil {
		t.Fatal("expected cold project metadata before export")
	}
	type output struct {
		result ExportStreamResult
		rows   [][]json.RawMessage
	}
	read := func(store *DuckLakeStore, project string, pipeline, person, wantOwned bool, onFirstRow func() error) output {
		t.Helper()
		var out output
		var trace queryOwnedRound7Trace
		traced := WithHostedQueryTrace(ctx, trace.mark)
		sql := "SELECT id, project_id, uuid"
		if person {
			sql += ", person_id, person_properties"
		}
		if pipeline {
			sql += ", CAST($window_start AS BIGINT) AS start_ms, CAST($window_end AS BIGINT) AS end_ms"
		}
		sql += " FROM events WHERE event <> $excluded ORDER BY id"
		callbacks := ExportStreamCallbacks{
			Columns: func([]AnalyticsResultColumn) error { return nil },
			Row: func(row []json.RawMessage) error {
				out.rows = append(out.rows, row)
				if len(out.rows) == 1 && onFirstRow != nil {
					return onFirstRow()
				}
				return nil
			},
		}
		var err error
		params := map[string]string{"excluded": "no-such-event"}
		if pipeline {
			out.result, err = store.ExportWindowAtSnapshot(traced, project, sql, params, window, snapshots[project], 4096, callbacks)
		} else {
			out.result, err = store.ExportAtSnapshot(traced, project, sql, params, snapshots[project], 4096, callbacks)
		}
		if err != nil {
			t.Fatalf("export %s pipeline=%t person=%t: %v, phases %v", project, pipeline, person, err, trace.phases)
		}
		if trace.has("export_query_owned_snapshot") != wantOwned ||
			trace.has("query_owned_range") != wantOwned || trace.has("export_ducklake_snapshot") == wantOwned {
			t.Fatalf("wrong export reader: %v", trace.phases)
		}
		wantRows := int64(118)
		if pipeline {
			wantRows -= 3 // Imported, preceding and exclusive-end receipt rows.
		}
		if out.result.Rows != wantRows || len(out.rows) != int(wantRows) {
			t.Fatalf("unexpected row count %d, want %d", out.result.Rows, wantRows)
		}
		for _, row := range out.rows {
			if string(row[1]) != "\""+project+"\"" {
				t.Fatalf("unexpected project %s", row[1])
			}
		}
		if person && (string(out.rows[0][3]) != "\""+project+"-person\"" ||
			string(out.rows[0][4]) != `"{\"stage\":\"before\"}"`) {
			t.Fatalf("incorrect identity projection: %s %s", out.rows[0][3], out.rows[0][4])
		}
		return out
	}
	compare := func(project string, pipeline, person, wantOwned bool, expected output) {
		t.Helper()
		if got := read(owned, project, pipeline, person, wantOwned, nil); !reflect.DeepEqual(got, expected) {
			t.Fatalf("owned export differs from retained DuckLake, project=%s pipeline=%t person=%t", project, pipeline, person)
		}
	}
	for _, project := range projects {
		for _, pipeline := range []bool{false, true} {
			for _, person := range []bool{false, true} {
				compare(project, pipeline, person, true, read(baseline, project, pipeline, person, false, nil))
			}
		}
	}

	selected := projects[0]
	expected := read(baseline, selected, true, true, false, nil)
	// Force a connection-local view creation failure before any callback.
	// The retained DuckLake fallback must still emit the admitted data once.
	p, release, err := (&HostedReader{store: owned}).leaseQueryOwnedManifest(ctx, owned.queryOwned.get(selected))
	if err != nil {
		t.Fatal(err)
	}
	p.DB.SetMaxOpenConns(1)
	p.DB.SetMaxIdleConns(1)
	_, err = p.DB.ExecContext(ctx, "CREATE TEMP VIEW _pc_owned_current_events AS SELECT 1")
	release()
	if err != nil {
		t.Fatal(err)
	}
	var fallbackTrace queryOwnedRound7Trace
	var fallbackCount string
	var fallbackColumns, fallbackRows int
	_, err = owned.ExportAtSnapshot(WithHostedQueryTrace(ctx, fallbackTrace.mark), selected,
		"SELECT count(*) AS total FROM events", nil, snapshots[selected], 1024, ExportStreamCallbacks{
			Columns: func([]AnalyticsResultColumn) error { fallbackColumns++; return nil },
			Row: func(row []json.RawMessage) error {
				fallbackRows++
				return json.Unmarshal(row[0], &fallbackCount)
			},
		})
	if err != nil || fallbackCount != "118" || fallbackColumns != 1 || fallbackRows != 1 ||
		!fallbackTrace.has("export_query_owned_snapshot") || !fallbackTrace.has("export_ducklake_snapshot") {
		t.Fatalf("view setup fallback: count=%q columns=%d rows=%d err=%v phases=%v",
			fallbackCount, fallbackColumns, fallbackRows, err, fallbackTrace.phases)
	}

	// Abort during streaming. Cleanup must release the temporary views and
	// range lease, and must not fall back or invoke the callbacks again.
	var trace queryOwnedRound7Trace
	stopped := errors.New("consumer stopped")
	var columns, rows int
	_, err = owned.ExportAtSnapshot(WithHostedQueryTrace(ctx, trace.mark), selected,
		"SELECT uuid, person_id FROM events ORDER BY id", nil, snapshots[selected], 1024, ExportStreamCallbacks{
			Columns: func([]AnalyticsResultColumn) error { columns++; return nil },
			Row:     func([]json.RawMessage) error { rows++; return stopped },
		})
	if !errors.Is(err, stopped) || columns != 1 || rows != 1 ||
		!trace.has("export_query_owned_snapshot") || trace.has("export_ducklake_snapshot") {
		t.Fatalf("aborted export: columns=%d rows=%d err=%v phases=%v", columns, rows, err, trace.phases)
	}
	compare(selected, true, true, true, expected)

	// Hold the stream at its first row, as a throttled export consumer
	// would. Separate colocated runtimes must still make analytical commits
	// and serve current interactive reads. The export must resume its
	// admitted events and identity projection, not the new committed head.
	advance := func() error {
		p, release, err := writer.LeaseProject(ctx, selected)
		if err != nil {
			return err
		}
		defer release()
		if _, err = p.DB.ExecContext(ctx, "DELETE FROM lake.current_events WHERE id=1"); err != nil {
			return err
		}
		if _, err = p.DB.ExecContext(ctx, "UPDATE lake.identity_profiles SET traits='{}'"); err != nil {
			return err
		}
		for _, project := range projects {
			want := `"118"`
			if project == selected {
				want = `"117"`
			}
			result, err := baseline.Query(ctx, project,
				"SELECT count(*) AS total FROM events", nil, DefaultQueryExecutionLimits())
			if err != nil {
				return err
			}
			if len(result.Data) != 1 || string(result.Data[0]["total"]) != want {
				return fmt.Errorf("interactive count during paused export for %s: %v, want %s", project, result.Data, want)
			}
		}
		return nil
	}
	if got := read(owned, selected, true, true, true, advance); !reflect.DeepEqual(got, expected) {
		t.Fatal("resumed export differs from the admitted snapshot")
	}
	// A retry must also retain that snapshot, even before polling refreshes.
	compare(selected, true, true, false, expected)
	if err := owned.refreshQueryOwnedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	compare(selected, true, true, false, expected)
	compare(projects[1], true, true, true, read(baseline, projects[1], true, true, false, nil))

	// A different catalog's snapshot may never authorize a read of this project.
	_, err = owned.ExportAtSnapshot(ctx, selected, "SELECT uuid FROM events", nil, snapshots[projects[1]], 1024, ExportStreamCallbacks{
		Columns: func([]AnalyticsResultColumn) error { t.Fatal("cross-project export emitted columns"); return nil },
		Row:     func([]json.RawMessage) error { t.Fatal("cross-project export emitted rows"); return nil },
	})
	if !errors.Is(err, ErrExportSnapshotUnavailable) {
		t.Fatalf("cross-project snapshot accepted: %v", err)
	}
}
