package lake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/event"
)

func TestHostedListEventsDeadline(t *testing.T) {
	t.Parallel()
	reader := HostedReader{store: &DuckLakeStore{}}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()

	_, err := reader.ListEvents(ctx, "project", 10, 1024)
	if queryStatus(err) != http.StatusTooManyRequests {
		t.Fatalf("expired event list returned %v, want a typed time-limit error", err)
	}
}

func TestProjectOpeningWaiterCancellation(t *testing.T) {
	t.Parallel()
	pending := &projectOpening{done: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := pending.wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter returned %v", err)
	}
	pending.err = context.Canceled
	pending.canceled = true
	close(pending.done)
	if err := pending.wait(t.Context()); err != nil {
		t.Fatalf("live waiter could not retry the canceled open: %v", err)
	}
}

func TestDuckLakeS3SharedPostgresResidentHostedQueries(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, cold, config := sharedNativeStores(t)
	reader, err := NewHostedReader(cold)
	if err != nil {
		t.Fatal(err)
	}
	const primary = "resident-primary"
	const neighbor = "resident-neighbor"
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: primary}
	seedHostedListEvents(t, ctx, writer, key)
	seedHostedListEvents(t, ctx, writer, ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: neighbor})

	read := func(project string, limits QueryExecutionLimits, want int) error {
		result, err := reader.Query(ctx, project, `SELECT project_id,uuid FROM events ORDER BY id`, nil, limits)
		if err != nil {
			return fmt.Errorf("%s read: %w", project, err)
		}
		if len(result.Data) != want {
			return fmt.Errorf("%s read got %d rows, want %d", project, len(result.Data), want)
		}
		for _, row := range result.Data {
			if string(row["project_id"]) != strconv.Quote(project) {
				return fmt.Errorf("%s read returned row from %s", project, row["project_id"])
			}
		}
		return nil
	}
	limits := DefaultQueryExecutionLimits()
	// Start the burst with a cold worker. Every request needs to bind the
	// same project's events while each statement keeps its own time window.
	var burst sync.WaitGroup
	start := make(chan struct{})
	results := make(chan error, 8)
	for i := 0; i < cap(results); i++ {
		burst.Go(func() {
			<-start
			if i%2 == 0 {
				results <- read(primary, limits, 3)
				return
			}
			window := limits
			window.TimeRange = &QueryTimeRange{
				From: time.Date(2026, 11, 13, 9, 0, 0, 0, time.UTC),
				To:   time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC),
			}
			results <- read(primary, window, 1)
		})
	}
	close(start)
	burst.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := read(neighbor, limits, 3); err != nil {
		t.Fatal(err)
	}
	resident := cold.Projects[primary]
	if resident == nil || cold.Projects[neighbor] == resident || len(cold.Projects) != 2 {
		t.Fatal("burst did not retain one attachment per project")
	}
	_, releaseReader, err := cold.leaseHostedRead(ctx, primary)
	if err != nil {
		t.Fatal(err)
	}
	closeErr := cold.Close()
	releaseReader()
	if closeErr == nil {
		t.Fatal("store closed with a live hosted reader lease")
	}
	if _, err := reader.Query(ctx, "unregistered", `SELECT * FROM events`, nil, limits); err == nil ||
		cold.Projects[primary] != resident || cold.Projects[neighbor] == nil {
		t.Fatalf("unknown project displaced a resident attachment: %v", err)
	}
	previous, err := cold.ReadCatalogSnapshot(ctx, primary, nil)
	if err != nil {
		t.Fatal(err)
	}

	p, release, err := writer.LeaseProject(ctx, primary)
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.DB.ExecContext(ctx, `INSERT INTO lake.current_events
SELECT * REPLACE (120 AS id, 'resident-primary-appended' AS uuid) FROM lake.current_events WHERE id=20`)
	release()
	if err != nil {
		t.Fatal(err)
	}
	if err := read(primary, limits, 4); err != nil {
		t.Fatal(err)
	}
	current, err := cold.ReadCatalogSnapshot(ctx, primary, &previous.Snapshot)
	if err != nil || current.Snapshot.CatalogID != previous.Snapshot.CatalogID || current.Snapshot.Version <= previous.Snapshot.Version {
		t.Fatalf("resident summary snapshot did not advance from %+v: %+v, %v", previous.Snapshot, current.Snapshot, err)
	}
	if cold.Projects[primary] != resident {
		t.Fatal("seeing the new snapshot reopened the engine")
	}
	if _, err := reader.Query(ctx, primary, `SELECT * FROM lake.current_events`, nil, limits); queryStatus(err) != http.StatusBadRequest {
		t.Fatalf("query on the underlying relation returned %v", err)
	}

	_, coordinator := nativeFenceControl(t)
	scope, err := writer.LookupHostedProjectExisting(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	owner := acquireFenceSession(t, coordinator, key)
	defer owner.Release()
	fence := owner.Fence(scope.StreamID)
	if err := writer.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.SealHostedProject(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if _, release, err := cold.leaseHostedRead(ctx, primary); !errors.Is(err, ErrProjectWriteSealed) {
		if release != nil {
			release()
		}
		t.Fatalf("resident engine admitted a read after remote seal: %v", err)
	}
	if err := read(neighbor, limits, 3); err != nil {
		t.Fatal(err)
	}
}

func TestDuckLakeS3SharedPostgresHostedListEventsMatchesEventsView(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, cold, config := sharedNativeStores(t)
	reader, err := NewHostedReader(cold)
	if err != nil {
		t.Fatal(err)
	}
	projects := []string{"list-primary", "list-neighbor"}
	for _, project := range projects {
		seedHostedListEvents(t, ctx, writer, ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: project})
	}
	for _, project := range projects {
		expectedIDs := []int64{100, 70, 20}
		expectedUUIDs := []string{project + "-archive", project + "-revised", project + "-first"}
		for _, limit := range []int{0, 1, 2, 10} {
			want := readLegacyHostedListEvents(t, ctx, reader, project, limit)
			byteLimit := len(`{"events":[]}`)
			for _, e := range want {
				encoded, err := json.Marshal(e)
				if err != nil {
					t.Fatal(err)
				}
				byteLimit += len(encoded) + 1
			}
			got, err := reader.ListEvents(ctx, project, limit, byteLimit)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("list for %s with limit %d differs from events view: got %+v, want %+v, err %v", project, limit, got, want, err)
			}
			var ids []int64
			var uuids []string
			for _, e := range got {
				if e.ProjectID != project {
					t.Fatalf("list for %s returned a row from %s", project, e.ProjectID)
				}
				ids, uuids = append(ids, e.ID), append(uuids, e.UUID)
			}
			n := min(limit, len(expectedIDs))
			if !slices.Equal(ids, expectedIDs[:n]) || !slices.Equal(uuids, expectedUUIDs[:n]) {
				t.Fatalf("list for %s with limit %d returned IDs %v and UUIDs %v", project, limit, ids, uuids)
			}
			if n > 0 {
				got, err = reader.ListEvents(ctx, project, limit, byteLimit-1)
				var limitError *apierr.Error
				if got != nil || !errors.As(err, &limitError) ||
					limitError.GetStatus() != http.StatusTooManyRequests || limitError.Code != "result_byte_limit" {
					t.Fatalf("list at one byte below the limit returned %+v, %v", got, err)
				}
			}
		}
	}
}

func seedHostedListEvents(t *testing.T, ctx context.Context, writer *DuckLakeStore, key ProjectWriteKey) {
	t.Helper()
	if _, err := writer.InitializeHostedProject(ctx, key); err != nil {
		t.Fatal(err)
	}
	p, release, err := writer.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, err = p.DB.ExecContext(ctx, `INSERT INTO lake.current_events (
 id,project_id,uuid,event,distinct_id,properties,timestamp,timestamp_ms,event_time,received_at,received_at_ms,
 revision,source_id,message_id,event_type,context,is_imported,identity_snapshot,original_snapshot)
 SELECT id,?,? || '-' || label,'page_viewed','anonymous',properties,occurred,epoch_ms(occurred::TIMESTAMPTZ),occurred::TIMESTAMPTZ,
 '2026-11-13T11:00:00Z',epoch_ms(TIMESTAMPTZ '2026-11-13T11:00:00Z'),(label='revised')::UBIGINT,
 'source-' || label,'message-' || label,'track',body,(label='archive')::UTINYINT,identity_snapshot,''
 FROM (VALUES
  (20,'first','2026-11-13T09:00:00Z','{}','',''),
  (70,'revised','2026-11-13T10:00:00Z','{"revised":true}','{"user_agent":"browser"}',''),
  (80,'hidden-between','2026-11-13T10:00:00Z','{}','','{}'),
  (100,'archive','2001-01-01T00:00:00Z','{"text":"é"}','',''),
  (110,'hidden-last','2026-11-13T10:00:00Z','{}','','{}')
 ) AS fixture(id,label,occurred,properties,body,identity_snapshot)`, key.ProjectID, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
}

func readLegacyHostedListEvents(t *testing.T, ctx context.Context, r *HostedReader, project string, limit int) []event.Event {
	t.Helper()
	p, release, err := r.store.leaseHostedRead(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	rows, err := p.DB.QueryContext(ctx, `SELECT id,project_id,uuid,event,distinct_id,properties,timestamp,received_at,
source_id,message_id,event_type,context,is_imported FROM events ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	events := []event.Event{}
	for rows.Next() {
		var e event.Event
		var properties, body string
		var imported uint8
		if err := rows.Scan(&e.ID, &e.ProjectID, &e.UUID, &e.Event, &e.DistinctID, &properties,
			&e.Timestamp, &e.ReceivedAt, &e.SourceID, &e.MessageID, &e.EventType, &body, &imported); err != nil {
			t.Fatal(err)
		}
		e.Properties, e.Delivered, e.Imported = json.RawMessage(properties), true, imported != 0
		if body != "" {
			e.Context = json.RawMessage(body)
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return events
}
