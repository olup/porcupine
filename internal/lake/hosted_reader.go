package lake

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/event"
)

type analyticalProject struct {
	*ProjectLake
	manifest *queryOwnedManifest
}

type analyticalProjectLease func(context.Context, string) (analyticalProject, func(), error)

type projectLakeLease func(context.Context, string) (*ProjectLake, func(), error)

func attachedProjectLease(lease projectLakeLease) analyticalProjectLease {
	return func(ctx context.Context, project string) (analyticalProject, func(), error) {
		p, release, err := lease(ctx, project)
		return analyticalProject{ProjectLake: p}, release, err
	}
}

type hostedQueryTraceKey struct{}

var hostedQueryEngineIDs atomic.Uint64

func WithHostedQueryTrace(ctx context.Context, trace func(string, uint64)) context.Context {
	return context.WithValue(ctx, hostedQueryTraceKey{}, trace)
}

func HostedQueryPhase(ctx context.Context, phase string, engineID uint64) {
	if trace, ok := ctx.Value(hostedQueryTraceKey{}).(func(string, uint64)); ok {
		trace(phase, engineID)
	}
}

// HostedReader reads existing hosted projects through a validated manifest or
// a DuckLake attachment.
type HostedReader struct {
	store *DuckLakeStore
}

func NewHostedReader(store *DuckLakeStore) (*HostedReader, error) {
	if store == nil || store.SharedCatalog == nil || store.Config.SharedSourceID == "" {
		return nil, errors.New("hosted reads require a shared native catalog")
	}
	return &HostedReader{store: store}, nil
}

func (r *HostedReader) Query(ctx context.Context, project, rawSQL string, parameters map[string]string, limits QueryExecutionLimits) (AnalyticsResult, error) {
	lease := r.leaseInteractive
	if limits.EventSelection != nil {
		lease = attachedProjectLease(r.lease)
	}
	return queryProject(ctx, lease, project, rawSQL, parameters, limits)
}

func (r *HostedReader) Catalog(ctx context.Context, input EventCatalogInput) (EventCatalog, error) {
	return catalogProject(ctx, r.leaseInteractive, input)
}

func (r *HostedReader) Profile(ctx context.Context, project string, options EventProfileOptions, asOf time.Time) (EventProfileRead, error) {
	return profileProject(ctx, r.leaseInteractive, project, options, asOf)
}

func (r *HostedReader) lease(ctx context.Context, project string) (*ProjectLake, func(), error) {
	HostedQueryPhase(ctx, "project_scope_lookup", 0)
	key := ProjectWriteKey{SourceID: r.store.Config.SharedSourceID, ProjectID: project}
	if _, err := r.store.lookupHostedProjectScope(ctx, key, false); err != nil {
		return nil, nil, err
	}
	HostedQueryPhase(ctx, "engine_lease", 0)
	p, release, err := r.store.leaseHostedProjectExistingMode(ctx, project, leaseExistingQueryProject)
	if err != nil {
		return nil, nil, err
	}
	return p, func() {
		HostedQueryPhase(ctx, "engine_release", p.engineID)
		release()
	}, nil
}

// RecycleEngine retires the idle resident engine. Existing writer or
// maintenance leases must return first. Close outside the store lock, while
// reserving the opening entry so another accessor cannot race the close.
func (r *HostedReader) RecycleEngine(ctx context.Context, project string) bool {
	s := r.store
	if s.Mu.Lock(ctx) != nil {
		return false
	}
	keys := []string{hostedQueryEngineKey(project), project}
	for _, key := range keys {
		p := s.Projects[key]
		if s.opening[key] != nil || (p != nil && len(p.leases) != 0) {
			s.Mu.Unlock()
			return false
		}
	}
	s.queryImages.take(project).remove()
	pending := &projectOpening{done: make(chan struct{})}
	var engines []*ProjectLake
	for _, key := range keys {
		if p := s.Projects[key]; p != nil {
			engines = append(engines, p)
			delete(s.Projects, key)
		}
		s.opening[key] = pending
	}
	s.Mu.Unlock()
	for _, p := range engines {
		_ = p.close()
	}
	_ = s.Mu.Lock(context.Background())
	for _, key := range keys {
		delete(s.opening, key)
	}
	close(pending.done)
	s.Mu.Unlock()
	return true
}

const duckLakeListEventBoundsSQL = `SELECT coalesce(min(id),0),coalesce(max(id),0) FROM (
 SELECT id FROM lake.current_events WHERE identity_snapshot='' ORDER BY id DESC LIMIT ?
)`

const duckLakeListEventsSQL = `SELECT id,project_id,uuid,event,distinct_id,properties,timestamp,received_at,
 source_id,message_id,event_type,context,is_imported FROM lake.current_events
 WHERE identity_snapshot='' AND id BETWEEN ? AND ? ORDER BY id DESC LIMIT ?`

// ListEvents returns a bounded view of recently retained public event rows.
func (r *HostedReader) ListEvents(ctx context.Context, project string, maxRows, maxBytes int) ([]event.Event, error) {
	p, release, err := r.leaseInteractive(ctx, project)
	if err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	defer release()
	HostedQueryPhase(ctx, "begin_native_transaction", p.engineID)
	tx, unbind, err := p.beginAnalyticalRead(ctx)
	if err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	defer unbind()
	defer func() {
		HostedQueryPhase(ctx, "native_transaction_close", p.engineID)
		_ = tx.Rollback()
	}()
	HostedQueryPhase(ctx, "native_execute", p.engineID)
	var minID, maxID int64
	if err := tx.QueryRowContext(ctx, p.analyticalSQL(duckLakeListEventBoundsSQL), maxRows).Scan(&minID, &maxID); err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	rows, err := tx.QueryContext(ctx, p.analyticalSQL(duckLakeListEventsSQL), minID, maxID, maxRows)
	if err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	defer func() {
		HostedQueryPhase(ctx, "native_rows_close", p.engineID)
		_ = rows.Close()
	}()
	HostedQueryPhase(ctx, "native_result_read", p.engineID)
	events := []event.Event{}
	size := len(`{"events":[]}`)
	for rows.Next() {
		var e event.Event
		var properties, body string
		var imported uint8
		if err := rows.Scan(&e.ID, &e.ProjectID, &e.UUID, &e.Event, &e.DistinctID, &properties,
			&e.Timestamp, &e.ReceivedAt, &e.SourceID, &e.MessageID, &e.EventType, &body, &imported); err != nil {
			return nil, DuckLakeQueryError(ctx, err)
		}
		e.Properties, e.Context = json.RawMessage(properties), json.RawMessage(body)
		e.Delivered, e.Imported = true, imported != 0
		if body == "" {
			e.Context = nil
		}
		encoded, err := json.Marshal(e)
		if err != nil {
			return nil, DuckLakeQueryError(ctx, err)
		}
		size += len(encoded) + 1
		if size > maxBytes {
			return nil, apierr.Detailed(429, "result_byte_limit", "analytics result byte limit reached", "Retry with a smaller limit.", "")
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	HostedQueryPhase(ctx, "native_commit", p.engineID)
	if err := tx.Commit(); err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	return events, nil
}
