package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/observability"
)

type analyticalProjectLease func(context.Context, string) (*ProjectLake, func(), error)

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

// HostedReader attaches only existing, initialized hosted catalogs. It never
// creates a project, migrates its schema, or falls back to the legacy opener.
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
	ctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()
	return hostedRead(ctx, r, func(demand hostedEngineDemand) (AnalyticsResult, error) {
		return queryProject(ctx, r.leaseFor(demand), project, rawSQL, parameters, limits)
	})
}

func (r *HostedReader) Catalog(ctx context.Context, input EventCatalogInput) (EventCatalog, error) {
	return hostedRead(ctx, r, func(demand hostedEngineDemand) (EventCatalog, error) {
		return catalogProject(ctx, r.leaseFor(demand), input)
	})
}

func (r *HostedReader) Profile(ctx context.Context, project string, options EventProfileOptions, asOf time.Time) (EventProfileRead, error) {
	return hostedRead(ctx, r, func(demand hostedEngineDemand) (EventProfileRead, error) {
		return profileProject(ctx, r.leaseFor(demand), project, options, asOf)
	})
}

func hostedRead[T any](ctx context.Context, r *HostedReader, read func(hostedEngineDemand) (T, error)) (T, error) {
	result, err := read(hostedEngineQuery)
	if errors.Is(err, errDuckLakeOutOfMemory) && ctx.Err() == nil &&
		r.store.hostedMemoryLimit(hostedEngineQuery) < r.store.Config.MemoryLimitMB {
		r.store.observeHostedEngine("memory_retry")
		result, err = read(hostedEngineFullQuery)
	}
	r.observeHostedReadError(err)
	return result, err
}

func (r *HostedReader) observeHostedReadError(err error) {
	if errors.Is(err, ErrHostedEngineMemory) {
		if metrics := r.store.engineMetrics.Load(); metrics != nil {
			metrics.Add("porcupine_query_refused_total", 1, observability.Label{Name: "reason", Value: "memory"})
		}
	}
}

func (r *HostedReader) lease(ctx context.Context, project string) (*ProjectLake, func(), error) {
	return r.leaseWithDemand(ctx, project, hostedEngineQuery)
}

func (r *HostedReader) leaseFor(demand hostedEngineDemand) analyticalProjectLease {
	return func(ctx context.Context, project string) (*ProjectLake, func(), error) {
		return r.leaseWithDemand(ctx, project, demand)
	}
}

func (r *HostedReader) leaseWithDemand(ctx context.Context, project string, demand hostedEngineDemand) (*ProjectLake, func(), error) {
	p, release, _, err := r.leaseWithScope(ctx, project, demand)
	return p, release, err
}

func (r *HostedReader) leaseWithScope(ctx context.Context, project string, demand hostedEngineDemand) (*ProjectLake, func(), HostedProjectScope, error) {
	p, release, err := r.leaseEngine(ctx, project, demand)
	if err != nil {
		return nil, nil, HostedProjectScope{}, err
	}
	releaseEngine := func() {
		HostedQueryPhase(ctx, "engine_release", p.engineID)
		release()
	}
	// The catalog can be sealed by another worker while this attachment
	// is resident. Revalidate each read after pinning the local engine.
	HostedQueryPhase(ctx, "project_scope_lookup", p.engineID)
	scope, err := r.scope(ctx, project)
	if err != nil {
		releaseEngine()
		return nil, nil, HostedProjectScope{}, err
	}
	return p, releaseEngine, scope, nil
}

func (r *HostedReader) leaseEngine(ctx context.Context, project string, demand hostedEngineDemand) (*ProjectLake, func(), error) {
	s := r.store
	checked := false
	for {
		HostedQueryPhase(ctx, "engine_lease", 0)
		if err := s.Mu.Lock(ctx); err != nil {
			return nil, nil, err
		}
		if s.closed {
			s.Mu.Unlock()
			return nil, nil, errors.New("DuckLake is closed")
		}
		if p := s.Projects[project]; p != nil {
			HostedQueryPhase(ctx, "engine_reservation", p.engineID)
			release, err := s.leaseResidentProjectLocked(ctx, p, demand)
			s.Mu.Unlock()
			if err != nil {
				return nil, nil, err
			}
			return p, release, nil
		}
		if pending := s.opening[project]; pending != nil {
			s.Mu.Unlock()
			HostedQueryPhase(ctx, "engine_open_wait", 0)
			if err := pending.wait(ctx); err != nil {
				return nil, nil, err
			}
			continue
		}
		if checked {
			p, release, err := s.openResidentProjectLocked(ctx, project, true, demand)
			s.Mu.Unlock()
			return p, release, err
		}
		// Unknown and sealed projects cannot evict other attachments.
		s.Mu.Unlock()
		HostedQueryPhase(ctx, "project_scope_lookup", 0)
		if _, err := r.scope(ctx, project); err != nil {
			return nil, nil, err
		}
		checked = true
	}
}

// RecycleEngine retires the idle resident engine. Existing writer or
// maintenance leases must return first. Close outside the store lock, while
// reserving the opening entry so another accessor cannot race the close.
func (r *HostedReader) RecycleEngine(ctx context.Context, project string) bool {
	s := r.store
	if s.Mu.Lock(ctx) != nil {
		return false
	}
	p := s.Projects[project]
	if s.opening[project] != nil || (p != nil && len(p.leases) != 0) {
		s.Mu.Unlock()
		return false
	}
	if p == nil {
		s.Mu.Unlock()
		return true
	}
	pending := &projectOpening{done: make(chan struct{}), memoryLimitMB: p.memoryLimitMB}
	s.opening[project] = pending
	delete(s.Projects, project)
	s.Mu.Unlock()
	_ = p.DB.Close()
	_ = s.Mu.Lock(context.Background())
	delete(s.opening, project)
	close(pending.done)
	s.Mu.Unlock()
	return true
}

func (r *HostedReader) scope(ctx context.Context, project string) (HostedProjectScope, error) {
	s := r.store
	key := ProjectWriteKey{SourceID: s.Config.SharedSourceID, ProjectID: project}
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok || key.SourceID != registry.source {
		return HostedProjectScope{}, ErrProjectWriteFenceStale
	}
	if project == "" || len(project) > 1000 {
		return HostedProjectScope{}, ErrHostedProjectNotReady
	}
	bounded, cancel := registry.metadataContext(ctx)
	defer cancel()
	expected := SharedNativeCatalogID(key.SourceID, project)
	var fingerprint, catalog string
	var ready, deleted, exists bool
	var streamCatalog, streamID, state sql.NullString
	var identityReady sql.NullBool
	err := registry.db.QueryRowContext(bounded, `SELECT s.fingerprint,p.catalog_id,p.ready<>0,p.deleted<>0,
h.catalog_id,h.stream_id,h.state,h.identity_ready,to_regclass($3) IS NOT NULL
FROM pc_native_projects p JOIN pc_native_sources s USING(source_id)
LEFT JOIN pc_native_hosted_streams h USING(source_id,project_id)
WHERE p.source_id=$1 AND p.project_id=$2`, key.SourceID, project, SharedNativeSchema(expected)+".ducklake_snapshot").Scan(
		&fingerprint, &catalog, &ready, &deleted, &streamCatalog, &streamID, &state, &identityReady, &exists)
	if err != nil {
		return HostedProjectScope{}, err
	}
	if fingerprint != registry.fingerprint || catalog != expected {
		return HostedProjectScope{}, ErrProjectWriteFenceStale
	}
	if deleted {
		return HostedProjectScope{}, errSharedNativeDeleted
	}
	if !ready || !exists {
		return HostedProjectScope{}, ErrHostedProjectNotReady
	}
	if !streamID.Valid {
		// A restored catalog may still need the lazy bookkeeping cutover.
		return s.lookupHostedProjectScope(ctx, key, false)
	}
	if streamCatalog.String != expected || streamID.String == "" {
		return HostedProjectScope{}, ErrProjectWriteFenceStale
	}
	scope := HostedProjectScope{Key: key, CatalogID: expected, StreamID: streamID.String}
	return (hostedStreamState{Scope: scope, State: state.String, IdentityReady: identityReady.Bool}).openScope(false)
}

const duckLakeListEventBoundsSQL = `SELECT coalesce(min(id),0),coalesce(max(id),0) FROM (
 SELECT id FROM lake.current_events WHERE identity_snapshot='' ORDER BY id DESC LIMIT ?
)`

const duckLakeListEventsSQL = `SELECT id,project_id,uuid,event,distinct_id,properties,timestamp,received_at,
 source_id,message_id,event_type,context,is_imported FROM lake.current_events
 WHERE identity_snapshot='' AND id BETWEEN ? AND ? ORDER BY id DESC LIMIT ?`

// ListEvents returns a bounded view of recently retained public event rows.
func (r *HostedReader) ListEvents(ctx context.Context, project string, maxRows, maxBytes int) ([]event.Event, error) {
	return hostedRead(ctx, r, func(demand hostedEngineDemand) ([]event.Event, error) {
		return listHostedEvents(ctx, r.leaseFor(demand), project, maxRows, maxBytes)
	})
}

func listHostedEvents(ctx context.Context, lease analyticalProjectLease, project string, maxRows, maxBytes int) ([]event.Event, error) {
	p, release, err := lease(ctx, project)
	if err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	defer release()
	HostedQueryPhase(ctx, "begin_native_transaction", p.engineID)
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	defer func() {
		HostedQueryPhase(ctx, "native_transaction_close", p.engineID)
		_ = tx.Rollback()
	}()
	HostedQueryPhase(ctx, "native_execute", p.engineID)
	var minID, maxID int64
	if err := tx.QueryRowContext(ctx, duckLakeListEventBoundsSQL, maxRows).Scan(&minID, &maxID); err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	rows, err := tx.QueryContext(ctx, duckLakeListEventsSQL, minID, maxID, maxRows)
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
