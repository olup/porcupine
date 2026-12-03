package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/event"
)

type analyticalProjectLease func(context.Context, string) (*ProjectLake, func(), error)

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
	return queryProject(ctx, r.lease, project, rawSQL, parameters, limits)
}

func (r *HostedReader) Catalog(ctx context.Context, input EventCatalogInput) (EventCatalog, error) {
	return catalogProject(ctx, r.lease, input)
}

func (r *HostedReader) Profile(ctx context.Context, project string, options EventProfileOptions, asOf time.Time) (EventProfileRead, error) {
	return profileProject(ctx, r.lease, project, options, asOf)
}

func (r *HostedReader) lease(ctx context.Context, project string) (*ProjectLake, func(), error) {
	return r.store.leaseHostedRead(ctx, project)
}

func (s *DuckLakeStore) leaseHostedRead(ctx context.Context, project string) (*ProjectLake, func(), error) {
	key := ProjectWriteKey{SourceID: s.Config.SharedSourceID, ProjectID: project}
	if project == "" || len(project) > 1000 {
		return nil, nil, ErrHostedProjectNotReady
	}
	p, release, err := s.leaseHostedReaderEngine(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	// Pin the attachment before checking scope. Local eviction and
	// catalog removal cannot proceed while a validated read is in flight.
	if err := s.checkHostedReaderScope(ctx, key); err != nil {
		release()
		return nil, nil, err
	}
	return p, release, nil
}

func (s *DuckLakeStore) leaseHostedReaderEngine(ctx context.Context, key ProjectWriteKey) (*ProjectLake, func(), error) {
	checked := false
	for {
		if err := s.Mu.Lock(ctx); err != nil {
			return nil, nil, err
		}
		if s.closed {
			s.Mu.Unlock()
			return nil, nil, errors.New("DuckLake is closed")
		}
		if p := s.Projects[key.ProjectID]; p != nil {
			release := s.addProjectLease(p)
			s.Mu.Unlock()
			return p, release, nil
		}
		if pending := s.opening[key.ProjectID]; pending != nil {
			s.Mu.Unlock()
			if err := pending.wait(ctx); err != nil {
				return nil, nil, err
			}
			continue
		}
		if checked {
			p, release, err := s.openResidentProjectLocked(ctx, key.ProjectID, true)
			s.Mu.Unlock()
			return p, release, err
		}
		// Unknown and sealed projects must not evict other attachments.
		s.Mu.Unlock()
		if err := s.checkHostedReaderScope(ctx, key); err != nil {
			return nil, nil, err
		}
		checked = true
	}
}

func (s *DuckLakeStore) checkHostedReaderScope(ctx context.Context, key ProjectWriteKey) error {
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok || key.SourceID != registry.source {
		return ErrProjectWriteFenceStale
	}
	metadataCtx, cancel := registry.metadataContext(ctx)
	defer cancel()
	expected := SharedNativeCatalogID(key.SourceID, key.ProjectID)
	var fingerprint, catalog string
	var ready, deleted, exists bool
	var streamCatalog, streamID, state sql.NullString
	var identityReady sql.NullBool
	// Read scope and catalog presence in the same PostgreSQL statement on
	// every request. In particular, a resident attachment can outlive a
	// stream sealed or removed by a different worker.
	err := registry.db.QueryRowContext(metadataCtx, `SELECT s.fingerprint,p.catalog_id,p.ready<>0,p.deleted<>0,
h.catalog_id,h.stream_id,h.state,h.identity_ready,to_regclass($3) IS NOT NULL
FROM pc_native_projects p JOIN pc_native_sources s USING(source_id)
LEFT JOIN pc_native_hosted_streams h USING(source_id,project_id)
WHERE p.source_id=$1 AND p.project_id=$2`, key.SourceID, key.ProjectID, SharedNativeSchema(expected)+".ducklake_snapshot").Scan(
		&fingerprint, &catalog, &ready, &deleted, &streamCatalog, &streamID, &state, &identityReady, &exists)
	if err != nil {
		return err
	}
	if fingerprint != registry.fingerprint || catalog != expected {
		return ErrProjectWriteFenceStale
	}
	if deleted {
		return errSharedNativeDeleted
	}
	if !ready || !exists {
		return ErrHostedProjectNotReady
	}
	if !streamID.Valid {
		// Existing restored catalogs can still need the lazy bookkeeping cutover.
		_, err := s.lookupHostedProjectScope(ctx, key, false)
		return err
	}
	if streamCatalog.String != expected || streamID.String == "" {
		return ErrProjectWriteFenceStale
	}
	_, err = (hostedStreamState{State: state.String, IdentityReady: identityReady.Bool}).openScope(false)
	return err
}

const duckLakeListEventBoundsSQL = `SELECT coalesce(min(id),0),coalesce(max(id),0) FROM (
 SELECT id FROM lake.current_events WHERE identity_snapshot='' ORDER BY id DESC LIMIT ?
)`

const duckLakeListEventsSQL = `SELECT id,project_id,uuid,event,distinct_id,properties,timestamp,received_at,
 source_id,message_id,event_type,context,is_imported FROM lake.current_events
 WHERE identity_snapshot='' AND id BETWEEN ? AND ? ORDER BY id DESC LIMIT ?`

// ListEvents returns a bounded view of recently retained public event rows.
func (r *HostedReader) ListEvents(ctx context.Context, project string, maxRows, maxBytes int) ([]event.Event, error) {
	p, release, err := r.lease(ctx, project)
	if err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	defer release()
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	defer tx.Rollback()
	var minID, maxID int64
	if err := tx.QueryRowContext(ctx, duckLakeListEventBoundsSQL, maxRows).Scan(&minID, &maxID); err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	rows, err := tx.QueryContext(ctx, duckLakeListEventsSQL, minID, maxID, maxRows)
	if err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	defer rows.Close()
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
	if err := tx.Commit(); err != nil {
		return nil, DuckLakeQueryError(ctx, err)
	}
	return events, nil
}
