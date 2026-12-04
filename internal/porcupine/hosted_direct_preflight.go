package porcupine

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/olup/porcupine/internal/acceptance"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
)

func (f *hostedLiveFlusher) prepareDirectLiveGroup(ctx context.Context, group *lakeapi.ProjectWriteGroup, members []hostedDirectFlushMember, batches []acceptance.FlushBatch, results []error) {
	if len(members) == 0 {
		return
	}
	registration, endRegistration := context.WithTimeout(ctx, hostedDirectPreflightTimeout)
	err := f.registerDirectActivities(registration, members, results)
	endRegistration()
	if err != nil {
		for i := range members {
			results[members[i].index] = err
		}
		return
	}
	var cold []*hostedDirectFlushMember
	for i := range members {
		member := &members[i]
		if results[member.index] == nil && member.scope.StreamID == "" {
			cold = append(cold, member)
		}
	}
	runHostedDirectWorkers(len(cold), func(i int) {
		member := cold[i]
		// The activity ticket is durable before possible DuckDB work starts.
		recovery, cancel := context.WithTimeout(ctx, hostedDirectPreflightTimeout)
		defer cancel()
		results[member.index] = f.loadColdDirectLiveState(recovery, member)
	})
	requests := make([]lakeapi.LiveEventIDRequest, 0, len(members))
	reserving := make([]*hostedDirectFlushMember, 0, len(members))
	for i := range members {
		member := &members[i]
		if results[member.index] == nil {
			batch := batches[member.index]
			fence := member.session.Fence(member.scope.StreamID)
			requests = append(requests, lakeapi.LiveEventIDRequest{Fence: fence, BatchID: batch.ID, Count: len(batch.Events)})
			reserving = append(reserving, member)
		}
	}
	reservations, reserveResults := group.ReserveLiveEventIDs(ctx, requests)
	for i, member := range reserving {
		results[member.index] = reserveResults[i]
		if reserveResults[i] == nil {
			batch := batches[member.index]
			member.prepared = &preparedHostedLiveCommit{
				flusher: f, session: member.session, fence: requests[i].Fence, batch: hostedLiveCommitBatch(member.scope, batch, member.tenant), canSplit: batch.CanSplit(),
				checkpoint: member.checkpoint, reservation: reservations[i], publishWithNative: member.publishWithNative,
			}
		}
	}
}

func (f *hostedLiveFlusher) loadColdDirectLiveState(ctx context.Context, member *hostedDirectFlushMember) error {
	key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: member.activity.project}
	scope, err := f.native.LookupDirectHostedProjectExisting(ctx, key)
	if err != nil {
		return err
	}
	member.scope = scope
	recovery, err := f.needsLiveRecovery(ctx, scope, member.tenant)
	if err != nil {
		return err
	}
	if recovery {
		return lakeapi.ErrNativeEffectsPending
	}
	member.checkpoint.Sequence, member.checkpoint.Fingerprint, err = f.publisher.checkpoint(ctx, scope, member.tenant)
	return err
}

func lockDirectLiveProjects(ctx context.Context, tx *sql.Tx, projects []string) ([]string, error) {
	// Match the single-project tenant-then-project lock order. A contended
	// lifecycle row defers only its own project. Read deletion fences in
	// a separate statement after these locks have been acquired.
	var locked []string
	err := tx.QueryRowContext(ctx, `
WITH tenants_locked AS MATERIALIZED (
 SELECT t.id FROM tenants t WHERE t.id IN (SELECT tenant_id FROM projects WHERE id=ANY($1::text[]))
 ORDER BY t.id FOR SHARE SKIP LOCKED
)
SELECT ARRAY(
 SELECT p.id FROM projects p JOIN tenants_locked t ON t.id=p.tenant_id
 WHERE p.id=ANY($1::text[]) ORDER BY p.id FOR SHARE OF p SKIP LOCKED
)`, projects).Scan(pgtype.NewMap().SQLScanner(&locked))
	return locked, err
}

const directLiveProjectFencedSQL = `p.id IS NULL OR t.id IS NULL
 OR EXISTS (SELECT 1 FROM project_deletions WHERE project_id=p.id)
 OR EXISTS (SELECT 1 FROM tenant_deletions WHERE tenant_id=t.id)`

func deferDirectLiveProject() error {
	return errors.Join(acceptance.ErrFlushDeferred, lakeapi.ErrProjectWriteBusy)
}

func (f *hostedLiveFlusher) registerDirectActivities(ctx context.Context, members []hostedDirectFlushMember, results []error) error {
	incarnation, err := f.incarnation.current()
	if err != nil {
		return err
	}
	projects, tickets := make([]string, len(members)), make([]string, len(members))
	for i, member := range members {
		projects[i], tickets[i] = member.activity.project, member.activity.ticket
	}
	return f.publisher.transaction(ctx, func(tx *sql.Tx) error {
		locked, err := lockDirectLiveProjects(ctx, tx, projects)
		if err != nil {
			return err
		}
		// Hosted control and native metadata use the same PostgreSQL database.
		// Look up existing registered streams and checkpoints as part of activity
		// registration. The native writer still pins and validates its stream.
		rows, err := tx.QueryContext(ctx, `
WITH checked AS MATERIALIZED (
 SELECT i.ord,i.project_id,i.ticket_id,p.tenant_id,r.quarantine_code IS NOT NULL AS quarantined,
   (`+directLiveProjectFencedSQL+`) AS fenced,
   i.project_id=ANY($4::text[]) AS locked
 FROM unnest($1::text[],$2::text[]) WITH ORDINALITY AS i(project_id,ticket_id,ord)
 LEFT JOIN projects p ON p.id=i.project_id LEFT JOIN tenants t ON t.id=p.tenant_id
 LEFT JOIN hosted_recovery_pending r ON r.project_id=i.project_id
), current_lease AS MATERIALIZED (SELECT `+hostedIncarnationCurrent("$3")+` AS valid),
registered AS (
 INSERT INTO hosted_project_activity(project_id,activity_id,incarnation_id)
 SELECT project_id,ticket_id,NULLIF($3,'') FROM checked,current_lease
 WHERE locked AND NOT fenced AND current_lease.valid
 RETURNING project_id
)
SELECT c.ord,coalesce(c.tenant_id,''),c.quarantined,c.fenced,l.valid,r.project_id IS NOT NULL,
 coalesce(n.catalog_id,''),coalesce(h.catalog_id,''),coalesce(h.stream_id,''),
 coalesce(n.ready<>0 AND n.deleted=0 AND h.identity_ready,false),
 coalesce(s.tenant_id,c.tenant_id,''),coalesce(s.sequence,0),coalesce(s.proof_sha,''),
 EXISTS(SELECT 1 FROM pipeline_effect_reservations
  WHERE source_id=$5 AND project_id=c.project_id AND catalog_id=h.catalog_id AND stream_id=h.stream_id)
 OR EXISTS(SELECT 1 FROM hosted_mutation_intents
  WHERE source_id=$5 AND project_id=c.project_id AND catalog_id=h.catalog_id AND stream_id=h.stream_id
  AND tenant_id=c.tenant_id AND state='ready'),
 s.sequence IS NOT NULL AND NOT EXISTS(
  SELECT 1 FROM pipeline_effect_definitions WHERE project_id=c.project_id AND tenant_id=c.tenant_id AND `+output.LivePipelineDefinitionPredicate+`)
FROM checked c CROSS JOIN current_lease l LEFT JOIN registered r USING(project_id)
LEFT JOIN pc_native_projects n ON n.source_id=$5 AND n.project_id=r.project_id
LEFT JOIN pc_native_hosted_streams h ON (h.source_id,h.project_id)=(n.source_id,n.project_id)
LEFT JOIN pipeline_effect_streams s ON (s.source_id,s.project_id,s.catalog_id,s.stream_id)=(h.source_id,h.project_id,h.catalog_id,h.stream_id)
ORDER BY c.ord`, projects, tickets, incarnation, locked, f.native.Config.SharedSourceID)
		if err != nil {
			return err
		}
		defer rows.Close()
		return f.scanDirectActivities(rows, members, results)
	})
}

func (f *hostedLiveFlusher) scanDirectActivities(rows *sql.Rows, members []hostedDirectFlushMember, results []error) error {
	for i := range members {
		if !rows.Next() {
			return errors.Join(rows.Err(), output.ErrPipelineConflict)
		}
		member := &members[i]
		var ord int
		var fenced, current, registered, usableScope, recovery bool
		var registeredCatalog, streamCatalog, streamID, checkpointTenant string
		if err := rows.Scan(&ord, &member.tenant, &member.quarantined, &fenced, &current, &registered,
			&registeredCatalog, &streamCatalog, &streamID, &usableScope, &checkpointTenant,
			&member.checkpoint.Sequence, &member.checkpoint.Fingerprint, &recovery, &member.publishWithNative); err != nil {
			return err
		}
		if ord != i+1 {
			return output.ErrPipelineConflict
		}
		switch {
		case !current:
			results[member.index] = errHostedIncarnationLost
		case fenced:
			results[member.index] = errHostedProjectFenced
		case !registered:
			results[member.index] = deferDirectLiveProject()
		default:
			key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: member.activity.project}
			if f.native.Config.Encrypted || !usableScope || streamID == "" ||
				registeredCatalog != streamCatalog || registeredCatalog != lakeapi.SharedNativeCatalogID(key.SourceID, key.ProjectID) {
				member.publishWithNative = false
				continue
			}
			member.scope = lakeapi.HostedProjectScope{Key: key, CatalogID: streamCatalog, StreamID: streamID}
			switch {
			case checkpointTenant != member.tenant:
				results[member.index] = output.ErrPipelineConflict
			case recovery:
				results[member.index] = lakeapi.ErrNativeEffectsPending
			}
		}
	}
	if rows.Next() {
		return output.ErrPipelineConflict
	}
	return rows.Err()
}

func authorizeDirectLiveProjects(ctx context.Context, tx *sql.Tx, inputs []lakeapi.DirectLiveAuthorization) ([]error, error) {
	projects, tenants := make([]string, len(inputs)), make([]string, len(inputs))
	for i, input := range inputs {
		projects[i], tenants[i] = input.Scope.Key.ProjectID, input.TenantID
	}
	locked, err := lockDirectLiveProjects(ctx, tx, projects)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `
SELECT i.ord,(`+directLiveProjectFencedSQL+`),i.project_id=ANY($3::text[])
FROM unnest($1::text[],$2::text[]) WITH ORDINALITY AS i(project_id,tenant_id,ord)
LEFT JOIN projects p ON p.id=i.project_id AND p.tenant_id=i.tenant_id
LEFT JOIN tenants t ON t.id=p.tenant_id ORDER BY i.ord`, projects, tenants, locked)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	results := make([]error, len(inputs))
	for i := range results {
		if !rows.Next() {
			return nil, errors.Join(rows.Err(), output.ErrPipelineConflict)
		}
		var ord int
		var fenced, owned bool
		if err := rows.Scan(&ord, &fenced, &owned); err != nil {
			return nil, err
		}
		if ord != i+1 {
			return nil, output.ErrPipelineConflict
		}
		switch {
		case fenced:
			results[i] = errHostedProjectFenced
		case !owned:
			results[i] = deferDirectLiveProject()
		}
	}
	if rows.Next() {
		return nil, output.ErrPipelineConflict
	}
	return results, rows.Err()
}
