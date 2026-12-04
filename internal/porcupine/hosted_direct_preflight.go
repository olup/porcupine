package porcupine

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
		return errors.Join(acceptance.ErrFlushDeferred, lakeapi.ErrNativeEffectsPending)
	}
	member.checkpoint.Sequence, member.checkpoint.Fingerprint, err = f.publisher.checkpoint(ctx, scope, member.tenant)
	return err
}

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
	register := func(query func(context.Context, string, ...any) (*sql.Rows, error)) error {
		rows, err := query(ctx, `SELECT * FROM register_hosted_direct_activity($1::text[],$2::text[],$3::text,$4::text) ORDER BY input_order`,
			pgx.QueryExecModeExec, projects, tickets, incarnation, f.native.Config.SharedSourceID)
		if err != nil {
			return err
		}
		defer rows.Close()
		return f.scanDirectActivities(rows, members, results)
	}
	err = register(f.publisher.control.QueryContext)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "PCA01" {
		return err
	}
	// An installation with a stronger default needs an explicit transaction
	// to let the function observe newly committed deletion fences.
	tx, err := f.publisher.control.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := register(tx.QueryContext); err != nil {
		return err
	}
	return tx.Commit()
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
				// Effects staged by a timed-out upload can need reconciliation
				// before this sealed batch can board again.
				results[member.index] = errors.Join(acceptance.ErrFlushDeferred, lakeapi.ErrNativeEffectsPending)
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
	rows, err := tx.QueryContext(ctx, `SELECT input_order,fenced,locked
FROM authorize_hosted_direct_projects($1::text[],$2::text[]) ORDER BY input_order`, pgx.QueryExecModeExec, projects, tenants)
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
