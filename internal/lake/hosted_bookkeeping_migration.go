package lake

import (
	"context"
	"database/sql"
	"errors"
)

const hostedBookkeepingRegistryStep = `
CREATE TABLE pc_native_hosted_streams (
 source_id text NOT NULL, project_id text NOT NULL, catalog_id text NOT NULL, stream_id text NOT NULL,
 fence_epoch bigint NOT NULL CHECK(fence_epoch>=0), fence_nonce text NOT NULL,
 generation bigint NOT NULL CHECK(generation>=0), state text NOT NULL CHECK(state IN ('open','sealed')),
 next_effect_seq bigint NOT NULL CHECK(next_effect_seq>=0), ack_effect_seq bigint NOT NULL CHECK(ack_effect_seq BETWEEN 0 AND next_effect_seq),
 sealed_effect_seq bigint, identity_ready boolean NOT NULL, tenant_id text,
 PRIMARY KEY(source_id,project_id), UNIQUE(source_id,project_id,stream_id),
 FOREIGN KEY(source_id,project_id) REFERENCES pc_native_projects(source_id,project_id),
 CHECK((state='open' AND sealed_effect_seq IS NULL) OR
       (state='sealed' AND sealed_effect_seq IS NOT NULL AND sealed_effect_seq=next_effect_seq))
);
CREATE TABLE pc_native_hosted_proofs (
 source_id text NOT NULL, project_id text NOT NULL, stream_id text NOT NULL,
 proof_version integer NOT NULL CHECK(proof_version>0), effect_seq bigint NOT NULL CHECK(effect_seq>0),
 operation_id text NOT NULL, input_fingerprint text NOT NULL, proof_fingerprint text NOT NULL,
 kind text NOT NULL, evidence_json text NOT NULL CHECK(octet_length(evidence_json)<=2097152),
 day text NOT NULL, accepted_live bigint NOT NULL CHECK(accepted_live>=0),
 accepted_import bigint NOT NULL CHECK(accepted_import>=0),
 PRIMARY KEY(source_id,project_id,stream_id,effect_seq),
 UNIQUE(source_id,project_id,stream_id,operation_id),
 FOREIGN KEY(source_id,project_id,stream_id) REFERENCES pc_native_hosted_streams(source_id,project_id,stream_id)
);
CREATE INDEX pc_native_hosted_proofs_usage ON pc_native_hosted_proofs(source_id,project_id,stream_id,day,effect_seq DESC);

CREATE FUNCTION pc_native_apply_hosted_commit(catalog_schema text, change jsonb) RETURNS void
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
 source text := change->>'source';
 project text := change->>'project';
 catalog text := change->>'catalog';
 stream text := change->>'stream';
 epoch bigint := (change->>'epoch')::bigint;
 nonce text := change->>'nonce';
 expected_generation bigint := (change->>'generation')::bigint;
 expected_high bigint := (change->>'high')::bigint;
 checkpointed boolean := (change->>'checkpointed')::boolean;
 proof jsonb := change->'proof';
 tenant text := proof->>'tenant';
BEGIN
 IF catalog_schema IS DISTINCT FROM 'pc_lake_' || replace(catalog,'-','') THEN
   RAISE EXCEPTION 'hosted commit scope does not match the DuckLake catalog';
 END IF;
 BEGIN
  UPDATE pc_native_hosted_streams h
  SET generation=h.generation+1, fence_epoch=epoch, fence_nonce=nonce,
      next_effect_seq=h.next_effect_seq+CASE WHEN proof IS NULL THEN 0 ELSE 1 END,
      ack_effect_seq=CASE WHEN checkpointed THEN expected_high ELSE h.ack_effect_seq END,
      tenant_id=coalesce(h.tenant_id,tenant)
  WHERE h.source_id=source AND h.project_id=project AND h.catalog_id=catalog AND h.stream_id=stream
  AND h.generation=expected_generation AND h.next_effect_seq=expected_high AND h.state='open' AND h.identity_ready
  AND ((h.fence_epoch=epoch AND h.fence_nonce=nonce) OR (checkpointed AND h.fence_epoch<epoch))
  AND (proof IS NULL OR h.tenant_id IS NULL OR h.tenant_id=tenant)
  AND EXISTS (SELECT 1 FROM pc_native_projects p WHERE p.source_id=source AND p.project_id=project
              AND p.catalog_id=catalog AND p.ready=1 AND p.deleted=0);
  IF NOT FOUND THEN
    RAISE EXCEPTION 'hosted commit guard changed' USING ERRCODE='40001';
  END IF;
 EXCEPTION WHEN serialization_failure THEN
   RAISE EXCEPTION 'hosted commit guard changed' USING ERRCODE='40001';
 END;
 IF proof IS NOT NULL THEN
   INSERT INTO pc_native_hosted_proofs
     (source_id,project_id,stream_id,proof_version,effect_seq,operation_id,input_fingerprint,proof_fingerprint,
      kind,evidence_json,day,accepted_live,accepted_import)
   VALUES (source,project,stream,(proof->>'version')::integer,expected_high+1,proof->>'operation',
     proof->>'input_fingerprint',proof->>'proof_fingerprint',proof->>'kind',proof->>'evidence',proof->>'day',
     (proof->>'live')::bigint,(proof->>'imported')::bigint);
 END IF;
END
$$;
CREATE FUNCTION pc_native_capture_hosted_commit() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
 IF NEW.author='porcupine-bookkeeping-v1' THEN
   PERFORM pc_native_apply_hosted_commit(TG_TABLE_SCHEMA,NEW.commit_extra_info::jsonb);
   NEW.commit_extra_info := NULL;
 END IF;
 RETURN NEW;
END
$$;
CREATE FUNCTION pc_native_install_hosted_commit_trigger(catalog_schema text) RETURNS void
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
 EXECUTE format('CREATE TRIGGER pc_native_hosted_commit BEFORE INSERT ON %I.ducklake_snapshot_changes
 FOR EACH ROW EXECUTE FUNCTION pc_native_capture_hosted_commit()',catalog_schema);
END
$$;
`

// Called by the explicit hosted catalog cutover under the initialization and
// project write locks. The scoped trigger and the initial state go live together.
func (s *DuckLakeStore) migrateHostedBookkeeping(ctx context.Context, p *ProjectLake, key ProjectWriteKey) (HostedProjectScope, error) {
	legacy, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return HostedProjectScope{}, err
	}
	defer legacy.Rollback()
	scope, err := readHostedProjectScopeState(ctx, legacy, key, true)
	if err != nil {
		return HostedProjectScope{}, err
	}
	if err := checkNativeProjectNotDeleted(ctx, legacy); err != nil {
		return HostedProjectScope{}, err
	}
	var identity string
	if err := legacy.QueryRowContext(ctx, `SELECT (SELECT id FROM lake.catalog_identity)`).Scan(&identity); err != nil {
		return HostedProjectScope{}, err
	}
	if identity != scope.CatalogID {
		return HostedProjectScope{}, ErrProjectWriteFenceStale
	}
	state := hostedStreamState{Scope: scope}
	if err := legacy.QueryRowContext(ctx, `SELECT fence_epoch,fence_nonce,CAST(generation AS BIGINT),state,
CAST(next_effect_seq AS BIGINT),CAST(ack_effect_seq AS BIGINT),CAST(sealed_effect_seq AS BIGINT),identity_ready,tenant_id
FROM lake.hosted_write_guard WHERE id=1`).Scan(&state.Epoch, &state.Nonce, &state.Generation, &state.State,
		&state.High, &state.Ack, &state.Sealed, &state.IdentityReady, &state.Tenant); err != nil {
		return HostedProjectScope{}, err
	}
	if err := auditNativeEffectHistory(ctx, legacy, state.High); err != nil {
		return HostedProjectScope{}, err
	}
	tx, err := s.SharedCatalog.BeginTx(ctx, nil)
	if err != nil {
		return HostedProjectScope{}, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO pc_native_hosted_streams
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,generation,state,next_effect_seq,
 ack_effect_seq,sealed_effect_seq,identity_ready,tenant_id)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, key.SourceID, key.ProjectID, scope.CatalogID, scope.StreamID,
		state.Epoch, state.Nonce, state.Generation, state.State, state.High, state.Ack, state.Sealed, state.IdentityReady, state.Tenant); err != nil {
		return HostedProjectScope{}, err
	}
	if state.High > 0 {
		if err := copyLegacyHostedProofs(ctx, legacy, tx, scope); err != nil {
			return HostedProjectScope{}, err
		}
	}
	if err := legacy.Rollback(); err != nil {
		return HostedProjectScope{}, err
	}
	if _, err := tx.ExecContext(ctx, `SELECT pc_native_install_hosted_commit_trigger($1)`, SharedNativeSchema(scope.CatalogID)); err != nil {
		return HostedProjectScope{}, err
	}
	if err := tx.Commit(); err != nil {
		return HostedProjectScope{}, err
	}
	return state.openScope(false)
}

func copyLegacyHostedProofs(ctx context.Context, legacy, tx *sql.Tx, scope HostedProjectScope) error {
	rows, err := legacy.QueryContext(ctx, "SELECT "+nativeProofColumns+" FROM lake.native_commit_proofs ORDER BY effect_seq")
	if err != nil {
		return err
	}
	defer rows.Close()
	totals := make(map[string]NativeSourceTotals)
	for rows.Next() {
		var version int
		var seq int64
		var id, input, fingerprint, kind, raw string
		if err := rows.Scan(&version, &seq, &id, &input, &fingerprint, &kind, &raw); err != nil {
			return err
		}
		e, err := decodeNativeCommitProof(version, seq, id, input, fingerprint, kind, raw, scope)
		if err != nil {
			return err
		}
		total := e.Totals[0]
		previous := totals[total.Day]
		if total.Live-e.AcceptedLive != previous.Live || total.Import-e.AcceptedImport != previous.Import {
			return ErrNativeEvidenceGap
		}
		totals[total.Day] = total
		if _, err := tx.ExecContext(ctx, `INSERT INTO pc_native_hosted_proofs
(source_id,project_id,stream_id,`+nativeProofColumns+`,day,accepted_live,accepted_import)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID,
			version, seq, id, input, fingerprint, kind, raw, total.Day, total.Live, total.Import); err != nil {
			return err
		}
	}
	return errors.Join(rows.Err(), rows.Close())
}

// A restored catalog can predate the PostgreSQL bookkeeping migration. Only
// existing, ready hosted catalogs can be upgraded from discovery. Provisioning
// a missing catalog or choosing its first stream still requires initialization.
func (s *DuckLakeStore) lookupHostedStream(ctx context.Context, key ProjectWriteKey) (hostedStreamState, error) {
	state, err := readHostedStream(ctx, s.SharedCatalog, key)
	if !errors.Is(err, ErrHostedProjectNotReady) {
		return state, err
	}
	record, err := s.existingHostedRecord(ctx, key.ProjectID)
	if err != nil {
		return state, err
	}
	if record.CatalogID != SharedNativeCatalogID(key.SourceID, key.ProjectID) {
		return state, ErrProjectWriteFenceStale
	}
	p, release, err := s.leaseHostedProjectExisting(ctx, key.ProjectID)
	if err != nil {
		return state, err
	}
	defer release()
	if err := p.write.Lock(ctx); err != nil {
		return state, err
	}
	defer p.write.Unlock()
	finish, err := s.sharedNativeInitialization(ctx, key.ProjectID)
	if err != nil {
		return state, err
	}
	defer finish()
	state, err = readHostedStream(ctx, s.SharedCatalog, key)
	if !errors.Is(err, ErrHostedProjectNotReady) {
		return state, err
	}
	version, err := lakeCatalogVersion(ctx, p.DB, false)
	if err != nil {
		return state, err
	}
	if version != hostedLakeSchemaVersion {
		return state, ErrHostedProjectNotReady
	}
	_, err = s.migrateHostedBookkeeping(ctx, p, key)
	if err != nil && !errors.Is(err, ErrProjectWriteSealed) {
		return state, err
	}
	return readHostedStream(ctx, s.SharedCatalog, key)
}
