package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strconv"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

const hostedMutationSchemaV1 = `
CREATE TABLE hosted_mutation_capacity (
	scope_kind TEXT NOT NULL CHECK(scope_kind IN ('instance','tenant')),
	scope_id TEXT NOT NULL,
	retained_bytes BIGINT NOT NULL CHECK(retained_bytes>=0),
	PRIMARY KEY(scope_kind,scope_id)
);
INSERT INTO hosted_mutation_capacity (scope_kind,scope_id,retained_bytes) VALUES ('instance','',0);
CREATE TABLE hosted_mutation_projects (
	source_id TEXT NOT NULL, project_id TEXT NOT NULL, tenant_id TEXT NOT NULL,
	catalog_id TEXT NOT NULL, stream_id TEXT NOT NULL,
	revision BIGINT NOT NULL DEFAULT 0 CHECK(revision>=0),
	accepted_through BIGINT NOT NULL DEFAULT 0 CHECK(accepted_through>=0),
	settled_through BIGINT NOT NULL DEFAULT 0 CHECK(settled_through BETWEEN 0 AND accepted_through),
	retained_bytes BIGINT NOT NULL DEFAULT 0 CHECK(retained_bytes>=0),
	PRIMARY KEY(source_id,project_id)
);
CREATE TABLE hosted_mutation_intents (
	source_id TEXT NOT NULL, project_id TEXT NOT NULL, tenant_id TEXT NOT NULL,
	catalog_id TEXT NOT NULL, stream_id TEXT NOT NULL, mutation_id TEXT NOT NULL,
	key_hash TEXT NOT NULL, request_hash TEXT NOT NULL, actor_hash TEXT NOT NULL,
	operation TEXT NOT NULL CHECK(operation IN ('edit','delete')),
	expected_revision BIGINT NOT NULL CHECK(expected_revision>=0),
	revision BIGINT NOT NULL CHECK(revision>expected_revision),
	state TEXT NOT NULL CHECK(state IN ('staging','ready','applied','failed','aborted')),
	acceptance_order BIGINT,
	body_key TEXT NOT NULL, body_sha256 TEXT NOT NULL, body_bytes BIGINT NOT NULL CHECK(body_bytes>0),
	body_version TEXT NOT NULL DEFAULT '', body_prefix TEXT NOT NULL,
	created_at TEXT NOT NULL, applied_at TEXT NOT NULL DEFAULT '', error_code TEXT NOT NULL DEFAULT '',
	PRIMARY KEY(source_id,project_id,mutation_id),
	UNIQUE(source_id,project_id,acceptance_order),
	FOREIGN KEY(source_id,project_id) REFERENCES hosted_mutation_projects(source_id,project_id),
	CHECK((acceptance_order IS NULL)=(state IN ('staging','aborted')))
);
CREATE UNIQUE INDEX hosted_mutation_idempotency
	ON hosted_mutation_intents(source_id,project_id,key_hash) WHERE state<>'aborted';
CREATE UNIQUE INDEX hosted_mutation_one_unresolved
	ON hosted_mutation_intents(source_id,project_id) WHERE state IN ('staging','ready');
`

const hostedEventDeletionSchema = `ALTER TABLE hosted_mutation_intents ADD COLUMN matched_count INTEGER
CHECK (matched_count IS NULL OR (operation='delete' AND matched_count BETWEEN 0 AND 1000));`

const hostedEventCorrectionSchema = `ALTER TABLE hosted_mutation_intents
DROP CONSTRAINT hosted_mutation_intents_check2,
ADD CONSTRAINT hosted_mutation_intents_matched_count_check CHECK (matched_count IS NULL OR matched_count BETWEEN 0 AND 1000),
ADD COLUMN rollback_digest TEXT NOT NULL DEFAULT ''
CHECK (rollback_digest='' OR (operation='edit' AND matched_count IS NOT NULL AND rollback_digest ~ '^[0-9a-f]{64}$'));`

const hostedMutationProjectCapacity int64 = 128 << 20
const hostedMutationInstanceCapacity int64 = 8 << 30
const hostedMutationTenantCapacity int64 = 1 << 30

var errHostedMutationBusy = errors.New("a project mutation is unresolved")
var errHostedMutationCapacity = errors.New("hosted mutation storage capacity exhausted")
var errHostedMutationConflict = errors.New("hosted mutation intent conflicts with original request")

type hostedMutationIntent struct {
	scope                                             lakeapi.HostedProjectScope
	tenant, id, keyHash, requestHash, actorHash       string
	operation, state, createdAt, appliedAt, errorCode string
	rollbackDigest                                    string
	revision, expected                                int64
	order                                             sql.NullInt64
	matchedCount                                      sql.NullInt64
	body                                              lakeapi.ImmutableObjectRef
	prefix                                            string
}

const hostedMutationColumns = `source_id,project_id,catalog_id,stream_id,tenant_id,mutation_id,key_hash,request_hash,actor_hash,
operation,state,created_at,applied_at,error_code,revision,expected_revision,acceptance_order,body_key,body_sha256,body_bytes,body_version,body_prefix,matched_count,rollback_digest`

type hostedMutationQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func scanHostedMutation(row *sql.Row) (hostedMutationIntent, error) {
	var i hostedMutationIntent
	err := row.Scan(&i.scope.Key.SourceID, &i.scope.Key.ProjectID, &i.scope.CatalogID, &i.scope.StreamID, &i.tenant, &i.id, &i.keyHash, &i.requestHash, &i.actorHash,
		&i.operation, &i.state, &i.createdAt, &i.appliedAt, &i.errorCode, &i.revision, &i.expected, &i.order, &i.body.Key, &i.body.SHA256, &i.body.Bytes, &i.body.VersionID, &i.prefix, &i.matchedCount, &i.rollbackDigest)
	return i, err
}

func hostedMutationBy(ctx context.Context, query hostedMutationQuery, scope lakeapi.HostedProjectScope, tenant, filter, value string) (hostedMutationIntent, error) {
	return scanHostedMutation(query.QueryRowContext(ctx, `SELECT `+hostedMutationColumns+` FROM hosted_mutation_intents
WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4 AND tenant_id=$5 AND state<>'aborted' AND `+filter+`=$6`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, tenant, value))
}

func hostedMutationProjectRevision(ctx context.Context, query hostedMutationQuery, scope lakeapi.HostedProjectScope, tenant string) (int64, error) {
	var revision int64
	err := query.QueryRowContext(ctx, `SELECT revision FROM hosted_mutation_projects WHERE source_id=$1 AND project_id=$2
AND catalog_id=$3 AND stream_id=$4 AND tenant_id=$5`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, tenant).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return revision, err
}

// reserveHostedMutationTx records exact ownership before PUT. The project
// session serializes staging with mutation application and ordering cuts.
func reserveHostedMutationTx(ctx context.Context, tx *sql.Tx, i hostedMutationIntent) error {
	if i.body.Bytes <= 0 || i.body.Bytes > lakeapi.MaxImmutableEffectObjectBytes {
		return errHostedMutationCapacity
	}
	if err := chargeHostedMutationTx(ctx, tx, i.tenant, i.body.Bytes); err != nil {
		return err
	}
	if err := lockActiveHostedMutationProject(ctx, tx, i.scope.Key.ProjectID, i.tenant); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO hosted_mutation_projects(source_id,project_id,tenant_id,catalog_id,stream_id)
VALUES($1,$2,$3,$4,$5) ON CONFLICT(source_id,project_id) DO NOTHING`, i.scope.Key.SourceID, i.scope.Key.ProjectID, i.tenant, i.scope.CatalogID, i.scope.StreamID); err != nil {
		return err
	}
	var revision, bytes int64
	err := tx.QueryRowContext(ctx, `SELECT revision,retained_bytes FROM hosted_mutation_projects
WHERE source_id=$1 AND project_id=$2 AND tenant_id=$3 AND catalog_id=$4 AND stream_id=$5 FOR UPDATE`, i.scope.Key.SourceID, i.scope.Key.ProjectID, i.tenant, i.scope.CatalogID, i.scope.StreamID).Scan(&revision, &bytes)
	if err != nil {
		return err
	}
	if bytes > hostedMutationProjectCapacity-i.body.Bytes {
		return errHostedMutationCapacity
	}
	if i.revision <= max(i.expected, revision) {
		return errHostedMutationConflict
	}
	var unresolved bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM hosted_mutation_intents
WHERE source_id=$1 AND project_id=$2 AND state IN ('staging','ready'))`, i.scope.Key.SourceID, i.scope.Key.ProjectID).Scan(&unresolved); err != nil {
		return err
	}
	if unresolved {
		return errHostedMutationBusy
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO hosted_mutation_intents
(source_id,project_id,tenant_id,catalog_id,stream_id,mutation_id,key_hash,request_hash,actor_hash,operation,
expected_revision,revision,state,body_key,body_sha256,body_bytes,body_prefix,created_at,matched_count,rollback_digest)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,'staging',$13,$14,$15,$16,$17,$18,$19)`,
		i.scope.Key.SourceID, i.scope.Key.ProjectID, i.tenant, i.scope.CatalogID, i.scope.StreamID, i.id, i.keyHash, i.requestHash, i.actorHash, i.operation, i.expected, i.revision, i.body.Key, i.body.SHA256, i.body.Bytes, i.prefix, i.createdAt, i.matchedCount, i.rollbackDigest); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE hosted_mutation_projects SET revision=$3,retained_bytes=retained_bytes+$4
WHERE source_id=$1 AND project_id=$2`, i.scope.Key.SourceID, i.scope.Key.ProjectID, i.revision, i.body.Bytes)
	return err
}

func chargeHostedMutationTx(ctx context.Context, tx *sql.Tx, tenant string, bytes int64) error {
	var used int64
	err := tx.QueryRowContext(ctx, `UPDATE hosted_mutation_capacity SET retained_bytes=retained_bytes+$1
WHERE scope_kind='instance' AND scope_id='' AND retained_bytes<=$2 RETURNING retained_bytes`, bytes, hostedMutationInstanceCapacity-bytes).Scan(&used)
	if errors.Is(err, sql.ErrNoRows) {
		return errHostedMutationCapacity
	}
	if err != nil {
		return err
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO hosted_mutation_capacity(scope_kind,scope_id,retained_bytes) VALUES('tenant',$1,$2)
ON CONFLICT(scope_kind,scope_id) DO UPDATE SET retained_bytes=hosted_mutation_capacity.retained_bytes+excluded.retained_bytes
WHERE hosted_mutation_capacity.retained_bytes<=$3 RETURNING retained_bytes`, tenant, bytes, hostedMutationTenantCapacity-bytes).Scan(&used)
	if errors.Is(err, sql.ErrNoRows) {
		return errHostedMutationCapacity
	}
	return err
}

func lockActiveHostedMutationProject(ctx context.Context, tx *sql.Tx, project, tenant string) error {
	var id string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM tenants WHERE id=$1 FOR UPDATE`, tenant).Scan(&id); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM projects WHERE id=$1 AND tenant_id=$2 FOR UPDATE`, project, tenant).Scan(&id); err != nil {
		return err
	}
	var deleting bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM project_deletions WHERE project_id=$1)
OR EXISTS(SELECT 1 FROM tenant_deletions WHERE tenant_id=$2)`, project, tenant).Scan(&deleting)
	if err == nil && deleting {
		return sql.ErrNoRows
	}
	return err
}

func acceptHostedMutationIntentTx(ctx context.Context, tx *sql.Tx, i hostedMutationIntent) error {
	settled := 0
	if i.state == "applied" {
		settled = 1
	}
	var order int64
	err := tx.QueryRowContext(ctx, `UPDATE hosted_mutation_projects SET accepted_through=accepted_through+1,settled_through=settled_through+$7
WHERE source_id=$1 AND project_id=$2 AND tenant_id=$3 AND catalog_id=$4 AND stream_id=$5
AND accepted_through=settled_through AND accepted_through<$6 RETURNING accepted_through`,
		i.scope.Key.SourceID, i.scope.Key.ProjectID, i.tenant, i.scope.CatalogID, i.scope.StreamID, int64(math.MaxInt64), settled).Scan(&order)
	if err != nil {
		return err
	}
	var id string
	return tx.QueryRowContext(ctx, `UPDATE hosted_mutation_intents SET state=$7,body_version=$4,acceptance_order=$5,applied_at=$8
WHERE source_id=$1 AND project_id=$2 AND mutation_id=$3 AND state='staging' AND body_sha256=$6 AND body_key=$9 AND body_bytes=$10 RETURNING mutation_id`,
		i.scope.Key.SourceID, i.scope.Key.ProjectID, i.id, i.body.VersionID, order, i.body.SHA256, i.state, i.appliedAt, i.body.Key, i.body.Bytes).Scan(&id)
}

func (i hostedMutationIntent) response(uuid string) MutationResponse {
	return MutationResponse{MutationID: i.id, ProjectID: i.scope.Key.ProjectID, UUID: uuid, Revision: strconv.FormatInt(i.revision, 10), Operation: i.operation, State: i.responseState(), CreatedAt: i.createdAt, AppliedAt: i.appliedAt, ErrorCode: i.errorCode}
}

func (i hostedMutationIntent) responseState() string {
	if i.state == "ready" {
		return "pending"
	}
	return i.state
}

func (i hostedMutationIntent) batchCounts() (matched, applied, failed int) {
	matched = int(i.matchedCount.Int64)
	switch i.state {
	case "applied":
		applied = matched
	case "failed":
		failed = matched
	}
	return matched, applied, failed
}

func finishHostedMutationTx(ctx context.Context, tx *sql.Tx, i hostedMutationIntent, evidence lakeapi.NativeCommitEvidence) error {
	if !i.order.Valid || i.state != "ready" {
		return errHostedMutationConflict
	}
	state := hostedMutationTerminalState(evidence)
	var id string
	err := tx.QueryRowContext(ctx, `UPDATE hosted_mutation_intents SET state=$4,applied_at=$5,error_code=$6
WHERE source_id=$1 AND project_id=$2 AND mutation_id=$3 AND state='ready' AND acceptance_order=$7 AND body_sha256=$8
RETURNING mutation_id`, i.scope.Key.SourceID, i.scope.Key.ProjectID, i.id, state, evidence.AccountedAt.Format(time.RFC3339Nano), evidence.Mutation.ErrorCode, i.order.Int64, i.body.SHA256).Scan(&id)
	if err != nil {
		return err
	}
	var order int64
	return tx.QueryRowContext(ctx, `UPDATE hosted_mutation_projects SET settled_through=$6
WHERE source_id=$1 AND project_id=$2 AND tenant_id=$3 AND catalog_id=$4 AND stream_id=$5
AND accepted_through=$6 AND settled_through=$6-1 RETURNING settled_through`,
		i.scope.Key.SourceID, i.scope.Key.ProjectID, i.tenant, i.scope.CatalogID, i.scope.StreamID, i.order.Int64).Scan(&order)
}

func hostedMutationTerminalState(evidence lakeapi.NativeCommitEvidence) string {
	if evidence.Mutation.ErrorCode != "" {
		return "failed"
	}
	return "applied"
}

func (i hostedMutationIntent) settledBy(evidence lakeapi.NativeCommitEvidence) bool {
	return i.order.Valid && i.state == hostedMutationTerminalState(evidence) &&
		i.errorCode == evidence.Mutation.ErrorCode && i.appliedAt == evidence.AccountedAt.Format(time.RFC3339Nano) &&
		i.matchesProof(evidence)
}

func (i hostedMutationIntent) matchesProof(evidence lakeapi.NativeCommitEvidence) bool {
	outcome := evidence.Mutation
	return i.body.SHA256 == evidence.InputFingerprint && i.revision == int64(outcome.Revision) &&
		(i.operation == "delete") == outcome.Deleted && i.matchedCount.Valid == (outcome.MatchedCount != nil) &&
		(!i.matchedCount.Valid || i.matchedCount.Int64 == int64(*outcome.MatchedCount))
}

func retireHostedMutationStagingTx(ctx context.Context, tx *sql.Tx, scope lakeapi.HostedProjectScope, tenant, createdBefore string) error {
	_, err := tx.ExecContext(ctx, `UPDATE hosted_mutation_intents SET state='aborted'
WHERE source_id=$1 AND project_id=$2 AND tenant_id=$3 AND catalog_id=$4 AND stream_id=$5
AND state='staging' AND created_at<$6`, scope.Key.SourceID, scope.Key.ProjectID, tenant, scope.CatalogID, scope.StreamID, createdBefore)
	return err
}

func abortHostedMutationStagingTx(ctx context.Context, tx *sql.Tx, i hostedMutationIntent) error {
	var id string
	return tx.QueryRowContext(ctx, `UPDATE hosted_mutation_intents SET state='aborted'
WHERE source_id=$1 AND project_id=$2 AND mutation_id=$3 AND state='staging' AND body_sha256=$4 RETURNING mutation_id`,
		i.scope.Key.SourceID, i.scope.Key.ProjectID, i.id, i.body.SHA256).Scan(&id)
}

func hostedReadyDelete(ctx context.Context, tx *sql.Tx, scope lakeapi.HostedProjectScope, tenant string) (bool, error) {
	var ready bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM hosted_mutation_intents
WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4 AND tenant_id=$5
AND state='ready' AND operation='delete' AND matched_count IS DISTINCT FROM 0)`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, tenant).Scan(&ready)
	return ready, err
}
