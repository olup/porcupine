package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type directLiveBookkeeping struct {
	stream    hostedStreamState
	window    directLiveUUIDWindow
	prior     NativeCommitEvidence
	duplicate sql.NullString
	total     NativeSourceTotals
	options   directCatalogOptions
	layout    directCatalogLayout
	stats     []byte
}

type directLiveProofRow struct {
	Version     int    `json:"proof_version"`
	Sequence    int64  `json:"effect_seq"`
	Operation   string `json:"operation_id"`
	Input       string `json:"input_fingerprint"`
	Fingerprint string `json:"proof_fingerprint"`
	Kind        string `json:"kind"`
	Raw         string `json:"evidence_json"`
}

func decodeDirectLiveProof(raw []byte, scope HostedProjectScope) (NativeCommitEvidence, error) {
	var row directLiveProofRow
	if err := json.Unmarshal(raw, &row); err != nil {
		return NativeCommitEvidence{}, err
	}
	return decodeNativeCommitProof(row.Version, row.Sequence, row.Operation, row.Input, row.Fingerprint, row.Kind, row.Raw, scope)
}

const directLiveBookkeepingSQL = `SELECT ` + hostedStreamColumns + `,
 (SELECT row_to_json(p) FROM (SELECT ` + nativeProofColumns + ` FROM pc_native_hosted_proofs
   WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND effect_seq=$5) p),
 (SELECT row_to_json(p) FROM (SELECT ` + nativeProofColumns + ` FROM pc_native_hosted_proofs
   WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND operation_id=$6) p) AS prior,
 (SELECT fingerprint FROM pc_native_direct_live_duplicates WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND batch_id=$6) AS duplicate,
 coalesce(t.accepted_live,0),coalesce(t.accepted_import,0),w.snapshot_id,w.matches
` + hostedStreamTables + `
LEFT JOIN LATERAL (SELECT accepted_live,accepted_import FROM pc_native_hosted_proofs
 WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND day=$7 AND effect_seq<=$5
 ORDER BY effect_seq DESC LIMIT 1) t ON true
LEFT JOIN LATERAL (` + directLiveUUIDWindowSQL + `) w ON h.stream_id=$3 AND h.next_effect_seq=$5
WHERE p.source_id=$1 AND p.project_id=$2`

const directLivePreparedStatsSQL = `,
 (SELECT coalesce(json_agg(s),'[]') FROM (
  SELECT t.table_id,t.record_count,c.column_id,c.contains_null,c.min_value,c.max_value,c.min_is_exact,c.max_is_exact
  FROM meta.ducklake_table_stats t
  LEFT JOIN meta.ducklake_table_column_stats c USING(table_id)
  WHERE t.table_id IN (SELECT table_id FROM layout_columns WHERE table_name IN ('heads','current_events'))
 ) s)`

var directLiveBookkeepingBinds = regexp.MustCompile(`\$[0-9]+`)

func directLiveBookkeepingWithCatalog(c *directCatalog, offset int) string {
	query := `WITH bookkeeping(registry_catalog,ready,deleted,catalog_id,stream_id) AS MATERIALIZED (` +
		directLiveBookkeepingSQL + `)
SELECT b.*,o.*,l.* FROM bookkeeping b
LEFT JOIN LATERAL (` + directCatalogOptionsSQL + `
 WHERE b.prior IS NULL AND b.duplicate IS NULL AND b.ready AND NOT b.deleted
 AND b.stream_id=$3 AND b.next_effect_seq=$5 AND b.registry_catalog=$9 AND b.catalog_id=$9
) o ON true
LEFT JOIN LATERAL (` + directCatalogLayoutSQL("$8", directLivePreparedStatsSQL) + `
 WHERE o.version='1.1' AND o.data_path=$10 AND o.encrypted='false' AND o.inlining='0' AND NOT o.unsupported
) l ON true`
	if offset != 0 {
		query = directLiveBookkeepingBinds.ReplaceAllStringFunc(query, func(bind string) string {
			ordinal, _ := strconv.Atoi(bind[1:])
			return "$" + strconv.Itoa(ordinal+offset)
		})
	}
	return c.sql(query)
}

func directLiveNeedsSeparateCatalog(err error) bool {
	var pg *pgconn.PgError
	// A legacy layout can fail at parse time before the options predicate
	// runs. The separate read checks the format before referencing its layout.
	return errors.As(err, &pg) && (strings.HasPrefix(pg.Code, "42") || pg.Code == "21000")
}

func readDirectLiveBookkeeping(ctx context.Context, db hostedBookkeepingQuery, batch LiveCommitBatch,
	checkpoint NativeEffectCheckpoint, now time.Time, observe LiveCommitObserver, catalog *directCatalog) (directLiveBookkeeping, error) {
	started := time.Now()
	var row directLiveBookkeepingRow
	args := directLiveBookkeepingArgs(batch, checkpoint, now, catalog)
	query := directLiveBookkeepingSQL
	if catalog != nil {
		query = directLiveBookkeepingWithCatalog(catalog, 0)
		args = directCatalogArgs(args)
	}
	if err := db.QueryRowContext(ctx, query, args...).Scan(row.fields(catalog != nil)...); err != nil {
		observe.since(LiveCommitPredecessor, started)
		return directLiveBookkeeping{}, err
	}
	return row.bookkeeping(batch.Scope, checkpoint, now, observe, time.Since(started))
}

func directLiveBookkeepingArgs(batch LiveCommitBatch, checkpoint NativeEffectCheckpoint, now time.Time, catalog *directCatalog) []any {
	args := []any{batch.Scope.Key.SourceID, batch.Scope.Key.ProjectID, batch.Scope.StreamID,
		directLiveInputUUIDs(batch.Inputs), checkpoint.Sequence, batch.ID, now.UTC().Format("2006-01-02T00:00:00Z")}
	if catalog != nil {
		args = append(args, catalog.meta, batch.Scope.CatalogID, catalog.dataPath)
	}
	return args
}

type directLiveBookkeepingRow struct {
	stream                      hostedStreamRow
	predecessor, prior, matches []byte
	snapshot                    sql.NullInt64
	state                       directLiveBookkeeping
}

func (r *directLiveBookkeepingRow) fields(catalog bool) []any {
	state := &r.state
	fields := append(r.stream.fields(), &r.predecessor, &r.prior, &state.duplicate,
		&state.total.Live, &state.total.Import, &r.snapshot, &r.matches)
	if catalog {
		fields = append(fields, state.options.fields()...)
		fields = append(fields, state.layout.fields()...)
		fields = append(fields, &state.stats)
	}
	return fields
}

func (r *directLiveBookkeepingRow) bookkeeping(scope HostedProjectScope, checkpoint NativeEffectCheckpoint,
	now time.Time, observe LiveCommitObserver, readTime time.Duration) (directLiveBookkeeping, error) {
	started := time.Now()
	state := r.state
	state.total.Day, state.total.Revision = now.UTC().Format("2006-01-02T00:00:00Z"), checkpoint.Sequence+1
	stream, err := r.stream.state(scope.Key)
	if err == nil && stream.Scope != scope {
		err = ErrProjectWriteFenceStale
	}
	if err == nil {
		err = validateHostedPredecessor(stream, checkpoint)
	}
	if err == nil && checkpoint.Sequence > 0 {
		if len(r.predecessor) == 0 {
			err = ErrNativeEvidenceGap
		} else {
			var proof NativeCommitEvidence
			proof, err = decodeDirectLiveProof(r.predecessor, scope)
			if err == nil && proof.ProofFingerprint != checkpoint.Fingerprint {
				err = ErrNativeEvidenceGap
			}
		}
	}
	if observe != nil {
		observe(LiveCommitPredecessor, readTime+time.Since(started))
	}
	if err != nil {
		return state, err
	}
	started = time.Now()
	if len(r.prior) > 0 {
		state.prior, err = decodeDirectLiveProof(r.prior, scope)
	}
	observe.since(LiveCommitProofLookup, started)
	state.stream = stream
	if err == nil && state.prior.Sequence == 0 && !state.duplicate.Valid {
		state.window, err = decodeDirectLiveUUIDWindow(r.snapshot, r.matches)
	}
	return state, err
}
