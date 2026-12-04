package usage

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

// NewBatchRecorder records hosted PostgreSQL execution usage in bounded memory
// until observation. A process loss can lose admissions not yet observed.
func NewBatchRecorder(db *sql.DB, source string, clock func() time.Time, limit int) *Recorder {
	r := NewRecorder(db, source, clock)
	r.batchLimit = limit
	return r
}

func (r *Recorder) startBatchedExecution(id, tenant, project, day, operation string) (*Execution, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.active) >= r.batchLimit {
		return nil, ErrCapacity
	}
	e := &Execution{recorder: r, id: id, tenant: tenant, project: project, day: day, operation: operation}
	r.active[id] = e
	return e, nil
}

type executionObservation struct {
	ID, Tenant, Project, Day, Operation string
	Elapsed, Closed                     int64
}

func (r *Recorder) observeBatch(ctx context.Context, active []*Execution) error {
	if len(active) == 0 {
		return nil
	}
	batch := make([]executionObservation, 0, len(active))
	for _, e := range active {
		e.mu.Lock()
		elapsed := e.elapsed
		var closed int64
		if e.ended {
			closed = 1
		} else if !e.started.IsZero() {
			elapsed = max(int64(0), time.Since(e.started).Microseconds())
		}
		e.mu.Unlock()
		batch = append(batch, executionObservation{e.id, e.tenant, e.project, e.day, e.operation, elapsed, closed})
	}
	data, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	args := []any{string(data), Stamp(r.Clock()), r.SourceID}
	if _, err := tx.ExecContext(ctx, insertExecutionsBatch, args...); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, updateExecutionsBatch, args...); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, v := range batch {
		if v.Closed == 1 {
			delete(r.active, v.ID)
		}
	}
	return nil
}

const executionBatch = `WITH input AS (
 SELECT "ID" AS id,"Tenant" AS tenant_id,"Project" AS project_id,"Day" AS day_start,
        "Operation" AS operation,"Elapsed" AS elapsed_us,"Closed" AS closed
 FROM jsonb_to_recordset($1::jsonb) AS j("ID" text,"Tenant" text,"Project" text,"Day" text,
        "Operation" text,"Elapsed" bigint,"Closed" bigint)
), `

// A retry after a missed commit acknowledgement receives no inserted row for
// executions already counted. Counts and first observations commit together.
const insertExecutionsBatch = executionBatch + `changed AS (
 INSERT INTO usage_executions(id,tenant_id,project_id,day_start,operation,elapsed_us,closed,last_observed_at)
 SELECT id,tenant_id,project_id,day_start,operation,elapsed_us,closed,$2 FROM input ORDER BY id
 ON CONFLICT(id) DO NOTHING
 RETURNING tenant_id,project_id,day_start,elapsed_us,closed
), totals AS (
 SELECT tenant_id,project_id,day_start,count(*) AS queries,sum(elapsed_us)::bigint AS elapsed,
        count(*) FILTER(WHERE closed=0) AS unresolved FROM changed GROUP BY tenant_id,project_id,day_start
) ` + applyExecutionBatch

// Lock prior observations so a replay advances only the delta. Recovery can
// set lost while a worker is partitioned. A new observation clears it.
const updateExecutionsBatch = executionBatch + `prior AS MATERIALIZED (
 SELECT e.id,e.elapsed_us FROM usage_executions e JOIN input i USING(id)
 WHERE e.closed=0 AND e.elapsed_us<=i.elapsed_us ORDER BY e.id FOR UPDATE OF e
), changed AS (
 UPDATE usage_executions e SET elapsed_us=i.elapsed_us,closed=i.closed,last_observed_at=$2,lost=0
 FROM input i JOIN prior p USING(id) WHERE e.id=i.id
 RETURNING e.tenant_id,e.project_id,e.day_start,e.elapsed_us-p.elapsed_us AS delta,e.closed
), totals AS (
 SELECT tenant_id,project_id,day_start,0 AS queries,sum(delta)::bigint AS elapsed,
        -count(*) FILTER(WHERE closed=1) AS unresolved FROM changed
 WHERE delta>0 OR closed=1 GROUP BY tenant_id,project_id,day_start
) ` + applyExecutionBatch

const applyExecutionBatch = `INSERT INTO usage_rollups(source_id,tenant_id,project_id,day_start,revision,query_count,query_micros,unresolved_queries,last_observed_at)
SELECT $3,tenant_id,project_id,day_start,1,queries,elapsed,greatest(0,unresolved),$2
FROM totals ORDER BY tenant_id,project_id,day_start
ON CONFLICT(source_id,tenant_id,project_id,day_start) DO UPDATE SET
 revision=usage_rollups.revision+1,
 query_count=usage_rollups.query_count+excluded.query_count,
 query_micros=usage_rollups.query_micros+excluded.query_micros,
 unresolved_queries=usage_rollups.unresolved_queries+(SELECT t.unresolved FROM totals t
 WHERE t.tenant_id=excluded.tenant_id AND t.project_id=excluded.project_id AND t.day_start=excluded.day_start),
 last_observed_at=greatest(usage_rollups.last_observed_at,excluded.last_observed_at)`
