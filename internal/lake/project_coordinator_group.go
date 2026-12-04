package lake

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/event"
)

// ProjectWriteGroup holds project advisory locks on one physical PostgreSQL
// connection. A transaction committed on that connection cannot outlive the
// locks if the backend disconnects.
type ProjectWriteGroup struct {
	owner      *PostgresProjectCoordinator
	conn       *sql.Conn
	socket     projectWriteSocketSettings
	pid        int
	ctx        context.Context
	cancel     context.CancelCauseFunc
	operations sync.Mutex
	sessions   map[ProjectWriteKey]*ProjectWriteSession
	locks      []int64
	release    sync.Once
	releaseErr error
	commit     func(*sql.Tx) error
	train      *directLiveTrain
}

const tryProjectWriteGroupSQL = `
WITH ordered AS MATERIALIZED (
 SELECT lock_id, ord FROM unnest($1::bigint[]) WITH ORDINALITY AS input(lock_id, ord) ORDER BY ord
), valid AS MATERIALIZED (
 SELECT FROM pg_sequences WHERE pg_backend_pid()=$2 AND schemaname=current_schema()
 AND sequencename='shared_native_write_epoch' AND increment_by=1 AND cache_size=1 AND NOT cycle
), held AS MATERIALIZED (
 SELECT ord, pg_try_advisory_lock(lock_id) AS acquired FROM ordered
 WHERE EXISTS(SELECT 1 FROM valid)
)
SELECT ord, CASE WHEN acquired THEN nextval('shared_native_write_epoch') ELSE 0 END
FROM held ORDER BY ord`

const releaseProjectWriteGroupSQL = `
WITH released AS MATERIALIZED (
 SELECT pg_advisory_unlock(lock_id) AS unlocked
 FROM unnest($1::bigint[]) AS lock_ids(lock_id) WHERE pg_backend_pid()=$6
)
SELECT CASE WHEN pg_backend_pid()=$6 AND COALESCE((SELECT bool_and(unlocked) FROM released), true)
 THEN ` + restoreProjectWriteSocketSQL + ` ELSE false END`

// TryAcquireGroup acquires one local coordinator slot and tries each project
// lock in deterministic order. Busy projects have no session in the result.
func (c *PostgresProjectCoordinator) TryAcquireGroup(ctx context.Context, keys []ProjectWriteKey) (*ProjectWriteGroup, error) {
	if len(keys) == 0 {
		return nil, errors.New("invalid number of projects in project write group")
	}
	keys = slices.Clone(keys)
	slices.SortFunc(keys, compareProjectWriteKeys)
	locks := make([]int64, len(keys))
	seen := make(map[int64]bool, len(keys))
	for i, key := range keys {
		lock := projectAdvisoryKey(key)
		if key.SourceID == "" || key.ProjectID == "" || seen[lock] {
			return nil, errors.New("invalid or duplicate project write key")
		}
		locks[i], seen[lock] = lock, true
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case c.slots <- struct{}{}:
	default:
		return nil, ErrProjectWriteBusy
	}
	bounded, cancel := context.WithTimeout(ctx, c.config.AcquireTimeout)
	defer cancel()
	conn, err := c.control.Conn(bounded)
	if err != nil {
		<-c.slots
		return nil, errors.Join(ErrProjectWriteBusy, ctx.Err())
	}
	succeeded := false
	defer func() {
		if !succeeded {
			// Cancellation can race with a granted session lock.
			discardProjectConnection(conn)
			<-c.slots
		}
	}()
	base := &ProjectWriteSession{conn: conn}
	if err := base.configureSocket(bounded); err != nil {
		return nil, errors.Join(ErrProjectWriteSessionLost, ctx.Err())
	}
	epochs, err := readProjectGroupEpochs(bounded, conn, base.pid, locks)
	if err != nil {
		return nil, err
	}
	lifetime, stop := context.WithCancelCause(ctx)
	g := &ProjectWriteGroup{
		owner: c, conn: conn, socket: base.socket, pid: base.pid, ctx: lifetime, cancel: stop,
		sessions: make(map[ProjectWriteKey]*ProjectWriteSession, len(keys)),
	}
	for i, epoch := range epochs {
		if epoch == 0 {
			continue
		}
		key := keys[i]
		memberCtx, memberCancel := context.WithCancelCause(lifetime)
		g.sessions[key] = &ProjectWriteSession{
			owner: c, conn: conn, key: key, lock: locks[i], pid: base.pid, epoch: epoch,
			acquisition: event.NewID(), operations: &g.operations, group: g,
			ctx: memberCtx, cancel: memberCancel, stopProbe: make(chan struct{}),
		}
		g.locks = append(g.locks, locks[i])
	}
	succeeded = true
	return g, nil
}

func compareProjectWriteKeys(a, b ProjectWriteKey) int {
	if order := cmp.Compare(a.SourceID, b.SourceID); order != 0 {
		return order
	}
	return cmp.Compare(a.ProjectID, b.ProjectID)
}

func readProjectGroupEpochs(ctx context.Context, conn *sql.Conn, pid int, locks []int64) ([]int64, error) {
	rows, err := conn.QueryContext(ctx, tryProjectWriteGroupSQL, pgx.QueryExecModeExec, locks, pid)
	if err != nil {
		return nil, errors.Join(ErrProjectWriteSessionLost, ctx.Err())
	}
	defer rows.Close()
	epochs := make([]int64, 0, len(locks))
	for rows.Next() {
		var ord int
		var epoch int64
		if err := rows.Scan(&ord, &epoch); err != nil || ord != len(epochs)+1 || epoch < 0 {
			return nil, ErrProjectWriteSessionLost
		}
		epochs = append(epochs, epoch)
	}
	if err := rows.Err(); err != nil || len(epochs) != len(locks) {
		return nil, errors.Join(ErrProjectWriteSessionLost, ctx.Err())
	}
	return epochs, nil
}

// Session borrows a member for existing project control operations. Release the
// group when all work finishes.
func (g *ProjectWriteGroup) Session(key ProjectWriteKey) *ProjectWriteSession {
	return g.sessions[key]
}

// ownsFence matches the member to the locks verified on the transaction backend.
func (g *ProjectWriteGroup) ownsFence(fence ProjectWriteFence, held map[int64]bool) bool {
	member := g.Session(fence.Key)
	return member != nil && fence.StreamID != "" && member.Fence(fence.StreamID) == fence && held[member.lock]
}

func (g *ProjectWriteGroup) runControlTx(ctx context.Context, statementTimeout string, work func(context.Context, *sql.Tx, map[int64]bool) error) error {
	g.operations.Lock()
	defer g.operations.Unlock()
	if g.ctx.Err() != nil {
		return errors.Join(ErrProjectWriteSessionLost, context.Cause(g.ctx))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(g.ctx, cancel)
	defer stop()
	tx, err := g.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var owned bool
	var locks []byte
	if err := tx.QueryRowContext(ctx, `WITH backend AS MATERIALIZED (SELECT pg_backend_pid()=$1 AS matches)
SELECT matches, CASE WHEN matches AND set_config('lock_timeout','250ms',true)<>''
 AND set_config('statement_timeout',coalesce(nullif($2,''),current_setting('statement_timeout')),true)<>'' THEN (
 SELECT coalesce(json_agg((l.classid::bigint << 32) | l.objid::bigint),'[]') FROM pg_locks l
 WHERE l.pid=$1 AND l.locktype='advisory' AND l.granted AND l.mode='ExclusiveLock' AND l.objsubid=1
 AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())
) END FROM backend`, pgx.QueryExecModeExec, g.pid, statementTimeout).Scan(&owned, &locks); err != nil {
		return err
	}
	if !owned {
		g.cancel(ErrProjectWriteSessionLost)
		return ErrProjectWriteSessionLost
	}
	var ids []int64
	if err := json.Unmarshal(locks, &ids); err != nil {
		return err
	}
	held := make(map[int64]bool, len(ids))
	for _, id := range ids {
		held[id] = true
	}
	if err := work(ctx, tx, held); err != nil {
		return err
	}
	if g.commit != nil {
		return g.commit(tx)
	}
	return tx.Commit()
}

func (g *ProjectWriteGroup) Release() error {
	g.release.Do(func() {
		for _, member := range g.sessions {
			member.callsMu.Lock()
			member.closing = true
			close(member.stopProbe)
			member.callsMu.Unlock()
		}
		for _, member := range g.sessions {
			member.nativeCalls.Wait()
		}
		g.operations.Lock()
		defer g.operations.Unlock()
		g.cancel(ErrProjectWriteSessionLost)
		if g.train != nil && g.train.released {
			g.releaseErr = g.conn.Close()
			<-g.owner.slots
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), g.owner.config.ProbeTimeout)
		defer cancel()
		var restored bool
		socket := g.socket
		if g.conn.QueryRowContext(ctx, releaseProjectWriteGroupSQL, pgx.QueryExecModeExec, g.locks, socket.idle, socket.interval, socket.count, socket.userTimeout, g.pid).Scan(&restored) != nil || !restored {
			discardProjectConnection(g.conn)
			g.releaseErr = ErrProjectWriteSessionLost
		} else {
			g.releaseErr = g.conn.Close()
		}
		<-g.owner.slots
	})
	return g.releaseErr
}
