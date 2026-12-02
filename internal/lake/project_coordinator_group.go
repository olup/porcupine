package lake

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"

	"github.com/olup/porcupine/internal/event"
)

const MaxProjectWriteGroup = 200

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
	if len(keys) == 0 || len(keys) > MaxProjectWriteGroup {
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
	rows, err := conn.QueryContext(ctx, tryProjectWriteGroupSQL, locks, pid)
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

// OwnsFence validates the member and the lock on the transaction's backend.
func (g *ProjectWriteGroup) OwnsFence(ctx context.Context, tx *sql.Tx, fence ProjectWriteFence) error {
	member := g.Session(fence.Key)
	if member == nil || fence.StreamID == "" || member.Fence(fence.StreamID) != fence {
		return ErrProjectWriteFenceStale
	}
	var owned bool
	high, low := member.lockParts()
	if err := tx.QueryRowContext(ctx, `SELECT `+projectWriteOwnsLockSQL, g.pid, high, low).Scan(&owned); err != nil {
		return err
	}
	if !owned {
		return ErrProjectWriteFenceStale
	}
	return nil
}

func (g *ProjectWriteGroup) RunControlTx(ctx context.Context, work func(context.Context, *sql.Tx) error) error {
	if work == nil {
		return ErrProjectWriteFenceStale
	}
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
	var pid int
	if err := tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		return err
	}
	if pid != g.pid {
		g.cancel(ErrProjectWriteSessionLost)
		return ErrProjectWriteSessionLost
	}
	if err := work(ctx, tx); err != nil {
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
		ctx, cancel := context.WithTimeout(context.Background(), g.owner.config.ProbeTimeout)
		defer cancel()
		var restored bool
		socket := g.socket
		if g.conn.QueryRowContext(ctx, releaseProjectWriteGroupSQL, g.locks, socket.idle, socket.interval, socket.count, socket.userTimeout, g.pid).Scan(&restored) != nil || !restored {
			discardProjectConnection(g.conn)
			g.releaseErr = ErrProjectWriteSessionLost
		} else {
			g.releaseErr = g.conn.Close()
		}
		<-g.owner.slots
	})
	return g.releaseErr
}
