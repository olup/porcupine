package porcupine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/stdlib"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

// The real PG publication or reservation commits; only its response is lost.
// Other transactions and checkpoint rereads are ordinary.
type hostedLostCommitDriver struct {
	lose             *atomic.Bool
	reservationReads *atomic.Int64
	reserveDeadline  *atomic.Bool
}

func (d hostedLostCommitDriver) Open(dsn string) (driver.Conn, error) {
	c, e := stdlib.GetDefaultDriver().Open(dsn)
	if e != nil {
		return nil, e
	}
	return &hostedLostCommitConn{Conn: c, lose: d.lose, reservationReads: d.reservationReads, reserveDeadline: d.reserveDeadline}, nil
}

type hostedLostCommitConn struct {
	driver.Conn
	lose             *atomic.Bool
	publishing       bool
	reservationReads *atomic.Int64
	reserveDeadline  *atomic.Bool
}

func (c *hostedLostCommitConn) Begin() (driver.Tx, error) {
	c.publishing = false
	t, e := c.Conn.Begin()
	if e != nil {
		return nil, e
	}
	return hostedLostCommitTx{Tx: t, c: c}, nil
}
func (c *hostedLostCommitConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	c.publishing = false
	t, e := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
	if e != nil {
		return nil, e
	}
	return hostedLostCommitTx{Tx: t, c: c}, nil
}
func (c *hostedLostCommitConn) ExecContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
	if strings.HasPrefix(strings.TrimSpace(q), "UPDATE pipeline_effect_streams SET sequence=") {
		c.publishing = true
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, a)
}
func (c *hostedLostCommitConn) CheckNamedValue(v *driver.NamedValue) error {
	return c.Conn.(driver.NamedValueChecker).CheckNamedValue(v)
}
func (c *hostedLostCommitConn) QueryContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	if q == publishDirectLiveSQL {
		c.publishing = true
	}
	if c.reservationReads != nil && strings.HasPrefix(q, "SELECT tenant_id,batch_id,artifact_prefix,") {
		c.reservationReads.Add(1)
	}
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, q, a)
	if err != nil {
		return rows, err
	}
	lostReservation := c.reserveDeadline != nil && strings.HasPrefix(q, "CALL reserve_hosted_direct_train(") && c.reserveDeadline.CompareAndSwap(true, false)
	if !lostReservation && (!strings.HasPrefix(q, "SELECT commit_hosted_direct_train(") || !c.lose.CompareAndSwap(true, false)) {
		return rows, nil
	}
	// Drain the real implicit transaction before losing its result. The
	// production client must recover even if no reply reached it.
	values := make([]driver.Value, len(rows.Columns()))
	for err == nil {
		err = rows.Next(values)
	}
	closeErr := rows.Close()
	if err != io.EOF || closeErr != nil {
		return nil, errors.Join(err, closeErr)
	}
	if lostReservation {
		return nil, context.DeadlineExceeded
	}
	return nil, errors.New("injected lost actual PG commit response")
}

type hostedLostCommitTx struct {
	driver.Tx
	c *hostedLostCommitConn
}

func (t hostedLostCommitTx) Commit() error {
	if e := t.Tx.Commit(); e != nil {
		return e
	}
	if t.c.publishing && t.c.lose.CompareAndSwap(true, false) {
		return errors.New("injected lost actual PG commit response")
	}
	return nil
}
func installLostHostedCommit(dbURL string, p *hostedEffectPublisher, lose *atomic.Bool, reservationReads *atomic.Int64) (*sql.DB, error) {
	db, err := openLostHostedCommitDB(dbURL, lose, reservationReads)
	if err != nil {
		return nil, err
	}
	meter := *p.usage
	meter.DB = db
	p.control = db
	p.usage = &meter
	return db, nil
}

func openLostHostedCommitDB(dbURL string, lose *atomic.Bool, reservationReads *atomic.Int64) (*sql.DB, error) {
	name := "hosted_lost_commit_" + eventapi.NewID()
	// Every fixture gets a separate registry entry without storing its DSN there.
	sql.Register(name, hostedLostCommitDriver{lose: lose, reservationReads: reservationReads})
	return sql.Open(name, dbURL)
}

// This bridge delegates every native statement to the already-open DuckDB
// engine and injects failures around the real proof-bearing commit.
type hostedNativeBoundaryDriver struct {
	db                *sql.DB
	loseCommit        *atomic.Bool
	beforeProofCommit func() error
}

func (d hostedNativeBoundaryDriver) Open(string) (driver.Conn, error) {
	c, e := d.db.Conn(context.Background())
	if e != nil {
		return nil, e
	}
	return &hostedNativeBoundaryConn{conn: c, loseCommit: d.loseCommit, beforeProofCommit: d.beforeProofCommit}, nil
}

type hostedNativeBoundaryConn struct {
	conn              *sql.Conn
	tx                *sql.Tx
	loseCommit        *atomic.Bool
	beforeProofCommit func() error
	proof             bool
}

func (c *hostedNativeBoundaryConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("boundary fixture requires direct native statements")
}

// The real DuckDB driver checks the original arguments, including list parameters.
func (*hostedNativeBoundaryConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c *hostedNativeBoundaryConn) Raw(f func(any) error) error { return c.conn.Raw(f) }

func (c *hostedNativeBoundaryConn) Close() error { return c.conn.Close() }
func (c *hostedNativeBoundaryConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c *hostedNativeBoundaryConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	tx, e := c.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.IsolationLevel(o.Isolation), ReadOnly: o.ReadOnly})
	if e != nil {
		return nil, e
	}
	c.tx = tx
	c.proof = false
	return hostedNativeBoundaryTx{Tx: tx, c: c}, nil
}
func nativeBoundaryArgs(a []driver.NamedValue) []any {
	v := make([]any, len(a))
	for i, x := range a {
		v[i] = x.Value
	}
	return v
}
func (c *hostedNativeBoundaryConn) ExecContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
	if q == `CALL ducklake_set_commit_message('lake','porcupine-bookkeeping-v1','',extra_info => ?)` && len(a) == 1 {
		change, ok := a[0].Value.(string)
		c.proof = c.proof || ok && strings.Contains(change, `,"proof":{`)
	}
	if c.tx != nil {
		return c.tx.ExecContext(ctx, q, nativeBoundaryArgs(a)...)
	}
	return c.conn.ExecContext(ctx, q, nativeBoundaryArgs(a)...)
}
func (c *hostedNativeBoundaryConn) QueryContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	var r *sql.Rows
	var e error
	if c.tx != nil {
		r, e = c.tx.QueryContext(ctx, q, nativeBoundaryArgs(a)...)
	} else {
		r, e = c.conn.QueryContext(ctx, q, nativeBoundaryArgs(a)...)
	}
	if e != nil {
		return nil, e
	}
	cols, e := r.Columns()
	if e != nil {
		r.Close()
		return nil, e
	}
	return hostedNativeBoundaryRows{r: r, columns: cols}, nil
}

type hostedNativeBoundaryRows struct {
	r       *sql.Rows
	columns []string
}

func (r hostedNativeBoundaryRows) Columns() []string { return r.columns }
func (r hostedNativeBoundaryRows) Close() error      { return r.r.Close() }
func (r hostedNativeBoundaryRows) Next(v []driver.Value) error {
	if !r.r.Next() {
		if e := r.r.Err(); e != nil {
			return e
		}
		return io.EOF
	}
	values := make([]any, len(v))
	for i := range v {
		values[i] = &v[i]
	}
	return r.r.Scan(values...)
}

type hostedNativeBoundaryTx struct {
	*sql.Tx
	c *hostedNativeBoundaryConn
}

func (t hostedNativeBoundaryTx) Commit() error {
	if t.c.proof && t.c.beforeProofCommit != nil {
		if err := t.c.beforeProofCommit(); err != nil {
			return errors.Join(err, t.Rollback())
		}
	}
	e := t.Tx.Commit()
	t.c.tx = nil
	if e != nil {
		return e
	}
	if t.c.proof && t.c.loseCommit.CompareAndSwap(true, false) {
		return errors.Join(errors.New("injected lost real native commit response"), context.DeadlineExceeded)
	}
	return nil
}
func (t hostedNativeBoundaryTx) Rollback() error { e := t.Tx.Rollback(); t.c.tx = nil; return e }
func installHostedNativeBoundary(db *sql.DB, lose *atomic.Bool, beforeProofCommit func() error) (*sql.DB, error) {
	name := "hosted_native_boundary_" + eventapi.NewID()
	sql.Register(name, hostedNativeBoundaryDriver{db: db, loseCommit: lose, beforeProofCommit: beforeProofCommit})
	return sql.Open(name, "")
}

func installHostedACKFailure(t *testing.T, db *sql.DB, scope lakeapi.HostedProjectScope) func() bool {
	t.Helper()
	// Only the project's standalone ACK runs at trigger depth zero. The sequence
	// records the attempt even when PostgreSQL rolls back the injected failure.
	query := fmt.Sprintf(`
CREATE SEQUENCE hosted_test_ack_attempt;
CREATE FUNCTION hosted_test_fail_ack() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
 IF nextval('hosted_test_ack_attempt')=1 THEN
   RAISE EXCEPTION 'injected real native ACK failure';
 END IF;
 RETURN NEW;
END
$$;
CREATE TRIGGER hosted_test_ack_failure BEFORE UPDATE OF ack_effect_seq ON pc_native_hosted_streams
FOR EACH ROW WHEN (pg_trigger_depth()=0 AND NEW.source_id=%s AND NEW.project_id=%s AND NEW.stream_id=%s)
EXECUTE FUNCTION hosted_test_fail_ack();`, lakeapi.LakeLiteral(scope.Key.SourceID), lakeapi.LakeLiteral(scope.Key.ProjectID),
		lakeapi.LakeLiteral(scope.StreamID))
	if _, err := db.ExecContext(t.Context(), query); err != nil {
		t.Fatal(err)
	}
	return func() bool {
		t.Helper()
		var failed bool
		if err := db.QueryRowContext(t.Context(), `SELECT is_called FROM hosted_test_ack_attempt`).Scan(&failed); err != nil {
			t.Fatal(err)
		}
		return failed
	}
}
