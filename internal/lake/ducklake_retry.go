package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

var errHostedReadViewChanged = errors.New("hosted analytical state advanced during the read")

type nativeConflictRetryLimit struct {
	attempts int
	err      error
}

func (e *nativeConflictRetryLimit) Error() string {
	return fmt.Sprintf("native transaction still conflicts after %d attempts: %v", e.attempts, e.err)
}

func (e *nativeConflictRetryLimit) Unwrap() error { return e.err }

// A native transaction conflict rolls back its complete attempt. Reopen the
// transaction against the new snapshot, preserving the original IDs/revisions.
// Allocation failures use their separate chunk-reduction budget.
func retryNativeTransaction(ctx context.Context, operation func() error) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := operation()
		if err == nil || !isNativeTransactionConflict(err) {
			return err
		}
		if attempt >= 15 {
			return &nativeConflictRetryLimit{attempts: attempt + 1, err: err}
		}
		timer := time.NewTimer(time.Duration(min(5*(attempt+1), 100)) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func isNativeTransactionConflict(err error) bool {
	if errors.Is(err, errHostedReadViewChanged) {
		return true
	}
	// Never infer retryability from an arbitrary server-provided string.
	var native *duckdb.Error
	return errors.As(err, &native) && native.Type == duckdb.ErrorTypeTransaction
}

func commitHostedDuckDB(tx *sql.Tx) error {
	err := tx.Commit()
	var native *duckdb.Error
	if !errors.As(err, &native) || !strings.Contains(native.Msg, `Failed to flush changes into DuckLake: Failed to execute query "`) {
		return err
	}
	// The pinned PostgreSQL extension copies the server error into the DuckDB
	// error after quoting the submitted SQL. It does not expose SQLSTATE.
	// Match our trigger's fixed error in the server portion. The submitted
	// SQL contains bookkeeping evidence, so leave it out of returned errors.
	delimiter := strings.LastIndex(native.Msg, `": `)
	if delimiter < 0 {
		return err
	}
	first, details, _ := strings.Cut(native.Msg[delimiter+3:], "\n")
	if strings.HasSuffix(first, "  hosted commit guard changed") && strings.Contains(details, "pc_native_apply_hosted_commit(text,jsonb)") {
		return errHostedReadViewChanged
	}
	return &duckdb.Error{Type: native.Type, Msg: "DuckLake metadata commit failed: " + first}
}
