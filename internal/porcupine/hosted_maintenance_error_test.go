package porcupine

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/jackc/pgx/v5/pgconn"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestHostedMaintenanceErrorCode(t *testing.T) {
	t.Parallel()
	const secret = "postgres://operator:secret@host/database event-value"
	for _, tc := range []struct {
		err  error
		code string
	}{
		{nil, "none"},
		{errors.Join(errors.New(secret), fmt.Errorf("private: %w", lakeapi.ErrHostedEngineMemory)), "engine_memory"},
		{lakeapi.ErrHostedCompactionConflict, "compaction_conflict"},
		{errHostedJobLeaseLost, "job_lease_lost"},
		{lakeapi.ErrHostedCompactionLeaseLost, "job_lease_lost"},
		{context.DeadlineExceeded, "deadline"},
		{context.Canceled, "canceled"},
		{lakeapi.ErrProjectWriteFenceStale, "fence_stale"},
		{lakeapi.ErrProjectWriteSessionLost, "session_lost"},
		{lakeapi.ErrProjectWriteBusy, "writer_busy"},
		{lakeapi.ErrHostedCleanupGuard, "restore_guard"},
		{&pgconn.PgError{Code: "53200", Message: secret, Detail: secret}, "postgres_53200"},
		{&pgconn.PgError{Code: secret, Message: secret}, "postgres"},
		{&pgconn.PgError{Code: "a1!xy", Message: secret}, "postgres"},
		{&duckdb.Error{Type: duckdb.ErrorTypeOutOfMemory, Msg: secret}, "duckdb_" + strconv.Itoa(int(duckdb.ErrorTypeOutOfMemory))},
		{errors.New(secret), "other"},
	} {
		if got := hostedMaintenanceErrorCode(tc.err); got != tc.code {
			t.Errorf("code = %q, want %q", got, tc.code)
		}
	}
}
