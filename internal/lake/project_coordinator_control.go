package lake

import (
	"context"
	"database/sql"
)

// RunControlTx commits metadata on the connection that owns the project lock.
// A lost physical session aborts both the transaction and its advisory lock.
// The callback must only perform bounded control reads/writes on tx.
func (s *ProjectWriteSession) RunControlTx(ctx context.Context, work func(context.Context, *sql.Tx) error) error {
	if work == nil {
		return ErrProjectWriteFenceStale
	}
	return s.run(ctx, func(ctx context.Context) error {
		s.operations.Lock()
		defer s.operations.Unlock()
		// A caller can expire while waiting for the shared group connection.
		// pgx can close that connection if starting a transaction fails.
		if err := ctx.Err(); err != nil {
			return err
		}
		tx, err := s.conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		// Check the lock within the transaction. A probe before BEGIN cannot
		// protect against a pooler that reassigns the backend on BEGIN.
		var owned bool
		high, low := s.lockParts()
		bounded, cancel := context.WithTimeout(ctx, s.owner.config.ProbeTimeout)
		err = tx.QueryRowContext(bounded, `SELECT `+projectWriteOwnsLockSQL, s.pid, high, low).Scan(&owned)
		cancel()
		if err != nil || !owned {
			s.cancel(ErrProjectWriteSessionLost)
			return ErrProjectWriteSessionLost
		}
		if err := work(ctx, tx); err != nil {
			return err
		}
		return tx.Commit()
	})
}
