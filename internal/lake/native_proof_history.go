package lake

import (
	"context"
	"database/sql"
)

// There is deliberately no pruning floor yet. Until a retained floor and restore
// horizon are proven, every native sequence must still have exactly one proof.
func auditNativeEffectHistory(ctx context.Context, tx *sql.Tx, high int64) error {
	var count, unique, first, last int64
	if err := tx.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT effect_seq),coalesce(min(effect_seq),0),coalesce(max(effect_seq),0) FROM lake.native_commit_proofs`).Scan(&count, &unique, &first, &last); err != nil {
		return err
	}
	if high < 0 || count != high || unique != high || last != high || (high > 0 && first != 1) || (high == 0 && first != 0) {
		return ErrNativeEvidenceGap
	}
	return nil
}
