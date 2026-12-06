package control

import (
	"context"
	"database/sql"
)

// TenantProjectIDs lists all project rows owned by the tenant, including
// fenced projects. Deletion uses this inventory in its existing transaction.
func TenantProjectIDs(ctx context.Context, tx *sql.Tx, tenant string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id FROM projects WHERE tenant_id=$1 ORDER BY id`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
