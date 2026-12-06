package control

import (
	"database/sql"
	"path/filepath"
	"slices"
	"testing"

	_ "modernc.org/sqlite"
)

func TestTenantProjectIDsIncludesFencedProjectsWithinTenant(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "control.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, `
CREATE TABLE projects(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL);
CREATE TABLE project_deletions(project_id TEXT PRIMARY KEY, completed INTEGER NOT NULL);
INSERT INTO projects VALUES ('z','selected'), ('other','separate'), ('a','selected');
INSERT INTO project_deletions VALUES ('a', 0);
`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO projects VALUES ('b','selected')`); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		tenant string
		want   []string
	}{
		{"selected", []string{"a", "b", "z"}},
		{"separate", []string{"other"}},
		{"empty", []string{}},
	} {
		ids, err := TenantProjectIDs(ctx, tx, tt.tenant)
		if err != nil {
			t.Fatal(err)
		}
		if ids == nil || !slices.Equal(ids, tt.want) {
			t.Fatalf("tenant %s: got %v, want %v", tt.tenant, ids, tt.want)
		}
	}
}
