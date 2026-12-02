package lake

import "testing"

func TestDirectParquetMissingHostedGuardTenant(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, table, column   string
		fileSnapshot          int64
		nullable, nullDefault bool
		want                  bool
	}{
		{"older migration", "hosted_write_guard", "tenant_id", 9, true, true, true},
		{"same transaction", "hosted_write_guard", "tenant_id", 10, true, true, true},
		{"later file", "hosted_write_guard", "tenant_id", 11, true, true, false},
		{"required column", "hosted_write_guard", "tenant_id", 10, false, true, false},
		{"non-null initial default", "hosted_write_guard", "tenant_id", 10, true, false, false},
		{"another column", "hosted_write_guard", "source_id", 10, true, true, false},
		{"another table", "current_events", "tenant_id", 10, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			file := directFile{table: &directTable{name: tc.table}, schemaSnapshot: tc.fileSnapshot}
			column := directColumn{name: tc.column, begin: 10, nullable: tc.nullable, initialDefaultNull: tc.nullDefault}
			if got := file.allowsMissingColumn(column); got != tc.want {
				t.Fatalf("allowsMissingColumn() = %t, want %t", got, tc.want)
			}
		})
	}
}
