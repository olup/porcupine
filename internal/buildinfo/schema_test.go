package buildinfo

import (
	"errors"
	"fmt"
	"testing"
)

func TestSchemaTooNew(t *testing.T) {
	t.Parallel()
	err := SchemaTooNew("test database", 7, 6)
	var detail *NewerSchemaError
	if !errors.As(err, &detail) || detail.Schema != "test database" || detail.Stored != 7 || detail.Supported != 6 {
		t.Fatalf("unexpected schema error: %#v", err)
	}
	want := fmt.Sprintf("test database schema version 7 is newer than Porcupine %s supports (6); this database was upgraded by a newer Porcupine; restore the pre-upgrade recovery point or run the newer version", Version)
	if err.Error() != want {
		t.Fatalf("schema error = %q, want %q", err, want)
	}
}
