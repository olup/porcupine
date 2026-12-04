package acceptance

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestJournalDrainPreservesReleaseError(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "journal.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE TABLE requests(seq INTEGER PRIMARY KEY,project_id TEXT NOT NULL,batch_id TEXT,admitted_at INTEGER NOT NULL,payload BLOB NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	releaseErr := errors.New("journal lock release failed")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	buffer, err := NewJournalBuffer(t.Context(), ctx, testBufferConfig(), func(context.Context, FlushBatch) error { return nil }, nil, nil, db, func() error { return releaseErr })
	if err != nil {
		t.Fatal(err)
	}
	if err = buffer.Drain(t.Context()); !errors.Is(err, releaseErr) {
		t.Fatalf("Drain hid journal release error: %v", err)
	}
	if err = db.Ping(); err == nil {
		t.Fatal("journal database remained open after Drain")
	}
}
