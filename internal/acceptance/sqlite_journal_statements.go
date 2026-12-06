package acceptance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	eventapi "github.com/olup/porcupine/internal/event"
)

const insertAcceptedEventSQL = `INSERT INTO events(project_id,uuid,event,distinct_id,properties,timestamp,received_at,ingestion_metadata,is_imported) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id`

// ErrJournalStatementsUnavailable means acceptance has no prepared journal statements.
var ErrJournalStatementsUnavailable = errors.New("journal statements unavailable")

// SQLiteJournalStatements owns prepared statements shared by standalone live and historical acceptance.
type SQLiteJournalStatements struct {
	receiptLookup *sql.Stmt
	eventInsert   *sql.Stmt
}

// PrepareSQLiteJournalStatements prepares both statements before starting a
// transaction. The journal has only one connection.
func PrepareSQLiteJournalStatements(ctx context.Context, db *sql.DB) (*SQLiteJournalStatements, error) {
	receiptLookup, err := db.PrepareContext(ctx, HasLocalReceiptSQL)
	if err != nil {
		return nil, fmt.Errorf("prepare journal receipt lookup: %w", err)
	}
	eventInsert, err := db.PrepareContext(ctx, insertAcceptedEventSQL)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("prepare journal event insert: %w", err), receiptLookup.Close())
	}
	return &SQLiteJournalStatements{receiptLookup: receiptLookup, eventInsert: eventInsert}, nil
}

func (s *SQLiteJournalStatements) HasLocalReceipt(ctx context.Context, tx *sql.Tx, project, uuid string) (bool, error) {
	var found bool
	err := tx.StmtContext(ctx, s.receiptLookup).QueryRowContext(ctx, HasLocalReceiptArgs(project, uuid)...).Scan(&found)
	return found, err
}

// InsertAcceptedEvent stores an event with its already encoded ingestion metadata.
func (s *SQLiteJournalStatements) InsertAcceptedEvent(ctx context.Context, tx *sql.Tx, event eventapi.Event, ingestionMetadata string) (int64, error) {
	args := []any{event.ProjectID, event.UUID, event.Event, event.DistinctID, string(event.Properties), event.Timestamp, event.ReceivedAt, ingestionMetadata, event.Imported}
	var id int64
	err := tx.StmtContext(ctx, s.eventInsert).QueryRowContext(ctx, args...).Scan(&id)
	return id, err
}

func (s *SQLiteJournalStatements) Close() error {
	if s == nil {
		return nil
	}
	return errors.Join(s.receiptLookup.Close(), s.eventInsert.Close())
}
