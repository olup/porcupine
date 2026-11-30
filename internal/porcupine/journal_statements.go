package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
)

const insertAcceptedEventSQL = `INSERT INTO events(project_id,uuid,event,distinct_id,properties,timestamp,received_at,ingestion_metadata,is_imported) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id`

var errJournalStatementsUnavailable = errors.New("journal statements unavailable")

type journalStatements struct {
	receiptLookup *sql.Stmt
	eventInsert   *sql.Stmt
}

// Prepare before starting a transaction. The journal has only one connection.
func prepareJournalStatements(ctx context.Context, db *sql.DB) (*journalStatements, error) {
	receiptLookup, err := db.PrepareContext(ctx, acceptance.HasLocalReceiptSQL)
	if err != nil {
		return nil, fmt.Errorf("prepare journal receipt lookup: %w", err)
	}
	eventInsert, err := db.PrepareContext(ctx, insertAcceptedEventSQL)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("prepare journal event insert: %w", err), receiptLookup.Close())
	}
	return &journalStatements{receiptLookup: receiptLookup, eventInsert: eventInsert}, nil
}

func (s *journalStatements) hasLocalReceipt(ctx context.Context, tx *sql.Tx, project, uuid string) (bool, error) {
	var found bool
	err := tx.StmtContext(ctx, s.receiptLookup).QueryRowContext(ctx, acceptance.HasLocalReceiptArgs(project, uuid)...).Scan(&found)
	return found, err
}

func (s *journalStatements) insertAcceptedEvent(ctx context.Context, tx *sql.Tx, event eventapi.Event) (int64, error) {
	args := []any{event.ProjectID, event.UUID, event.Event, event.DistinctID, string(event.Properties), event.Timestamp, event.ReceivedAt, encodeIngestionMetadata(event), event.Imported}
	var id int64
	err := tx.StmtContext(ctx, s.eventInsert).QueryRowContext(ctx, args...).Scan(&id)
	return id, err
}

func (s *journalStatements) Close() error {
	if s == nil {
		return nil
	}
	return errors.Join(s.receiptLookup.Close(), s.eventInsert.Close())
}
