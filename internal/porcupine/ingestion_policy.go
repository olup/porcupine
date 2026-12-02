package porcupine

import (
	"context"
	"database/sql"
	"errors"

	"github.com/olup/porcupine/internal/apierr"
)

const (
	ingestionMixed      = "mixed"
	ingestionServerOnly = "server_only"
)

func (s *Service) projectIngestionMode(ctx context.Context, projectID string) (string, error) {
	var mode string
	err := s.control.QueryRowContext(ctx, `SELECT ingestion_mode FROM projects WHERE id=$1`, projectID).Scan(&mode)
	return mode, err
}

func (s *Service) hostedCapturePolicy(ctx context.Context, projectID string) (tenantID, mode string, err error) {
	err = s.control.QueryRowContext(ctx, `SELECT t.id,p.ingestion_mode `+activeProjectByID, projectID).Scan(&tenantID, &mode)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", apierr.New(404, "project not found")
	}
	if err != nil {
		return "", "", apierr.New(503, "project authority unavailable")
	}
	return tenantID, mode, nil
}
