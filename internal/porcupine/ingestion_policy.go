package porcupine

import "context"

const (
	ingestionMixed      = "mixed"
	ingestionServerOnly = "server_only"
)

func (s *Service) projectIngestionMode(ctx context.Context, projectID string) (string, error) {
	var mode string
	err := s.control.QueryRowContext(ctx, `SELECT ingestion_mode FROM projects WHERE id=$1`, projectID).Scan(&mode)
	return mode, err
}
