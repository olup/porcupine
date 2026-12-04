package porcupine

import (
	"context"
	"database/sql"
	"errors"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

// Traverse one file per quantum. The durable cursor survives restarts; source
// settlement resets it for another complete scan after the late-write window.
func (m *importManager) cleanupTerminalImportParsers(ctx context.Context, c importSourceCleanup) error {
	var file string
	err := m.db.QueryRowContext(ctx, `SELECT f.id FROM import_upload_files f JOIN import_uploads j ON j.id=f.job_id WHERE j.project_id=$1 AND j.id=$2 AND j.source_generation=$3 AND j.state IN ('completed','cancelled','failed','expired') AND f.id>$4 ORDER BY f.id LIMIT 1`, c.Scope.ProjectID, c.Scope.JobID, c.Scope.Generation, c.ParserAfterFile).Scan(&file)
	if errors.Is(err, sql.ErrNoRows) {
		return m.advanceImportParserCleanup(ctx, c.Scope, c.Revision, c.ParserAfterFile, true)
	}
	if err != nil {
		return err
	}
	f := m.hosted
	key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: c.Scope.ProjectID}
	session, err := f.coordinator.TryAcquire(ctx, key)
	if err != nil {
		return err
	}
	defer session.Release()
	return f.runActiveHostedProject(ctx, session, key.ProjectID, func(ctx context.Context) error {
		// Read terminal ownership again under the same coordinator as acceptance.
		var terminal bool
		if err := m.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM import_uploads WHERE project_id=$1 AND id=$2 AND source_generation=$3 AND state IN ('completed','cancelled','failed','expired'))`, c.Scope.ProjectID, c.Scope.JobID, c.Scope.Generation).Scan(&terminal); err != nil {
			return err
		}
		if !terminal {
			return errImportSourceCleanupPending
		}
		held, err := m.importSourceHeld(ctx, c.Scope)
		if err != nil {
			return err
		}
		if held {
			return errImportSourceCleanupPending
		}
		if err := m.sourceRecoveryFloor(ctx, c.MarkedAt); err != nil {
			return err
		}
		scope, err := f.native.LookupHostedProjectExisting(ctx, key)
		if errors.Is(err, sql.ErrNoRows) {
			if err := f.verifyNoHostedCatalogEvidence(ctx, key.ProjectID); err != nil {
				return err
			}
			return m.advanceImportParserCleanup(ctx, c.Scope, c.Revision, file, false)
		}
		if err != nil {
			return err
		}
		fence := session.Fence(scope.StreamID)
		if err := f.native.AdvanceRecoveryFence(ctx, fence); err != nil {
			return err
		}
		// Publication without a confirmed native ACK is insufficient to delete a
		// parser. A later recovery still needs every retained proof's checkpoint.
		if err := f.reconcileAndSettle(ctx, session, scope, fence, c.TenantID); err != nil {
			return err
		}
		empty, err := f.native.SweepAcknowledgedImportCheckpoints(ctx, fence, scope, c.Scope.JobID, file, importSourceCleanupObjects)
		if err != nil {
			return err
		}
		if !empty {
			return errImportSourceCleanupPending
		}
		return m.advanceImportParserCleanup(ctx, c.Scope, c.Revision, file, false)
	})
}
