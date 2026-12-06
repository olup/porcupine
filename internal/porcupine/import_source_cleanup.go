package porcupine

import (
	"context"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

var errImportSourceCleanupPending = errors.New("import source cleanup pending")
var errImportSourceStoreChanged = errors.New("import source storage configuration changed while owned sources remain")

const importSourceCleanupJobs = 8
const importSourceCleanupObjects = 32

// Set only while standalone project deletion holds its activity drain. Local
// filesystem writes have actually returned at this cut: unlike S3 requests,
// they cannot commit a delayed object after the drain completes.
type drainedImportSourceProjectKey struct{}

func (m *importManager) drainedLocalImportSources(ctx context.Context, project string) bool {
	_, local := m.sourceStore.(*importsource.Local)
	drained, _ := ctx.Value(drainedImportSourceProjectKey{}).(string)
	return m.hosted == nil && local && drained == project
}

// One sweep is bounded independently of total uploaded source size. The durable
// namespace predates PUT and survives job/project deletion and worker restart.
func (m *importManager) cleanupImportSources(ctx context.Context) error {
	if m == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	result := m.expireImportSources(ctx)
	scopes, err := m.listImportSourceCleanup(ctx, "", importSourceCleanupJobs)
	if err != nil {
		return errors.Join(result, err)
	}
	for _, scope := range scopes {
		err := m.cleanupImportSourceScopeActive(ctx, scope)
		if err != nil && !importCleanupPendingOnly(err) {
			result = errors.Join(result, err)
		}
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
	}
	return errors.Join(result, m.cleanupRetiredImportWrites(ctx))
}

func (m *importManager) cleanupImportSourceScopeActive(ctx context.Context, scope importSourceCleanup) error {
	if m.hosted == nil && m.service != nil {
		work, finish, admitted := m.service.activity.begin(ctx, scope.Scope.ProjectID)
		if !admitted {
			return errImportSourceCleanupPending
		}
		defer finish()
		ctx = work
	}
	return m.cleanupImportSourceScope(ctx, scope)
}

func (m *importManager) expireImportSources(ctx context.Context) error {
	rows, err := m.db.QueryContext(ctx, `SELECT project_id,id FROM import_uploads WHERE source_generation<>'' AND state IN ('uploading','queued','processing','paused') AND expires_at_ms<=$1 ORDER BY expires_at_ms,id LIMIT $2`, m.rules.clock().UnixMilli(), importSourceCleanupJobs)
	if err != nil {
		return err
	}
	var jobs [][2]string
	for rows.Next() {
		var job [2]string
		if err := rows.Scan(&job[0], &job[1]); err != nil {
			rows.Close()
			return err
		}
		jobs = append(jobs, job)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	var result error
	for _, job := range jobs {
		if err := m.terminalizeImportJob(ctx, job[0], job[1], "expired", "source_expired"); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

func (m *importManager) cleanupProjectImportSources(ctx context.Context, project string) error {
	if m == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	passes := 1
	if m.drainedLocalImportSources(ctx, project) {
		if err := m.fenceDrainedLocalImportSourceCleanup(ctx, project); err != nil {
			return err
		}
		// One bounded deletion page and two empty inventories can complete a
		// small local import in this request. Larger inventories remain durable
		// work for deletion recovery, without an unbounded DELETE handler.
		passes = 3
	}
	var waiting error
	for range passes {
		scopes, err := m.listImportSourceCleanup(ctx, project, importSourceCleanupJobs)
		if err != nil {
			return err
		}
		for _, scope := range scopes {
			if err := m.cleanupImportSourceScope(ctx, scope); err != nil {
				if !importCleanupPendingOnly(err) {
					return err
				}
				if lakeapi.CleanupWaitingReason(err) != "" {
					waiting = err
				}
			}
		}
	}
	var pending bool
	if err := m.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM import_source_cleanup WHERE project_id=$1 AND state<>'purged')`, project).Scan(&pending); err != nil {
		return err
	}
	if pending {
		if waiting != nil {
			return waiting
		}
		return errImportSourceCleanupPending
	}
	return nil
}

func (m *importManager) importSourceHeld(ctx context.Context, scope importsource.Scope) (bool, error) {
	if m.service == nil {
		return false, nil
	}
	var held bool
	err := m.service.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM import_source_restore_holds WHERE project_id=$1 AND job_id=$2 AND source_generation=$3)
OR EXISTS(SELECT 1 FROM restored_artifact_holds WHERE project_id=$1)`, scope.ProjectID, scope.JobID, scope.Generation).Scan(&held)
	return held, err
}

func (m *importManager) importSourceSettled(ctx context.Context, c importSourceCleanup) (bool, error) {
	held, err := m.importSourceHeld(ctx, c.Scope)
	if err != nil || held {
		return false, err
	}
	if m.hosted != nil {
		// Unreturned PUTs/commit publication retain their lifecycle tickets. A
		// reclaimed ticket still leaves the persisted deadline and recovery floor.
		var busy bool
		err := m.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM hosted_project_activity WHERE project_id=$1)`, c.Scope.ProjectID).Scan(&busy)
		return !busy, err
	}
	var pending bool
	// Project deletion explicitly discards its journal. Other terminal imports
	// retain their source until the frozen delivery cut, including quarantine.
	err = m.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM import_uploads j JOIN events e ON e.project_id=j.project_id AND e.id<=j.delivery_cursor WHERE j.project_id=$1 AND j.id=$2 AND e.delivered=0) AND NOT EXISTS(SELECT 1 FROM project_deletions WHERE project_id=$1)`, c.Scope.ProjectID, c.Scope.JobID).Scan(&pending)
	return !pending, err
}

func (m *importManager) sourceRecoveryFloor(ctx context.Context, marked time.Time) error {
	if m.hosted == nil {
		return nil
	}
	if m.service == nil || m.service.hosted == nil || marked.IsZero() {
		return lakeapi.ErrCleanupPolicyInvalid
	}
	return m.service.hosted.checkCleanupRecoveryFloor(ctx, m.rules.clock(), marked)
}

func (m *importManager) cleanupImportSourceScope(ctx context.Context, c importSourceCleanup) (err error) {
	key := importCleanupKey{scope: c.Scope}
	defer func() {
		m.cleanupStatus.record(m.rules.clock(), key, err)
	}()

	if m.sourceStore == nil || m.sourceStore.ID() != c.StoreID {
		return errImportSourceStoreChanged
	}
	settled, err := m.importSourceSettled(ctx, c)
	if err != nil {
		return err
	}
	if !settled {
		if err := m.postponeImportSourceCleanup(ctx, c.Scope, c.Revision, m.rules.clock().Add(time.Minute)); err != nil {
			return err
		}
		return errImportSourceCleanupPending
	}
	if c.State == "active" || c.State == "pending" {
		c, err = m.fenceImportSourceCleanup(ctx, c.Scope, c.Revision)
		if err != nil {
			return err
		}
	}
	if m.rules.clock().Before(c.After) {
		return errImportSourceCleanupPending
	}
	if err := m.sourceRecoveryFloor(ctx, c.MarkedAt); err != nil {
		return m.postponeSourceRecoveryWait(ctx, c, err)
	}
	if m.hosted != nil && !c.ParserComplete {
		var deleting bool
		if err := m.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM project_deletions WHERE project_id=$1)`, c.Scope.ProjectID).Scan(&deleting); err != nil {
			return err
		}
		// Sealed project cleanup already owns every native parser scope and
		// holds the coordinator. Terminal jobs on active projects use a
		// separate bounded acquisition, never recursively take that session.
		if !deleting {
			if err := m.cleanupTerminalImportParsers(ctx, c); err != nil {
				if lakeapi.CleanupWaitingReason(err) != "" {
					return m.postponeSourceRecoveryWait(ctx, c, err)
				}
				return err
			}
			return errImportSourceCleanupPending
		}
	}
	empty, err := sweepImportSourceArtifacts(ctx, m.sourceStore, c.Scope, "")
	if err != nil {
		return err
	}
	if !empty {
		return errImportSourceCleanupPending
	}
	if c.State != "scanning" {
		var err error
		if m.drainedLocalImportSources(ctx, c.Scope.ProjectID) {
			err = m.deferDrainedLocalImportSourceCleanup(ctx, c.Scope, c.Revision)
		} else {
			err = m.deferImportSourceCleanup(ctx, c.Scope, c.Revision, m.rules.clock().Add(importSourceLateWriteWindow))
		}
		if err != nil {
			return err
		}
		return errImportSourceCleanupPending
	}
	// Verify guards again after provider work. Settlement alone releases reserved
	// source capacity; execution completion never releases it.
	settled, err = m.importSourceSettled(ctx, c)
	if err != nil {
		return err
	}
	if !settled {
		return errImportSourceCleanupPending
	}
	return m.settleImportSourceCleanup(ctx, c.Scope, c.Revision)
}

// Always restart full-scope scans from the beginning. Deleting exact versions
// cannot skip items shifted by deletion, and repeated scans discover lost PUT
// responses and late multipart parts. Provider cursors are opaque.
func sweepImportSourceArtifacts(ctx context.Context, store importsource.Store, scope importsource.Scope, intent string) (bool, error) {
	cursor := ""
	for pages := 0; pages < 4; pages++ {
		var page importsource.Page
		var err error
		if intent == "" {
			page, err = store.Inventory(ctx, scope, cursor)
		} else {
			page, err = store.InventoryIntent(ctx, scope, intent, cursor)
		}
		if err != nil {
			return false, err
		}
		if len(page.Artifacts) > 0 {
			for _, artifact := range page.Artifacts[:min(len(page.Artifacts), importSourceCleanupObjects)] {
				if intent != "" && !importsource.MatchesIntent(scope, artifact, intent) {
					return false, importsource.ErrInvalid
				}
				if err := store.Delete(ctx, scope, artifact); err != nil {
					return false, err
				}
			}
			return false, nil
		}
		if page.Next == "" {
			return true, nil
		}
		if page.Next == cursor {
			return false, errors.New("import source inventory cursor did not advance")
		}
		cursor = page.Next
	}
	return false, errImportSourceCleanupPending
}

// Preserve real metadata failures even if the floor is also blocking cleanup.
func (m *importManager) postponeSourceRecoveryWait(ctx context.Context, c importSourceCleanup, floorErr error) error {
	postponeErr := m.postponeImportSourceCleanup(ctx, c.Scope, c.Revision, m.rules.clock().Add(time.Minute))
	if postponeErr != nil && lakeapi.CleanupWaitingReason(floorErr) != "" {
		return postponeErr
	}
	return errors.Join(floorErr, postponeErr)
}

func (m *importManager) cleanupRetiredImportWrites(ctx context.Context) error {
	writes, err := m.listRetiredImportWrites(ctx, importSourceCleanupJobs)
	if err != nil {
		return err
	}
	var result error
	for _, w := range writes {
		err := m.cleanupRetiredImportWrite(ctx, w)
		m.cleanupStatus.record(m.rules.clock(), importCleanupKey{scope: w.Scope, intent: w.IntentID}, err)
		if err != nil && !importCleanupPendingOnly(err) {
			result = errors.Join(result, err)
		}
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
	}
	return result
}

func (m *importManager) cleanupRetiredImportWrite(ctx context.Context, w retiredImportSourceWrite) error {
	if m.sourceStore == nil || m.sourceStore.ID() != w.StoreID {
		return errImportSourceStoreChanged
	}
	held, err := m.importSourceHeld(ctx, w.Scope)
	if err != nil {
		return err
	}
	if held {
		return m.postponeRetiredImportWrite(ctx, w, m.rules.clock().Add(time.Minute))
	}
	if err := m.sourceRecoveryFloor(ctx, w.MarkedAt); err != nil {
		postponeErr := m.postponeRetiredImportWrite(ctx, w, m.rules.clock().Add(time.Minute))
		if postponeErr != nil && lakeapi.CleanupWaitingReason(err) != "" {
			return postponeErr
		}
		return errors.Join(err, postponeErr)
	}
	empty, err := sweepImportSourceArtifacts(ctx, m.sourceStore, w.Scope, w.IntentID)
	if err != nil || !empty {
		return err
	}
	if w.Round == 0 {
		return m.deferRetiredImportWrite(ctx, w, m.rules.clock().Add(importSourceLateWriteWindow))
	}
	return m.finishRetiredImportWrite(ctx, w)
}
