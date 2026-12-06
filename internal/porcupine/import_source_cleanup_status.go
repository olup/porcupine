package porcupine

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

const importCleanupSummaryInterval = 5 * time.Minute
const importCleanupStatusWindow = 5 * time.Minute
const importCleanupStatusLimit = 4096

// ImportSourceCleanupStatus counts distinct source namespaces and retired write
// intents observed by this worker in the last five minutes, not the global
// durable queue. A retry in the same window replaces, not increments, its entry.
type ImportSourceCleanupStatus struct {
	WaitingScopes  int            `json:"waiting_scopes"`
	WaitingReasons map[string]int `json:"waiting_reasons,omitempty"`
	FailedScopes   int            `json:"failed_scopes"`
	LastErrorCode  string         `json:"last_error_code,omitempty"`
	Truncated      bool           `json:"truncated"`
}

type importCleanupKey struct {
	scope  importsource.Scope
	intent string
}

type importCleanupObservation struct {
	at     time.Time
	reason string
	code   string
}

type importCleanupTracker struct {
	mu          sync.Mutex
	entries     map[importCleanupKey]importCleanupObservation
	truncatedAt time.Time
	lastSummary time.Time
	lastFailure importCleanupObservation
}

func (m *importManager) sourceCleanupStatus() ImportSourceCleanupStatus {
	if m == nil {
		return ImportSourceCleanupStatus{}
	}
	return m.cleanupStatus.snapshot(time.Now())
}

func (t *importCleanupTracker) snapshot(now time.Time) ImportSourceCleanupStatus {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.status(now)
}

func (t *importCleanupTracker) record(now time.Time, key importCleanupKey, err error) {
	if errors.Is(err, context.Canceled) {
		return
	}
	reason := lakeapi.CleanupWaitingReason(err)
	code := importCleanupErrorCode(err)
	t.mu.Lock()
	defer t.mu.Unlock()
	if reason == "" && code == "" {
		delete(t.entries, key)
		return
	}
	if t.entries == nil {
		t.entries = make(map[importCleanupKey]importCleanupObservation)
	}
	if len(t.entries) >= importCleanupStatusLimit {
		t.prune(now)
		if _, exists := t.entries[key]; !exists && len(t.entries) >= importCleanupStatusLimit {
			t.truncatedAt = now
			return
		}
	}
	t.entries[key] = importCleanupObservation{at: now, reason: reason, code: code}
}

func (t *importCleanupTracker) prune(now time.Time) {
	for key, observation := range t.entries {
		if !now.Before(observation.at.Add(importCleanupStatusWindow)) {
			delete(t.entries, key)
		}
	}
}

func (t *importCleanupTracker) status(now time.Time) ImportSourceCleanupStatus {
	t.prune(now)
	status := ImportSourceCleanupStatus{Truncated: !t.truncatedAt.IsZero() && now.Before(t.truncatedAt.Add(importCleanupStatusWindow))}
	var lastFailure time.Time
	for _, observation := range t.entries {
		if observation.reason != "" {
			status.WaitingScopes++
			if status.WaitingReasons == nil {
				status.WaitingReasons = make(map[string]int)
			}
			status.WaitingReasons[observation.reason]++
		}
		if observation.code != "" {
			status.FailedScopes++
			if !observation.at.Before(lastFailure) {
				lastFailure, status.LastErrorCode = observation.at, observation.code
			}
		}
	}
	if t.lastFailure.at.After(lastFailure) && now.Before(t.lastFailure.at.Add(importCleanupStatusWindow)) {
		status.LastErrorCode = t.lastFailure.code
	}
	return status
}

func (m *importManager) logSourceCleanup(logger *slog.Logger, now time.Time, ctxErr, err error) {
	if ctxErr != nil {
		return
	}
	t := &m.cleanupStatus
	code := importCleanupErrorCode(err)
	t.mu.Lock()
	if code != "" {
		t.lastFailure = importCleanupObservation{at: now, code: code}
	}
	status := t.status(now)
	summarize := status.WaitingScopes > 0 && (t.lastSummary.IsZero() || !now.Before(t.lastSummary.Add(importCleanupSummaryInterval)))
	if summarize {
		t.lastSummary = now
	}
	t.mu.Unlock()
	if code != "" {
		logger.Warn("import source cleanup failed", "error_code", code)
	}
	if summarize {
		logger.Info("import source cleanup waiting", "waiting_scopes", status.WaitingScopes, "waiting_reasons", status.WaitingReasons, "truncated", status.Truncated)
	}
}

// Expected waits can be returned through an activity-ticket defer that joins
// them with a real database error. Only pure waits may suppress a warning.
func importCleanupPendingOnly(err error) bool {
	if err == errImportSourceCleanupPending || lakeapi.CleanupWaitingReason(err) != "" {
		return true
	}
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !importCleanupPendingOnly(child) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return importCleanupPendingOnly(e.Unwrap())
	default:
		return false
	}
}

func importCleanupErrorCode(err error) string {
	if err == nil || importCleanupPendingOnly(err) {
		return ""
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range joined.Unwrap() {
			if code := importCleanupErrorCode(child); code != "" {
				return code
			}
		}
	}
	if errors.Is(err, lakeapi.ErrHostedCleanupGuard) || errors.Is(err, errImportSourceCleanupPending) {
		if child := errors.Unwrap(err); child != nil {
			return importCleanupErrorCode(child)
		}
	}
	switch {
	case errors.Is(err, errImportSourceStoreChanged):
		return "source_store_changed"
	case errors.Is(err, importsource.ErrInvalid):
		return "source_invalid"
	case errors.Is(err, importsource.ErrStorage):
		return "source_storage"
	}
	var conflict *apierr.Error
	if errors.As(err, &conflict) && conflict.GetStatus() == 409 {
		return "source_cleanup_conflict"
	}
	// SQLite reports a numeric result code, independent of its message.
	var sqliteCode interface{ Code() int }
	if errors.As(err, &sqliteCode) {
		return "sqlite_" + strconv.Itoa(sqliteCode.Code())
	}
	return hostedMaintenanceErrorCode(err)
}
