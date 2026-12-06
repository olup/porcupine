package porcupine

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/workermemory"
)

type RoleSet uint8

const (
	RoleCapture RoleSet = 1 << iota
	RoleQuery
	RoleJobs
	AllRoles = RoleCapture | RoleQuery | RoleJobs
)

func ParseRoles(raw string) (RoleSet, error) {
	if raw == "" {
		return AllRoles, nil
	}
	var roles RoleSet
	for _, name := range strings.Split(raw, ",") {
		var role RoleSet
		switch strings.TrimSpace(name) {
		case "capture":
			role = RoleCapture
		case "query":
			role = RoleQuery
		case "jobs":
			role = RoleJobs
		default:
			return 0, errors.New("roles must be a comma-separated list of capture, query, jobs")
		}
		if roles&role != 0 {
			return 0, errors.New("roles must not contain duplicates")
		}
		roles |= role
	}
	return roles, nil
}

func (r RoleSet) Effective() RoleSet {
	if r == 0 {
		return AllRoles
	}
	return r
}

func (r RoleSet) Has(role RoleSet) bool { return r.Effective()&role == role }

func (r RoleSet) String() string {
	var names []string
	for _, pair := range []struct {
		role RoleSet
		name string
	}{{RoleCapture, "capture"}, {RoleQuery, "query"}, {RoleJobs, "jobs"}} {
		if r.Has(pair.role) {
			names = append(names, pair.name)
		}
	}
	return strings.Join(names, ",")
}

const (
	DefaultJobMaxRecommendedRunners       = 16
	DefaultJobPostgresStatementsPerSecond = 20
)

func (c *Config) validateRoles() error {
	c.Roles = c.Roles.Effective()
	if c.Roles&^AllRoles != 0 {
		return errors.New("invalid server roles")
	}
	if c.Profile != ProfileHosted && c.Roles != AllRoles {
		return errors.New("split roles require the hosted profile with shared PostgreSQL and S3 storage")
	}
	if c.JobConcurrency == 0 {
		c.JobConcurrency = 1
	}
	if c.JobMaxRecommendedRunners < 0 || c.JobMaxRecommendedRunners > 10000 {
		return errors.New("jobs maximum recommended runners must be between 1 and 10000")
	}
	if c.JobPostgresStatementsPerSecond < 0 || c.JobPostgresStatementsPerSecond > 1000000 {
		return errors.New("jobs PostgreSQL statement budget must be between 1 and 1000000 per second")
	}
	if c.JobMaxRecommendedRunners == 0 {
		c.JobMaxRecommendedRunners = DefaultJobMaxRecommendedRunners
	}
	if c.JobPostgresStatementsPerSecond == 0 {
		c.JobPostgresStatementsPerSecond = DefaultJobPostgresStatementsPerSecond
	}
	if c.JobExportConcurrency == 0 {
		c.JobExportConcurrency = 1
	}
	_, err := planHostedJobSlots(c.JobKinds, c.JobConcurrency, c.JobExportConcurrency)
	return err
}

// Compaction and squash share one maintenance lane; export has dedicated slots.
type hostedJobSlots map[hostedJobKind]int

func planHostedJobSlots(kinds []string, compact, export int) (hostedJobSlots, error) {
	if compact < 1 || compact > 16 {
		return nil, errors.New("jobs compaction concurrency must be between 1 and 16")
	}
	if export < 1 || export > 16 {
		return nil, errors.New("jobs export concurrency must be between 1 and 16")
	}
	selected, err := hostedExecutableKinds(kinds)
	if err != nil {
		return nil, err
	}
	slots := make(hostedJobSlots, len(selected))
	if selected[hostedJobCompact] || selected[hostedJobSquash] {
		slots[hostedJobCompact] = compact
	}
	if selected[hostedJobExport] {
		slots[hostedJobExport] = export
	}
	return slots, nil
}

func hostedExecutableKinds(kinds []string) (map[hostedJobKind]bool, error) {
	if len(kinds) == 0 {
		kinds = []string{string(hostedJobCompact), string(hostedJobSquash), string(hostedJobExport)}
	}
	selected := make(map[hostedJobKind]bool, len(kinds))
	for _, raw := range kinds {
		kind := hostedJobKind(raw)
		if kind != hostedJobCompact && kind != hostedJobSquash && kind != hostedJobExport {
			return nil, errors.New("jobs support compact, squash, and export kinds")
		}
		if selected[kind] {
			return nil, errors.New("job kinds must not contain duplicates")
		}
		selected[kind] = true
	}
	return selected, nil
}

type disabledCapture struct{ durability acceptance.Durability }

func (d disabledCapture) Durability() acceptance.Durability { return d.durability }
func (d disabledCapture) Accept(context.Context, acceptance.Batch, acceptance.Peer, bool) (acceptance.Result, error) {
	return nil, errors.New("capture role disabled")
}

func (s *Service) JobsShouldPause() bool {
	if workermemory.Detect().UnderPressure() || len(s.captureWaiters) > 0 {
		return true
	}
	if s.hosted == nil || s.hosted.buffer == nil {
		return false
	}
	status := s.hosted.buffer.Snapshot()
	return status.Events > status.CapacityEvents*3/4 ||
		status.Bytes > status.CapacityBytes*3/4 ||
		!status.Oldest.IsZero() && status.Inflight > 0 && s.clock().Sub(status.Oldest) > s.hosted.flushInterval+25*time.Second
}

// queryRoleOperation covers user-facing analytical reads and operations that
// select data by SQL. The cached query-authority classifier has a different
// purpose; keep these sets separate.
func queryRoleOperation(operation string) bool {
	switch operation {
	case "query-events",
		"list-project-events", "get-event", "get-event-schema",
		"get-event-catalog", "refresh-event-catalog", "get-event-catalog-refresh",
		"get-event-profile",
		"list-error-groups", "get-error-group", "get-error-issue", "get-error-stack", "triage-error-group",
		"edit-events", "delete-events":
		return true
	}
	return false
}
