package porcupine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	"github.com/olup/porcupine/internal/featureflags"
)

const (
	hostedCaptureCheckTimeout = time.Second
	hostedCaptureWatchdog     = 30 * time.Second
	hostedCaptureCheckGrace   = 3 * time.Second
	hostedCaptureFreshness    = hostedCaptureWatchdog + hostedCaptureCheckGrace
	hostedCaptureUsageAge     = hostedPolicyRefreshInterval + hostedCaptureCheckGrace
	hostedCaptureCacheEntries = 4096
	hostedFlagCacheEntries    = 128
)

type hostedCaptureKey struct {
	kind             hostedAuthorityKind
	bearer, selector [sha256.Size]byte
}

type hostedAuthorityKind uint8

const (
	hostedCaptureAuthorityKind hostedAuthorityKind = iota
	hostedQueryCredentialKind
	hostedQueryProjectKind
	hostedFlagProjectKind
)

type hostedCaptureAuthority struct {
	actor       auth.Principal
	api         bool
	expires     time.Time
	project     hostedCaptureProject
	projectErr  error
	queryTenant Tenant
	flags       []featureflags.Flag
}

type hostedCaptureProject struct {
	tenant, mode         string
	allowed, quarantined bool
	limit, exceptions    sql.NullInt64
}

type hostedCaptureUsage [2]int64

type hostedCaptureCache struct {
	db                *sql.DB
	metrics           *operationalMetrics
	clock             func() time.Time
	dsn               string
	prefillLegacyKeys bool
	queryAPIResource  string
	queryMCPResource  string

	mu            sync.RWMutex
	version       int64
	generation    uint64
	checked       time.Time
	usageAt       time.Time
	usageMonth    time.Time
	usage         map[string]hostedCaptureUsage
	cookielessDay string
	entries       map[hostedCaptureKey]hostedCaptureAuthority
	// Flag snapshots have a separate, smaller entry budget because each
	// definition can be 64 KiB before decoding.
	flagEntries map[hostedCaptureKey]hostedCaptureAuthority
}

type hostedCaptureQueryKey struct{}

func (c *hostedCaptureCache) refresh(ctx context.Context) error {
	ctx = context.WithValue(ctx, hostedCaptureQueryKey{}, true)
	started := time.Now()
	month, _ := tenantMonth(started.UTC())
	c.mu.RLock()
	version, generation := c.version, c.generation
	initial, legacy, serviceKeys := 0, 0, 0
	if c.checked.IsZero() {
		initial = 1
	}
	if c.prefillLegacyKeys {
		legacy = 1
	}
	if c.queryAPIResource != "" || c.queryMCPResource != "" {
		serviceKeys = 1
	}
	refreshUsage := 0
	if c.usageMonth != month || started.Sub(c.usageAt) >= hostedPolicyRefreshInterval {
		refreshUsage = 1
	}
	c.mu.RUnlock()

	// The version, quotas and query prefill share one MVCC snapshot. Unchanged
	// polls skip the prefill scans and read quotas only when due.
	var usageJSON, projectsJSON, keysJSON, serviceKeysJSON []byte
	var cookielessDay string
	err := c.db.QueryRowContext(ctx, `SELECT v.version,coalesce((SELECT max(day) FROM shared_cookieless_keys),''),CASE WHEN $1 IS DISTINCT FROM v.version OR $2=1 THEN
		(SELECT coalesce(jsonb_object_agg(t.id,jsonb_build_array(coalesce(u.accepted_events,0),coalesce(u.accepted_exceptions,0))),'{}')
		 FROM tenants t LEFT JOIN tenant_usage u ON u.tenant_id=t.id AND u.period_start=$3
		 WHERE t.ingestion_monthly_events IS NOT NULL OR t.ingestion_monthly_exceptions IS NOT NULL) END,
		CASE WHEN $4=1 OR $1 IS DISTINCT FROM v.version THEN `+hostedQueryProjectPrefillSQL+` END,
		CASE WHEN $5=1 AND ($4=1 OR $1 IS DISTINCT FROM v.version) THEN `+hostedQueryLegacyKeyPrefillSQL+` END,
		CASE WHEN $8=1 AND ($4=1 OR $1 IS DISTINCT FROM v.version) THEN `+hostedQueryServiceKeyPrefillSQL+` END
		FROM hosted_capture_version v WHERE id=1`, pgx.QueryExecModeExec, version, refreshUsage, month.Format(time.RFC3339),
		initial, legacy, hostedQueryPrefillProjects, hostedQueryPrefillKeys, serviceKeys).Scan(&version, &cookielessDay, &usageJSON, &projectsJSON, &keysJSON, &serviceKeysJSON)
	if err != nil {
		return err
	}
	var usage map[string]hostedCaptureUsage
	if usageJSON != nil {
		if err := json.Unmarshal(usageJSON, &usage); err != nil {
			return err
		}
	}
	prefill, err := c.prefillQueryAuthority(projectsJSON, keysJSON, serviceKeysJSON)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !started.After(c.checked) || c.generation != generation {
		return nil
	}
	if c.entries == nil {
		c.entries = make(map[hostedCaptureKey]hostedCaptureAuthority)
	}
	if c.version != version {
		c.advanceGeneration()
	}
	for key, authority := range prefill {
		c.cacheAuthority(key, authority)
	}
	if usage != nil {
		c.usage, c.usageAt, c.usageMonth = usage, started, month
	}
	c.version, c.checked, c.cookielessDay = version, started, cookielessDay
	return nil
}

func (c *hostedCaptureCache) invalidate(disconnected bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.advanceGeneration()
	if disconnected {
		c.checked = time.Time{}
	}
}

// advanceGeneration is called with c.mu held.
func (c *hostedCaptureCache) advanceGeneration() {
	c.generation++
	clear(c.entries)
	clear(c.flagEntries)
}

// Called after a local control commit, before reporting it to the caller.
func (s *Service) invalidateHostedCapture() {
	if s.hosted != nil && s.hosted.capture != nil {
		s.hosted.capture.invalidate(false)
	}
}

func (c *hostedCaptureCache) run(ctx context.Context) {
	for ctx.Err() == nil {
		c.watch(ctx)
		c.invalidate(true)
		retry := time.NewTimer(3 * time.Second)
		select {
		case <-ctx.Done():
			retry.Stop()
			return
		case <-retry.C:
		}
	}
}

func (c *hostedCaptureCache) watch(ctx context.Context) {
	connect, cancel := context.WithTimeout(ctx, hostedCaptureCheckTimeout)
	conn, err := pgx.Connect(connect, c.dsn)
	if err == nil {
		_, err = conn.Exec(connect, `LISTEN hosted_capture_changed`)
	}
	cancel()
	if conn != nil {
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), hostedCaptureCheckTimeout)
			defer cancel()
			_ = conn.Close(closeCtx)
		}()
	}
	if err != nil {
		return
	}
	// Subscribe before reading the durable version so changes during startup
	// or reconnection cannot slip between a snapshot and the subscription.
	for {
		work, cancel := context.WithTimeout(ctx, hostedCaptureCheckTimeout)
		err := c.refresh(work)
		cancel()
		if err != nil {
			return
		}
		interval := hostedCaptureWatchdog
		c.mu.RLock()
		if len(c.usage) != 0 {
			interval = hostedPolicyRefreshInterval
		}
		c.mu.RUnlock()
		if !c.waitForChange(ctx, conn, interval) {
			return
		}
	}
}

// Reports whether this subscription can continue and needs a fresh snapshot.
func (c *hostedCaptureCache) waitForChange(ctx context.Context, conn *pgx.Conn, interval time.Duration) bool {
	wait, cancel := context.WithTimeout(ctx, interval)
	defer cancel()
	for {
		notification, err := conn.WaitForNotification(wait)
		if err != nil {
			return errors.Is(err, context.DeadlineExceeded) && !conn.IsClosed() && ctx.Err() == nil
		}
		if notification.Payload == "cookieless" {
			return true
		}
		version, err := strconv.ParseInt(notification.Payload, 10, 64)
		if err != nil {
			continue
		}
		c.mu.Lock()
		changed := version > c.version
		if changed {
			c.advanceGeneration()
		}
		c.mu.Unlock()
		if changed {
			return true
		}
	}
}

func (c *hostedCaptureCache) fresh() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return time.Now().Before(c.checked.Add(hostedCaptureFreshness))
}

type hostedCaptureLease struct {
	generation uint64
	deadline   time.Time
	project    string
}

type hostedCaptureLeaseKey struct{}

func (c *hostedCaptureCache) resolve(ctx context.Context, bearer, selector string, load func(context.Context) (hostedCaptureAuthority, error)) (hostedCaptureAuthority, hostedCaptureLease, error) {
	key := hostedAuthorityKey(hostedCaptureAuthorityKind, bearer, selector)
	value, lease, err := c.resolveAuthority(ctx, key, load)
	if err != nil {
		return value, lease, err
	}
	if !value.expires.IsZero() {
		lease.deadline = earlierCaptureDeadline(lease.deadline, time.Now().Add(value.expires.Sub(c.clock())))
	}
	if len(value.actor.Projects) == 1 {
		lease.project = value.actor.Projects[0]
	}
	return value, lease, nil
}

func hostedAuthorityKey(kind hostedAuthorityKind, bearer, selector string) hostedCaptureKey {
	return hostedCaptureKey{kind: kind, bearer: sha256.Sum256([]byte(bearer)), selector: sha256.Sum256([]byte(selector))}
}

func (c *hostedCaptureCache) resolveAuthority(ctx context.Context, key hostedCaptureKey, load func(context.Context) (hostedCaptureAuthority, error)) (hostedCaptureAuthority, hostedCaptureLease, error) {
	c.mu.RLock()
	lease := hostedCaptureLease{generation: c.generation, deadline: c.checked.Add(hostedCaptureFreshness)}
	value, found := c.entries[key]
	if key.kind == hostedFlagProjectKind {
		value, found = c.flagEntries[key]
	}
	c.mu.RUnlock()
	if !time.Now().Before(lease.deadline) {
		return hostedCaptureAuthority{}, lease, auth.ErrUnavailable
	}
	if !found || !value.expires.IsZero() && !c.clock().Before(value.expires) {
		work, cancel := context.WithDeadline(ctx, lease.deadline)
		defer cancel()
		var err error
		value, err = load(context.WithValue(work, hostedCaptureQueryKey{}, true))
		if err != nil {
			return hostedCaptureAuthority{}, lease, err
		}
		cacheable := value.projectErr == nil && value.project.tenant != "" ||
			key.kind == hostedQueryCredentialKind && value.actor.ID != "" ||
			key.kind == hostedQueryProjectKind && value.queryTenant.ID != "" ||
			key.kind == hostedFlagProjectKind
		if cacheable {
			c.mu.Lock()
			if c.generation == lease.generation {
				c.cacheAuthority(key, value)
			}
			c.mu.Unlock()
		}
	}
	return value, lease, nil
}

// cacheAuthority is called with c.mu held.
func (c *hostedCaptureCache) cacheAuthority(key hostedCaptureKey, value hostedCaptureAuthority) {
	entries, limit := c.entries, hostedCaptureCacheEntries
	if key.kind == hostedFlagProjectKind {
		if c.flagEntries == nil {
			c.flagEntries = make(map[hostedCaptureKey]hostedCaptureAuthority)
		}
		entries, limit = c.flagEntries, hostedFlagCacheEntries
	}
	if _, alreadyCached := entries[key]; !alreadyCached && len(entries) == limit {
		for previous := range entries {
			delete(entries, previous)
			break
		}
	}
	entries[key] = value
}

func earlierCaptureDeadline(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (c *hostedCaptureCache) admit(project hostedCaptureProject, lease *hostedCaptureLease, exceptions int64) error {
	if !project.allowed {
		return &tenantIngestionError{code: "ingestion_suspended", message: "tenant ingestion is suspended"}
	}
	if !project.limit.Valid && (!project.exceptions.Valid || exceptions == 0) {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	now := time.Now()
	month, end := tenantMonth(now.UTC())
	if c.generation != lease.generation || c.usageMonth != month || now.Sub(c.usageAt) >= hostedCaptureUsageAge {
		return auth.ErrUnavailable
	}
	used, ok := c.usage[project.tenant]
	if !ok {
		return auth.ErrUnavailable
	}
	if project.limit.Valid && used[0] >= project.limit.Int64 {
		return &tenantIngestionError{code: "ingestion_budget_exceeded", message: "tenant monthly ingestion budget exceeded"}
	}
	lease.deadline = earlierCaptureDeadline(lease.deadline, earlierCaptureDeadline(end, c.usageAt.Add(hostedCaptureUsageAge)))
	return checkExceptionAllowance(project.exceptions, used[1], exceptions, end)
}

func (c *hostedCaptureCache) lockAdmission(ctx context.Context, project string) (_ func(), resultErr error) {
	started := time.Now()
	defer func() { c.metrics.observeHostedAdmissionGuard(ctx.Err(), resultErr, time.Since(started)) }()
	lease, ok := ctx.Value(hostedCaptureLeaseKey{}).(hostedCaptureLease)
	if !ok || lease.project != project {
		return nil, auth.ErrUnavailable
	}
	c.mu.RLock()
	if ctx.Err() != nil || c.generation != lease.generation || !time.Now().Before(lease.deadline) {
		c.mu.RUnlock()
		return nil, auth.ErrUnavailable
	}
	return c.mu.RUnlock, nil
}

const hostedCaptureProjectColumns = `p.tenant_id,p.ingestion_mode,t.ingestion_allowed,t.ingestion_monthly_events,t.ingestion_monthly_exceptions,
	r.quarantine_code IS NOT NULL`

const hostedCaptureProjectJoins = ` JOIN tenants t ON t.id=p.tenant_id
	LEFT JOIN hosted_recovery_pending r ON r.project_id=p.id
	WHERE NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
	AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=t.id)`

func (p *hostedCaptureProject) scan() []any {
	return []any{&p.tenant, &p.mode, &p.allowed, &p.limit, &p.exceptions, &p.quarantined}
}

func hostedCaptureProjectError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return apierr.New(404, "project not found")
	}
	if err != nil {
		return apierr.New(503, "project authority unavailable")
	}
	return nil
}

// A legacy or browser key without a selector has one project encoded in its
// hashed credential row. The lateral join retrieves its admission policy in
// the same statement and preserves the distinction between an invalid key and
// a valid key whose project was deleted.
func (s *Service) loadHostedCaptureKey(ctx context.Context, raw string) (hostedCaptureAuthority, error) {
	var v hostedCaptureAuthority
	if raw == "" || strings.HasPrefix(raw, serviceKeyPrefix) {
		return v, errInvalidCaptureKey
	}
	kind := "access"
	if strings.HasPrefix(raw, clientIngestionKeyPrefix) {
		kind = clientIngestionKeyKind
		v.actor.ClientIngestionKey = true
	}
	var projects, permissions string
	var tenantCredential bool
	err := s.control.QueryRowContext(ctx, `SELECT k.id,k.projects,k.permissions,k.source_id,
		EXISTS(SELECT 1 FROM tenant_credentials c WHERE c.principal_id=k.id),
		coalesce(p.tenant_id,''),coalesce(p.ingestion_mode,''),coalesce(p.ingestion_allowed,0),
		p.ingestion_monthly_events,p.ingestion_monthly_exceptions,coalesce(p.quarantined,false)
	FROM access_keys k
	LEFT JOIN LATERAL (
		SELECT `+hostedCaptureProjectColumns+` AS quarantined
		FROM projects p`+hostedCaptureProjectJoins+`
		AND p.id=k.projects::jsonb->>0
	) p ON true
	WHERE k.token_hash=$1 AND k.kind=$2 AND k.revoked_at IS NULL`, pgx.QueryExecModeExec, hash(raw), kind).Scan(
		append([]any{&v.actor.ID, &projects, &permissions, &v.actor.SourceID, &tenantCredential}, v.project.scan()...)...)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return v, err
		}
		return v, auth.ErrUnavailable
	}
	if json.Unmarshal([]byte(projects), &v.actor.Projects) != nil {
		return v, auth.ErrUnavailable
	}
	if v.actor.ClientIngestionKey {
		v.actor.Permissions, v.actor.SourceID = []string{"events:write"}, ""
	} else if json.Unmarshal([]byte(permissions), &v.actor.Permissions) != nil {
		return v, auth.ErrUnavailable
	}
	if (tenantCredential || v.actor.ClientIngestionKey) && (len(v.actor.Projects) != 1 || v.actor.Projects[0] == "" || v.actor.Projects[0] == "*") {
		return v, errInvalidCaptureKey
	}
	if v.project.tenant == "" {
		v.projectErr = hostedCaptureProjectError(sql.ErrNoRows)
	}
	return v, nil
}

func (s *Service) loadHostedCaptureAuthority(ctx context.Context, bearer, selector string) (hostedCaptureAuthority, error) {
	switch {
	case bearer == "":
		return s.loadHostedCaptureKey(ctx, selector)
	case (selector == "" || bearer == selector) && strings.HasPrefix(bearer, clientIngestionKeyPrefix):
		return s.loadHostedCaptureKey(ctx, bearer)
	case s.resources == nil && selector == "":
		return s.loadHostedCaptureKey(ctx, bearer)
	}
	if s.resources != nil && selector == "" {
		if strings.HasPrefix(bearer, serviceKeyPrefix) {
			if v, complete, err := s.loadHostedCaptureServiceKey(ctx, bearer); complete {
				return v, err
			}
		} else if !s.externalAuthEnabled() && strings.HasPrefix(bearer, "pc_at_") {
			if v, complete, err := s.loadHostedCaptureMachineToken(ctx, bearer); complete {
				return v, err
			}
		}
	}
	a, api, expiry, err := s.authenticateCapturePrincipal(ctx, bearer, selector)
	v := hostedCaptureAuthority{actor: a, api: api, expires: expiry}
	if err != nil || !captureProjectScoped(a) {
		return v, err
	}
	v.expires, err = s.hostedOAuthAuthorityExpiry(ctx, bearer, a, expiry)
	if err != nil {
		return v, err
	}
	err = s.control.QueryRowContext(ctx, `SELECT `+hostedCaptureProjectColumns+` FROM projects p`+
		hostedCaptureProjectJoins+` AND p.id=$1`, pgx.QueryExecModeExec, a.Projects[0]).Scan(v.project.scan()...)
	v.projectErr = hostedCaptureProjectError(err)
	return v, nil
}

func (s *Service) hostedOAuthAuthorityExpiry(ctx context.Context, bearer string, a auth.Principal, expiry time.Time) (time.Time, error) {
	if !a.Interactive || a.External != nil || !strings.HasPrefix(bearer, "pc_at_") {
		return expiry, nil
	}
	var expires int64
	err := s.control.QueryRowContext(ctx, `SELECT coalesce(g.expires_at_ms,o.expires_at_ms) FROM oauth_tokens o
		LEFT JOIN oauth_interactive_grants g ON g.id=o.interactive_grant_id OR (o.interactive_grant_id='' AND g.principal_id=o.client_id)
		WHERE o.token_hash=$1`, pgx.QueryExecModeExec, hash(bearer)).Scan(&expires)
	if err != nil {
		return time.Time{}, hostedCaptureCredentialReadError(err)
	}
	return earlierCaptureDeadline(expiry, time.UnixMilli(expires)), nil
}

func captureProjectScoped(a auth.Principal) bool {
	return a.Can("events:write") && len(a.Projects) == 1 && a.Projects[0] != "*"
}
