package porcupine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	"github.com/olup/porcupine/internal/query"
)

const (
	hostedQueryPrefillProjects = 256
	hostedQueryPrefillKeys     = 512
)

const hostedQueryPolicyColumns = `t.id,t.ingestion_monthly_events,t.ingestion_monthly_exceptions,
	t.hot_query_max_concurrent,t.hot_query_timeout_ms,t.hot_query_max_rows,t.hot_query_max_result_bytes`

const hostedQueryProjectPrefillSQL = `(SELECT jsonb_agg(policies) FROM (
	SELECT p.id AS project,` + hostedQueryPolicyColumns + activeProjectFrom + `
	WHERE ` + activeProjectFence + ` AND octet_length(p.id)<=256 AND octet_length(t.id)<=256
	ORDER BY p.id LIMIT $6) policies)`

const hostedQueryLegacyKeyPrefillSQL = `(SELECT jsonb_agg(credentials) FROM (
	SELECT k.token_hash,` + legacyAccessKeyColumns + legacyAccessKeysFrom + `
	AND octet_length(k.token_hash)=64 AND
	octet_length(k.id)+octet_length(k.permissions)+octet_length(k.projects)+octet_length(k.source_id)<=4096
	ORDER BY k.id LIMIT $7) credentials)`

const hostedQueryServiceKeyPrefillSQL = `(SELECT jsonb_agg(credentials) FROM (
	SELECT k.token_hash,b.audience,o.grant_types,o.redirect_uris,o.token_endpoint_auth_method,
		jsonb_build_object('id',k.id,'projects',k.projects,'permissions',k.permissions,
			'source_id',k.source_id,'tenant',coalesce(kc.tenant_id,'')) AS child,
		jsonb_build_object('id',c.id,'projects',c.projects,'permissions',c.permissions,
			'source_id',c.source_id,'tenant',coalesce(pc.tenant_id,'')) AS parent
	FROM service_api_keys b
	JOIN access_keys k ON k.id=b.principal_id
	JOIN access_keys c ON c.id=b.client_id
	JOIN oauth_clients o ON o.client_id=c.id
	LEFT JOIN tenant_credentials kc ON kc.principal_id=k.id
	LEFT JOIN tenant_credentials pc ON pc.principal_id=c.id
	WHERE k.revoked_at IS NULL AND c.revoked_at IS NULL AND c.id<>'bootstrap'
	AND (kc.principal_id IS NULL OR kc.tenant_id<>'') AND (pc.principal_id IS NULL OR pc.tenant_id<>'')
	AND octet_length(k.token_hash)=64 AND
		octet_length(k.id)+octet_length(k.permissions)+octet_length(k.projects)+octet_length(k.source_id)+
		octet_length(c.id)+octet_length(c.permissions)+octet_length(c.projects)+octet_length(c.source_id)+
		octet_length(o.grant_types)+octet_length(o.redirect_uris)+octet_length(o.token_endpoint_auth_method)+
		coalesce(octet_length(kc.tenant_id),0)+coalesce(octet_length(pc.tenant_id),0)<=4096
	ORDER BY b.principal_id LIMIT $7) credentials)`

type hostedQueryMachineGrant struct {
	legacyAccessKeyRecord
	Tenant string `json:"tenant"`
}

func (g hostedQueryMachineGrant) captureRow() hostedCaptureActorRow {
	return hostedCaptureActorRow{
		actor: auth.Principal{ID: g.ID, SourceID: g.SourceID}, tenant: g.Tenant,
		projects: g.Projects, permissions: g.Permissions,
	}
}

func (c *hostedCaptureCache) prefillQueryAuthority(projectsJSON, keysJSON, serviceKeysJSON []byte) (map[hostedCaptureKey]hostedCaptureAuthority, error) {
	if projectsJSON == nil && keysJSON == nil && serviceKeysJSON == nil {
		return nil, nil
	}
	var projects []struct {
		Project string `json:"project"`
		ID      string `json:"id"`
		TenantBudgets
	}
	var keys []struct {
		Digest string `json:"token_hash"`
		legacyAccessKeyRecord
	}
	var serviceKeys []struct {
		Digest     string                  `json:"token_hash"`
		Audience   string                  `json:"audience"`
		Child      hostedQueryMachineGrant `json:"child"`
		Parent     hostedQueryMachineGrant `json:"parent"`
		Grants     string                  `json:"grant_types"`
		Redirects  string                  `json:"redirect_uris"`
		AuthMethod string                  `json:"token_endpoint_auth_method"`
	}
	if projectsJSON != nil {
		if err := json.Unmarshal(projectsJSON, &projects); err != nil {
			return nil, err
		}
	}
	if keysJSON != nil {
		if err := json.Unmarshal(keysJSON, &keys); err != nil {
			return nil, err
		}
	}
	if serviceKeysJSON != nil {
		if err := json.Unmarshal(serviceKeysJSON, &serviceKeys); err != nil {
			return nil, err
		}
	}
	prefill := make(map[hostedCaptureKey]hostedCaptureAuthority, len(projects)+len(keys)+len(serviceKeys))
	for _, row := range projects {
		value := hostedCaptureAuthority{queryTenant: Tenant{ID: row.ID, Budgets: row.TenantBudgets}}
		prefill[hostedAuthorityKey(hostedQueryProjectKind, row.Project, "")] = value
	}
	for _, row := range keys {
		actor, err := row.principal()
		if err == nil {
			prefillHostedQueryKey(prefill, row.Digest, "", actor)
		}
	}
	for _, row := range serviceKeys {
		resource := c.queryAPIResource
		switch row.Audience {
		case "mcp":
			resource = c.queryMCPResource
		case "api":
		default:
			continue
		}
		if resource == "" {
			continue
		}
		grant := hostedServiceKeyGrant{
			key: row.Child.captureRow(), parent: row.Parent.captureRow(),
			grants: row.Grants, redirects: row.Redirects, method: row.AuthMethod,
		}
		actor, complete, err := grant.principal(func(project string) string {
			return prefill[hostedAuthorityKey(hostedQueryProjectKind, project, "")].queryTenant.ID
		})
		if complete && err == nil {
			prefillHostedQueryKey(prefill, row.Digest, resource, actor)
		}
	}
	return prefill, nil
}

func prefillHostedQueryKey(entries map[hostedCaptureKey]hostedCaptureAuthority, digest, resource string, actor auth.Principal) {
	if actor.ID == "" || actor.Admin() || !actor.Can("events:read") {
		return
	}
	// Match the canonical digest used by the normal lookup. Decoding an
	// uppercase digest would otherwise turn a different stored key into a hit.
	key := hostedAuthorityKey(hostedQueryCredentialKind, "", resource)
	if _, err := hex.Decode(key.bearer[:], []byte(digest)); err == nil && hex.EncodeToString(key.bearer[:]) == digest {
		entries[key] = hostedCaptureAuthority{actor: actor}
	}
}

type hostedQueryPolicyKey struct{}

type hostedQueryPolicy struct {
	project string
	mu      sync.Mutex
	tenant  Tenant
	check   func(context.Context) error
}

func (p *hostedQueryPolicy) tenantSnapshot() Tenant {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tenant
}

func cachedHostedQueryPolicy(ctx context.Context, project string) (*hostedQueryPolicy, bool) {
	policy, ok := ctx.Value(hostedQueryPolicyKey{}).(*hostedQueryPolicy)
	return policy, ok && policy.project == project
}

func hostedQueryAuthorityOperation(op string) bool {
	switch op {
	case "query-events", "get-event-schema", "get-event-catalog", "get-event-profile":
		return true
	}
	return false
}

type hostedQueryCredential struct {
	raw, resource string
	actor         auth.Principal
	expires       time.Time
	generation    uint64
}

// Share results only for the exact same credential, resource and authority
// generation. Never put credential material in a query result key.
func (credential hostedQueryCredential) cacheScope() string {
	key := hostedAuthorityKey(hostedQueryCredentialKind, credential.raw, credential.resource)
	return fmt.Sprintf("%x:%x:%d", key.bearer, key.selector, credential.generation)
}

// A durable result key must not depend on the worker-local authority generation
// or worker incarnation. The credential and actual grant still isolate data
// even when different workers have observed a different control version.
func (credential hostedQueryCredential) partialCacheScope(project, tenant string, version int64) string {
	key := hostedAuthorityKey(hostedQueryCredentialKind, credential.raw, credential.resource)
	actor := credential.actor
	// The verified external token is represented by its credential digest;
	// only the resolved grant is needed here.
	actor.External = nil
	ordered := func(items []string) []string {
		if len(items) == 0 {
			return nil
		}
		items = slices.Clone(items)
		slices.Sort(items)
		return slices.Compact(items)
	}
	actor.Permissions = ordered(actor.Permissions)
	actor.Projects = ordered(actor.Projects)
	actor.TenantAdmins = ordered(actor.TenantAdmins)
	actor.TenantIDs = ordered(actor.TenantIDs)
	if actor.ProjectPermissions != nil {
		grants := make(map[string][]string, len(actor.ProjectPermissions))
		for id, permissions := range actor.ProjectPermissions {
			grants[id] = ordered(permissions)
		}
		actor.ProjectPermissions = grants
	}
	body, err := json.Marshal(struct {
		Bearer, Audience [sha256.Size]byte
		Actor            auth.Principal
		Project, Tenant  string
		Version          int64
	}{key.bearer, key.selector, actor, project, tenant, version})
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(body))
}

func (s *Service) authenticateHostedQuery(ctx context.Context, cache *hostedCaptureCache, raw, resource string) (hostedQueryCredential, error) {
	serviceKey := strings.HasPrefix(raw, serviceKeyPrefix)
	if raw == "" || serviceKey && (s.resources == nil || len(raw) != len(serviceKeyPrefix)+43) {
		return hostedQueryCredential{}, errors.New("invalid access key")
	}
	var external *auth.ExternalGrant
	if s.externalAuthEnabled() && !serviceKey {
		// Signing keys can change independently of the PostgreSQL authority version.
		var err error
		external, err = s.verifyExternalResource(ctx, raw, resource)
		if err != nil {
			return hostedQueryCredential{}, err
		}
	}
	v, lease, err := cache.resolveAuthority(ctx, hostedAuthorityKey(hostedQueryCredentialKind, raw, resource), func(ctx context.Context) (v hostedCaptureAuthority, err error) {
		switch {
		case external != nil:
			v.actor, err = externalPrincipal(ctx, s.control, external, s.clock())
			v.expires = external.Expires()
		case s.resources != nil && strings.HasPrefix(raw, "pc_at_"):
			v.actor, v.expires, err = s.authenticateOAuthTokenWithExpiry(ctx, raw, resource)
			if err == nil {
				v.expires, err = s.hostedOAuthAuthorityExpiry(ctx, raw, v.actor, v.expires)
			}
		default:
			v.actor, err = s.authenticateResource(ctx, raw, resource)
		}
		return v, err
	})
	return hostedQueryCredential{raw: raw, resource: resource, actor: v.actor, expires: v.expires, generation: lease.generation}, err
}

func (s *Service) hostedQueryTenant(ctx context.Context, cache *hostedCaptureCache, project string) (Tenant, uint64, error) {
	v, policyLease, err := cache.resolveAuthority(ctx, hostedAuthorityKey(hostedQueryProjectKind, project, ""), func(ctx context.Context) (hostedCaptureAuthority, error) {
		var tenant Tenant
		budgets := &tenant.Budgets
		err := s.control.QueryRowContext(ctx, `SELECT `+hostedQueryPolicyColumns+activeProjectByID, pgx.QueryExecModeExec, project).Scan(
			&tenant.ID, &budgets.IngestionMonthlyEvents, &budgets.IngestionMonthlyExceptions,
			&budgets.HotQueryMaxConcurrent, &budgets.HotQueryTimeoutMS, &budgets.HotQueryMaxRows, &budgets.HotQueryMaxResultBytes)
		return hostedCaptureAuthority{queryTenant: tenant}, hostedCaptureProjectError(err)
	})
	if err == auth.ErrUnavailable {
		err = apierr.New(503, "project authority unavailable")
	}
	return v.queryTenant, policyLease.generation, err
}

func (c *hostedCaptureCache) hostedQueryCurrent(credential hostedQueryCredential, policyGeneration uint64) (bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if time.Since(c.checked) >= hostedCaptureFreshness {
		return false, apierr.New(503, "project authority unavailable")
	}
	if !credential.expires.IsZero() && !c.clock().Before(credential.expires) {
		return false, apierr.New(401, "invalid access credential")
	}
	return credential.generation == c.generation && policyGeneration == c.generation, nil
}

func (s *Service) hostedQueryContext(ctx context.Context, cache *hostedCaptureCache, project string, credential hostedQueryCredential, access auth.OperationAccess) (context.Context, error) {
	tenant, generation, err := s.hostedQueryTenant(ctx, cache, project)
	if err != nil {
		return nil, err
	}
	var inc *hostedIncarnation
	if s.hosted != nil {
		inc = s.hosted.incarnation
	}
	incarnation, err := inc.current()
	if err != nil {
		return nil, apierr.New(503, "query worker activity unavailable")
	}
	checkIncarnation := func() error {
		if current, err := inc.current(); err != nil || current != incarnation {
			return apierr.New(503, "query worker activity unavailable")
		}
		return nil
	}
	policy := &hostedQueryPolicy{project: project, tenant: tenant}
	policy.check = func(ctx context.Context) error {
		policy.mu.Lock()
		defer policy.mu.Unlock()
		if err := checkIncarnation(); err != nil {
			return err
		}
		if current, err := cache.hostedQueryCurrent(credential, generation); current || err != nil {
			return err
		}
		// A change can affect another project or capture policy only. Read the
		// request's authority again before letting it use the new generation.
		work, cancel := context.WithTimeout(ctx, hostedCaptureFreshness)
		defer cancel()
		for work.Err() == nil {
			currentCredential, err := s.authenticateHostedQuery(work, cache, credential.raw, credential.resource)
			if err != nil {
				if authenticationUnavailable(err) {
					return apierr.New(503, "authentication temporarily unavailable")
				}
				return apierr.New(401, "invalid access credential")
			}
			if !access.Allows(currentCredential.actor, project, "") {
				return apierr.New(403, "required permission and project access missing")
			}
			currentTenant, currentGeneration, err := s.hostedQueryTenant(work, cache, project)
			if err != nil {
				return err
			}
			current, err := cache.hostedQueryCurrent(currentCredential, currentGeneration)
			if err != nil {
				return err
			}
			if current {
				// An existing permit and usage record belong to this tenant.
				if currentTenant.ID != tenant.ID {
					return apierr.New(503, "project authority unavailable")
				}
				credential, generation, policy.tenant = currentCredential, currentGeneration, currentTenant
				return checkIncarnation()
			}
		}
		return apierr.New(503, "project authority unavailable")
	}
	if err := policy.check(ctx); err != nil {
		return nil, err
	}
	ctx = context.WithValue(ctx, hostedQueryPolicyKey{}, policy)
	ctx = query.WithHostedAuthority(ctx, project, policy.tenant.ID, incarnation, hostedQueryLimits(policy.tenant), func(ctx context.Context) (query.InteractiveQueryConfig, error) {
		err := policy.check(ctx)
		return hostedQueryLimits(policy.tenantSnapshot()), err
	}, credential.cacheScope())
	return query.WithHostedPartialCacheScope(ctx, func() string {
		policy.mu.Lock()
		defer policy.mu.Unlock()
		cache.mu.RLock()
		current := credential.generation == cache.generation && generation == cache.generation &&
			time.Since(cache.checked) < hostedCaptureFreshness
		version := cache.version
		cache.mu.RUnlock()
		if !current || !credential.expires.IsZero() && !cache.clock().Before(credential.expires) {
			return ""
		}
		return credential.partialCacheScope(project, policy.tenant.ID, version)
	}), nil
}

func hostedQueryLimits(tenant Tenant) query.InteractiveQueryConfig {
	return query.InteractiveQueryConfig{
		MaxConcurrent: tenant.Budgets.HotQueryMaxConcurrent, TimeoutMS: tenant.Budgets.HotQueryTimeoutMS,
		MaxRows: tenant.Budgets.HotQueryMaxRows, MaxResultBytes: tenant.Budgets.HotQueryMaxResultBytes,
	}
}
