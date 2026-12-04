package porcupine

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	"github.com/olup/porcupine/internal/query"
)

type hostedQueryPolicyKey struct{}

type hostedQueryPolicy struct {
	project string
	tenant  Tenant
	check   func(context.Context) error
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

func (s *Service) authenticateHostedQuery(ctx context.Context, cache *hostedCaptureCache, raw, resource string) (hostedQueryCredential, error) {
	var external *auth.ExternalGrant
	if s.externalAuthEnabled() && !strings.HasPrefix(raw, serviceKeyPrefix) {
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
		tenant, err := scanTenant(s.control.QueryRowContext(ctx, `SELECT `+tenantColumns+` FROM tenants WHERE id=(SELECT t.id `+activeProjectByID+`)`, pgx.QueryExecModeExec, project))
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
	return query.WithHostedAuthority(ctx, project, policy.tenant.ID, incarnation, hostedQueryLimits(policy.tenant), func(ctx context.Context) (query.InteractiveQueryConfig, error) {
		err := policy.check(ctx)
		return hostedQueryLimits(policy.tenant), err
	}), nil
}

func hostedQueryLimits(tenant Tenant) query.InteractiveQueryConfig {
	return query.InteractiveQueryConfig{
		MaxConcurrent: tenant.Budgets.HotQueryMaxConcurrent, TimeoutMS: tenant.Budgets.HotQueryTimeoutMS,
		MaxRows: tenant.Budgets.HotQueryMaxRows, MaxResultBytes: tenant.Budgets.HotQueryMaxResultBytes,
	}
}
