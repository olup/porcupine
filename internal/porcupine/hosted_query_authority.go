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
	check   func() error
}

func cachedHostedQueryPolicy(ctx context.Context, project string) (hostedQueryPolicy, bool) {
	policy, ok := ctx.Value(hostedQueryPolicyKey{}).(hostedQueryPolicy)
	return policy, ok && policy.project == project
}

func hostedQueryAuthorityOperation(op string) bool {
	switch op {
	case "query-events", "get-event-schema", "get-event-catalog", "get-event-profile":
		return true
	}
	return false
}

func (s *Service) authenticateHostedQuery(ctx context.Context, cache *hostedCaptureCache, raw, resource string) (hostedCaptureAuthority, hostedCaptureLease, error) {
	var external *auth.ExternalGrant
	if s.externalAuthEnabled() && !strings.HasPrefix(raw, serviceKeyPrefix) {
		// Signing keys can change independently of the PostgreSQL authority version.
		var err error
		external, err = s.verifyExternalResource(ctx, raw, resource)
		if err != nil {
			return hostedCaptureAuthority{}, hostedCaptureLease{}, err
		}
	}
	return cache.resolveAuthority(ctx, hostedAuthorityKey(hostedQueryCredentialKind, raw, resource), func(ctx context.Context) (v hostedCaptureAuthority, err error) {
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
}

func (s *Service) hostedQueryContext(ctx context.Context, cache *hostedCaptureCache, project string, credential hostedCaptureAuthority, authentication hostedCaptureLease) (context.Context, error) {
	v, policyLease, err := cache.resolveAuthority(ctx, hostedAuthorityKey(hostedQueryProjectKind, project, ""), func(ctx context.Context) (hostedCaptureAuthority, error) {
		tenant, err := scanTenant(s.control.QueryRowContext(ctx, `SELECT `+tenantColumns+` FROM tenants WHERE id=(SELECT t.id `+activeProjectByID+`)`, pgx.QueryExecModeExec, project))
		return hostedCaptureAuthority{queryTenant: tenant}, hostedCaptureProjectError(err)
	})
	if err != nil {
		if err == auth.ErrUnavailable {
			err = apierr.New(503, "project authority unavailable")
		}
		return nil, err
	}
	check := func() error {
		cache.mu.RLock()
		defer cache.mu.RUnlock()
		if authentication.generation != cache.generation || policyLease.generation != cache.generation ||
			time.Since(cache.checked) >= hostedCaptureFreshness || !credential.expires.IsZero() && !cache.clock().Before(credential.expires) {
			return apierr.New(503, "project authority unavailable")
		}
		return nil
	}
	if err := check(); err != nil {
		return nil, err
	}
	tenant := v.queryTenant
	limits := query.InteractiveQueryConfig{
		MaxConcurrent: tenant.Budgets.HotQueryMaxConcurrent, TimeoutMS: tenant.Budgets.HotQueryTimeoutMS,
		MaxRows: tenant.Budgets.HotQueryMaxRows, MaxResultBytes: tenant.Budgets.HotQueryMaxResultBytes,
	}
	ctx = context.WithValue(ctx, hostedQueryPolicyKey{}, hostedQueryPolicy{project: project, tenant: tenant, check: check})
	return query.WithHostedAuthority(ctx, project, tenant.ID, limits, check), nil
}
