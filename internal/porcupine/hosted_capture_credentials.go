package porcupine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	oautherrors "github.com/go-oauth2/oauth2/v4/errors"
	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/auth"
)

const hostedCaptureOptionalProjectColumns = `coalesce(p.tenant_id,''),coalesce(p.ingestion_mode,''),coalesce(p.ingestion_allowed,0),
	p.ingestion_monthly_events,p.ingestion_monthly_exceptions,coalesce(p.quarantined,false)`

// The project expression in each caller refers only to the credential row.
const hostedCaptureProjectLateral = ` LEFT JOIN LATERAL (
	SELECT ` + hostedCaptureProjectColumns + ` AS quarantined
	FROM projects p` + hostedCaptureProjectJoins + ` AND p.id=`

type hostedCaptureActorRow struct {
	actor       auth.Principal
	projects    string
	permissions string
	tenant      string
}

func (r *hostedCaptureActorRow) scan() []any {
	return []any{&r.actor.ID, &r.projects, &r.permissions, &r.actor.SourceID, &r.tenant}
}

func (r *hostedCaptureActorRow) decode() error {
	if json.Unmarshal([]byte(r.projects), &r.actor.Projects) != nil ||
		json.Unmarshal([]byte(r.permissions), &r.actor.Permissions) != nil {
		return auth.ErrUnavailable
	}
	return nil
}

func (r *hostedCaptureActorRow) checkTenant(project hostedCaptureProject) error {
	if r.tenant == "" {
		return nil
	}
	if err := validateTenantMachineAuthority(r.actor); err != nil {
		return err
	}
	if project.tenant != r.tenant {
		return errors.New("tenant machine project is unavailable")
	}
	r.actor.TenantIDs = []string{r.tenant}
	return nil
}

func (s *Service) loadHostedCaptureServiceKey(ctx context.Context, raw string) (hostedCaptureAuthority, bool, error) {
	out := hostedCaptureAuthority{api: true}
	if len(raw) != len(serviceKeyPrefix)+43 {
		return out, true, errInvalidCaptureKey
	}
	var key, parent hostedCaptureActorRow
	var grants, redirects, method string
	args := append(key.scan(), parent.scan()...)
	args = append(args, &grants, &redirects, &method)
	args = append(args, out.project.scan()...)
	err := s.control.QueryRowContext(ctx, `SELECT k.id,k.projects,k.permissions,k.source_id,coalesce(kc.tenant_id,''),
		c.id,c.projects,c.permissions,c.source_id,coalesce(pc.tenant_id,''),
		o.grant_types,o.redirect_uris,o.token_endpoint_auth_method,`+hostedCaptureOptionalProjectColumns+`
	FROM access_keys k
	JOIN service_api_keys b ON b.principal_id=k.id
	JOIN access_keys c ON c.id=b.client_id
	JOIN oauth_clients o ON o.client_id=c.id
	LEFT JOIN tenant_credentials kc ON kc.principal_id=k.id
	LEFT JOIN tenant_credentials pc ON pc.principal_id=c.id`+hostedCaptureProjectLateral+`(k.projects::jsonb->>0)) p ON true
	WHERE k.token_hash=$1 AND b.audience='api' AND k.revoked_at IS NULL AND c.revoked_at IS NULL`, pgx.QueryExecModeExec, hash(raw)).Scan(args...)
	if err != nil {
		return out, true, hostedCaptureCredentialReadError(err)
	}
	if err := errors.Join(key.decode(), parent.decode()); err != nil {
		return out, true, err
	}
	// The existing verifier handles credentials outside the one-project
	// capture contract, including which error wins for a removed project.
	if len(key.actor.Projects) != 1 || out.project.tenant == "" {
		return out, false, nil
	}
	var grantTypes, redirectURIs []string
	if json.Unmarshal([]byte(grants), &grantTypes) != nil || json.Unmarshal([]byte(redirects), &redirectURIs) != nil {
		return out, true, auth.ErrUnavailable
	}
	grantTypes, _, _, err = auth.NormalizeOAuthClientRegistration(grantTypes, redirectURIs, method)
	if err != nil {
		return out, true, auth.ErrUnavailable
	}
	project := key.actor.Projects[0]
	if parent.tenant != "" && (len(parent.actor.Projects) != 1 || parent.actor.Projects[0] != project) {
		return out, true, errInvalidCaptureKey
	}
	if err := key.checkTenant(out.project); err != nil {
		return out, true, err
	}
	if err := parent.checkTenant(out.project); err != nil {
		return out, true, err
	}
	if !slices.Equal(grantTypes, []string{"client_credentials"}) || !slices.Equal(key.actor.TenantIDs, parent.actor.TenantIDs) {
		return out, true, errInvalidCaptureKey
	}
	for _, permission := range key.actor.Permissions {
		if !auth.Authorize(parent.actor, permission, project) {
			return out, true, errInvalidCaptureKey
		}
	}
	key.actor.ServiceKey = true
	out.actor = key.actor
	return out, true, nil
}

func (s *Service) loadHostedCaptureMachineToken(ctx context.Context, raw string) (hostedCaptureAuthority, bool, error) {
	out := hostedCaptureAuthority{api: true}
	if s.oauth == nil || !strings.HasPrefix(raw, "pc_at_") || len(raw) != 49 {
		return out, true, oautherrors.ErrInvalidAccessToken
	}
	var row hostedCaptureActorRow
	var expiry int64
	var scope, issued, joinedProject string
	var complex, revoked bool
	args := append(row.scan(), &expiry, &scope, &issued, &joinedProject, &complex, &revoked)
	args = append(args, out.project.scan()...)
	err := s.control.QueryRowContext(ctx, `SELECT k.id,k.projects,k.permissions,k.source_id,coalesce(c.tenant_id,''),
		tok.expires_at_ms,tok.scope,tok.projects_json,coalesce(p.id,''),
		tok.interactive_grant_id<>'' OR EXISTS(SELECT 1 FROM email_humans h WHERE h.principal_id=k.id)
		OR EXISTS(SELECT 1 FROM service_api_keys b WHERE b.principal_id=k.id)
		OR EXISTS(SELECT 1 FROM oauth_interactive_grants g WHERE g.principal_id=k.id),k.revoked_at IS NOT NULL,`+hostedCaptureOptionalProjectColumns+`
	FROM oauth_tokens tok JOIN access_keys k ON k.id=tok.client_id
	LEFT JOIN tenant_credentials c ON c.principal_id=k.id
	LEFT JOIN LATERAL (
		SELECT p.id,`+hostedCaptureProjectColumns+` AS quarantined FROM projects p`+hostedCaptureProjectJoins+`
		AND p.id=CASE WHEN k.projects::jsonb->>0<>'*' THEN k.projects::jsonb->>0 ELSE tok.projects_json::jsonb->>0 END
	) p ON true WHERE tok.token_hash=$1 AND tok.resource=$2`, pgx.QueryExecModeExec, hash(raw), s.resources.apiResource).Scan(args...)
	if errors.Is(err, sql.ErrNoRows) {
		return out, true, oautherrors.ErrInvalidAccessToken
	}
	if err != nil {
		return out, true, auth.ErrUnavailable
	}
	if out.expires = time.UnixMilli(expiry); !s.clock().Before(out.expires) {
		return out, true, oautherrors.ErrExpiredAccessToken
	}
	if complex {
		return out, false, nil
	}
	if revoked {
		return out, true, oautherrors.ErrInvalidAccessToken
	}
	if err := row.decode(); err != nil {
		return out, true, err
	}
	var projects []string
	if json.Unmarshal([]byte(issued), &projects) != nil {
		return out, true, auth.ErrUnavailable
	}
	if err := row.checkTenant(out.project); err != nil {
		return out, true, err
	}
	if row.tenant != "" && !slices.Equal(projects, row.actor.Projects) {
		return out, true, oautherrors.ErrInvalidAccessToken
	}
	out.actor = scopeOAuthActor(row.actor, scope, projects)
	if captureProjectScoped(out.actor) && out.actor.Projects[0] != joinedProject {
		return out, false, nil
	}
	return out, true, nil
}

func hostedCaptureCredentialReadError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return auth.ErrUnavailable
}
