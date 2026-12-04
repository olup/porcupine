package porcupine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
)

const maxImportExecutionTTL = 24 * time.Hour

type importExecutionAuthority struct {
	Kind           string    `json:"kind"`
	ActorID        string    `json:"actor_id"`
	Issuer         string    `json:"issuer,omitempty"`
	IssuerConfigID string    `json:"issuer_config_id,omitempty"`
	TenantID       string    `json:"tenant_id"`
	ProjectID      string    `json:"project_id"`
	JobID          string    `json:"job_id"`
	ManifestSHA256 string    `json:"manifest_sha256"`
	Operations     []string  `json:"operations"`
	IssuedAt       time.Time `json:"issued_at"`
	ExpiresAt      time.Time `json:"expires_at"`
	Revision       int64     `json:"revision"`
	Revoked        bool      `json:"revoked"`
}

func (m *importManager) importAuthorityQuery() oauthQueryer {
	if m.control != nil {
		return m.control
	}
	return m.db
}

func (m *importManager) checkImportRequestAuthority(ctx context.Context, query oauthQueryer, actor auth.Principal, project string) error {
	if m.service == nil {
		return apierr.New(503, "import authorization unavailable")
	}
	current, err := m.service.currentAuthority(ctx, query, actor)
	if err != nil {
		if errors.Is(err, auth.ErrUnavailable) {
			return apierr.New(503, "import authorization unavailable")
		}
		return apierr.New(403, "import credential is no longer authorized")
	}
	if actor.Admin() && !current.Admin() {
		return apierr.New(403, "import administrator authority changed")
	}
	if !auth.Authorize(current, "imports:write", project) || !auth.Authorize(current, "events:write", project) {
		return apierr.New(403, "import credential is no longer authorized")
	}
	return nil
}

func (m *importManager) importIssuerConfigID() string {
	if m.service == nil || !m.service.externalAuthEnabled() {
		return ""
	}
	config, _ := json.Marshal(m.service.resources.external.Config())
	return hash(string(config))
}

func (m *importManager) grantImportExecution(ctx context.Context, actor auth.Principal, project, job, manifest string, ttl time.Duration) (importExecutionAuthority, error) {
	var authority importExecutionAuthority
	if err := m.checkImportRequestAuthority(ctx, m.importAuthorityQuery(), actor, project); err != nil {
		return authority, err
	}
	if ttl < 0 || ttl > maxImportExecutionTTL {
		return authority, apierr.New(400, "execution_ttl_seconds must not exceed 86400")
	}
	var tenant string
	if err := m.importAuthorityQuery().QueryRowContext(ctx, `SELECT tenant_id FROM projects WHERE id=$1`, project).Scan(&tenant); err != nil {
		return authority, importLookupError(err)
	}
	if err := requireTenantActive(ctx, m.importAuthorityQuery(), tenant); err != nil {
		return authority, err
	}
	now := m.rules.clock().UTC()
	authority = importExecutionAuthority{Kind: "native", ActorID: actor.ID, TenantID: tenant, ProjectID: project, JobID: job, ManifestSHA256: manifest, Operations: []string{"imports:write", "events:write"}, IssuedAt: now, Revision: 1}
	if actor.Interactive && actor.External == nil {
		var expires int64
		if err := m.importAuthorityQuery().QueryRowContext(ctx, `SELECT expires_at_ms FROM oauth_interactive_grants WHERE principal_id=$1`, actor.ID).Scan(&expires); err != nil {
			return importExecutionAuthority{}, apierr.New(403, "interactive import grant unavailable")
		}
		authority.Kind = "builtin_interactive"
		authority.ExpiresAt = time.UnixMilli(expires).UTC()
	}
	if actor.External != nil {
		if ttl <= 0 {
			return importExecutionAuthority{}, apierr.New(400, "external imports require explicit execution_ttl_seconds from 1 to 86400")
		}
		authority.Kind = "external_delegation"
		authority.Issuer = actor.External.Issuer()
		authority.IssuerConfigID = m.importIssuerConfigID()
		authority.ExpiresAt = now.Add(ttl)
	}
	return authority, nil
}

// This check is an admission decision, not a cache: callers repeat it after
// parsing and before each new acceptance. Publication of an existing proof does
// not require new authority.
func (m *importManager) checkImportExecution(ctx context.Context, job storedImportJob) error {
	current, err := m.loadJob(ctx, job.ProjectID, job.ID)
	if err != nil {
		return err
	}
	if !m.rules.clock().Before(current.ExpiresAt) {
		return apierr.New(410, "import source retention expired")
	}
	a := current.Authority
	if current.State != "queued" && current.State != "processing" && current.State != "paused" {
		return apierr.New(409, "import is not runnable")
	}
	if a.Revoked || a.ProjectID != job.ProjectID || a.JobID != job.ID || a.ManifestSHA256 != job.ManifestSHA256 || a.TenantID != current.TenantID || a.ActorID == "" || !slices.Equal(a.Operations, []string{"imports:write", "events:write"}) {
		return apierr.New(403, "import execution authority is no longer valid")
	}
	query := m.importAuthorityQuery()
	var tenant string
	if err := query.QueryRowContext(ctx, `SELECT tenant_id FROM projects p WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id) AND EXISTS(SELECT 1 FROM tenants t WHERE t.id=p.tenant_id AND ingestion_allowed=1)`, job.ProjectID).Scan(&tenant); err != nil || tenant != a.TenantID {
		return apierr.New(403, "import project ownership changed")
	}
	if err := requireTenantActive(ctx, query, tenant); err != nil {
		return err
	}
	if a.Kind == "external_delegation" {
		now := m.rules.clock()
		if a.ExpiresAt.IsZero() || !now.Before(a.ExpiresAt) || a.ExpiresAt.After(a.IssuedAt.Add(maxImportExecutionTTL)) || a.IssuedAt.After(now) || a.IssuerConfigID == "" || a.IssuerConfigID != m.importIssuerConfigID() || a.Issuer != m.service.resources.external.Config().Issuer {
			return apierr.New(403, "import execution delegation expired or issuer changed")
		}
		return nil
	}
	if a.Kind != "native" && a.Kind != "builtin_interactive" {
		return apierr.New(403, "unknown import execution authority")
	}
	return m.checkImportRequestAuthority(ctx, query, auth.Principal{ID: a.ActorID}, job.ProjectID)
}

func (m *importManager) checkImportJobOwner(ctx context.Context, query oauthQueryer, actor auth.Principal, ownerID string) error {
	if actor.ID == ownerID {
		return nil
	}
	if m.service == nil {
		return apierr.New(503, "import authorization unavailable")
	}
	current, err := m.service.currentAuthority(ctx, query, actor)
	if err != nil {
		if errors.Is(err, auth.ErrUnavailable) {
			return apierr.New(503, "import authorization unavailable")
		}
		return apierr.New(403, "import credential is no longer authorized")
	}
	if !current.Admin() {
		return apierr.New(403, "only the import owner or a current administrator may change it")
	}
	return nil
}
