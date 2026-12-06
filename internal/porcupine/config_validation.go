package porcupine

import (
	"errors"
	"net/url"
	"strings"

	"github.com/olup/porcupine/internal/auth"
	controlapi "github.com/olup/porcupine/internal/control"
	"github.com/olup/porcupine/internal/exportstore"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
	"github.com/olup/porcupine/internal/query"
	"github.com/olup/porcupine/internal/usage"
)

// ValidateConfig checks operator settings without opening a database, contacting
// an identity provider, or starting workers. File credentials are read by the caller.
func ValidateConfig(c Config) error {
	return validateConfig(&c)
}

// validateConfig resolves local database paths for startup as it checks them.
func validateConfig(c *Config) error {
	if err := c.validateRoles(); err != nil {
		return err
	}
	if c.Auth != nil {
		if c.Auth.Mode != "builtin" && c.Auth.Mode != "external" {
			return errors.New("auth.mode must be builtin or external")
		}
		if c.Auth.Mode == "external" {
			if c.OAuth != nil || c.BootstrapToken != "" {
				return errors.New("external auth cannot configure builtin OAuth, email, OIDC or a bootstrap token")
			}
			if _, err := auth.NormalizeIssuer(c.Auth.PublicURL, false); err != nil {
				return err
			}
			if _, err := auth.NormalizeExternalConfig(c.Auth.External); err != nil {
				return err
			}
		} else if c.Auth.PublicURL != "" || c.Auth.External.Issuer != "" {
			return errors.New("external settings require auth.mode external")
		}
	}
	if c.Profile == ProfileHosted && !c.Roles.Has(RoleCapture) && c.AcceptanceMode == "" {
		c.AcceptanceMode = AcceptanceModeBuffered
	}
	if err := validateDeploymentProfile(*c); err != nil {
		return err
	}
	if _, err := usage.Normalize(c.Usage); err != nil {
		return err
	}
	if _, err := query.Normalize(c.InteractiveQueries); err != nil {
		return err
	}
	if _, err := query.NormalizeHostedResults(c.HostedQueryResults, c.Profile == ProfileHosted); err != nil {
		return err
	}
	if c.QueueMaxBytes < 0 {
		return errors.New("queue byte limit must be nonnegative")
	}
	if c.QueueProjectMaxEvents < 0 || c.QueueProjectMaxBytes < 0 {
		return errors.New("project queue limits must be nonnegative")
	}
	if c.Shared == nil {
		if c.DBPath == "" {
			c.DBPath = "./data/porcupine.db"
		}
		if c.ControlDBPath == "" {
			c.ControlDBPath = localControlPath(c.DBPath)
		}
		if err := controlapi.ValidateLocalDatabasePaths(c.DBPath, c.ControlDBPath); err != nil {
			return err
		}
	}
	if c.DuckLake != nil {
		cleanup := *c.DuckLake
		cleanup.Hosted = c.Profile == ProfileHosted
		if err := lakeapi.ValidateSharedNativeSettings(&cleanup); err != nil {
			return err
		}
		if err := lakeapi.NormalizeDuckLakeCleanup(&cleanup); err != nil {
			return err
		}
		if cleanup.MaintenanceInterval < 0 {
			return errors.New("DuckLake maintenance interval must be nonnegative")
		}
		if _, err := lakeapi.NormalizeDuckLakeS3(cleanup.S3); err != nil {
			return err
		}
	}
	if _, err := parseTrustedProxies(c.TrustedProxies); err != nil {
		return err
	}
	if _, err := parseAllowedOrigins(c.AllowedOrigins); err != nil {
		return err
	}
	if c.OAuth != nil {
		if err := ValidateOAuthConfig(*c.OAuth); err != nil {
			return err
		}
	}
	if _, err := output.NewSQLitePipelines(output.PipelineDependencies{}, c.Pipelines); err != nil {
		return err
	}
	if c.Exports != nil {
		if c.DuckLake == nil {
			return errors.New("exports require an analytical store")
		}
		if _, err := output.NormalizeExportConfig(*c.Exports); err != nil {
			return err
		}
		if err := exportstore.ValidateConfig(c.Exports.S3); err != nil {
			return err
		}
	}
	if c.NativeBackup != nil {
		if _, err := normalizeNativeBackupConfig(c.NativeBackup, c.DBPath, c.ControlDBPath, c.DuckLake); err != nil {
			return err
		}
	}
	return nil
}

func parseAllowedOrigins(values []string) (map[string]bool, error) {
	origins := map[string]bool{}
	for _, origin := range values {
		origin = strings.TrimSpace(origin)
		if !validIngestionOrigin(origin) {
			return nil, errors.New("allowed origins must be exact http(s) origins without paths or wildcards")
		}
		origins[origin] = true
	}
	return origins, nil
}

func validIngestionOrigin(origin string) bool {
	u, err := url.Parse(origin)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && !strings.Contains(origin, "*") && u.User == nil && u.Path == "" && u.RawQuery == "" && u.Fragment == ""
}
