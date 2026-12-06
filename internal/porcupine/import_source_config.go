package porcupine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
)

// ImportSourceLimits reserves uploaded source capacity independently of the
// event queue. Zero fields select the documented defaults.
type ImportSourceLimits = importSourceLimits

type ImportSourceConfig struct {
	Store      string
	Directory  string
	S3         *importsource.S3Config
	Limits     ImportSourceLimits
	WindowRows int // Hosted only; zero selects the default.
}

func (s *Service) initializeImportSource(ctx context.Context, c Config) error {
	if s.imports == nil {
		return errors.New("import manager unavailable")
	}
	config := ImportSourceConfig{}
	if c.ImportSource != nil {
		config = *c.ImportSource
	}
	for _, limit := range []int64{config.Limits.GlobalEncodedBytes, config.Limits.GlobalDecodedBytes, config.Limits.TenantEncodedBytes, config.Limits.TenantDecodedBytes, config.Limits.ProjectEncodedBytes, config.Limits.ProjectDecodedBytes, config.Limits.ActiveJobs, int64(config.Limits.Retention)} {
		if limit < 0 {
			return errors.New("import source limits must not be negative")
		}
	}
	if err := importer.ValidateBatchPolicy(importer.HostedWindowPolicy(config.WindowRows)); err != nil {
		return err
	}
	if config.Store == "" {
		if c.Profile == ProfileHosted || config.S3 != nil {
			config.Store = "s3"
		} else {
			config.Store = "local"
		}
	}
	if c.Profile == ProfileHosted && config.Store != "s3" {
		return errors.New("hosted imports require shared S3 source storage")
	}
	m := s.imports
	m.service = s
	m.sourceLimits = config.Limits.withDefaults()
	m.windowRows = config.WindowRows
	m.wakeWork = make(chan struct{}, 1)
	switch config.Store {
	case "local":
		if config.S3 != nil {
			return errors.New("local import source storage cannot configure S3")
		}
		if config.Directory == "" {
			if c.DBPath == ":memory:" {
				return nil
			} // No durable source admission without an explicit store.
			if c.DBPath == "" {
				return errors.New("import source storage requires a durable directory")
			}
			config.Directory = filepath.Join(filepath.Dir(c.DBPath), "import-sources")
		}
		store, err := importsource.NewLocal(config.Directory)
		if err != nil {
			return err
		}
		m.sourceStore = store
	case "s3":
		if config.Directory != "" {
			return errors.New("S3 import source storage cannot configure a local directory")
		}
		if config.S3 == nil {
			if c.DuckLake == nil || c.DuckLake.S3 == nil {
				return errors.New("import source S3 configuration required")
			}
			base := c.DuckLake.S3
			config.S3 = &importsource.S3Config{Region: base.Region, Bucket: base.Bucket, Prefix: strings.TrimSuffix(base.Prefix, "/") + "/import-sources", Endpoint: base.Endpoint, AccessKeyID: base.AccessKeyID, SecretAccessKey: base.SecretAccessKey, SessionToken: base.SessionToken, CACertFile: base.CACertFile, UsePathStyle: base.UsePathStyle}
		}
		store, err := importsource.NewS3(ctx, *config.S3)
		if err != nil {
			return err
		}
		m.sourceStore = store
	default:
		return errors.New("unknown import source storage")
	}
	return nil
}

func (m *importManager) validateImportSourceBindings(ctx context.Context) error {
	if m.sourceStore == nil {
		return nil
	}
	rows, err := m.db.QueryContext(ctx, `SELECT project_id,job_id,source_generation FROM import_source_cleanup WHERE state<>'purged' AND store_id<>$1`, m.sourceStore.ID())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var scope importsource.Scope
		if err := rows.Scan(&scope.ProjectID, &scope.JobID, &scope.Generation); err != nil {
			return err
		}
		held, err := m.importSourceHeld(ctx, scope)
		if err != nil {
			return err
		}
		if !held {
			return errImportSourceStoreChanged
		}
	}
	return rows.Err()
}
