package main

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	"github.com/olup/porcupine/internal/porcupine"
)

type ImportSourceFileConfig struct {
	Store               string                   `json:"store,omitempty" env:"PORCUPINE_IMPORT_SOURCE_STORE"`
	Directory           string                   `json:"directory,omitempty" env:"PORCUPINE_IMPORT_SOURCE_DIR"`
	S3                  ImportSourceS3FileConfig `json:"s3" envprefix:"PORCUPINE_IMPORT_SOURCE_S3_"`
	GlobalEncodedBytes  *int64                   `json:"global_encoded_bytes,omitempty" env:"PORCUPINE_IMPORT_SOURCE_GLOBAL_ENCODED_BYTES"`
	GlobalDecodedBytes  *int64                   `json:"global_decoded_bytes,omitempty" env:"PORCUPINE_IMPORT_SOURCE_GLOBAL_DECODED_BYTES"`
	TenantEncodedBytes  *int64                   `json:"tenant_encoded_bytes,omitempty" env:"PORCUPINE_IMPORT_SOURCE_TENANT_ENCODED_BYTES"`
	TenantDecodedBytes  *int64                   `json:"tenant_decoded_bytes,omitempty" env:"PORCUPINE_IMPORT_SOURCE_TENANT_DECODED_BYTES"`
	ProjectEncodedBytes *int64                   `json:"project_encoded_bytes,omitempty" env:"PORCUPINE_IMPORT_SOURCE_PROJECT_ENCODED_BYTES"`
	ProjectDecodedBytes *int64                   `json:"project_decoded_bytes,omitempty" env:"PORCUPINE_IMPORT_SOURCE_PROJECT_DECODED_BYTES"`
	ActiveJobs          *int64                   `json:"active_jobs,omitempty" env:"PORCUPINE_IMPORT_SOURCE_ACTIVE_JOBS"`
	WindowRows          *int64                   `json:"window_rows,omitempty" env:"PORCUPINE_IMPORT_SOURCE_WINDOW_ROWS"`
	Retention           string                   `json:"retention,omitempty" env:"PORCUPINE_IMPORT_SOURCE_RETENTION"`
}

// Deliberately omit the analytical timeout knob: source stores have their own
// bounded streaming request deadline and are not analytical catalog clients.
type ImportSourceS3FileConfig struct {
	Bucket          string `json:"bucket,omitempty" suffix:"BUCKET"`
	Prefix          string `json:"prefix,omitempty" suffix:"PREFIX"`
	Region          string `json:"region,omitempty" suffix:"REGION"`
	Endpoint        string `json:"endpoint,omitempty" suffix:"ENDPOINT"`
	AccessKeyID     string `json:"access_key_id,omitempty" suffix:"ACCESS_KEY_ID" secret:"true"`
	SecretAccessKey string `json:"secret_access_key,omitempty" suffix:"SECRET_ACCESS_KEY" secret:"true"`
	SessionToken    string `json:"session_token,omitempty" suffix:"SESSION_TOKEN" secret:"true"`
	PathStyle       *bool  `json:"path_style,omitempty" suffix:"PATH_STYLE"`
	CACertFile      string `json:"ca_cert_file,omitempty" suffix:"CA_CERT_FILE"`
}

func (s settings) importSourceConfiguration() (*porcupine.ImportSourceConfig, error) {
	c := &porcupine.ImportSourceConfig{Store: s.get("PORCUPINE_IMPORT_SOURCE_STORE"), Directory: s.get("PORCUPINE_IMPORT_SOURCE_DIR")}
	if c.Store != "" && c.Store != "local" && c.Store != "s3" {
		return nil, errors.New("PORCUPINE_IMPORT_SOURCE_STORE must be local or s3")
	}
	if s.get("PORCUPINE_PROFILE") == string(porcupine.ProfileHosted) && c.Store == "local" {
		return nil, errors.New("hosted imports require S3 source storage")
	}
	for _, field := range []struct {
		name  string
		value *int64
	}{
		{"GLOBAL_ENCODED_BYTES", &c.Limits.GlobalEncodedBytes}, {"GLOBAL_DECODED_BYTES", &c.Limits.GlobalDecodedBytes},
		{"TENANT_ENCODED_BYTES", &c.Limits.TenantEncodedBytes}, {"TENANT_DECODED_BYTES", &c.Limits.TenantDecodedBytes},
		{"PROJECT_ENCODED_BYTES", &c.Limits.ProjectEncodedBytes}, {"PROJECT_DECODED_BYTES", &c.Limits.ProjectDecodedBytes}, {"ACTIVE_JOBS", &c.Limits.ActiveJobs},
	} {
		name := "PORCUPINE_IMPORT_SOURCE_" + field.name
		if raw := s.get(name); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("%s must be a positive integer", name)
			}
			*field.value = n
		}
	}
	if raw := s.get("PORCUPINE_IMPORT_SOURCE_WINDOW_ROWS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < importer.MinWindowRows || n > importer.MaxWindowRows {
			return nil, fmt.Errorf("PORCUPINE_IMPORT_SOURCE_WINDOW_ROWS must be between %d and %d", importer.MinWindowRows, importer.MaxWindowRows)
		}
		c.WindowRows = n
	}
	if raw := s.get("PORCUPINE_IMPORT_SOURCE_RETENTION"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return nil, errors.New("PORCUPINE_IMPORT_SOURCE_RETENTION must be a positive duration")
		}
		c.Limits.Retention = d
	}
	configured := false
	for _, suffix := range []string{"BUCKET", "PREFIX", "REGION", "ENDPOINT", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "SESSION_TOKEN", "PATH_STYLE", "CA_CERT_FILE"} {
		configured = configured || s.get("PORCUPINE_IMPORT_SOURCE_S3_"+suffix) != ""
	}
	if configured {
		if c.Store == "local" || c.Directory != "" {
			return nil, errors.New("S3 import source configuration cannot be combined with local storage")
		}
		c.S3 = &importsource.S3Config{Bucket: s.get("PORCUPINE_IMPORT_SOURCE_S3_BUCKET"), Prefix: s.get("PORCUPINE_IMPORT_SOURCE_S3_PREFIX"), Region: s.get("PORCUPINE_IMPORT_SOURCE_S3_REGION"), Endpoint: s.get("PORCUPINE_IMPORT_SOURCE_S3_ENDPOINT"), AccessKeyID: s.get("PORCUPINE_IMPORT_SOURCE_S3_ACCESS_KEY_ID"), SecretAccessKey: s.get("PORCUPINE_IMPORT_SOURCE_S3_SECRET_ACCESS_KEY"), SessionToken: s.get("PORCUPINE_IMPORT_SOURCE_S3_SESSION_TOKEN"), CACertFile: s.get("PORCUPINE_IMPORT_SOURCE_S3_CA_CERT_FILE")}
		if c.S3.Bucket == "" || c.S3.Prefix == "" || c.S3.Region == "" {
			return nil, errors.New("import source S3 requires PORCUPINE_IMPORT_SOURCE_S3_BUCKET, PREFIX and REGION")
		}
		if raw := s.get("PORCUPINE_IMPORT_SOURCE_S3_PATH_STYLE"); raw != "" {
			value, err := strconv.ParseBool(raw)
			if err != nil {
				return nil, errors.New("invalid PORCUPINE_IMPORT_SOURCE_S3_PATH_STYLE")
			}
			c.S3.UsePathStyle = value
		}
	}
	if c.Store == "s3" && c.Directory != "" {
		return nil, errors.New("S3 import source storage cannot configure a local directory")
	}
	return c, nil
}
