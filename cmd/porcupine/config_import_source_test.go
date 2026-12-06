package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestImportSourceConfiguration(t *testing.T) {
	t.Parallel()
	settings := settings{"PORCUPINE_IMPORT_SOURCE_STORE": "s3", "PORCUPINE_IMPORT_SOURCE_S3_BUCKET": "imports", "PORCUPINE_IMPORT_SOURCE_S3_PREFIX": "private/source", "PORCUPINE_IMPORT_SOURCE_S3_REGION": "eu-west-3", "PORCUPINE_IMPORT_SOURCE_S3_PATH_STYLE": "true", "PORCUPINE_IMPORT_SOURCE_GLOBAL_ENCODED_BYTES": "274877906944", "PORCUPINE_IMPORT_SOURCE_ACTIVE_JOBS": "8", "PORCUPINE_IMPORT_SOURCE_RETENTION": "168h", "PORCUPINE_IMPORT_SOURCE_WINDOW_ROWS": "5000000"}
	c, err := settings.importSourceConfiguration()
	if err != nil {
		t.Fatal(err)
	}
	if c.Store != "s3" || c.S3.Bucket != "imports" || !c.S3.UsePathStyle || c.Limits.GlobalEncodedBytes != 256<<30 || c.Limits.ActiveJobs != 8 || c.Limits.Retention != 7*24*time.Hour || c.WindowRows != 5_000_000 {
		t.Fatalf("wrong source settings: %+v", c)
	}
}
func TestImportSourceConfigurationRejectsInvalidLimits(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"GLOBAL_ENCODED_BYTES", "GLOBAL_DECODED_BYTES", "TENANT_ENCODED_BYTES", "TENANT_DECODED_BYTES", "PROJECT_ENCODED_BYTES", "PROJECT_DECODED_BYTES", "ACTIVE_JOBS", "RETENTION", "WINDOW_ROWS"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			key := "PORCUPINE_IMPORT_SOURCE_" + name
			if _, err := (settings{key: "-1"}).importSourceConfiguration(); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatal("invalid source limit accepted", err)
			}
		})
	}
}
func TestImportSourceFileConfigurationMapsAndRedactsSecrets(t *testing.T) {
	t.Parallel()
	var config FileConfig
	if err := json.Unmarshal([]byte(`{"import_source":{"store":"s3","active_jobs":9,"window_rows":2000000,"s3":{"bucket":"imports","prefix":"archive","region":"eu-west-3","secret_access_key":"private-value"}}}`), &config); err != nil {
		t.Fatal(err)
	}
	settings := fileSettings(config)
	if settings["PORCUPINE_IMPORT_SOURCE_S3_BUCKET"] != "imports" || settings["PORCUPINE_IMPORT_SOURCE_ACTIVE_JOBS"] != "9" || settings["PORCUPINE_IMPORT_SOURCE_WINDOW_ROWS"] != "2000000" {
		t.Fatalf("file keys not mapped: %v", settings.redacted())
	}
	if settings.redacted()["PORCUPINE_IMPORT_SOURCE_S3_SECRET_ACCESS_KEY"] != "[redacted]" {
		t.Fatal("source secret was not redacted")
	}
	if config.ImportSource.Store != "s3" || *config.ImportSource.ActiveJobs != 9 || config.ImportSource.S3.SecretAccessKey != "private-value" {
		t.Fatal("JSON source config missing")
	}
}
