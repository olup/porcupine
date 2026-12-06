package porcupine

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3LocalBackupsFailClosed(t *testing.T) {
	t.Parallel()
	c := validLakeS3Config()
	lake := lakeapi.DuckLakeConfig{Directory: filepath.Join(t.TempDir(), "lake"), S3: &c}
	if _, err := prepareNativeBackup(&lakeapi.NativeBackupConfig{Directory: t.TempDir()}, "queue.db", localControlPath("queue.db"), &lake); err == nil {
		t.Fatal("local-only backups accepted remote data")
	}
}

func TestDuckLakeS3SecretBindErrorsCannotDiscloseCredentials(t *testing.T) {
	t.Parallel()
	reached := false
	name := "s3-secret-error-" + eventapi.NewID()
	sql.Register(name, secretErrorDriver{reached: &reached})
	database, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	c := validLakeS3Config()
	c.RequestTimeoutSeconds = 5
	objects := lakeapi.DuckLakeObjectStore{Config: c, Namespace: "tests/source/"}
	_, err = objects.Configure(context.Background(), database, "project")
	if err == nil || !reached {
		t.Fatal("fixture did not exercise the native secret bind failure")
	}
	for _, secret := range []string{c.AccessKeyID, c.SecretAccessKey, "CREATE SECRET"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatal("native bind error disclosed the secret statement")
		}
	}
}

func TestDuckLakeS3SettingsReachAllConnections(t *testing.T) {
	t.Parallel()
	database, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	database.SetMaxOpenConns(3)
	first, err := database.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := database.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	c := validLakeS3Config()
	c.Endpoint = "https://storage.example"
	c.RequestTimeoutSeconds = 5
	for _, candidate := range []string{"/etc/ssl/certs/ca-certificates.crt", "/etc/ssl/cert.pem"} {
		if _, err := os.Stat(candidate); err == nil {
			c.CACertFile = candidate
			break
		}
	}
	objects := lakeapi.DuckLakeObjectStore{Config: c, Namespace: "tests/source/"}
	if _, err := objects.Configure(context.Background(), database, "project"); err != nil {
		t.Fatal(err)
	}
	expected, err := os.Stat(c.CACertFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, connection := range []*sql.Conn{first, second} {
		var verifiesTLS bool
		if err := connection.QueryRowContext(context.Background(), "SELECT current_setting('enable_server_cert_verification')").Scan(&verifiesTLS); err != nil || !verifiesTLS {
			t.Fatal("pooled connection disabled TLS certificate verification", err)
		}
		var actualPath string
		if err := connection.QueryRowContext(context.Background(), "SELECT current_setting('ca_cert_file')").Scan(&actualPath); err != nil {
			t.Fatal(err)
		}
		actual, err := os.Stat(actualPath)
		if err != nil || !os.SameFile(actual, expected) {
			t.Fatal("pooled connection did not receive the configured TLS trust bundle", err)
		}
		for setting, wanted := range map[string]uint64{"http_timeout": 5, "http_retries": 0} {
			var actual uint64
			if err := connection.QueryRowContext(context.Background(), "SELECT current_setting(?)", setting).Scan(&actual); err != nil || actual != wanted {
				t.Fatalf("pooled connection %s=%d, wanted %d: %v", setting, actual, wanted, err)
			}
		}
	}
}
