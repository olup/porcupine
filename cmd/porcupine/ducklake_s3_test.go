package main

import (
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3Environment(t *testing.T) {
	for _, suffix := range lakeS3Environment {
		t.Setenv("PORCUPINE_DUCKLAKE_S3_"+suffix, "")
	}
	c, err := (settings{}).duckLakeS3Configuration()
	if err != nil || c != nil {
		t.Fatal("S3 must be opt-in")
	}
	t.Setenv("PORCUPINE_DUCKLAKE_S3_PATH_STYLE", "invalid")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_REQUEST_TIMEOUT_SECONDS", "0")
	if _, err := (settings{}).duckLakeS3Configuration(); err == nil || err.Error() != "analytical S3 requires PORCUPINE_DUCKLAKE_S3_BUCKET, PREFIX and REGION" {
		t.Fatal("partial analytical S3 configuration ignored", err)
	}
	t.Setenv("PORCUPINE_DUCKLAKE_S3_BUCKET", "analytics-tests")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_PREFIX", "test")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_REGION", "eu-west-3")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_ENDPOINT", "http://127.0.0.1:9000")
	if _, err := (settings{}).duckLakeS3Configuration(); err == nil || err.Error() != "invalid PORCUPINE_DUCKLAKE_S3_PATH_STYLE" {
		t.Fatal("S3 boolean must be validated before timeout", err)
	}
	t.Setenv("PORCUPINE_DUCKLAKE_S3_PATH_STYLE", "true")
	if _, err := (settings{}).duckLakeS3Configuration(); err == nil || err.Error() != "invalid PORCUPINE_DUCKLAKE_S3_REQUEST_TIMEOUT_SECONDS" {
		t.Fatal("invalid timeout accepted", err)
	}
	t.Setenv("PORCUPINE_DUCKLAKE_S3_REQUEST_TIMEOUT_SECONDS", "30")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_ACCESS_KEY_ID", "fixture-access")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_SECRET_ACCESS_KEY", "fixture-secret")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_SESSION_TOKEN", "fixture-token")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_CA_CERT_FILE", "fixture-ca.pem")
	c, err = (settings{}).duckLakeS3Configuration()
	want := lakeapi.DuckLakeS3Config{
		Bucket: "analytics-tests", Prefix: "test", Region: "eu-west-3", Endpoint: "http://127.0.0.1:9000",
		UsePathStyle: true, AccessKeyID: "fixture-access", SecretAccessKey: "fixture-secret",
		SessionToken: "fixture-token", CACertFile: "fixture-ca.pem", RequestTimeoutSeconds: 30,
	}
	if err != nil || c == nil || *c != want {
		t.Fatal("S3 environment not parsed", err)
	}
	t.Setenv("PORCUPINE_DUCKLAKE_S3_PATH_STYLE", "")
	t.Setenv("PORCUPINE_DUCKLAKE_S3_REQUEST_TIMEOUT_SECONDS", "")
	c, err = (settings{}).duckLakeS3Configuration()
	want.UsePathStyle = false
	want.RequestTimeoutSeconds = 0
	if err != nil || c == nil || *c != want {
		t.Fatal("S3 defaults changed", err)
	}
}

func TestAnalyticalObjectStorageHTTPResponseBudget(t *testing.T) {
	if analyticsHTTPWriteTimeout(nil) != 30*time.Second {
		t.Fatal("local response budget changed")
	}
	for _, pair := range []struct{ io, wanted int }{{0, 30}, {1, 30}, {5, 30}, {30, 45}} {
		lake := &lakeapi.DuckLakeConfig{S3: &lakeapi.DuckLakeS3Config{RequestTimeoutSeconds: pair.io}}
		if got := analyticsHTTPWriteTimeout(lake); got != time.Duration(pair.wanted)*time.Second {
			t.Fatalf("I/O timeout %d produced response budget %s", pair.io, got)
		}
	}
}
