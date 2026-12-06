package main

import (
	"testing"
	"time"
)

func TestNativeBackupConfiguration(t *testing.T) {
	for _, name := range []string{"PORCUPINE_BACKUP_DIR", "PORCUPINE_BACKUP_INTERVAL", "PORCUPINE_BACKUP_TIMEOUT", "PORCUPINE_BACKUP_RETAIN"} {
		t.Setenv(name, "")
	}
	config, err := (settings{}).nativeBackupConfiguration()
	if err != nil || config != nil {
		t.Fatal("native backup must be opt-in")
	}
	t.Setenv("PORCUPINE_BACKUP_INTERVAL", "24h")
	if _, err := (settings{}).nativeBackupConfiguration(); err == nil {
		t.Fatal("ignored partial backup configuration")
	}
	t.Setenv("PORCUPINE_BACKUP_DIR", t.TempDir())
	t.Setenv("PORCUPINE_BACKUP_TIMEOUT", "2m")
	t.Setenv("PORCUPINE_BACKUP_RETAIN", "3")
	config, err = (settings{}).nativeBackupConfiguration()
	if err != nil || config.Interval != 24*time.Hour || config.Timeout != 2*time.Minute || config.Retain != 3 {
		t.Fatal("native backup policy not parsed", err)
	}
	for _, field := range []struct{ name, value string }{{"PORCUPINE_BACKUP_INTERVAL", "0s"}, {"PORCUPINE_BACKUP_TIMEOUT", "2h"}, {"PORCUPINE_BACKUP_RETAIN", "0"}, {"PORCUPINE_BACKUP_RETAIN", "1001"}} {
		t.Run(field.name+field.value, func(t *testing.T) {
			t.Setenv(field.name, field.value)
			if _, err := (settings{}).nativeBackupConfiguration(); err == nil {
				t.Fatal("invalid backup configuration accepted")
			}
		})
	}
}

func TestNativeBackupS3Configuration(t *testing.T) {
	for _, suffix := range lakeS3Environment {
		t.Setenv("PORCUPINE_BACKUP_S3_"+suffix, "")
	}
	t.Setenv("PORCUPINE_BACKUP_DIR", "")
	t.Setenv("PORCUPINE_BACKUP_S3_BUCKET", "backup-test")
	if _, err := (settings{}).nativeBackupConfiguration(); err == nil || err.Error() != "backup S3 requires PORCUPINE_BACKUP_S3_BUCKET, PREFIX and REGION" {
		t.Fatal("partial S3 destination accepted", err)
	}
	t.Setenv("PORCUPINE_BACKUP_S3_PREFIX", "backups")
	t.Setenv("PORCUPINE_BACKUP_S3_REGION", "us-east-1")
	t.Setenv("PORCUPINE_BACKUP_S3_PATH_STYLE", "true")
	t.Setenv("PORCUPINE_BACKUP_S3_SESSION_TOKEN", "private-token")
	config, err := (settings{}).nativeBackupConfiguration()
	if err != nil || config == nil || config.S3 == nil || !config.S3.UsePathStyle || config.S3.SessionToken != "private-token" || config.S3.RequestTimeoutSeconds != 0 {
		t.Fatal("S3 backup configuration not parsed", err)
	}
	t.Setenv("PORCUPINE_BACKUP_DIR", t.TempDir())
	if _, err := (settings{}).nativeBackupConfiguration(); err == nil {
		t.Fatal("ambiguous destination accepted")
	}
	t.Setenv("PORCUPINE_BACKUP_DIR", "")
	t.Setenv("PORCUPINE_BACKUP_S3_PATH_STYLE", "typo")
	t.Setenv("PORCUPINE_BACKUP_S3_REQUEST_TIMEOUT_SECONDS", "31")
	if _, err := (settings{}).nativeBackupConfiguration(); err == nil || err.Error() != "invalid PORCUPINE_BACKUP_S3_PATH_STYLE" {
		t.Fatal("invalid S3 boolean accepted", err)
	}
	t.Setenv("PORCUPINE_BACKUP_S3_PATH_STYLE", "false")
	if _, err := (settings{}).nativeBackupConfiguration(); err == nil || err.Error() != "invalid PORCUPINE_BACKUP_S3_REQUEST_TIMEOUT_SECONDS" {
		t.Fatal("invalid S3 timeout accepted", err)
	}
	t.Setenv("PORCUPINE_BACKUP_S3_REQUEST_TIMEOUT_SECONDS", "1")
	config, err = (settings{}).nativeBackupConfiguration()
	if err != nil || config == nil || config.S3 == nil || config.S3.UsePathStyle || config.S3.RequestTimeoutSeconds != 1 {
		t.Fatal("S3 backup lower timeout bound changed", err)
	}
}
