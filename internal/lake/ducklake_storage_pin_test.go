package lake

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func storagePinTestConfig() DuckLakeS3Config {
	return DuckLakeS3Config{Bucket: "analytics-tests", Prefix: "porcupine/isolated", Region: "eu-west-3", Endpoint: "http://127.0.0.1:9000", UsePathStyle: true, AccessKeyID: "fixture-access-private", SecretAccessKey: "fixture-secret-private"}
}

func openStoragePinRegistry(t *testing.T, path string) *sql.DB {
	t.Helper()
	db := openSQLiteRegistryTestDB(t, path)
	if err := migrateSQLiteNativeRegistry(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestDuckLakeS3StoragePinAndCredentialRotation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	database := openStoragePinRegistry(t, filepath.Join(root, "registry.db"))
	original := storagePinTestConfig()
	if err := pinDuckLakeStorage(ctx, database, root, &original); err != nil {
		t.Fatal(err)
	}
	rotated := original
	rotated.AccessKeyID = "new-access"
	rotated.SecretAccessKey = "new-secret"
	rotated.UsePathStyle = false
	rotated.Region = "us-east-1"
	rotated.RequestTimeoutSeconds = 1
	if err := pinDuckLakeStorage(ctx, database, root, &rotated); err != nil {
		t.Fatal("credential rotation changed storage identity", err)
	}
	for _, modified := range []*DuckLakeS3Config{nil, func() *DuckLakeS3Config { c := original; c.Prefix = "other"; return &c }(), func() *DuckLakeS3Config { c := original; c.Bucket = "other-bucket"; return &c }(), func() *DuckLakeS3Config { c := original; c.Endpoint = "https://other.example"; return &c }()} {
		if err := pinDuckLakeStorage(ctx, database, root, modified); err == nil {
			t.Fatal("archive silently changed object namespace")
		}
	}
	local := openStoragePinRegistry(t, filepath.Join(root, "local.db"))
	if _, err := local.Exec("INSERT INTO catalogs(project_id,id,ready) VALUES('existing','00000000-0000-4000-8000-000000000001',1)"); err != nil {
		t.Fatal(err)
	}
	if err := pinDuckLakeStorage(ctx, local, root, &original); err == nil {
		t.Fatal("legacy local archive silently switched to S3")
	}
}

func TestDuckLakeS3StoragePinPreservesAWSPartition(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	database := openStoragePinRegistry(t, filepath.Join(root, "aws-registry.db"))
	original := storagePinTestConfig()
	original.Endpoint = ""
	if err := pinDuckLakeStorage(ctx, database, root, &original); err != nil {
		t.Fatal(err)
	}
	changed := original
	changed.Region = "us-east-1"
	if err := pinDuckLakeStorage(ctx, database, root, &changed); err != nil {
		t.Fatal("same-partition signing-region correction rejected", err)
	}
	for _, region := range []string{"cn-north-1", "us-gov-west-1"} {
		changed.Region = region
		if err := pinDuckLakeStorage(ctx, database, root, &changed); err == nil {
			t.Fatal("AWS partition switch changed the object namespace", region)
		}
	}
}
