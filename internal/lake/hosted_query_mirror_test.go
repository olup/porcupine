package lake

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHostedQueryMirrorByteBudgetAndPins(t *testing.T) {
	t.Parallel()
	m := &hostedQueryMirror{maxBytes: 12, entries: make(map[string]*hostedQueryMirrorEntry), period: time.Second}
	now := time.Now()
	dir := t.TempDir()
	newImage := func(project string, bytes int64) *hostedQueryMetadata {
		t.Helper()
		image := &hostedQueryMetadata{path: filepath.Join(dir, project+time.Now().Format(time.RFC3339Nano)), bytes: bytes}
		image.head.scope.Key.ProjectID = project
		if err := os.WriteFile(image.path, make([]byte, bytes), 0600); err != nil {
			t.Fatal(err)
		}
		return image
	}
	a, b := newImage("a", 4), newImage("b", 4)
	if !m.publishLocked(a, now) || !m.publishLocked(b, now) {
		t.Fatal("could not cache initial images")
	}
	pinned, release, err := m.get(t.Context(), "a", false)
	if err != nil || pinned != a {
		t.Fatalf("read a = %v, %v", pinned, err)
	}
	newA := newImage("a", 8)
	if !m.publishLocked(newA, now) {
		t.Fatal("could not admit a generation after evicting an idle project")
	}
	if _, err := os.Stat(b.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the idle project artifact survived LRU eviction: %v", err)
	}
	if _, err := os.Stat(a.path); err != nil {
		t.Fatalf("the pinned previous generation was removed: %v", err)
	}
	if _, used := m.usage(); used != 12 || m.sizes()["a"] != 8 {
		t.Fatalf("mirror total/active bytes = %d/%d", used, m.sizes()["a"])
	}
	blocked := newImage("a", 9)
	if m.publishLocked(blocked, now) || !m.isCurrent("a", newA) {
		t.Fatal("capacity pressure discarded the previous generation")
	}
	release()
	if _, err := os.Stat(a.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retired artifact survived last release: %v", err)
	}
	if !m.publishLocked(blocked, now) {
		t.Fatal("release did not free the retired generation's bytes")
	}
	if !m.publishLocked(newImage("b", 3), now) || !m.publishLocked(newImage("a", 8), now) || !m.publishLocked(newImage("c", 3), now) {
		t.Fatal("could not exercise LRU eviction after a refresh")
	}
	if _, kept := m.sizes()["a"]; kept {
		t.Fatal("refreshing the cold project kept it ahead of a more recent project")
	}
}

func TestHostedQueryMirrorDoesNotProbeAfterExpiration(t *testing.T) {
	t.Parallel()
	m := &hostedQueryMirror{
		maxBytes: 12, entries: make(map[string]*hostedQueryMirrorEntry),
		period: time.Second, timeout: time.Second,
	}
	image := &hostedQueryMetadata{bytes: 10, path: filepath.Join(t.TempDir(), "catalog")}
	image.head.scope.Key.ProjectID = "project"
	now := time.Now()
	if !m.publishLocked(image, now.Add(-3*time.Second)) {
		t.Fatal("could not seed mirror")
	}
	if _, _, err := m.get(t.Context(), "project", false); !errors.Is(err, errHostedQueryMirrorStale) {
		t.Fatalf("expired mirror read = %v", err)
	}
	if found, _ := m.peek("project"); found != nil {
		t.Fatal("warming pinned unverifiable metadata")
	}
}

func TestHostedQueryMirrorInvalidationDiscardsInflightGeneration(t *testing.T) {
	t.Parallel()
	m := &hostedQueryMirror{
		maxBytes: 12, entries: make(map[string]*hostedQueryMirrorEntry), jobs: make(map[string]*hostedQueryMirrorJob),
	}
	job := m.startJobLocked("project", nil, true)
	image := &hostedQueryMetadata{bytes: 10, path: filepath.Join(t.TempDir(), "catalog")}
	image.head.scope.Key.ProjectID = "project"
	if err := os.WriteFile(image.path, []byte("catalog"), 0600); err != nil {
		t.Fatal(err)
	}
	m.invalidate("project")
	m.finish(t.Context(), job, image, time.Now(), nil)
	if _, used := m.usage(); m.isCurrent("project", image) || used != 0 {
		t.Fatal("an invalidated in-flight load resurrected its catalog")
	}
	if _, err := os.Stat(image.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("discarded staging file survives: %v", err)
	}
	if !errors.Is(job.err, errHostedQueryMirrorStale) {
		t.Fatalf("invalidated lookup error = %v", job.err)
	}
}

func TestHostedQueryMirrorSealsReadOnlyArtifact(t *testing.T) {
	t.Parallel()
	for _, encrypted := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "encrypted"}[encrypted], func(t *testing.T) {
			t.Parallel()
			if encrypted {
				skipInShort(t)
			}
			ctx := t.Context()
			postgres, err := sql.Open("pgx", "")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = postgres.Close() })
			m, err := newHostedQueryMirror(postgres, "source", "fingerprint", encrypted, func(string) string { return "s3://bucket/project/" }, hostedQueryMirrorOptions{dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(m.close)
			metadata := &hostedQueryMetadata{}
			metadata.head.scope.CatalogID = "catalog"
			if err := m.build(ctx, metadata, nil, func(_ *sql.Conn, tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx, "CREATE TABLE query_metadata.example (n INT); INSERT INTO query_metadata.example VALUES (123)")
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(metadata.path + ".wal"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("sealed generation still has a WAL: %v", err)
			}
			reader, err := openDuckDB(ctx, "?threads=1", "httpfs")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reader.Close() })
			attach := "ATTACH " + LakeLiteral(metadata.path) + " AS mirror (READ_ONLY"
			if encrypted {
				if _, err := reader.ExecContext(ctx, "LOAD httpfs"); err != nil {
					t.Fatal(err)
				}
				wrong := attach + ", ENCRYPTION_KEY " + LakeLiteral("wrong-key") + ")"
				if _, err := reader.ExecContext(ctx, wrong); err == nil {
					t.Fatal("encrypted file accepted the wrong key")
				}
				attach += ", ENCRYPTION_KEY " + LakeLiteral(metadata.key)
			}
			if _, err := reader.ExecContext(ctx, attach+")"); err != nil {
				t.Fatal(err)
			}
			var n int
			if err := reader.QueryRowContext(ctx, "SELECT n FROM mirror.example").Scan(&n); err != nil || n != 123 {
				t.Fatalf("sealed artifact returned %d, %v", n, err)
			}
			if _, err := reader.ExecContext(ctx, "INSERT INTO mirror.example VALUES (999)"); err == nil {
				t.Fatal("read-only artifact accepted a write")
			}
		})
	}
}

func TestHostedQueryMirrorPathScope(t *testing.T) {
	t.Parallel()
	const base = "s3://bucket/native/project/"
	for _, test := range []struct {
		path                      string
		relative, directory, want bool
	}{
		{"data/one.parquet", true, false, true},
		{"", true, true, true},
		{"data/", true, true, true},
		{"../other/file.parquet", true, false, false},
		{"s3://bucket/native/project/data/one.parquet", false, false, true},
		{"s3://bucket/native/other/data/one.parquet", false, false, false},
		{"s3://bucket/native/project/../other/file.parquet", false, false, false},
	} {
		if got := validHostedQueryMirrorPath(base, test.path, test.relative, test.directory); got != test.want {
			t.Errorf("validHostedQueryMirrorPath(%q) = %t, want %t", test.path, got, test.want)
		}
	}
}

func TestHostedQueryMirrorBoundsPendingDeltasAcrossProjects(t *testing.T) {
	t.Parallel()
	m := &hostedQueryMirror{maxBytes: 12, entries: make(map[string]*hostedQueryMirrorEntry)}
	for _, project := range []string{"a", "b"} {
		image := &hostedQueryMetadata{bytes: 1}
		image.head.scope.Key.ProjectID = project
		if !m.publishLocked(image, time.Now()) {
			t.Fatal("could not cache initial catalog")
		}
	}
	queue := func(project string, files string) {
		entry := m.entries[project]
		m.applyLocked(hostedQueryDelta{
			scope: entry.metadata.head.scope,
			to:    directSnapshot{id: 1},
			files: files,
		})
	}
	queue("a", "12345678")
	queue("b", "12345678")
	if m.queuedBytes != 8 || len(m.entries["a"].deltas) != 1 {
		t.Fatalf("queued bytes = %d, want 8 on project a", m.queuedBytes)
	}
	if b := m.entries["b"]; !b.blocked || !b.needsPG || len(b.deltas) != 0 {
		t.Fatal("an overflowing project must wait for an authoritative refresh")
	}
	m.removeLocked(m.entries["a"])
	if m.queuedBytes != 0 {
		t.Fatalf("eviction retained %d pending bytes", m.queuedBytes)
	}
}
