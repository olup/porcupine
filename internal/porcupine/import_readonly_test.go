package porcupine

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
)

func TestImportStatusReadsDoNotCreateJournalAnchorsOrWaitForRunner(t *testing.T) {
	t.Parallel()
	s := service(t, 10)
	project, _ := project(t, s)
	manifest, _ := importTestSource(t, "native", "empty.jsonl", "events", nil)
	job := importTestCreate(t, s, project, adminToken, "read-only", manifest)
	readerID, reader := key(t, s, []string{"imports:write", "events:write"}, []string{project})
	anchors := func() int {
		t.Helper()
		var count int
		if err := s.db.QueryRow(`SELECT count(*) FROM access_keys WHERE id=?`, readerID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	if anchors() != 0 {
		t.Fatal("fresh read credential already has a journal anchor")
	}
	if err := s.imports.quantum.Lock(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.imports.quantum.Unlock()
	for _, path := range []string{
		"/api/v1/projects/" + project + "/imports",
		importTestBase(project, job.ID),
		importTestBase(project, job.ID) + "/files/" + job.Files[0].ID + "/blocks",
	} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		r := httptest.NewRequest("GET", path, nil).WithContext(ctx)
		r.Header.Set("Authorization", "Bearer "+reader)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		cancel()
		if w.Code != 200 {
			t.Fatalf("read waited for runner or failed: %s: %d %s", path, w.Code, w.Body.String())
		}
		if anchors() != 0 {
			t.Fatalf("read created durable journal authority anchor: %s", path)
		}
	}
	importTestCreate(t, s, project, reader, "anchored-creation", manifest)
	if anchors() != 1 {
		t.Fatal("job creation failed to retain its required ownership anchor")
	}
}
