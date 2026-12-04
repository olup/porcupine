package porcupine

import (
	"context"
	"testing"
	"time"
)

func importTestWait(t *testing.T, s *Service, project, token string, job ImportJob) ImportJob {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		job = importTestJob(t, importTestRequest(t, s, "GET", importTestBase(project, job.ID), token, nil, nil, 200))
		if job.Processing.Complete {
			return job
		}
		if job.State == "failed" || job.State == "cancelled" || job.State == "expired" {
			t.Fatalf("import stopped before classification: state=%s reason=%s", job.State, job.WaitReason)
		}
		if ctx.Err() != nil {
			t.Fatalf("import classification timed out: state=%s reason=%s", job.State, job.WaitReason)
		}
		more, err := s.imports.runImportQuantum(ctx, project)
		if err != nil {
			t.Fatalf("import quantum failed: %v", err)
		}
		if !more {
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
}
