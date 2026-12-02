package porcupine

import (
	"context"
	"testing"

	"github.com/olup/porcupine/internal/acceptance"
)

func TestHostedCaptureProjectPolicy(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	activeProject, activeKey := project(t, s)
	suspendedTenant := tenantTestCreate(t, s, "Suspended")
	suspendedProject, suspendedKey := tenantJourneyProject(t, s, suspendedTenant)
	request(t, s, "PATCH", "/api/v1/tenants/"+suspendedTenant, adminToken, `{"ingestion_allowed":false}`, 200)
	s.deletionCancel()
	<-s.deletionDone
	s.stopUsage()
	b := newTestBuffer(t, testBufferConfig(), func(context.Context, acceptance.FlushBatch) error { return nil })
	s.hosted = &hostedRuntime{buffer: b, flusher: &hostedLiveFlusher{policy: hostedIngestionPolicy{db: s.control}}}
	s.acceptance = b
	t.Cleanup(func() { s.hosted = nil })

	const event = `{"type":"track","message_id":"policy-check","name":"page","actor_id":"visitor"}`
	ack := nativeRequest(t, s, activeKey, event, 200)
	if ack["durability"] != "buffered" || ack["received"] != float64(1) {
		t.Fatalf("unexpected capture acknowledgment: %v", ack)
	}
	if denied := nativeRequest(t, s, suspendedKey, event, 429); denied["code"] != "ingestion_suspended" {
		t.Fatalf("unexpected capture denial: %v", denied)
	}

	exec := func(statement, id string) {
		t.Helper()
		if _, err := s.control.ExecContext(t.Context(), statement, id); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE projects SET ingestion_mode='server_only' WHERE id=$1`, suspendedProject)
	nativeRequest(t, s, suspendedKey, event, 401)

	// Retain the credential and project rows so capture must honor each tombstone.
	exec(`INSERT INTO project_deletions(project_id,completed) VALUES($1,0)`, activeProject)
	nativeRequest(t, s, activeKey, event, 404)
	nativeRequest(t, s, suspendedKey, event, 401)
	exec(`INSERT INTO tenant_deletions(tenant_id,state,started_at,updated_at) VALUES($1,'deleting','now','now')`, suspendedTenant)
	nativeRequest(t, s, suspendedKey, event, 404)
	if state := b.Snapshot(); state.Events != 1 {
		t.Fatalf("denied capture reached the buffer: %+v", state)
	}
}
