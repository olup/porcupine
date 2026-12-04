package porcupine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
	"github.com/olup/porcupine/internal/query"
)

func assertHostedFlushPhaseCounts(t *testing.T, metrics *operationalMetrics, want map[string]int) {
	t.Helper()
	var out strings.Builder
	metrics.Write(&out, nil)
	const prefix = `porcupine_flush_phase_duration_seconds_count{`
	if got := strings.Count(out.String(), prefix); got != len(want) {
		t.Errorf("got %d flush phase series, want %d", got, len(want))
	}
	for phase, count := range want {
		requireMetric(t, out.String(), fmt.Sprintf(prefix+`profile="hosted",phase="%s"} %d`, phase, count))
	}
}

func TestHostedFlushRetryReason(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err  error
		want string
	}{
		{lakeapi.ErrProjectWriteBusy, "coordinator_busy"},
		{errors.Join(context.Canceled, lakeapi.ErrProjectWriteSessionLost), "write_session_lost"},
		{lakeapi.ErrAnalyticalS3Unavailable, "object_storage"},
		{errors.Join(acceptance.ErrFlushUploadTimeout, context.DeadlineExceeded), "upload_timeout"},
		{context.DeadlineExceeded, "timeout"},
		{errors.New("private storage error"), "other"},
	} {
		if got := hostedFlushRetryReason(fmt.Errorf("flush attempt: %w", tc.err)); got != tc.want {
			t.Errorf("retry reason for %v = %q, want %q", tc.err, got, tc.want)
		}
	}
}

func TestSharedHostedAdmissionGuardAndPermitMetrics(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	ctx := t.Context()
	registry := observability.NewRegistry("hosted")
	cache := &hostedCaptureCache{generation: 1, metrics: &operationalMetrics{Registry: registry}}
	first := query.New(a.queries.Limits(), time.Now, registry)
	first.Bind(a.control, "first-metrics", 0)
	second := query.New(b.queries.Limits(), time.Now, registry)
	second.Bind(b.control, "second-metrics", 0)

	shouldNotRead := func(context.Context) error {
		t.Error("query ran without a permit")
		return nil
	}
	lease := hostedCaptureLease{project: "a", generation: 1, deadline: time.Now().Add(hostedCaptureFreshness)}
	capture := context.WithValue(ctx, hostedCaptureLeaseKey{}, lease)
	admission, err := cache.lockAdmission(capture, "a")
	if err != nil {
		t.Fatal(err)
	}
	// The capture guard no longer holds a shared project row lock.
	bounded, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = second.Catalog(bounded, "a", func(context.Context) error { return nil })
	cancel()
	admission()
	if err != nil {
		t.Fatalf("capture blocked a query permit: %v", err)
	}

	expired, cancel := context.WithDeadline(capture, time.Now().Add(-time.Second))
	defer cancel()
	if _, err := cache.lockAdmission(expired, "a"); err == nil {
		t.Fatal("an expired capture request passed the guard")
	}
	if _, err := cache.lockAdmission(capture, "unknown-project"); err == nil {
		t.Fatal("a capture lease authorized an unrelated project")
	}

	// A genuine PostgreSQL lock still exercises the query timeout metrics.
	tx, err := b.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT t.id FROM tenants t JOIN projects p ON p.tenant_id=t.id WHERE p.id='a' FOR UPDATE OF t,p`); err != nil {
		t.Fatal(err)
	}
	bounded, cancel = context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = second.Catalog(bounded, "a", shouldNotRead)
	cancel()
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if queryStatus(err) != 429 {
		t.Fatalf("query permit waiting for a shared lock returned %v", err)
	}

	background, ok := first.TryBackground(ctx)
	if !ok {
		t.Fatal("could not occupy an idle worker slot")
	}
	defer background()
	_, err = first.Catalog(ctx, "a", func(ctx context.Context) error {
		if _, err := first.Catalog(ctx, "c", shouldNotRead); queryStatus(err) != 429 {
			t.Errorf("worker capacity returned %v", err)
		}
		if _, err := second.Catalog(ctx, "b", shouldNotRead); queryStatus(err) != 429 {
			t.Errorf("tenant capacity returned %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	var out strings.Builder
	registry.Write(&out, nil)
	for _, line := range []string{
		`porcupine_ingestion_admission_guard_duration_seconds_count{profile="hosted",outcome="acquired"} 1`,
		`porcupine_ingestion_admission_guard_duration_seconds_count{profile="hosted",outcome="error"} 1`,
		`porcupine_ingestion_admission_guard_duration_seconds_count{profile="hosted",outcome="timeout"} 1`,
		`porcupine_query_admissions_total{profile="hosted",operation="catalog",outcome="worker_limited"} 1`,
		`porcupine_query_admissions_total{profile="hosted",operation="catalog",outcome="tenant_limited"} 1`,
		`porcupine_query_admissions_total{profile="hosted",operation="catalog",outcome="timeout"} 1`,
		`porcupine_query_shared_permit_duration_seconds_count{profile="hosted",outcome="admitted"} 2`,
		`porcupine_query_shared_permit_duration_seconds_count{profile="hosted",outcome="tenant_limited"} 1`,
		`porcupine_query_shared_permit_duration_seconds_count{profile="hosted",outcome="timeout"} 1`,
		`porcupine_query_shared_permit_lock_duration_seconds_count{profile="hosted"} 4`,
	} {
		requireMetric(t, out.String(), line)
	}
}
