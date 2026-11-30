package porcupine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
)

// Run separately from correctness tests, on an otherwise idle machine:
//
// CGO_ENABLED=1 go test ./internal/porcupine -run '^$' -bench '^BenchmarkDurableAccept$' -benchtime=3s -count=1 -timeout=900s
//
// It measures the standalone durable live commit (durableAcceptance.Accept)
// against a file-backed SQLite journal: receipt preflight, the single write
// transaction, queue accounting triggers, usage and the commit fsync. It
// excludes HTTP decoding, authorization, event preparation and delivery
// (no DuckLake is configured, so the queue only grows). Every event has a
// fresh UUID and a ~0.5 KiB properties object.
//
// sync_full is the production setting. sync_normal is NOT a proposal: it
// drops the per-commit fsync and shows how much of the cost is the fsync.
// On macOS, SQLite's fsync does not use F_FULLFSYNC, so sync_full here is
// cheaper than on Linux with a real disk flush.
func BenchmarkDurableAccept(b *testing.B) {
	for _, mode := range []string{"FULL", "NORMAL"} {
		for _, workers := range []int{1, 8, 64} {
			for _, batchSize := range []int{1, 100} {
				name := fmt.Sprintf("sync_%s/workers_%d/batch_%d", strings.ToLower(mode), workers, batchSize)
				b.Run(name, func(b *testing.B) { benchmarkDurableAccept(b, mode, workers, batchSize) })
			}
		}
	}
}

func benchmarkDurableAccept(b *testing.B, syncMode string, workers, batchSize int) {
	b.StopTimer()
	s, projectID := acceptBenchmarkFixture(b, syncMode)
	template := acceptBenchmarkInput(b, projectID)
	ctx := context.Background()
	var next atomic.Int64
	batchFor := func(op int64) acceptance.Batch {
		events := make([]acceptance.Input, batchSize)
		for i := range events {
			events[i] = template
			events[i].Event.UUID = fmt.Sprintf("bench-%d-%d", op, i)
		}
		return acceptance.Batch{ProjectID: projectID, Events: events}
	}
	// Warm the connection, statement cache and accounting rows.
	if _, err := s.acceptance.Accept(ctx, batchFor(-1), acceptance.Peer{}, false); err != nil {
		b.Fatal(err)
	}
	latencies := make([]time.Duration, b.N)
	var failed atomic.Value
	var wg sync.WaitGroup
	b.ResetTimer()
	b.StartTimer()
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				op := next.Add(1) - 1
				if op >= int64(b.N) {
					return
				}
				batch := batchFor(op)
				start := time.Now()
				result, err := s.acceptance.Accept(ctx, batch, acceptance.Peer{}, false)
				latencies[op] = time.Since(start)
				if err != nil {
					failed.Store(err)
					return
				}
				if accepted := result.(acceptance.DurableResult).Accepted; accepted != batchSize {
					failed.Store(fmt.Errorf("accepted %d of %d", accepted, batchSize))
					return
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()
	if err := failed.Load(); err != nil {
		b.Fatal(err)
	}
	slices.Sort(latencies)
	percentile := func(p float64) float64 {
		return float64(latencies[min(len(latencies)-1, int(p*float64(len(latencies))))].Microseconds()) / 1000
	}
	seconds := b.Elapsed().Seconds()
	b.ReportMetric(float64(b.N)/seconds, "commits/s")
	b.ReportMetric(float64(b.N*batchSize)/seconds, "events/s")
	b.ReportMetric(percentile(0.50), "p50_ms")
	b.ReportMetric(percentile(0.99), "p99_ms")
}

func acceptBenchmarkFixture(b *testing.B, syncMode string) (*Service, string) {
	b.Helper()
	s, err := Open(Config{DBPath: filepath.Join(b.TempDir(), "events.db"), BootstrapToken: adminToken,
		QueueMaxEvents: 1 << 30, QueueMaxBytes: 1 << 40})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	// The journal pool has one connection, so the pragma applies to every commit.
	if _, err := s.db.Exec("PRAGMA synchronous=" + syncMode); err != nil {
		b.Fatal(err)
	}
	var level int
	if err := s.db.QueryRow("PRAGMA synchronous").Scan(&level); err != nil || (syncMode == "FULL") != (level == 2) {
		b.Fatalf("synchronous=%d for %s: %v", level, syncMode, err)
	}
	r := httptest.NewRequest("POST", "/api/v1/projects", strings.NewReader(`{"name":"bench"}`))
	r.Header.Set("Authorization", "Bearer "+adminToken)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 201 {
		b.Fatalf("create project: %d %s", w.Code, w.Body.String())
	}
	var created struct {
		Project struct {
			ID string `json:"id"`
		} `json:"project"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		b.Fatal(err)
	}
	return s, created.Project.ID
}

func acceptBenchmarkInput(b *testing.B, projectID string) acceptance.Input {
	b.Helper()
	receipt := time.Now().UTC()
	batch, err := prepareLiveBatch(projectID, "", eventBatch{{UUID: "template", Event: "$pageview", DistinctID: "user-0123456789",
		Properties: map[string]any{
			"$current_url": "https://shop.example.test/products/sku-12345?utm_source=newsletter&utm_campaign=winter",
			"$referrer":    "https://www.example.test/search?q=winter+jacket", "$pathname": "/products/sku-12345",
			"$browser": "Chrome", "$browser_version": 131, "$os": "Mac OS X", "$device_type": "Desktop",
			"$screen_width": 1728, "$screen_height": 1117, "$lib": "web", "$lib_version": "1.200.0",
			"$session_id": "0193a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b", "plan": "pro", "cart_items": 3, "cart_value": 249.9,
		}}}, receipt, nil)
	if err != nil {
		b.Fatal(err)
	}
	input := batch.Events[0]
	if input.Event.ProjectID != projectID || len(input.Event.Properties) < 400 {
		b.Fatalf("unexpected template: %+v", input.Event)
	}
	return input
}
