//go:build benchload

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/ingest"
	"github.com/olup/porcupine/internal/porcupine"
)

var heavyBulkNames = []string{"page_viewed", "signup_started", "signup", "checkout_started", "checkout_completed", "purchase", "product_viewed", "search_performed", "button_clicked", "filter_changed", "cart_viewed", "cart_item_added", "cart_item_removed", "profile_viewed", "profile_updated", "email_opened", "email_clicked", "pricing_viewed", "feature_used", "settings_viewed", "support_opened", "help_viewed", "notification_opened", "subscription_started", "subscription_cancelled", "payment_failed", "coupon_applied", "share_clicked", "tutorial_started", "tutorial_completed"}

// Port of ovh-bench/heavy-seed/generate.go. Preserve its PRNG, shard size,
// draw order and session IDs. The only difference is yielding native messages
// directly rather than serializing them through gzip and HTTP.
func heavyBulkGenerate(project int, start, n int64, end time.Time, yield func(int64, ingest.Message) error) error {
	r := rand.New(rand.NewSource(877291 + int64(project)*17 + start))
	ordinal := start
	population := 1500000
	if project == 2 {
		population = 500000
	}
	var dayEnd [90]float64
	sum := 0.0
	for i := range dayEnd {
		d := end.AddDate(0, 0, i-90)
		weekday := 1.0
		if d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
			weekday = .62
		}
		sum += weekday * (.9 + float64(i)/450)
		dayEnd[i] = sum
	}
	for ordinal < start+n {
		actor := r.Intn(population)
		if r.Float64() < .60 {
			actor = int(float64(population) * math.Pow(r.Float64(), 3.2))
		}
		dayRoll := r.Float64() * sum
		d := 0
		for d < 89 && dayRoll >= dayEnd[d] {
			d++
		}
		hour := r.Intn(24)
		if r.Float64() < .75 {
			hour = 8 + r.Intn(13)
		}
		at := end.AddDate(0, 0, d-90).Add(time.Duration(hour)*time.Hour + time.Duration(r.Intn(54))*time.Minute + time.Duration(r.Intn(60))*time.Second)
		a := fmt.Sprintf("anonymous-%07d", actor)
		u := fmt.Sprintf("user-%07d", actor)
		idPerson := actor%5 == 0
		who := a
		if idPerson && d >= 30 {
			who = u
		}
		steps := []string{"page_viewed", "product_viewed"}
		if r.Float64() < .18 {
			steps = append(steps, "signup_started")
			if r.Float64() < .72 {
				steps = append(steps, "signup")
			}
			if r.Float64() < .35 {
				steps = append(steps, "checkout_started")
				if r.Float64() < .60 {
					steps = append(steps, "checkout_completed", "purchase")
				}
			}
		}
		for i := 0; i < 1+r.Intn(4); i++ {
			steps = append(steps, heavyBulkNames[6+int(24*math.Pow(r.Float64(), 1.8))])
		}
		if idPerson && r.Float64() < .08 {
			steps = append(steps, "identify")
		}
		country := []string{"US", "FR", "GB", "DE", "CA", "NL", "JP", "ES"}[actor%8]
		plan := []string{"free", "free", "free", "pro", "enterprise"}[actor%5]
		lang := []string{"en", "fr", "de", "es", "ja"}[actor%5]
		for j, name := range steps {
			if ordinal >= start+n {
				break
			}
			timestamp := at.Add(time.Duration(j*37) * time.Second)
			if !timestamp.Before(end) {
				timestamp = end.Add(-time.Second)
			}
			e := ingest.Message{Type: "track", MessageID: fmt.Sprintf("heavy-v1-%d-%012d", project, ordinal), Timestamp: timestamp.Format(time.RFC3339), ActorID: who, Name: name}
			if name == "identify" {
				e.Type, e.ActorID, e.Name, e.UserID, e.AnonymousID = "identify", "", "", u, a
			} else {
				e.Properties = map[string]any{"$current_url": fmt.Sprintf("https://shop.example.com/products/%06d?variant=%d", (actor*31+r.Intn(180000))%180000, r.Intn(8)), "plan": plan, "country": country, "language": lang, "amount": float64(r.Intn(25000)) / 100, "session_id": fmt.Sprintf("heavy-%d-%d", project, ordinal-int64(j)), "device": []string{"desktop", "mobile", "tablet"}[actor%3], "referrer": []string{"direct", "organic_search", "email_campaign", "social", "paid_search"}[actor%5], "screen_width": []int{360, 414, 768, 1280, 1440, 1920}[actor%6], "browser": []string{"Chrome", "Safari", "Firefox", "Edge"}[actor%4]}
			}
			if err := yield(ordinal, e); err != nil {
				return err
			}
			ordinal++
		}
	}
	return nil
}

func heavyBulkInt(t *testing.T, name string, fallback, maximum int) int {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 || n > maximum {
		t.Fatal("invalid " + name)
	}
	return n
}

func TestHeavyBulkLoad(t *testing.T) {
	t.Parallel()
	path := os.Getenv("HEAVY_BULK_CONFIG")
	if path == "" {
		t.Skip("opt-in offline heavy fixture loader")
	}
	if path != porcupine.BenchLoadConfigPath || os.Getenv("HEAVY_BULK_CONFIRM") != "offline-heavy-projects" {
		t.Fatal("stop the worker and use the exact designated benchmark config")
	}
	file, err := os.Lstat(path)
	if err != nil || !file.Mode().IsRegular() || file.Mode().Perm()&0077 != 0 {
		t.Fatal("benchmark configuration must be a protected regular file")
	}
	// Driver errors can embed connection strings or request details. Report
	// only fixed labels from the adapter, not background service diagnostics.
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	settings, err := loadSettings(path, true)
	if err != nil {
		t.Fatal("benchmark config unavailable")
	}
	_, cfg, err := settings.serviceConfig()
	if err != nil {
		t.Fatal("benchmark config invalid")
	}
	projects := [2]string{os.Getenv("HEAVY_BULK_PROJECT_1"), os.Getenv("HEAVY_BULK_PROJECT_2")}
	batchRows := heavyBulkInt(t, "HEAVY_BULK_BATCH_ROWS", 50000, 100000)
	budget := time.Duration(heavyBulkInt(t, "HEAVY_BULK_MINUTES", 30, 30)) * time.Minute
	targets := [2]int64{int64(heavyBulkInt(t, "HEAVY_BULK_ROWS_1", 90000000, 90000000)), int64(heavyBulkInt(t, "HEAVY_BULK_ROWS_2", 30000000, 30000000))}
	ctx := t.Context()
	var lock sync.Mutex
	emit := func(value map[string]any) {
		lock.Lock()
		defer lock.Unlock()
		raw, _ := json.Marshal(value)
		fmt.Printf("HEAVY_BULK %s\n", raw)
	}
	loader, err := porcupine.OpenBenchLoader(ctx, path, cfg, projects, t.TempDir())
	if err != nil {
		emit(map[string]any{"stage": "error", "phase": "open", "label": err.Error()})
		t.Fatal(err)
	}
	defer func() {
		if err := loader.Close(); err != nil {
			emit(map[string]any{"stage": "error", "phase": "close", "label": err.Error()})
			t.Error(err)
		}
	}()
	end := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	started := time.Now()
	deadline := started.Add(budget)
	var team sync.WaitGroup
	for p := range projects {
		project := p + 1
		team.Go(func() {
			resume, err := loader.Resume(ctx, project)
			if err != nil || resume > targets[p] {
				emit(map[string]any{"stage": "error", "phase": "resume", "project": project, "label": fmt.Sprint(err), "offset": resume})
				t.Errorf("heavy-%d resume failed: %v", project, err)
				return
			}
			emit(map[string]any{"stage": "start", "project": project, "resume": resume, "target": targets[p], "batch_rows": batchRows})
			committed := resume
			var loadedTracks, loadedIdentify int64
			defer func() {
				emit(map[string]any{"stage": "done", "project": project, "committed": committed, "loaded": committed - resume, "loaded_tracks": loadedTracks, "loaded_identify": loadedIdentify, "wall_seconds": time.Since(started).Seconds()})
			}()
			first, shard := int64(150000), int64(600000)
			if project == 2 {
				first, shard = 50000, 200000
			}
			for base := int64(0); base < targets[p] && time.Now().Before(deadline); {
				n := shard
				if base == 0 {
					n = first
				}
				n = min(n, targets[p]-base)
				if base+n <= resume {
					base += n
					continue
				}
				messages := make([]ingest.Message, 0, batchRows)
				stop := fmt.Errorf("load budget reached")
				flush := func() error {
					if len(messages) == 0 {
						return nil
					}
					if time.Now().After(deadline) {
						return stop
					}
					writeStarted := time.Now()
					if err := loader.BenchLoad(ctx, project, committed, messages); err != nil {
						return err
					}
					committed += int64(len(messages))
					var tracks, identify int64
					for _, message := range messages {
						if message.Type == "identify" {
							identify++
						} else {
							tracks++
						}
					}
					loadedTracks += tracks
					loadedIdentify += identify
					emit(map[string]any{"stage": "commit", "project": project, "committed": committed, "rows": len(messages), "tracks": tracks, "identify": identify, "commit_seconds": time.Since(writeStarted).Seconds(), "wall_seconds": time.Since(started).Seconds()})
					clear(messages)
					messages = messages[:0]
					return nil
				}
				err := heavyBulkGenerate(project, base, n, end, func(ordinal int64, msg ingest.Message) error {
					if ordinal < resume {
						return nil
					}
					messages = append(messages, msg)
					if len(messages) == batchRows {
						return flush()
					}
					return nil
				})
				if err == nil {
					err = flush()
				}
				if err != nil {
					if err != stop {
						emit(map[string]any{"stage": "error", "phase": "flush", "project": project, "label": err.Error(), "committed": committed})
						t.Errorf("heavy-%d stopped at %d: %v", project, committed, err)
					}
					return
				}
				base += n
			}
		})
	}
	team.Wait()
}

func TestHeavyBulkGeneratorDeterminism(t *testing.T) {
	t.Parallel()
	end := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	makeRows := func() []string {
		var rows []string
		err := heavyBulkGenerate(1, 150000, 100, end, func(ordinal int64, m ingest.Message) error {
			if m.MessageID != fmt.Sprintf("heavy-v1-1-%012d", ordinal) {
				t.Fatal("unexpected message ID")
			}
			if _, err := m.Normalize("native"); err != nil {
				t.Fatal("invalid native record")
			}
			row, _ := json.Marshal(m)
			rows = append(rows, string(row))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	a, b := makeRows(), makeRows()
	if len(a) != 100 || len(b) != 100 {
		t.Fatal("wrong record count")
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatal("generator is not deterministic")
		}
	}
}

func TestHeavyBulkConfigGuard(t *testing.T) {
	t.Parallel()
	if err := porcupine.ValidateBenchLoadConfig("/tmp/other.json", porcupine.Config{}); err == nil {
		t.Fatal("unsafe config accepted")
	}
}
