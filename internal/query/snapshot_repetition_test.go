package query

import (
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

func TestSnapshotSQLKeyUsesCanonicalSQLAndRequestScope(t *testing.T) {
	t.Parallel()
	const canonical = "SELECT count(*) FROM events WHERE event = $event"
	at := time.Date(2026, 12, 4, 10, 0, 0, 1, time.UTC)
	read := sqlReadKey{
		scope: CredentialScope{1}, project: "project-a", sql: "select  count(*) from events where event=$event",
		parameters: sha256.Sum256([]byte("event=created")), from: at, to: at.Add(time.Hour),
	}
	canonicalDigest := sha256.Sum256([]byte(canonical))
	want := snapshotSQLKey(read, canonicalDigest)
	equivalent := read
	equivalent.sql = canonical
	equivalent.from = at.In(time.FixedZone("elsewhere", 3600))
	if snapshotSQLKey(equivalent, canonicalDigest) != want {
		t.Fatal("formatting or equivalent time zone changed the fingerprint")
	}
	for _, test := range []struct {
		name         string
		change       func(*sqlReadKey)
		canonicalSQL string
	}{
		{"credential scope", func(q *sqlReadKey) { q.scope = CredentialScope{2} }, canonical},
		{"project", func(q *sqlReadKey) { q.project = "project-b" }, canonical},
		{"parameter", func(q *sqlReadKey) { q.parameters = sha256.Sum256([]byte("event=removed")) }, canonical},
		{"since", func(q *sqlReadKey) { q.from = q.from.Add(time.Nanosecond) }, canonical},
		{"until", func(q *sqlReadKey) { q.to = q.to.Add(time.Nanosecond) }, canonical},
		{"canonical SQL", func(*sqlReadKey) {}, canonical + " AND true"},
	} {
		changed := read
		test.change(&changed)
		if snapshotSQLKey(changed, sha256.Sum256([]byte(test.canonicalSQL))) == want {
			t.Errorf("%s matched the original fingerprint", test.name)
		}
	}
}

func TestSnapshotReadHistoryComparesLastSnapshot(t *testing.T) {
	t.Parallel()
	var history snapshotReadHistory
	read, other := [sha256.Size]byte{1}, [sha256.Size]byte{2}
	before, after := [sha256.Size]byte{3}, [sha256.Size]byte{4}
	for _, test := range []struct {
		read, snapshot [sha256.Size]byte
		want           snapshotComparison
	}{
		{read, before, snapshotFirst},
		{other, before, snapshotFirst},
		{read, before, snapshotSame},
		{read, after, snapshotChanged},
		{other, before, snapshotSame},
		{read, after, snapshotSame},
		{read, before, snapshotChanged},
	} {
		if got := history.observe(test.read, test.snapshot); got != test.want {
			t.Errorf("observation = %q, want %q", snapshotComparisonNames[got], snapshotComparisonNames[test.want])
		}
	}
}

func TestSnapshotReadHistoryEvictsLeastRecent(t *testing.T) {
	t.Parallel()
	var history snapshotReadHistory
	snapshot := [sha256.Size]byte{1}
	for i := range snapshotReadHistoryLimit {
		history.observe([sha256.Size]byte{byte(i), byte(i >> 8)}, snapshot)
	}
	read := [sha256.Size]byte{}
	if got := history.observe(read, snapshot); got != snapshotSame {
		t.Fatalf("oldest observation = %q, want same", snapshotComparisonNames[got])
	}
	history.observe([sha256.Size]byte{0, 1}, snapshot)
	if len(history.byQuery) != snapshotReadHistoryLimit || history.recent.Len() != snapshotReadHistoryLimit {
		t.Fatal("history did not stay within capacity")
	}
	if got := history.observe(read, snapshot); got != snapshotSame {
		t.Fatalf("recent observation = %q, want same", snapshotComparisonNames[got])
	}
	if got := history.observe([sha256.Size]byte{1}, snapshot); got != snapshotFirst {
		t.Fatalf("evicted observation = %q, want first", snapshotComparisonNames[got])
	}
}

func TestSnapshotReadHistoryConcurrentObservations(t *testing.T) {
	t.Parallel()
	var history snapshotReadHistory
	var workers sync.WaitGroup
	var first, same atomic.Int32
	const count = 32
	for range count {
		workers.Go(func() {
			switch history.observe([sha256.Size]byte{1}, [sha256.Size]byte{2}) {
			case snapshotFirst:
				first.Add(1)
			case snapshotSame:
				same.Add(1)
			}
		})
	}
	workers.Wait()
	if first.Load() != 1 || same.Load() != count-1 {
		t.Fatalf("concurrent observations first=%d same=%d", first.Load(), same.Load())
	}
}

func BenchmarkSnapshotReadHistory(b *testing.B) {
	canonical := sha256.Sum256([]byte("SELECT count(*) FROM events WHERE event = $event"))
	snapshot := [sha256.Size]byte{3}
	for _, workload := range []string{"repeat", "evict"} {
		b.Run(workload, func(b *testing.B) {
			metrics := observability.NewRegistry("hosted")
			read := sqlReadKey{scope: CredentialScope{1}, project: "project-a"}
			var history snapshotReadHistory
			history.bindMetrics(metrics)
			for i := range snapshotReadHistoryLimit {
				binary.LittleEndian.PutUint64(read.parameters[:], uint64(i))
				comparison := history.observe(snapshotSQLKey(read, canonical), snapshot)
				metrics.AddCounter(history.metrics[comparison], 1)
			}
			var i uint64 = snapshotReadHistoryLimit
			b.ReportAllocs()
			for b.Loop() {
				if workload == "evict" {
					binary.LittleEndian.PutUint64(read.parameters[:], i)
					i++
				}
				comparison := history.observe(snapshotSQLKey(read, canonical), snapshot)
				metrics.AddCounter(history.metrics[comparison], 1)
			}
		})
	}
}
