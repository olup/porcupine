package lake

import (
	"fmt"
	"maps"
	"testing"
	"time"
)

func diagnosticPersonFile(version int64) queryOwnedFile {
	return queryOwnedFile{
		table: "current_events",
		queryOwnedObject: queryOwnedObject{
			path: fmt.Sprintf("ducklake-0192d438-4775-7b8f-a5cc-113457906334-person-full-v1-%d-period-1.parquet", version),
		},
	}
}

func TestPersonOverrideEntriesKnownCounts(t *testing.T) {
	t.Parallel()
	m := &queryOwnedManifest{
		head:              hostedQueryHead{snapshot: 20},
		personIndex:       map[string]int64{"": 1, "from": 2, "to": 3},
		personUnsafeAfter: 5,
		files: map[int64]queryOwnedFile{
			1: diagnosticPersonFile(3), // unsafe and ignored
			2: diagnosticPersonFile(5), // oldest safe file
			3: diagnosticPersonFile(11),
			4: {table: "identity_links", begin: 10},
		},
		personOverrides: &personOverrideCache{},
	}
	check := func(count int, known bool) {
		t.Helper()
		got, ok := m.personOverrideEntries()
		if got != count || ok != known {
			t.Fatalf("count=%d known=%t, want %d/%t", got, ok, count, known)
		}
	}

	// Linked files newer than even one safe indexed file need a map.
	check(0, false)
	m.personOverrides.loaded = true
	check(0, false) // invalid cache
	m.personOverrides.valid = true
	m.personOverrides.changes = []personOverride{{old: 1, final: -1}, {old: 2, final: 3}}
	check(1, true) // sentinel excluded

	// Scraping does not wait even if another query is constructing the map.
	m.personOverrides.mu.Lock()
	check(0, false)
	m.personOverrides.mu.Unlock()

	delete(m.files, 2)
	check(0, true) // newest link now predates every safe indexed file
	m.files[4] = queryOwnedFile{table: "identity_links", begin: 11}
	check(0, true) // equality also means no late links

	delete(m.files, 3)
	m.files[5] = diagnosticPersonFile(21) // future version, not safe
	check(0, false)                       // no safe indexed files
	m.files[3] = diagnosticPersonFile(11)
	m.personIndex = nil
	check(0, false) // missing dictionary
}

func TestPersonOverrideEntriesOnlyCurrentProjects(t *testing.T) {
	t.Parallel()
	at := time.Now()
	m := &queryOwnedManifest{
		head:        hostedQueryHead{snapshot: 20},
		personIndex: map[string]int64{"person": 1},
		files:       map[int64]queryOwnedFile{1: diagnosticPersonFile(11)},
	}
	entry := &queryOwnedEntry{head: m.head, manifest: m, checked: at}
	stale := &queryOwnedEntry{head: m.head, manifest: m, checked: at.Add(-time.Hour)}
	superseded := &queryOwnedEntry{head: m.head, manifest: m, checked: at, requiredSnapshot: 21}
	cache := &queryOwnedMetadata{
		projects: map[string]*queryOwnedEntry{
			"selected":    entry,
			"other":       &queryOwnedEntry{head: m.head, manifest: m, checked: at},
			"stale":       stale,
			"superseded":  superseded,
			"unsupported": &queryOwnedEntry{head: m.head, checked: at, err: errQueryOwnedUnsupported},
		},
		interval: time.Minute,
	}
	store := &DuckLakeStore{queryOwned: cache}
	check := func(want map[string]int) {
		t.Helper()
		if got := store.PersonOverrideEntries(); !maps.Equal(got, want) {
			t.Fatalf("counts=%v, want %v", got, want)
		}
	}
	check(map[string]int{"selected": 0, "other": 0})
	cache.invalidate("selected")
	check(map[string]int{"other": 0})
	cache.mu.Lock()
	check(nil) // scrape avoids waiting for manifest publication
	cache.mu.Unlock()
	check(map[string]int{"other": 0})

	if got := (&DuckLakeStore{}).PersonOverrideEntries(); len(got) != 0 {
		t.Fatalf("disabled query-owned metadata emitted %v", got)
	}
}
