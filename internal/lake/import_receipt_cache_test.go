package lake

import (
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/importer"
)

func importReceiptCandidates(uuids ...string) []ImportCandidate {
	out := make([]ImportCandidate, len(uuids))
	for i, uuid := range uuids {
		out[i] = ImportCandidate{Row: nativeImportRow("project", uuid, "visit", "")}
	}
	return out
}

func receiptScope(project string) HostedProjectScope {
	return HostedProjectScope{Key: ProjectWriteKey{SourceID: "source", ProjectID: project}, CatalogID: "catalog-" + project, StreamID: "stream-" + project}
}

func TestImportReceiptCacheExactKeys(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// Binary keys must preserve case, NUL, and non-UTF-8 text exactly, as
	// well as distinguish the two compact digest namespaces from raw bytes.
	digest := strings.Repeat("0a", 64)
	uuids := []string{
		"abc", "ABC", "abc\x00", "abc\xff",
		"\x01" + strings.Repeat("\x0a", 64),
		SourceEventUUIDPrefix + digest,
		importer.PostHogPersonUUIDPrefix + digest,
	}
	index := openImportReceiptIndex(ctx, receiptScope("one"), 32)
	if index == nil {
		t.Fatal("could not open bounded private SQLite receipt index")
	}
	defer index.close()
	rows := make([]importReceiptEntry, len(uuids))
	want := make(map[string]int64)
	for i, uuid := range uuids {
		rows[i] = importReceiptEntry{importReceiptKey(uuid), int64(i + 1)}
		want[uuid] = int64(i + 1)
	}
	if !index.append(ctx, rows) {
		t.Fatal("could not index exact receipts")
	}
	candidates := importReceiptCandidates(append(uuids, "not owned", uuids[0])...)
	candidates[0].InvalidReason = "invalid_row"
	got, ok := index.lookup(ctx, candidates)
	if !ok || !reflect.DeepEqual(got, want) {
		t.Fatal("receipt lookup did not preserve exact UUID namespace and ownership")
	}
	if !index.append(ctx, nil) {
		t.Fatal("empty chunk must still advance logical high")
	}
}

func TestImportReceiptCachePinnedScopeAndHigh(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	one, two := historicalTestDB(t), historicalTestDB(t)
	var cache importReceiptCache
	defer cache.close()
	lookup := func(db *sql.DB, scope HostedProjectScope, high int64, uuids ...string) (map[string]int64, *importReceiptIndex) {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		return cache.lookup(ctx, tx, scope, high, importReceiptCandidates(uuids...))
	}
	insert := func(db *sql.DB, uuid string, id int64) {
		t.Helper()
		if _, err := db.ExecContext(ctx, "INSERT INTO lake.heads VALUES (?,?,0,true,'2001-01-01T00:00:00Z')", uuid, id); err != nil {
			t.Fatal(err)
		}
	}
	scope := receiptScope("one")
	insert(one, "preexisting", 1)
	if known, index := lookup(one, scope, 0, "preexisting"); index != nil || known != nil {
		t.Fatal("high zero alone must never establish an empty receipt index")
	}
	if _, err := one.ExecContext(ctx, "DELETE FROM lake.heads"); err != nil {
		t.Fatal(err)
	}
	known, index := lookup(one, scope, 0, "first")
	if index == nil || known == nil || len(known) != 0 {
		t.Fatal("authoritatively empty heads did not initialize the index")
	}
	insert(one, "first", 12)
	cache.complete(index, 0, true, []importReceiptEntry{{importReceiptKey("first"), 12}})
	known, current := lookup(one, scope, 1, "first", "other")
	if current != index || !reflect.DeepEqual(known, map[string]int64{"first": 12}) {
		t.Fatal("committed receipt did not preserve ID")
	}
	// A different project starts empty even for the same UUID.
	known, other := lookup(two, receiptScope("two"), 0, "first")
	if other == nil || other == index || len(known) != 0 {
		t.Fatal("receipt index leaked across project scope")
	}
	cache.complete(index, 1, true, []importReceiptEntry{{importReceiptKey("other"), 13}})
	if cache.index != other || other.high != 0 {
		t.Fatal("stale prepared release contaminated another scope")
	}
	cache.complete(other, 0, true, []importReceiptEntry{{importReceiptKey("first"), 42}})
	// A foreign/live commit advances high. The exact authoritative fallback
	// must include its tombstoned UUID, even if no cache ever saw that row.
	insert(two, "first", 42)
	insert(two, "live", 43)
	if known, current := lookup(two, receiptScope("two"), 2, "live"); current != nil || known != nil {
		t.Fatal("untracked high advance used incomplete index")
	}
	tx, err := two.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	known, err = loadNativeImportHeads(ctx, tx, importReceiptCandidates("first", "live"))
	if err != nil || !reflect.DeepEqual(known, map[string]int64{"first": 42, "live": 43}) {
		t.Fatal("authoritative fallback did not retain tombstone ownership", err)
	}
}

func TestImportReceiptCacheFailureAndCap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scope := receiptScope("one")
	cache := importReceiptCache{}
	t.Cleanup(cache.close)
	// An ambiguous commit cannot make the prepared data visible.
	index := openImportReceiptIndex(ctx, scope, 2)
	if index == nil {
		t.Fatal("could not open tiny page-capped index")
	}
	cache.index = index
	cache.complete(index, 0, false, []importReceiptEntry{{importReceiptKey("unconfirmed"), 1}})
	if cache.index != index || index.high != 0 {
		t.Fatal("abandoned generation discarded its still-valid index")
	}
	if known, ok := index.lookup(ctx, importReceiptCandidates("unconfirmed")); !ok || len(known) != 0 {
		t.Fatal("unconfirmed receipt entered the index")
	}
	// Actual SQLITE_FULL must invalidate rather than retain a partial write.
	rows := make([]importReceiptEntry, 512)
	for i := range rows {
		rows[i] = importReceiptEntry{importReceiptKey(fmt.Sprintf("%03d", i) + strings.Repeat("a", 120)), int64(i + 1)}
	}
	cache.complete(index, 0, true, rows)
	if cache.index != nil {
		t.Fatal("over-cap receipt index survived")
	}
	index = openImportReceiptIndex(ctx, scope, 32)
	if index == nil {
		t.Fatal("could not reopen index")
	}
	cache.index = index
	// Simulate a failed read/write connection; the DB cannot reconnect and
	// silently produce an empty index at the same logical high.
	if err := index.conn.Close(); err != nil {
		t.Fatal(err)
	}
	cache.complete(index, 0, true, nil)
	if cache.index != nil {
		t.Fatal("failed disk index survived")
	}
	index = openImportReceiptIndex(ctx, scope, 32)
	if index == nil {
		t.Fatal("could not reopen index")
	}
	cache.index = index
	cache.purge("two")
	if cache.index != index {
		t.Fatal("foreign deletion purged selected index")
	}
	cache.purge("one")
	if cache.index != nil {
		t.Fatal("selected deletion retained index")
	}
	cache.close()
	if !cache.closed || cache.index != nil {
		t.Fatal("store close retained cache")
	}
}
