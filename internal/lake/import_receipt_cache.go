package lake

import (
	"context"
	"database/sql"
	"encoding/hex"
	"maps"
	"math"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/olup/porcupine/internal/importer"
)

// An exact, disposable index of heads from one initially empty hosted stream.
// Keep it off the PostgreSQL catalog and outside the writer fence. A stream
// advance we did not install ourselves makes the entire index unusable.
const (
	importReceiptPageSize = 4096
	importReceiptMaxPages = (8 << 30) / importReceiptPageSize
	importReceiptSQLBatch = 512
)

type importReceiptCache struct {
	mu     sync.Mutex
	index  *importReceiptIndex
	closed bool
}

type importReceiptEntry struct {
	key string
	id  int64
}

type importReceiptIndex struct {
	scope HostedProjectScope
	high  int64
	db    *sql.DB
	conn  *sql.Conn
}

func openImportReceiptIndex(ctx context.Context, scope HostedProjectScope, maxPages int) *importReceiptIndex {
	// SQLite's empty filename creates a private temporary database, removed
	// automatically (including on UNIX process exit). No persistent registry,
	// journal or recoverable copy of the source UUIDs is needed.
	db, err := sql.Open("sqlite", "")
	if err != nil {
		return nil
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil
	}
	index := &importReceiptIndex{scope: scope, db: db, conn: conn}
	for _, stmt := range []string{
		"PRAGMA temp_store=FILE",
		"PRAGMA page_size=4096",
		"PRAGMA cache_size=-8192",
		"PRAGMA journal_mode=OFF",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			index.close()
			return nil
		}
	}
	var pages, pageSize int
	if err := conn.QueryRowContext(ctx, "PRAGMA max_page_count="+strconv.Itoa(maxPages)).Scan(&pages); err != nil || pages != maxPages {
		index.close()
		return nil
	}
	if err := conn.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil || pageSize != importReceiptPageSize {
		index.close()
		return nil
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE receipts(key BLOB PRIMARY KEY, event_id INTEGER NOT NULL CHECK(event_id>0)) WITHOUT ROWID`); err != nil {
		index.close()
		return nil
	}
	return index
}

func (i *importReceiptIndex) close() {
	if i != nil {
		_ = i.conn.Close()
		_ = i.db.Close()
	}
}

// The three tagged encodings are disjoint and injective. Preserve raw bytes
// (even NUL) for ordinary UUIDs; compact only canonical lowercase digests.
func importReceiptKey(uuid string) string {
	for tag, prefix := range []string{SourceEventUUIDPrefix, importer.PostHogPersonUUIDPrefix} {
		if validUUIDDigest(uuid, prefix) {
			var key [65]byte
			key[0] = byte(tag + 1)
			_, _ = hex.Decode(key[1:], []byte(uuid[len(prefix):]))
			return string(key[:])
		}
	}
	return "\x00" + uuid
}

func (c *importReceiptCache) invalidateLocked() {
	c.index.close()
	c.index = nil
}

func (c *importReceiptCache) purge(project string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.index != nil && c.index.scope.Key.ProjectID == project {
		c.invalidateLocked()
	}
}

func (c *importReceiptCache) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.invalidateLocked()
}

// Both snapshot and logical High have already been pinned by the caller.
// nil means use the authoritative DuckLake lookup; an empty nonnil map
// is an exact negative result, not a probabilistic filter.
func (c *importReceiptCache) lookup(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, high int64, candidates []ImportCandidate) (map[string]int64, *importReceiptIndex) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, nil
	}
	if c.index != nil && (c.index.scope != scope || c.index.high != high) {
		c.invalidateLocked()
	}
	if c.index == nil {
		if high != 0 {
			return nil, nil
		}
		var empty bool
		if err := tx.QueryRowContext(ctx, "SELECT NOT EXISTS (SELECT 1 FROM lake.heads)").Scan(&empty); err != nil || !empty {
			return nil, nil
		}
		c.index = openImportReceiptIndex(ctx, scope, importReceiptMaxPages)
		if c.index == nil {
			return nil, nil
		}
	}
	known, ok := c.index.lookup(ctx, candidates)
	if !ok {
		c.invalidateLocked()
		return nil, nil
	}
	return known, c.index
}

func (i *importReceiptIndex) lookup(ctx context.Context, candidates []ImportCandidate) (map[string]int64, bool) {
	byKey := make(map[string]string, len(candidates))
	for _, candidate := range candidates {
		uuid := candidate.Row.Event.UUID
		byKey[importReceiptKey(uuid)] = uuid
	}
	keys := slices.Sorted(maps.Keys(byKey))
	known := make(map[string]int64, len(candidates))
	for start := 0; start < len(keys); start += importReceiptSQLBatch {
		batch := keys[start:min(start+importReceiptSQLBatch, len(keys))]
		args := make([]any, len(batch))
		for pos, key := range batch {
			args[pos] = []byte(key)
		}
		rows, err := i.conn.QueryContext(ctx, "SELECT key,event_id FROM receipts WHERE key IN ("+strings.Repeat("?,", len(args)-1)+"?)", args...)
		if err != nil {
			return nil, false
		}
		for rows.Next() {
			var key []byte
			var id int64
			if err := rows.Scan(&key, &id); err != nil || id <= 0 {
				_ = rows.Close()
				return nil, false
			}
			uuid, found := byKey[string(key)]
			if !found {
				_ = rows.Close()
				return nil, false
			}
			known[uuid] = id
		}
		err = rows.Err()
		if closeErr := rows.Close(); err != nil || closeErr != nil {
			return nil, false
		}
	}
	return known, true
}

// Complete only after the fenced native transaction has returned success.
// Abandoned preparations leave the index exact at its original High. If an
// ambiguous commit actually won, the next pinned High will invalidate it.
// A competing preparation may already have replaced the index.
func (c *importReceiptCache) complete(index *importReceiptIndex, high int64, committed bool, entries []importReceiptEntry) {
	if index == nil || !committed {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.index != index {
		return
	}
	if index.high != high || high < 0 || high == math.MaxInt64 {
		c.invalidateLocked()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if !index.append(ctx, entries) {
		c.invalidateLocked()
		return
	}
	index.high++
}

func (i *importReceiptIndex) append(ctx context.Context, accepted []importReceiptEntry) bool {
	for _, r := range accepted {
		if r.id <= 0 || len(r.key) < 2 {
			return false
		}
	}
	slices.SortFunc(accepted, func(a, b importReceiptEntry) int { return strings.Compare(a.key, b.key) })
	tx, err := i.conn.BeginTx(ctx, nil)
	if err != nil {
		return false
	}
	defer tx.Rollback()
	for start := 0; start < len(accepted); start += importReceiptSQLBatch {
		batch := accepted[start:min(start+importReceiptSQLBatch, len(accepted))]
		args := make([]any, 0, 2*len(batch))
		for _, r := range batch {
			args = append(args, []byte(r.key), r.id)
		}
		// An unexpected duplicate is evidence the index cannot be trusted.
		if _, err := tx.ExecContext(ctx, "INSERT INTO receipts VALUES "+strings.Repeat("(?,?),", len(batch)-1)+"(?,?)", args...); err != nil {
			return false
		}
	}
	return tx.Commit() == nil
}

// The committed window's private overlay contains exact receipts at the same
// High. Append by bounded key runs; no window-wide in-memory entry list.
func (c *importReceiptCache) completeWindow(index *importReceiptIndex, high int64, dir string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.index != index {
		return
	}
	if index.high != high || high < 0 || high == math.MaxInt64 {
		c.invalidateLocked()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if !appendImportWindowReceipts(ctx, index, dir) {
		c.invalidateLocked()
		return
	}
	index.high++
}

func appendImportWindowReceipts(ctx context.Context, index *importReceiptIndex, dir string) bool {
	uri := url.URL{Scheme: "file", Path: filepath.Join(dir, "overlay.sqlite"), RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return false
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, "SELECT key,event_id FROM receipts ORDER BY key")
	if err != nil {
		return false
	}
	defer rows.Close()
	entries := make([]importReceiptEntry, 0, 8192)
	for rows.Next() {
		var key []byte
		var id int64
		if err := rows.Scan(&key, &id); err != nil {
			return false
		}
		entries = append(entries, importReceiptEntry{key: string(key), id: id})
		if len(entries) == cap(entries) {
			if !index.append(ctx, entries) {
				return false
			}
			entries = entries[:0]
		}
	}
	return rows.Err() == nil && index.append(ctx, entries)
}
