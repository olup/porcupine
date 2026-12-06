package lake

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

const (
	personIndexMemoryLimit   = 192 << 20
	personIndexManifestLimit = 256 << 20
	personIndexBatch         = 65536
)

type directCompactionPersons struct {
	version int64
	scope   HostedProjectScope
	db      *sql.DB
	links   map[string]string
	indices map[string]int64
	bytes   int
	limit   int
}

func (s *DuckLakeStore) loadDirectCompactionPersons(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, c *directCatalog, closed ...bool) (*directCompactionPersons, error) {
	limit := 32 << 20
	if len(closed) > 0 && closed[0] {
		limit = personIndexMemoryLimit
		if s.Config.Hosted {
			limit = int(min(int64(limit), max(32<<20, s.memoryBudget.GoBytes()/3)))
		}
	}
	p := &directCompactionPersons{limit: limit, version: c.snapshot.id, scope: scope, db: s.SharedCatalog, links: make(map[string]string), indices: make(map[string]int64)}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pc_native_person_index_state WHERE source_id=$1 AND project_id=$2 AND stream_id=$3)`, pgx.QueryExecModeExec, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil
	}
	err := c.read(ctx, "identity_links", []string{"anonymous_id", "identified_id"}, func(row directReadRow) error {
		raw, rok := row.Values[0].(string)
		target, tok := row.Values[1].(string)
		if !rok || !tok || target == "" {
			return errPersonIndexUnsupported
		}
		if _, ok := p.links[raw]; ok {
			return errPersonIndexUnsupported
		}
		p.bytes += len(raw) + len(target) + 96
		if p.bytes > p.limit {
			return errPersonIndexCapacity
		}
		p.links[strings.Clone(raw)] = strings.Clone(target)
		return nil
	})
	if errors.Is(err, errPersonIndexCapacity) || errors.Is(err, errPersonIndexUnsupported) || errors.Is(err, ErrDirectLiveUnsupported) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

var errPersonIndexCapacity = errors.New("person index capacity exceeded")
var errPersonIndexUnsupported = errors.New("unsupported person index identity graph")

func (p *directCompactionPersons) person(distinctID string) string {
	if target, ok := p.links[distinctID]; ok {
		return target
	}
	return distinctID
}

func (p *directCompactionPersons) resolve(distinctID string) (int64, bool) {
	if p == nil {
		return 0, false
	}
	idx, ok := p.indices[p.person(distinctID)]
	return idx, ok
}

// Register only the persons in selected compaction inputs, without putting
// PostgreSQL on the capture path. A bounded dictionary may leave excess
// events unmaterialized; queries use their canonical distinct ID.
func (p *directCompactionPersons) register(ctx context.Context, ids []string) error {
	if p == nil {
		return nil
	}
	limit := p.limit
	if limit == 0 {
		limit = personIndexMemoryLimit
	}
	missing := make(map[string]bool)
	for _, raw := range ids {
		id := p.person(raw)
		// PostgreSQL text cannot hold NUL. The legacy path still supports such IDs.
		if _, ok := p.indices[id]; ok || missing[id] || strings.ContainsRune(id, 0) || len(id) > 1000 || !utf8.ValidString(id) {
			continue
		}
		cost := len(id) + 96
		if cost > limit-p.bytes {
			continue
		}
		p.bytes += cost
		missing[strings.Clone(id)] = true
	}
	keys := slices.Sorted(maps.Keys(missing))
	for start := 0; start < len(keys); start += personIndexBatch {
		batch := keys[start:min(start+personIndexBatch, len(keys))]
		indices, err := reservePersonIndices(ctx, p.db, p.scope, batch)
		if err != nil {
			return err
		}
		maps.Copy(p.indices, indices)
	}
	return nil
}

// The allocator serializes compaction reservations for this stream only.
// The transaction is independent of uploads/install, so racing compactions
// always agree on existing indices; aborted uploads never reuse an index.
func reservePersonIndices(ctx context.Context, db *sql.DB, scope HostedProjectScope, ids []string) (map[string]int64, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,idx FROM pc_native_reserve_person_indices($1,$2,$3,$4::text[])`, pgx.QueryExecModeExec, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, ids)
	if err != nil {
		return nil, err
	}
	indices := make(map[string]int64, len(ids))
	for rows.Next() {
		var id string
		var idx int64
		if err := rows.Scan(&id, &idx); err != nil {
			rows.Close()
			return nil, err
		}
		indices[id] = idx
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	return indices, nil
}

// Load in the same repeatable-read transaction as the file manifest.
// Absence/oversize means the query must retain the legacy distinct-ID path.
func loadPersonIndex(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, previous ...map[string]int64) (map[string]int64, int64, error) {
	var unsafeAfter, nextIdx int64
	args := []any{pgx.QueryExecModeExec, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID}
	err := tx.QueryRowContext(ctx, `SELECT unsafe_after,next_idx FROM pc_native_person_index_state WHERE source_id=$1 AND project_id=$2 AND stream_id=$3`, args...).Scan(&unsafeAfter, &nextIdx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var prior map[string]int64
	if len(previous) > 0 {
		prior = previous[0]
	}
	if prior != nil && int64(len(prior)) == nextIdx-1 {
		return prior, unsafeAfter, nil
	}
	if nextIdx-1 > personIndexManifestLimit/96 {
		return nil, unsafeAfter, nil
	}
	// The prior map is immutable and was loaded for the same stream. New
	// reservations extend it monotonically; fetch only the appended indices.
	// Clone on extension so an in-flight pinned query retains its dictionary.
	first := int64(1)
	size := 0
	indices := make(map[string]int64, int(nextIdx-1))
	if prior != nil && int64(len(prior)) < nextIdx-1 {
		first = int64(len(prior)) + 1
		for id, idx := range prior {
			indices[id] = idx
			size += len(id) + 96
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT person_id,person_idx FROM pc_native_person_indices WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND person_idx >= $4`, append(args, first)...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var idx int64
		if err := rows.Scan(&id, &idx); err != nil {
			return nil, 0, err
		}
		size += len(id) + 96
		if size > personIndexManifestLimit {
			return nil, unsafeAfter, nil
		}
		indices[id] = idx
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if int64(len(indices)) != nextIdx-1 {
		return nil, unsafeAfter, nil
	}
	return indices, unsafeAfter, nil
}
