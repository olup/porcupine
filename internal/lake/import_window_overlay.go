package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/olup/porcupine/internal/importer"
)

const (
	maxImportWindowOverlayBytes = 1 << 30
	importOverlayBatch          = 512
)

type importWindowOverlay struct {
	db   *sql.DB
	conn *sql.Conn
}

func openImportWindowOverlay(ctx context.Context, dir string) (_ *importWindowOverlay, err error) {
	path := filepath.Join(dir, "overlay.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	o := &importWindowOverlay{db: db}
	defer func() {
		if err != nil {
			o.close()
		}
	}()
	o.conn, err = db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	for _, stmt := range []string{
		"PRAGMA journal_mode=OFF", "PRAGMA temp_store=FILE", "PRAGMA page_size=4096", "PRAGMA cache_size=-8192",
		"CREATE TABLE receipts(key BLOB PRIMARY KEY, event_id INTEGER NOT NULL CHECK(event_id>0)) WITHOUT ROWID",
		"CREATE TABLE identities(id TEXT PRIMARY KEY,value BLOB NOT NULL,flags INTEGER NOT NULL) WITHOUT ROWID",
	} {
		if _, err = o.conn.ExecContext(ctx, stmt); err != nil {
			return nil, err
		}
	}
	var pages, pageSize int
	if err = o.conn.QueryRowContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d", maxImportWindowOverlayBytes/4096)).Scan(&pages); err != nil {
		return nil, err
	}
	if err = o.conn.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil {
		return nil, err
	}
	if pages*pageSize != maxImportWindowOverlayBytes {
		return nil, errImportWindowOverlay
	}
	return o, nil
}

func (o *importWindowOverlay) close() {
	if o.conn != nil {
		_ = o.conn.Close()
	}
	_ = o.db.Close()
}

func (o *importWindowOverlay) heads(ctx context.Context, tx *sql.Tx, candidates []ImportCandidate, lookup func([]ImportCandidate) map[string]int64) (map[string]int64, error) {
	index := importReceiptIndex{conn: o.conn}
	known, ok := index.lookup(ctx, candidates)
	if !ok {
		return nil, errImportWindowOverlay
	}
	missing := make([]ImportCandidate, 0, len(candidates))
	for _, c := range candidates {
		if _, found := known[c.Row.Event.UUID]; !found {
			missing = append(missing, c)
		}
	}
	var fromLake map[string]int64
	if lookup != nil {
		fromLake = lookup(missing)
	}
	if fromLake == nil {
		var err error
		fromLake, err = loadNativeImportHeads(ctx, tx, missing)
		if err != nil {
			return nil, err
		}
	}
	maps.Copy(known, fromLake)
	return known, nil
}

const (
	windowProfileDirty = 1 << iota
	windowLinkDirty
	windowPersonDirty
	windowExistingProfile
	windowExistingPerson
)

func overlayIdentityFlags(s *historicalBatchState, id string) int {
	flags := 0
	if s.profiles[id] {
		flags |= windowProfileDirty
	}
	if s.links[id] {
		flags |= windowLinkDirty
	}
	if s.persons[id] {
		flags |= windowPersonDirty
	}
	if s.existingProfiles[id] {
		flags |= windowExistingProfile
	}
	if s.existingPersons[id] {
		flags |= windowExistingPerson
	}
	return flags
}

func addOverlayIdentity(state *historicalBatchState, id string, raw []byte, flags int) error {
	if err := state.retain(8*int64(len(raw)) + int64(len(id)) + 1024); err != nil {
		return err
	}
	var value importer.HistoricalIdentityState
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	state.values[id] = value
	if flags&windowExistingProfile != 0 {
		state.existingProfiles[id] = true
	}
	if flags&windowExistingPerson != 0 {
		state.existingPersons[id] = true
	}
	if flags&windowProfileDirty != 0 {
		state.profiles[id] = true
	}
	if flags&windowLinkDirty != 0 {
		state.links[id] = true
	}
	if flags&windowPersonDirty != 0 {
		state.persons[id] = true
	}
	return nil
}

func (o *importWindowOverlay) identities(ctx context.Context, tx *sql.Tx, candidates []ImportCandidate, known map[string]int64) (*historicalBatchState, error) {
	bounds := importBounds(2)
	_, retained, err := historicalBatchInputsBounded(candidates, bounds)
	if err != nil {
		return nil, err
	}
	eligible := make([]ImportCandidate, 0, len(candidates))
	for _, c := range candidates {
		if known[c.Row.Event.UUID] == 0 && c.InvalidReason == "" {
			eligible = append(eligible, c)
		}
	}
	ids, _, err := historicalBatchInputsBounded(eligible, bounds)
	if err != nil {
		return nil, err
	}
	state, err := loadHistoricalBatchStateRetained(ctx, tx, nil, retained, bounds)
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(ids); start += importOverlayBatch {
		batch := ids[start:min(start+importOverlayBatch, len(ids))]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id
		}
		rows, err := o.conn.QueryContext(ctx, "SELECT id,value,flags FROM identities WHERE id IN ("+strings.Repeat("?,", len(batch)-1)+"?)", args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			var raw []byte
			var flags int
			if err := rows.Scan(&id, &raw, &flags); err != nil {
				rows.Close()
				return nil, err
			}
			// Dirty flags are preserved by the SQLite upsert; only changes
			// in this range need to be rewritten.
			if err := addOverlayIdentity(state, id, raw, flags&(windowExistingProfile|windowExistingPerson)); err != nil {
				rows.Close()
				return nil, err
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}
	var missing []string
	for _, id := range ids {
		if _, ok := state.values[id]; !ok {
			missing = append(missing, id)
		}
	}
	fresh, err := loadHistoricalBatchStateRetained(ctx, tx, missing, state.retained, bounds)
	if err != nil {
		return nil, err
	}
	maps.Copy(fresh.values, state.values)
	maps.Copy(fresh.existingProfiles, state.existingProfiles)
	maps.Copy(fresh.existingPersons, state.existingPersons)
	return fresh, nil
}

func (o *importWindowOverlay) persist(ctx context.Context, accepted []PreparedLakeProjection, state *historicalBatchState) error {
	tx, err := o.conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for start := 0; start < len(accepted); start += importOverlayBatch {
		batch := accepted[start:min(start+importOverlayBatch, len(accepted))]
		args := make([]any, 0, 2*len(batch))
		for _, row := range batch {
			args = append(args, []byte(importReceiptKey(row.projection.UUID)), row.projection.ID)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO receipts VALUES "+strings.Repeat("(?,?),", len(batch)-1)+"(?,?)", args...); err != nil {
			return err
		}
	}
	// Store read-only keys too, including exact absences, so later ranges do
	// not reload pinned identity history. Flags accumulate across ranges.
	stmt, err := tx.PrepareContext(ctx, "INSERT INTO identities VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value, flags=identities.flags|excluded.flags")
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, id := range slices.Sorted(maps.Keys(state.values)) {
		raw, err := json.Marshal(state.values[id])
		if err != nil {
			return err
		}
		if _, err = stmt.ExecContext(ctx, id, raw, overlayIdentityFlags(state, id)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Emit only dirty final values, in bounded key runs. Existing-profile/person
// flags still refer to the pinned history, never an intermediate range value.
func (o *importWindowOverlay) visitDirty(ctx context.Context, visit func(*historicalBatchState) error) error {
	const dirtyMask = windowProfileDirty | windowLinkDirty | windowPersonDirty
	bounds := importBounds(2)
	last := ""
	for {
		// Limit serialized material before decoding. Individual entries have
		// already passed the range reducer's retained-byte bound.
		rows, err := o.conn.QueryContext(ctx, "SELECT id,value,flags FROM identities WHERE id>? AND (flags & ?)!=0 ORDER BY id LIMIT ?", last, dirtyMask, bounds.identityIDs)
		if err != nil {
			return err
		}
		state := &historicalBatchState{values: map[string]importer.HistoricalIdentityState{}, profiles: map[string]bool{}, links: map[string]bool{}, persons: map[string]bool{}, existingProfiles: map[string]bool{}, existingPersons: map[string]bool{}, limit: bounds.retained}
		for rows.Next() {
			var id string
			var raw []byte
			var flags int
			if err = rows.Scan(&id, &raw, &flags); err != nil {
				rows.Close()
				return err
			}
			if len(state.values) > 0 && 8*int64(len(raw))+int64(len(id))+1024 > state.limit-state.retained {
				break
			}
			if err = addOverlayIdentity(state, id, raw, flags); err != nil {
				rows.Close()
				return err
			}
			last = id
		}
		if err = errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if len(state.values) == 0 {
			return nil
		}
		if err = visit(state); err != nil {
			return err
		}
	}
}
