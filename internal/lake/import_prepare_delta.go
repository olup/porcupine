package lake

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// Keep the metadata work under the writer fence bounded even for a preparation
// whose uploads have not yet been retired by maintenance.
const maxImportCompactionSpan = 128

func sameImportSnapshot(a, b directSnapshot) bool {
	return a.id == b.id && a.schemaVersion == b.schemaVersion && a.nextCatalogID == b.nextCatalogID &&
		a.nextFileID == b.nextFileID && a.time.Equal(b.time)
}

// The caller has already validated the stream scope, fence and unchanged
// logical effect high water mark. This method reads only PostgreSQL metadata;
// it neither restages files nor reads any Parquet objects.
func (p *PreparedImportChunk) catalogForInstall(ctx context.Context, tx *sql.Tx) (*directCatalog, error) {
	c := *p.catalog
	c.tx = tx
	latest, err := c.latest(ctx)
	if err != nil {
		return nil, err
	}
	if sameImportSnapshot(c.snapshot, latest) {
		return &c, nil
	}
	base := c.snapshot
	if latest.id <= base.id || latest.id-base.id > maxImportCompactionSpan ||
		latest.schemaVersion != base.schemaVersion || latest.nextCatalogID != base.nextCatalogID ||
		latest.nextFileID <= base.nextFileID {
		return nil, ErrImportPreparationStale
	}
	for _, d := range p.deletes {
		// Positional delete files encode the old next snapshot, and cannot
		// safely be reused even when their target survived the compaction.
		if !d.wholeFile {
			return nil, ErrImportPreparationStale
		}
	}
	if err := c.proveImportCompactions(ctx, latest); err != nil {
		return nil, err
	}
	current, err := openDirectCatalog(ctx, p.store, p.key.Scope, tx, p.catalog.stats)
	if errors.Is(err, ErrDirectLiveUnsupported) {
		return nil, ErrImportPreparationStale
	}
	if err != nil {
		return nil, err
	}
	if !sameImportSnapshot(current.snapshot, latest) ||
		current.meta != c.meta || current.dataPath != c.dataPath ||
		!maps.EqualFunc(current.tables, c.tables, equalImportTable) {
		return nil, ErrImportPreparationStale
	}
	if err := current.checkImportWholeFileTargets(ctx, p.deletes); err != nil {
		return nil, err
	}
	// The prepared table/column metadata is identical to the current
	// layout. Registration uses the new snapshot and file-ID allocation,
	// merging global statistics against the current catalog at claim time.
	return current, nil
}

func equalImportTable(a, b *directTable) bool {
	return a.id == b.id && a.name == b.name && a.path == b.path &&
		a.year == b.year && a.month == b.month && slices.Equal(a.columns, b.columns)
}

func (c *directCatalog) proveImportCompactions(ctx context.Context, latest directSnapshot) error {
	rows, err := c.query(ctx, c.sql(`
SELECT s.snapshot_id,s.schema_version,s.next_catalog_id,s.next_file_id,s.snapshot_time,
       changes_made,author,commit_message,commit_extra_info IS NULL
FROM meta.ducklake_snapshot s LEFT JOIN meta.ducklake_snapshot_changes ch USING(snapshot_id)
WHERE s.snapshot_id BETWEEN $1 AND $2 ORDER BY s.snapshot_id`), c.snapshot.id, latest.id)
	if err != nil {
		return err
	}
	defer rows.Close()
	prior := c.snapshot
	knownTables := make(map[int64]bool, len(c.tables))
	for _, table := range c.tables {
		knownTables[table.id] = true
	}
	count := int64(0)
	for rows.Next() {
		var snapshot directSnapshot
		var changes, author, message sql.NullString
		var cleared bool
		if err := rows.Scan(&snapshot.id, &snapshot.schemaVersion, &snapshot.nextCatalogID, &snapshot.nextFileID,
			&snapshot.time, &changes, &author, &message, &cleared); err != nil {
			return err
		}
		count++
		if count == 1 {
			// The pinned head must still exist and match exactly.
			if !sameImportSnapshot(snapshot, c.snapshot) {
				return ErrImportPreparationStale
			}
			continue
		}
		if snapshot.id != prior.id+1 || snapshot.schemaVersion != prior.schemaVersion ||
			snapshot.nextCatalogID != prior.nextCatalogID || snapshot.nextFileID <= prior.nextFileID ||
			!cleared || author.String != "porcupine-bookkeeping-v1" || message.String != directCompactionCommitMessage ||
			!directImportMergeChanges(changes.String, knownTables, snapshot.nextFileID-prior.nextFileID) {
			return ErrImportPreparationStale
		}
		prior = snapshot
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != latest.id-c.snapshot.id+1 || !sameImportSnapshot(prior, latest) {
		return ErrImportPreparationStale
	}
	return nil
}

func directImportMergeChanges(changes string, knownTables map[int64]bool, fileCount int64) bool {
	// Match the exact format emitted by directChanges, with one ascending
	// table ID per changed table. Every changed table has at least one
	// replacement output, though multiple units may share a table.
	previous := int64(-1)
	for change := range strings.SplitSeq(changes, ",") {
		rawID, ok := strings.CutPrefix(change, "merge_adjacent:")
		id, err := strconv.ParseInt(rawID, 10, 64)
		if !ok || err != nil || id <= previous || strconv.FormatInt(id, 10) != rawID || !knownTables[id] {
			return false
		}
		previous = id
		fileCount--
		if fileCount < 0 {
			return false
		}
	}
	return previous >= 0
}

func (c *directCatalog) checkImportWholeFileTargets(ctx context.Context, deletes []directDelete) error {
	if len(deletes) == 0 {
		return nil
	}
	targets := make(map[int64]directFile, len(deletes))
	ids := make([]int64, 0, len(deletes))
	for _, d := range deletes {
		if _, duplicate := targets[d.target.id]; duplicate || d.target.table == nil {
			return ErrImportPreparationStale
		}
		targets[d.target.id] = d.target
		ids = append(ids, d.target.id)
	}
	rows, err := c.query(ctx, c.sql(`
SELECT data_file_id,table_id,path,path_is_relative,record_count,file_size_bytes,begin_snapshot,partial_max
FROM meta.ducklake_data_file WHERE data_file_id=ANY($1::bigint[]) AND begin_snapshot<=$2 AND end_snapshot IS NULL`),
		ids, c.snapshot.id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, tableID, count, size, begin int64
		var path string
		var relative bool
		var partialMax sql.NullInt64
		if err := rows.Scan(&id, &tableID, &path, &relative, &count, &size, &begin, &partialMax); err != nil {
			return err
		}
		target, found := targets[id]
		if !found || tableID != target.table.id || path != target.path || count != target.rows ||
			size != target.size || begin != target.begin || partialMax != target.partialMax {
			return ErrImportPreparationStale
		}
		uri, err := c.objectURI(target.table.path, path, relative)
		if err != nil || uri != target.uri {
			return ErrImportPreparationStale
		}
		delete(targets, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(targets) != 0 {
		return ErrImportPreparationStale
	}
	return nil
}
