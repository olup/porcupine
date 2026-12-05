package lake

import (
	"database/sql"
	"maps"
	"slices"
	"time"
)

type queryOwnedDelta struct {
	scope         HostedProjectScope
	before, after directSnapshot
	writes        []directFile
	retired       map[int64]string
}

func (s *DuckLakeStore) publishQueryOwnedDelta(delta queryOwnedDelta) {
	cache := s.queryOwned
	if cache == nil {
		return
	}
	project := delta.scope.Key.ProjectID
	cache.mu.Lock()
	defer cache.mu.Unlock()
	entry := cache.projects[project]
	if entry != nil && entry.head.scope != delta.scope {
		cache.invalidateLocked(project)
		entry = nil
	}
	if job := cache.pending[project]; job != nil && (job.scope != delta.scope || job.snapshot < delta.after.id) {
		job.scope, job.snapshot = delta.scope, delta.after.id
	}
	if entry == nil {
		_, _ = s.queueQueryOwnedHydrationLocked(project, hostedQueryHead{}, nil, time.Time{})
		return
	}
	if entry.head.snapshot >= delta.after.id {
		return
	}
	current := entry.manifest
	if current == nil {
		return
	}
	if !sameQueryOwnedSnapshot(current.head.witness, delta.before) || delta.before.schemaVersion != delta.after.schemaVersion {
		s.rehydrateQueryOwnedDeltaLocked(project, entry)
		return
	}
	next := *current
	next.head.snapshot, next.head.witness = delta.after.id, delta.after
	next.files = maps.Clone(current.files)
	for id := range delta.retired {
		if file, ok := next.files[id]; ok {
			if queryOwnedMarkerTable(file.table) {
				s.rehydrateQueryOwnedDeltaLocked(project, entry)
				return
			}
			next.bytes -= queryOwnedObjectBytes(file.queryOwnedObject)
			for _, ref := range file.deletes {
				next.bytes -= queryOwnedObjectBytes(ref)
			}
			delete(next.files, id)
		}
	}
	c := directCatalog{dataPath: s.Remote.projectPath(project)}
	for i, file := range delta.writes {
		if queryOwnedMarkerTable(file.table.name) {
			s.rehydrateQueryOwnedDeltaLocked(project, entry)
			return
		}
		table, ok := next.tables[file.table.name]
		if !ok {
			continue
		}
		id := delta.before.nextFileID + int64(i)
		obj, err := queryOwnedObjectPath(&c, table, file.path, true, file.size, sql.NullString{}, false)
		if err != nil || file.table.id != table.id || file.table.path != table.path ||
			id >= delta.after.nextFileID || next.files[id].path != "" {
			s.rehydrateQueryOwnedDeltaLocked(project, entry)
			return
		}
		newFile := queryOwnedFile{queryOwnedObject: obj, table: file.table.name, rows: file.rows}
		at := slices.IndexFunc(file.table.columns, func(col directColumn) bool { return col.name == "event_time" })
		if at >= 0 && at < len(file.stats) {
			stat := file.stats[at]
			if stat.min != nil && stat.max != nil {
				newFile.minTime, newFile.maxTime = queryOwnedTimeBounds(*stat.min, *stat.max)
			}
		}
		next.files[id] = newFile
		next.bytes += queryOwnedObjectBytes(obj)
	}
	if len(next.files) > queryOwnedFileLimit || next.bytes > hostedQueryMaxMetadataBytes {
		s.rehydrateQueryOwnedDeltaLocked(project, entry)
		return
	}
	updated := &queryOwnedEntry{head: next.head, manifest: &next, checked: entry.checked}
	_ = cache.publishLocked(project, updated)
}

func (s *DuckLakeStore) rehydrateQueryOwnedDeltaLocked(project string, entry *queryOwnedEntry) {
	delete(s.queryOwned.projects, project)
	_, _ = s.queueQueryOwnedHydrationLocked(project, hostedQueryHead{}, entry, time.Time{})
}
