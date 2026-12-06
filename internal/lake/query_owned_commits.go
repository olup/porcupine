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

// A committed change without an exact file delta needs a new manifest. Clear
// the old entry and supersede any pre-commit read before releasing the writer.
func (s *DuckLakeStore) refreshQueryOwnedAfterCommit(scope HostedProjectScope) {
	cache := s.queryOwned
	if cache == nil {
		return
	}
	project := scope.Key.ProjectID
	cache.mu.Lock()
	defer cache.mu.Unlock()
	previous := cache.projects[project]
	if previous == nil && cache.pending[project] == nil {
		return
	}
	cache.invalidateLocked(project)
	if job, err := s.queueQueryOwnedHydrationLocked(project, hostedQueryHead{}, previous, time.Time{}); err == nil {
		job.scope = scope
	}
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
	if entry == nil && cache.pending[project] == nil {
		return
	}
	if entry != nil && entry.head.scope != delta.scope {
		cache.invalidateLocked(project)
		entry = nil
	}
	cache.noteQueryOwnedDeltaLocked(project, delta)
	if entry == nil {
		s.rehydrateQueryOwnedDeltaLocked(delta, nil)
		return
	}
	if entry.head.snapshot >= delta.after.id {
		return
	}
	current := entry.manifest
	if current == nil {
		s.rehydrateQueryOwnedDeltaLocked(delta, entry)
		return
	}
	if !sameQueryOwnedSnapshot(current.head.witness, delta.before) || delta.before.schemaVersion != delta.after.schemaVersion {
		s.rehydrateQueryOwnedDeltaLocked(delta, entry)
		return
	}
	next := *current
	next.head.snapshot, next.head.witness = delta.after.id, delta.after
	next.files = maps.Clone(current.files)
	for id := range delta.retired {
		if file, ok := next.files[id]; ok {
			if queryOwnedMarkerTable(file.table) || file.table == "identity_links" && current.personIndex != nil {
				s.rehydrateQueryOwnedDeltaLocked(delta, entry)
				return
			}
			next.bytes -= file.metadataBytes()
			for _, ref := range file.deletes {
				next.bytes -= queryOwnedObjectBytes(ref)
			}
			delete(next.files, id)
		}
	}
	c := directCatalog{dataPath: s.Remote.projectPath(project)}
	for i, file := range delta.writes {
		if queryOwnedMarkerTable(file.table.name) {
			s.rehydrateQueryOwnedDeltaLocked(delta, entry)
			return
		}
		if file.table.name == "identity_links" {
			next.personOverrides = &personOverrideCache{}
		}
		if file.table.name == "current_events" {
			if _, indexed := directCompactionPersonVersion(file.path); indexed {
				// Compaction may have allocated new IDs. Reload the
				// dictionary before publishing the new files.
				s.rehydrateQueryOwnedDeltaLocked(delta, entry)
				return
			}
		}
		table, ok := next.tables[file.table.name]
		if !ok {
			continue
		}
		id := delta.before.nextFileID + int64(i)
		obj, err := queryOwnedObjectPath(&c, table, file.path, true, file.size, sql.NullString{}, false)
		if err != nil || file.table.id != table.id || file.table.path != table.path ||
			id >= delta.after.nextFileID || next.files[id].path != "" {
			s.rehydrateQueryOwnedDeltaLocked(delta, entry)
			return
		}
		newFile := queryOwnedFile{queryOwnedObject: obj, table: file.table.name, rows: file.rows, begin: delta.after.id}
		at := slices.IndexFunc(file.table.columns, func(col directColumn) bool { return col.name == "event_time" })
		if at >= 0 && at < len(file.stats) {
			stat := file.stats[at]
			if stat.min != nil && stat.max != nil {
				newFile.minTime, newFile.maxTime = queryOwnedTimeBounds(*stat.min, *stat.max)
			}
		}
		if newFile.table == "current_events" {
			at = slices.IndexFunc(file.table.columns, func(col directColumn) bool { return col.name == "event" && col.kind == "varchar" })
			if at >= 0 && at < len(file.stats) {
				stat := file.stats[at]
				if !stat.unknown && stat.min != nil && stat.max != nil {
					newFile.eventBounds = exactQueryOwnedEventBounds(*stat.min, *stat.max)
				}
			}
		}
		next.files[id] = newFile
		next.bytes += newFile.metadataBytes()
	}
	if len(next.files) > queryOwnedFileLimit || next.bytes > hostedQueryMaxMetadataBytes {
		s.rehydrateQueryOwnedDeltaLocked(delta, entry)
		return
	}
	updated := &queryOwnedEntry{head: next.head, manifest: &next, checked: entry.checked, requiredSnapshot: entry.requiredSnapshot}
	_ = cache.publishLocked(project, updated)
}

func (c *queryOwnedMetadata) noteQueryOwnedDeltaLocked(project string, delta queryOwnedDelta) {
	if job := c.pending[project]; job != nil && (job.scope != delta.scope || job.snapshot < delta.after.id) {
		job.scope, job.snapshot = delta.scope, delta.after.id
	}
}

func (s *DuckLakeStore) rehydrateQueryOwnedDeltaLocked(delta queryOwnedDelta, entry *queryOwnedEntry) {
	cache := s.queryOwned
	project := delta.scope.Key.ProjectID
	delete(cache.projects, project)
	_, _ = s.queueQueryOwnedHydrationLocked(project, hostedQueryHead{}, entry, time.Time{})
	cache.noteQueryOwnedDeltaLocked(project, delta)
}
