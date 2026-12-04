package lake

import (
	"database/sql"
	"maps"
	"slices"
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
	current := entry.manifest
	if current == nil || current.head.scope != delta.scope || current.head.snapshot >= delta.after.id {
		return
	}
	if !sameQueryOwnedSnapshot(current.head.witness, delta.before) {
		delete(cache.projects, project)
		cache.invalidations++
		return
	}
	next := *current
	next.head.snapshot, next.head.witness = delta.after.id, delta.after
	next.files = maps.Clone(current.files)
	for id := range delta.retired {
		if file, ok := next.files[id]; ok {
			next.bytes -= queryOwnedObjectBytes(file.queryOwnedObject)
			for _, ref := range file.deletes {
				next.bytes -= queryOwnedObjectBytes(ref)
			}
			delete(next.files, id)
		}
	}
	c := directCatalog{dataPath: s.Remote.projectPath(project)}
	for i, file := range delta.writes {
		table, ok := next.tables[file.table.name]
		if !ok {
			continue
		}
		id := delta.before.nextFileID + int64(i)
		obj, err := queryOwnedObjectPath(&c, table, file.path, true, file.size, sql.NullString{}, false)
		if err != nil || file.table.id != table.id || file.table.path != table.path ||
			id >= delta.after.nextFileID || next.files[id].path != "" {
			delete(cache.projects, project)
			cache.invalidations++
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
	size := next.bytes
	for key, existing := range cache.projects {
		if key != project {
			size += existing.manifest.bytes
		}
	}
	if len(next.files) > queryOwnedFileLimit || next.bytes > hostedQueryMaxMetadataBytes || size > queryOwnedMemoryLimit {
		delete(cache.projects, project)
		cache.invalidations++
		return
	}
	entry.manifest = &next
	cache.projects[project] = entry
}
