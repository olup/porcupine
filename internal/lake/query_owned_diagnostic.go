package lake

import (
	"cmp"
	"math"
	"slices"
)

// PersonOverrideEntries reports worker-local counts from fresh query-owned
// manifests. Missing projects have no known count. A scrape never hydrates a
// manifest or waits for an override map to be built.
func (s *DuckLakeStore) PersonOverrideEntries() map[string]int {
	if s == nil || s.queryOwned == nil {
		return nil
	}
	cache := s.queryOwned
	if !cache.mu.TryLock() {
		return nil
	}
	manifests := make(map[string]*queryOwnedManifest, len(cache.projects))
	for project, entry := range cache.projects {
		if cache.fresh(entry) && entry.err == nil && entry.manifest != nil {
			manifests[project] = entry.manifest
		}
	}
	cache.mu.Unlock()

	counts := make(map[string]int, len(manifests))
	for project, manifest := range manifests {
		if count, known := manifest.personOverrideEntries(); known {
			counts[project] = count
		}
	}

	// Scanning the immutable files outside the metadata lock keeps capture
	// publication moving. Discard samples whose manifest has been superseded.
	if !cache.mu.TryLock() {
		return nil
	}
	defer cache.mu.Unlock()
	for project := range counts {
		entry := cache.projects[project]
		if !cache.fresh(entry) || entry.err != nil || entry.manifest != manifests[project] {
			delete(counts, project)
		}
	}
	return counts
}

func (m *queryOwnedManifest) personOverrideEntries() (int, bool) {
	if len(m.personIndex) == 0 {
		return 0, false
	}
	oldest, newestLink := int64(math.MaxInt64), int64(0)
	var indexed bool
	for _, file := range m.files {
		switch file.table {
		case "current_events":
			if version, ok := directCompactionPersonVersion(file.path); ok && version >= m.personUnsafeAfter && version <= m.head.snapshot {
				oldest = min(oldest, version)
				indexed = true
			}
		case "identity_links":
			newestLink = max(newestLink, file.begin)
		}
	}
	if !indexed {
		return 0, false
	}
	if newestLink <= oldest {
		return 0, true
	}
	cache := m.personOverrides
	if cache == nil || !cache.mu.TryLock() {
		return 0, false
	}
	defer cache.mu.Unlock()
	if !cache.loaded || !cache.valid {
		return 0, false
	}
	count := len(cache.changes)
	if empty, ok := m.personIndex[""]; ok {
		i, found := slices.BinarySearchFunc(cache.changes, empty, func(change personOverride, target int64) int {
			return cmp.Compare(change.old, target)
		})
		if found && cache.changes[i].final == -1 {
			count--
		}
	}
	return count, true
}
