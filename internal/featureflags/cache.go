package featureflags

import (
	"context"
	"database/sql"
	"fmt"
	"hash/maphash"
	"slices"
	"sync"
)

const (
	cacheShards    = 16
	cacheShardSize = 8
)

var cacheHashSeed = maphash.MakeSeed()

// Store reads and updates project feature flags. Its zero value is ready to
// use. Each Store is scoped to one control database.
type Store struct {
	shards [cacheShards]cacheShard
}

type cacheShard struct {
	mu      sync.Mutex
	entries []cacheEntry // Most recently accessed entries come last.
	loading map[string]*cacheLoad
}

type cacheEntry struct {
	project  string
	revision int64
	flags    []Flag
}

type cacheLoad struct {
	revision int64
	done     chan struct{}
	obsolete bool
}

func (s *Store) shard(project string) *cacheShard {
	return &s.shards[maphash.String(cacheHashSeed, project)%cacheShards]
}

// Active returns active flags in key order from a snapshot at least as recent
// as the revision observed by the caller. Revision zero represents an absent
// snapshot. The caller must treat the returned flags as read-only.
func (s *Store) Active(ctx context.Context, db *sql.DB, project string, revision int64) ([]Flag, error) {
	shard := s.shard(project)
	for {
		shard.mu.Lock()
		index := slices.IndexFunc(shard.entries, func(entry cacheEntry) bool { return entry.project == project })
		if index >= 0 {
			entry := shard.entries[index]
			shard.entries = slices.Delete(shard.entries, index, index+1)
			if entry.revision == revision {
				shard.entries = append(shard.entries, entry)
				shard.mu.Unlock()
				return entry.flags, nil
			}
		}

		load := shard.loading[project]
		if load != nil && load.revision != revision {
			// A different observed revision supersedes the in-flight fill.
			load.obsolete = true
		}
		if revision == 0 {
			shard.mu.Unlock()
			return nil, nil
		}
		if load != nil {
			shard.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-load.done:
				continue
			}
		}

		load = &cacheLoad{revision: revision, done: make(chan struct{})}
		if shard.loading == nil {
			shard.loading = make(map[string]*cacheLoad)
		}
		shard.loading[project] = load
		shard.mu.Unlock()

		loadedRevision, flags, err := loadSnapshot(ctx, db, project)
		if err == nil && loadedRevision < revision {
			err = fmt.Errorf("feature flag snapshot for project %q has revision %d, expected at least %d", project, loadedRevision, revision)
		}
		if err == nil {
			flags = slices.DeleteFunc(flags, func(flag Flag) bool { return !flag.Active })
		}

		shard.mu.Lock()
		if err == nil && !load.obsolete {
			if len(shard.entries) == cacheShardSize {
				shard.entries = slices.Delete(shard.entries, 0, 1)
			}
			shard.entries = append(shard.entries, cacheEntry{project: project, revision: loadedRevision, flags: flags})
		}
		delete(shard.loading, project)
		if len(shard.loading) == 0 {
			shard.loading = nil
		}
		close(load.done)
		shard.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return flags, nil
	}
}
