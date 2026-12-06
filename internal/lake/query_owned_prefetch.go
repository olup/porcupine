package lake

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	queryPrefetchMembershipInterval = 5 * time.Second
	queryPrefetchQueueSize          = 64
	queryPrefetchFileLimit          = 256
	queryPrefetchBytes              = 64 << 20
	queryPrefetchTimeout            = 10 * time.Second
)

// QueryWorkerLease is a query-serving process's live incarnation. Expires
// should use a conservative local deadline derived from the registry's clock.
type QueryWorkerLease struct {
	Incarnation string
	Expires     time.Time
}

// PreferredQueryWorker implements highest-random-weight routing using the
// canonical project ID and registered worker incarnation ID. It is a cache
// preference only: it neither assigns ownership nor authorizes operations.
func PreferredQueryWorker(project string, workers []QueryWorkerLease, now time.Time) string {
	var preferred string
	var best uint64
	for _, worker := range workers {
		if worker.Incarnation == "" || !now.Before(worker.Expires) {
			continue
		}
		sum := sha256.Sum256([]byte(project + "\x00" + worker.Incarnation))
		score := binary.BigEndian.Uint64(sum[:8])
		if preferred == "" || score > best || score == best && worker.Incarnation < preferred {
			preferred, best = worker.Incarnation, score
		}
	}
	return preferred
}

type queryOwnedCompactionNotice struct {
	scope    HostedProjectScope
	snapshot int64
}

type queryOwnedPrefetch struct {
	notices chan queryOwnedCompactionNotice
}

// StartQueryPrefetch registers the hosted serving worker's optional speculative
// reader. Membership is refreshed in the background, never by capture or query
// requests. runIfIdle owns admission, cancellation, and project activity for
// the callback; it must not run the callback if the project is fenced.
func (s *DuckLakeStore) StartQueryPrefetch(
	membership func(context.Context) ([]QueryWorkerLease, error),
	current func() string,
	runIfIdle func(context.Context, HostedProjectScope, func(context.Context)),
) context.CancelFunc {
	cache := s.queryOwned
	if cache == nil {
		return func() {}
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.ctx.Err() != nil || cache.filePrefetch.Load() != nil {
		return func() {}
	}
	ctx, stop := context.WithCancel(cache.ctx)
	p := &queryOwnedPrefetch{notices: make(chan queryOwnedCompactionNotice, queryPrefetchQueueSize)}
	cache.filePrefetch.Store(p)
	cache.workers.Add(1)
	go func() {
		defer cache.workers.Done()
		p.run(ctx, membership, current, func(ctx context.Context, notice queryOwnedCompactionNotice, preferred func() bool) {
			runIfIdle(ctx, notice.scope, func(work context.Context) {
				s.prefetchCompactionFiles(work, notice, preferred)
			})
		})
	}()
	return stop
}

func (p *queryOwnedPrefetch) offer(notice queryOwnedCompactionNotice) {
	select {
	case p.notices <- notice:
	default:
	}
}

func (p *queryOwnedPrefetch) run(ctx context.Context,
	membership func(context.Context) ([]QueryWorkerLease, error), current func() string,
	run func(context.Context, queryOwnedCompactionNotice, func() bool),
) {
	ticker := time.NewTicker(queryPrefetchMembershipInterval)
	defer ticker.Stop()
	var workers []QueryWorkerLease
	var checked time.Time
	refresh := func() {
		bounded, cancel := context.WithTimeout(ctx, queryPrefetchMembershipInterval)
		defer cancel()
		checked = time.Now()
		inventory, err := membership(bounded)
		if err != nil {
			workers = nil
			return
		}
		workers = inventory
	}
	refresh()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if time.Since(checked) >= queryPrefetchMembershipInterval {
				refresh()
			}
		case notice := <-p.notices:
			if time.Since(checked) >= queryPrefetchMembershipInterval {
				refresh()
			}
			incarnation := current()
			preferred := func() bool {
				now := time.Now()
				return ctx.Err() == nil && now.Sub(checked) < 2*queryPrefetchMembershipInterval &&
					incarnation != "" && current() == incarnation &&
					PreferredQueryWorker(notice.scope.Key.ProjectID, workers, now) == incarnation
			}
			if !preferred() {
				continue
			}
			bounded, cancel := context.WithTimeout(ctx, queryPrefetchTimeout)
			run(bounded, notice, preferred)
			cancel()
		}
	}
}

// The notice is only a hint. Read back the compacted files from the live
// catalog at that commit, not an object path supplied by the notification.
// Compaction preserves historical row visibility in begin_snapshot; the new
// files are identified by the consecutive snapshot allocator bounds instead.
// A superseded compaction needs no warming. The read returns before S3 work.
func (s *DuckLakeStore) queryPrefetchObjects(ctx context.Context, notice queryOwnedCompactionNotice) ([]queryOwnedObject, error) {
	scope := notice.scope
	registry := s.registry.(*postgresNativeRegistry)
	if scope.Key.SourceID != registry.source || scope.Key.ProjectID == "" || scope.StreamID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || notice.snapshot < 0 {
		return nil, ErrProjectWriteFenceStale
	}
	c := directCatalog{meta: SharedNativeSchema(scope.CatalogID), dataPath: s.Remote.projectPath(scope.Key.ProjectID)}
	bounded, cancel := registry.metadataContext(ctx)
	defer cancel()
	rows, err := s.SharedCatalog.QueryContext(bounded, c.sql(`
SELECT d.path,d.path_is_relative,d.file_size_bytes,d.encryption_key,
       t.path,t.path_is_relative,s.path,s.path_is_relative
FROM meta.ducklake_snapshot snap
JOIN meta.ducklake_snapshot prior ON prior.snapshot_id=snap.snapshot_id-1
JOIN meta.ducklake_data_file d ON d.data_file_id>=prior.next_file_id AND d.data_file_id<snap.next_file_id
JOIN meta.ducklake_snapshot_changes ch ON ch.snapshot_id=snap.snapshot_id
JOIN meta.ducklake_table t ON t.table_id=d.table_id AND t.end_snapshot IS NULL
JOIN meta.ducklake_schema s ON s.schema_id=t.schema_id AND s.end_snapshot IS NULL
WHERE snap.snapshot_id=$5 AND d.end_snapshot IS NULL AND d.file_format='parquet'
  AND ch.author='porcupine-bookkeeping-v1' AND ch.commit_message='`+directCompactionCommitMessage+`'
  AND s.schema_name='main' AND t.table_name IN ('current_events','identity_links','identity_profiles')
  AND EXISTS (
    SELECT 1 FROM pc_native_hosted_streams h JOIN pc_native_projects p USING(source_id,project_id,catalog_id)
    JOIN pc_native_sources n USING(source_id)
    WHERE h.source_id=$1 AND h.project_id=$2 AND h.catalog_id=$3 AND h.stream_id=$4
      AND h.state='open' AND h.identity_ready AND p.ready=1 AND p.deleted=0
      AND n.fingerprint=$6 AND n.encrypted=$7
  )
  AND EXISTS (SELECT 1 FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_path' AND value=$8)
ORDER BY d.data_file_id LIMIT $9`), pgx.QueryExecModeExec, scope.Key.SourceID, scope.Key.ProjectID,
		scope.CatalogID, scope.StreamID, notice.snapshot, registry.fingerprint, s.Config.Encrypted, c.dataPath, queryPrefetchFileLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var objects []queryOwnedObject
	for rows.Next() {
		var name, tablePath, schemaPath string
		var relative, tableRelative, schemaRelative bool
		var size int64
		var key sql.NullString
		if err := rows.Scan(&name, &relative, &size, &key, &tablePath, &tableRelative, &schemaPath, &schemaRelative); err != nil {
			return nil, err
		}
		schemaURI, err := c.objectURI(c.dataPath, schemaPath, schemaRelative)
		if err != nil {
			return nil, err
		}
		tableURI, err := c.objectURI(schemaURI, tablePath, tableRelative)
		if err != nil {
			return nil, err
		}
		obj, err := queryOwnedObjectPath(&c, queryOwnedTable{path: tableURI}, name, relative, size, key, s.Config.Encrypted)
		if err != nil {
			return nil, err
		}
		objects = append(objects, obj)
	}
	return objects, rows.Err()
}

func (s *DuckLakeStore) prefetchCompactionFiles(ctx context.Context, notice queryOwnedCompactionNotice, preferred func() bool) {
	objects, err := s.queryPrefetchObjects(ctx, notice)
	if err != nil {
		return
	}
	cache := s.queryParquet
	var warmed int64
	for _, obj := range objects {
		if ctx.Err() != nil || !preferred() || warmed >= queryPrefetchBytes {
			return
		}
		key := hostedQueryParquetKey{catalogID: notice.scope.CatalogID, stream: notice.scope.StreamID,
			object: cache.remote.ProjectPrefix(notice.scope.Key.ProjectID) + obj.path}
		size := obj.size
		if size > hostedQueryParquetObjectLimit || size > cache.maxBytes || size > queryPrefetchBytes-warmed {
			// Without an actual query's projection only the Parquet footer is
			// known to be useful. Do not fetch unrelated column chunks.
			key.objectSize = obj.size
			key = cache.ownedBlock(key, size-1)
			size = key.rangeSize
		}
		if size > queryPrefetchBytes-warmed {
			return
		}
		cache.downloadPrefetch(ctx, key, size)
		warmed += size
	}
}

// HostedQueryPrefetchStats returns process-lifetime successful speculative
// cache publications. Foreground and canceled partial downloads are excluded.
func (s *DuckLakeStore) HostedQueryPrefetchStats() (objects, bytes uint64) {
	if s == nil || s.queryParquet == nil {
		return 0, 0
	}
	return s.queryParquet.prefetchedObjects.Load(), s.queryParquet.prefetchedBytes.Load()
}
