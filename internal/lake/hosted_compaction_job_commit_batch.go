package lake

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/olup/porcupine/internal/event"
)

var ErrHostedCompactionLeaseLost = errors.New("hosted compaction job attempt lease is no longer current")

type hostedCompactionInputWitness struct {
	ID          int64           `json:"id"`
	Path        string          `json:"path"`
	Relative    bool            `json:"relative"`
	Rows        int64           `json:"rows"`
	Size        int64           `json:"size"`
	Footer      int64           `json:"footer"`
	Groups      int             `json:"groups"`
	Begin       int64           `json:"begin"`
	RowID       *int64          `json:"row_id"`
	PartialMax  *int64          `json:"partial_max"`
	PartitionID *int64          `json:"partition_id"`
	Partitions  json.RawMessage `json:"partitions"`
}

func compactionInputWitness(f directCompactionInput) (hostedCompactionInputWitness, error) {
	w := hostedCompactionInputWitness{
		ID: f.id, Path: f.path, Relative: f.pathRelative, Rows: f.rows, Size: f.size,
		Footer: f.footer, Groups: f.groups, Begin: f.begin,
		Partitions: json.RawMessage("[]"),
	}
	if f.rowIDStart.Valid {
		w.RowID = &f.rowIDStart.Int64
	}
	if f.partialMax.Valid {
		w.PartialMax = &f.partialMax.Int64
	}
	if f.partitionID.Valid {
		w.PartitionID = &f.partitionID.Int64
	}
	if len(f.partitions) == 2 {
		encoded, err := json.Marshal([]struct {
			Index int    `json:"index"`
			Value string `json:"value"`
		}{{f.table.year.index, f.partitions[0]}, {f.table.month.index, f.partitions[1]}})
		if err != nil {
			return w, err
		}
		w.Partitions = encoded
	}
	return w, nil
}

type hostedCompactionCommitBatch struct {
	Source       string                           `json:"source"`
	Project      string                           `json:"project"`
	Catalog      string                           `json:"catalog"`
	Stream       string                           `json:"stream"`
	JobID        string                           `json:"job_id"`
	JobAttempt   int64                            `json:"job_attempt"`
	LeaseOwner   string                           `json:"lease_owner"`
	ActivityID   string                           `json:"activity_id"`
	ClaimID      string                           `json:"claim_id"`
	UploadID     string                           `json:"upload_id"`
	ObjectPrefix string                           `json:"object_prefix"`
	Nonce        string                           `json:"nonce"`
	DataPath     string                           `json:"data_path"`
	Schema       string                           `json:"schema"`
	Snapshot     int64                            `json:"snapshot"`
	Version      int64                            `json:"schema_version"`
	Columns      json.RawMessage                  `json:"columns"`
	Partitions   json.RawMessage                  `json:"partitions"`
	TableID      int64                            `json:"table_id"`
	Inputs       []hostedCompactionInputWitness   `json:"inputs"`
	Retired      []hostedCompactionRetiredInput   `json:"retired"`
	Output       json.RawMessage                  `json:"output"`
	Keys         []string                         `json:"keys"`
	Changes      string                           `json:"changes"`
	Schedule     []hostedCompactionScheduleResult `json:"schedule"`
	Now          int64                            `json:"now"`
}

type hostedCompactionRetiredInput struct {
	ID   int64  `json:"id"`
	Path string `json:"path"`
}

func (s *DuckLakeStore) prepareHostedCompactionCommitBatch(job HostedCompactionJob, claim hostedGroupedCompactionClaim, p *preparedHostedCompaction) (hostedCompactionCommitBatch, error) {
	if p.catalog == nil || p.catalog.meta != SharedNativeSchema(p.scope.CatalogID) ||
		p.scope.Key.ProjectID != job.ProjectID || claim.ProjectID != job.ProjectID || claim.catalogID != p.scope.CatalogID ||
		len(p.replacements) != 1 || p.upload == nil || p.upload.err != nil ||
		p.upload.intent.AttemptID == "" || job.ActivityID == "" ||
		len(p.catalog.compactionLayoutColumns) == 0 || len(p.catalog.compactionLayoutPartitions) == 0 {
		return hostedCompactionCommitBatch{}, ErrProjectWriteFenceStale
	}
	unit := p.replacements[0]
	if len(unit.inputs) == 0 || len(unit.outputs) == 0 ||
		len(p.upload.intent.Uploaded) != len(unit.outputs) || len(p.upload.files) != len(unit.outputs) {
		return hostedCompactionCommitBatch{}, ErrProjectWriteFenceStale
	}
	table := unit.inputs[0].table
	c := p.catalog
	if table == nil || c.tables[table.name] != table || (table.name != "current_events" && len(unit.inputs) < 2) {
		return hostedCompactionCommitBatch{}, errors.New("invalid direct compaction input table")
	}
	b := hostedCompactionCommitBatch{
		Source: p.scope.Key.SourceID, Project: p.scope.Key.ProjectID, Catalog: p.scope.CatalogID, Stream: p.scope.StreamID,
		JobID: job.ID, JobAttempt: job.Attempt, LeaseOwner: job.LeaseOwner, ActivityID: job.ActivityID,
		ClaimID: claim.ID, UploadID: p.upload.intent.AttemptID, Nonce: event.NewID(),
		DataPath: c.dataPath, Schema: c.meta, Snapshot: c.snapshot.id, Version: c.snapshot.schemaVersion,
		Columns: c.compactionLayoutColumns, Partitions: c.compactionLayoutPartitions, TableID: table.id,
		Changes: strings.Join(directChanges("merge_adjacent:", map[int64]bool{table.id: true}), ","),
	}
	if job.reservation != nil {
		b.ObjectPrefix = job.reservation.ObjectPrefix
		if job.UploadAttempt != b.UploadID || s.validateDirectUploadCleanupPrefix(p.scope, b.ObjectPrefix, b.UploadID) != nil {
			return b, ErrProjectWriteFenceStale
		}
	}
	var count int64
	begin, end := int64(math.MaxInt64), int64(0)
	lastID := int64(-1)
	inputURIs := make(map[string]bool, len(unit.inputs))
	for _, input := range unit.inputs {
		if input.id <= lastID || input.table != table || input.rows <= 0 || input.rows > math.MaxInt64-count ||
			!slices.Equal(unit.inputs[0].partitions, input.partitions) {
			return b, errors.New("invalid direct compaction input set")
		}
		lastID = input.id
		count += input.rows
		begin, end = min(begin, input.begin), max(end, input.schemaSnapshot)
		w, err := compactionInputWitness(input)
		if err != nil {
			return b, err
		}
		inputURIs[input.uri] = true
		b.Inputs = append(b.Inputs, w)
		b.Retired = append(b.Retired, hostedCompactionRetiredInput{input.id, strings.TrimPrefix(input.uri, c.dataPath)})
	}
	var written int64
	seen := make(map[string]bool, len(unit.outputs))
	for _, f := range unit.outputs {
		if f.table != table || f.rows <= 0 || f.rows > count-written || f.size <= 0 || f.footer <= 0 || f.groups <= 0 ||
			len(f.stats) != len(table.columns) || f.rowIDStart.Valid || !f.partialMax.Valid ||
			begin != f.begin || end != f.partialMax.Int64 || !slices.Equal(unit.inputs[0].partitions, f.partitions) ||
			!validDirectCompactionPeriod(f, unit.tier) {
			return b, errors.New("direct compaction output does not match its inputs")
		}
		uri, err := c.objectURI(table.path, f.path, true)
		if err != nil || uri != f.uri || f.path == "" || inputURIs[uri] {
			return b, errors.New("invalid direct compaction output path")
		}
		key, err := s.directUploadKey(p.scope, uri)
		if err != nil || seen[key] || (b.ObjectPrefix != "" && !directUploadPrefixOwns(b.ObjectPrefix, key)) {
			return b, ErrProjectWriteFenceStale
		}
		seen[key] = true
		b.Keys = append(b.Keys, key)
		written += f.rows
	}
	if written != count || !slices.Equal(b.Keys, p.upload.intent.Uploaded) || !slices.Equal(b.Keys, p.upload.intent.Keys) {
		return b, ErrProjectWriteFenceStale
	}
	var err error
	b.Output, err = encodeDirectFiles(0, unit.outputs)
	if err != nil {
		return b, err
	}
	now := time.Now()
	_, schedule := scheduleHostedCompactionResult(context.Background(), now, claim, hostedCompactionOutcome{
		stats: DuckLakeMaintenanceStats{FilesProcessed: int64(len(unit.inputs)), FilesCreated: int64(len(unit.outputs))},
	}, claim.nativePending)
	b.Schedule, b.Now = []hostedCompactionScheduleResult{schedule}, now.UnixMilli()
	return b, nil
}

func (s *DuckLakeStore) commitHostedCompactionJobBatch(ctx context.Context, job HostedCompactionJob,
	claim hostedGroupedCompactionClaim, p *preparedHostedCompaction) (stats DuckLakeMaintenanceStats, err error) {
	b, err := s.prepareHostedCompactionCommitBatch(job, claim, p)
	if err != nil {
		return stats, err
	}
	payload, err := json.Marshal(b)
	if err != nil {
		return stats, err
	}
	ctx, cancel := context.WithTimeout(ctx, directCompactionLockBudget)
	defer cancel()
	started := time.Now()
	defer func() { stats.LockHeldMS = float64(time.Since(started)) / float64(time.Millisecond) }()
	c := p.catalog
	var before, after directSnapshot
	err = s.SharedCatalog.QueryRowContext(ctx, `
SELECT snapshot_id,schema_version,next_catalog_id,next_file_id,snapshot_time,committed_time
FROM pc_native_commit_compaction_job($1::bigint,$2::jsonb,$3::text,$4::text,$5::text,$6::text,$7::text,$8::text,$9::text,$10::text,$11::text,$12::bigint,$13::bigint,$14::bigint,$15::bigint)`,
		pgx.QueryExecModeExec, projectAdvisoryKey(p.scope.Key), string(payload),
		c.sql(directCompactionCatalogOptionsSQL), c.sql(directCatalogLayoutSQL("$1", "")),
		c.sql(hostedCompactionInputWitnessSQL), c.sql(directSnapshotHeadSQL+directSnapshotInsertSQL+",snapshot_time"),
		c.sql(hostedCompactionSnapshotChangeSQL), c.sql(directCompactionRetireSQL),
		c.sql(directCompactionRegisterSQL), c.sql(directCompactionTableStatsSQL), finishHostedCompactionGroupSQL,
		int64(hostedCompactionTierOneFiles), int64(hostedCompactionGroupBytes),
		hostedCompactionDispatchSpread.Milliseconds(), hostedCompactionTierOneAge.Milliseconds(),
	).Scan(&before.id, &before.schemaVersion, &before.nextCatalogID, &before.nextFileID, &before.time, &after.time)
	if err != nil {
		return stats, hostedCompactionCommitBatchError(err)
	}
	after.id, after.schemaVersion, after.nextCatalogID, after.nextFileID = before.id+1, before.schemaVersion, before.nextCatalogID, before.nextFileID+int64(len(b.Keys))
	retired := make(map[int64]string, len(b.Retired))
	for _, r := range b.Retired {
		retired[r.ID] = r.Path
	}
	s.publishQueryOwnedDelta(queryOwnedDelta{scope: p.scope, before: before, after: after, writes: p.replacements[0].outputs, retired: retired})
	stats.FilesProcessed, stats.FilesCreated, stats.Completed, stats.More = int64(len(b.Inputs)), int64(len(b.Keys)), true, true
	for _, input := range b.Inputs {
		stats.RowsCompacted += input.Rows
	}
	stats.CompletedByJobCommit = true
	return stats, nil
}

func hostedCompactionCommitBatchError(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "PCJ01", "55P03":
			return ErrProjectWriteBusy
		case "PCJ02":
			return ErrProjectWriteFenceStale
		case "PCJ03":
			return ErrHostedCompactionLeaseLost
		case "PCJ04":
			return ErrHostedCompactionConflict
		case "PCJ05":
			return ErrDirectLiveUnsupported
		}
	}
	return directSnapshotWriteError(err)
}

const hostedCompactionInputWitnessSQL = `
SELECT jsonb_agg(jsonb_build_object('id',id,'path',path,'relative',relative,'rows',record_count,'size',file_size,
 'footer',coalesce(footer,0),'groups',coalesce(row_group_count,0),'begin',begin_snapshot,'row_id',row_id,
 'partial_max',partial_max,'partition_id',partition_id,'partitions',partitions::jsonb) ORDER BY id)
FROM (` + directCompactionInputsSQL + `) AS q(id,path,relative,record_count,file_size,footer,row_group_count,begin_snapshot,row_id,partial_max,partition_id,
 format,encryption,mapping,file_order,partitions,has_deletes,sorted)
WHERE NOT has_deletes AND NOT sorted AND format='parquet' AND encryption IS NULL AND mapping IS NULL AND file_order IS NULL`

const hostedCompactionSnapshotChangeSQL = `
WITH changed AS (
 INSERT INTO meta.ducklake_snapshot_changes(snapshot_id,changes_made,author,commit_message,commit_extra_info)
 VALUES($1,$2,'porcupine-bookkeeping-v1','` + directCompactionCommitMessage + `',$3::text)
 RETURNING snapshot_id
), notice AS (
 SELECT json_build_array(($3::text)::jsonb->>'source',($3::text)::jsonb->>'project',
  ($3::text)::jsonb->>'catalog',($3::text)::jsonb->>'stream',snapshot_id,'compaction')::text AS payload
 FROM changed
)
SELECT pg_notify('pc_native_query_head',payload) FROM notice WHERE octet_length(payload)<8000`

// A volatile function keeps each internal command on the current read-committed
// snapshot, after the project advisory and tenant/project row locks are taken.
// One implicit transaction consumes both the object ledger and queue lease;
// a late validation or completion failure rolls back all catalog writes.
const hostedCompactionCommitBatchRegistryStep = `
CREATE FUNCTION pc_native_commit_compaction_job(
 project_lock bigint, b jsonb, options_sql text, layout_sql text, inputs_sql text,
 snapshot_sql text, change_sql text, retire_sql text, register_sql text, stats_sql text,
 schedule_sql text, tier_files bigint, group_bytes bigint, spread_ms bigint, age_ms bigint
) RETURNS TABLE(snapshot_id bigint,schema_version bigint,next_catalog_id bigint,next_file_id bigint,
 snapshot_time timestamptz,committed_time timestamptz)
LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $$
DECLARE
 src text := b->>'source';
 project text := b->>'project';
 catalog text := b->>'catalog';
 stream text := b->>'stream';
 job text := b->>'job_id';
 leased_attempt bigint := (b->>'job_attempt')::bigint;
 owner text := b->>'lease_owner';
 tab bigint := (b->>'table_id')::bigint;
 keys text[] := ARRAY(SELECT jsonb_array_elements_text(b->'keys'));
 ids bigint[] := ARRAY(SELECT (i->>'id')::bigint FROM jsonb_array_elements(b->'inputs') i);
 catalog_version text;
 data_path text;
 encrypted text;
 inlining text;
 unsupported boolean;
 cols jsonb;
 parts jsonb;
 inlined boolean;
 witness jsonb;
 changed bigint;
 committed_id bigint;
 epoch bigint;
 gen bigint;
 high bigint;
 output jsonb;
BEGIN
 IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
  RAISE EXCEPTION 'compaction job requires read committed isolation' USING ERRCODE='PCJ02';
 END IF;
 PERFORM set_config('lock_timeout','250ms',true);
 IF NOT pg_try_advisory_xact_lock(project_lock) THEN
  RAISE EXCEPTION 'compaction project write fence busy' USING ERRCODE='PCJ01';
 END IF;
 IF NOT coalesce(project=ANY(lock_hosted_direct_projects(ARRAY[project])),false) THEN
  RAISE EXCEPTION 'compaction project control busy' USING ERRCODE='PCJ01';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM projects p WHERE p.id=project
  AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
  AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=p.tenant_id)) THEN
  RAISE EXCEPTION 'compaction project fenced' USING ERRCODE='PCJ02';
 END IF;
 PERFORM 1 FROM hosted_jobs j WHERE j.id=job AND j.project_id=project AND j.kind='compact'
  AND j.attempt=leased_attempt AND j.lease_owner=owner AND j.state='running' AND j.lease_expires_at>clock_timestamp()
  AND EXISTS(SELECT 1 FROM hosted_worker_incarnations w WHERE w.incarnation_id=owner AND w.expires_at>clock_timestamp())
  FOR UPDATE OF j;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'compaction job lease lost' USING ERRCODE='PCJ03';
 END IF;
 PERFORM 1 FROM pc_native_projects p JOIN pc_native_hosted_streams h USING(source_id,project_id)
  WHERE p.source_id=src AND p.project_id=project AND p.catalog_id=catalog AND p.ready=1 AND p.deleted=0
   AND h.catalog_id=catalog AND h.stream_id=stream AND h.identity_ready AND h.state='open'
   AND NOT p.direct_uploads_sealed
   AND NOT EXISTS(SELECT 1 FROM pc_native_hosted_deletion d WHERE d.source_id=src AND d.project_id=project)
  FOR UPDATE OF p;
 IF NOT FOUND OR b->>'schema' IS DISTINCT FROM 'pc_lake_' || replace(catalog,'-','') THEN
  RAISE EXCEPTION 'compaction native project fenced' USING ERRCODE='PCJ02';
 END IF;
 PERFORM 1 FROM pg_sequences WHERE schemaname=current_schema()
  AND sequencename='shared_native_write_epoch' AND increment_by=1 AND cache_size=1 AND NOT cycle;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'invalid project write epoch sequence' USING ERRCODE='PCJ02';
 END IF;
 epoch := nextval('shared_native_write_epoch');

 EXECUTE options_sql INTO catalog_version,data_path,encrypted,inlining,unsupported;
 IF catalog_version IS DISTINCT FROM '1.1' OR data_path IS DISTINCT FROM b->>'data_path'
  OR encrypted IS DISTINCT FROM 'false' OR inlining IS DISTINCT FROM '0' OR unsupported IS DISTINCT FROM false THEN
  RAISE EXCEPTION 'compaction catalog options changed' USING ERRCODE='PCJ05';
 END IF;
 EXECUTE layout_sql INTO snapshot_id,schema_version,next_catalog_id,next_file_id,snapshot_time,cols,parts,inlined
  USING b->>'schema';
 IF cardinality(keys)<1 OR cardinality(keys)<>jsonb_array_length(b->'output')
  OR cardinality(keys)<>(SELECT count(DISTINCT key) FROM unnest(keys) key) THEN
  RAISE EXCEPTION 'invalid compaction output inventory' USING ERRCODE='PCJ02';
 END IF;
 IF snapshot_id IS NULL OR snapshot_id<(b->>'snapshot')::bigint OR schema_version IS DISTINCT FROM (b->>'schema_version')::bigint
  OR next_catalog_id IS NULL OR next_catalog_id<1 OR next_file_id IS NULL OR next_file_id<0 OR snapshot_time IS NULL
  OR cols IS DISTINCT FROM b->'columns' OR parts IS DISTINCT FROM b->'partitions' OR inlined IS DISTINCT FROM false THEN
  RAISE EXCEPTION 'compaction catalog layout changed' USING ERRCODE='PCJ04';
 END IF;
 EXECUTE inputs_sql INTO witness USING snapshot_id,tab,ids;
 IF witness IS DISTINCT FROM b->'inputs' THEN
  RAISE EXCEPTION 'compaction input files changed' USING ERRCODE='PCJ04';
 END IF;

 -- Advancing the fence does not acknowledge pending live effects. The standard
 -- hosted bookkeeping snapshot trigger sees the updated generation and high.
 UPDATE pc_native_hosted_streams h SET fence_epoch=epoch,fence_nonce=b->>'nonce',generation=h.generation+1
  WHERE h.source_id=src AND h.project_id=project AND h.catalog_id=catalog AND h.stream_id=stream
   AND h.state='open' AND h.identity_ready AND h.fence_epoch<epoch
  RETURNING h.generation,h.next_effect_seq INTO gen,high;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'compaction stream fence changed' USING ERRCODE='PCJ02';
 END IF;
 EXECUTE snapshot_sql INTO committed_id,committed_time USING snapshot_id,schema_version,next_catalog_id,next_file_id,
  snapshot_time,next_file_id+cardinality(keys);
 IF committed_id IS NULL THEN
  RAISE EXCEPTION 'compaction snapshot head changed' USING ERRCODE='PCJ04';
 END IF;
 EXECUTE change_sql USING committed_id,b->>'changes',jsonb_build_object(
  'source',src,'project',project,'catalog',catalog,'stream',stream,'epoch',epoch,'nonce',b->>'nonce',
  'generation',gen,'high',high,'checkpointed',false)::text;
 EXECUTE retire_sql USING b->'retired';
 GET DIAGNOSTICS changed = ROW_COUNT;
 IF changed<>cardinality(ids) THEN
  RAISE EXCEPTION 'compaction input retirement changed' USING ERRCODE='PCJ04';
 END IF;
 SELECT jsonb_agg(jsonb_set(f,'{data_file_id}',to_jsonb(next_file_id+n-1)) ORDER BY n)
  INTO output FROM jsonb_array_elements(b->'output') WITH ORDINALITY AS files(f,n);
 EXECUTE register_sql USING output;
 EXECUTE stats_sql USING ARRAY[tab];
 GET DIAGNOSTICS changed = ROW_COUNT;
 IF changed<>1 THEN
  RAISE EXCEPTION 'compaction table statistics changed' USING ERRCODE='PCJ04';
 END IF;
 DELETE FROM pc_native_direct_uploads u
  WHERE u.source_id=src AND u.project_id=project AND u.stream_id=stream AND u.catalog_id=catalog
   AND u.job_id=job AND u.job_attempt=leased_attempt AND u.attempt_id=b->>'upload_id' AND NOT u.retired
   AND u.state='started' AND (
    (coalesce(b->>'object_prefix','')<>'' AND u.object_prefix AND u.object_key=b->>'object_prefix'
      AND NOT EXISTS(SELECT 1 FROM unnest(keys) key
       WHERE left(key,length(u.object_key))<>u.object_key OR key=u.object_key))
    OR (coalesce(b->>'object_prefix','')='' AND NOT u.object_prefix AND u.object_key=ANY(keys)));
 GET DIAGNOSTICS changed = ROW_COUNT;
 IF changed<>(CASE WHEN coalesce(b->>'object_prefix','')<>'' THEN 1 ELSE cardinality(keys) END) THEN
  RAISE EXCEPTION 'compaction upload ledger changed' USING ERRCODE='PCJ02';
 END IF;
 EXECUTE schedule_sql USING src,b->>'claim_id',b->'schedule',(b->>'now')::bigint,tier_files,group_bytes,spread_ms,age_ms;
 GET DIAGNOSTICS changed = ROW_COUNT;
 IF changed<>1 THEN
  RAISE EXCEPTION 'compaction schedule claim changed' USING ERRCODE='PCJ03';
 END IF;
 UPDATE hosted_jobs j SET state='done',lease_owner=NULL,lease_expires_at=NULL,finished_at=clock_timestamp(),
  output_manifest=jsonb_build_object('snapshot',committed_id,'objects',keys,'input_file_ids',ids)::text
  WHERE j.id=job AND j.project_id=project AND j.kind='compact'
   AND j.attempt=leased_attempt AND j.lease_owner=owner AND j.state='running' AND j.lease_expires_at>clock_timestamp()
   AND EXISTS(SELECT 1 FROM hosted_worker_incarnations w WHERE w.incarnation_id=owner AND w.expires_at>clock_timestamp());
 IF NOT FOUND THEN
  RAISE EXCEPTION 'compaction job completion lease lost' USING ERRCODE='PCJ03';
 END IF;
 DELETE FROM hosted_project_activity a WHERE a.project_id=project AND a.activity_id=b->>'activity_id' AND a.incarnation_id=owner;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'compaction job activity lost' USING ERRCODE='PCJ03';
 END IF;
 RETURN NEXT;
END $$;`
