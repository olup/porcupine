package lake

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrDirectLiveTrainFallback allows an exceptional member to use the
	// original writer after the train releases its activity and tenure.
	ErrDirectLiveTrainFallback = errors.New("hosted direct train requires the existing writer")
	// ErrDirectLiveTrainFenced means the project was fenced after reservation.
	ErrDirectLiveTrainFenced = errors.New("hosted direct train project fenced")
)

type directLiveTrainCommit struct {
	Project         string                 `json:"project"`
	Ticket          string                 `json:"ticket"`
	Tenant          string                 `json:"tenant"`
	Settlement      *directUploadIntent    `json:"settlement,omitempty"`
	MutationSQL     string                 `json:"mutation_sql,omitempty"`
	MutationArgs    []any                  `json:"mutation_args,omitempty"`
	ExpectedObjects int                    `json:"expected_objects"`
	Publication     *DirectLivePublication `json:"publication,omitempty"`
}

// FinishDirectLiveTrain settles upload outcomes, commits ready members and
// returns every reservation in one implicit PostgreSQL transaction.
func (s *DuckLakeStore) commitDirectLiveTrain(ctx context.Context, group *ProjectWriteGroup, prepared []*directPreparedLive, stats *DirectLiveCycleStats, publish func(NativeCommitEvidence) (DirectLivePublication, error)) error {
	ctx, cancel := context.WithTimeout(ctx, directLiveCommitTimeout)
	defer cancel()
	started := time.Now()

	byKey := make(map[ProjectWriteKey]*directPreparedLive, len(prepared))
	for _, p := range prepared {
		byKey[p.fence.Key] = p
	}
	commits := make([]directLiveTrainCommit, 0, len(group.train.members))
	writing := make(map[string]*directPreparedLive, len(prepared))
	for key, m := range group.train.members {
		req := group.train.requests[key]
		commit := directLiveTrainCommit{Project: key.ProjectID, Ticket: req.Ticket, Tenant: m.Tenant}
		if m.attempt != "" {
			high, low := m.Session.lockParts()
			intent := &directUploadIntent{ProjectID: key.ProjectID, CatalogID: m.Scope.CatalogID, StreamID: m.Scope.StreamID,
				Epoch: m.Session.epoch, Nonce: m.Session.acquisition, AttemptID: m.attempt, PID: group.pid, LockHigh: high, LockLow: low}
			p := byKey[key]
			if p == nil || p.trainUpload == nil {
				intent.Pending = req.Keys
			} else {
				intent.Uploaded, intent.Pending = p.trainUpload.intent.Uploaded, p.trainUpload.intent.Pending
			}
			commit.Settlement = intent
			if p != nil && p.outcome.Err == nil && p.outcome.Result == nil {
				p.outcome.Err = context.Cause(p.ctx)
				if p.outcome.Err == nil {
					switch {
					case p.duplicateFingerprint != "", publish == nil, p.trainUpload == nil,
						p.catalog.preparedLiveStats == nil, len(p.deletes) != 0:
						p.outcome.Err = ErrDirectLiveTrainFallback
					default:
						mutation, count, err := prepareDirectLiveFileMutation(p)
						if err == nil {
							var publication DirectLivePublication
							publication, err = publish(p.evidence)
							if err == nil && publication.CheckpointCount != 1 {
								err = ErrDirectLiveTrainFallback
							}
							if err == nil {
								mutation.queryOwnedTime = s.queryOwned != nil
								query := directLiveMutationSQL(p, p.catalog.snapshot.id+1, &mutation)
								commit.MutationSQL = "WITH " + query.ctes + " SELECT * FROM (SELECT " + query.result +
									") result(scope_id,uploaded,claimed)"
								commit.MutationArgs, commit.ExpectedObjects = query.args, int(count)
								commit.Publication = &publication
								writing[key.ProjectID] = p
							}
						}
						p.outcome.Err = err
					}
				}
			}
		}
		commits = append(commits, commit)
	}
	payload, err := json.Marshal(commits)
	if err != nil {
		return err
	}
	var raw []byte
	var commitTime time.Time
	const statement = `SELECT commit_hosted_direct_train($1::jsonb,$2::integer,$3::bigint[],$4::jsonb,$5::text,$6::text)`
	query, values := statement, []any{&raw}
	if s.queryOwned != nil {
		// The pinned statement time is also written into each claimed snapshot
		// so its exact witness is available without a second exchange.
		query += ",statement_timestamp()"
		values = append(values, &commitTime)
	}
	group.operations.Lock()
	stats.AttemptedPGStatements++
	err = group.conn.QueryRowContext(ctx, query,
		pgx.QueryExecModeExec, string(payload), group.pid, group.locks, string(group.train.socket), s.Config.SharedSourceID, settleDirectUploadGroupSQL).Scan(values...)
	if err == nil {
		group.train.released = true
	}
	group.operations.Unlock()
	if err != nil {
		return directLivePhaseError(ctx, err)
	}
	var results map[string]string
	if err := json.Unmarshal(raw, &results); err != nil {
		return err
	}
	elapsed := time.Since(started)
	for project, p := range writing {
		if p.member.Timing != nil {
			p.member.Timing.Commit = elapsed
		}
		p.member.Observe.since(LiveCommitTransaction, started)
		outcome, ok := results[project]
		switch {
		case !ok:
			p.outcome.Err = ErrProjectWriteSessionLost
		case outcome == "":
			if s.queryOwned != nil {
				next := p.catalog.snapshot
				next.id++
				next.nextFileID += int64(len(p.files))
				next.time = commitTime.UTC()
				s.publishQueryOwnedDelta(queryOwnedDelta{scope: p.evidence.Scope, before: p.catalog.snapshot, after: next, writes: p.files})
			}
			p.outcome.Result = CommittedLiveBatch{Evidence: p.evidence, Fresh: true}
		case outcome == "fenced":
			p.outcome.Err = ErrDirectLiveTrainFenced
		case outcome == "busy":
			p.outcome.Err = ErrProjectWriteBusy
		case strings.HasPrefix(outcome, "PCA05:"):
			p.outcome.Err = errors.Join(ErrDirectLiveTrainFallback, errors.New(outcome))
		default:
			p.outcome.Err = errors.Join(ErrDirectLivePublication, errors.New(outcome))
		}
	}
	return nil
}

func (s *DuckLakeStore) prepareDirectLiveTrainUpload(p *directPreparedLive, m DirectLiveTrainMember) (*directGroupUpload, error) {
	if len(p.deletes) > 0 {
		return nil, ErrDirectLiveTrainFallback
	}
	for i := range p.files {
		f := &p.files[i]
		dir := f.table.path
		if len(f.partitions) == 2 {
			dir += "year=" + f.partitions[0] + "/month=" + f.partitions[1] + "/"
		}
		path, scoped := strings.CutPrefix(dir, p.catalog.dataPath)
		name := m.keys[path]
		if !scoped || name == "" {
			return nil, ErrDirectLiveTrainFallback
		}
		f.path = name
		if len(f.partitions) == 2 {
			f.path = "year=" + f.partitions[0] + "/month=" + f.partitions[1] + "/" + name
		}
		f.uri = dir + name
	}
	upload, err := s.prepareDirectGroupUpload(p.ctx, p.catalog, p.evidence.Scope, p.fence, p.member.Session, p.files)
	if err != nil {
		return nil, err
	}
	upload.intent.AttemptID = m.attempt
	return upload, nil
}

func (s *DuckLakeStore) uploadDirectLiveTrain(group *ProjectWriteGroup, prepared []*directPreparedLive, deadline time.Time, stats *DirectLiveCycleStats) time.Duration {
	started := time.Now()
	uploads := make([]*directGroupUpload, 0, len(prepared))
	for _, p := range prepared {
		if p.outcome.Err != nil || p.outcome.Result != nil {
			continue
		}
		if err := context.Cause(p.ctx); err != nil {
			p.recordPhaseError(p.ctx, err, deadline, "upload")
			continue
		}
		m := group.train.members[p.fence.Key]
		upload, err := s.prepareDirectLiveTrainUpload(p, m)
		if err != nil {
			p.outcome.Err = err
			continue
		}
		p.attemptID = m.attempt
		p.trainUpload = upload
		upload.train = true
		upload.timing = p.member.Timing
		upload.putCtx, upload.cancelPUT = context.WithDeadline(upload.ctx, deadline)
		upload.results = make([]directGroupPUTResult, len(upload.files))
		if upload.timing != nil {
			upload.putTimings = make([]directGroupPUTTiming, len(upload.files))
		}
		upload.recordError = func(err error) {
			p.outcome.Err = err
			if errors.Is(err, context.DeadlineExceeded) {
				p.timeout = "upload"
			}
		}
		uploads = append(uploads, upload)
	}
	s.runDirectGroupPUTs(uploads)
	for _, upload := range uploads {
		upload.recordPUTs(stats)
		upload.cancelPUT()
		p := group.train.requests[ProjectWriteKey{SourceID: s.Config.SharedSourceID, ProjectID: upload.intent.ProjectID}]
		for _, k := range p.Keys {
			if !slices.Contains(upload.intent.Keys, k) {
				upload.intent.Pending = append(upload.intent.Pending, k)
			}
		}
	}
	return time.Since(started)
}
