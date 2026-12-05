package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/olup/porcupine/internal/event"
)

// DirectLiveTrainInput describes a sealed batch and its deletion activity ticket.
// Only UUIDs and the names of prospective immutable objects go to PostgreSQL.
type DirectLiveTrainInput struct {
	Batch    LiveCommitBatch
	Activity string
}

type DirectLiveTrainMember struct {
	Session           *ProjectWriteSession
	Scope             HostedProjectScope
	Tenant            string
	Checkpoint        NativeEffectCheckpoint
	Reservation       EventIDReservation
	Fenced, LeaseLost bool
	Deferred          bool
	UseExistingPath   bool

	prefetch *directLiveBookkeepingPrefetch
	attempt  string
	keys     map[string]string
}

// DirectLiveTrainTiming separates connection checkout and SQL from local work.
type DirectLiveTrainTiming struct {
	ReservationPrepare time.Duration `json:"reservation_prepare_ns"`
	ReservationPool    time.Duration `json:"reservation_pool_ns"`
	ReservationSQL     time.Duration `json:"reservation_sql_ns"`
	CommitPrepare      time.Duration `json:"commit_prepare_ns"`
	CommitSessionLock  time.Duration `json:"commit_session_lock_ns"`
	CommitSQL          time.Duration `json:"commit_sql_ns"`
}

// DirectLivePublication binds the guarded effect checkpoint and usage write to
// the same hosted transaction as the native append.
type DirectLivePublication struct {
	SQL             string   `json:"sql"`
	CheckpointJSON  string   `json:"checkpoint_json"`
	CheckpointCount int      `json:"checkpoint_count"`
	RollupJSON      string   `json:"rollup_json"`
	RollupCount     int      `json:"rollup_count"`
	Tenants         []string `json:"tenants"`
	Periods         []string `json:"periods"`
	Counts          []int64  `json:"counts"`
	Exceptions      []int64  `json:"exceptions"`
}

type directLiveTrain struct {
	socket   json.RawMessage
	members  map[ProjectWriteKey]DirectLiveTrainMember
	requests map[ProjectWriteKey]directLiveTrainRequest
	timing   *DirectLiveTrainTiming
	released bool
}

type directLiveTrainRequest struct {
	Project     string   `json:"project"`
	Ticket      string   `json:"ticket"`
	Lock        int64    `json:"lock_id"`
	High        int64    `json:"lock_high"`
	Low         int64    `json:"lock_low"`
	Nonce       string   `json:"nonce"`
	Attempt     string   `json:"attempt"`
	Catalog     string   `json:"catalog"`
	DataPath    string   `json:"data_path"`
	Meta        string   `json:"meta"`
	Keys        []string `json:"keys"`
	UUIDs       [][]byte `json:"uuids"`
	Batch       string   `json:"batch_id"`
	Blocks      int64    `json:"block_count"`
	Bookkeeping string   `json:"bookkeeping_sql"`
}

type directLiveTrainResponse struct {
	Socket  json.RawMessage `json:"socket"`
	Members map[string]struct {
		Epoch       int64             `json:"epoch"`
		Starts      []int64           `json:"starts"`
		Bookkeeping []json.RawMessage `json:"bookkeeping"`
		Activity    struct {
			Tenant             string `json:"owner_id"`
			Registered         bool   `json:"registered"`
			Fenced             bool   `json:"fenced"`
			LeaseValid         bool   `json:"lease_valid"`
			Stream             string `json:"scope_stream"`
			CheckpointSequence int64  `json:"checkpoint_sequence"`
			CheckpointProof    string `json:"checkpoint_proof"`
		} `json:"activity"`
	} `json:"members"`
}

const directLiveTrainSocketSQL = `SELECT to_jsonb(settings) FROM (` + configureProjectWriteSocketSQL + `) settings(
	pid,idle,probe_interval,probe_count,user_timeout,applied_idle,applied_interval,applied_count,applied_timeout)`

func (s *DuckLakeStore) directLiveTrainRequest(input DirectLiveTrainInput) (directLiveTrainRequest, map[string]string, error) {
	batch := input.Batch
	key := batch.Scope.Key
	catalog, err := newDirectCatalog(s, batch.Scope, nil)
	if err != nil {
		return directLiveTrainRequest{}, nil, err
	}
	lock := projectAdvisoryKey(key)
	batchSize := int64(len(batch.Inputs))
	req := directLiveTrainRequest{
		Project: key.ProjectID, Ticket: input.Activity, Lock: lock, High: (lock >> 32) & 0xffffffff, Low: lock & 0xffffffff,
		Nonce: event.NewID(), Attempt: event.NewID(), Catalog: batch.Scope.CatalogID, DataPath: catalog.dataPath, Meta: catalog.meta,
		Batch: batch.ID, Blocks: (batchSize + SharedEventIDBlockSize - 1) / SharedEventIDBlockSize,
	}
	if !validEventIDRequest("pending", batch.ID, len(batch.Inputs)) || !directLiveGroupReadInputs(batch.Inputs) {
		return req, nil, nil
	}
	if err := s.checkDirectLiveCatalog(key); err != nil {
		return req, nil, nil
	}
	paths := map[string]string{"main/heads/": ""}
	for _, input := range batch.Inputs {
		at, err := time.Parse(time.RFC3339Nano, input.Event.Timestamp)
		if err != nil {
			return req, nil, nil
		}
		year, month, _ := at.UTC().Date()
		if year < 1 || year > 9999 {
			return req, nil, nil
		}
		paths["main/current_events/year="+strconv.Itoa(year)+"/month="+strconv.Itoa(int(month))+"/"] = ""
	}
	for path := range paths {
		id, err := uuid.NewV7()
		if err != nil {
			return req, nil, err
		}
		paths[path] = "ducklake-" + id.String() + ".parquet"
		req.Keys = append(req.Keys, s.Remote.ProjectPrefix(key.ProjectID)+path+paths[path])
	}
	slices.Sort(req.Keys)
	req.UUIDs = directLiveInputUUIDs(batch.Inputs)
	var row directLiveBookkeepingRow
	columns := make([]string, len(row.fields(true)))
	for i := range columns {
		columns[i] = "col" + strconv.Itoa(i)
	}
	names := strings.Join(columns, ",")
	req.Bookkeeping = "SELECT jsonb_build_array(" + names + ") FROM (" +
		directLiveBookkeepingWithCatalog(catalog, 0) + ") AS project(" + names + ")"
	return req, paths, nil
}

type directLiveTrainConnectionKey struct{}

// IsDirectLiveTrainReservation reports whether connection checkout immediately
// precedes the reservation call, which verifies that the backend is live.
func IsDirectLiveTrainReservation(ctx context.Context) bool {
	return ctx.Value(directLiveTrainConnectionKey{}) != nil
}

// ReserveDirectLiveTrain starts a normal direct train in one exchange.
// An empty/unsupported member still gets an activity ticket so the caller can
// classify it, then use the existing path after this train relinquishes tenure.
func (s *DuckLakeStore) ReserveDirectLiveTrain(ctx context.Context, coordinator *PostgresProjectCoordinator, inputs []DirectLiveTrainInput, incarnation string, timing *DirectLiveTrainTiming) (*ProjectWriteGroup, []DirectLiveTrainMember, error) {
	if len(inputs) == 0 || s.Config.Encrypted {
		return nil, nil, nil
	}
	started := time.Now()
	requests := make([]directLiveTrainRequest, 0, len(inputs))
	byKey := make(map[ProjectWriteKey]directLiveTrainRequest, len(inputs))
	reservedKeys := make([]map[string]string, len(inputs))
	seen := make(map[int64]bool, len(inputs))
	for i, input := range inputs {
		req, paths, err := s.directLiveTrainRequest(input)
		if err != nil {
			return nil, nil, err
		}
		if seen[req.Lock] || req.Project == "" || req.Ticket == "" {
			return nil, nil, errors.New("invalid or duplicate hosted train project")
		}
		seen[req.Lock] = true
		reservedKeys[i] = paths
		requests = append(requests, req)
		byKey[input.Batch.Scope.Key] = req
	}
	raw, err := json.Marshal(requests)
	if err != nil {
		return nil, nil, err
	}
	select {
	case coordinator.slots <- struct{}{}:
	default:
		return nil, nil, ErrProjectWriteBusy
	}
	bounded, cancel := context.WithTimeout(ctx, max(coordinator.config.AcquireTimeout, 4*time.Second))
	defer cancel()
	checkout := time.Now()
	conn, err := coordinator.control.Conn(context.WithValue(bounded, directLiveTrainConnectionKey{}, true))
	if timing != nil {
		timing.ReservationPrepare = checkout.Sub(started)
		timing.ReservationPool = time.Since(checkout)
	}
	if err != nil {
		<-coordinator.slots
		return nil, nil, errors.Join(ErrProjectWriteBusy, ctx.Err())
	}
	succeeded := false
	defer func() {
		if !succeeded {
			discardProjectConnection(conn)
			<-coordinator.slots
		}
	}()
	at := s.liveCommitTime()
	var response []byte
	queryStarted := time.Now()
	err = conn.QueryRowContext(bounded, `CALL reserve_hosted_direct_train($1::jsonb,$2::text,$3::text,$4::text,$5::text,$6::text,NULL::jsonb)`,
		pgx.QueryExecModeExec, string(raw), incarnation, s.Config.SharedSourceID, at.UTC().Format("2006-01-02T00:00:00Z"),
		directLiveTrainSocketSQL, registerDirectTrainUploadSQL).Scan(&response)
	if timing != nil {
		timing.ReservationSQL = time.Since(queryStarted)
	}
	if err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && (pg.Code == "PCA01" || pg.Code == "42883") {
			return nil, nil, nil
		}
		return nil, nil, errors.Join(err, ctx.Err())
	}
	var reply directLiveTrainResponse
	if err := json.Unmarshal(response, &reply); err != nil {
		return nil, nil, err
	}
	var settings struct {
		PID   int    `json:"pid"`
		Idle  int    `json:"idle,string"`
		Probe int    `json:"probe_interval,string"`
		Count int    `json:"probe_count,string"`
		User  *int32 `json:"user_timeout,string"`
	}
	if err := json.Unmarshal(reply.Socket, &settings); err != nil {
		return nil, nil, err
	}
	if settings.PID <= 0 {
		return nil, nil, ErrProjectWriteSessionLost
	}
	socket := projectWriteSocketSettings{idle: settings.Idle, interval: settings.Probe, count: settings.Count}
	if settings.User != nil {
		socket.userTimeout = sql.NullInt32{Int32: *settings.User, Valid: true}
	}
	lifetime, stop := context.WithCancelCause(ctx)
	g := &ProjectWriteGroup{
		owner: coordinator, conn: conn, socket: socket, pid: settings.PID, ctx: lifetime, cancel: stop,
		sessions: make(map[ProjectWriteKey]*ProjectWriteSession, len(inputs)), locks: make([]int64, 0, len(inputs)),
		train: &directLiveTrain{
			socket: reply.Socket, members: make(map[ProjectWriteKey]DirectLiveTrainMember, len(inputs)), requests: byKey, timing: timing,
		},
	}
	defer func() {
		if !succeeded {
			stop(ErrProjectWriteSessionLost)
		}
	}()
	members := make([]DirectLiveTrainMember, len(inputs))
	for i, input := range inputs {
		key := input.Batch.Scope.Key
		req := byKey[key]
		r, ok := reply.Members[key.ProjectID]
		m := &members[i]
		if !ok {
			m.Deferred = true
			continue
		}
		if r.Epoch <= 0 {
			return nil, nil, ErrProjectWriteFenceStale
		}
		memberCtx, memberCancel := context.WithCancelCause(lifetime)
		member := &ProjectWriteSession{
			owner: coordinator, conn: conn, key: key, lock: req.Lock, pid: settings.PID, epoch: r.Epoch,
			acquisition: req.Nonce, operations: &g.operations, group: g,
			ctx: memberCtx, cancel: memberCancel, stopProbe: make(chan struct{}),
		}
		g.sessions[key] = member
		g.locks = append(g.locks, req.Lock)
		m.Session, m.Tenant = member, r.Activity.Tenant
		m.Fenced, m.LeaseLost, m.Deferred = r.Activity.Fenced, !r.Activity.LeaseValid, !r.Activity.Registered
		if !m.Fenced && !m.LeaseLost && !m.Deferred {
			m.UseExistingPath = len(r.Bookkeeping) == 0
			if !m.UseExistingPath {
				m.Scope = HostedProjectScope{Key: key, CatalogID: req.Catalog, StreamID: r.Activity.Stream}
				m.Checkpoint = NativeEffectCheckpoint{Sequence: r.Activity.CheckpointSequence, Fingerprint: r.Activity.CheckpointProof}
				var err error
				m.Reservation, err = member.eventIDReservation(m.Scope.StreamID, req.Batch, len(input.Batch.Inputs), req.Blocks, r.Starts)
				if err != nil {
					return nil, nil, err
				}
				prefetch := &directLiveBookkeepingPrefetch{at: at}
				if err := decodeDirectLiveTrainBookkeeping(r.Bookkeeping, prefetch.row.fields(true)); err != nil {
					return nil, nil, err
				}
				m.prefetch, m.attempt, m.keys = prefetch, req.Attempt, reservedKeys[i]
			}
		}
		g.train.members[key] = *m
	}
	succeeded = true
	return g, members, nil
}

func decodeDirectLiveTrainBookkeeping(values []json.RawMessage, fields []any) error {
	if len(values) != len(fields) {
		return errors.New("unexpected hosted train bookkeeping result")
	}
	for i, value := range values {
		var err error
		switch field := fields[i].(type) {
		case *[]byte:
			if string(value) != "null" {
				*field = []byte(value)
			}
		case *sql.NullInt64:
			err = json.Unmarshal(value, &field.Int64)
			field.Valid = string(value) != "null"
		case *sql.NullString:
			err = json.Unmarshal(value, &field.String)
			field.Valid = string(value) != "null"
		case *sql.NullBool:
			err = json.Unmarshal(value, &field.Bool)
			field.Valid = string(value) != "null"
		case *sql.NullTime:
			var at string
			err = json.Unmarshal(value, &at)
			if err == nil && at != "" {
				field.Time, err = time.Parse(time.RFC3339Nano, at)
				if err != nil {
					field.Time, err = time.Parse("2006-01-02T15:04:05.999999999", at)
				}
			}
			field.Valid = at != ""
		case *string, *bool, *int64:
			err = json.Unmarshal(value, field)
		default:
			err = errors.New("unexpected hosted train bookkeeping field type")
		}
		if err != nil {
			return fmt.Errorf("decode hosted train bookkeeping field %d: %w", i, err)
		}
	}
	return nil
}
