//go:build benchload

package lake

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"crypto/sha512"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/olup/porcupine/internal/identity"
	"golang.org/x/sync/errgroup"
)

// The fixture is a single empty-catalog append of already compacted, ordered
// files. An append gives each table contiguous implicit row IDs in final file
// order; compaction's explicit row/snapshot columns and replacement metadata
// are unnecessary because there are no older files or historical row IDs.
type YearSeedReceipt struct {
	Scope                                              HostedProjectScope
	Columns, Partitions                                json.RawMessage
	Snapshot, SchemaVersion, NextCatalogID, NextFileID int64
	SnapshotTime                                       time.Time
	Generation                                         int64
	Rows, FirstID                                      int64
	DataPath                                           string
}
type YearSeedObject struct {
	Metadata directFileMetadata
	ETag     string
}
type YearSeedManifest struct {
	ReceiptSHA   string
	Rows         int64
	FileRows     int
	Sort         string
	Period       string
	RowGroupRows int
	Files        []YearSeedObject
	Days         map[string]int64
	Events       map[string]int64
	DayEvents    map[string]map[string]int64
}

var yearSeedNames = []string{"page_viewed", "signup_started", "signup", "checkout_started", "checkout_completed", "purchase", "product_viewed", "search_performed", "button_clicked", "filter_changed", "cart_viewed", "cart_item_added", "cart_item_removed", "profile_viewed", "profile_updated", "email_opened", "email_clicked", "pricing_viewed", "feature_used", "settings_viewed", "support_opened", "help_viewed", "notification_opened", "subscription_started", "subscription_cancelled", "payment_failed", "coupon_applied", "share_clicked", "tutorial_started", "tutorial_completed", "$identify"}
var yearSeedEnd = time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)

const yearSeedMaxRows = 100000000
const yearSeedRowGroupRows = 8192

func yearSeedReceiptSHA(r YearSeedReceipt) string {
	raw, _ := json.Marshal(r)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
func yearSeedRemote(ctx context.Context, cfg DuckLakeConfig, scope HostedProjectScope) (*DuckLakeObjectStore, error) {
	s := cfg.S3
	if !cfg.Hosted || cfg.Encrypted || s == nil || !regexp.MustCompile("^porcupine-loadtest-bench-[a-z0-9]{6,32}$").MatchString(s.Bucket) || s.Region != "gra" || s.Endpoint != "https://s3.gra.io.cloud.ovh.net" || s.Prefix != "fixture" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || scope.StreamID == "" || scope.Key.ProjectID == "" {
		return nil, errors.New("year seed requires scoped unencrypted benchmark storage")
	}
	normalized, err := NormalizeDuckLakeS3(s)
	if err != nil {
		return nil, err
	}
	return newDuckLakeObjectStore(ctx, *normalized, scope.Key.SourceID)
}
func yearSeedLoadCatalog(ctx context.Context, tx *sql.Tx, remote *DuckLakeObjectStore, scope HostedProjectScope) (*directCatalog, directCatalogLayout, error) {
	c := &directCatalog{tx: tx, remote: remote, meta: SharedNativeSchema(scope.CatalogID), dataPath: remote.projectPath(scope.Key.ProjectID), tables: make(map[string]*directTable)}
	var opts directCatalogOptions
	if err := c.queryRow(ctx, c.sql(directCatalogOptionsSQL)).Scan(opts.fields()...); err != nil {
		return nil, directCatalogLayout{}, err
	}
	if err := opts.validate(c.dataPath); err != nil {
		return nil, directCatalogLayout{}, err
	}
	var l directCatalogLayout
	if err := c.queryRow(ctx, c.sql(directCatalogLayoutSQL("$1", "")), c.meta).Scan(l.fields()...); err != nil {
		return nil, l, err
	}
	if err := l.apply(c); err != nil {
		return nil, l, err
	}
	var empty bool
	err := c.queryRow(ctx, c.sql(`SELECT NOT EXISTS (
 SELECT 1 FROM meta.ducklake_data_file d JOIN meta.ducklake_table t USING(table_id)
 WHERE t.table_name IN ('current_events','heads','identity_links','identity_profiles','import_person_state'))
 AND NOT EXISTS (SELECT 1 FROM meta.ducklake_table_stats d JOIN meta.ducklake_table t USING(table_id)
 WHERE t.table_name IN ('current_events','heads','identity_links','identity_profiles','import_person_state') AND (d.record_count<>0 OR d.next_row_id<>0))`)).Scan(&empty)
	if err != nil || !empty {
		return nil, l, errors.New("year seed requires a previously empty analytical project")
	}
	return c, l, nil
}
func yearSeedScope(ctx context.Context, tx *sql.Tx, project string) (hostedStreamState, error) {
	var source, found string
	if err := tx.QueryRowContext(ctx, `SELECT p.id,(SELECT value FROM metadata WHERE key='shared_source_id') FROM projects p JOIN tenants t ON t.id=p.tenant_id
 WHERE p.id=$1 AND p.name='year-1' AND p.ingestion_mode='mixed' AND t.name='heavy-bench'`, project).Scan(&found, &source); err != nil || found != project {
		return hostedStreamState{}, errors.New("designated year-1 fixture unavailable")
	}
	state, err := readHostedStream(ctx, tx, ProjectWriteKey{SourceID: source, ProjectID: project})
	if err != nil {
		return state, err
	}
	if _, err = state.openScope(false); err != nil {
		return state, err
	}
	if state.State != "open" || state.High != 0 || state.Ack != 0 || !state.IdentityReady {
		return state, errors.New("year seed requires empty native effect history")
	}
	return state, nil
}
func ExportYearSeed(ctx context.Context, db *sql.DB, cfg DuckLakeConfig, project string, count int64) (YearSeedReceipt, error) {
	if count < 1 || count > yearSeedMaxRows {
		return YearSeedReceipt{}, errors.New("invalid year seed count")
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return YearSeedReceipt{}, err
	}
	defer tx.Rollback()
	state, err := yearSeedScope(ctx, tx, project)
	if err != nil {
		return YearSeedReceipt{}, err
	}
	var locked bool
	if err := tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock($1)", projectAdvisoryKey(state.Scope.Key)).Scan(&locked); err != nil || !locked {
		return YearSeedReceipt{}, errors.New("year seed project is not offline")
	}
	remote, err := yearSeedRemote(ctx, cfg, state.Scope)
	if err != nil {
		return YearSeedReceipt{}, err
	}
	defer remote.transport.CloseIdleConnections()
	c, l, err := yearSeedLoadCatalog(ctx, tx, remote, state.Scope)
	if err != nil {
		return YearSeedReceipt{}, err
	}
	// Reserve real global ID blocks, not a guessed range that could collide
	// with heavy-1 or future writes. The offline worker must be stopped.
	var increment, cache int64
	var cycle bool
	if err := tx.QueryRowContext(ctx, `SELECT increment_by,cache_size,cycle FROM pg_sequences WHERE schemaname=current_schema() AND sequencename='shared_event_id_sequence'`).Scan(&increment, &cache, &cycle); err != nil || increment != SharedEventIDBlockSize || cache != 1 || cycle {
		return YearSeedReceipt{}, errors.New("invalid benchmark event ID sequence")
	}
	blocks := (count + increment - 1) / increment
	var first, last, n int64
	if err := tx.QueryRowContext(ctx, `SELECT min(id),max(id),count(*) FROM (SELECT nextval('shared_event_id_sequence') id FROM generate_series(1::bigint,$1)) q`, blocks).Scan(&first, &last, &n); err != nil || n != blocks || !validEventIDBlock(first) || !validEventIDBlock(last) || last-first != (blocks-1)*increment || first > math.MaxInt64-count {
		return YearSeedReceipt{}, errors.New("year seed event ID reservation was not contiguous")
	}
	if err := tx.Commit(); err != nil {
		return YearSeedReceipt{}, err
	}
	return YearSeedReceipt{Scope: state.Scope, Columns: l.columns, Partitions: l.partitions, Snapshot: c.snapshot.id, SchemaVersion: c.snapshot.schemaVersion, NextCatalogID: c.snapshot.nextCatalogID, NextFileID: c.snapshot.nextFileID, SnapshotTime: c.snapshot.time, Generation: state.Generation, Rows: count, FirstID: first, DataPath: c.dataPath}, nil
}
func yearSeedCatalogFromReceipt(ctx context.Context, cfg DuckLakeConfig, r YearSeedReceipt) (*directCatalog, error) {
	remote, err := yearSeedRemote(ctx, cfg, r.Scope)
	if err != nil {
		return nil, err
	}
	c := &directCatalog{remote: remote, dataPath: remote.projectPath(r.Scope.Key.ProjectID), tables: make(map[string]*directTable)}
	if r.DataPath != c.dataPath || r.Rows < 1 || r.Rows > yearSeedMaxRows || r.FirstID <= 0 || r.FirstID > math.MaxInt64-r.Rows {
		return nil, errors.New("invalid year seed receipt scope")
	}
	l := directCatalogLayout{id: sql.NullInt64{Int64: r.Snapshot, Valid: true}, schemaVersion: sql.NullInt64{Int64: r.SchemaVersion, Valid: true}, nextCatalogID: sql.NullInt64{Int64: r.NextCatalogID, Valid: true}, nextFileID: sql.NullInt64{Int64: r.NextFileID, Valid: true}, time: sql.NullTime{Time: r.SnapshotTime, Valid: true}, columns: r.Columns, partitions: r.Partitions}
	if err := l.apply(c); err != nil {
		return nil, err
	}
	return c, nil
}

type yearSeedEvent struct {
	ordinal, session       int64
	actor, product, amount int32
	time                   int64
	name, variant          uint8
	snapshot               string
}

func yearSeedDayCounts(n int64) []int64 {
	weights := make([]float64, 365)
	total := 0.0
	for i := range weights {
		d := yearSeedEnd.AddDate(0, 0, i-365)
		weekday := 1.0
		if d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
			weekday = .62
		}
		weights[i] = weekday * (.9 + float64(i)/1825)
		total += weights[i]
	}
	counts := make([]int64, 365)
	var assigned int64
	cumulative := 0.0
	for i, w := range weights {
		cumulative += w
		next := int64(math.Round(float64(n) * cumulative / total))
		counts[i] = next - assigned
		assigned = next
	}
	return counts
}

func yearSeedGenerate(ctx context.Context, n int64, yield func(yearSeedEvent) error) error {
	const population = 1500000
	var ordinal int64
	for day, count := range yearSeedDayCounts(n) {
		r := rand.New(rand.NewSource(877291 + int64(day)*17))
		d := yearSeedEnd.AddDate(0, 0, day-365)
		end := ordinal + count
		for ordinal < end {
			if ordinal%4096 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			actor := r.Intn(population)
			if r.Float64() < .60 {
				actor = int(float64(population) * math.Pow(r.Float64(), 3.2))
			}
			hour := r.Intn(24)
			if r.Float64() < .75 {
				hour = 8 + r.Intn(13)
			}
			at := d.Unix() + int64(hour*3600+r.Intn(54)*60+r.Intn(60))
			var steps [16]uint8
			length := 0
			add := func(v ...uint8) { length += copy(steps[length:], v) }
			add(0, 6)
			if r.Float64() < .18 {
				add(1)
				if r.Float64() < .72 {
					add(2)
				}
				if r.Float64() < .35 {
					add(3)
					if r.Float64() < .60 {
						add(4, 5)
					}
				}
			}
			for i := 0; i < 1+r.Intn(4); i++ {
				add(uint8(6 + int(24*math.Pow(r.Float64(), 1.8))))
			}
			if actor%5 == 0 && r.Float64() < .08 {
				add(30)
			}
			session := ordinal
			for j, name := range steps[:length] {
				if ordinal >= end {
					break
				}
				e := yearSeedEvent{ordinal: ordinal, session: session, actor: int32(actor), time: min(at+int64(j*37), d.Unix()+86399), name: name}
				if name != 30 {
					e.product = int32((actor*31 + r.Intn(180000)) % 180000)
					e.variant = uint8(r.Intn(8))
					e.amount = int32(r.Intn(25000))
				}
				if err := yield(e); err != nil {
					return err
				}
				ordinal++
			}
		}
	}
	return nil
}
func yearSeedUUID(project, message string) string {
	h := sha512.New()
	var size [8]byte
	for _, v := range []string{project, "native", message} {
		binary.BigEndian.PutUint64(size[:], uint64(len(v)))
		h.Write(size[:])
		h.Write([]byte(v))
	}
	return SourceEventUUIDPrefix + hex.EncodeToString(h.Sum(nil))
}
func yearSeedActor(actor int32, identified bool) string {
	prefix := "anonymous-"
	if identified {
		prefix = "user-"
	}
	return fmt.Sprintf("%s%07d", prefix, actor)
}
func yearSeedIdentifyProperties(e yearSeedEvent) string {
	return fmt.Sprintf(`{"$anon_distinct_id":"%s"}`, yearSeedActor(e.actor, false))
}

func yearSeedApplyIdentity(ctx context.Context, identities liveIdentities, r YearSeedReceipt, e yearSeedEvent) (string, error) {
	// Use the actual identifier input's parser: absent traits are canonical
	// empty JSON objects in a parsed identity command, not nil RawMessages.
	cmd, err := identity.Parse("$identify", yearSeedActor(e.actor, true), json.RawMessage(yearSeedIdentifyProperties(e)))
	if err != nil {
		return "", err
	}
	return identities.apply(ctx, r.FirstID+e.ordinal, cmd)
}

func yearSeedProperties(e yearSeedEvent) string {
	a := int(e.actor)
	country := []string{"US", "FR", "GB", "DE", "CA", "NL", "JP", "ES"}[a%8]
	plan := []string{"free", "free", "free", "pro", "enterprise"}[a%5]
	lang := []string{"en", "fr", "de", "es", "ja"}[a%5]
	device := []string{"desktop", "mobile", "tablet"}[a%3]
	referrer := []string{"direct", "organic_search", "email_campaign", "social", "paid_search"}[a%5]
	width := []int{360, 414, 768, 1280, 1440, 1920}[a%6]
	browser := []string{"Chrome", "Safari", "Firefox", "Edge"}[a%4]
	return fmt.Sprintf(`{"$current_url":"https://shop.example.com/products/%06d?variant=%d","amount":%s,"browser":"%s","country":"%s","device":"%s","language":"%s","plan":"%s","referrer":"%s","screen_width":%d,"session_id":"year-1-%d"}`, e.product, e.variant, strconv.FormatFloat(float64(e.amount)/100, 'f', -1, 64), browser, country, device, lang, plan, referrer, width, e.session)
}

type yearSeedBatch struct {
	table      string
	events     []yearSeedEvent
	rows       [][]any
	partitions []string
}

func yearSeedStage(ctx context.Context, c *directCatalog, b yearSeedBatch) (YearSeedObject, error) {
	// A fresh catalog staging budget for each file; no retained output data.
	local := *c
	table := local.tables[b.table]
	var rowGroupRows []int64
	if b.table == "current_events" {
		rowGroupRows = []int64{yearSeedRowGroupRows}
	}
	f, err := local.stageParquet(ctx, table, table.columns, b.rows, b.partitions, false, rowGroupRows...)
	if err != nil {
		return YearSeedObject{}, err
	}
	key, ok := strings.CutPrefix(f.uri, "s3://"+local.remote.Config.Bucket+"/")
	if !ok || !strings.HasPrefix(f.uri, c.dataPath) {
		return YearSeedObject{}, errors.New("invalid generated object path")
	}
	digest := md5.Sum(f.data)
	etag := hex.EncodeToString(digest[:])
	for i := 0; i < 3; i++ {
		err = local.upload(ctx, f, key)
		if err == nil {
			break
		}
		// A lost response may follow a successful conditional PUT. Accept only
		// the exact single-part object we were trying to upload.
		head, headErr := local.remote.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(local.remote.Config.Bucket), Key: aws.String(key)})
		if headErr == nil && aws.ToInt64(head.ContentLength) == f.size && strings.Trim(aws.ToString(head.ETag), "\"") == etag {
			err = nil
			break
		}
		if ctx.Err() != nil {
			return YearSeedObject{}, ctx.Err()
		}
	}
	if err != nil {
		return YearSeedObject{}, err
	}
	encoded, err := encodeDirectFiles(0, []directFile{f})
	if err != nil {
		return YearSeedObject{}, err
	}
	var meta []directFileMetadata
	if err := json.Unmarshal(encoded, &meta); err != nil {
		return YearSeedObject{}, err
	}
	return YearSeedObject{Metadata: meta[0], ETag: etag}, nil
}

func yearSeedRows(r YearSeedReceipt, events []yearSeedEvent) ([][]any, [][]any) {
	rows := make([][]any, len(events))
	heads := make([][]any, len(events))
	for i, e := range events {
		timestamp := time.Unix(e.time, 0).UTC()
		stamp := timestamp.Format(time.RFC3339)
		// Historical deliveries are simulated as occurring one second after
		// occurrence, independent of generator wall time.
		received := timestamp.Add(time.Second)
		receipt := received.Format(time.RFC3339)
		message := fmt.Sprintf("year-v1-%012d", e.ordinal)
		uuid := yearSeedUUID(r.Scope.Key.ProjectID, message)
		id := r.FirstID + e.ordinal
		who := yearSeedActor(e.actor, e.actor%5 == 0 && !timestamp.Before(yearSeedEnd.AddDate(0, 0, -335)))
		name := yearSeedNames[e.name]
		kind := "track"
		props := yearSeedProperties(e)
		if e.name == 30 {
			kind = "identify"
			who = yearSeedActor(e.actor, true)
			props = yearSeedIdentifyProperties(e)
		}
		rows[i] = []any{id, r.Scope.Key.ProjectID, uuid, name, who, props, stamp, timestamp.UnixMilli(), timestamp, receipt, received.UnixMilli(), uint64(0), "native", message, kind, "{}", uint8(0), e.snapshot, ""}
		heads[i] = []any{uuid, id, uint64(0), false, receipt}
	}
	slices.SortFunc(heads, func(a, b []any) int { return strings.Compare(a[0].(string), b[0].(string)) })
	return rows, heads
}

func yearSeedValidPeriod(period string) bool {
	return period == "week" || period == "month" || period == "tiered"
}

// Weeks are fixed seven-day UTC intervals ending at the fixture's exclusive
// end date. Month partition boundaries can split a week but never be crossed.
// Tiered files use weekly bounds for the most recent five weeks (from Oct 31,
// 2026) and a common key for older dates, which remain month-partitioned.
func yearSeedPeriodKey(at time.Time, period string) int {
	week := int((yearSeedEnd.Unix() - 1 - at.Unix()) / (7 * 24 * 60 * 60))
	switch period {
	case "week":
		return week
	case "tiered":
		return min(week, 5)
	default:
		return 0
	}
}

func yearSeedValidFileBounds(minimum, maximum *string, part []string, period string) bool {
	if minimum == nil || maximum == nil || len(part) != 2 || !yearSeedValidPeriod(period) {
		return false
	}
	parse := func(raw string) (time.Time, error) {
		return time.Parse("2006-01-02 15:04:05-07", raw)
	}
	low, err := parse(*minimum)
	if err != nil {
		return false
	}
	high, err := parse(*maximum)
	if err != nil || low.After(high) || low.Before(yearSeedEnd.AddDate(0, 0, -365)) || !high.Before(yearSeedEnd) {
		return false
	}
	low, high = low.UTC(), high.UTC()
	for _, t := range []time.Time{low, high} {
		if strconv.Itoa(t.Year()) != part[0] || strconv.Itoa(int(t.Month())) != part[1] {
			return false
		}
	}
	return yearSeedPeriodKey(low, period) == yearSeedPeriodKey(high, period)
}

var yearSeedNameOrder = func() []int {
	out := make([]int, len(yearSeedNames))
	for i := range out {
		out[i] = i
	}
	slices.SortFunc(out, func(a, b int) int { return strings.Compare(yearSeedNames[a], yearSeedNames[b]) })
	return out
}()

// Fully populated event-specific bins are flushed immediately. Pack the
// remaining bins in lexical event order, minimizing small files without
// widening event bounds unnecessarily. The callback owns each output slice.
func yearSeedPackTails(bins [][]yearSeedEvent, fileRows int, yield func([]yearSeedEvent) error) error {
	var block []yearSeedEvent
	for _, i := range yearSeedNameOrder {
		tail := bins[i]
		bins[i] = nil
		for len(tail) > 0 {
			if block == nil {
				block = make([]yearSeedEvent, 0, fileRows)
			}
			n := min(fileRows-len(block), len(tail))
			block = append(block, tail[:n]...)
			tail = tail[n:]
			if len(block) == fileRows {
				if err := yield(block); err != nil {
					return err
				}
				block = nil
			}
		}
	}
	if len(block) > 0 {
		return yield(block)
	}
	return nil
}

func yearSeedSortEvents(rows []yearSeedEvent, sortOrder string) {
	slices.SortFunc(rows, func(a, b yearSeedEvent) int {
		if sortOrder == "event-time" && a.name != b.name {
			return strings.Compare(yearSeedNames[a.name], yearSeedNames[b.name])
		}
		if a.time < b.time {
			return -1
		}
		if a.time > b.time {
			return 1
		}
		if a.ordinal < b.ordinal {
			return -1
		}
		if a.ordinal > b.ordinal {
			return 1
		}
		return 0
	})
}

func GenerateYearSeed(ctx context.Context, cfg DuckLakeConfig, r YearSeedReceipt, fileRows, workers int, sortOrder, period string, progress func(int64, int)) (YearSeedManifest, error) {
	m := YearSeedManifest{ReceiptSHA: yearSeedReceiptSHA(r), Rows: r.Rows, FileRows: fileRows, Sort: sortOrder, Period: period, RowGroupRows: yearSeedRowGroupRows, Days: map[string]int64{}, Events: map[string]int64{}, DayEvents: map[string]map[string]int64{}}
	if fileRows < 1000 || fileRows > 75000 || workers < 1 || workers > 4 || (sortOrder != "event-time" && sortOrder != "time") || !yearSeedValidPeriod(period) {
		return m, errors.New("invalid year seed layout")
	}
	c, err := yearSeedCatalogFromReceipt(ctx, cfg, r)
	if err != nil {
		return m, err
	}
	defer c.remote.transport.CloseIdleConnections()
	group, work := errgroup.WithContext(ctx)
	jobs := make(chan yearSeedBatch, workers)
	var mu sync.Mutex
	var done int64
	record := func(obj YearSeedObject) {
		mu.Lock()
		defer mu.Unlock()
		m.Files = append(m.Files, obj)
		if obj.Metadata.TableID == c.tables["current_events"].id {
			done += obj.Metadata.Rows
			if progress != nil {
				progress(done, len(m.Files))
			}
		}
	}
	for i := 0; i < workers; i++ {
		group.Go(func() error {
			for {
				select {
				case <-work.Done():
					return work.Err()
				case b, ok := <-jobs:
					if !ok {
						return nil
					}
					if b.table == "current_events" {
						yearSeedSortEvents(b.events, sortOrder)
						rows, heads := yearSeedRows(r, b.events)
						b.rows = rows
						obj, err := yearSeedStage(work, c, b)
						if err != nil {
							return err
						}
						record(obj)
						b.rows = nil
						obj, err = yearSeedStage(work, c, yearSeedBatch{table: "heads", rows: heads})
						if err != nil {
							return err
						}
						record(obj)
					} else {
						obj, err := yearSeedStage(work, c, b)
						if err != nil {
							return err
						}
						record(obj)
					}
				}
			}
		})
	}
	enqueue := func(b yearSeedBatch) error {
		select {
		case jobs <- b:
			return nil
		case <-work.Done():
			return work.Err()
		}
	}
	generate := func() error {
		bins := make([][]yearSeedEvent, len(yearSeedNames))
		var partition []string
		periodKey := -1
		currentDay := ""
		var dayEvents map[string]int64
		identities := liveIdentities{links: map[string]liveIdentityLink{}, profiles: map[string]liveIdentityProfile{}}
		flush := func(i int) error {
			if len(bins[i]) == 0 {
				return nil
			}
			batch := yearSeedBatch{table: "current_events", events: bins[i], partitions: partition}
			bins[i] = nil
			return enqueue(batch)
		}
		flushAll := func() error {
			return yearSeedPackTails(bins, fileRows, func(events []yearSeedEvent) error {
				return enqueue(yearSeedBatch{table: "current_events", events: events, partitions: partition})
			})
		}
		err := yearSeedGenerate(work, r.Rows, func(e yearSeedEvent) error {
			stamp := time.Unix(e.time, 0).UTC()
			day := stamp.Format("2006-01-02")
			if day != currentDay {
				currentDay = day
				dayEvents = map[string]int64{}
				m.DayEvents[day] = dayEvents
			}
			name := yearSeedNames[e.name]
			m.Days[day]++
			m.Events[name]++
			dayEvents[name]++
			y, month := strconv.Itoa(stamp.Year()), strconv.Itoa(int(stamp.Month()))
			key := yearSeedPeriodKey(stamp, period)
			if partition == nil || partition[0] != y || partition[1] != month || key != periodKey {
				if err := flushAll(); err != nil {
					return err
				}
				partition = []string{y, month}
				periodKey = key
			}
			if e.name == 30 {
				snapshot, err := yearSeedApplyIdentity(work, identities, r, e)
				if err != nil {
					return err
				}
				e.snapshot = snapshot
			}
			i := 0
			if sortOrder == "event-time" {
				i = int(e.name)
			}
			if bins[i] == nil {
				bins[i] = make([]yearSeedEvent, 0, fileRows)
			}
			bins[i] = append(bins[i], e)
			if len(bins[i]) >= fileRows {
				return flush(i)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if err := flushAll(); err != nil {
			return err
		}
		// Identifies did not pass through live import/admission, but their native
		// snapshots and final links/profiles were evaluated by the shared identity
		// state machine in generation order.
		profiles := make([][]any, 0, fileRows)
		keys := make([]string, 0, len(identities.profiles))
		for k := range identities.profiles {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			v := identities.profiles[k]
			if v.version == 0 {
				continue
			}
			profiles = append(profiles, []any{k, uint64(v.version), string(v.Traits), v.Identified})
			if len(profiles) == fileRows {
				if err := enqueue(yearSeedBatch{table: "identity_profiles", rows: profiles}); err != nil {
					return err
				}
				profiles = make([][]any, 0, fileRows)
			}
		}
		if len(profiles) > 0 {
			if err := enqueue(yearSeedBatch{table: "identity_profiles", rows: profiles}); err != nil {
				return err
			}
		}
		links := make([][]any, 0, fileRows)
		keys = keys[:0]
		for k := range identities.links {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			v := identities.links[k]
			if !v.created {
				continue
			}
			links = append(links, []any{k, v.Target, v.Version})
			if len(links) == fileRows {
				if err := enqueue(yearSeedBatch{table: "identity_links", rows: links}); err != nil {
					return err
				}
				links = make([][]any, 0, fileRows)
			}
		}
		if len(links) > 0 {
			if err := enqueue(yearSeedBatch{table: "identity_links", rows: links}); err != nil {
				return err
			}
		}
		return nil
	}
	group.Go(func() error { defer close(jobs); return generate() })
	if err := group.Wait(); err != nil {
		return YearSeedManifest{}, err
	}
	slices.SortFunc(m.Files, func(a, b YearSeedObject) int {
		if a.Metadata.TableID < b.Metadata.TableID {
			return -1
		}
		if a.Metadata.TableID > b.Metadata.TableID {
			return 1
		}
		return strings.Compare(a.Metadata.Path, b.Metadata.Path)
	})
	if _, err := yearSeedValidateManifest(c, r, m); err != nil {
		return YearSeedManifest{}, err
	}
	return m, nil
}

func yearSeedValidateManifest(c *directCatalog, r YearSeedReceipt, m YearSeedManifest) ([]directFile, error) {
	if m.ReceiptSHA != yearSeedReceiptSHA(r) || m.Rows != r.Rows || m.FileRows < 1000 || m.FileRows > 75000 || (m.Sort != "time" && m.Sort != "event-time") || !yearSeedValidPeriod(m.Period) || m.RowGroupRows != yearSeedRowGroupRows {
		return nil, errors.New("manifest does not match receipt or layout")
	}
	totals := map[string]int64{}
	dayExpected := yearSeedDayCounts(r.Rows)
	for i, n := range dayExpected {
		day := yearSeedEnd.AddDate(0, 0, i-365).Format("2006-01-02")
		if m.Days[day] != n {
			return nil, errors.New("wrong daily event counts")
		}
		var daySum int64
		for event, count := range m.DayEvents[day] {
			if count <= 0 || !slices.Contains(yearSeedNames, event) {
				return nil, errors.New("unexpected day event")
			}
			totals[event] += count
			daySum += count
		}
		if daySum != n {
			return nil, errors.New("day event totals differ")
		}
	}
	if len(m.Days) > 365 || len(m.DayEvents) > 365 || len(m.Events) != len(totals) {
		return nil, errors.New("event count summary differs")
	}
	for name, count := range totals {
		if m.Events[name] != count {
			return nil, errors.New("event counts differ")
		}
	}
	tables := map[int64]*directTable{}
	for _, name := range []string{"current_events", "heads", "identity_profiles", "identity_links"} {
		t := c.tables[name]
		tables[t.id] = t
	}
	var files []directFile
	seen := map[string]bool{}
	tableRows := map[string]int64{}
	for _, o := range m.Files {
		f := o.Metadata
		table := tables[f.TableID]
		if table == nil || f.Rows <= 0 || f.Rows > int64(m.FileRows) || f.Size <= 0 || f.Size > maxDirectStagedBytes || f.Footer <= 0 || f.Footer >= f.Size || f.Groups <= 0 || f.Begin != nil || f.RowIDStart != nil || f.PartialMax != nil || len(f.Stats) != len(table.columns) {
			return nil, errors.New("invalid year seed file metadata")
		}
		part := f.Partitions
		if table.name == "current_events" {
			if f.Partition == nil || *f.Partition != table.year.id || len(part) != 2 || !strings.HasPrefix(f.Path, "year="+part[0]+"/month="+part[1]+"/") {
				return nil, errors.New("incorrect year seed partition")
			}
			year, e1 := strconv.Atoi(part[0])
			month, e2 := strconv.Atoi(part[1])
			if e1 != nil || e2 != nil || month < 1 || month > 12 || year < 2025 || year > 2026 || strconv.Itoa(year) != part[0] || strconv.Itoa(month) != part[1] {
				return nil, errors.New("invalid year seed month")
			}
		} else if f.Partition != nil || len(part) != 0 {
			return nil, errors.New("unexpected unpartitioned file")
		}
		uri, err := c.objectURI(table.path, f.Path, true)
		if err != nil || seen[uri] || !validDirectUploadSuffix(strings.TrimPrefix(uri, c.dataPath)) || len(o.ETag) != 32 {
			return nil, errors.New("invalid year seed object scope")
		}
		if _, err := hex.DecodeString(o.ETag); err != nil {
			return nil, errors.New("invalid object digest")
		}
		seen[uri] = true
		df := directFile{table: table, path: f.Path, uri: uri, rows: f.Rows, size: f.Size, footer: f.Footer, groups: f.Groups, partitions: part}
		for i, stat := range f.Stats {
			if stat.ID != table.columns[i].id || stat.Size <= 0 || stat.Nulls < 0 || stat.Values != f.Rows-stat.Nulls || stat.Values < 0 || (stat.Min == nil) != (stat.Max == nil) {
				return nil, errors.New("invalid year seed file statistics")
			}
			df.stats = append(df.stats, directColumnStats{size: stat.Size, nulls: stat.Nulls, min: stat.Min, max: stat.Max})
		}
		if table.name == "current_events" {
			if f.Groups != int((f.Rows+yearSeedRowGroupRows-1)/yearSeedRowGroupRows) {
				return nil, errors.New("incorrect year seed event row groups")
			}
			i := slices.IndexFunc(table.columns, func(c directColumn) bool { return c.name == "event_time" && c.kind == "timestamptz" })
			if i < 0 || f.Stats[i].Nulls != 0 || !yearSeedValidFileBounds(f.Stats[i].Min, f.Stats[i].Max, part, m.Period) {
				return nil, errors.New("year seed event file crosses time period or lacks timestamp bounds")
			}
		}
		files = append(files, df)
		tableRows[table.name] += f.Rows
	}
	if int64(len(files)) > 2*r.Rows+2 || tableRows["current_events"] != r.Rows || tableRows["heads"] != r.Rows || tableRows["identity_links"] != tableRows["identity_profiles"] || tableRows["identity_profiles"] > m.Events["$identify"] {
		return nil, errors.New("incorrect year seed file row totals")
	}
	return files, nil
}
func InstallYearSeed(ctx context.Context, db *sql.DB, cfg DuckLakeConfig, project string, r YearSeedReceipt, m YearSeedManifest) error {
	if project != r.Scope.Key.ProjectID {
		return errors.New("receipt project mismatch")
	}
	c, err := yearSeedCatalogFromReceipt(ctx, cfg, r)
	if err != nil {
		return err
	}
	defer c.remote.transport.CloseIdleConnections()
	files, err := yearSeedValidateManifest(c, r, m)
	if err != nil {
		return err
	}
	// Check the exact immutable object bytes by matching the single-part
	// content ETag and size from the protected manifest. Do not fetch payloads.
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(12)
	for i, f := range files {
		group.Go(func() error {
			key := strings.TrimPrefix(f.uri, "s3://"+c.remote.Config.Bucket+"/")
			for attempt := 0; attempt < 3; attempt++ {
				h, err := c.remote.client.HeadObject(work, &s3.HeadObjectInput{Bucket: aws.String(c.remote.Config.Bucket), Key: aws.String(key)})
				if err == nil {
					if aws.ToInt64(h.ContentLength) != f.size || strings.Trim(aws.ToString(h.ETag), "\"") != m.Files[i].ETag {
						return errors.New("year seed object identity changed")
					}
					return nil
				}
				if work.Err() != nil {
					return work.Err()
				}
			}
			return errors.New("year seed object unavailable")
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var locked bool
	if err := tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock($1)", projectAdvisoryKey(r.Scope.Key)).Scan(&locked); err != nil || !locked {
		return errors.New("year seed project is not offline")
	}
	state, err := yearSeedScope(ctx, tx, project)
	if err != nil {
		return err
	}
	if state.Scope != r.Scope || state.Generation != r.Generation {
		return errDirectSnapshotConflict
	}
	// A restored control DB may have the same empty catalog head but an older
	// sequence. Never register reserved IDs if the sequence no longer covers
	// the receipt's reservation.
	var sequenceLast int64
	var sequenceCalled bool
	reservedLast := r.FirstID + ((r.Rows-1)/SharedEventIDBlockSize)*SharedEventIDBlockSize
	if err := tx.QueryRowContext(ctx, `SELECT last_value,is_called FROM shared_event_id_sequence`).Scan(&sequenceLast, &sequenceCalled); err != nil || !sequenceCalled || sequenceLast < reservedLast {
		return errors.New("year seed event ID reservation no longer covered by sequence")
	}

	current, l, err := yearSeedLoadCatalog(ctx, tx, c.remote, state.Scope)
	if err != nil {
		return err
	}
	if current.snapshot.id != c.snapshot.id || current.snapshot.schemaVersion != c.snapshot.schemaVersion || current.snapshot.nextCatalogID != c.snapshot.nextCatalogID || current.snapshot.nextFileID != c.snapshot.nextFileID || !current.snapshot.time.Equal(c.snapshot.time) || !seedEqualJSON(l.columns, r.Columns) || !seedEqualJSON(l.partitions, r.Partitions) {
		return errDirectSnapshotConflict
	}
	if err := current.commitSnapshot(ctx, files, nil); err != nil {
		return err
	}
	return tx.Commit()
}

func seedEqualJSON(a, b []byte) bool {
	var x, y bytes.Buffer
	return json.Compact(&x, a) == nil && json.Compact(&y, b) == nil && bytes.Equal(x.Bytes(), y.Bytes())
}

type YearSeedVerification struct {
	Failure                   string `json:"failure,omitempty"`
	VisibleRows, PhysicalRows int64
	DayEventGroups            int
	TableCounts               map[string]int64
	SampleParity              []string
}

// VerifyYearSeed compares the complete base-table occurrence totals and then
// checks the public SQL surface through both production reader paths.
func VerifyYearSeed(ctx context.Context, cfg DuckLakeConfig, r YearSeedReceipt, m YearSeedManifest, scratch string) (result YearSeedVerification, err error) {
	phase := "manifest"
	defer func() {
		if err != nil {
			result.Failure = phase
		}
	}()
	c, err := yearSeedCatalogFromReceipt(ctx, cfg, r)
	if err != nil {
		return result, err
	}
	defer c.remote.transport.CloseIdleConnections()
	if _, err = yearSeedValidateManifest(c, r, m); err != nil {
		return result, err
	}
	cfg.Directory = scratch
	cfg.SharedSourceID = r.Scope.Key.SourceID
	cfg.DisableCleanup = true
	cfg.MaintenanceInterval = 24 * time.Hour
	disabled := false
	cfg.QueryOwnedMetadata = &disabled
	phase = "fallback_store"
	disabledStore, err := NewDuckLake(cfg)
	if err != nil {
		return result, errors.New("fallback store unavailable")
	}
	defer func() { _ = disabledStore.Close() }()
	fallback, err := NewHostedReader(disabledStore)
	if err != nil {
		return result, err
	}
	p, release, err := fallback.lease(ctx, r.Scope.Key.ProjectID)
	if err != nil {
		return result, errors.New("fallback lease unavailable")
	}
	defer func() {
		if release != nil {
			release()
		}
	}()
	phase = "physical_counts"
	rows, err := p.DB.QueryContext(ctx, `SELECT CAST(CAST(event_time AS DATE) AS VARCHAR),event,count(*),count(*) FILTER (WHERE identity_snapshot='') FROM lake.current_events WHERE project_id=? GROUP BY 1,2`, r.Scope.Key.ProjectID)
	if err != nil {
		return result, errors.New("physical day-event totals query failed")
	}
	seen := map[string]map[string]bool{}
	for rows.Next() {
		var day, name string
		var n, visible int64
		if err := rows.Scan(&day, &name, &n, &visible); err != nil {
			rows.Close()
			return result, err
		}
		if seen[day] == nil {
			seen[day] = map[string]bool{}
		}
		if n <= 0 || m.DayEvents[day][name] != n || seen[day][name] || (name == "$identify" && visible != 0) || (name != "$identify" && visible != n) {
			rows.Close()
			return result, errors.New("physical day-event counts differ")
		}
		seen[day][name] = true
		result.PhysicalRows += n
		result.DayEventGroups++
		result.VisibleRows += visible
	}
	err = rows.Err()
	rows.Close()
	if err != nil || result.PhysicalRows != r.Rows {
		return result, errors.New("physical day-event totals incomplete")
	}
	for day, counts := range m.DayEvents {
		if len(counts) != len(seen[day]) {
			return result, errors.New("physical day-event groups missing")
		}
	}

	phase = "physical_table_counts"
	result.TableCounts = map[string]int64{"current_events": result.PhysicalRows}
	expectedCounts := m.Counts(r)
	for _, table := range []string{"heads", "identity_links", "identity_profiles"} {
		var count int64
		if err := p.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake."+table).Scan(&count); err != nil || expectedCounts[table] != count {
			return result, errors.New("physical table row count differs")
		}
		result.TableCounts[table] = count
	}
	release()
	release = nil
	enabled := true
	cfg.QueryOwnedMetadata = &enabled
	cfg.Directory = scratch + "/owned"
	phase = "owned_store"
	ownedStore, err := NewDuckLake(cfg)
	if err != nil {
		return result, errors.New("owned store unavailable")
	}
	defer func() { _ = ownedStore.Close() }()
	owned, err := NewHostedReader(ownedStore)
	if err != nil {
		return result, err
	}
	limits := DefaultQueryExecutionLimits()
	limits.Timeout = 5 * time.Minute
	// Keep the sample within one event-time partition and one bounded day.
	limits.TimeRange = &QueryTimeRange{From: yearSeedEnd.AddDate(0, 0, -7), To: yearSeedEnd.AddDate(0, 0, -6)}
	for _, query := range []struct{ name, sql string }{
		{"visible-event-counts", `SELECT event,count(*) AS n FROM events GROUP BY 1 ORDER BY 1`},
		{"page-viewed-plan", `SELECT json_extract_string(properties,'$.plan') AS plan,count(*) AS n FROM events WHERE event='page_viewed' GROUP BY 1 ORDER BY 1`},
		{"identity-person", `SELECT CASE WHEN person_id=distinct_id THEN 'direct' ELSE 'linked' END AS mapping,count(*) AS n,count(DISTINCT person_id) AS people FROM events GROUP BY 1 ORDER BY 1`},
	} {
		phase = "fallback_sample_" + query.name
		a, err := fallback.Query(ctx, r.Scope.Key.ProjectID, query.sql, nil, limits)
		if err != nil {
			return result, errors.New("fallback sample failed: " + query.name)
		}
		bound := false
		traced := WithHostedQueryTrace(ctx, func(name string, _ uint64) {
			if name == "query_owned_bind" {
				bound = true
			}
		})
		phase = "owned_sample_" + query.name
		b, err := owned.Query(traced, r.Scope.Key.ProjectID, query.sql, nil, limits)
		if err != nil || !bound {
			return result, errors.New("owned sample failed or fell back: " + query.name)
		}
		left, _ := json.Marshal(a.Data)
		right, _ := json.Marshal(b.Data)
		if !bytes.Equal(left, right) {
			return result, errors.New("reader sample differs: " + query.name)
		}
		if query.name == "visible-event-counts" {
			day := limits.TimeRange.From.Format("2006-01-02")
			expectedGroups := len(m.DayEvents[day])
			if m.DayEvents[day]["$identify"] > 0 {
				expectedGroups--
			}
			if len(a.Data) != expectedGroups {
				return result, errors.New("visible day groups missing")
			}

			for _, row := range a.Data {
				var name, n string
				if json.Unmarshal(row["event"], &name) != nil || json.Unmarshal(row["n"], &n) != nil {
					return result, errors.New("invalid visible count sample")
				}
				count, err := strconv.ParseInt(n, 10, 64)
				if err != nil || name == "$identify" || m.DayEvents[day][name] != count {
					return result, errors.New("visible sample count differs")
				}
			}
		}
		result.SampleParity = append(result.SampleParity, query.name)
	}
	return result, nil
}

// Counts returns only allowlisted analytical table labels and numeric totals.
func (m YearSeedManifest) Counts(r YearSeedReceipt) map[string]int64 {
	var columns []directLayoutColumn
	if json.Unmarshal(r.Columns, &columns) != nil {
		return nil
	}
	names := map[int64]string{}
	for _, c := range columns {
		if slices.Contains([]string{"current_events", "heads", "identity_links", "identity_profiles"}, c.TableName) {
			names[c.TableID] = c.TableName
		}
	}
	counts := map[string]int64{}
	for _, f := range m.Files {
		if name := names[f.Metadata.TableID]; name != "" {
			counts[name] += f.Metadata.Rows
		}
	}
	return counts
}
