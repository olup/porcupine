package lake

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/olup/porcupine/internal/buildinfo"
	"github.com/olup/porcupine/internal/nativequery"
)

const (
	queryOwnedPartialNamespace = "closed-month-partials-v1"
	queryOwnedPartialMaxBytes  = 1 << 20
	queryOwnedPartialTimeout   = time.Second
)

// One digest per closed-month file set, including files pruned by the
// query's event predicate. Multi-month and unknown-bound files contribute
// to a common conservative digest. Never depend on a worker's thread count.
type queryOwnedPartialFingerprint struct {
	prefix, basis, uncertain string
	day                      string
	manifest                 *queryOwnedManifest
	monthByID                map[int64]time.Time
	months                   map[time.Time]hash.Hash
	window                   *QueryTimeRange
}

func partialHashWrite(h hash.Hash, s string) { fmt.Fprintf(h, "%d:%s", len(s), s) }
func partialHashFile(h hash.Hash, id int64, f queryOwnedFile, snapshot int64) {
	write := func(s string) { partialHashWrite(h, s) }
	write(fmt.Sprint(id))
	write(f.path)
	write(f.key)
	write(fmt.Sprint(f.size, ",", f.rows, ",", f.timeNonNull))
	write(f.minTime.UTC().Format(time.RFC3339Nano))
	write(f.maxTime.UTC().Format(time.RFC3339Nano))
	write(fmt.Sprint(f.eventBounds.min))
	write(fmt.Sprint(f.eventBounds.max))
	write(fmt.Sprint(f.eventBounds.exact, ",", len(f.deletes)))
	for _, ref := range f.deletes {
		write(ref.path)
		write(ref.key)
		write(fmt.Sprint(ref.size))
	}
	if len(f.deletes) != 0 {
		// Position deletes can contain snapshot-specific records. In
		// that case never reuse across snapshots even if refs match.
		write(fmt.Sprint(snapshot))
	}
}
func (p analyticalProject) queryOwnedPartialFingerprint(canonical string, args []any, limits QueryExecutionLimits) *queryOwnedPartialFingerprint {
	if p.manifest == nil || p.sharedStore == nil || p.sharedStore.Remote == nil ||
		p.sharedStore.Config.Encrypted || limits.PartialCacheScope == "" ||
		len(limits.PartialCacheScope) > 1024 || limits.InternalParameter != "" ||
		limits.EventSelection != nil || !CacheableQueryText(canonical, nil) {
		return nil
	}
	m := p.manifest
	scope := m.head.scope
	if p.projectID != scope.Key.ProjectID || p.query == nil || p.query.head.scope != scope {
		return nil
	}
	prefix, err := p.sharedStore.Remote.hostedStreamObjectPrefix(scope, queryOwnedPartialNamespace)
	if err != nil {
		return nil
	}
	h := sha256.New()
	write := func(s string) { partialHashWrite(h, s) }
	write(queryOwnedPartialNamespace)
	write(buildinfo.Version)
	write(scope.Key.SourceID)
	write(scope.Key.ProjectID)
	write(scope.CatalogID)
	write(scope.StreamID)
	write(limits.PartialCacheScope)
	write(canonical)
	write(fmt.Sprint(len(args)))
	for _, v := range args {
		arg, ok := v.(sql.NamedArg)
		if !ok {
			return nil
		}
		value, ok := arg.Value.(string)
		if !ok || queryCacheClockTerms.MatchString(value) || strings.ContainsAny(value, "\x00\\") {
			return nil
		}
		write(arg.Name)
		write(value)
	}
	write(m.head.settings)
	write(fmt.Sprint(m.head.witness.schemaVersion))
	table, ok := m.tables["current_events"]
	if !ok || len(table.columns) == 0 {
		return nil
	}
	write(fmt.Sprint(table.id))
	write(table.path)
	write(fmt.Sprint(len(table.columns)))
	for _, column := range table.columns {
		write(fmt.Sprint(column.id, ",", column.name, ",", column.kind, ",", column.nullable, ",", column.begin, ",", column.initialDefaultNull))
	}
	fingerprint := &queryOwnedPartialFingerprint{prefix: prefix, basis: hex.EncodeToString(h.Sum(nil)), manifest: m, day: time.Now().UTC().Format("20060102"),
		monthByID: make(map[int64]time.Time), months: make(map[time.Time]hash.Hash), window: limits.TimeRange}
	uncertain := sha256.New()
	for _, id := range slices.Sorted(maps.Keys(m.files)) {
		file := m.files[id]
		if file.table != "current_events" {
			continue
		}
		at := file.minTime.UTC()
		start := time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC)
		end := start.AddDate(0, 1, 0)
		if !file.timeNonNull || file.minTime.IsZero() || file.maxTime.Before(file.minTime) || !file.maxTime.Before(end) {
			partialHashFile(uncertain, id, file, m.head.snapshot)
			continue
		}
		if end.After(m.head.witness.time) {
			continue
		}
		fingerprint.monthByID[id] = start
		if fingerprint.months[start] == nil {
			fingerprint.months[start] = sha256.New()
		}
		partialHashFile(fingerprint.months[start], id, file, m.head.snapshot)
	}
	fingerprint.uncertain = hex.EncodeToString(uncertain.Sum(nil))
	return fingerprint
}

// Units may be smaller than one month to respect the partition executor's
// memory budget. Identify the exact subset too, since file units can vary
// by worker configuration. Only fully covered closed-period units qualify.
func (f *queryOwnedPartialFingerprint) key(unit map[int64]bool) string {
	if f == nil || len(unit) == 0 {
		return ""
	}
	h := sha256.New()
	write := func(s string) { partialHashWrite(h, s) }
	write(f.basis)
	write(f.uncertain)
	var month time.Time
	for _, id := range slices.Sorted(maps.Keys(unit)) {
		file, ok := f.manifest.files[id]
		start := f.monthByID[id]
		if !ok || start.IsZero() || !month.IsZero() && !month.Equal(start) ||
			f.window != nil && !file.inside(f.window) || file.key != "" || file.size <= 0 || file.rows <= 0 {
			return ""
		}
		for _, ref := range file.deletes {
			if ref.key != "" || ref.size <= 0 {
				return ""
			}
		}
		month = start
		write(fmt.Sprint(id))
	}
	write(month.Format("2006-01"))
	write(hex.EncodeToString(f.months[month].Sum(nil)))
	return f.prefix + f.day + "/" + hex.EncodeToString(h.Sum(nil)) + ".json"
}

type queryOwnedPartialRows struct {
	rows  [][]json.RawMessage
	bytes int
}

func (r *queryOwnedPartialRows) append(values []json.RawMessage) {
	if r.bytes > queryOwnedPartialMaxBytes {
		return
	}
	r.bytes += len(values)*32 + 64
	for _, value := range values {
		r.bytes += len(value)
	}
	if r.bytes > queryOwnedPartialMaxBytes {
		r.rows = nil
		return
	}
	r.rows = append(r.rows, slices.Clone(values))
}

type queryOwnedPartialEnvelope struct {
	Key     string                  `json:"key"`
	Columns []AnalyticsResultColumn `json:"columns"`
	Rows    json.RawMessage         `json:"rows"`
	SHA256  string                  `json:"sha256"`
}

func encodeQueryOwnedPartial(key string, m *queryOwnedMerge, captured *queryOwnedPartialRows) []byte {
	if captured.bytes > queryOwnedPartialMaxBytes {
		return nil
	}
	// Preserve DuckDB's raw JSON tokens. Embedding RawMessage directly
	// would let encoding/json escape e.g. "<" differently, splitting
	// identical group keys in the cached and freshly executed units.
	tokens := make([][]string, len(captured.rows))
	for i, row := range captured.rows {
		tokens[i] = make([]string, len(row))
		for j, value := range row {
			tokens[i][j] = string(value)
		}
	}
	rows, err := json.Marshal(tokens)
	if err != nil {
		return nil
	}
	digest := sha256.Sum256(rows)
	body, err := json.Marshal(queryOwnedPartialEnvelope{Key: key, Columns: m.columns, Rows: rows, SHA256: hex.EncodeToString(digest[:])})
	if err != nil || len(body) > queryOwnedPartialMaxBytes {
		return nil
	}
	return body
}

// Decode and validate into an isolated accumulator before allowing the
// caller to mutate its global merge. Invalid or truncated objects miss.
func decodeQueryOwnedPartial(key string, body []byte, m *queryOwnedMerge, maxRows int) ([][]json.RawMessage, bool) {
	if len(body) == 0 || len(body) > queryOwnedPartialMaxBytes {
		return nil, false
	}
	var envelope queryOwnedPartialEnvelope
	if json.Unmarshal(body, &envelope) != nil || envelope.Key != key || !slices.Equal(envelope.Columns, m.columns) {
		return nil, false
	}
	digest := sha256.Sum256(envelope.Rows)
	if envelope.SHA256 != hex.EncodeToString(digest[:]) {
		return nil, false
	}
	var tokens [][]string
	if json.Unmarshal(envelope.Rows, &tokens) != nil || len(tokens) > maxRows {
		return nil, false
	}
	if !slices.Contains(m.plan.Columns, nativequery.PartitionAggregate("")) && len(tokens) != 1 {
		return nil, false
	}
	check := newQueryOwnedMerge(m.plan, m.columns, m.types)
	if check == nil {
		return nil, false
	}
	check.cap = m.cap
	rows := make([][]json.RawMessage, len(tokens))
	for i, tokenRow := range tokens {
		row := make([]json.RawMessage, len(tokenRow))
		rows[i] = row
		for j, token := range tokenRow {
			row[j] = json.RawMessage(token)
			if !json.Valid(row[j]) {
				return nil, false
			}
		}
		if len(row) != len(m.columns) {
			return nil, false
		}
		for i, value := range row {
			if m.plan.Columns[i] == nativequery.PartitionCount && (string(value) == "null" || strings.HasPrefix(string(value), "-")) {
				return nil, false
			}
			if _, err := duckLakeResultValue(value, m.types[i], 0); err != nil {
				return nil, false
			}
		}
		if check.add(slices.Clone(row), maxRows) != nil {
			return nil, false
		}
	}
	if len(check.groups) != len(rows) {
		return nil, false
	}
	return rows, true
}

func mergeQueryOwnedPartialRows(m *queryOwnedMerge, rows [][]json.RawMessage, maxRows int) error {
	for _, row := range rows {
		if err := m.add(row, maxRows); err != nil {
			return err
		}
	}
	return nil
}

func (p analyticalProject) readQueryOwnedPartial(ctx context.Context, key string, merger *queryOwnedMerge, maxRows int) ([][]json.RawMessage, bool) {
	ctx, cancel := context.WithTimeout(ctx, queryOwnedPartialTimeout)
	defer cancel()
	remote := p.sharedStore.Remote
	out, err := remote.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(remote.Config.Bucket), Key: aws.String(key)}, func(options *s3.Options) {
		// Cache access is optional, and an ordinary miss must not wait
		// for retry backoff before the authoritative query can execute.
		options.RetryMaxAttempts = 1
	})
	if err != nil {
		return nil, false
	}
	defer out.Body.Close()
	if out.ContentLength != nil && (*out.ContentLength <= 0 || *out.ContentLength > queryOwnedPartialMaxBytes) {
		return nil, false
	}
	body, err := io.ReadAll(io.LimitReader(out.Body, queryOwnedPartialMaxBytes+1))
	if err != nil {
		return nil, false
	}
	return decodeQueryOwnedPartial(key, body, merger, maxRows)
}

func (p analyticalProject) writeQueryOwnedPartial(ctx context.Context, key string, merger *queryOwnedMerge, captured *queryOwnedPartialRows) {
	body := encodeQueryOwnedPartial(key, merger, captured)
	if len(body) == 0 || ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, queryOwnedPartialTimeout)
	defer cancel()
	remote := p.sharedStore.Remote
	// Concurrent workers cannot replace an existing immutable answer.
	_, err := remote.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(remote.Config.Bucket), Key: aws.String(key),
		Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body))),
		ContentType: aws.String("application/json"), IfNoneMatch: aws.String("*"),
	}, func(options *s3.Options) {
		options.RetryMaxAttempts = 1
	})
	if err == nil {
		HostedQueryPhase(ctx, "query_owned_partial_fill", p.engineID)
	}
}
