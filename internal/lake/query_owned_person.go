package lake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

const (
	queryOwnedPersonOverride = "_pc_person_override"
	queryOwnedPersonLookup   = "pc_person_index_lookup"
	queryOwnedPersonKeyType  = "STRUCT(i BIGINT,s VARCHAR)"
)

type personOverride struct{ old, final int64 }

// Cache immutable snapshot overrides across ordinary capture deltas. On a link
// or dictionary change, a new manifest gets a fresh cache; old readers retain
// their own snapshot. The dense array is created only for nontrivial maps.
type personOverrideCache struct {
	mu            sync.Mutex
	loaded, valid bool
	changes       []personOverride
}

func sameOwnedPersonLinks(a, b *queryOwnedManifest) bool {
	count := 0
	for id, f := range a.files {
		if f.table != "identity_links" {
			continue
		}
		count++
		old := b.files[id]
		if old.queryOwnedObject != f.queryOwnedObject || old.begin != f.begin || old.rows != f.rows || !slices.Equal(old.deletes, f.deletes) {
			return false
		}
	}
	for _, f := range b.files {
		if f.table == "identity_links" {
			count--
		}
	}
	return count == 0
}

// The plan is owned by one pinned manifest and connection. A zero override
// requires the exact distinct-ID join; -1 means empty resolved person.
type queryOwnedPersonPlan struct {
	indexed, legacy, project string
	maxIndex                 int64
	changes                  []personOverride
	incomplete               bool
	token                    int64
	dense                    bool
}

func personOverrideIndices(indices map[string]int64, links map[string]string) []int64 {
	resolved := make([]int64, len(indices))
	seen := make([]bool, len(indices))
	inbound := make(map[string]bool, len(links))
	for _, target := range links {
		inbound[target] = true
	}
	for id, idx := range indices {
		if idx < 1 || idx > int64(len(resolved)) || seen[idx-1] {
			return nil
		}
		final := idx
		if id == "" {
			final = -1
		}
		if target, linked := links[id]; linked {
			// The projection uses a one-hop mapping. A linked actor that is
			// also a target can split its old group, requiring raw resolution.
			if inbound[id] {
				final = 0
			} else if target == "" {
				final = -1
			} else {
				final = indices[target]
			}
		}
		seen[idx-1] = true
		resolved[idx-1] = final
	}
	return resolved
}

func (m *queryOwnedManifest) personChanges(ctx context.Context, conn *sql.Conn, oldestVersion int64, paths map[string]string) ([]personOverride, bool, error) {
	// A query selecting only rewritten files after the last link commit
	// needs no identity dictionary read, even if other periods are older.
	changed := false
	for _, file := range m.files {
		if file.table == "identity_links" && file.begin > oldestVersion {
			changed = true
			break
		}
	}
	if !changed {
		if empty, ok := m.personIndex[""]; ok {
			return []personOverride{{old: empty, final: -1}}, true, nil
		}
		return nil, true, nil
	}

	cache := m.personOverrides
	if cache == nil {
		cache = &personOverrideCache{}
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.loaded {
		return cache.changes, cache.valid, nil
	}

	// Build one conservative override map for all currently indexed periods.
	// Select only links added since the oldest safe period; use the pinned
	// complete link relation to detect incoming links that imply a split.
	for _, file := range m.files {
		if file.table == "current_events" {
			if version, ok := directCompactionPersonVersion(file.path); ok && version >= m.personUnsafeAfter && version <= m.head.snapshot {
				oldestVersion = min(oldestVersion, version)
			}
		}
	}
	var changedFiles []queryOwnedFile
	for _, file := range m.files {
		if file.table == "identity_links" && file.begin > oldestVersion {
			changedFiles = append(changedFiles, file)
		}
	}
	slices.SortFunc(changedFiles, func(a, b queryOwnedFile) int { return strings.Compare(a.path, b.path) })
	changedSQL := queryOwnedTableSQL(m.tables["identity_links"], changedFiles, paths, m.head.snapshot)
	rows, err := conn.QueryContext(ctx, `WITH changed AS MATERIALIZED (SELECT DISTINCT anonymous_id FROM (`+changedSQL+`)),
 current_links AS NOT MATERIALIZED (SELECT anonymous_id,identified_id FROM temp.main._pc_owned_identity_links)
SELECT c.anonymous_id,l.identified_id,
       EXISTS(SELECT 1 FROM current_links t WHERE t.identified_id=c.anonymous_id) AS inbound
FROM changed c LEFT JOIN current_links l ON l.anonymous_id=c.anonymous_id`)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	changes := make(map[int64]int64)
	seen := make(map[string]bool)
	if empty, ok := m.personIndex[""]; ok {
		changes[empty] = -1
	}
	for rows.Next() {
		var raw, target sql.NullString
		var inbound bool
		if err := rows.Scan(&raw, &target, &inbound); err != nil {
			return nil, false, err
		}
		if !raw.Valid || !target.Valid || seen[raw.String] {
			cache.loaded = true
			return nil, false, nil
		}
		seen[raw.String] = true
		old, ok := m.personIndex[raw.String]
		if !ok {
			continue
		}
		var final int64
		if !inbound {
			if target.String == "" {
				final = -1
			} else {
				final = m.personIndex[target.String]
			}
		}
		if old != final {
			changes[old] = final
		}
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	for old, final := range changes {
		cache.changes = append(cache.changes, personOverride{old, final})
	}
	slices.SortFunc(cache.changes, func(a, b personOverride) int {
		if a.old < b.old {
			return -1
		}
		if a.old > b.old {
			return 1
		}
		return 0
	})
	cache.loaded, cache.valid = true, true
	return cache.changes, true, nil
}

func (p analyticalProject) prepareQueryOwnedPersonPlan(ctx context.Context, conn *sql.Conn, files []queryOwnedFile, paths map[string]string) (*queryOwnedPersonPlan, func(), error) {
	m := p.manifest
	if len(m.personIndex) == 0 {
		return nil, nil, nil
	}
	var indexed, legacy []queryOwnedFile
	oldest := int64(math.MaxInt64)
	plan := &queryOwnedPersonPlan{maxIndex: int64(len(m.personIndex))}
	for _, file := range files {
		if version, ok := directCompactionPersonVersion(file.path); ok && version >= m.personUnsafeAfter && version <= m.head.snapshot {
			indexed = append(indexed, file)
			oldest = min(oldest, version)
			plan.incomplete = plan.incomplete || !directCompactionPersonComplete(file.path)
		} else {
			legacy = append(legacy, file)
		}
	}
	if len(indexed) == 0 {
		return nil, nil, nil
	}
	changes, valid, err := m.personChanges(ctx, conn, oldest, paths)
	if err != nil || !valid {
		return nil, nil, err
	}
	plan.changes = changes
	plan.dense = len(changes) > 32
	var finish func()
	cleanup := func() {
		if finish != nil {
			finish()
		}
		if plan.dense {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err := conn.ExecContext(ctx, "RESET VARIABLE "+queryOwnedPersonOverride); err != nil {
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}
	}
	if plan.dense {
		// Native O(1) dictionary lookup against a constant list, with no join
		// or string ID in the materialized event scan.
		overrides := make([]int64, len(m.personIndex))
		for i := range overrides {
			overrides[i] = int64(i + 1)
		}
		for _, change := range changes {
			overrides[change.old-1] = change.final
		}
		if _, err := conn.ExecContext(ctx, "SET VARIABLE "+queryOwnedPersonOverride+" = ?::BIGINT[]", overrides); err != nil {
			cleanup()
			return nil, nil, err
		}
	}
	if plan.incomplete || len(legacy) > 0 || len(plan.unresolved()) > 0 {
		// Legacy/fallback rows use the immutable Go dictionary, avoiding a
		// full registry table copy in DuckDB for every query.
		if p.query.personLookup == nil {
			cleanup()
			return nil, nil, nil
		}
		plan.token, finish = p.query.personLookup.pin(m.personIndex)
	}
	table := m.tables["current_events"]
	indexTable := table
	indexTable.columns = append(slices.Clone(table.columns), directPersonColumn)
	plan.indexed = queryOwnedTableSQL(indexTable, indexed, paths, m.head.snapshot)
	if len(legacy) > 0 {
		plan.legacy = queryOwnedTableSQL(table, legacy, paths, m.head.snapshot)
	}
	HostedQueryPhase(ctx, fmt.Sprintf("query_owned_person_overrides:%d", len(changes)), p.engineID)
	return plan, cleanup, nil
}

func (plan *queryOwnedPersonPlan) unresolved() []string {
	var result []string
	for _, change := range plan.changes {
		if change.final == 0 {
			result = append(result, strconv.FormatInt(change.old, 10))
		}
	}
	return result
}

func (plan *queryOwnedPersonPlan) lookup() string {
	if plan.dense {
		return "coalesce(list_extract(getvariable(" + LakeLiteral(queryOwnedPersonOverride) + "),person_idx),0)"
	}
	if len(plan.changes) == 0 {
		return "person_idx"
	}
	var sql strings.Builder
	sql.WriteString("CASE person_idx")
	for _, change := range plan.changes {
		fmt.Fprintf(&sql, " WHEN %d THEN %d", change.old, change.final)
	}
	sql.WriteString(" ELSE person_idx END")
	return sql.String()
}

func (plan *queryOwnedPersonPlan) prefix(project string, window *QueryTimeRange, bucket, buckets int) string {
	visibility := "project_id=" + LakeLiteral(project) + " AND identity_snapshot=''"
	if window != nil {
		visibility += " AND " + eventTimeBound(window.From, true) + " AND " + eventTimeBound(window.To, false)
	}
	indexed := "SELECT event,event_time,timestamp,distinct_id,person_idx," + plan.lookup() + " AS resolved FROM (" + plan.indexed + ") WHERE " + visibility
	knownRows := func(person string) string {
		selectSQL := "SELECT event,event_time,timestamp," + person + " AS person_id FROM indexed WHERE resolved<>0"
		if buckets == 1 {
			return selectSQL
		}
		base, moved := plan.physicalPredicates(bucket, buckets)
		if moved != "" {
			return selectSQL + " AND (" + base + ") UNION ALL " + selectSQL + " AND (" + moved + ")"
		}
		return selectSQL + " AND (" + base + ")"
	}
	if plan.token == 0 {
		// Complete files and completely resolved overrides: only dense
		// integer keys, no identity-links or registry access on event rows.
		known := knownRows("CASE WHEN resolved<0 THEN NULL ELSE resolved END")
		predicate := "true"
		if buckets > 1 {
			lo, hi := plan.addressRange(bucket, buckets)
			predicate = fmt.Sprintf("coalesce(person_id,0) BETWEEN %d AND %d", lo, hi)
		}
		return "WITH indexed AS NOT MATERIALIZED (" + indexed + "), events AS NOT MATERIALIZED (SELECT * FROM (" + known + ") WHERE " + predicate + ") "
	}
	known := knownRows("CASE WHEN resolved<0 THEN NULL ELSE struct_pack(i:=resolved,s:=NULL::VARCHAR) END")
	var fallbackPredicates []string
	if plan.incomplete {
		fallbackPredicates = append(fallbackPredicates, "person_idx IS NULL")
	}
	if unresolved := plan.unresolved(); len(unresolved) > 0 {
		fallbackPredicates = append(fallbackPredicates, "person_idx IN ("+strings.Join(unresolved, ",")+")")
	}
	fallback := ""
	if len(fallbackPredicates) > 0 {
		fallback = "SELECT event,event_time,timestamp,distinct_id FROM indexed WHERE " + strings.Join(fallbackPredicates, " OR ")
	}
	if plan.legacy != "" {
		if fallback != "" {
			fallback += " UNION ALL "
		}
		fallback += "SELECT event,event_time,timestamp,distinct_id FROM (" + plan.legacy + ") WHERE " + visibility
	}
	resolved := "SELECT f.event,f.event_time,f.timestamp,coalesce(l.identified_id,f.distinct_id) AS person FROM fallback f LEFT JOIN temp.main._pc_owned_identity_links l ON l.anonymous_id=f.distinct_id"
	raw := fmt.Sprintf("SELECT event,event_time,timestamp,CASE WHEN nullif(person,'') IS NULL THEN NULL ELSE struct_pack(i:=idx,s:=CASE WHEN idx IS NULL THEN person END) END AS person_id FROM (SELECT *,%s(person,%d::BIGINT) AS idx FROM fallback_resolved)", queryOwnedPersonLookup, plan.token)
	predicate := "true"
	if buckets > 1 {
		lo, hi := plan.addressRange(bucket, buckets)
		predicate = fmt.Sprintf("(person_id.i BETWEEN %d AND %d OR (person_id.i IS NULL AND person_id IS NOT NULL AND hash(person_id.s) %% %d = %d) OR (person_id IS NULL AND %d=0))", lo, hi, buckets, bucket, bucket)
	}
	return "WITH indexed AS NOT MATERIALIZED (" + indexed + "), fallback AS NOT MATERIALIZED (" + fallback + "), fallback_resolved AS NOT MATERIALIZED (" + resolved + "), events AS NOT MATERIALIZED (SELECT * FROM (" + known + " UNION ALL " + raw + ") WHERE " + predicate + ") "
}

// Contiguous ranges align to physical buckets until the number of partitions
// exceeds the number of address ranges. Reversing the bucket's low bits makes
// retry remainder classes (i,n) -> (i,2n),(i+n,2n) exactly split the range.
func (plan *queryOwnedPersonPlan) addressRange(bucket, buckets int) (int64, int64) {
	physical := uint64(plan.maxIndex/directPersonBucketWidth + 1)
	span := int64(uint64(1)<<bits.Len64(physical-1)) * directPersonBucketWidth
	order := int64(bits.Reverse64(uint64(bucket)) >> (64 - bits.TrailingZeros64(uint64(buckets))))
	lo := span * order / int64(buckets)
	hi := span*(order+1)/int64(buckets) - 1
	return lo, hi
}

func (plan *queryOwnedPersonPlan) physicalPredicates(bucket, buckets int) (string, string) {
	lo, hi := plan.addressRange(bucket, buckets)
	base := fmt.Sprintf("person_idx BETWEEN %d AND %d", lo, hi)
	var moved []string
	for _, change := range plan.changes {
		if change.final == 0 {
			continue
		}
		final := max(0, change.final)
		if (change.old < lo || change.old > hi) && final >= lo && final <= hi {
			moved = append(moved, strconv.FormatInt(change.old, 10))
		}
	}
	if len(moved) == 0 {
		return base, ""
	}
	return base, "person_idx IN (" + strings.Join(moved, ",") + ")"
}

// Reuse the tested template algorithms and result merger. Only the input
// relation and nonempty-person predicate change for the private key type.
func (plan *queryOwnedPersonPlan) query(project, canonical string, window *QueryTimeRange, template personBucketTemplate, bucket, buckets int) (string, string) {
	prefix := plan.prefix(project, window, bucket, buckets)
	if template.name == "heavy-distinct" {
		return prefix, "SELECT count(DISTINCT person_id) AS people FROM events"
	}
	if statement, ok := personBucketFunnelSQL(template); ok {
		return prefix, strings.ReplaceAll(statement, "nullif(person_id,'')", "person_id")
	}
	if statement, ok := personBucketRetentionSQL(template, 0, 1, window); ok {
		keyType := "BIGINT"
		if plan.token != 0 {
			keyType = queryOwnedPersonKeyType
		}
		prefix = strings.TrimSuffix(prefix, " ") + ", raw_events AS NOT MATERIALIZED (SELECT person_id AS distinct_id,event,event_time FROM events), person_links AS NOT MATERIALIZED (SELECT NULL::" + keyType + " AS anonymous_id,NULL::" + keyType + " AS identified_id WHERE false) "
		return prefix, strings.ReplaceAll(statement, "nullif(person_id,'')", "person_id")
	}
	return prefix, strings.ReplaceAll(template.sql, "nullif(person_id,'')", "person_id")
}

// Only trusted, generated queries call this private function. A lookup is
// scoped to one engine and one execution token, with immutable dictionary
// ownership until every partial result has finished.
type personRegistryLookup struct {
	next   atomic.Int64
	maps   sync.Map
	config duckdb.ScalarFuncConfig
}

func (r *personRegistryLookup) Config() duckdb.ScalarFuncConfig { return r.config }
func (r *personRegistryLookup) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowExecutor: func(args []driver.Value) (any, error) {
		value, ok := r.maps.Load(args[1].(int64))
		if !ok {
			return nil, fmt.Errorf("person dictionary not pinned")
		}
		if idx, ok := value.(map[string]int64)[args[0].(string)]; ok {
			return idx, nil
		}
		return nil, nil
	}}
}

func (r *personRegistryLookup) pin(indices map[string]int64) (int64, func()) {
	token := r.next.Add(1)
	r.maps.Store(token, indices)
	return token, func() { r.maps.Delete(token) }
}

func registerPersonRegistryLookup(ctx context.Context, db *sql.DB) (*personRegistryLookup, error) {
	text, err := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	if err != nil {
		return nil, err
	}
	integer, err := duckdb.NewTypeInfo(duckdb.TYPE_BIGINT)
	if err != nil {
		return nil, err
	}
	lookup := &personRegistryLookup{config: duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{text, integer}, ResultTypeInfo: integer}}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := duckdb.RegisterScalarUDF(conn, queryOwnedPersonLookup, lookup); err != nil {
		return nil, err
	}
	return lookup, nil
}
