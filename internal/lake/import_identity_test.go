package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/ingest"
)

func historicalTestDB(t testing.TB) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	if _, err = db.Exec(`CREATE SCHEMA lake;` + duckLakeSchema); err != nil {
		t.Fatal(err)
	}
	for _, step := range hostedCatalogSteps {
		if step.version <= 5 {
			if _, err = db.Exec(step.sql); err != nil {
				t.Fatal(err)
			}
		}
	}
	return db
}

func historicalDifferentialRows() []ImportCandidate {
	person := func(target string, version uint64, deleted bool) importer.Row {
		row := nativeImportRow("project", event.NewID(), "$set", target)
		row.Kind = "persons"
		row.Person = importer.Person{InternalID: "internal-" + target, IdentifiedID: target, PersonVersion: version, MappingVersion: math.MaxUint64, Deleted: deleted, Properties: json.RawMessage(fmt.Sprintf(`{"version":%d,"number":9007199254740993}`, version))}
		return row
	}
	identify := func(target, anon string) importer.Row {
		r := nativeImportRow("project", event.NewID(), "$identify", target)
		r.Event.Properties = json.RawMessage(fmt.Sprintf(`{"$anon_distinct_id":%q}`, anon))
		return r
	}
	rows := []importer.Row{
		person("person", 1, false), person("person", 2, false), person("person", 1, false),
		person("anonymous", 1, false), identify("person", "anonymous"), person("person", 3, false),
		person("deleted", 1, true), identify("deleted", "new-anon"), person("deleted", 2, false),
		person("deleted", 3, true), person("deleted", 2, false), identify("deleted", "new-anon"),
		person("live", 1, false), person("foreign", 2, false), identify("linked", "new-anon"),
		nativeImportRow("project", event.NewID(), "page", "person"),
	}
	invalid := person("invalid", 1, false)
	invalid.Person.Properties = json.RawMessage(`[]`)
	rows = append(rows, invalid)
	duplicate := rows[1]
	duplicate.Person.PersonVersion = 100
	rows = append(rows, duplicate)
	rows = append(rows, person("mapping", math.MaxUint64-1, false), person("mapping", math.MaxUint64, false))
	result := make([]ImportCandidate, len(rows))
	for i, row := range rows {
		result[i] = ImportCandidate{Position: int64(i + 1), Row: row}
	}
	// An accepted duplicate wins even over an invalid candidate.
	result[len(result)-3].InvalidReason = "invalid_metadata"
	return result
}

func historicalSeed(t testing.TB, db *sql.DB) {
	t.Helper()
	for _, stmt := range []string{
		`INSERT INTO lake.identity_profiles VALUES ('live',7,'{"live":true}',true),('foreign',8,'{"foreign":true}',false)`,
		`INSERT INTO lake.import_person_state VALUES ('foreign','internal-foreign',1,18446744073709551615,8,false,'another-source')`,
		`INSERT INTO lake.identity_links VALUES ('linked','live',7)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
}

func historicalTableRows(t testing.TB, db *sql.DB, table, order string) []string {
	t.Helper()
	rows, err := db.Query(`SELECT to_json(t)::VARCHAR FROM lake.` + table + ` t ORDER BY ` + order)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var result []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatal(err)
		}
		result = append(result, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func runHistoricalDifferential(t testing.TB, db *sql.DB, candidates []ImportCandidate, overlay, commit bool) ([]event.Event, []importer.ImportCounts) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var state *historicalBatchState
	if overlay {
		ids, _, err := historicalBatchInputs(candidates)
		if err != nil {
			t.Fatal(err)
		}
		state, err = loadHistoricalBatchState(ctx, tx, ids)
		if err != nil {
			t.Fatal(err)
		}
	}
	var canonical []event.Event
	var counts []importer.ImportCounts
	known := map[string]bool{}
	for i, c := range candidates {
		count := importer.ImportCounts{Rows: 1}
		if known[c.Row.Event.UUID] {
			count.Duplicates = 1
			counts = append(counts, count)
			continue
		}
		if c.InvalidReason != "" {
			count.Invalid = 1
			counts = append(counts, count)
			continue
		}
		target, anon := importer.HistoricalStateIDs(c.Row)
		var current importer.HistoricalState
		if overlay {
			current = state.State(target, anon)
		} else {
			current.Target, err = loadNativeHistoricalState(ctx, tx, target)
			if err != nil {
				t.Fatal(err)
			}
			if anon != "" && anon != target {
				current.Anonymous, err = loadNativeHistoricalState(ctx, tx, anon)
				if err != nil {
					t.Fatal(err)
				}
			}
		}
		decision, err := importer.ReduceHistorical(c.Row, current, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		if errors.Is(err, importer.ErrRow) {
			count.Invalid = 1
			counts = append(counts, count)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		count.Accepted, count.Ignored, count.Unresolved = decision.Accepted, decision.Ignored, decision.Unresolved
		counts = append(counts, count)
		if decision.Accepted > 0 {
			e := decision.Event
			e.ID = 9007199254740993 + int64(i)
			if overlay {
				e, err = state.Apply(e, decision)
			} else {
				e, err = applyNativeHistoricalDecision(ctx, tx, e, decision)
			}
			if err != nil {
				t.Fatal(err)
			}
			canonical = append(canonical, e)
			known[e.UUID] = true
		} else if decision.Person != nil {
			if overlay {
				err = state.savePerson(target, *decision.Person, 0)
			} else {
				err = saveNativeImportedPerson(ctx, tx, target, *decision.Person, 0)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if overlay {
		if err := state.Write(ctx, tx); err != nil {
			t.Fatal(err)
		}
	}
	if commit {
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	return canonical, counts
}

func TestHistoricalBatchDifferential(t *testing.T) {
	t.Parallel()
	reference, bulk, neighbor := historicalTestDB(t), historicalTestDB(t), historicalTestDB(t)
	for _, db := range []*sql.DB{reference, bulk, neighbor} {
		historicalSeed(t, db)
	}
	candidates := historicalDifferentialRows()
	tables := map[string]string{"identity_profiles": "identified_id", "identity_links": "anonymous_id", "import_person_state": "distinct_id"}
	before := map[string][]string{}
	for table, order := range tables {
		before[table] = historicalTableRows(t, neighbor, table, order)
	}
	expected, counts := runHistoricalDifferential(t, reference, candidates, false, true)
	// A transaction aborted after all bulk writes leaves the original state.
	got, gotCounts := runHistoricalDifferential(t, bulk, candidates, true, false)
	if !reflect.DeepEqual(got, expected) || !reflect.DeepEqual(gotCounts, counts) {
		t.Fatal("overlay changed per-event snapshots, versions or classification")
	}
	for table, order := range tables {
		if !reflect.DeepEqual(historicalTableRows(t, bulk, table, order), before[table]) {
			t.Fatal("rollback changed", table)
		}
	}
	got, gotCounts = runHistoricalDifferential(t, bulk, candidates, true, true)
	if !reflect.DeepEqual(got, expected) || !reflect.DeepEqual(gotCounts, counts) {
		t.Fatal("retry changed per-event snapshots or classification")
	}
	for table, order := range tables {
		if !reflect.DeepEqual(historicalTableRows(t, bulk, table, order), historicalTableRows(t, reference, table, order)) {
			t.Fatal("final state differs", table)
		}
		if !reflect.DeepEqual(historicalTableRows(t, neighbor, table, order), before[table]) {
			t.Fatal("neighbor changed", table)
		}
	}
	// Explicitly check earlier snapshots were not overwritten by later versions.
	for i := 0; i < 2; i++ {
		var snapshot nativeLiveIdentitySnapshot
		if err := json.Unmarshal([]byte(got[i].IdentitySnapshot), &snapshot); err != nil {
			t.Fatal(err)
		}
		if snapshot.Version != strconv.FormatInt(got[i].ID, 10) || fmt.Sprint(snapshot.Traits["version"]) != strconv.Itoa(i+1) {
			t.Fatalf("snapshot %d: %+v", i, snapshot)
		}
	}
}

func TestHistoricalBatchStoredStateBounds(t *testing.T) {
	t.Parallel()
	for _, test := range []struct{ name, sql string }{
		{"malformed profile", `INSERT INTO lake.identity_profiles VALUES ('person',1,'[]',false)`},
		{"null profile", `INSERT INTO lake.identity_profiles VALUES ('person',1,'null',false)`},
		{"oversized traits", `INSERT INTO lake.identity_profiles VALUES ('person',1,repeat('x',16777217),false)`},
		{"invalid link", `INSERT INTO lake.identity_links VALUES ('person','',1)`},
		{"invalid person", `INSERT INTO lake.import_person_state VALUES ('person','',1,1,1,false,'source')`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			db := historicalTestDB(t)
			if _, err := db.Exec(test.sql); err != nil {
				t.Fatal(err)
			}
			tx, err := db.BeginTx(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := loadHistoricalBatchState(t.Context(), tx, []string{"person"}); err == nil {
				t.Fatal("accepted malformed/oversized stored state")
			}
		})
	}
}

func TestHistoricalBatchRetainedBounds(t *testing.T) {
	t.Parallel()
	rows := make([]ImportCandidate, maxNativeImportIdentityRows+1)
	for i := range rows {
		rows[i].Row = nativeImportRow("p", event.NewID(), "$identify", fmt.Sprint(i))
	}
	if _, _, err := historicalBatchInputs(rows); !errors.Is(err, ErrImportBatchCapacity) {
		t.Fatal(err)
	}
	rows = rows[:1]
	rows[0].Row.Event.Properties = json.RawMessage(strings.Repeat("x", int(maxNativeImportRetainedBytes/4)))
	if _, _, err := historicalBatchInputs(rows); !errors.Is(err, ErrImportBatchCapacity) {
		t.Fatal(err)
	}
}
func loadNativeHistoricalState(ctx context.Context, tx *sql.Tx, id string) (importer.HistoricalIdentityState, error) {
	var state importer.HistoricalIdentityState
	if id == "" {
		return state, nil
	}
	p := &state.Person
	err := tx.QueryRowContext(ctx, `SELECT person_id,person_version,mapping_version,profile_version,deleted,source_id FROM lake.import_person_state WHERE distinct_id=?`, id).Scan(&p.PersonID, &p.PersonVersion, &p.MappingVersion, &p.ProfileVersion, &p.Deleted, &p.SourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return state, err
	}
	p.Found = err == nil
	var traits string
	err = tx.QueryRowContext(ctx, `SELECT traits,version,is_identified FROM lake.identity_profiles WHERE identified_id=?`, id).Scan(&traits, &state.ProfileVersion, &state.Profile.Identified)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return state, err
	}
	if err == nil {
		state.ProfileFound = true
		state.Profile.Traits = json.RawMessage(traits)
	}
	err = tx.QueryRowContext(ctx, `SELECT identified_id,version FROM lake.identity_links WHERE anonymous_id=?`, id).Scan(&state.Link.Target, &state.Link.Version)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return state, err
}
func saveNativeImportedPerson(ctx context.Context, tx *sql.Tx, target string, p importer.HistoricalPersonState, version uint64) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM lake.import_person_state WHERE distinct_id=?`, target); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO lake.import_person_state VALUES(?,?,CAST(? AS UBIGINT),CAST(? AS UBIGINT),?,?,?)`, target, p.PersonID, strconv.FormatUint(p.PersonVersion, 10), strconv.FormatUint(p.MappingVersion, 10), version, p.Deleted, p.SourceID)
	return err
}
func applyNativeHistoricalDecision(ctx context.Context, tx *sql.Tx, e event.Event, d importer.HistoricalDecision) (event.Event, error) {
	if !d.Control {
		return e, nil
	}
	snapshot := emptyLiveIdentitySnapshot(fmt.Sprint(e.ID))
	if profile := d.Profile; profile != nil {
		if _, err := tx.ExecContext(ctx, `DELETE FROM lake.identity_profiles WHERE identified_id=?`, profile.Target); err != nil {
			return e, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake.identity_profiles VALUES(?,?,?,?)`, profile.Target, uint64(e.ID), string(profile.Traits), profile.Identified); err != nil {
			return e, err
		}
		snapshot.IdentifiedID, snapshot.Identified = profile.Target, profile.Identified
		if err := ingest.DecodeJSON(profile.Traits, &snapshot.Traits); err != nil {
			return e, err
		}
		if link := profile.Link; link != nil {
			version := link.Version
			if link.Create {
				version = uint64(e.ID)
				if _, err := tx.ExecContext(ctx, `INSERT INTO lake.identity_links VALUES(?,?,?)`, link.Anonymous, link.Target, version); err != nil {
					return e, err
				}
			}
			snapshot.Links = append(snapshot.Links, IdentityLinkSnapshot{AnonymousID: link.Anonymous, IdentifiedID: link.Target, Version: fmt.Sprint(version)})
		}
	}
	if d.Person != nil {
		target := snapshot.IdentifiedID
		if err := saveNativeImportedPerson(ctx, tx, target, *d.Person, uint64(e.ID)); err != nil {
			return e, err
		}
	}
	var err error
	e.IdentitySnapshot, err = encodeNativeLiveSnapshot(snapshot)
	return e, err
}

func TestDuckLakeHistoricalBatchParquet(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	store := openLakeStorageTest(t, t.TempDir(), 1)
	p, release, err := store.LeaseProject(ctx, "historical-bulk")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	for _, step := range hostedCatalogSteps {
		if step.version <= 5 {
			if _, err := p.DB.ExecContext(ctx, step.sql); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := p.DB.ExecContext(ctx, `CALL ducklake_set_option('lake','data_inlining_row_limit','0')`); err != nil {
		t.Fatal(err)
	}
	const people = 128
	var candidates []ImportCandidate
	for i := range people {
		target, anon := fmt.Sprintf("target-%d", i), fmt.Sprintf("anon-%d", i)
		for _, id := range []string{target, anon} {
			row := nativeImportRow("historical-bulk", event.NewID(), "$set", id)
			row.Kind = "persons"
			row.Person = importer.Person{InternalID: id, IdentifiedID: id, PersonVersion: 1, MappingVersion: math.MaxUint64, Properties: json.RawMessage(`{"archived":true}`)}
			candidates = append(candidates, ImportCandidate{Position: int64(len(candidates) + 1), Row: row})
		}
		row := nativeImportRow("historical-bulk", event.NewID(), "$identify", target)
		row.Event.Properties = json.RawMessage(fmt.Sprintf(`{"$anon_distinct_id":%q}`, anon))
		candidates = append(candidates, ImportCandidate{Position: int64(len(candidates) + 1), Row: row})
	}
	runHistoricalDifferential(t, p.DB, candidates, true, true)
	for table, want := range map[string]int{"identity_profiles": 2 * people, "identity_links": people, "import_person_state": 2 * people} {
		var count int
		if err := p.DB.QueryRowContext(ctx, `SELECT count(*) FROM lake.`+table).Scan(&count); err != nil || count != want {
			t.Fatal(table, count, want, err)
		}
		files, err := lakeMaintenanceFileCount(ctx, p, table)
		if err != nil || files != 1 {
			t.Fatal("expected one bulk data file", table, files, err)
		}
	}
}

func TestHistoricalBatchWriteFailureRollsBack(t *testing.T) {
	t.Parallel()
	for _, table := range []string{"identity_profiles", "identity_links", "import_person_state"} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			db := historicalTestDB(t)
			historicalSeed(t, db)
			before := map[string][]string{}
			tables := map[string]string{"identity_profiles": "identified_id", "identity_links": "anonymous_id", "import_person_state": "distinct_id"}
			for table, order := range tables {
				before[table] = historicalTableRows(t, db, table, order)
			}
			tx, err := db.BeginTx(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			state, err := loadHistoricalBatchState(t.Context(), tx, []string{"person", "anon"})
			if err != nil {
				t.Fatal(err)
			}
			row := nativeImportRow("project", event.NewID(), "$set", "person")
			row.Kind = "persons"
			row.Person = importer.Person{InternalID: "internal", IdentifiedID: "person", PersonVersion: 1, MappingVersion: 1, Properties: json.RawMessage(`{}`)}
			decision, err := importer.ReduceHistorical(row, state.State("person", ""), time.Now())
			if err != nil {
				t.Fatal(err)
			}
			e := decision.Event
			e.ID = 100
			if _, err := state.Apply(e, decision); err != nil {
				t.Fatal(err)
			}
			row = nativeImportRow("project", event.NewID(), "$identify", "person")
			row.Event.Properties = json.RawMessage(`{"$anon_distinct_id":"anon"}`)
			decision, err = importer.ReduceHistorical(row, state.State("person", "anon"), time.Now())
			if err != nil {
				t.Fatal(err)
			}
			e = decision.Event
			e.ID = 101
			if _, err := state.Apply(e, decision); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(t.Context(), `ALTER TABLE lake.`+table+` RENAME TO unavailable`); err != nil {
				t.Fatal(err)
			}
			if err := state.Write(t.Context(), tx); err == nil {
				t.Fatal("write unexpectedly succeeded")
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			for table, order := range tables {
				if !reflect.DeepEqual(before[table], historicalTableRows(t, db, table, order)) {
					t.Fatal("write failure changed", table)
				}
			}
		})
	}
}
