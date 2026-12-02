package lake

import (
	"encoding/json"
	"slices"
	"strconv"
	"testing"

	"github.com/olup/porcupine/internal/event"
)

func TestDuckLakeLiveIdentityBatchParquet(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const project = "live-identity"
	const alias = "known,'alias\\é"
	const wideID = 9007199254740993
	store := openLakeStorageTest(t, t.TempDir(), 1)
	p, release, err := store.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := p.DB.ExecContext(ctx, hostedCatalogSteps[0].sql); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DB.ExecContext(ctx, `CALL ducklake_set_option('lake','data_inlining_row_limit','0')`); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DB.ExecContext(ctx, `INSERT INTO lake.identity_profiles VALUES ('external-person',7,'{"prior":true}',true)`); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DB.ExecContext(ctx, `INSERT INTO lake.identity_links VALUES (?,'external-person',7)`, alias); err != nil {
		t.Fatal(err)
	}
	link := IdentityLinkSnapshot{AnonymousID: "browser", IdentifiedID: "person", Version: strconv.FormatInt(wideID+2, 10)}
	extraLink := IdentityLinkSnapshot{AnonymousID: "extra-anon", IdentifiedID: "extra-person", Version: strconv.FormatInt(wideID+8, 10)}
	steps := []struct {
		name, target, properties string
		profile, traits          string
		identified               bool
		links                    []IdentityLinkSnapshot
	}{
		{"$set", alias, `{"$set":{"new":true}}`, "external-person", `{"new":true,"prior":true}`, true, nil},
		{"$set", "browser", `{"$set":{"merged":"source","plan":"anonymous"}}`, "browser", `{"merged":"source","plan":"anonymous"}`, false, nil},
		{"$identify", "person", `{"$anon_distinct_id":"browser","$set":{"plan":"first"},"$set_once":{"once":1}}`, "person", `{"merged":"source","once":1,"plan":"first"}`, true, []IdentityLinkSnapshot{link}},
		{"$set", "browser", `{"$set":{"plan":"latest"},"$set_once":{"once":2}}`, "person", `{"merged":"source","once":1,"plan":"latest"}`, true, nil},
		{"$identify", "person", `{"$anon_distinct_id":"browser","$set_once":{"final":true}}`, "person", `{"final":true,"merged":"source","once":1,"plan":"latest"}`, true, []IdentityLinkSnapshot{link}},
		{"$identify", "collision", `{"$anon_distinct_id":"browser","$set":{"collision":true}}`, "", `{}`, false, nil},
		{"$identify", "browser", `{"$anon_distinct_id":"unlinked"}`, "", `{}`, false, nil},
		{"$identify", "collision", `{"$anon_distinct_id":"person"}`, "", `{}`, false, nil},
		{"$identify", "extra-person", `{"$anon_distinct_id":"extra-anon"}`, "extra-person", `{}`, true, []IdentityLinkSnapshot{extraLink}},
		{"$identify", "person", `{"$anon_distinct_id":"browser","$set":{"plan":"latest"}}`, "person", `{"final":true,"merged":"source","once":1,"plan":"latest"}`, true, []IdentityLinkSnapshot{link}},
	}
	inputs := make([]LiveCommitInput, 0, len(steps))
	positions := make([]int, 0, len(steps))
	for i, step := range steps {
		inputs = append(inputs, newLiveInput(t, project, step.name, event.NewID(), step.target, step.properties))
		positions = append(positions, i)
	}
	writeBatch := func(commit bool) {
		t.Helper()
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		state, err := loadLiveIdentities(ctx, tx, inputs, positions)
		if err != nil {
			t.Fatal(err)
		}
		for i, step := range steps {
			id := wideID + int64(i)
			raw, err := state.apply(ctx, id, *inputs[i].Identity)
			if err != nil {
				t.Fatal(err)
			}
			var snapshot nativeLiveIdentitySnapshot
			if err := json.Unmarshal([]byte(raw), &snapshot); err != nil {
				t.Fatal(err)
			}
			traits, err := json.Marshal(snapshot.Traits)
			if err != nil || snapshot.Version != strconv.FormatInt(id, 10) || snapshot.IdentifiedID != step.profile ||
				snapshot.Identified != step.identified || string(traits) != step.traits || !slices.Equal(snapshot.Links, step.links) {
				t.Fatalf("snapshot %d: %s (%v)", i, raw, err)
			}
		}
		if err := state.write(ctx, tx); err != nil {
			t.Fatal(err)
		}
		if commit {
			err = tx.Commit()
		} else {
			err = tx.Rollback()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	assertCount := func(table string, want int) {
		t.Helper()
		var count int
		if err := p.DB.QueryRowContext(ctx, `SELECT count(*) FROM lake.`+table).Scan(&count); err != nil || count != want {
			t.Fatalf("%s rows = %d, want %d: %v", table, count, want, err)
		}
	}
	assertProfile := func(id string, wantVersion uint64, wantTraits string, wantIdentified bool) {
		t.Helper()
		var version uint64
		var traits string
		var identified bool
		err := p.DB.QueryRowContext(ctx, `SELECT version,traits,is_identified FROM lake.identity_profiles WHERE identified_id=?`, id).Scan(&version, &traits, &identified)
		if err != nil || version != wantVersion || traits != wantTraits || identified != wantIdentified {
			t.Fatalf("profile %q = %d, %s, %v: %v", id, version, traits, identified, err)
		}
	}
	writeBatch(false)
	assertCount("identity_profiles", 1)
	assertCount("identity_links", 1)
	assertProfile("external-person", 7, `{"prior":true}`, true)
	writeBatch(true)
	assertCount("identity_profiles", 4)
	assertCount("identity_links", 3)
	assertProfile("external-person", wideID, steps[0].traits, true)
	assertProfile("browser", wideID+1, steps[1].traits, false)
	assertProfile("person", wideID+4, steps[4].traits, true)
	assertProfile("extra-person", wideID+8, steps[8].traits, true)
	for _, want := range []IdentityLinkSnapshot{link, extraLink, {AnonymousID: alias, IdentifiedID: "external-person", Version: "7"}} {
		var target string
		var version uint64
		err := p.DB.QueryRowContext(ctx, `SELECT identified_id,version FROM lake.identity_links WHERE anonymous_id=?`, want.AnonymousID).Scan(&target, &version)
		if err != nil || target != want.IdentifiedID || strconv.FormatUint(version, 10) != want.Version {
			t.Fatalf("link %q = %q @ %d: %v", want.AnonymousID, target, version, err)
		}
	}
}

// A burst of identity commands must not cost one Parquet object per command.
func TestDuckLakeLiveIdentityBurstWritesBoundedFiles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const project = "live-identity-burst"
	const people = 600
	store := openLakeStorageTest(t, t.TempDir(), 1)
	p, release, err := store.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := p.DB.ExecContext(ctx, hostedCatalogSteps[0].sql); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DB.ExecContext(ctx, `CALL ducklake_set_option('lake','data_inlining_row_limit','0')`); err != nil {
		t.Fatal(err)
	}
	commit := func(round int, build func(i int) []LiveCommitInput) {
		t.Helper()
		var inputs []LiveCommitInput
		for i := range people {
			inputs = append(inputs, build(i)...)
		}
		positions := make([]int, len(inputs))
		for i := range positions {
			positions[i] = i
		}
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		state, err := loadLiveIdentities(ctx, tx, inputs, positions)
		if err != nil {
			t.Fatal(err)
		}
		for i, input := range inputs {
			if _, err := state.apply(ctx, int64(round*10*people+i+1), *input.Identity); err != nil {
				t.Fatal(err)
			}
		}
		if err := state.write(ctx, tx); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	assertTable := func(table string, rows, maxFiles int) {
		t.Helper()
		var count int
		if err := p.DB.QueryRowContext(ctx, `SELECT count(*) FROM lake.`+table).Scan(&count); err != nil || count != rows {
			t.Fatalf("%s rows = %d, want %d: %v", table, count, rows, err)
		}
		files, err := lakeMaintenanceFileCount(ctx, p, table)
		if err != nil || files > maxFiles {
			t.Fatalf("%s data files = %d, want at most %d: %v", table, files, maxFiles, err)
		}
	}
	commit(1, func(i int) []LiveCommitInput {
		person, anon := "person-"+strconv.Itoa(i), "anon-"+strconv.Itoa(i)
		return []LiveCommitInput{
			newLiveInput(t, project, "$set", event.NewID(), anon, `{"$set":{"seen":true}}`),
			newLiveInput(t, project, "$identify", event.NewID(), person, `{"$anon_distinct_id":"`+anon+`","$set":{"n":`+strconv.Itoa(i)+`}}`),
		}
	})
	assertTable("identity_profiles", 2*people, 1)
	assertTable("identity_links", people, 1)
	// Updating stored profiles replaces them in one delete and one insert.
	commit(2, func(i int) []LiveCommitInput {
		return []LiveCommitInput{newLiveInput(t, project, "$set", event.NewID(), "anon-"+strconv.Itoa(i), `{"$set":{"plan":"paid"}}`)}
	})
	assertTable("identity_profiles", 2*people, 2)
	assertTable("identity_links", people, 1)
	var paid int
	if err := p.DB.QueryRowContext(ctx, `SELECT count(*) FROM lake.identity_profiles WHERE identified_id LIKE 'person-%' AND traits->>'plan'='paid' AND traits->>'seen'='true'`).Scan(&paid); err != nil || paid != people {
		t.Fatalf("paid merged profiles = %d, want %d: %v", paid, people, err)
	}
}
