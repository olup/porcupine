package lake

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestDuckLakeS3SharedPostgresDirectCompactionConcurrentAppend(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	db := writer.SharedCatalog
	coordinator := directLiveTestCoordinator(t, db)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "compaction-append"}
	scope, err := reader.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	var checkpoint NativeEffectCheckpoint
	appendEvent := func(i int) {
		t.Helper()
		group := acquireDirectLiveTestGroup(t, coordinator, key)
		defer releaseDirectLiveTestGroup(t, group)
		input := newLiveInput(t, key.ProjectID, "page", fmt.Sprintf("uuid-%d", i), "person", fmt.Sprintf(`{"plan":"tier-%d"}`, i))
		input.Event.Timestamp = fmt.Sprintf("2026-01-%02dT12:00:00Z", i)
		input.AdmittedAt = writer.liveCommitTime()
		batch := LiveCommitBatch{ID: input.Event.UUID, TenantID: "tenant", Scope: scope, Inputs: []LiveCommitInput{input}}
		session := group.Session(key)
		result, err := commitDirectLiveTest(ctx, writer, group, batch, reserveDirectLiveTestIDs(t, session, batch),
			&liveProofStager{objects: writer.Remote, attempt: session.Fence(scope.StreamID).AcquisitionID}, checkpoint)
		committed, ok := result.(CommittedLiveBatch)
		if err != nil || !ok || !committed.Fresh {
			t.Fatalf("append %d = %#v, %v", i, result, err)
		}
		checkpoint = NativeEffectCheckpoint{Sequence: committed.Evidence.Sequence, Fingerprint: committed.Evidence.ProofFingerprint}
	}
	appendEvent(1)
	appendEvent(2)

	c := directCatalog{meta: SharedNativeSchema(scope.CatalogID)}
	rows, err := db.QueryContext(ctx, c.sql(`
SELECT d.data_file_id,d.file_size_bytes FROM meta.ducklake_data_file d
JOIN meta.ducklake_table t USING(table_id)
WHERE t.table_name='current_events' AND d.end_snapshot IS NULL ORDER BY d.data_file_id`))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	unit := hostedCompactionUnit{table: "current_events", tier: 1}
	for rows.Next() {
		var id, size int64
		if err := rows.Scan(&id, &size); err != nil {
			t.Fatal(err)
		}
		unit.fileIDs, unit.bytes = append(unit.fileIDs, id), unit.bytes+size
	}
	if err := rows.Err(); err != nil || len(unit.fileIDs) != 2 {
		t.Fatalf("compaction fixture = %+v, %v", unit, err)
	}

	var prepared preparedHostedCompaction
	if err := writer.prepareHostedCompaction(ctx, hostedCompactionPlan{key: key, units: []hostedCompactionUnit{unit}}, &prepared); err != nil {
		t.Fatal(err)
	}
	appendEvent(3)
	var appendedID int64
	if err := db.QueryRowContext(ctx, c.sql(`
SELECT max(d.data_file_id) FROM meta.ducklake_data_file d
JOIN meta.ducklake_table t USING(table_id) WHERE t.table_name='current_events'`)).Scan(&appendedID); err != nil {
		t.Fatal(err)
	}
	before, err := readHostedStream(ctx, db, key)
	if err != nil || before.High != 3 || before.Ack != 2 {
		t.Fatalf("expected one unacknowledged effect after append, got %+v, %v", before, err)
	}

	group := acquireDirectLiveTestGroup(t, coordinator, key)
	outcomes := make([]hostedCompactionOutcome, 1)
	writer.installHostedCompactionGroup(ctx, group, []preparedHostedCompaction{prepared}, outcomes)
	releaseDirectLiveTestGroup(t, group)
	if got := outcomes[0]; got.err != nil || got.stats.FilesProcessed != 2 || got.stats.FilesCreated != 2 {
		t.Fatalf("compaction after append = %+v", got)
	}

	after, err := readHostedStream(ctx, db, key)
	if err != nil || after.High != before.High || after.Ack != before.Ack || after.Epoch <= before.Epoch {
		t.Fatalf("compaction changed effect state or failed to advance its fence: %+v, %v", after, err)
	}
	remaining := directLiveTestRows(t, db, c.sql(`
SELECT d.data_file_id::text FROM meta.ducklake_data_file d JOIN meta.ducklake_table t USING(table_id)
WHERE t.table_name='current_events' AND d.end_snapshot IS NULL ORDER BY d.data_file_id`))
	if len(remaining) != 3 || remaining[0] != fmt.Sprint(appendedID) {
		t.Fatal("compaction did not preserve the new append:", remaining)
	}
	retired := directLiveTestRows(t, db, c.sql(`
SELECT data_file_id::text FROM meta.ducklake_files_scheduled_for_deletion
WHERE data_file_id=ANY($1::bigint[]) AND path_is_relative ORDER BY data_file_id`), unit.fileIDs)
	if want := []string{fmt.Sprint(unit.fileIDs[0]), fmt.Sprint(unit.fileIDs[1])}; !slices.Equal(retired, want) {
		t.Fatalf("retired inputs = %v, want %v", retired, want)
	}
	if rows := compactionTestQuery(t, reader, scope, "SELECT properties->>'plan' FROM lake.current_events ORDER BY event_time"); !slices.Equal(rows, []string{"tier-1", "tier-2", "tier-3"}) {
		t.Fatalf("native fallback after multi-output compaction returned %v", rows)
	}
	page, err := reader.PendingNativeEffects(ctx, scope, before.Ack, 1)
	if err != nil || len(page.Evidence) != 1 || page.Evidence[0].ProofFingerprint != checkpoint.Fingerprint {
		t.Fatalf("pending append evidence after compaction = %+v, %v", page, err)
	}
}

func TestDirectCompactionPeriodOutputMetadata(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC)
	table := &directTable{name: "current_events", columns: []directColumn{{name: "event_time", kind: "timestamptz"}}}
	f := directFile{
		path:  "year=2026/month=12/ducklake-0195e082-c000-7000-8000-000000000001-period-1.parquet",
		table: table, partitions: []string{"2026", "12"}, stats: make([]directColumnStats, 1),
	}
	f.stats[0].observe(at)
	f.stats[0].observe(at.Add(time.Hour - time.Microsecond))
	if !validDirectCompactionPeriod(f, 1) {
		t.Fatal("rejected valid hour bounds")
	}
	if validDirectCompactionPeriod(f, 2) {
		t.Fatal("accepted different tier than planned")
	}
	f.stats[0].observe(at.Add(time.Hour))
	if validDirectCompactionPeriod(f, 1) {
		t.Fatal("accepted output crossing year/hour boundary")
	}
}

func TestDirectCompactionShrinkInputPrefix(t *testing.T) {
	t.Parallel()
	// The planner orders the newest pending inputs first, while catalog
	// revalidation orders IDs numerically. Prefer the planner's prefix.
	ids := []int64{12, 5, 8, 2}
	inputs := []directCompactionInput{
		{directFile: directFile{id: 2}}, {directFile: directFile{id: 5}},
		{directFile: directFile{id: 8}}, {directFile: directFile{id: 12}},
	}
	ids, inputs = shrinkDirectCompactionInputs(ids, inputs)
	if !slices.Equal(ids, []int64{12, 5}) || len(inputs) != 2 || inputs[0].id != 5 || inputs[1].id != 12 {
		t.Fatalf("wrong first prefix %v, %v", ids, inputs)
	}
	ids, inputs = shrinkDirectCompactionInputs(ids, inputs)
	if !slices.Equal(ids, []int64{12}) || len(inputs) != 1 || inputs[0].id != 12 {
		t.Fatalf("wrong singleton prefix %v, %v", ids, inputs)
	}
}
