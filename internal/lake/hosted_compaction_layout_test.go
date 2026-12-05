package lake

import (
	"slices"
	"strings"
	"testing"
)

func TestHostedCompactionLayoutValidation(t *testing.T) {
	t.Parallel()
	for _, size := range []int{32, 128, 512} {
		layout := HostedCompactionLayout{TargetMiB: size, Sort: "time"}
		if err := layout.validate(); err != nil {
			t.Fatal(err)
		}
		if layout.sortStatement() != "ALTER TABLE lake.current_events SET SORTED BY (event_time)" {
			t.Fatal("time sort statement changed")
		}
		if !strings.Contains(layoutMergeStatement(int64(size)<<20), "'current_events',max_compacted_files=>1") {
			t.Fatal("layout must target only one current_events merge group")
		}
	}
	layout := HostedCompactionLayout{TargetMiB: 128, Sort: "event-time", RowGroupRows: 491520}
	if err := layout.validate(); err != nil || layout.sortStatement() != "ALTER TABLE lake.current_events SET SORTED BY (event, event_time)" {
		t.Fatal("event-time layout invalid", err)
	}
	for _, layout := range []HostedCompactionLayout{
		{TargetMiB: 8, Sort: "time"},
		{TargetMiB: 32, Sort: "untrusted"},
		{TargetMiB: 32, Sort: "time", RowGroupRows: -1},
		{TargetMiB: 32, Sort: "time", RowGroupRows: 1048577},
	} {
		if err := layout.validate(); err == nil {
			t.Fatalf("invalid layout accepted: %+v", layout)
		}
	}
}

func TestDuckLakeS3SharedPostgresHostedCompactionLayout(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	selected := newCompactionTestProject(t, writer, config.SharedSourceID, "layout-selected")
	other := newCompactionTestProject(t, writer, config.SharedSourceID, "layout-other")
	for _, scope := range []HostedProjectScope{selected, other} {
		var checkpoint NativeEffectCheckpoint
		for i := range 3 {
			checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, 1)
		}
	}
	const read = "SELECT to_json(e)::VARCHAR FROM (SELECT rowid,* FROM lake.current_events) e ORDER BY id"
	expected := compactionTestQuery(t, reader, selected, read)
	otherSnapshot := compactionTestSnapshot(t, writer, other)
	otherExpected := compactionTestQuery(t, reader, other, read)
	const globalTarget = "SELECT value FROM ducklake_options('lake') WHERE option_name='target_file_size' AND scope='GLOBAL'"
	const tableTarget = "SELECT value FROM ducklake_options('lake') WHERE option_name='target_file_size' AND scope='TABLE' AND ends_with(scope_entry,'current_events')"
	originalTarget := compactionTestQuery(t, reader, selected, globalTarget)
	config.Hosted = true
	config.Directory = t.TempDir()
	disabled := false
	config.QueryOwnedMetadata = &disabled
	maintenance, err := NewDuckLake(config)
	if err != nil {
		t.Fatal(err)
	}
	defer maintenance.Close()
	owner := acquireFenceSession(t, coordinator, selected.Key)
	layout := HostedCompactionLayout{
		TargetMiB: 32, Sort: "time", RowGroupRows: 491520,
	}
	stats, err := maintenance.MaintainHostedProjectLayout(ctx, owner, layout, true)
	if err != nil || !stats.Completed || stats.FilesProcessed != 3 || stats.FilesCreated != 1 {
		t.Fatalf("layout pass: %+v, %v", stats, err)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	if got := compactionTestQuery(t, reader, selected, tableTarget); !slices.Equal(got, []string{"33554432"}) {
		t.Fatalf("missing experiment-local 32 MiB target: %v", got)
	}
	if got := compactionTestQuery(t, reader, selected, globalTarget); !slices.Equal(got, originalTarget) {
		t.Fatalf("layout changed global target: %v, want %v", got, originalTarget)
	}
	if got := compactionTestQuery(t, reader, other, tableTarget); len(got) != 0 {
		t.Fatalf("layout changed another project's table target: %v", got)
	}
	if got := compactionTestQuery(t, reader, selected, read); !slices.Equal(expected, got) {
		t.Fatal("layout changed logical rows or DuckLake row IDs")
	}
	if got := compactionTestQuery(t, reader, other, read); !slices.Equal(otherExpected, got) || compactionTestSnapshot(t, writer, other) != otherSnapshot {
		t.Fatal("layout affected another project")
	}
	files := compactionTestQuery(t, reader, selected, "SELECT data_file FROM ducklake_list_files('lake','current_events')")
	if len(files) != 1 || !strings.Contains(files[0], "/year=2026/month=1/") {
		t.Fatalf("unexpected output file set: %v", files)
	}
	physical := compactionTestQuery(t, reader, selected, "SELECT uuid FROM read_parquet(?,file_row_number=true) ORDER BY file_row_number", files[0])
	if len(physical) != 6 || physical[0] != "batch-2-second" || physical[5] != "batch-0-first" {
		t.Fatalf("layout did not physically order merged rows by time: %v", physical)
	}
}
