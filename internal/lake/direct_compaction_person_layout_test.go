package lake

import (
	"bytes"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
)

func TestDirectPersonLayoutFilename(t *testing.T) {
	t.Parallel()
	const prefix = "year=2026/month=12/ducklake-0192d438-4775-7b8f-a5cc-113457906334"
	for _, tc := range []struct {
		suffix      string
		version     int64
		has, bucket bool
		tier        int
	}{
		{"-period-1.parquet", 0, false, false, 1},
		{"-person-v1-0-period-1.parquet", 0, true, false, 1},
		{"-person-full-v1-0-period-1.parquet", 0, true, false, 1},
		{"-closed-v1-person-bucket-full-v1-7-period-4.parquet", 7, true, true, 4},
		{"-closed-v1-person-v1-17-props-v1-cGxhbg-period-4.parquet", 17, true, false, 4},
		{"-closed-small-v1-person-bucket-v1-42-props-v1-cGxhbg-period-3.parquet", 42, true, true, 3},
		{"-person-bucket-v1-7-period-1.parquet", 0, false, false, 0},
		{"-person-v1-01-period-1.parquet", 0, false, false, 0},
		{"-person-v1--1-period-1.parquet", 0, false, false, 0},
		{"-person-v1-9223372036854775808-period-1.parquet", 0, false, false, 0},
		{"-person-v2-1-period-1.parquet", 0, false, false, 0},
	} {
		name := prefix + tc.suffix
		layout := parseDirectCompactionFilename(name)
		if layout.personVersion != tc.version || layout.persons != tc.has || layout.bucketed != tc.bucket || layout.tier != tc.tier {
			t.Errorf("%s: %+v", tc.suffix, layout)
		}
		if layout.complete != strings.Contains(tc.suffix, "-full-v1-") {
			t.Errorf("invalid complete marker: %q", tc.suffix)
		}
		if tc.has && !validDirectUploadSuffix(name) {
			t.Errorf("valid layout not accepted for upload: %s", name)
		}
	}
}

func TestDirectClosedPersonBuckets(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const dataPath = "s3://fixture/projects/a/"
	table := &directTable{name: "current_events", path: dataPath + "main/current_events/", columns: []directColumn{
		{id: 1, name: "event", kind: "varchar"},
		{id: 2, name: "event_time", kind: "timestamptz"},
		{id: 3, name: "distinct_id", kind: "varchar"},
	}}
	catalog := &directCatalog{dataPath: dataPath, compactionPersonBuckets: true, compactionPersons: &directCompactionPersons{
		version: 17,
		links:   map[string]string{"anon": "alice"},
		indices: map[string]int64{"alice": 1, "bob": directPersonBucketWidth + 1},
	}}
	if err := catalog.enableImportScratch(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer catalog.releaseBuffers()
	columns := append(slices.Clone(table.columns), directCompactionRowIDColumn, directDeleteSnapshotColumn)
	columns[len(columns)-1].nullable = false
	sortColumns := slices.Insert(slices.Clone(columns), len(columns)-2, directPersonColumn)
	sorter, err := openDirectClosedSort(ctx, t.TempDir(), sortColumns, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sorter.close()
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	rows := [][]any{
		{"a", at, "bob", int64(1), int64(7)},
		{"a", at.Add(time.Hour), "anon", int64(2), int64(7)},
		{"a", at, "unknown", int64(3), int64(7)},
		{"a", at, "alice", int64(4), int64(7)},
		{"b", at, "alice", int64(5), int64(7)},
	}
	scratchRows := make([][]any, len(rows))
	for i, row := range rows {
		scratchRows[i] = slices.Insert(slices.Clone(row), sorter.personIndex, catalog.resolvedCompactionPerson(row, 2))
	}
	if err := sorter.append(ctx, scratchRows, 4); err != nil {
		t.Fatal(err)
	}
	if err := sorter.sort(ctx); err != nil {
		t.Fatal(err)
	}
	sorter.close()
	outputs, err := catalog.writeClosedCompaction(ctx, sorter, table, []string{"2026", "12"}, columns, nil, nil, 4, 7, 7, int64(len(rows)), directClosedCompactionFileTarget, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(outputs) != 1 {
		t.Fatalf("got %d files", len(outputs))
	}
	output := outputs[0]
	if v, ok := directCompactionPersonVersion(output.path); !ok || v != 17 || !directCompactionPersonBucketed(output.path) || directCompactionPersonComplete(output.path) || output.groups != 4 {
		t.Fatalf("unexpected output: %+v", output)
	}
	source, err := os.Open(output.scratchPath)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	reader, err := newClosedCompactionReader(source, output.footer)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if err := validateCompactionParquet(reader, directCompactionInput{directFile: output, partialMax: output.partialMax}, columns, &directCompactionReadBudget{}); err != nil {
		t.Fatal(err)
	}
	projected := append(slices.Clone(columns), directCompactionDayColumn, directPersonColumn, directPersonBucketColumn)
	var rowIDs []int64
	err = scanDirectParquet(ctx, reader, output, projected, nil, memory.DefaultAllocator, func(r directReadRow) error {
		rowIDs = append(rowIDs, r.Values[3].(int64))
		person, bucket := r.Values[6], r.Values[7]
		if person != catalog.resolvedCompactionPerson(r.Values, 2) || person == nil && bucket != nil || person != nil && bucket != directPersonBucket(person) {
			t.Fatalf("incorrect person assignment: %+v", r.Values)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rowIDs, []int64{3, 4, 2, 1, 5}) {
		t.Fatalf("unexpected bucket ordering: %v", rowIDs)
	}
	for i, want := range []int64{1, 2, 1, 1} {
		if got := reader.MetaData().RowGroup(i).NumRows(); got != want {
			t.Errorf("group %d = %d rows, want %d", i, got, want)
		}
	}
}

func TestDirectSmallPersonLayoutComplete(t *testing.T) {
	t.Parallel()
	const dataPath = "s3://fixture/projects/a/"
	table := &directTable{name: "current_events", path: dataPath + "main/current_events/", columns: []directColumn{
		{id: 1, name: "event", kind: "varchar"},
		{id: 2, name: "event_time", kind: "timestamptz"},
		{id: 3, name: "distinct_id", kind: "varchar"},
	}}
	catalog := &directCatalog{dataPath: dataPath, compactionPersons: &directCompactionPersons{version: 42}}
	columns := append(slices.Clone(table.columns), directCompactionRowIDColumn, directDeleteSnapshotColumn, directCompactionDayColumn, directPersonColumn)
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	rows := [][]any{{"a", at, "alice", int64(1), int64(7), at, int64(33)}, {"b", at, "bob", int64(2), int64(7), at, int64(44)}}
	for _, tc := range []struct {
		value    any
		complete bool
	}{{int64(44), true}, {nil, false}, {int64(0), false}} {
		rows[1][6] = tc.value
		output, err := catalog.stageSmallEventCompaction(t.Context(), table, columns, rows, []string{"2026", "12"}, nil, nil, -1, 1, 7, 7, "")
		if err != nil {
			t.Fatal(err)
		}
		if directCompactionPersonComplete(output.path) != tc.complete || !catalog.validPersonOutput(output, 1) {
			t.Fatalf("complete=%v for %q (want %v)", directCompactionPersonComplete(output.path), output.path, tc.complete)
		}
		// The catalog's marker must not claim a complete layout for a
		// Parquet file with NULL or zero indices.
		reader, err := file.NewParquetReader(bytes.NewReader(output.data))
		if err != nil {
			t.Fatal(err)
		}
		output.path = strings.Replace(output.path, directPersonMarker, directPersonFullMarker, 1)
		err = validateCompactionParquet(reader, directCompactionInput{directFile: output, partialMax: output.partialMax}, columns[:len(columns)-2], &directCompactionReadBudget{})
		reader.Close()
		if (err == nil) != tc.complete {
			t.Errorf("completeness validation for %v yielded %v", tc.value, err)
		}
	}
}
