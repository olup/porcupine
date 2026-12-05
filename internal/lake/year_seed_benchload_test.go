//go:build benchload

package lake

import (
	"bytes"
	"encoding/json"
	"github.com/apache/arrow-go/v18/parquet/file"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestYearSeedGeneratorShape(t *testing.T) {
	t.Parallel()
	const total = 20000
	r := YearSeedReceipt{Rows: total, FirstID: 1025, Scope: HostedProjectScope{Key: ProjectWriteKey{ProjectID: "fixture"}}}
	counts := make([]int64, 365)
	names := map[string]int64{}
	state := liveIdentities{profiles: map[string]liveIdentityProfile{}, links: map[string]liveIdentityLink{}}
	var ordinal int64
	var sample []yearSeedEvent
	if err := yearSeedGenerate(t.Context(), total, func(e yearSeedEvent) error {
		if e.ordinal != ordinal || e.session > ordinal {
			t.Fatal("invalid session or ordinal")
		}
		ordinal++
		day := int(time.Unix(e.time, 0).Sub(yearSeedEnd.AddDate(0, 0, -365)) / (24 * time.Hour))
		if day < 0 || day >= 365 {
			t.Fatal("timestamp out of year")
		}
		counts[day]++
		names[yearSeedNames[e.name]]++
		if e.name == 30 {
			snapshot, err := yearSeedApplyIdentity(t.Context(), state, r, e)
			if err != nil {
				return err
			}
			e.snapshot = snapshot
			if snapshot == "" {
				t.Fatal("identify lacks snapshot")
			}
		} else if !json.Valid([]byte(yearSeedProperties(e))) {
			t.Fatal("invalid realistic JSON")
		}
		if len(sample) < 9000 || e.name == 30 {
			sample = append(sample, e)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if ordinal != total || !reflect.DeepEqual(counts, yearSeedDayCounts(total)) || len(names) != len(yearSeedNames) || len(state.profiles) == 0 || len(state.profiles) != len(state.links) {
		t.Fatal("wrong event shape")
	}
	rows, heads := yearSeedRows(r, sample)
	byUUID := map[string]int64{}
	for _, row := range rows {
		if len(row) != 19 || !ValidStoredEventUUID(row[2].(string)) {
			t.Fatal("invalid product event layout")
		}
		byUUID[row[2].(string)] = row[0].(int64)
	}
	for _, h := range heads {
		if byUUID[h[0].(string)] != h[1].(int64) {
			t.Fatal("head does not identify event")
		}
	}
	// Encode representative rows using the product Arrow/Parquet encoder and
	// actual column types. Catalog field IDs in deployment come from receipt.
	cols := make([]directColumn, 0, 19)
	for i, def := range strings.Fields("id:int64 project_id:varchar uuid:varchar event:varchar distinct_id:varchar properties:varchar timestamp:varchar timestamp_ms:int64 event_time:timestamptz received_at:varchar received_at_ms:int64 revision:uint64 source_id:varchar message_id:varchar event_type:varchar context:varchar is_imported:uint8 identity_snapshot:varchar original_snapshot:varchar") {
		name, kind, _ := strings.Cut(def, ":")
		cols = append(cols, directColumn{id: int32(i + 1), name: name, kind: kind, nullable: true})
	}
	buf := directParquetBuffer{limit: maxDirectStagedBytes}
	defer buf.release()
	encoded, err := encodeDirectParquet(t.Context(), cols, rows, &buf, yearSeedRowGroupRows)
	if err != nil {
		t.Fatal(err)
	}
	if encoded.rows != int64(len(rows)) || len(encoded.stats) != 19 || encoded.groups != 2 || encoded.footer == 0 {
		t.Fatal("incorrect Parquet metadata")
	}
	reader, err := file.NewParquetReader(bytes.NewReader(buf.data))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	footer := reader.MetaData()
	if footer.NumRowGroups() != 2 || footer.RowGroup(0).NumRows() != yearSeedRowGroupRows || footer.RowGroup(1).NumRows() != int64(len(rows)-yearSeedRowGroupRows) {
		t.Fatal("actual Parquet footer failed requested row-group length")
	}

}
func TestYearSeedReceiptRoundTrip(t *testing.T) {
	t.Parallel()
	r := YearSeedReceipt{Rows: 10, FirstID: 1025, Columns: json.RawMessage(`[ { "column_id": 1 } ]`), Partitions: json.RawMessage(`[]`), SnapshotTime: time.Now()}
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var parsed YearSeedReceipt
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatal(err)
	}
	if !seedEqualJSON(r.Columns, parsed.Columns) || !r.SnapshotTime.Equal(parsed.SnapshotTime) || yearSeedReceiptSHA(r) != yearSeedReceiptSHA(parsed) {
		t.Fatal("receipt transfer changes identity")
	}
}

func TestYearSeedLayout(t *testing.T) {
	t.Parallel()
	stamp := func(date string) time.Time {
		v, err := time.Parse("2006-01-02", date)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	bound := func(date string) *string { v := stamp(date).Format("2006-01-02 15:04:05-07"); return &v }
	if yearSeedPeriodKey(stamp("2026-11-28"), "week") != 0 || yearSeedPeriodKey(stamp("2026-12-04"), "week") != 0 || yearSeedPeriodKey(stamp("2026-11-27"), "week") != 1 {
		t.Fatal("wrong anchored week")
	}
	for _, tc := range []struct {
		min, max string
		part     []string
		period   string
		ok       bool
	}{
		{"2026-11-28", "2026-11-30", []string{"2026", "11"}, "week", true},
		{"2026-11-27", "2026-11-28", []string{"2026", "11"}, "week", false},
		{"2026-11-27", "2026-11-28", []string{"2026", "11"}, "month", true},
		{"2026-11-30", "2026-12-01", []string{"2026", "11"}, "week", false},
		{"2026-12-01", "2026-12-04", []string{"2026", "12"}, "week", true},
		{"2026-12-01", "2026-12-05", []string{"2026", "12"}, "week", false},
		{"2025-12-04", "2025-12-05", []string{"2025", "12"}, "month", false},
		{"2026-10-01", "2026-10-30", []string{"2026", "10"}, "tiered", true},
		{"2026-10-30", "2026-10-31", []string{"2026", "10"}, "tiered", false},
		{"2026-10-31", "2026-10-31", []string{"2026", "10"}, "tiered", true},
		{"2026-10-31", "2026-11-01", []string{"2026", "10"}, "tiered", false},
		{"2026-11-01", "2026-11-06", []string{"2026", "11"}, "tiered", true},
		{"2026-11-06", "2026-11-07", []string{"2026", "11"}, "tiered", false},
		{"2026-09-30", "2026-10-01", []string{"2026", "9"}, "tiered", false},
	} {
		if yearSeedValidFileBounds(bound(tc.min), bound(tc.max), tc.part, tc.period) != tc.ok {
			t.Fatalf("unexpected validation for %s..%s %s", tc.min, tc.max, tc.period)
		}
	}
	if yearSeedValidFileBounds(nil, bound("2026-12-01"), []string{"2026", "12"}, "week") {
		t.Fatal("accepted missing bounds")
	}
	bins := make([][]yearSeedEvent, len(yearSeedNames))
	var ordinal int64
	for _, name := range []int{0, 3, 12, 30} {
		for i := 0; i < 3; i++ {
			bins[name] = append(bins[name], yearSeedEvent{name: uint8(name), ordinal: ordinal, time: int64(3 - i)})
			ordinal++
		}
	}
	var files [][]yearSeedEvent
	if err := yearSeedPackTails(bins, 5, func(rows []yearSeedEvent) error {
		yearSeedSortEvents(rows, "event-time")
		files = append(files, rows)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(files) != 3 || len(files[0]) != 5 || len(files[1]) != 5 || len(files[2]) != 2 {
		t.Fatal("tails not packed into capped files")
	}
	seen := map[int64]bool{}
	var last string
	for _, f := range files {
		var name string
		var previous int64
		for _, e := range f {
			n := yearSeedNames[e.name]
			if n < last || (n == name && e.time < previous) || seen[e.ordinal] {
				t.Fatal("packed rows not sorted or unique")
			}
			seen[e.ordinal] = true
			name, last, previous = n, n, e.time
		}
	}
	if int64(len(seen)) != ordinal {
		t.Fatal("packed rows lost")
	}
	for _, bin := range bins {
		if len(bin) > 0 {
			t.Fatal("tail bin not drained")
		}
	}
}
