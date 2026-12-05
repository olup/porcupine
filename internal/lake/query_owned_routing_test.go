package lake

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

func TestDuckLakeS3SharedPostgresQueryOwnedFallback(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, _, config := sharedNativeStores(t)
	const small, large = "fallback-small", "fallback-large"
	const largeRows = 30000
	newCompactionTestProject(t, writer, config.SharedSourceID, small)
	newCompactionTestProject(t, writer, config.SharedSourceID, large)
	anchor := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	writeQueryOwnedRound7(t, ctx, writer, small, queryOwnedRound7Seed, 0, 120, 7, anchor, small)
	wideSeed := strings.Replace(queryOwnedRound7Seed, "range(120)", fmt.Sprintf("range(%d)", largeRows), 1)
	wideSeed = strings.Replace(wideSeed, "struct_pack(run_id", `struct_pack(
		payload := md5(offset_id::VARCHAR) || md5('a' || offset_id) || md5('b' || offset_id) || md5('c' || offset_id), run_id`, 1)
	writeQueryOwnedRound7(t, ctx, writer, large, wideSeed, 0, largeRows, 7, anchor, large)

	config.Directory = t.TempDir()
	config.Hosted = true
	config.QueryParquetCacheMB = 1
	config.QueryOwnedPollInterval = time.Hour
	store, err := NewDuckLake(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	registry := observability.NewRegistry("hosted")
	store.SetHostedEngineMetrics(registry)
	reader, err := NewHostedReader(store)
	if err != nil {
		t.Fatal(err)
	}
	limits := DefaultQueryExecutionLimits()
	limits.Timeout = 15 * time.Second
	read := func(project string, want int, owned, ranged bool) {
		t.Helper()
		var trace queryOwnedRound7Trace
		got, err := reader.Query(WithHostedQueryTrace(ctx, trace.mark), project,
			"SELECT project_id, count(*) AS total FROM events GROUP BY project_id", nil, limits)
		if err != nil || len(got.Data) != 1 || string(got.Data[0]["project_id"]) != fmt.Sprintf("%q", project) ||
			string(got.Data[0]["total"]) != fmt.Sprintf("\"%d\"", want) {
			t.Fatalf("read %s: %v, error %v, phases %v", project, got.Data, err, trace.phases)
		}
		if trace.has("query_owned_bind") != owned || trace.has("query_owned_metadata_fallback") == owned || trace.has("query_owned_range") != ranged {
			t.Fatalf("read %s reached the wrong reader: %v", project, trace.phases)
		}
	}
	read(small, 120, true, false)
	read(large, largeRows, true, true)

	writeQueryOwnedRound7(t, ctx, writer, small, "CALL ducklake_set_option('lake','data_inlining_row_limit','1')")
	if err := store.refreshQueryOwnedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	read(small, 120, false, false)
	writeQueryOwnedRound7(t, ctx, writer, small, "CALL ducklake_set_option('lake','data_inlining_row_limit','0')")
	if err := store.refreshQueryOwnedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	read(small, 120, true, false)

	var metrics strings.Builder
	registry.Write(&metrics, nil)
	sample := `porcupine_hosted_query_owned_fallbacks_total{profile="hosted",reason="unsupported_layout"} 1`
	if !strings.Contains(metrics.String(), sample+"\n") || strings.Contains(metrics.String(), `reason="parquet_cache_capacity"} 1`) {
		t.Fatalf("unexpected fallback metrics: %s", metrics.String())
	}
}
