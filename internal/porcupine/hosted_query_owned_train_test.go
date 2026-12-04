package porcupine

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
)

func TestDuckLakeS3SharedPostgresQueryOwnedDirectTrain(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	fixture := nativeS3Fixture(t)
	dsn, wire := recordHostedPostgresWire(t, sharedPostgresDSN(t))
	config := hostedJourneyConfig(t, dsn, fixture)
	config.HostedLiveWriter = HostedLiveWriterDirect
	buffer := acceptance.DefaultBufferConfig()
	buffer.FlushInterval = time.Hour
	writer, host, stop := hostedCleanupWorkerWithBuffer(t, config, buffer)
	project, _ := sharedJourneyProject(t, host.URL, defaultTenantID, "query-owned direct train")
	_, token := sharedJourneyKey(t, host.URL, project, []string{"events:read"})
	initial := hostedCleanupWrite(t, writer, project, "before worker started")
	stop()

	config = hostedJourneyConfig(t, dsn, fixture)
	config.HostedLiveWriter = HostedLiveWriterDirect
	config.DuckLake.QueryOwnedMetadata = true
	config.DuckLake.QueryParquetCacheMB = 8
	worker, workerHTTP, _ := hostedCleanupWorkerWithBuffer(t, config, buffer)
	read := func(want ...string) {
		t.Helper()
		response := sharedJourneyQuery(t, workerHTTP.URL, project, token, `SELECT uuid FROM events ORDER BY id`, http.StatusOK)
		rows := response["result"].(map[string]any)["data"].([]any)
		var got []string
		for _, row := range rows {
			got = append(got, row.(map[string]any)["uuid"].(string))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("query returned UUIDs %v, want %v", got, want)
		}
	}
	read(initial)
	wire.take()
	appended := hostedCleanupWrite(t, worker, project, "after worker started")
	trace := wire.take()
	if !slices.ContainsFunc(trace.exchanges, func(exchange hostedPostgresWireExchange) bool {
		return strings.HasPrefix(exchange.query, "SELECT commit_hosted_direct_train(")
	}) {
		t.Fatal("fixture did not commit a direct train")
	}
	read(initial, appended)
}
