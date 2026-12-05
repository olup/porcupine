package porcupine

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
)

func TestDuckLakeS3SharedPostgresHostedRoundTrips(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	for _, projects := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d projects", projects), func(t *testing.T) {
			testHostedRoundTripBudget(t, projects)
		})
	}
}

func testHostedRoundTripBudget(t *testing.T, projects int) {
	t.Helper()
	fixture := nativeS3Fixture(t)
	dsn, wire := recordHostedPostgresWire(t, sharedPostgresDSN(t))
	config := hostedJourneyConfig(t, dsn, fixture)
	// This wire budget isolates capture and train publication from query hydration.
	config.DuckLake.QueryOwnedMetadata = new(false)
	config.Roles = RoleCapture | RoleQuery
	config.AcceptanceMode = AcceptanceModeDurable
	config.HostedLiveWriter = HostedLiveWriterDirect
	config.DBPath = filepath.Join(t.TempDir(), "acceptance.db")
	buffer := acceptance.DefaultBufferConfig()
	buffer.FlushInterval = time.Hour
	service, host, _ := hostedCleanupWorkerWithBuffer(t, config, buffer)
	service.hosted.jobScheduler.stop()
	<-service.hosted.jobScheduler.done
	service.pipelines.Stop()
	service.exports.Stop()
	service.stopUsage()
	service.eventCatalogRefresh.Stop()
	<-service.eventCatalogRefresh.Done()
	service.hosted.stopRecovery()
	<-service.hosted.recoveryDone
	projectIDs := make([]string, projects)
	keys := make([]string, projects)
	warmUUIDs := make([]string, projects)
	for i := range projects {
		projectIDs[i], keys[i] = sharedJourneyProject(t, host.URL, defaultTenantID, fmt.Sprintf("wire count %d", i))
		warmUUIDs[i] = hostedCleanupWrite(t, service, projectIDs[i], "warm direct writer")
		// Place each project one publication below the existing native count
		// threshold. The next train must enqueue in its commit transaction.
		if _, err := service.control.ExecContext(t.Context(), `UPDATE pc_native_compaction SET pending_files=15,next_attempt=$2 WHERE project_id=$1`, projectIDs[i], time.Now().Add(time.Hour).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		var queued int
		if err := service.control.QueryRowContext(t.Context(), `SELECT count(*) FROM hosted_jobs WHERE project_id=$1 AND kind='compact'`, projectIDs[i]).Scan(&queued); err != nil || queued != 0 {
			t.Fatalf("below the publication threshold, expected no compact job: got %d, %v", queued, err)
		}
	}
	// Observe the version that includes project creation before the cold lookup.
	waitHostedCaptureRefresh(t, service)

	capture := func(key string) {
		t.Helper()
		payload, err := json.Marshal(map[string]any{
			"api_key": key, "event": "postgres wire count", "uuid": eventapi.NewID(),
			"properties": map[string]any{"distinct_id": "actor"},
		})
		if err != nil {
			t.Fatal(err)
		}
		ack := sharedJourneyHTTP(t, host.URL, "POST", "/capture/", "", payload, nil, 200)
		if ack["durability"] != "durable" || ack["received"] != float64(1) {
			t.Fatalf("expected one durably accepted event, got %v", ack)
		}
	}
	wire.take()
	capture(keys[0])
	cold := wire.take()
	if len(cold.exchanges) != 1 || cold.statements != 1 {
		t.Errorf("first capture made %d PostgreSQL exchanges and %d statements, want one of each: %v", len(cold.exchanges), cold.statements, cold.exchanges)
	}
	capture(keys[0])
	warm := wire.take()
	if len(warm.exchanges) != 0 || warm.statements != 0 {
		t.Errorf("warm capture made %d PostgreSQL exchanges and %d statements: %v", len(warm.exchanges), warm.statements, warm.exchanges)
	}
	t.Logf("capture exchanges: %d cold, %d warm", len(cold.exchanges), len(warm.exchanges))

	for _, key := range keys[1:] {
		capture(key)
	}
	// Idle past pgx's default liveness-ping threshold before taking the trace.
	time.Sleep(1100 * time.Millisecond)
	wire.take()

	if err := service.hosted.buffer.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	flush := wire.take()
	var train []hostedPostgresWireExchange
	for _, exchange := range flush.exchanges {
		switch {
		case strings.HasPrefix(exchange.query, "CALL reserve_hosted_direct_train("):
			train = append(train, exchange)
		case strings.HasPrefix(exchange.query, "SELECT commit_hosted_direct_train("):
			train = append(train, exchange)
		}
	}
	if len(train) != 2 || !strings.HasPrefix(train[0].query, "CALL reserve_hosted_direct_train(") ||
		!strings.HasPrefix(train[1].query, "SELECT commit_hosted_direct_train(") || train[1].connection != train[0].connection {
		t.Fatalf("warm %d-project train must reserve then commit on the same connection: %v", projects, flush.exchanges)
	}
	var trainExchanges int
	for _, exchange := range flush.exchanges {
		if exchange.connection == train[0].connection {
			trainExchanges++
		} else if exchange.query != hostedPostgresPing {
			t.Errorf("unexpected PostgreSQL exchange outside the train connection: %v", exchange)
		}
	}
	t.Logf("%d-project drain: %d train exchanges (%d across the pool) and %d statements", projects, trainExchanges, len(flush.exchanges), flush.statements)
	if trainExchanges != 2 || flush.statements != 2 {
		t.Errorf("drain made %d train exchanges and %d statements, want two of each: %v",
			trainExchanges, flush.statements, flush.exchanges)
	}
	for _, project := range projectIDs {
		var queued int
		if err := service.control.QueryRowContext(t.Context(), `SELECT count(*) FROM hosted_jobs WHERE project_id=$1 AND kind='compact' AND state='pending'`, project).Scan(&queued); err != nil || queued != 1 {
			t.Fatalf("train threshold must enqueue one compact job for %s, got %d: %v", project, queued, err)
		}
	}
	if projects == 2 {
		at := time.Now().UTC()
		mixedBatches := make([]acceptance.FlushBatch, len(projectIDs))
		for i, uuid := range []string{warmUUIDs[0], eventapi.NewID()} {
			e := eventapi.Event{
				ProjectID: projectIDs[i], UUID: uuid, Event: "mixed flush", DistinctID: "actor",
				Properties: json.RawMessage(`{}`), Context: json.RawMessage(`{}`),
				Timestamp: at.Format(time.RFC3339Nano), ReceivedAt: at.Format(time.RFC3339Nano),
			}
			mixedBatches[i] = acceptance.FlushBatch{
				ID: eventapi.NewID(), ProjectID: e.ProjectID,
				Events: []acceptance.BufferedEvent{{Input: acceptance.Input{Event: e}, AdmittedAt: at}},
			}
		}
		wire.take()
		for _, err := range service.hosted.flusher.FlushLiveGroup(t.Context(), mixedBatches) {
			if err != nil {
				t.Fatal(err)
			}
		}
		mixed := wire.take()
		for _, exchange := range mixed.exchanges {
			if strings.Contains(exchange.query, "SAVEPOINT pc_direct_live_member") {
				t.Errorf("mixed duplicate and fresh flush tried a member savepoint: %q", exchange.query)
			}
		}
		var duplicateReceipt bool
		if err := service.control.QueryRowContext(t.Context(), `SELECT EXISTS(
SELECT 1 FROM pc_native_direct_live_duplicates WHERE project_id=$1 AND batch_id=$2)`,
			projectIDs[0], mixedBatches[0].ID).Scan(&duplicateReceipt); err != nil || !duplicateReceipt {
			t.Fatalf("mixed flush did not record the duplicate batch receipt: %v", err)
		}
	}
	for i, project := range projectIDs {
		want := 2
		if i == 0 || projects == 2 {
			want = 3
		}
		var published int
		if err := service.control.QueryRowContext(t.Context(), `SELECT coalesce(sum(live_events),0) FROM usage_rollups WHERE project_id=$1`, project).Scan(&published); err != nil || published != want {
			t.Fatalf("usage after warmup and drain = %d, want %d events: %v", published, want, err)
		}
	}
}

func TestHostedPostgresWireAttributesHeartbeatPings(t *testing.T) {
	t.Parallel()
	var wire hostedPostgresWire
	const heartbeat = "UPDATE hosted_worker_incarnations SET expires_at=$1"
	const reserve = "CALL reserve_hosted_direct_train()"
	const commit = "SELECT commit_hosted_direct_train()"
	wire.add(1, hostedPostgresPing, 'Q')
	if trace := wire.take(); len(trace.exchanges) != 0 {
		t.Fatalf("recorded ping before its associated exchange: %v", trace.exchanges)
	}
	wire.add(4, hostedPostgresPing, 'Q')
	wire.add(4, heartbeat, 'E')
	wire.add(4, heartbeat, 'S')
	wire.add(2, hostedPostgresPing, 'Q')
	wire.add(2, "SELECT unrelated", 'Q')
	wire.add(1, heartbeat, 'E')
	wire.add(1, heartbeat, 'S')
	wire.add(1, reserve, 'E')
	wire.add(1, reserve, 'S')
	wire.add(1, commit, 'E')
	wire.add(1, commit, 'S')
	wire.add(3, hostedPostgresPing, 'Q')
	wire.add(3, reserve, 'E')
	wire.add(3, reserve, 'S')
	trace := wire.take()
	want := []hostedPostgresWireExchange{
		{2, hostedPostgresPing}, {2, "SELECT unrelated"}, {1, reserve}, {1, commit}, {3, hostedPostgresPing}, {3, reserve},
	}
	if trace.statements != 4 || !slices.Equal(trace.exchanges, want) {
		t.Fatalf("recorded %d statements and exchanges %v, want 4 statements and exchanges %v", trace.statements, trace.exchanges, want)
	}
}

const hostedPostgresPing = "-- ping"

// Count frontend boundaries that request a server response. PostgreSQL's
// extended protocol can execute several commands before one Sync. A separate
// Parse/Describe/Sync takes an exchange even though it executes no statement.
// SimpleQuery also covers a COPY stream. Its data frames carry no extra Sync.
// Every SimpleQuery in the measured paths contains one command.
type hostedPostgresWire struct {
	mu           sync.Mutex
	trace        hostedPostgresWireTrace
	pendingPings map[int]int
}

type hostedPostgresWireTrace struct {
	exchanges  []hostedPostgresWireExchange
	statements int
}

type hostedPostgresWireExchange struct {
	connection int
	query      string
}

func (w *hostedPostgresWire) add(connection int, query string, message byte) {
	query = strings.TrimSpace(query)
	heartbeat := strings.HasPrefix(query, "UPDATE hosted_worker_incarnations")
	w.mu.Lock()
	defer w.mu.Unlock()
	if message != 'E' {
		// Attribute a checkout ping to the next exchange on its connection.
		// The heartbeat can start on that connection across a trace boundary.
		if query == hostedPostgresPing {
			if w.pendingPings == nil {
				w.pendingPings = make(map[int]int)
			}
			w.pendingPings[connection]++
			return
		}
		if !heartbeat {
			for range w.pendingPings[connection] {
				w.trace.exchanges = append(w.trace.exchanges, hostedPostgresWireExchange{connection: connection, query: hostedPostgresPing})
			}
		}
		delete(w.pendingPings, connection)
	}
	// These periodic statements run independently of request and flush work.
	if heartbeat ||
		query == "LISTEN hosted_capture_changed" ||
		strings.Contains(query, "FROM hosted_capture_version v WHERE id=1") {
		return
	}
	if message != 'E' {
		w.trace.exchanges = append(w.trace.exchanges, hostedPostgresWireExchange{connection: connection, query: query})
	}
	if message != 'S' {
		w.trace.statements++
	}
}

func (w *hostedPostgresWire) take() hostedPostgresWireTrace {
	w.mu.Lock()
	defer w.mu.Unlock()
	trace := w.trace
	w.trace = hostedPostgresWireTrace{}
	return trace
}

func recordHostedPostgresWire(t *testing.T, dsn string) (string, *hostedPostgresWire) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || !net.ParseIP(u.Hostname()).IsLoopback() || u.Port() == "" {
		t.Fatal("wire recording requires an isolated loopback PostgreSQL fixture")
	}
	upstream := u.Host
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	wire := &hostedPostgresWire{}
	go func() {
		defer close(done)
		var connections sync.WaitGroup
		defer connections.Wait()
		for connection := 1; ; connection++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Go(func() { wire.forward(connection, conn, upstream) })
		}
	}()
	u.Host = listener.Addr().String()
	q := u.Query()
	q.Set("sslmode", "disable")
	u.RawQuery = q.Encode()
	return u.String(), wire
}

func (w *hostedPostgresWire) forward(connection int, client net.Conn, upstream string) {
	defer client.Close()
	server, err := net.DialTimeout("tcp", upstream, 2*time.Second)
	if err != nil {
		return
	}
	defer server.Close()
	go func() {
		defer client.Close()
		_, _ = io.Copy(client, server)
	}()
	reader := bufio.NewReader(client)
	var startup [4]byte
	if _, err := io.ReadFull(reader, startup[:]); err != nil {
		return
	}
	if _, err := server.Write(startup[:]); err != nil {
		return
	}
	if _, err := io.CopyN(server, reader, int64(binary.BigEndian.Uint32(startup[:]))-4); err != nil {
		return
	}
	prepared := map[string]string{}
	var pending string
	var header [5]byte
	var frame []byte
	for {
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return
		}
		size := int(binary.BigEndian.Uint32(header[1:])) - 4
		if size < 0 || size > 64<<20 {
			return
		}
		if cap(frame) < len(header)+size {
			frame = make([]byte, len(header)+size)
		}
		frame = frame[:len(header)+size]
		copy(frame, header[:])
		body := frame[len(header):]
		if _, err := io.ReadFull(reader, body); err != nil {
			return
		}
		switch header[0] {
		case 'P': // Parse names a prepared statement.
			name, rest, _ := strings.Cut(string(body), "\x00")
			pending, _, _ = strings.Cut(rest, "\x00")
			prepared[name] = pending
		case 'B': // Bind names the portal first and the statement second.
			_, rest, _ := strings.Cut(string(body), "\x00")
			name, _, _ := strings.Cut(rest, "\x00")
			pending = prepared[name]
		case 'E': // Execute starts a command within the extended exchange.
			w.add(connection, pending, header[0])
		case 'Q': // SimpleQuery carries the SQL directly.
			query, _, _ := strings.Cut(string(body), "\x00")
			w.add(connection, query, header[0])
		case 'S': // Sync ends an extended-protocol exchange.
			w.add(connection, pending, header[0])
			pending = ""
		}
		if _, err := server.Write(frame); err != nil {
			return
		}
	}
}
