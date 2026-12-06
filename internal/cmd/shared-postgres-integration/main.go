// shared-postgres-integration runs the shared-state suite against an isolated,
// disposable native PostgreSQL process bound only to loopback.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	postgres "github.com/fergusstrange/embedded-postgres/v2"
	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/testfixtures"
)

const postgresVersion postgres.PostgresVersion = "17.11.1"

// With SharedGoTestParallelFlags, budget 184 sessions for four hosted worker
// pairs: 4 idle control, 8 idle registry, 3 LISTEN, and 8 DuckLake sessions
// per worker (2 engines with 4 SQL connections each). Budget 132 for four lake
// tests with three stores each (2 idle registry, 1 LISTEN and 8 DuckLake per store).
// The remaining 68 cover active work, smaller packages, and fixture administration.
const postgresConnectionLimit = 384

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pattern := flag.String("run", "", "Override the shared suite's Go test name pattern")
	race := flag.Bool("race", false, "Enable the Go race detector")
	flag.Parse()
	command := flag.Args()
	if len(command) == 0 {
		selection, err := testfixtures.Pattern(testfixtures.Shared)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if *pattern != "" {
			selection = *pattern
		}
		command = []string{"go", "test", "./internal/porcupine", "./internal/catalog", "./internal/lake", "./internal/auth", "./internal/output", "./internal/usage", "-run", selection, "-count=1", "-timeout=600s"}
		command = append(command, testfixtures.SharedGoTestParallelFlags()...)
		if *race {
			command = append(command, "-race")
		}
	}
	if err := run(ctx, command); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, command []string) (result error) {
	password, err := randomHex(24)
	if err != nil {
		return err
	}
	cache := os.Getenv("PORCUPINE_TEST_POSTGRES_CACHE")
	if cache == "" {
		base, err := os.UserCacheDir()
		if err != nil {
			return fmt.Errorf("locate PostgreSQL binary cache: %w", err)
		}
		cache = filepath.Join(base, "porcupine-test-postgres")
	}
	pg := postgres.NewDatabase(postgres.DefaultConfig().Version(postgresVersion).
		Port(0).Database("porcupine_integration").Password(password).
		Storage(postgres.Storage{CacheDir: cache}).
		StartParameters(map[string]string{
			"shared_buffers": "32MB", "max_connections": strconv.Itoa(postgresConnectionLimit),
			"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on",
		}))
	defer func() {
		result = errors.Join(result, pg.Close())
		if result != nil {
			fmt.Fprint(os.Stderr, pg.Logs())
		}
	}()
	if err := pg.StartContext(ctx); err != nil {
		return fmt.Errorf("start isolated native PostgreSQL fixture: %w", err)
	}
	fmt.Fprintf(os.Stderr, "PostgreSQL 17 fixture ready (native process, loopback only, %d connection slots)\n", postgresConnectionLimit)
	dsn := pg.ConnectionURL()
	observe, stopObserving := context.WithCancel(ctx)
	observed := make(chan int, 1)
	go func() { observed <- peakPostgresConnections(observe, dsn) }()
	defer func() {
		stopObserving()
		if peak := <-observed; peak >= 0 {
			fmt.Fprintf(os.Stderr, "PostgreSQL fixture sampled peak: %d/%d client connections\n", peak, postgresConnectionLimit)
		}
	}()
	child := exec.CommandContext(ctx, command[0], command[1:]...)
	child.Env = environment(map[string]string{
		"PORCUPINE_TEST_POSTGRES_DSN":      dsn,
		"PORCUPINE_TEST_PITR_POSTGRES_BIN": filepath.Join(pg.Info().BinariesDir, "bin"),
		"CGO_ENABLED":                      "1",
	})
	child.Stdin, child.Stdout, child.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := child.Run(); err != nil {
		return fmt.Errorf("shared PostgreSQL integration command failed: %w", err)
	}
	return nil
}

// Sample from one session so the suite log shows how much of the budget was used.
func peakPostgresConnections(ctx context.Context, dsn string) int {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return -1
	}
	defer conn.Close(ctx)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	peak := -1
	for {
		var count int
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()`).Scan(&count); err == nil {
			peak = max(peak, count)
		}
		select {
		case <-ctx.Done():
			return peak
		case <-tick.C:
		}
	}
}

func environment(values map[string]string) []string {
	env := make([]string, 0, len(os.Environ())+len(values))
	for _, value := range os.Environ() {
		name, _, _ := strings.Cut(value, "=")
		if _, replaced := values[name]; !replaced {
			env = append(env, value)
		}
	}
	for name, value := range values {
		env = append(env, name+"="+value)
	}
	return env
}

func randomHex(bytes int) (string, error) {
	value := make([]byte, bytes)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}
