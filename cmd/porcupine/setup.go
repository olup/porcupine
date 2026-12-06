package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"

	"github.com/olup/porcupine/internal/buildinfo"
	"github.com/olup/porcupine/internal/porcupine"
	"github.com/olup/porcupine/internal/workermemory"
)

func run(args []string, input io.Reader, output io.Writer) error {
	if len(args) == 1 && args[0] == "--version" {
		_, err := fmt.Fprintln(output, buildinfo.Version)
		return err
	}
	path, explicit := os.LookupEnv("PORCUPINE_CONFIG")
	if path == "" {
		path, explicit = "porcupine.json", false
	}
	var command []string
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == "--config":
			i++
			if i == len(args) || args[i] == "" {
				return errors.New("--config requires a file path")
			}
			path, explicit = args[i], true
		case strings.HasPrefix(args[i], "--config="):
			path, explicit = strings.TrimPrefix(args[i], "--config="), true
			if path == "" {
				return errors.New("--config requires a file path")
			}
		default:
			command = append(command, args[i])
		}
	}
	if len(command) >= 1 && command[0] == "init" {
		docker := len(command) == 2 && command[1] == "--docker"
		hosted := len(command) == 2 && command[1] == "--hosted"
		if len(command) > 1 && !docker && !hosted {
			return errors.New("usage: porcupine init [--config FILE] [--docker|--hosted]")
		}
		if err := writeProfileConfig(path, docker, hosted); err != nil {
			return err
		}
		_, err := fmt.Fprintf(output, "Created %s with private permissions. Keep it out of source control.\nRun porcupine config check --config %s before starting.\n", path, path)
		return err
	}
	if len(command) == 2 && command[0] == "config" && command[1] == "install" {
		if err := installConfig(path, input); err != nil {
			return err
		}
		_, err := fmt.Fprintln(output, "Installed private configuration. Restart the server to apply it.")
		return err
	}
	check := len(command) == 2 && command[0] == "config" && command[1] == "check"
	restore := len(command) == 1 && command[0] == "restore-native-backup"
	var jobs jobCommand
	if !check && !restore {
		var err error
		jobs, err = parseJobCommand(command)
		if err != nil {
			return err
		}
	}
	s, err := loadSettings(path, explicit)
	if err != nil {
		return err
	}
	if restore {
		switch porcupine.DeploymentProfile(s.get("PORCUPINE_PROFILE")) {
		case porcupine.ProfileHosted:
			return errors.New("hosted profile recovery uses PostgreSQL and S3")
		case "", porcupine.ProfileStandalone:
		default:
			return errors.New("restore-native-backup requires the standalone profile")
		}
		for _, name := range []string{
			"PORCUPINE_CONTROL_DATABASE_URL", "PORCUPINE_CONTROL_DATABASE_URL_FILE",
			"PORCUPINE_DUCKLAKE_POSTGRES_URL", "PORCUPINE_DUCKLAKE_POSTGRES_URL_FILE",
		} {
			if s.get(name) != "" {
				return errors.New("restore-native-backup cannot use PostgreSQL storage settings")
			}
		}
		if mode := porcupine.AcceptanceMode(s.get("PORCUPINE_ACCEPTANCE_MODE")); mode != "" && mode != porcupine.AcceptanceModeDurable {
			return errors.New("restore-native-backup requires durable acceptance")
		}
		return s.runNativeRestore(context.Background(), input, output)
	}
	addr, config, err := s.serviceConfig()
	if err != nil {
		return err
	}
	roles, kinds, concurrency, exportConcurrency, jobMemoryMB, err := s.jobConfig()
	if err != nil {
		return err
	}
	if jobs.roles != "" {
		roles, err = porcupine.ParseRoles(jobs.roles)
		if err != nil {
			return err
		}
	}
	if jobs.kinds != "" {
		kinds = parseJobKinds(jobs.kinds)
	}
	config.Roles, config.JobKinds, config.JobConcurrency, config.JobExportConcurrency = roles, kinds, concurrency, exportConcurrency
	if err := validateServerConfig(addr, config); err != nil {
		return err
	}
	metricsAddr, err := s.metricsListenAddress()
	if err != nil {
		return err
	}
	config.MetricsEnabled = metricsAddr != ""
	if check {
		values := s.redacted()
		defaults := map[string]string{
			"PORCUPINE_ADDR": addr, "PORCUPINE_DB": "./data/porcupine.db",
			"PORCUPINE_QUEUE_MAX_EVENTS": "100000", "PORCUPINE_QUEUE_MAX_BYTES": strconv.FormatInt(porcupine.DefaultQueueMaxBytes, 10),
			"PORCUPINE_QUERY_MAX_CONCURRENT": "2", "PORCUPINE_QUERY_TIMEOUT_MS": "5000", "PORCUPINE_QUERY_MAX_ROWS": "1000", "PORCUPINE_QUERY_MAX_RESULT_BYTES": "1048576",
			"PORCUPINE_DUCKLAKE_DIR": config.DuckLake.Directory,
		}
		defaults["PORCUPINE_ROLES"] = roles.String()
		defaults["PORCUPINE_JOB_KINDS"] = "compact,export"
		defaults["PORCUPINE_JOB_CONCURRENCY"] = strconv.Itoa(concurrency)
		defaults["PORCUPINE_JOB_EXPORT_CONCURRENCY"] = strconv.Itoa(exportConcurrency)
		defaults["PORCUPINE_JOB_MEMORY_MB"] = strconv.Itoa(jobMemoryMB)
		defaults["PORCUPINE_JOB_MAX_RECOMMENDED_RUNNERS"] = strconv.Itoa(config.JobMaxRecommendedRunners)
		defaults["PORCUPINE_JOB_POSTGRES_STATEMENTS_PER_SECOND"] = strconv.Itoa(config.JobPostgresStatementsPerSecond)
		defaults["PORCUPINE_METRICS_ENABLED"] = strconv.FormatBool(config.MetricsEnabled)
		if config.MetricsEnabled {
			defaults["PORCUPINE_METRICS_LISTEN"] = metricsAddr
		}
		if config.Profile == porcupine.ProfileHosted {
			delete(defaults, "PORCUPINE_DB")
			delete(defaults, "PORCUPINE_DUCKLAKE_DIR")
			defaults["PORCUPINE_HOSTED_LIVE_WRITER"] = string(porcupine.DefaultHostedLiveWriter)
		} else {
			defaults["PORCUPINE_PROFILE"] = string(porcupine.ProfileStandalone)
			defaults["PORCUPINE_ACCEPTANCE_MODE"] = string(porcupine.AcceptanceModeDurable)
		}
		for key, value := range defaults {
			if _, ok := values[key]; !ok {
				values[key] = value
			}
		}
		if _, ok := values["PORCUPINE_CONTROL_DB"]; !ok && config.Profile != porcupine.ProfileHosted {
			values["PORCUPINE_CONTROL_DB"] = values["PORCUPINE_DB"] + ".control"
		}
		encoder := json.NewEncoder(output)
		encoder.SetIndent("", "  ")
		return encoder.Encode(values)
	}
	if config.Profile == porcupine.ProfileHosted {
		previous := debug.SetMemoryLimit(min(debug.SetMemoryLimit(-1), workermemory.Detect().GoBytes()))
		defer debug.SetMemoryLimit(previous)
	}
	if config.Roles == porcupine.RoleJobs {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if jobs.childMemoryMB > 0 {
			// The child never opens a parent's local scratch or journal.
			engineMB := config.DuckLake.MemoryLimitMB
			if engineMB == 0 {
				engineMB = 256
			}
			config.DuckLake.MemoryLimitMB = min(engineMB, max(64, jobs.childMemoryMB/3))
			return childJobRunner(ctx, config, jobs.childMemoryMB)
		}
		return runJobs(ctx, config, jobs.untilIdle, nil)
	}
	var child *childJobs
	if config.Profile == porcupine.ProfileHosted && config.Roles.Has(porcupine.RoleJobs) {
		child = &childJobs{configPath: path, explicitConfig: explicit, memoryMB: jobMemoryMB, kinds: config.JobKinds}
		config.Roles &^= porcupine.RoleJobs
	}
	return serve(config, addr, metricsAddr, child)
}

func validateServerConfig(addr string, config porcupine.Config) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return errors.New("listen must be a host:port address")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 0 || n > 65535 {
		return errors.New("listen port must be between 0 and 65535")
	}
	if config.BootstrapToken != "" && len(config.BootstrapToken) < 16 {
		return errors.New("a configured bootstrap_token must have at least 16 characters; run porcupine init for a fresh instance")
	}
	return porcupine.ValidateConfig(config)
}

func writeInitialConfig(path string, docker bool) error {
	return writeProfileConfig(path, docker, false)
}

func writeProfileConfig(path string, docker, hosted bool) error {
	var config FileConfig
	config.Listen = "127.0.0.1:8080"
	config.Storage.Journal, config.Storage.Control, config.Storage.DuckLake = "./data/porcupine.db", "./data/porcupine.db.control", "./data/ducklake"
	config.Queue.ReceiptRetention = "0"
	if docker {
		config.Listen = "0.0.0.0:8080"
		config.Storage.Journal, config.Storage.Control, config.Storage.DuckLake = "/data/porcupine.db", "/data/porcupine.db.control", "/data/ducklake"
	}
	if hosted {
		config.Profile = string(porcupine.ProfileHosted)
		config.Acceptance.Mode = string(porcupine.AcceptanceModeBuffered)
		config.Storage.Journal, config.Storage.Control, config.Storage.DuckLake = "", "", ""
	}
	var token, key [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	if _, err := rand.Read(key[:]); err != nil {
		return err
	}
	config.BootstrapToken = base64.RawURLEncoding.EncodeToString(token[:])
	config.Pipeline.Key = base64.StdEncoding.EncodeToString(key[:])
	content, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return errors.New("cannot create configuration directory")
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".porcupine-init-*")
	if err != nil {
		return errors.New("cannot create private configuration file")
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err := f.Write(append(content, '\n')); err != nil {
		return errors.New("cannot write private configuration file")
	}
	if err := f.Sync(); err != nil {
		return errors.New("cannot sync private configuration file")
	}
	if err := f.Close(); err != nil {
		return errors.New("cannot close private configuration file")
	}
	// A hard link installs the complete file atomically and never replaces a winner.
	if err := os.Link(f.Name(), path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return errors.New("configuration file already exists; refusing to overwrite secrets")
		}
		return errors.New("cannot install private configuration file")
	}
	return syncConfigDirectory(filepath.Dir(path))
}

func installConfig(path string, input io.Reader) error {
	if input == nil {
		return errors.New("config install requires a JSON object on standard input")
	}
	if err := validateEnvironment(); err != nil {
		return err
	}
	body, err := io.ReadAll(io.LimitReader(input, (1<<20)+1))
	if err != nil || len(body) > 1<<20 {
		return errors.New("configuration file must be at most 1 MiB")
	}
	s, err := readSettings(bytes.NewReader(body))
	if err != nil {
		return err
	}
	addr, config, err := s.serviceConfig()
	if err != nil {
		return err
	}
	if err := validateServerConfig(addr, config); err != nil {
		return err
	}
	if _, err := s.metricsListenAddress(); err != nil {
		return err
	}
	directory := filepath.Dir(path)
	f, err := os.CreateTemp(directory, ".porcupine-config-*")
	if err != nil {
		return errors.New("cannot create private configuration replacement")
	}
	temp := f.Name()
	defer os.Remove(temp)
	defer f.Close()
	if _, err := f.Write(body); err != nil {
		return errors.New("cannot write private configuration replacement")
	}
	if err := f.Sync(); err != nil {
		return errors.New("cannot sync private configuration replacement")
	}
	if err := f.Close(); err != nil {
		return errors.New("cannot close private configuration replacement")
	}
	if err := os.Rename(temp, path); err != nil {
		return errors.New("cannot replace configuration file")
	}
	return syncConfigDirectory(directory)
}

func syncConfigDirectory(directory string) error {
	dir, err := os.Open(directory)
	if err != nil {
		return errors.New("cannot sync configuration directory; replacement was installed")
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return errors.New("cannot sync configuration directory; replacement was installed")
	}
	return nil
}
