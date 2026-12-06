package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/porcupine"
	"github.com/olup/porcupine/internal/query"
)

func TestConfigFileStrictDecoding(t *testing.T) {
	t.Parallel()
	for _, body := range []string{
		`{"unexpected":"secret-value"}`, `{"query":{"secret-value":1}}`,
		`{"oauth":{"allow_legacy_keys":true},"bootstrap_token":"secret-value"}`,
		`{"query":{"max_rows":"secret-value"}}`, `{} {}`, `null`, `[]`,
		`{"ducklake":{"encrypted":"secret-value"}}`,
		`{"bootstrap_token":secret-value}`, strings.Repeat("x", (1<<20)+1),
	} {
		t.Run(body[:min(len(body), 50)], func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "porcupine.json")
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := loadSettings(path, true)
			if err == nil || strings.Contains(err.Error(), "secret-value") {
				t.Fatalf("unsafe or absent error: %v", err)
			}
		})
	}
}

func TestConfigEnvironmentOverrideAndUnknownVariable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "porcupine.json")
	if err := os.WriteFile(path, []byte(`{"listen":"127.0.0.1:7777","acceptance":{"flush_concurrency":4},"geoip_database":"/file-country.mmdb","query":{"max_rows":900,"coalesce":true,"result_cache_mb":16,"result_cache_max_bytes":262144},"ducklake":{"cleanup_enabled":false,"encrypted":true,"query_parquet_cache_mb":128,"query_owned_metadata":true,"typed_property_min_share":0.02,"typed_property_max_columns":25}}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PORCUPINE_ADDR", "127.0.0.1:8888")
	t.Setenv("PORCUPINE_QUERY_MAX_ROWS", "800")
	t.Setenv("PORCUPINE_QUERY_COALESCE", "false")
	t.Setenv("PORCUPINE_QUERY_RESULT_CACHE_MB", "0")
	t.Setenv("PORCUPINE_QUERY_RESULT_CACHE_MAX_BYTES", "65536")
	t.Setenv("PORCUPINE_GEOIP_DATABASE", "/env-country.mmdb")
	t.Setenv("PORCUPINE_DUCKLAKE_ENCRYPTED", "false")
	t.Setenv("PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_MB", "0")
	t.Setenv("PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA", "false")
	t.Setenv("PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE", "0.04")
	t.Setenv("PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MAX_COLUMNS", "0")
	t.Setenv("PORCUPINE_HOSTED_FLUSH_CONCURRENCY", "8")
	s, err := loadSettings(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if s.get("PORCUPINE_ADDR") != "127.0.0.1:8888" || s.get("PORCUPINE_QUERY_MAX_ROWS") != "800" || s.get("PORCUPINE_DUCKLAKE_CLEANUP_ENABLED") != "false" {
		t.Fatal("file/env precedence or bool conversion failed")
	}
	_, cfg, err := s.serviceConfig()
	if err != nil {
		t.Fatal(err)
	}
	results := cfg.HostedQueryResults
	if results.Coalesce == nil || *results.Coalesce || results.CacheMB == nil || *results.CacheMB != 0 || results.MaxResultBytes == nil || *results.MaxResultBytes != 65536 {
		t.Fatalf("hosted query result settings did not reach configuration: %+v", results)
	}
	if cfg.GeoIPDatabase != "/env-country.mmdb" {
		t.Fatalf("GeoIP database path did not reach server configuration: %q", cfg.GeoIPDatabase)
	}
	if cfg.DuckLake.Encrypted {
		t.Fatal("environment did not disable DuckLake encryption")
	}
	if cfg.DuckLake.QueryParquetCacheMB != lakeapi.DisableDuckLakeQueryParquetCache {
		t.Fatal("environment did not disable the DuckLake query Parquet cache")
	}
	if cfg.DuckLake.QueryOwnedMetadataEnabled() {
		t.Fatal("environment did not disable query-owned metadata")
	}
	if cfg.DuckLake.TypedPropertyMinShare != 0.04 || cfg.DuckLake.TypedPropertyMaxColumns != lakeapi.DisableDuckLakeTypedPropertyColumns {
		t.Fatal("environment did not override typed property settings")
	}
	if cfg.HostedFlushConcurrency != 8 {
		t.Fatalf("environment did not override the hosted flush concurrency: %d", cfg.HostedFlushConcurrency)
	}
	t.Setenv("PORCUPINE_DUCKLAKE_ENCRYPTED", "secret-value")
	var output bytes.Buffer
	if err := run([]string{"config", "check", "--config", path}, nil, &output); err == nil || !strings.Contains(err.Error(), "PORCUPINE_DUCKLAKE_ENCRYPTED") || strings.Contains(err.Error(), "secret-value") || output.Len() != 0 {
		t.Fatalf("invalid DuckLake encryption override: %v", err)
	}
	for _, name := range []string{"PORCUPINE_QUERY_MAX_ROWZ", "PORCUPINE_OAUTH_ALLOW_LEGACY_KEYS"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "private-secret")
			var output bytes.Buffer
			if err := run([]string{"config", "check", "--config", path}, nil, &output); err == nil || err.Error() != "unknown environment variable "+name || output.Len() != 0 {
				t.Fatalf("unknown setting: %v", err)
			}
		})
	}
}

func TestConfigDuckLakeTypedProperties(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		body    string
		share   float64
		columns int
	}{
		{`{}`, 0.01, 50},
		{`{"ducklake":{"typed_property_min_share":0.005,"typed_property_max_columns":30}}`, 0.005, 30},
		{`{"ducklake":{"typed_property_max_columns":0}}`, 0.01, lakeapi.DisableDuckLakeTypedPropertyColumns},
	} {
		t.Run(tc.body, func(t *testing.T) {
			t.Parallel()
			s, err := readSettings(strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			lake, err := s.analyticsConfiguration()
			if err != nil {
				t.Fatal(err)
			}
			if err := lake.ApplyResourceDefaults(); err != nil {
				t.Fatal(err)
			}
			if lake.TypedPropertyMinShare != tc.share || lake.TypedPropertyMaxColumns != tc.columns {
				t.Fatalf("typed property settings = (%v, %d), want (%v, %d)", lake.TypedPropertyMinShare, lake.TypedPropertyMaxColumns, tc.share, tc.columns)
			}
		})
	}
}

func TestConfigDuckLakeExperimentalPersonBuckets(t *testing.T) {
	const key = "PORCUPINE_DUCKLAKE_EXPERIMENTAL_PERSON_BUCKETS"
	for _, tc := range []struct {
		name, body, env string
		want            bool
	}{
		{"default", `{}`, "", false},
		{"JSON true", `{"ducklake":{"experimental_person_buckets":true}}`, "", true},
		{"JSON false", `{"ducklake":{"experimental_person_buckets":false}}`, "", false},
		{"environment true", `{"ducklake":{"experimental_person_buckets":false}}`, "true", true},
		{"environment false", `{"ducklake":{"experimental_person_buckets":true}}`, "false", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(key, tc.env)
			if tc.env == "" {
				if err := os.Unsetenv(key); err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(t.TempDir(), "porcupine.json")
			if err := os.WriteFile(path, []byte(tc.body), 0600); err != nil {
				t.Fatal(err)
			}
			settings, err := loadSettings(path, true)
			if err != nil {
				t.Fatal(err)
			}
			config, err := settings.analyticsConfiguration()
			if err != nil {
				t.Fatal(err)
			}
			if got := config.ExperimentalPersonBuckets; got != tc.want {
				t.Fatalf("experimental person buckets = %t, want %t", got, tc.want)
			}
		})
	}
	t.Run("invalid environment", func(t *testing.T) {
		t.Setenv(key, "not-a-bool")
		path := filepath.Join(t.TempDir(), "porcupine.json")
		if err := os.WriteFile(path, []byte(`{}`), 0600); err != nil {
			t.Fatal(err)
		}
		settings, err := loadSettings(path, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = settings.analyticsConfiguration(); err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("expected invalid setting error, got %v", err)
		}
	})
}

func TestConfigDuckLakeEncryption(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"default", `{}`, false},
		{"standalone", `{"ducklake":{"encrypted":true}}`, true},
		{"hosted", strings.Replace(hostedConfigurationJSON, `"ducklake":{`, `"ducklake":{"encrypted":true,`, 1), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, err := readSettings(strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			_, config, err := s.serviceConfig()
			if err != nil {
				t.Fatal(err)
			}
			if err := porcupine.ValidateConfig(config); err != nil {
				t.Fatal(err)
			}
			if got := config.DuckLake.Encrypted; got != tc.want {
				t.Fatalf("DuckLake encryption = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestConfigHostedQueryOwnedMetadata(t *testing.T) {
	t.Parallel()
	hosted := strings.Replace(hostedConfigurationJSON, `"ducklake":{`, `"ducklake":{"query_owned_metadata":true,`, 1)
	for _, test := range []struct {
		name, body, wantError string
		enabled               bool
	}{
		{name: "default", body: hostedConfigurationJSON, enabled: true},
		{name: "file opt-in", body: hosted, enabled: true},
		{name: "file opt-out", body: strings.Replace(hosted, `"query_owned_metadata":true`, `"query_owned_metadata":false`, 1)},
		{name: "standalone", body: `{"ducklake":{"query_owned_metadata":true}}`, wantError: "requires the hosted profile"},
		{name: "disabled Parquet cache", body: strings.Replace(hostedConfigurationJSON, `"ducklake":{`, `"ducklake":{"query_parquet_cache_mb":0,`, 1)},
		{name: "explicit opt-in without Parquet cache", body: strings.Replace(hosted, `"ducklake":{`, `"ducklake":{"query_parquet_cache_mb":0,`, 1), wantError: "a local Parquet cache"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			s, err := readSettings(strings.NewReader(test.body))
			if err != nil {
				t.Fatal(err)
			}
			_, cfg, err := s.serviceConfig()
			if err == nil {
				err = porcupine.ValidateConfig(cfg)
			}
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("expected error containing %q, got %v", test.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.DuckLake.QueryOwnedMetadataEnabled(); got != test.enabled {
				t.Fatalf("query-owned metadata enabled = %t, want %t", got, test.enabled)
			}
		})
	}
}

func TestConfigInitAndCheck(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "private", "porcupine.json")
	var output bytes.Buffer
	if err := run([]string{"init", "--config", path}, nil, &output); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var config FileConfig
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatal(err)
	}
	key, err := base64.StdEncoding.DecodeString(config.Pipeline.Key)
	if err != nil || len(key) != 32 || len(config.BootstrapToken) < 32 {
		t.Fatal("invalid initial secrets")
	}
	if strings.Contains(output.String(), config.BootstrapToken) || strings.Contains(output.String(), config.Pipeline.Key) {
		t.Fatal("init leaked a secret")
	}
	if config.Storage.Control == config.Storage.Journal {
		t.Fatal("journal and control must be separate")
	}
	if config.Queue.ReceiptRetention != "0" {
		t.Fatal("init must preserve local retry receipts by default")
	}
	if runtime.GOOS != "windows" {
		info, _ := os.Stat(path)
		dir, _ := os.Stat(filepath.Dir(path))
		if info.Mode().Perm() != 0600 || dir.Mode().Perm() != 0700 {
			t.Fatal("initial config must be private")
		}
	}
	if err := run([]string{"init", "--config", path}, nil, &output); err == nil {
		t.Fatal("init overwrote configuration")
	}
	unchanged, _ := os.ReadFile(path)
	if !bytes.Equal(raw, unchanged) {
		t.Fatal("existing config changed")
	}
	output.Reset()
	if err := run([]string{"config", "check", "--config", path}, nil, &output); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), config.BootstrapToken) || strings.Contains(output.String(), config.Pipeline.Key) || !strings.Contains(output.String(), "[redacted]") {
		t.Fatal("config check leaked secrets or omitted masking")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(path), "data")); !os.IsNotExist(err) {
		t.Fatal("config check opened runtime storage")
	}
}

func TestConfigCheckRedactsAllCredentialFields(t *testing.T) {
	t.Parallel()
	s := settings{
		"PORCUPINE_BOOTSTRAP_TOKEN": "secret", "PORCUPINE_DUCKLAKE_POSTGRES_URL": "postgres://user:secret@db/test",
		"PORCUPINE_CONTROL_DATABASE_URL": "postgres://user:secret@db/control",
		"PORCUPINE_OIDC_CLIENT_SECRET":   "secret", "PORCUPINE_SMTP_PASSWORD_FILE": "/secret/file",
		"PORCUPINE_DUCKLAKE_S3_SECRET_ACCESS_KEY": "secret", "PORCUPINE_EXPORT_S3_SESSION_TOKEN": "secret", "PORCUPINE_BACKUP_S3_ACCESS_KEY_ID": "secret",
	}
	for name, value := range s.redacted() {
		if value != "[redacted]" {
			t.Fatalf("%s leaked %q", name, value)
		}
	}
}

func TestConfigInitDockerAndMissingFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "porcupine.json")
	if _, err := loadSettings(path, false); err != nil {
		t.Fatal(err)
	}
	if _, err := loadSettings(path, true); err == nil {
		t.Fatal("explicit missing config accepted")
	}
	if err := writeInitialConfig(path, true); err != nil {
		t.Fatal(err)
	}
	s, err := loadSettings(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if s.get("PORCUPINE_ADDR") != "0.0.0.0:8080" || s.get("PORCUPINE_DB") != "/data/porcupine.db" || s.get("PORCUPINE_CONTROL_DB") != "/data/porcupine.db.control" {
		t.Fatal("incorrect Docker config")
	}
}

func TestConfigCheckNoOutputOnFailure(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "porcupine.json")
	if err := os.WriteFile(path, []byte(`{"bootstrap_token":"secret","query":{"max_rows":-1}}`), 0600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"config", "check", "--config", path}, nil, &output); err == nil || output.Len() != 0 {
		t.Fatalf("failed config produced output: %v %s", err, output.String())
	}
}

func TestConfigReceiptRetention(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		value   string
		want    time.Duration
		invalid bool
	}{
		{"", 0, false}, {"0", 0, false}, {"48h", 48 * time.Hour, false},
		{"-1h", 0, true}, {"2h", 0, true}, {"never", 0, true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "porcupine.json")
			body, _ := json.Marshal(map[string]any{"queue": map[string]string{"receipt_retention": tc.value}})
			if err := os.WriteFile(path, body, 0600); err != nil {
				t.Fatal(err)
			}
			s, err := loadSettings(path, true)
			if err != nil {
				t.Fatal(err)
			}
			_, config, err := s.serviceConfig()
			if (err != nil) != tc.invalid {
				t.Fatalf("unexpected validation %v", err)
			}
			if !tc.invalid && config.ReceiptRetention != tc.want {
				t.Fatalf("got %v want %v", config.ReceiptRetention, tc.want)
			}
		})
	}
}

func TestReceiptRetentionDefaultsAndEnvironmentOverride(t *testing.T) {
	// Environment overrides are process-wide, so this test runs before the
	// parallel configuration readers.
	for _, test := range []struct {
		file, environment string
		want              time.Duration
	}{
		{"", "", 0}, {"", "0", 0}, {"", "48h", 48 * time.Hour},
		{"720h", "0", 0}, {"0", "48h", 48 * time.Hour},
	} {
		t.Setenv("PORCUPINE_RECEIPT_RETENTION", test.environment)
		var config FileConfig
		config.Queue.ReceiptRetention = test.file
		got, err := fileSettings(config).receiptRetention()
		if err != nil || got != test.want {
			t.Fatalf("file=%q env=%q got=%v want=%v error=%v", test.file, test.environment, got, test.want, err)
		}
	}
}

func TestConfigCheckValidatesRuntimeSemantics(t *testing.T) {
	t.Parallel()
	for _, body := range []string{
		`{"storage":{"journal":"same.db","control":"same.db"}}`,
		`{"allowed_origins":["https://*.example.com"]}`,
		`{"trusted_proxies":["not-a-network"]}`,
		`{"oauth":{"issuer":"http://insecure.example.com"}}`,
		`{"export":{"s3":{"bucket":"analytics","prefix":"results","region":"us-east-1"},"max_execution_seconds":999999999}}`,
		`{"storage":{"ducklake":"data/lake"},"backup":{"directory":"data/lake/backup"}}`,
		`{"bootstrap_token":"short"}`,
		`{"ducklake":{"metadata_timeout_seconds":2}}`,
		`{"export":{"s3":{"bucket":"invalid*bucket","prefix":"results","region":"us-east-1"}}}`,
	} {
		t.Run(body, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "porcupine.json")
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			if err := run([]string{"config", "check", "--config", path}, nil, &output); err == nil || output.Len() != 0 {
				t.Fatalf("invalid runtime config accepted: %v %s", err, output.String())
			}
		})
	}
	path := filepath.Join(t.TempDir(), "existing-instance.json")
	if err := os.WriteFile(path, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"config", "check", "--config", path}, nil, &bytes.Buffer{}); err != nil {
		t.Fatalf("an initialized instance may omit bootstrap: %v", err)
	}
}

func TestConfigInstallKeepsOldFileOnInvalidInput(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "porcupine.json")
	old := []byte(`{"listen":"127.0.0.1:8080"}`)
	if err := os.WriteFile(path, old, 0600); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		`{"not_an_option":"secret-value"}`, `{"query":{"max_rows":-1}}`,
		`{"bootstrap_token":"short"}`,
		`{"ducklake":{"metadata_timeout_seconds":2}}`, strings.Repeat("x", (1<<20)+1),
	} {
		var output bytes.Buffer
		if err := run([]string{"config", "install", "--config", path}, strings.NewReader(invalid), &output); err == nil || output.Len() != 0 {
			t.Fatalf("invalid replacement accepted: %v", err)
		}
		current, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(current, old) {
			t.Fatal("invalid input replaced existing configuration")
		}
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 {
		t.Fatal("temporary replacement files leaked")
	}
}

func TestConfigInstallReplacesPrivatelyAndMasksOutput(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "porcupine.json")
	if err := os.WriteFile(path, []byte(`{}`), 0400); err != nil {
		t.Fatal(err)
	}
	input := `{"bootstrap_token":"private-replacement-token","query":{"max_rows":123}}`
	var output bytes.Buffer
	if err := run([]string{"config", "install", "--config", path}, strings.NewReader(input), &output); err != nil {
		t.Fatal(err)
	}
	current, err := os.ReadFile(path)
	if err != nil || string(current) != input {
		t.Fatal("configuration was not replaced")
	}
	info, err := os.Stat(path)
	if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatal("replacement file must be private")
	}
	if strings.Contains(output.String(), "private-replacement-token") {
		t.Fatal("install printed a secret")
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 {
		t.Fatal("temporary replacement file leaked")
	}
}

func TestConfigInitConcurrentWritersKeepOneCompleteFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "porcupine.json")
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- writeInitialConfig(path, false) }()
	}
	succeeded := 0
	for range 2 {
		if <-results == nil {
			succeeded++
		}
	}
	if succeeded != 1 {
		t.Fatalf("expected one successful initialization, got %d", succeeded)
	}
	if _, err := loadSettings(path, true); err != nil {
		t.Fatalf("initialization left an incomplete file: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 {
		t.Fatal("initialization left temporary files")
	}
}

func TestListenDefaultFileAndEnvironmentPrecedence(t *testing.T) {
	// This test changes a link-time default, so it runs before parallel tests.
	nativeDefault := defaultListenAddress
	if nativeDefault != "127.0.0.1:8080" {
		t.Fatalf("native default is %q", nativeDefault)
	}
	t.Cleanup(func() { defaultListenAddress = nativeDefault })
	defaultListenAddress = "0.0.0.0:8080"
	for _, tc := range []struct {
		name     string
		settings settings
		want     string
	}{
		{"container fallback", settings{}, "0.0.0.0:8080"},
		{"file wins", settings{"PORCUPINE_ADDR": "127.0.0.1:9090"}, "127.0.0.1:9090"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address, _, err := tc.settings.serviceConfig()
			if err != nil || address != tc.want {
				t.Fatalf("address=%q err=%v", address, err)
			}
		})
	}
	t.Setenv("PORCUPINE_ADDR", "0.0.0.0:9191")
	address, _, err := (settings{"PORCUPINE_ADDR": "127.0.0.1:9090"}).serviceConfig()
	if err != nil || address != "0.0.0.0:9191" {
		t.Fatalf("environment did not win: %q %v", address, err)
	}
}

func TestConfigHostedQueryResults(t *testing.T) {
	t.Parallel()
	hosted := func(fields string) string {
		return strings.Replace(hostedConfigurationJSON, "{", `{"query":{`+fields+`},`, 1)
	}
	for _, tc := range []struct {
		name, body, wantError string
		coalesce              bool
		bytes, maxResultBytes int64
	}{
		{name: "standalone default", body: "{}"},
		{name: "hosted default", body: hostedConfigurationJSON, coalesce: true, bytes: 16 << 20, maxResultBytes: 256 << 10},
		{name: "hosted disabled", body: hosted(`"coalesce":false,"result_cache_mb":0`), maxResultBytes: 256 << 10},
		{name: "hosted cache only", body: hosted(`"coalesce":false,"result_cache_mb":4,"result_cache_max_bytes":65536`), bytes: 4 << 20, maxResultBytes: 65536},
		{name: "hosted coalesce only", body: hosted(`"result_cache_mb":0`), coalesce: true, maxResultBytes: 256 << 10},
		{name: "standalone enabled", body: `{"query":{"coalesce":true}}`, wantError: "requires the hosted profile"},
		{name: "standalone cache", body: `{"query":{"result_cache_mb":4}}`, wantError: "requires the hosted profile"},
		{name: "invalid cache", body: hosted(`"result_cache_mb":257`), wantError: "PORCUPINE_QUERY_RESULT_CACHE_MB"},
		{name: "invalid cap", body: hosted(`"result_cache_max_bytes":0`), wantError: "PORCUPINE_QUERY_RESULT_CACHE_MAX_BYTES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, err := readSettings(strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			_, cfg, err := s.serviceConfig()
			if err == nil {
				err = porcupine.ValidateConfig(cfg)
			}
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected %s, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			results, err := query.NormalizeHostedResults(cfg.HostedQueryResults, cfg.Profile == porcupine.ProfileHosted)
			if err != nil || results.Coalesce != tc.coalesce || results.MaxBytes != tc.bytes || results.MaxResultBytes != tc.maxResultBytes {
				t.Fatalf("query settings are %+v, err %v", results, err)
			}
		})
	}
}

func TestJobKindCapacitySettings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		body            string
		compact, export int
	}{
		{`{}`, 1, 1},
		{`{"jobs":{"concurrency":3,"export_concurrency":2}}`, 3, 2},
		{`{"jobs":{"concurrency":1,"export_concurrency":16}}`, 1, 16},
		{`{"jobs":{"export_concurrency":0}}`, 0, 0},
		{`{"jobs":{"export_concurrency":17}}`, 0, 0},
	} {
		s, err := readSettings(strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		_, _, compact, export, _, err := s.jobConfig()
		if tc.compact == 0 {
			if err == nil || !strings.Contains(err.Error(), "PORCUPINE_JOB_EXPORT_CONCURRENCY") {
				t.Fatalf("invalid output slot setting accepted: %s %v", tc.body, err)
			}
		} else if err != nil || compact != tc.compact || export != tc.export {
			t.Fatalf("settings %s: compact=%d export=%d err=%v", tc.body, compact, export, err)
		}
	}
}
