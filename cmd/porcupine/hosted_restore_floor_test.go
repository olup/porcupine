package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/porcupine"
)

func TestHostedRecoveryFloorFile(t *testing.T) {
	t.Parallel()
	var file FileConfig
	config := fileSettings(file)
	if source, err := config.hostedRecoveryFloor(); source != nil || err != nil {
		t.Fatalf("unset file: %v", err)
	}
	file.Profile = "hosted"
	file.DuckLake.RestoreFloorFile = "relative"
	if _, err := fileSettings(file).hostedRecoveryFloor(); err == nil {
		t.Fatal("relative floor path was accepted")
	}
	path := filepath.Join(t.TempDir(), "restore-floor")
	file.DuckLake.RestoreFloorFile = path
	read, err := fileSettings(file).hostedRecoveryFloor()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := read(t.Context()); err == nil {
		t.Fatal("missing floor was accepted")
	}
	for _, text := range []string{"", "2026-12-01", strings.Repeat("0", 129)} {
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := read(t.Context()); err == nil {
			t.Fatalf("malformed floor was accepted: %q", text)
		}
	}
	want := time.Date(2026, time.October, 17, 21, 0, 0, 0, time.UTC)
	if err := os.WriteFile(path, []byte(want.Format(time.RFC3339Nano)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if floor, err := read(t.Context()); err != nil || !floor.Equal(want) {
		t.Fatalf("refreshed file returned %v: %v", floor, err)
	}
}

func TestHostedRestoreFloorMode(t *testing.T) {
	t.Parallel()
	hosted := strings.Replace(hostedConfigurationJSON, `"restore_window":"168h",`, "", 1)
	withMode := func(fields string) string {
		return strings.Replace(hosted, `"ducklake":{`, `"ducklake":{`+fields+",", 1)
	}
	for _, tc := range []struct {
		name, body, wantError string
		none, file            bool
	}{
		{name: "default", body: hostedConfigurationJSON},
		{name: "missing window by default", body: hosted, wantError: "explicit recovery window"},
		{name: "file", body: strings.Replace(hostedConfigurationJSON, `"ducklake":{`, `"ducklake":{"restore_floor_file":"/run/porcupine/restore-floor",`, 1), file: true},
		{name: "none", body: withMode(`"restore_floor":"none"`), none: true},
		{name: "none with zero window", body: withMode(`"restore_floor":"none","restore_window":"0s"`), none: true},
		{name: "none with existing window", body: withMode(`"restore_floor":"none","restore_window":"1680h"`), none: true},
		{name: "negative window", body: withMode(`"restore_floor":"none","restore_window":"-1s"`), wantError: "PORCUPINE_DUCKLAKE_RESTORE_WINDOW"},
		{name: "unknown floor", body: withMode(`"restore_floor":"private-value"`), wantError: "PORCUPINE_DUCKLAKE_RESTORE_FLOOR"},
		{name: "conflicting options", body: withMode(`"restore_floor":"none","restore_floor_file":"/run/porcupine/restore-floor"`), wantError: "mutually exclusive"},
		{name: "standalone", body: `{"ducklake":{"restore_floor":"none"}}`, wantError: "requires the hosted profile"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, err := readSettings(strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			if tc.none && s["PORCUPINE_DUCKLAKE_RESTORE_FLOOR"] != "none" {
				t.Fatal("restore floor setting did not map to its environment name")
			}
			_, cfg, err := s.serviceConfig()
			if err == nil {
				err = porcupine.ValidateConfig(cfg)
			}
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || strings.Contains(err.Error(), "private-value") {
					t.Fatalf("wanted %q without exposing input: got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.DuckLake.RestoreFloorNone != tc.none || (cfg.HostedRecoveryFloor != nil) != tc.file {
				t.Fatal("unexpected restore floor mode or file provider")
			}
		})
	}
}
