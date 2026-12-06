package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/buildinfo"
	"github.com/olup/porcupine/internal/porcupine"
)

func TestReportSchemaFailureRedactsWrappers(t *testing.T) {
	t.Parallel()
	newer := buildinfo.SchemaTooNew("shared control database", 999, 45)
	const secret = "private postgres://user:secret@db/control"
	wrapped := fmt.Errorf("%s: %w", secret, errors.Join(newer, errors.New(secret)))
	for _, stage := range []string{"open_storage", "open_jobs"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			var output bytes.Buffer
			reportFailure(slog.New(slog.NewJSONHandler(&output, nil)), &output, &serverFailure{stage: stage, err: wrapped})
			var event map[string]string
			if err := json.Unmarshal(output.Bytes(), &event); err != nil {
				t.Fatal(err)
			}
			if event["stage"] != stage || event["reason"] != "schema_too_new" || event["detail"] != newer.Error() {
				t.Fatalf("unexpected failure log: %s", output.String())
			}
			if strings.Contains(output.String(), secret) {
				t.Fatal("failure log leaked wrapped error")
			}
		})
	}
	var output bytes.Buffer
	// Restore errors can reach main without a serverFailure wrapper.
	reportFailure(slog.New(slog.NewJSONHandler(&output, nil)), &output, wrapped)
	if output.String() != newer.Error()+"\n" {
		t.Fatal("direct schema refusal did not print only the safe detail")
	}
	output.Reset()
	// Untrusted error text that resembles a schema refusal stays redacted.
	reportFailure(slog.New(slog.NewJSONHandler(&output, nil)), &output, &serverFailure{
		stage: "open_storage", err: errors.New(secret + ": " + newer.Error()),
	})
	var event map[string]string
	if err := json.Unmarshal(output.Bytes(), &event); err != nil {
		t.Fatal(err)
	}
	if event["reason"] != "unclassified" || event["detail"] != "" || strings.Contains(output.String(), secret) {
		t.Fatal("untyped error leaked a diagnostic")
	}
}

func TestServeReportsFutureJournalSchema(t *testing.T) {
	t.Parallel()
	journal := filepath.Join(t.TempDir(), "future.sqlite")
	db, err := sql.Open("sqlite", journal)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`PRAGMA user_version=999`)
	if closeErr := db.Close(); err != nil || closeErr != nil {
		t.Fatal(errors.Join(err, closeErr))
	}
	config := porcupine.Config{DBPath: journal}
	err = serve(config, "127.0.0.1:0", "", nil)
	var newer *buildinfo.NewerSchemaError
	if !errors.As(err, &newer) || newer.Stored != 999 || newer.Schema != "journal database" {
		t.Fatalf("startup did not preserve journal schema refusal: %v", err)
	}
	var output bytes.Buffer
	reportFailure(slog.New(slog.NewJSONHandler(&output, nil)), &output, err)
	var event map[string]string
	if err := json.Unmarshal(output.Bytes(), &event); err != nil {
		t.Fatal(err)
	}
	var version bytes.Buffer
	if err := run([]string{"--version"}, nil, &version); err != nil {
		t.Fatal(err)
	}
	if event["stage"] != "open_storage" || event["reason"] != "schema_too_new" ||
		event["detail"] != newer.Error() || !strings.Contains(event["detail"], "Porcupine "+strings.TrimSpace(version.String())+" supports") {
		t.Fatalf("startup diagnostic did not match the running binary: %s", output.String())
	}
}
