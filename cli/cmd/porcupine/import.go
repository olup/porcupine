package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"time"
	"unicode"

	"github.com/urfave/cli/v3"
)

const importFileLimit = 4096

type importCounts struct {
	Rows       int64 `json:"rows"`
	Accepted   int64 `json:"accepted"`
	Duplicates int64 `json:"duplicates"`
	Ignored    int64 `json:"ignored"`
	Unresolved int64 `json:"unresolved"`
	Invalid    int64 `json:"invalid"`
}
type importSourceProgress struct {
	UploadedBlocks       int64 `json:"uploaded_blocks"`
	UploadedEncodedBytes int64 `json:"uploaded_encoded_bytes"`
	TotalEncodedBytes    int64 `json:"total_encoded_bytes"`
	Complete             bool  `json:"complete"`
}
type importProcessingProgress struct {
	DecodedBytes int64 `json:"decoded_bytes"`
	Rows         int64 `json:"rows"`
	Complete     bool  `json:"complete"`
}
type importDelivery struct {
	Enabled     bool  `json:"enabled"`
	Ready       bool  `json:"ready"`
	Pending     int64 `json:"pending_through_cursor"`
	Quarantined int64 `json:"quarantined_through_cursor"`
}
type importFileProgress struct {
	importFileSpec
	ID         string                   `json:"id"`
	State      string                   `json:"state"`
	Source     importSourceProgress     `json:"source"`
	Processing importProcessingProgress `json:"processing"`
	Counts     importCounts             `json:"counts"`
}
type importJob struct {
	ID             string                   `json:"id"`
	Project        string                   `json:"project_id"`
	State          string                   `json:"state"`
	Manifest       importManifest           `json:"manifest"`
	ManifestSHA256 string                   `json:"manifest_sha256"`
	Files          []importFileProgress     `json:"files"`
	Source         importSourceProgress     `json:"source"`
	Processing     importProcessingProgress `json:"processing"`
	Counts         importCounts             `json:"counts"`
	Delivery       *importDelivery          `json:"delivery,omitempty"`
	SubmittedAt    string                   `json:"submitted_at,omitempty"`
	CreatedAt      string                   `json:"created_at"`
	UpdatedAt      string                   `json:"updated_at"`
	CompletedAt    string                   `json:"completed_at,omitempty"`
	ExpiresAt      string                   `json:"expires_at"`
	Error          string                   `json:"error,omitempty"`
	WaitReason     string                   `json:"wait_reason,omitempty"`
	RetryAt        string                   `json:"retry_at,omitempty"`
	CleanupState   string                   `json:"cleanup_state,omitempty"`
	Authority      struct {
		Kind      string     `json:"kind"`
		ExpiresAt *time.Time `json:"expires_at,omitempty"`
		Revision  int64      `json:"revision"`
		Revoked   bool       `json:"revoked"`
	} `json:"authority"`
	Samples []struct {
		FileID string `json:"file_id"`
		Row    int64  `json:"row_number"`
		Reason string `json:"reason"`
	} `json:"samples,omitempty"`
}

func importProjectFlag() cli.Flag {
	return &cli.StringFlag{Name: "project", Required: true, Usage: "Destination project ID"}
}
func importCommand() *cli.Command {
	return &cli.Command{Name: "import", Usage: "Upload historical sources and wait for server processing and delivery", ArgsUsage: "[FILE_OR_DIRECTORY ...]", Flags: []cli.Flag{
		&cli.StringFlag{Name: "project", Usage: "Destination project ID"},
		&cli.StringFlag{Name: "format", Usage: "native, posthog or segment"},
		&cli.StringFlag{Name: "kind", Value: "auto", Usage: "auto, events or persons; auto recognizes PostHog persons paths"},
		&cli.StringFlag{Name: "resume", Usage: "Resume a server import with the exact same source manifest"},
		&cli.StringFlag{Name: "idempotency-key", Usage: "Override the manifest-derived key; use a different key to start a new import of the same files"},
		&cli.StringFlag{Name: "wait", Value: "delivered", Usage: "Wait until uploaded or delivered"},
		&cli.DurationFlag{Name: "wait-timeout", Value: 5 * time.Minute, Usage: "Maximum wait after source submission; timeout does not cancel the job"},
		&cli.DurationFlag{Name: "execution-ttl", Usage: "Execution authority lifetime (required for external authentication; at most 24h)"},
	}, Commands: []*cli.Command{
		{Name: "status", Usage: "Read source, processing, acceptance and delivery progress", ArgsUsage: "JOB", Flags: []cli.Flag{importProjectFlag()}, Action: runImportControl},
		{Name: "wait", Usage: "Wait for an existing import without cancelling it on timeout", ArgsUsage: "JOB", Flags: []cli.Flag{importProjectFlag(), &cli.StringFlag{Name: "until", Value: "delivered", Usage: "uploaded or delivered"}, &cli.DurationFlag{Name: "timeout", Value: 5 * time.Minute}}, Action: runImportControl},
		{Name: "cancel", Usage: "Cancel new acceptance; retain already accepted events", ArgsUsage: "JOB", Flags: []cli.Flag{importProjectFlag()}, Action: runImportControl},
		{Name: "authorize", Usage: "Renew execution authority for this exact import manifest", ArgsUsage: "JOB", Flags: []cli.Flag{importProjectFlag(), &cli.DurationFlag{Name: "execution-ttl", Required: true, Usage: "Execution authority lifetime, at most 24h"}}, Action: runImportControl},
	}, Action: runImport}
}

func newImportClient(c *cli.Command) (importClient, error) {
	origin, err := parseInstanceOrigin(c.Root().String("url"))
	if err != nil {
		return importClient{}, err
	}
	if !importPathSegment(c.String("project")) {
		return importClient{}, fmt.Errorf("--project requires a single path segment")
	}
	apiKey, err := configuredAPIKey(c)
	if err != nil {
		return importClient{}, err
	}
	return importClient{origin: origin, apiKey: apiKey, client: &http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func importTTL(c *cli.Command) (int64, error) {
	ttl := c.Duration("execution-ttl")
	if ttl < 0 || ttl > 24*time.Hour || ttl%time.Second != 0 || c.IsSet("execution-ttl") && ttl == 0 {
		return 0, fmt.Errorf("--execution-ttl must be a whole number of seconds between 1s and 24h")
	}
	return int64(ttl / time.Second), nil
}

func runImport(ctx context.Context, c *cli.Command) error {
	if c.NArg() == 0 {
		return fmt.Errorf("provide JSONL files or directories, see import --help")
	}
	client, err := newImportClient(c)
	if err != nil {
		return err
	}
	project, format, kind := c.String("project"), c.String("format"), c.String("kind")
	if format != "native" && format != "posthog" && format != "segment" {
		return fmt.Errorf("--format must be native, posthog or segment")
	}
	if kind != "auto" && kind != "events" && kind != "persons" {
		return fmt.Errorf("--kind must be auto, events or persons")
	}
	if kind == "persons" && format != "posthog" {
		return fmt.Errorf("persons files require --format posthog")
	}
	until := c.String("wait")
	if err = validateImportWait(until, c.Duration("wait-timeout")); err != nil {
		return err
	}
	ttl, err := importTTL(c)
	if err != nil {
		return err
	}
	if c.IsSet("idempotency-key") {
		if c.String("resume") != "" {
			return fmt.Errorf("--idempotency-key and --resume are mutually exclusive")
		}
		key := c.String("idempotency-key")
		if strings.TrimSpace(key) == "" || len(key) > 200 {
			return fmt.Errorf("--idempotency-key must contain 1 to 200 bytes and cannot be blank")
		}
	}
	fmt.Fprintln(c.Root().ErrWriter, "Checking source files and computing deterministic compressed blocks…")
	files, err := prepareImportPaths(ctx, c.Args().Slice(), format, kind)
	if err != nil {
		return err
	}
	manifest := manifestForImportFiles(format, files)
	digest, err := importManifestDigest(manifest)
	if err != nil {
		return err
	}
	key := "cli-v1-" + digest
	if c.IsSet("idempotency-key") {
		key = c.String("idempotency-key")
	}
	parameters := map[string]string{"id": project}
	var job importJob
	if id := c.String("resume"); id != "" {
		parameters["import_id"] = id
		err = client.call(ctx, "get-import", parameters, nil, nil, &job)
	} else {
		body, _ := json.Marshal(struct {
			Manifest importManifest `json:"manifest"`
			Key      string         `json:"idempotency_key"`
			TTL      int64          `json:"execution_ttl_seconds,omitempty"`
		}{manifest, key, ttl})
		err = client.call(ctx, "create-import", parameters, nil, body, &job)
	}
	if err != nil {
		return err
	}
	if err = validateImportJob(job, project, manifest); err != nil {
		return err
	}
	parameters["import_id"] = job.ID
	fmt.Fprintf(c.Root().ErrWriter, "Import %s: %d files. Resume with --resume %s and the same paths.\n", job.ID, len(files), job.ID)
	if job.State == "uploading" {
		for n, file := range job.Files {
			if err = client.upload(ctx, c.Root().ErrWriter, parameters, files[n], file); err != nil {
				return fmt.Errorf("import %s upload interrupted; resume with --resume %s and the same paths: %w", job.ID, job.ID, err)
			}
		}
		if err = client.call(ctx, "submit-import", parameters, nil, nil, &job); err != nil {
			return fmt.Errorf("import %s submission unconfirmed; resume with --resume %s: %w", job.ID, job.ID, err)
		}
	}
	err = client.wait(ctx, parameters, &job, until, c.Duration("wait-timeout"))
	return finishImportOutput(c, job, err)
}

func runImportControl(ctx context.Context, c *cli.Command) error {
	if c.NArg() != 1 || !importPathSegment(c.Args().First()) {
		return fmt.Errorf("provide one import job ID")
	}
	client, err := newImportClient(c)
	if err != nil {
		return err
	}
	parameters := map[string]string{"id": c.String("project"), "import_id": c.Args().First()}
	op := "get-import"
	var body []byte
	switch c.Name {
	case "cancel":
		op = "cancel-import"
	case "authorize":
		ttl, e := importTTL(c)
		if e != nil {
			return e
		}
		body, _ = json.Marshal(map[string]int64{"execution_ttl_seconds": ttl})
		op = "authorize-import"
	case "wait":
		if err = validateImportWait(c.String("until"), c.Duration("timeout")); err != nil {
			return err
		}
	}
	if c.Name == "wait" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.Duration("timeout"))
		defer cancel()
	}
	var job importJob
	if err = client.call(ctx, op, parameters, nil, body, &job); err != nil {
		if c.Name == "wait" {
			return fmt.Errorf("import %s wait stopped; the job was not cancelled: %w", parameters["import_id"], err)
		}
		return err
	}
	if job.ID != parameters["import_id"] || job.Project != parameters["id"] {
		return fmt.Errorf("server returned a different import job")
	}
	if c.Name == "wait" {
		err = client.wait(ctx, parameters, &job, c.String("until"), c.Duration("timeout"))
	}
	return finishImportOutput(c, job, err)
}

func finishImportOutput(c *cli.Command, job importJob, finishErr error) error {
	delivered := job.Delivery != nil && job.Delivery.Ready
	fmt.Fprintf(c.Root().ErrWriter, "Import %s: state=%s; uploaded=%d/%d encoded bytes (%d blocks); processed=%d rows; accepted=%d; delivered=%t.\n", job.ID, job.State, job.Source.UploadedEncodedBytes, job.Source.TotalEncodedBytes, job.Source.UploadedBlocks, job.Processing.Rows, job.Counts.Accepted, delivered)
	if err := json.NewEncoder(c.Root().Writer).Encode(job); err != nil {
		return err
	}
	if finishErr == nil && (c.Name == "import" || c.Name == "wait") && job.Processing.Complete && job.Counts.Invalid > 0 {
		return fmt.Errorf("import %s completed with %d rejected rows; inspect status samples", job.ID, job.Counts.Invalid)
	}
	return finishErr
}
func validateImportWait(until string, timeout time.Duration) error {
	if until != "uploaded" && until != "delivered" {
		return fmt.Errorf("wait stage must be uploaded or delivered")
	}
	if timeout <= 0 {
		return fmt.Errorf("wait timeout must be positive")
	}
	return nil
}
func importPathSegment(value string) bool {
	return value != "" && value != "." && value != ".." && !strings.ContainsAny(value, "/\\") && !strings.ContainsFunc(value, unicode.IsControl)
}
func validateImportJob(job importJob, project string, manifest importManifest) error {
	if job.Manifest.Codec != manifest.Codec {
		return fmt.Errorf("import codec %q cannot be resumed with this CLI codec %q; use the matching CLI", job.Manifest.Codec, manifest.Codec)
	}
	digest, err := hex.DecodeString(job.ManifestSHA256)
	if err != nil || len(digest) != 32 || strings.ToLower(job.ManifestSHA256) != job.ManifestSHA256 {
		return fmt.Errorf("server returned an invalid source-bound manifest digest")
	}
	if !importPathSegment(job.ID) || job.Project != project || !reflect.DeepEqual(job.Manifest, manifest) || len(job.Files) != len(manifest.Files) {
		return fmt.Errorf("server import does not match the project and source manifest; check --resume ID and source files")
	}
	seen := map[string]bool{}
	for n, remote := range job.Files {
		if remote.importFileSpec != manifest.Files[n] || !importPathSegment(remote.ID) || seen[remote.ID] {
			return fmt.Errorf("server import file manifest differs from local files")
		}
		seen[remote.ID] = true
	}
	switch job.State {
	case "uploading", "queued", "processing", "paused", "completed":
		return nil
	default:
		return fmt.Errorf("import %s is %s; inspect import status, or start a new job with the same files and a different --idempotency-key KEY (without --resume)", job.ID, job.State)
	}
}
