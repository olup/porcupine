package porcupine

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
)

type ImportUploadCreateInput struct {
	ID   string `path:"id"`
	Body struct {
		Manifest            importer.SourceManifest `json:"manifest"`
		IdempotencyKey      string                  `json:"idempotency_key" minLength:"1" maxLength:"200"`
		ExecutionTTLSeconds int64                   `json:"execution_ttl_seconds,omitempty" minimum:"0" maximum:"86400" doc:"External identities must explicitly grant 1–86400 seconds of execution for this immutable job; it may outlive the access token."`
	}
}
type ImportUploadInput struct {
	ID       string `path:"id"`
	ImportID string `path:"import_id"`
}
type ImportUploadFileInput struct {
	ID       string `path:"id"`
	ImportID string `path:"import_id"`
	FileID   string `path:"file_id"`
}
type ImportBlockInput struct {
	ID            string `path:"id"`
	ImportID      string `path:"import_id"`
	FileID        string `path:"file_id"`
	Ordinal       string `path:"ordinal"`
	Encoding      string `header:"X-Import-Encoding" required:"true"`
	EncodedBytes  string `header:"X-Import-Encoded-Bytes" required:"true"`
	DecodedBytes  string `header:"X-Import-Decoded-Bytes" required:"true"`
	EncodedSHA256 string `header:"X-Import-Encoded-SHA256" required:"true"`
	DecodedSHA256 string `header:"X-Import-Decoded-SHA256" required:"true"`
}
type ImportBlockOutput struct {
	Body struct {
		Block importer.SourceBlock `json:"block"`
	}
}
type ImportUploadOutput struct{ Body ImportJob }
type ImportUploadListInput struct {
	ID     string `path:"id"`
	Limit  int    `query:"limit" default:"20" minimum:"1" maximum:"100"`
	Offset int    `query:"offset" default:"0" minimum:"0"`
}
type ImportUploadList struct {
	Jobs       []ImportJob `json:"jobs"`
	Limit      int         `json:"limit"`
	Offset     int         `json:"offset"`
	NextOffset *int        `json:"next_offset,omitempty"`
}
type ImportUploadListOutput struct{ Body ImportUploadList }
type ImportBlocksListInput struct {
	ID       string `path:"id"`
	ImportID string `path:"import_id"`
	FileID   string `path:"file_id"`
	After    int64  `query:"after" default:"-1" minimum:"-1"`
	Limit    int    `query:"limit" default:"100" minimum:"1" maximum:"1000"`
}
type ImportBlocksListOutput struct {
	Body struct {
		Blocks    []importer.SourceBlock `json:"blocks"`
		NextAfter *int64                 `json:"next_after,omitempty"`
	}
}
type ImportAuthorizeInput struct {
	ID       string `path:"id"`
	ImportID string `path:"import_id"`
	Body     struct {
		ExecutionTTLSeconds int64 `json:"execution_ttl_seconds" minimum:"1" maximum:"86400"`
	}
}
type importBodyKey struct{}
type importRequestBody struct {
	io.Reader
	io.Closer
	setReadDeadline func(time.Time) error
}

func (b importRequestBody) stopRead() { _ = b.setReadDeadline(time.Now()); _ = b.Close() }

func (s *Service) registerImportUploads(api huma.API, op func(string, string, string, string, auth.OperationAccess, int) huma.Operation) {
	access := auth.OperationAccess{Permission: "imports:write", AdditionalPermissions: []string{"events:write"}, ProjectParameter: "id"}
	operation := func(id, method, path, summary string, status int) huma.Operation {
		o := op(id, method, path, summary, access, status)
		o.Middlewares = append(o.Middlewares, func(ctx huma.Context, next func(huma.Context)) {
			req, w := humago.Unwrap(ctx)
			if method == "PUT" {
				select {
				case s.importSlots <- struct{}{}:
					defer func() { <-s.importSlots }()
				default:
					w.Header().Set("Retry-After", "1")
					problem(w, 429, "import upload concurrency limit reached")
					return
				}
				if strings.ToLower(strings.TrimSpace(strings.Split(req.Header.Get("Content-Type"), ";")[0])) != "application/octet-stream" {
					problem(w, 415, "import blocks require application/octet-stream")
					return
				}
				if len(req.Header.Values("Content-Encoding")) != 0 {
					problem(w, 400, "use X-Import-Encoding; HTTP Content-Encoding is not supported")
					return
				}
				for _, h := range []string{"X-Import-Encoding", "X-Import-Encoded-Bytes", "X-Import-Decoded-Bytes", "X-Import-Encoded-SHA256", "X-Import-Decoded-SHA256"} {
					if len(req.Header.Values(h)) != 1 {
						problem(w, 400, "import block headers must occur exactly once")
						return
					}
				}
				if req.ContentLength > importer.MaxEncodedBlockBytes {
					problem(w, 413, "encoded block exceeds upload limit")
					return
				}
				controller := http.NewResponseController(w)
				if err := controller.SetWriteDeadline(time.Now().Add(importSourceWriteTimeout + 15*time.Second)); err != nil {
					problem(w, 503, "import transport does not support bounded streaming writes")
					return
				}
				if err := controller.SetReadDeadline(time.Now().Add(importSourceWriteTimeout)); err != nil {
					problem(w, 503, "import transport does not support bounded streaming reads")
					return
				}
				uploadCtx, cancel := context.WithTimeout(ctx.Context(), importSourceWriteTimeout)
				defer cancel()
				stopClose := context.AfterFunc(uploadCtx, func() { _ = controller.SetReadDeadline(time.Now()); _ = req.Body.Close() })
				defer stopClose()
				ctx = huma.WithContext(ctx, context.WithValue(uploadCtx, importBodyKey{}, importRequestBody{Reader: io.LimitReader(req.Body, importer.MaxEncodedBlockBytes+1), Closer: req.Body, setReadDeadline: controller.SetReadDeadline}))
			}
			next(ctx)
		})
		return o
	}
	base := "/api/v1/projects/{id}/imports"
	create := operation("create-import", "POST", base, "Reserve immutable import sources and finite execution authority; no events are accepted", 201)
	create.MaxBodyBytes = 4 << 20
	huma.Register(api, create, s.imports.createImportUpload)
	huma.Register(api, operation("list-imports", "GET", base, "List source, processing and delivery progress without waiting for analytical writes", 200), s.imports.listImportUploads)
	huma.Register(api, operation("get-import", "GET", base+"/{import_id}", "Read durable source and processing progress, execution authority and cleanup status", 200), s.imports.getImportUpload)
	put := operation("put-import-block", "PUT", base+"/{import_id}/files/{file_id}/blocks/{ordinal}", "Store and verify an immutable binary source block; accepts no events", 200)
	put.Metadata["http_only"] = true
	put.MaxBodyBytes = importer.MaxEncodedBlockBytes
	put.RequestBody = &huma.RequestBody{Required: true, Content: map[string]*huma.MediaType{"application/octet-stream": {Schema: &huma.Schema{Type: "string", Format: "binary"}}}}
	// No RawBody field: Huma validates headers while our bounded reader streams
	// directly into durable storage. The request body is documented above.
	huma.Register(api, put, s.imports.putImportBlock)
	huma.Register(api, operation("list-import-blocks", "GET", base+"/{import_id}/files/{file_id}/blocks", "List a bounded page of registered source block descriptors", 200), s.imports.getImportBlocks)
	huma.Register(api, operation("submit-import", "POST", base+"/{import_id}/submit", "Seal verified sources and queue detached background processing", 202), s.imports.submitImport)
	huma.Register(api, operation("authorize-import", "POST", base+"/{import_id}/authorize", "Renew finite execution authority for this exact immutable manifest", 200), s.imports.authorizeImport)
	huma.Register(api, operation("cancel-import", "DELETE", base+"/{import_id}", "Cancel at the acceptance boundary; earlier accepted records remain and source cleanup is tracked separately", 200), s.imports.cancelImportUpload)
}

func (m *importManager) createImportUpload(ctx context.Context, in *ImportUploadCreateInput) (*ImportUploadOutput, error) {
	if in.Body.ExecutionTTLSeconds < 0 || in.Body.ExecutionTTLSeconds > 86400 {
		return nil, apierr.New(400, "invalid execution TTL")
	}
	job, err := m.createJob(ctx, in.ID, principal(ctx), importCreateRequest{Manifest: in.Body.Manifest, IdempotencyKey: in.Body.IdempotencyKey, ExecutionTTL: time.Duration(in.Body.ExecutionTTLSeconds) * time.Second})
	if err != nil {
		return nil, importHTTPError(err)
	}
	return m.importOutput(ctx, job)
}
func (m *importManager) getImportUpload(ctx context.Context, in *ImportUploadInput) (*ImportUploadOutput, error) {
	job, err := m.loadJob(ctx, in.ID, in.ImportID)
	if err != nil {
		return nil, importHTTPError(err)
	}
	return m.importOutput(ctx, job)
}
func (m *importManager) listImportUploads(ctx context.Context, in *ImportUploadListInput) (*ImportUploadListOutput, error) {
	if in.Limit < 1 || in.Limit > 100 || in.Offset < 0 {
		return nil, apierr.New(400, "invalid import pagination")
	}
	jobs, err := m.listJobs(ctx, in.ID, in.Limit+1, in.Offset)
	if err != nil {
		return nil, importHTTPError(err)
	}
	out := &ImportUploadListOutput{Body: ImportUploadList{Jobs: []ImportJob{}, Limit: in.Limit, Offset: in.Offset}}
	if len(jobs) > in.Limit {
		next := in.Offset + in.Limit
		out.Body.NextOffset = &next
		jobs = jobs[:in.Limit]
	}
	for _, job := range jobs {
		view, err := m.importOutput(ctx, job)
		if err != nil {
			return nil, importHTTPError(err)
		}
		out.Body.Jobs = append(out.Body.Jobs, view.Body)
	}
	return out, nil
}
func importDecimal(value string) (int64, error) {
	if value == "" || strings.IndexFunc(value, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return 0, apierr.New(400, "block lengths and ordinal must be unsigned decimal integers")
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, apierr.New(400, "block integer exceeds supported range")
	}
	return n, nil
}
func (m *importManager) putImportBlock(ctx context.Context, in *ImportBlockInput) (*ImportBlockOutput, error) {
	ordinal, err := importDecimal(in.Ordinal)
	if err != nil {
		return nil, importHTTPError(err)
	}
	encoded, err := importDecimal(in.EncodedBytes)
	if err != nil {
		return nil, importHTTPError(err)
	}
	decoded, err := importDecimal(in.DecodedBytes)
	if err != nil {
		return nil, importHTTPError(err)
	}
	block := importer.SourceBlock{Ordinal: ordinal, Encoding: in.Encoding, EncodedBytes: encoded, DecodedBytes: decoded, EncodedSHA256: in.EncodedSHA256, DecodedSHA256: in.DecodedSHA256}
	if err := importer.ValidateSourceBlock(block); err != nil {
		return nil, apierr.New(400, err.Error())
	}
	body, ok := ctx.Value(importBodyKey{}).(importRequestBody)
	if !ok {
		return nil, apierr.New(400, "binary HTTP request required")
	}
	if m.sourceStore == nil {
		return nil, apierr.New(503, "import source storage unavailable")
	}
	ctx, finish, err := m.beginImportSourceActivity(ctx, in.ID)
	if err != nil {
		return nil, importHTTPError(err)
	}
	defer finish()
	stopBody := context.AfterFunc(ctx, body.stopRead)
	defer stopBody()
	actor := principal(ctx)
	intent, err := m.beginBlockWrite(ctx, in.ID, in.ImportID, in.FileID, actor, block)
	if err != nil {
		return nil, importHTTPError(err)
	}
	if intent.StoreID != m.sourceStore.ID() {
		return nil, apierr.New(503, "import source store configuration changed")
	}
	if intent.Registered {
		if err := importer.VerifySourceBlock(ctx, body, block); err != nil {
			return nil, apierr.New(400, "retry body does not match registered block")
		}
		// Recheck request authority and lifecycle even for an already stored retry.
		if err := m.registerBlock(ctx, intent, intent.Ref, actor); err != nil {
			return nil, importHTTPError(err)
		}
	} else {
		remaining := intent.Deadline.Sub(m.rules.clock())
		if remaining <= 0 {
			return nil, apierr.New(409, "source write deadline expired")
		}
		var cancel context.CancelFunc
		if err := body.setReadDeadline(time.Now().Add(remaining)); err != nil {
			return nil, apierr.New(503, "import transport deadline unavailable")
		}
		ctx, cancel = context.WithTimeout(ctx, remaining)
		defer cancel()
		stopDeadline := context.AfterFunc(ctx, body.stopRead)
		defer stopDeadline()
		registered := false
		defer func() {
			if !registered {
				retireCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				_ = m.retireBlockWrite(retireCtx, intent, "upload did not register")
			}
		}()
		ref, err := m.sourceStore.PutImmutable(ctx, importsource.Write{Scope: intent.Scope, IntentID: intent.IntentID, FileID: intent.FileID, Ordinal: block.Ordinal, SHA256: block.EncodedSHA256, Bytes: block.EncodedBytes}, body)
		if err != nil {
			if errors.Is(err, importsource.ErrIntegrity) || errors.Is(err, importsource.ErrInvalid) {
				return nil, apierr.New(400, "encoded block length or checksum mismatch")
			}
			return nil, apierr.New(503, "import source upload unavailable")
		}
		stored, err := m.sourceStore.Open(ctx, intent.Scope, ref)
		if err != nil {
			return nil, apierr.New(503, "stored import source unavailable")
		}
		err = importer.VerifySourceBlock(ctx, stored, block)
		closeErr := stored.Close()
		if err != nil {
			return nil, apierr.New(400, "source block encoding, length or checksum mismatch")
		}
		if closeErr != nil {
			return nil, apierr.New(503, "stored import source unavailable")
		}
		if err := m.registerBlock(ctx, intent, ref, actor); err != nil {
			return nil, importHTTPError(err)
		}
		registered = true
	}
	out := &ImportBlockOutput{}
	out.Body.Block = block
	return out, nil
}
func (m *importManager) getImportBlocks(ctx context.Context, in *ImportBlocksListInput) (*ImportBlocksListOutput, error) {
	if in.After < -1 || in.Limit < 1 || in.Limit > 1000 {
		return nil, apierr.New(400, "invalid block pagination")
	}
	blocks, err := m.listImportBlocks(ctx, in.ID, in.ImportID, in.FileID, in.After, in.Limit+1)
	if err != nil {
		return nil, importHTTPError(err)
	}
	out := &ImportBlocksListOutput{}
	out.Body.Blocks = blocks
	if blocks == nil {
		out.Body.Blocks = []importer.SourceBlock{}
	}
	if len(blocks) > in.Limit {
		after := blocks[in.Limit-1].Ordinal
		out.Body.NextAfter = &after
		out.Body.Blocks = blocks[:in.Limit]
	}
	return out, nil
}
func (m *importManager) submitImport(ctx context.Context, in *ImportUploadInput) (*ImportUploadOutput, error) {
	if err := m.submitJob(ctx, in.ID, in.ImportID, principal(ctx)); err != nil {
		return nil, importHTTPError(err)
	}
	m.wake()
	return m.getImportUpload(ctx, in)
}
func (m *importManager) authorizeImport(ctx context.Context, in *ImportAuthorizeInput) (*ImportUploadOutput, error) {
	if in.Body.ExecutionTTLSeconds < 1 || in.Body.ExecutionTTLSeconds > 86400 {
		return nil, apierr.New(400, "execution_ttl_seconds must be 1 to 86400")
	}
	job, err := m.renewImportAuthority(ctx, in.ID, in.ImportID, principal(ctx), time.Duration(in.Body.ExecutionTTLSeconds)*time.Second)
	if err != nil {
		return nil, importHTTPError(err)
	}
	m.wake()
	return m.importOutput(ctx, job)
}
func (m *importManager) cancelImportUpload(ctx context.Context, in *ImportUploadInput) (*ImportUploadOutput, error) {
	if err := m.cancelJob(ctx, in.ID, in.ImportID, principal(ctx)); err != nil {
		return nil, importHTTPError(err)
	}
	return m.getImportUpload(ctx, in)
}

func importHTTPError(err error) error {
	var managed *apierr.Error
	if errors.As(err, &managed) {
		return err
	}
	return apierr.New(503, "import metadata unavailable")
}

// Source writes participate in deletion drains without taking an analytical
// writer session. The persisted intent deadline separately fences cleanup of a
// terminal job, including a retry of an interrupted write.
func (m *importManager) beginImportSourceActivity(ctx context.Context, project string) (context.Context, func(), error) {
	if m.service == nil {
		return ctx, nil, apierr.New(503, "import lifecycle unavailable")
	}
	ctx, finishLocal, active := m.service.activity.begin(ctx, project)
	if !active {
		return ctx, nil, apierr.New(404, "project unavailable")
	}
	if m.hosted == nil {
		return ctx, finishLocal, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	finishLease := m.hosted.incarnation.cancelOnLoss(cancel)
	ticket := eventapi.NewID()
	admission, finishAdmission := context.WithTimeout(ctx, hostedActivityControlTimeout)
	err := m.hosted.incarnation.beginActivity(admission, m.hosted.publisher.control, project, ticket)
	finishAdmission()
	if err != nil {
		finishLease()
		finishLocal()
		return ctx, nil, apierr.New(503, "import project admission unavailable")
	}
	return ctx, func() { _ = m.hosted.finishProjectActivity(ctx, project, ticket); finishLease(); finishLocal() }, nil
}
