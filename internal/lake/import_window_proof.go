package lake

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
)

const (
	importReceiptNamespace      = "import-receipts"
	importReceiptVersion        = 1
	MaxNativeImportReceiptPages = importer.MaxWindowRanges
)

var errImportReceiptPage = errors.New("invalid native import receipt page")

// ImportReceiptPageRef binds a bounded, immutable page of exact original row
// outcomes. Position intervals may have gaps (e.g. blank source lines); pages
// are strictly ordered and do not overlap.
type ImportReceiptPageRef struct {
	Version                     int
	Object                      ImmutableObjectRef
	FirstPosition, LastPosition int64
	Counts                      importer.ImportCounts
}

type nativeImportReceiptPage struct {
	Version     int
	OperationID string
	AccountedAt time.Time
	Rows        []byte
}

func encodeNativePagedProof(e NativeCommitEvidence) ([]byte, error) {
	if e.Import == nil || e.Import.Key.PolicyVersion != 3 || validateImportReceiptPages(*e.Import) != nil {
		return nil, errImportReceiptPage
	}
	return json.Marshal(e)
}

// The envelope can validate scoped path shape without knowing the configured
// object store namespace. Reads and GC additionally validate the exact prefix.
func importReceiptAttempt(scope HostedProjectScope, ref ImmutableObjectRef) (string, bool) {
	if !safeHostedDeletionSuffix(ref.Key) || len(ref.Key) > 2048 || len(scope.StreamID) != 36 || !LakePrefixSegmentPattern.MatchString(scope.StreamID) {
		return "", false
	}
	parts := strings.Split(ref.Key, "/")
	if len(parts) < 6 {
		return "", false
	}
	end := parts[len(parts)-6:]
	attempt := end[4]
	id, err := uuid.Parse(attempt)
	if end[0] != scope.Key.SourceID || end[1] != projectLakeDigest(scope.Key.ProjectID) || end[2] != importReceiptNamespace || end[3] != scope.StreamID ||
		err != nil || id.String() != attempt || id.Version() != 4 ||
		!validDeletionRef(ref, strings.TrimSuffix(ref.Key, end[5]), MaxImmutableEffectObjectBytes) {
		return "", false
	}
	return attempt, true
}

func (s *DuckLakeObjectStore) validateImportReceiptObject(scope HostedProjectScope, ref ImmutableObjectRef) error {
	attempt, valid := importReceiptAttempt(scope, ref)
	prefix, err := s.hostedStreamObjectPrefix(scope, importReceiptNamespace)
	if err != nil || !valid || !validDeletionRef(ref, prefix+attempt+"/", MaxImmutableEffectObjectBytes) {
		return errImportReceiptPage
	}
	return nil
}

func validateImportReceiptPages(o ImportChunkOutcome) error {
	if o.Rows != nil || len(o.ReceiptPages) > MaxNativeImportReceiptPages {
		return errImportReceiptPage
	}
	last := o.Previous.LineNumber
	var counts importer.ImportCounts
	attempt := ""
	seen := make(map[string]bool, len(o.ReceiptPages))
	for _, page := range o.ReceiptPages {
		owner, valid := importReceiptAttempt(o.Key.Scope, page.Object)
		if !valid || seen[page.Object.Key] || page.Version != importReceiptVersion || (attempt != "" && owner != attempt) || !validImportCounts(page.Counts) ||
			page.Counts.Rows <= 0 || page.Counts.Rows > MaxNativeImportPeriodRows ||
			page.FirstPosition <= last || page.LastPosition < page.FirstPosition || page.LastPosition > o.Next.LineNumber+1 ||
			page.Counts.Rows-1 > page.LastPosition-page.FirstPosition {
			return errImportReceiptPage
		}
		var err error
		counts, err = addImportCounts(counts, page.Counts)
		if err != nil {
			return err
		}
		attempt, last = owner, page.LastPosition
		seen[page.Object.Key] = true
	}
	if counts != o.Delta {
		return errImportReceiptPage
	}
	return nil
}

func importReceiptRowCounts(at time.Time, rows []ImportRowOutcome) (importer.ImportCounts, error) {
	var counts importer.ImportCounts
	last := int64(0)
	for _, r := range rows {
		if r.Position <= last || (r.UUID != "" && !ValidStoredEventUUID(r.UUID)) || (r.UUID == "" && r.Counts.Invalid != 1) || r.Counts.Rows != 1 || !validImportCounts(r.Counts) ||
			!r.ReceivedAt.Equal(at) || !validImportReason(r.Reason) || (r.Counts.Accepted+r.Counts.Duplicates > 0 && r.EventID <= 0) {
			return counts, errImportReceiptPage
		}
		var err error
		counts, err = addImportCounts(counts, r.Counts)
		if err != nil {
			return counts, err
		}
		last = r.Position
	}
	return counts, nil
}

func encodeImportReceiptPage(o ImportChunkOutcome, rows []ImportRowOutcome) ([]byte, ImportReceiptPageRef, error) {
	if len(rows) == 0 || len(rows) > MaxNativeImportPeriodRows {
		return nil, ImportReceiptPageRef{}, errImportReceiptPage
	}
	counts, err := importReceiptRowCounts(o.AccountedAt, rows)
	if err != nil {
		return nil, ImportReceiptPageRef{}, err
	}
	// Pages encode absolute source positions using the same packed row format
	// as v2, but start their first positive delta from zero.
	packed, err := packNativeReceiptRows(ImportChunkOutcome{AccountedAt: o.AccountedAt}, rows)
	if err != nil {
		return nil, ImportReceiptPageRef{}, err
	}
	raw, err := json.Marshal(nativeImportReceiptPage{importReceiptVersion, o.Key.ID(), o.AccountedAt, packed})
	return raw, ImportReceiptPageRef{Version: importReceiptVersion, FirstPosition: rows[0].Position, LastPosition: rows[len(rows)-1].Position, Counts: counts}, err
}

func decodeImportReceiptPage(o ImportChunkOutcome, page ImportReceiptPageRef, raw []byte) ([]ImportRowOutcome, error) {
	if int64(len(raw)) != page.Object.Bytes || nativeDigest(raw) != page.Object.SHA256 || len(raw) > int(MaxImmutableEffectObjectBytes) {
		return nil, errImportReceiptPage
	}
	var packed nativeImportReceiptPage
	if err := json.Unmarshal(raw, &packed); err != nil || packed.Version != importReceiptVersion || page.Version != packed.Version || packed.OperationID != o.Key.ID() || !packed.AccountedAt.Equal(o.AccountedAt) {
		return nil, errImportReceiptPage
	}
	rows, err := unpackNativeReceiptRows(ImportChunkOutcome{AccountedAt: o.AccountedAt, Delta: page.Counts}, packed.Rows)
	if err != nil || len(rows) == 0 || rows[0].Position != page.FirstPosition || rows[len(rows)-1].Position != page.LastPosition {
		return nil, errImportReceiptPage
	}
	counts, err := importReceiptRowCounts(o.AccountedAt, rows)
	if err != nil || counts != page.Counts {
		return nil, errImportReceiptPage
	}
	return rows, nil
}

// ReadImportReceiptPages verifies the summary, exact configured object scope,
// size, SHA-256, optional version pin, and decoded outcomes one page at a time.
// Publication normally needs only the summary. Readers needing original row
// receipts opt into this bounded-memory scan; a failed read never reclassifies.
func (s *DuckLakeStore) ReadImportReceiptPages(ctx context.Context, o ImportChunkOutcome, yield func([]ImportRowOutcome) error) error {
	if o.Key.PolicyVersion != 3 || s.Remote == nil {
		return errImportReceiptPage
	}
	if err := validateImportOutcome(o); err != nil {
		return err
	}
	for _, page := range o.ReceiptPages {
		if err := s.Remote.validateImportReceiptObject(o.Key.Scope, page.Object); err != nil {
			return err
		}
		raw, _, err := s.Remote.readHostedStreamObject(ctx, o.Key.Scope, importReceiptNamespace, page.Object)
		if err != nil {
			return err
		}
		rows, err := decodeImportReceiptPage(o, page, raw)
		if err != nil {
			return err
		}
		if yield != nil {
			if err := yield(rows); err != nil {
				return err
			}
		}
	}
	return nil
}

func receiptScratchPath(scratch *directImportScratch, ref ImmutableObjectRef) string {
	return filepath.Join(scratch.dir, "receipt-"+ref.SHA256+".json")
}

// Stage one reducer subrange on the same bounded private scratch as Parquet,
// under the attempt that will own both inventories. No PG payloads or PUTs
// occur while classifying source rows.
func stageImportReceiptPage(ctx context.Context, p *PreparedImportChunk, rows []ImportRowOutcome) error {
	if len(rows) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.catalog == nil || p.catalog.importScratch == nil || p.key.PolicyVersion != 3 || len(p.outcome.ReceiptPages) >= MaxNativeImportReceiptPages {
		return errImportReceiptPage
	}
	if p.upload.attempt == "" {
		p.upload.attempt = event.NewID()
	}
	raw, page, err := encodeImportReceiptPage(p.outcome, rows)
	if err != nil {
		return err
	}
	prior := p.outcome.Previous.LineNumber
	if n := len(p.outcome.ReceiptPages); n > 0 {
		prior = p.outcome.ReceiptPages[n-1].LastPosition
	}
	if page.FirstPosition <= prior {
		return errImportReceiptPage
	}
	page.Object, _, err = p.store.Remote.describeHostedStreamObject(p.key.Scope, importReceiptNamespace, p.upload.attempt, raw)
	if err != nil {
		return err
	}
	scratch := p.catalog.importScratch
	size := int64(len(raw))
	for {
		before := scratch.bytes.Load()
		if size > scratch.limit-before {
			return ErrImportBatchCapacity
		}
		if scratch.bytes.CompareAndSwap(before, before+size) {
			break
		}
	}
	if err := os.WriteFile(receiptScratchPath(scratch, page.Object), raw, 0600); err != nil {
		scratch.bytes.Add(-size)
		return err
	}
	p.outcome.ReceiptPages = append(p.outcome.ReceiptPages, page)
	return nil
}

// The atomic claim normally removes every committed page's upload ledger
// row. Also check retained proof references before orphan collection so a
// stray ledger row can never authorize deletion of a committed receipt.
func (r *postgresNativeRegistry) importReceiptReferences(ctx context.Context, scope HostedProjectScope, keys []string) (map[string]bool, error) {
	result := make(map[string]bool)
	if len(keys) == 0 {
		return result, nil
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	rows, err := r.db.QueryContext(ctx, `SELECT DISTINCT page->'Object'->>'key'
FROM pc_native_hosted_proofs p
CROSS JOIN LATERAL jsonb_array_elements(coalesce(p.evidence_json::jsonb->'Import'->'ReceiptPages','[]'::jsonb)) page
WHERE p.source_id=$1 AND p.project_id=$2 AND p.stream_id=$3 AND p.proof_version=$4
AND page->'Object'->>'key'=ANY($5::text[])`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, nativePagedProofVersion, keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		result[key] = true
	}
	return result, rows.Err()
}

func importFinalizeDigest(key ImportChunkKey) string {
	empty := nativeDigest(nil)
	if key.PolicyVersion != 3 {
		return empty
	}
	digest := importer.NewWindowDigest()
	if err := digest.Add(key.Start, key.ExpectedEnd, empty); err != nil {
		return ""
	}
	return digest.Sum()
}
