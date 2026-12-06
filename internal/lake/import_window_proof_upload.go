package lake

import (
	"context"
	"errors"
	"os"
	"slices"
	"time"

	"github.com/olup/porcupine/internal/event"
	"golang.org/x/sync/errgroup"
)

// Register the complete inventory before issuing any PUT. Receipt pages
// retain exact S3 pins, unlike the catalog's Parquet files. Successful GET
// verification and the exact ledger claim precede the single native proof.
func (s *DuckLakeStore) prepareImportWindowUpload(ctx context.Context, p *PreparedImportChunk) error {
	scope := p.key.Scope
	if err := validateImportOutcome(p.outcome); err != nil {
		return err
	}
	r, err := s.preparedImportRegistry(scope)
	if err != nil {
		return err
	}
	files := importUploadFiles(p.files, p.deletes)
	keys, err := s.preparedImportKeys(scope, files, nil)
	if err != nil {
		return err
	}
	attempt := p.upload
	if attempt.attempt == "" {
		attempt.attempt = event.NewID()
	}
	attempt.keys = slices.Clone(keys)
	attempt.lifetime = preparedImportWindowLifetime
	if len(files) > maxImportWindowFiles || len(p.outcome.ReceiptPages) > MaxNativeImportReceiptPages {
		return ErrImportBatchCapacity
	}
	seen := make(map[string]bool, len(keys)+len(p.outcome.ReceiptPages))
	for _, key := range keys {
		seen[key] = true
	}
	for _, page := range p.outcome.ReceiptPages {
		owner, valid := importReceiptAttempt(scope, page.Object)
		if seen[page.Object.Key] || !valid || owner != attempt.attempt || s.Remote.validateImportReceiptObject(scope, page.Object) != nil {
			return errImportReceiptPage
		}
		attempt.keys = append(attempt.keys, page.Object.Key)
		seen[page.Object.Key] = true
	}
	p.upload = attempt

	ctx, cancel := context.WithTimeout(ctx, attempt.lifetime-time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	putCtx, cancelPUT := context.WithDeadline(ctx, deadline.Add(-min(time.Second, max(0, time.Until(deadline))/2)))
	defer cancelPUT()
	if err := r.registerPreparedImportUpload(putCtx, scope, p.tenant, p.high, attempt); err != nil {
		// No object request began. An ambiguous registration can be settled
		// as pending, or left for the ordinary ledger reconciler.
		_, _ = r.settlePreparedImportUpload(ctx, scope, attempt, nil, attempt.keys)
		return err
	}

	upload := &directGroupUpload{catalog: p.catalog, files: files, putSlots: s.importPUTSlots,
		putCtx: putCtx, intent: directUploadIntent{Keys: keys}, results: make([]directGroupPUTResult, len(files))}
	group, groupCtx := errgroup.WithContext(putCtx)
	group.SetLimit(3)
	group.Go(func() error {
		upload.putCtx = groupCtx
		s.runDirectGroupPUTs([]*directGroupUpload{upload})
		upload.recordPUTs(&DirectLiveCycleStats{})
		return upload.err
	})
	results := make([]directGroupPUTResult, len(p.outcome.ReceiptPages))
	for i := range p.outcome.ReceiptPages {
		group.Go(func() error {
			results[i] = s.uploadImportReceiptPage(groupCtx, p, i)
			return results[i].err
		})
	}
	err = group.Wait()
	uploaded, pending := upload.intent.Uploaded, upload.intent.Pending
	for i, result := range results {
		key := p.outcome.ReceiptPages[i].Object.Key
		if result.err == nil {
			uploaded = append(uploaded, key)
		} else if result.attempts == 0 {
			pending = append(pending, key)
		}
	}
	n, settleErr := r.settlePreparedImportUpload(ctx, scope, attempt, uploaded, pending)
	if err != nil {
		return err
	}
	if settleErr != nil {
		return settleErr
	}
	if n != len(attempt.keys) {
		return ErrImportPreparationStale
	}
	return nil
}

func (s *DuckLakeStore) uploadImportReceiptPage(ctx context.Context, p *PreparedImportChunk, index int) directGroupPUTResult {
	page := &p.outcome.ReceiptPages[index]
	scope := p.key.Scope
	raw, err := os.ReadFile(receiptScratchPath(p.catalog.importScratch, page.Object))
	if err != nil {
		return directGroupPUTResult{err: err}
	}
	if int64(len(raw)) != page.Object.Bytes || nativeDigest(raw) != page.Object.SHA256 {
		return directGroupPUTResult{err: errImportReceiptPage}
	}
	select {
	case s.importPUTSlots <- struct{}{}:
	case <-ctx.Done():
		return directGroupPUTResult{err: ctx.Err()}
	}
	defer func() { <-s.importPUTSlots }()
	select {
	case s.directPUTSlots <- struct{}{}:
	case <-ctx.Done():
		return directGroupPUTResult{err: ctx.Err()}
	}
	defer func() { <-s.directPUTSlots }()
	ref, err := s.Remote.putHostedStreamObject(ctx, scope, importReceiptNamespace, p.upload.attempt, raw)
	if err != nil {
		return directGroupPUTResult{attempts: 1, err: err}
	}
	if ref.Key != page.Object.Key || ref.SHA256 != page.Object.SHA256 || ref.Bytes != page.Object.Bytes {
		return directGroupPUTResult{attempts: 1, err: errImportReceiptPage}
	}
	verified, _, err := s.Remote.readHostedStreamObject(ctx, scope, importReceiptNamespace, ref)
	if err != nil {
		return directGroupPUTResult{attempts: 1, err: err}
	}
	page.Object = ref
	if _, err := decodeImportReceiptPage(p.outcome, *page, verified); err != nil {
		return directGroupPUTResult{attempts: 1, err: errors.Join(errImportReceiptPage, err)}
	}
	return directGroupPUTResult{attempts: 1}
}
