package importer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
)

// ErrBatchCapacity identifies a source row that cannot fit the frozen policy.
var ErrBatchCapacity = errors.New("single source row exceeds batch policy")

type BatchPolicy struct {
	Version                                  int
	MaxDecodedBytes                          int64
	MaxRows, MaxIdentityRows, MaxIdentityIDs int
	MaxRetainedBytes                         int64
}
type Batch struct {
	Chunk
	ConsumedBytes int64
	InputSHA256   string
	Final         bool
}

func DefaultBatchPolicy() BatchPolicy {
	return BatchPolicy{Version: 1, MaxDecodedBytes: 16 << 20, MaxRows: 8192, MaxIdentityRows: 1024, MaxIdentityIDs: 2048, MaxRetainedBytes: 128 << 20}
}
func ValidateBatchPolicy(p BatchPolicy) error {
	if p.Version != 1 || p.MaxDecodedBytes <= 0 || p.MaxDecodedBytes > 32<<20 || p.MaxRows <= 0 || p.MaxRows > 8192 || p.MaxIdentityRows <= 0 || p.MaxIdentityRows > 1024 || p.MaxIdentityIDs < 2 || p.MaxIdentityIDs > 2048 || p.MaxRetainedBytes <= 0 || p.MaxRetainedBytes > 128<<20 {
		return errors.New("invalid import batch policy")
	}
	return nil
}

// BatchRowRetainedBytes accounts a source-derived representation, independently
// of mutable native identity state. The allowance covers container overhead;
// JSON size includes all strings, properties, ingestion metadata and person IDs.
func BatchRowRetainedBytes(row Row) int64 {
	b, err := json.Marshal(row)
	if err != nil {
		return 128<<20 + 1
	}
	return int64(len(b))*2 + 1024
}

// BuildBatch reads a bounded logical range. A reader may see bounded lookahead;
// only ConsumedBytes and its digest form the next durable cursor. Reopen at that
// cursor after a budget boundary. Tail is private parser state, never a row.
func BuildBatch(ctx context.Context, r io.Reader, file ChunkState, remaining int64, policy BatchPolicy) (Batch, error) {
	work := Batch{Chunk: Chunk{State: file}}
	work.State.Tail = append([]byte(nil), file.Tail...)
	if err := ValidateBatchPolicy(policy); err != nil {
		return work, err
	}
	if remaining < 0 || len(file.Tail) > MaxRowBytes || file.Discarding && len(file.Tail) != 0 {
		return work, errors.New("invalid import parser cursor")
	}
	limit := min(remaining, policy.MaxDecodedBytes)
	reader := bufio.NewReaderSize(io.LimitReader(sourceContextReader{ctx, r}, limit), 32<<10)
	hash := sha256.New()
	var retained int64
	identityRows := 0
	ids := map[string]bool{}
	pending := make([]byte, 0, 4096)
	commit := func() { hash.Write(pending); work.ConsumedBytes += int64(len(pending)); pending = pending[:0] }
	finish := func() Batch { work.InputSHA256 = hex.EncodeToString(hash.Sum(nil)); return work }
	sample := func(reason string) {
		pos := work.State.LineNumber + 1
		work.State.Counts.Rows++
		work.State.Counts.Invalid++
		work.Failures = append(work.Failures, RowFailure{Position: pos, Reason: reason})
		if len(work.Samples) < MaxSamples {
			work.Samples = append(work.Samples, ImportRowSample{FileID: file.FileID, RowNumber: pos, Reason: reason})
		}
	}
	// A row's raw input and parser output count together. A row that cannot fit
	// even an empty policy fails explicitly instead of causing an endless retry.
	classify := func(raw []byte) (bool, error) {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			return true, nil
		}
		row, err := ParseRow(trimmed, file.Kind, file.Format)
		cost := int64(len(raw)) + 256
		target, anonymous := "", ""
		if err == nil {
			cost += BatchRowRetainedBytes(row)
			target, anonymous = HistoricalStateIDs(row)
		}
		extraIDs := 0
		if target != "" && !ids[target] {
			extraIDs++
		}
		if anonymous != "" && anonymous != target && !ids[anonymous] {
			extraIDs++
		}
		needsIdentity := target != "" || anonymous != ""
		exceeded := work.State.Counts.Rows-file.Counts.Rows >= int64(policy.MaxRows) || retained+cost > policy.MaxRetainedBytes || needsIdentity && identityRows >= policy.MaxIdentityRows || len(ids)+extraIDs > policy.MaxIdentityIDs
		if exceeded {
			if work.State.Counts.Rows == file.Counts.Rows {
				return false, ErrBatchCapacity
			}
			return false, nil
		}
		retained += cost
		if err != nil {
			sample("invalid_row")
			return true, nil
		}
		work.State.Counts.Rows++
		work.Rows = append(work.Rows, row)
		work.Positions = append(work.Positions, work.State.LineNumber+1)
		if needsIdentity {
			identityRows++
		}
		if target != "" {
			ids[target] = true
		}
		if anonymous != "" {
			ids[anonymous] = true
		}
		return true, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return finish(), err
		}
		if !work.State.Discarding && len(pending) == 0 && work.State.Counts.Rows-file.Counts.Rows >= int64(policy.MaxRows) {
			work.Final = work.ConsumedBytes == remaining && len(work.State.Tail) == 0
			return finish(), nil
		}
		startTail := append([]byte(nil), work.State.Tail...)
		startLine := work.State.LineNumber
		for {
			fragment, readErr := reader.ReadSlice('\n')
			if readErr != nil && readErr != bufio.ErrBufferFull && readErr != io.EOF {
				return finish(), readErr
			}
			pending = append(pending, fragment...)
			newline := len(fragment) > 0 && fragment[len(fragment)-1] == '\n'
			segment := fragment
			if newline {
				segment = segment[:len(segment)-1]
			}
			physicalEnd := work.ConsumedBytes+int64(len(pending)) == limit
			eof := physicalEnd && limit == remaining
			if readErr == io.EOF && !physicalEnd {
				return finish(), io.ErrUnexpectedEOF
			}
			if work.State.Discarding {
				commit()
				if newline {
					work.State.Discarding = false
					work.State.LineNumber++
				}
				if physicalEnd {
					work.Final = eof
					if eof {
						work.State.Discarding = false
					}
					return finish(), nil
				}
				if newline {
					break
				}
				continue
			}
			if len(work.State.Tail)+len(segment) > MaxRowBytes {
				sample("row_too_large")
				work.State.Tail = nil
				work.State.Discarding = !newline
				commit()
				if newline {
					work.State.LineNumber++
				}
				if physicalEnd {
					work.Final = eof
					if eof {
						work.State.Discarding = false
					}
					return finish(), nil
				}
				if newline {
					break
				}
				continue
			}
			work.State.Tail = append(work.State.Tail, segment...)
			if retained+int64(len(work.State.Tail))+256 > policy.MaxRetainedBytes {
				if work.State.Counts.Rows == file.Counts.Rows {
					return finish(), ErrBatchCapacity
				}
				work.State.Tail = startTail
				work.State.LineNumber = startLine
				return finish(), nil
			}
			if newline || eof {
				accepted, err := classify(work.State.Tail)
				if err != nil {
					return finish(), err
				}
				if !accepted {
					work.State.Tail = startTail
					work.State.LineNumber = startLine
					return finish(), nil
				}
				commit()
				work.State.Tail = nil
				if newline {
					work.State.LineNumber++
				}
				if eof {
					work.Final = true
					return finish(), nil
				}
				break
			}
			if physicalEnd {
				commit()
				return finish(), nil
			}
		}
	}
}
