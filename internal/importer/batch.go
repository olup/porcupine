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
	"strings"
)

// ErrBatchCapacity identifies a source row that cannot fit the frozen policy.
var ErrBatchCapacity = errors.New("single source row exceeds batch policy")

type BatchPolicy struct {
	Version                                  int
	MaxDecodedBytes                          int64
	MaxRows, MaxIdentityRows, MaxIdentityIDs int
	MaxRetainedBytes                         int64
	WindowRows                               int   `json:",omitempty"`
	WindowDecodedBytes                       int64 `json:",omitempty"`
	WindowScratchBytes                       int64 `json:",omitempty"`
	WindowRanges                             int   `json:",omitempty"`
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

// HostedBatchPolicy defines the legacy v2 direct preparation envelope.
// A v2 worker can fall back to a v1-sized prefix on unsupported native layouts.
func HostedBatchPolicy() BatchPolicy {
	return BatchPolicy{Version: 2, MaxDecodedBytes: 64 << 20, MaxRows: 100000, MaxIdentityRows: 4096, MaxIdentityIDs: 8192, MaxRetainedBytes: 384 << 20}
}

func ValidateBatchPolicy(p BatchPolicy) error {
	var upper BatchPolicy
	switch p.Version {
	case 1:
		upper = DefaultBatchPolicy()
		upper.MaxDecodedBytes = 32 << 20
	case 2, 3:
		upper = HostedBatchPolicy()
	default:
		return errors.New("invalid import batch policy")
	}
	if p.Version == 3 {
		if p.WindowRows < MinWindowRows || p.WindowRows > MaxWindowRows ||
			p.WindowDecodedBytes <= 0 || p.WindowDecodedBytes > MaxWindowDecodedBytes ||
			p.WindowScratchBytes <= 0 || p.WindowScratchBytes > MaxWindowScratchBytes ||
			p.WindowRanges <= 0 || p.WindowRanges > MaxWindowRanges {
			return errors.New("invalid import window policy")
		}
	} else if p.WindowRows != 0 || p.WindowDecodedBytes != 0 || p.WindowScratchBytes != 0 || p.WindowRanges != 0 {
		return errors.New("invalid import batch policy")
	}
	if p.MaxDecodedBytes <= 0 || p.MaxDecodedBytes > upper.MaxDecodedBytes || p.MaxRows <= 0 || p.MaxRows > upper.MaxRows || p.MaxIdentityRows <= 0 || p.MaxIdentityRows > upper.MaxIdentityRows || p.MaxIdentityIDs < 2 || p.MaxIdentityIDs > upper.MaxIdentityIDs || p.MaxRetainedBytes <= 0 || p.MaxRetainedBytes > upper.MaxRetainedBytes {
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

// Compact native proof row records reserve space for per-row framing and a UUID.
// The raw budget leaves room for base64 expansion and the proof envelope.
const MaxNativeImportProofRowBudget = 5 << 20

func NativeImportProofRowBudget(value string) int {
	for _, prefix := range []string{"porcupine-ingest-v1:", PostHogPersonUUIDPrefix} {
		if digest, ok := strings.CutPrefix(value, prefix); ok && len(digest) == 128 {
			valid := true
			for _, c := range digest {
				if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
					valid = false
					break
				}
			}
			if valid {
				return 22 + 64
			}
		}
	}
	if len(value) == 36 {
		canonical := true
		for i, c := range value {
			if i == 8 || i == 13 || i == 18 || i == 23 {
				canonical = canonical && c == '-'
			} else {
				canonical = canonical && (c >= '0' && c <= '9' || c >= 'a' && c <= 'f')
			}
		}
		if canonical {
			return 22 + 16
		}
	}
	return 22 + len(value)
}

// Native preparation holds the source row and detached canonical/projection
// copies. Budget the string and object sizes directly rather than serializing
// each row again. The fixed allowance covers destination metadata and overhead.
func hostedBatchRowRetainedBytes(row Row, source string) int64 {
	e, p := row.Event, row.Person
	n := 1536 + 4*int64(len(e.UUID)+len(e.Event)+len(e.DistinctID)+len(e.Properties)+len(e.Context)+len(e.Timestamp)+len(e.EventType)+len(p.InternalID)+len(p.IdentifiedID)+len(p.Properties))
	for _, id := range p.DistinctIDs {
		n += 32 + 4*int64(len(id))
	}
	if m := row.Ingestion; m != nil {
		// Includes both the input metadata and its canonical event copy.
		n += 128 + 4*int64(len(m.MessageID)+len(m.EventType)+len(m.Context)+len(m.Protocol))
		n += 4 * int64(147+len(m.MessageID)+len(m.EventType)+len(m.Context)+len(source))
	} else if source != "posthog" {
		// Source-derived message ID, UUID, and PostHog context.
		n += 4 * int64(147+len(e.UUID)+len(e.Properties)+len(source))
	}
	return n
}

// BuildBatch reads a bounded logical range. A reader may see bounded lookahead;
// only ConsumedBytes and its digest form the next durable cursor. Reopen at that
// cursor after a budget boundary. Tail is private parser state, never a row.
func BuildBatch(ctx context.Context, r io.Reader, file ChunkState, remaining int64, policy BatchPolicy) (Batch, error) {
	return BuildBatchForSource(ctx, r, file, remaining, policy, "")
}

// BuildBatchForSource also budgets the stored UUID after source namespacing.
// The empty source means no known binding and conservatively reserves digest space.
func BuildBatchForSource(ctx context.Context, r io.Reader, file ChunkState, remaining int64, policy BatchPolicy, source string) (Batch, error) {
	return buildBatchForSource(ctx, r, file, remaining, policy, source, 0, nil)
}

// ErrSourceAheadCapacity aborts speculative parsing without establishing a new
// range boundary. Callers must reread the original policy from the durable cut.
var ErrSourceAheadCapacity = errors.New("speculative source range exceeds memory budget")

// BuildBatchForSourceAhead uses the same frozen range rules with an additional
// abort-only estimate of retained parser output (not native projection copies).
// A successful result is identical to BuildBatchForSource; an aborted result
// must not be used or published.
func BuildBatchForSourceAhead(ctx context.Context, r io.Reader, file ChunkState, remaining int64, policy BatchPolicy, source string, maxRetainedBytes int64) (Batch, error) {
	if maxRetainedBytes <= 0 {
		return Batch{}, ErrSourceAheadCapacity
	}
	batch, err := buildBatchForSource(ctx, r, file, remaining, policy, source, maxRetainedBytes, nil)
	if err != nil {
		return Batch{}, err
	}
	return batch, nil
}

// Allow for slice growth, row/metadata/container overhead and detached data.
// The current raw row, tail, parser buffer and decoded source blocks are
// independently bounded; native projection is excluded from this estimate.
func sourceAheadRowBytes(row Row) int64 {
	e, p := row.Event, row.Person
	n := 768 + 2*int64(len(e.ProjectID)+len(e.UUID)+len(e.Event)+len(e.DistinctID)+cap(e.Properties)+cap(e.Context)+len(e.Timestamp)+len(e.ReceivedAt)+len(e.SourceID)+len(e.MessageID)+len(e.EventType)+len(e.IdentitySnapshot)+len(p.InternalID)+len(p.IdentifiedID)+cap(p.Properties))
	for _, id := range p.DistinctIDs {
		n += 32 + 2*int64(len(id))
	}
	if m := row.Ingestion; m != nil {
		n += 128 + 2*int64(len(m.MessageID)+len(m.EventType)+cap(m.Context)+len(m.Protocol))
	}
	return n
}

func buildBatchForSource(ctx context.Context, r io.Reader, file ChunkState, remaining int64, policy BatchPolicy, source string, maxAheadBytes int64, consume func(int)) (Batch, error) {
	work := Batch{Chunk: Chunk{State: file}}
	work.State.Tail = append([]byte(nil), file.Tail...)
	if err := ValidateBatchPolicy(policy); err != nil {
		return work, err
	}
	if policy.Version == 3 {
		return work, errors.New("import window requires a range parser")
	}
	if remaining < 0 || len(file.Tail) > MaxRowBytes || file.Discarding && len(file.Tail) != 0 {
		return work, errors.New("invalid import parser cursor")
	}
	limit := min(remaining, policy.MaxDecodedBytes)
	reader := bufio.NewReaderSize(io.LimitReader(sourceContextReader{ctx, r}, limit), 32<<10)
	hash := sha256.New()
	var retained, aheadBytes int64
	identityRows := 0
	proofBytes := 0
	months := map[string]bool{}
	ids := map[string]bool{}
	pending := make([]byte, 0, 4096)
	commit := func() {
		hash.Write(pending)
		work.ConsumedBytes += int64(len(pending))
		if consume != nil {
			consume(len(pending))
		}
		pending = pending[:0]
	}
	finish := func() Batch { work.InputSHA256 = hex.EncodeToString(hash.Sum(nil)); return work }
	sample := func(reason string) {
		pos := work.State.LineNumber + 1
		work.State.Counts.Rows++
		work.State.Counts.Invalid++
		work.Failures = append(work.Failures, RowFailure{Position: pos, Reason: reason})
		proofBytes += NativeImportProofRowBudget("")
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
		proofCost := NativeImportProofRowBudget("")
		month := ""
		if err == nil {
			if policy.Version == 2 {
				cost += hostedBatchRowRetainedBytes(row, source)
				proofCost = NativeImportProofRowBudget(row.Event.UUID)
				if row.Ingestion != nil || source != "" && source != "posthog" {
					proofCost = 22 + 64
				} else if source == "" {
					proofCost = max(proofCost, 22+64)
				}
				if row.Kind == "events" && len(row.Event.Timestamp) >= 7 {
					month = row.Event.Timestamp[:7]
				}
			} else {
				cost += BatchRowRetainedBytes(row)
			}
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
		if policy.Version == 2 && (proofBytes+proofCost > MaxNativeImportProofRowBudget || month != "" && !months[month] && len(months) >= 64) {
			exceeded = true
		}
		if exceeded {
			if work.State.Counts.Rows == file.Counts.Rows {
				return false, ErrBatchCapacity
			}
			return false, nil
		}
		if maxAheadBytes > 0 {
			cost := int64(128)
			if err == nil {
				cost = sourceAheadRowBytes(row)
			}
			aheadBytes += cost
			if aheadBytes > maxAheadBytes {
				return false, ErrSourceAheadCapacity
			}
		}
		retained += cost
		if err != nil {
			sample("invalid_row")
			return true, nil
		}
		proofBytes += proofCost
		if month != "" {
			months[month] = true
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
				if policy.Version == 2 && proofBytes+NativeImportProofRowBudget("") > MaxNativeImportProofRowBudget {
					work.State.Tail = startTail
					work.State.LineNumber = startLine
					return finish(), nil
				}
				if maxAheadBytes > 0 {
					aheadBytes += 128
					if aheadBytes > maxAheadBytes {
						return finish(), ErrSourceAheadCapacity
					}
				}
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
