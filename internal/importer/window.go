package importer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"io"
)

const (
	MinWindowRows         = 1_000_000
	MaxWindowRows         = 5_000_000
	MaxWindowDecodedBytes = 4 << 30
	MaxWindowScratchBytes = 4 << 30
	MaxWindowRanges       = 128
)

// HostedWindowPolicy freezes the v2 parser bounds and independent window bounds.
func HostedWindowPolicy(rows int) BatchPolicy {
	if rows == 0 {
		rows = MinWindowRows
	}
	p := HostedBatchPolicy()
	p.Version = 3
	p.WindowRows = rows
	p.WindowDecodedBytes = MaxWindowDecodedBytes
	p.WindowScratchBytes = MaxWindowScratchBytes
	p.WindowRanges = MaxWindowRanges
	return p
}

// WindowDigest binds the ordered, exact byte-range digests with an unambiguous,
// versioned encoding. Consecutive ranges use absolute decoded byte offsets.
type WindowDigest struct{ h hash.Hash }

func NewWindowDigest() *WindowDigest {
	h := sha256.New()
	h.Write([]byte("porcupine-import-window-v3\x00"))
	return &WindowDigest{h: h}
}

func (d *WindowDigest) Add(start, end int64, digest string) error {
	raw, err := hex.DecodeString(digest)
	if err != nil || len(raw) != sha256.Size || start < 0 || end < start || hex.EncodeToString(raw) != digest {
		return errors.New("invalid import window digest range")
	}
	var bounds [16]byte
	binary.BigEndian.PutUint64(bounds[:8], uint64(start))
	binary.BigEndian.PutUint64(bounds[8:], uint64(end))
	d.h.Write(bounds[:])
	d.h.Write(raw)
	return nil
}

func (d *WindowDigest) Sum() string { return hex.EncodeToString(d.h.Sum(nil)) }

// WindowReader retains only the uncommitted parser bytes, including lookahead.
// The same verified source reader is reused for every subrange; at each cut,
// bytes read ahead of ConsumedBytes are replayed without another object GET.
type WindowReader struct {
	source      io.Reader
	ahead       []byte
	begin, read int
}

func NewWindowReader(source io.Reader) *WindowReader {
	return &WindowReader{source: source}
}

func (r *WindowReader) Read(p []byte) (int, error) {
	if r.read < len(r.ahead) {
		n := copy(p, r.ahead[r.read:])
		r.read += n
		return n, nil
	}
	if r.begin > 0 {
		r.ahead = r.ahead[:copy(r.ahead, r.ahead[r.begin:])]
		r.read -= r.begin
		r.begin = 0
	}
	n, err := r.source.Read(p)
	r.ahead = append(r.ahead, p[:n]...)
	r.read += n
	return n, err
}

func (r *WindowReader) consume(n int) {
	r.begin += n
	if r.begin == len(r.ahead) {
		r.ahead = r.ahead[:0]
		r.begin, r.read = 0, 0
	}
}

// BuildRange applies the v2 parser algorithm to a bounded contiguous prefix,
// clipped by the remaining frozen window row and byte limits. A failed range
// must abort the attempt; no state or source cursor has been published.
func (r *WindowReader) BuildRange(ctx context.Context, state ChunkState, remaining int64, policy BatchPolicy, source string, rowsLeft int, bytesLeft int64) (Batch, error) {
	if policy.Version != 3 || ValidateBatchPolicy(policy) != nil || rowsLeft <= 0 || bytesLeft <= 0 {
		return Batch{}, errors.New("invalid import window range")
	}
	p := policy
	p.Version = 2
	p.WindowRows, p.WindowDecodedBytes, p.WindowScratchBytes, p.WindowRanges = 0, 0, 0, 0
	p.MaxRows = min(p.MaxRows, rowsLeft)
	p.MaxDecodedBytes = min(p.MaxDecodedBytes, bytesLeft)
	r.read = r.begin
	return buildBatchForSource(ctx, r, state, remaining, p, source, 0, r.consume)
}
