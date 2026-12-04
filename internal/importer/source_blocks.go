package importer

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

const SourceBlockBytes int64 = 8 << 20
const MaxEncodedBlockBytes int64 = 9 << 20
const SourceFramingVersion = 1
const SourceCodec = "gzip-go1.26.11-best-speed-v1"
const MaxSourceBlocks int64 = 65536
const MaxSourceDecodedBytes int64 = 512 << 30

// ErrSourceIntegrity marks permanent descriptor, framing or content corruption.
// Provider reads, destination writes and cancellation preserve their own errors.
var ErrSourceIntegrity = errors.New("import source integrity failure")

func sourceIntegrity(reason string) error { return fmt.Errorf("%w: %s", ErrSourceIntegrity, reason) }

type SourceBlock struct {
	Ordinal       int64  `json:"ordinal"`
	Encoding      string `json:"encoding"`
	EncodedBytes  int64  `json:"encoded_bytes"`
	DecodedBytes  int64  `json:"decoded_bytes"`
	EncodedSHA256 string `json:"encoded_sha256"`
	DecodedSHA256 string `json:"decoded_sha256"`
}
type SourceFile struct {
	Path         string `json:"path"`
	Kind         string `json:"kind"`
	EncodedBytes int64  `json:"encoded_bytes"`
	DecodedBytes int64  `json:"decoded_bytes"`
	BlockCount   int64  `json:"block_count"`
	BlocksSHA256 string `json:"blocks_sha256"`
}
type SourceManifest struct {
	FramingVersion int          `json:"framing_version"`
	Codec          string       `json:"codec"`
	Format         string       `json:"format"`
	Files          []SourceFile `json:"files"`
}

func writeSourceUint(w io.Writer, n int64) error {
	if n < 0 {
		return errors.New("negative canonical integer")
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(n))
	written, err := w.Write(b[:])
	if err == nil && written != len(b) {
		return io.ErrShortWrite
	}
	return err
}
func writeSourceString(w io.Writer, s string) error {
	if !utf8.ValidString(s) {
		return errors.New("invalid canonical UTF-8")
	}
	if err := writeSourceUint(w, int64(len(s))); err != nil {
		return err
	}
	n, err := io.WriteString(w, s)
	if err == nil && n != len(s) {
		return io.ErrShortWrite
	}
	return err
}
func validSourceHash(s string) bool { return ValidSHA256(s) && s == strings.ToLower(s) }

func ValidateSourceBlock(b SourceBlock) error {
	if b.Ordinal < 0 || b.Ordinal >= MaxSourceBlocks || b.EncodedBytes <= 0 || b.EncodedBytes > MaxEncodedBlockBytes || b.DecodedBytes <= 0 || b.DecodedBytes > SourceBlockBytes || !validSourceHash(b.EncodedSHA256) || !validSourceHash(b.DecodedSHA256) {
		return sourceIntegrity("invalid source block descriptor")
	}
	switch b.Encoding {
	case "gzip":
	case "identity":
		if b.EncodedBytes != b.DecodedBytes || b.EncodedSHA256 != b.DecodedSHA256 {
			return sourceIntegrity("identity block descriptor differs")
		}
	default:
		return sourceIntegrity("invalid source block encoding")
	}
	return nil
}
func WriteBlockDescriptor(w io.Writer, b SourceBlock) error {
	if err := ValidateSourceBlock(b); err != nil {
		return err
	}
	if err := writeSourceUint(w, b.Ordinal); err != nil {
		return err
	}
	if err := writeSourceString(w, b.Encoding); err != nil {
		return err
	}
	if err := writeSourceUint(w, b.EncodedBytes); err != nil {
		return err
	}
	if err := writeSourceUint(w, b.DecodedBytes); err != nil {
		return err
	}
	if err := writeSourceString(w, b.EncodedSHA256); err != nil {
		return err
	}
	return writeSourceString(w, b.DecodedSHA256)
}
func WriteBlockManifest(w io.Writer, blocks []SourceBlock) error {
	if len(blocks) > int(MaxSourceBlocks) {
		return errors.New("too many source blocks")
	}
	if err := writeSourceString(w, "porcupine-import-blocks-v1"); err != nil {
		return err
	}
	if err := writeSourceUint(w, int64(len(blocks))); err != nil {
		return err
	}
	for i, b := range blocks {
		if b.Ordinal != int64(i) || i < len(blocks)-1 && b.DecodedBytes != SourceBlockBytes {
			return errors.New("source blocks are not contiguous full frames")
		}
		if err := WriteBlockDescriptor(w, b); err != nil {
			return err
		}
	}
	return nil
}
func SourceBlocksSHA256(blocks []SourceBlock) (string, error) {
	h := sha256.New()
	if err := WriteBlockManifest(h, blocks); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
func SourceManifestSHA256(m SourceManifest) (string, error) {
	h := sha256.New()
	if err := WriteSourceManifest(h, m); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// VerifySourceBlock verifies exactly one member and both representations without
// retaining a source frame. Expansion stops at the universal decoded limit.
func VerifySourceBlock(ctx context.Context, r io.Reader, b SourceBlock) error {
	return DecodeSourceBlock(ctx, r, b, io.Discard)
}

// DecodeSourceBlock streams decoded bytes, then verifies their integrity. Callers
// must not expose or accept the output until this function succeeds.
func DecodeSourceBlock(ctx context.Context, r io.Reader, b SourceBlock, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateSourceBlock(b); err != nil {
		return err
	}
	encodedHash, decodedHash := sha256.New(), sha256.New()
	input := &sourceReadTracker{r: sourceContextReader{ctx, r}}
	output := &sourceWriteTracker{w: dst}
	readFailure := func(reason string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if input.err != nil {
			return input.err
		}
		if output.err != nil {
			return output.err
		}
		return sourceIntegrity(reason)
	}
	limited := &io.LimitedReader{R: input, N: b.EncodedBytes + 1}
	encoded := bufio.NewReader(io.TeeReader(limited, encodedHash))
	var decoded io.Reader = encoded
	var gz *gzip.Reader
	if b.Encoding == "gzip" {
		var err error
		gz, err = gzip.NewReader(encoded)
		if err != nil {
			return readFailure("invalid source gzip header")
		}
		defer gz.Close()
		gz.Multistream(false)
		decoded = gz
	}
	n, err := io.Copy(io.MultiWriter(decodedHash, output), io.LimitReader(decoded, SourceBlockBytes+1))
	if err != nil {
		return readFailure("invalid source block stream")
	}
	if n > SourceBlockBytes {
		return sourceIntegrity("source block expansion exceeds limit")
	}
	if n != b.DecodedBytes {
		return sourceIntegrity("source decoded length mismatch")
	}
	if _, err = encoded.ReadByte(); err != io.EOF {
		if err != nil {
			return readFailure("invalid source block end")
		}
		return sourceIntegrity("source block has trailing bytes")
	}
	if got := b.EncodedBytes + 1 - limited.N; got != b.EncodedBytes {
		return sourceIntegrity("source encoded length mismatch")
	}
	if hex.EncodeToString(encodedHash.Sum(nil)) != b.EncodedSHA256 || hex.EncodeToString(decodedHash.Sum(nil)) != b.DecodedSHA256 {
		return sourceIntegrity("source block digest mismatch")
	}
	return ctx.Err()
}

type sourceContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r sourceContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// SourceRequestSHA256 binds a manifest to the authenticated source identifier.
func SourceRequestSHA256(sourceID string, m SourceManifest) (string, error) {
	h := sha256.New()
	if sourceID == "" {
		return "", errors.New("empty source ID")
	}
	if err := writeSourceString(h, sourceID); err != nil {
		return "", err
	}
	if err := WriteSourceManifest(h, m); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Track underlying I/O errors separately from errors synthesized by gzip. A
// clean provider EOF inside a member is corruption; a failed provider read is
// retryable by the owner and must not be relabeled as corrupt source bytes.
type sourceReadTracker struct {
	r   io.Reader
	err error
}

func (r *sourceReadTracker) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	return n, err
}

type sourceWriteTracker struct {
	w   io.Writer
	err error
}

func (w *sourceWriteTracker) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	if err == nil && n < len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		w.err = err
	}
	return n, err
}
