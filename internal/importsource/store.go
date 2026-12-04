// Package importsource stores immutable encoded import blocks. A successful
// write acknowledges source bytes only; registration and event acceptance belong
// to the caller. Even a failed write may leave an artifact owned by its scope.
package importsource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

const MaxEncodedBytes int64 = 9 << 20
const pageSize = 1000

var (
	ErrInvalid   = errors.New("invalid import source reference or configuration")
	ErrIntegrity = errors.New("import source integrity mismatch")
	ErrNotFound  = errors.New("import source not found")
	ErrConflict  = errors.New("import source immutable object conflict")
	ErrStorage   = errors.New("import source storage operation failed")
)

type Scope struct{ ProjectID, JobID, Generation string }
type Ref struct {
	Key, VersionID, SHA256 string
	Bytes                  int64
}
type Write struct {
	Scope            Scope
	IntentID, FileID string
	Ordinal          int64
	SHA256           string
	Bytes            int64
}
type Artifact struct {
	Ref      Ref
	UploadID string
}
type Page struct {
	Artifacts []Artifact
	Next      string
}
type Store interface {
	ID() string
	PutImmutable(context.Context, Write, io.Reader) (Ref, error)
	Open(context.Context, Scope, Ref) (io.ReadCloser, error)
	Inventory(context.Context, Scope, string) (Page, error)
	InventoryIntent(context.Context, Scope, string, string) (Page, error)
	Delete(context.Context, Scope, Artifact) error
}

// MatchesIntent lets cleanup retire one failed upload without touching registered
// blocks belonging to other intents in the same generation. It never accepts a
// key from a different scope or an unknown artifact layout.
func MatchesIntent(scope Scope, a Artifact, intentID string) bool {
	if intentID == "" {
		return false
	}
	if _, err := ownedKey(scope, a.Ref.Key, true); err != nil {
		return false
	}
	prefix, err := intentKey(scope, intentID)
	if err != nil {
		return false
	}
	return strings.HasPrefix(a.Ref.Key, prefix)
}

var digestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var blockPattern = regexp.MustCompile(`^b-[0-9a-f]{64}-[0-9]{20}-([0-9a-f]{64})-([0-9]+)$`)
var tempPattern = regexp.MustCompile(`^t-[0-9a-f]{32}$`)

func namespace(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func scopeKey(s Scope) (string, error) {
	for _, v := range []string{s.ProjectID, s.JobID, s.Generation} {
		if v == "" || len(v) > 1024 || strings.ContainsRune(v, 0) {
			return "", ErrInvalid
		}
	}
	return namespace(s.ProjectID, s.JobID, s.Generation) + "/", nil
}

func writeRef(w Write) (Ref, error) {
	prefix, err := intentKey(w.Scope, w.IntentID)
	if err != nil || w.FileID == "" || len(w.FileID) > 1024 || strings.ContainsRune(w.FileID, 0) || w.Ordinal < 0 || w.Bytes < 0 || w.Bytes > MaxEncodedBytes || !digestPattern.MatchString(w.SHA256) {
		return Ref{}, ErrInvalid
	}
	key := fmt.Sprintf("%sb-%s-%020d-%s-%d", prefix, namespace(w.FileID), w.Ordinal, w.SHA256, w.Bytes)
	return Ref{Key: key, SHA256: w.SHA256, Bytes: w.Bytes}, nil
}

func intentKey(scope Scope, intentID string) (string, error) {
	prefix, err := scopeKey(scope)
	if err != nil || intentID == "" || len(intentID) > 1024 || strings.ContainsRune(intentID, 0) {
		return "", ErrInvalid
	}
	return prefix + namespace(intentID) + "/", nil
}

// ownedKey accepts only our intent/object layout beneath this exact generation.
func ownedKey(scope Scope, key string, temporary bool) (Ref, error) {
	prefix, err := scopeKey(scope)
	if err != nil || !strings.HasPrefix(key, prefix) {
		return Ref{}, ErrInvalid
	}
	parts := strings.Split(strings.TrimPrefix(key, prefix), "/")
	if len(parts) != 2 || !digestPattern.MatchString(parts[0]) {
		return Ref{}, ErrInvalid
	}
	name := parts[1]
	m := blockPattern.FindStringSubmatch(name)
	if m == nil {
		if temporary && tempPattern.MatchString(name) {
			return Ref{Key: key}, nil
		}
		return Ref{}, ErrInvalid
	}
	n, err := strconv.ParseInt(m[2], 10, 64)
	if err != nil || n < 0 || n > MaxEncodedBytes || strconv.FormatInt(n, 10) != m[2] {
		return Ref{}, ErrInvalid
	}
	return Ref{Key: key, SHA256: m[1], Bytes: n}, nil
}

func validateRef(scope Scope, ref Ref) error {
	want, err := ownedKey(scope, ref.Key, false)
	if err != nil || want.SHA256 != ref.SHA256 || want.Bytes != ref.Bytes {
		return ErrInvalid
	}
	return nil
}

type verifiedReader struct {
	mu  sync.Mutex
	ctx context.Context
	r   io.Reader
	h   hash.Hash
	n   int64
}

func newVerifiedReader(ctx context.Context, r io.Reader, expectedBytes int64) *verifiedReader {
	return &verifiedReader{ctx: ctx, r: io.LimitReader(r, min(expectedBytes, MaxEncodedBytes)+1), h: sha256.New()}
}
func (r *verifiedReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.r.Read(p)
	r.n += int64(n)
	_, _ = r.h.Write(p[:n])
	return n, err
}
func (r *verifiedReader) finish(ref Ref) error {
	if _, err := io.Copy(io.Discard, r); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.n != ref.Bytes || hex.EncodeToString(r.h.Sum(nil)) != ref.SHA256 {
		return ErrIntegrity
	}
	return nil
}
func storageError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrStorage, err)
	}
	return ErrStorage
}
