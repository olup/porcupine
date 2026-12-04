package importsource

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func testWrite(data []byte) Write {
	h := sha256.Sum256(data)
	return Write{Scope: Scope{ProjectID: "project-a", JobID: "job", Generation: "generation"}, IntentID: "intent", FileID: "file", SHA256: hex.EncodeToString(h[:]), Bytes: int64(len(data))}
}
func localStore(t *testing.T) *Local {
	t.Helper()
	s, err := NewLocal(filepath.Join(t.TempDir(), "sources"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}
func readRef(t *testing.T, s Store, scope Scope, ref Ref) []byte {
	t.Helper()
	r, err := s.Open(context.Background(), scope, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func allArtifacts(t *testing.T, s Store, scope Scope) []Artifact {
	t.Helper()
	var all []Artifact
	after := ""
	for i := 0; i < 100; i++ {
		page, err := s.Inventory(context.Background(), scope, after)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, page.Artifacts...)
		if page.Next == "" {
			return all
		}
		if page.Next == after {
			t.Fatal("stalled inventory")
		}
		after = page.Next
	}
	t.Fatal("unbounded inventory")
	return nil
}

func TestLocalDurableRetryAndScope(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := localStore(t)
	data := []byte("synthetic import block\n")
	w := testWrite(data)
	ref, err := s.PutImmutable(ctx, w, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	const parallel = 8
	var wg sync.WaitGroup
	for range parallel {
		wg.Go(func() {
			again, err := s.PutImmutable(ctx, w, bytes.NewReader(data))
			if err != nil || again != ref {
				t.Errorf("retry: %v %v", again, err)
			}
		})
	}
	wg.Wait()
	if got := readRef(t, s, w.Scope, ref); !bytes.Equal(got, data) {
		t.Fatal("changed bytes")
	}
	if got := allArtifacts(t, s, w.Scope); len(got) != 1 || got[0].Ref != ref {
		t.Fatalf("retry artifacts: %+v", got)
	}
	other := w.Scope
	other.ProjectID = "project-b"
	if _, err = s.Open(ctx, other, ref); !errors.Is(err, ErrInvalid) {
		t.Fatalf("cross-project open: %v", err)
	}
	if err = s.Delete(ctx, other, Artifact{Ref: ref}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("cross-project delete: %v", err)
	}
	if got := allArtifacts(t, s, other); len(got) != 0 {
		t.Fatal("foreign inventory")
	}
	for range 2 {
		if err = s.Delete(ctx, w.Scope, Artifact{Ref: ref}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.Open(ctx, w.Scope, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted object: %v", err)
	}
}

func TestLocalIntegrityFailuresRemainOwned(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		body []byte
	}{{"truncated", []byte("abc")}, {"extra", []byte("abcdef")}, {"digest", []byte("abcdf")}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := localStore(t)
			w := testWrite([]byte("abcde"))
			_, err := s.PutImmutable(context.Background(), w, bytes.NewReader(tc.body))
			if !errors.Is(err, ErrIntegrity) {
				t.Fatalf("integrity: %v", err)
			}
			artifacts := allArtifacts(t, s, w.Scope)
			if len(artifacts) != 1 || !strings.HasPrefix(filepath.Base(artifacts[0].Ref.Key), "t-") {
				t.Fatalf("missing owned failed write: %+v", artifacts)
			}
			if err = s.Delete(context.Background(), w.Scope, artifacts[0]); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type endlessReader struct{ n int64 }

func (r *endlessReader) Read(b []byte) (int, error) {
	clear(b)
	r.n += int64(len(b))
	return len(b), nil
}
func TestLocalHardBodyCap(t *testing.T) {
	t.Parallel()
	s := localStore(t)
	r := &endlessReader{}
	w := testWrite([]byte("x"))
	if _, err := s.PutImmutable(context.Background(), w, r); !errors.Is(err, ErrIntegrity) {
		t.Fatal(err)
	}
	if r.n != w.Bytes+1 {
		t.Fatalf("read %d bytes", r.n)
	}
	assertLocalIntentBytes(t, s, w)
	w.Bytes = MaxEncodedBytes + 1
	r.n = 0
	if _, err := s.PutImmutable(context.Background(), w, r); !errors.Is(err, ErrInvalid) || r.n != 0 {
		t.Fatalf("oversize declaration read input: %v %d", err, r.n)
	}
}

func assertLocalIntentBytes(t *testing.T, s *Local, w Write) {
	t.Helper()
	page, err := s.InventoryIntent(context.Background(), w.Scope, w.IntentID, "")
	if err != nil {
		t.Fatal(err)
	}
	if page.Next != "" || len(page.Artifacts) > 1 {
		t.Fatalf("one reservation accumulated artifacts: %+v", page)
	}
	var total int64
	for _, a := range page.Artifacts {
		info, err := os.Stat(filepath.Join(s.root.Name(), a.Ref.Key))
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size()
	}
	if total > w.Bytes {
		t.Fatalf("physical source bytes %d exceed reservation %d", total, w.Bytes)
	}
}

func TestLocalDeclaredLengthBoundsPhysicalArtifacts(t *testing.T) {
	t.Parallel()
	s := localStore(t)
	w := testWrite([]byte("x"))
	body := bytes.NewReader(bytes.Repeat([]byte("x"), int(MaxEncodedBytes)))
	if _, err := s.PutImmutable(context.Background(), w, body); !errors.Is(err, ErrIntegrity) {
		t.Fatal(err)
	}
	if consumed := MaxEncodedBytes - int64(body.Len()); consumed != w.Bytes+1 {
		t.Fatalf("read %d bytes for declaration %d", consumed, w.Bytes)
	}
	assertLocalIntentBytes(t, s, w)
}

func TestLocalFailedRetriesReuseSingleReservation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	good := []byte("valid bytes")
	bad := []byte("wrong bytes")
	for _, published := range []bool{false, true} {
		t.Run(fmt.Sprintf("published=%t", published), func(t *testing.T) {
			t.Parallel()
			s := localStore(t)
			w := testWrite(good)
			if published {
				if _, err := s.PutImmutable(ctx, w, bytes.NewReader(good)); err != nil {
					t.Fatal(err)
				}
			}
			for range 3 {
				if _, err := s.PutImmutable(ctx, w, bytes.NewReader(bad)); !errors.Is(err, ErrIntegrity) {
					t.Fatal(err)
				}
				assertLocalIntentBytes(t, s, w)
			}
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					if _, err := s.PutImmutable(ctx, w, bytes.NewReader(bad)); !errors.Is(err, ErrIntegrity) {
						t.Errorf("concurrent failure: %v", err)
					}
				})
			}
			wg.Wait()
			assertLocalIntentBytes(t, s, w)
			// Reopen the store as after a process crash. A left-over staging file
			// must not block a valid retry or cause another physical payload copy.
			directory := s.root.Name()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := NewLocal(directory)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			ref, err := reopened.PutImmutable(ctx, w, bytes.NewReader(good))
			if err != nil {
				t.Fatal(err)
			}
			assertLocalIntentBytes(t, reopened, w)
			if got := readRef(t, reopened, w.Scope, ref); !bytes.Equal(got, good) {
				t.Fatal("valid retry changed bytes")
			}
		})
	}
}

func TestLocalPublicationSyncFailureAndRetry(t *testing.T) {
	t.Parallel()
	s := localStore(t)
	ctx := context.Background()
	data := []byte("crash after publication")
	w := testWrite(data)
	wantRef, _ := writeRef(w)
	dir, err := s.objectDirectory(w.Scope, wantRef.Key, true)
	if err != nil {
		t.Fatal(err)
	}
	_ = dir.Close()
	original := s.syncFile
	s.syncFile = func(f *os.File) error {
		if f.Name() == namespace(w.IntentID) {
			return errors.New("synthetic fsync failure")
		}
		return original(f)
	}
	if _, err = s.PutImmutable(ctx, w, bytes.NewReader(data)); !errors.Is(err, ErrStorage) {
		t.Fatal(err)
	}
	artifacts := allArtifacts(t, s, w.Scope)
	if len(artifacts) != 1 || artifacts[0].Ref.SHA256 != w.SHA256 {
		t.Fatalf("lost published object: %+v", artifacts)
	}
	s.syncFile = original
	ref, err := s.PutImmutable(ctx, w, bytes.NewReader(data))
	if err != nil || ref != artifacts[0].Ref {
		t.Fatalf("recover publication: %+v %v", ref, err)
	}
	if got := allArtifacts(t, s, w.Scope); len(got) != 1 {
		t.Fatalf("retry leaked bytes: %+v", got)
	}
}

func TestLocalFileSyncFailureLeavesTemporary(t *testing.T) {
	t.Parallel()
	s := localStore(t)
	w := testWrite([]byte("synthetic"))
	s.syncFile = func(f *os.File) error {
		if strings.HasPrefix(f.Name(), "t-") {
			return errors.New("synthetic fsync failure")
		}
		return f.Sync()
	}
	if _, err := s.PutImmutable(context.Background(), w, bytes.NewReader([]byte("synthetic"))); !errors.Is(err, ErrStorage) {
		t.Fatal(err)
	}
	a := allArtifacts(t, s, w.Scope)
	if len(a) != 1 || a[0].Ref.SHA256 != "" {
		t.Fatalf("unsafe publication: %+v", a)
	}
}

func TestLocalCancellationDuringSyncLeavesOnlyOwnedTemporary(t *testing.T) {
	t.Parallel()
	s := localStore(t)
	data := []byte("cancel before publication")
	w := testWrite(data)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.syncFile = func(f *os.File) error {
		err := f.Sync()
		if strings.HasPrefix(f.Name(), "t-") {
			cancel()
		}
		return err
	}
	if _, err := s.PutImmutable(ctx, w, bytes.NewReader(data)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	page, err := s.InventoryIntent(context.Background(), w.Scope, w.IntentID, "")
	if err != nil || len(page.Artifacts) != 1 || page.Artifacts[0].Ref.SHA256 != "" {
		t.Fatalf("cancelled write published: %+v %v", page, err)
	}
	assertLocalIntentBytes(t, s, w)
}

func TestLocalRejectsSymlinksAndTraversal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := localStore(t)
	w := testWrite([]byte("owned"))
	ref, _ := writeRef(w)
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("untouched"), 0600); err != nil {
		t.Fatal(err)
	}
	dir, err := s.objectDirectory(w.Scope, ref.Key, true)
	if err != nil {
		t.Fatal(err)
	}
	_ = dir.Close()
	if err = os.Symlink(outside, filepath.Join(s.root.Name(), ref.Key)); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Open(ctx, w.Scope, ref); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err = s.PutImmutable(ctx, w, bytes.NewReader([]byte("owned"))); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if err = s.Delete(ctx, w.Scope, Artifact{Ref: ref}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err = s.Inventory(ctx, w.Scope, ""); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	ref.Key = "../outside"
	if _, err = s.Open(ctx, w.Scope, ref); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	got, err := os.ReadFile(outside)
	if err != nil || string(got) != "untouched" {
		t.Fatal("outside file changed")
	}
	other := w.Scope
	other.JobID = "symlink-dir"
	prefix, _ := scopeKey(other)
	if err = os.Symlink(filepath.Dir(outside), filepath.Join(s.root.Name(), strings.TrimSuffix(prefix, "/"))); err != nil {
		t.Fatal(err)
	}
	w.Scope = other
	if _, err = s.PutImmutable(ctx, w, bytes.NewReader([]byte("owned"))); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "link")
	if err = os.Symlink(s.root.Name(), alias); err != nil {
		t.Fatal(err)
	}
	if _, err = NewLocal(alias); !errors.Is(err, ErrInvalid) {
		t.Fatalf("symlink root: %v", err)
	}
}

func TestLocalIdentitySurvivesMoveAndRejectsFuture(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	old := filepath.Join(parent, "old")
	s, err := NewLocal(old)
	if err != nil {
		t.Fatal(err)
	}
	id := s.ID()
	_ = s.Close()
	newPath := filepath.Join(parent, "restored")
	if err = os.Rename(old, newPath); err != nil {
		t.Fatal(err)
	}
	s, err = NewLocal(newPath)
	if err != nil {
		t.Fatal(err)
	}
	if s.ID() != id {
		t.Fatal("restore changed store identity")
	}
	_ = s.Close()
	if err = os.WriteFile(filepath.Join(newPath, ".store"), []byte(`{"version":2,"id":"`+strings.Repeat("a", 64)+`"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = NewLocal(newPath); !errors.Is(err, ErrInvalid) {
		t.Fatalf("accepted future marker: %v", err)
	}
}

func TestLocalInventoryPaginationAndTamperedObject(t *testing.T) {
	t.Parallel()
	s := localStore(t)
	w := testWrite([]byte("x"))
	wantRef, _ := writeRef(w)
	dir, err := s.objectDirectory(w.Scope, wantRef.Key, true)
	if err != nil {
		t.Fatal(err)
	}
	_ = dir.Close()
	for i := range pageSize + 3 {
		w.Ordinal = int64(i)
		ref, _ := writeRef(w)
		if err = os.WriteFile(filepath.Join(s.root.Name(), ref.Key), []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	all := allArtifacts(t, s, w.Scope)
	if len(all) != pageSize+3 {
		t.Fatal(len(all))
	}
	for i, a := range all {
		if i > 0 && all[i-1].Ref.Key >= a.Ref.Key {
			t.Fatal("unordered pagination")
		}
	}
	ref, _ := writeRef(w)
	if err = os.WriteFile(filepath.Join(s.root.Name(), ref.Key), []byte("y"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.PutImmutable(context.Background(), w, bytes.NewReader([]byte("x"))); !errors.Is(err, ErrConflict) {
		t.Fatalf("overwrote immutable corruption: %v", err)
	}
}

func TestLocalIntentInventoryDoesNotInspectOtherIntents(t *testing.T) {
	t.Parallel()
	s := localStore(t)
	ctx := context.Background()
	w := testWrite([]byte("one intent"))
	ref, err := s.PutImmutable(ctx, w, bytes.NewReader([]byte("one intent")))
	if err != nil {
		t.Fatal(err)
	}
	scopePrefix, _ := scopeKey(w.Scope)
	// An unrelated corrupt namespace must not turn a single-intent cleanup into
	// a global scan, or allow it to follow that unrelated symlink.
	if err = os.Symlink(t.TempDir(), filepath.Join(s.root.Name(), scopePrefix, namespace("other-intent"))); err != nil {
		t.Fatal(err)
	}
	page, err := s.InventoryIntent(ctx, w.Scope, w.IntentID, "")
	if err != nil || len(page.Artifacts) != 1 || page.Artifacts[0].Ref != ref {
		t.Fatalf("intent scan: %+v %v", page, err)
	}
	if _, err = s.InventoryIntent(ctx, w.Scope, "other-intent", ref.Key); !errors.Is(err, ErrInvalid) {
		t.Fatalf("foreign intent cursor: %v", err)
	}
	if _, err = s.InventoryIntent(ctx, w.Scope, "", ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty intent accepted: %v", err)
	}
	if _, err = s.Inventory(ctx, w.Scope, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("global scan ignored unsafe namespace: %v", err)
	}
}

func TestLocalCancelledAndInvalidReferences(t *testing.T) {
	t.Parallel()
	s := localStore(t)
	w := testWrite([]byte("x"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.PutImmutable(ctx, w, bytes.NewReader([]byte("x"))); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, scope := range []Scope{{}, {ProjectID: "a", JobID: "b"}, {ProjectID: "a", JobID: "b", Generation: strings.Repeat("g", 1025)}} {
		if _, err := s.Inventory(context.Background(), scope, ""); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid scope %+v: %v", scope, err)
		}
	}
	ref, _ := writeRef(w)
	ref.Bytes++
	if _, err := s.Open(context.Background(), w.Scope, ref); !errors.Is(err, ErrInvalid) {
		t.Fatal(fmt.Sprint(err))
	}
}
