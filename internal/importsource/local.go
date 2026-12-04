package importsource

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Local keeps payloads beneath a private directory. Close only after all users
// have stopped. Directory descriptors and O_NOFOLLOW prevent symlink races.
type Local struct {
	root *os.File
	id   string
	// Per-instance fault hook, also used to verify durable publication failures.
	syncFile func(*os.File) error
}

func NewLocal(directory string) (*Local, error) {
	if directory == "" {
		return nil, ErrInvalid
	}
	abs, err := filepath.Abs(directory)
	if err != nil {
		return nil, ErrInvalid
	}
	if err = os.MkdirAll(abs, 0700); err != nil {
		return nil, ErrStorage
	}
	f, err := openDirectory(unix.AT_FDCWD, abs)
	if err != nil {
		return nil, ErrInvalid
	}
	info, err := f.Stat()
	if err != nil || info.Mode().Perm()&0077 != 0 {
		_ = f.Close()
		return nil, ErrInvalid
	}
	// Persist a newly-created root entry before accepting any payload.
	parent, err := os.Open(filepath.Dir(abs))
	if err != nil {
		_ = f.Close()
		return nil, ErrStorage
	}
	err = parent.Sync()
	_ = parent.Close()
	if err != nil {
		_ = f.Close()
		return nil, ErrStorage
	}
	s := &Local{root: f, syncFile: func(f *os.File) error { return f.Sync() }}
	id, err := s.identity()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	s.id = "local:" + id
	return s, nil
}

type localIdentity struct {
	Version int    `json:"version"`
	ID      string `json:"id"`
}

// The marker travels with backups; moving a private source directory must not
// invalidate metadata's store identity. Unknown marker versions fail closed.
func (s *Local) identity() (string, error) {
	const marker = ".store"
	f, err := s.openFile(s.root, marker)
	if errors.Is(err, ErrNotFound) {
		var random [32]byte
		if _, err = rand.Read(random[:]); err != nil {
			return "", ErrStorage
		}
		id := hex.EncodeToString(random[:])
		temp := ".store-" + id
		fd, err := unix.Openat(int(s.root.Fd()), temp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
		if err != nil {
			return "", ErrStorage
		}
		staged := os.NewFile(uintptr(fd), temp)
		data, _ := json.Marshal(localIdentity{Version: 1, ID: id})
		_, err = staged.Write(data)
		if err == nil {
			err = staged.Sync()
		}
		closeErr := staged.Close()
		if err == nil {
			err = closeErr
		}
		if err != nil {
			return "", ErrStorage
		}
		err = renameNoReplace(int(s.root.Fd()), temp, marker)
		if errors.Is(err, unix.EEXIST) {
			_ = unix.Unlinkat(int(s.root.Fd()), temp, 0)
		} else if err != nil {
			return "", ErrStorage
		}
		if err = s.root.Sync(); err != nil {
			return "", ErrStorage
		}
		f, err = s.openFile(s.root, marker)
	}
	if err != nil {
		return "", err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 1025))
	if err != nil || len(data) > 1024 {
		return "", ErrInvalid
	}
	var markerValue localIdentity
	if json.Unmarshal(data, &markerValue) != nil || markerValue.Version != 1 || !digestPattern.MatchString(markerValue.ID) {
		return "", ErrInvalid
	}
	return markerValue.ID, nil
}
func (s *Local) ID() string   { return s.id }
func (s *Local) Close() error { return s.root.Close() }

func openDirectory(parent int, name string) (*os.File, error) {
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}
func (s *Local) directory(scope Scope, create bool) (*os.File, error) {
	prefix, err := scopeKey(scope)
	if err != nil {
		return nil, err
	}
	name := strings.TrimSuffix(prefix, "/")
	return s.childDirectory(s.root, name, create)
}
func (s *Local) childDirectory(parent *os.File, name string, create bool) (*os.File, error) {
	var err error
	if create {
		err = unix.Mkdirat(int(parent.Fd()), name, 0700)
		if err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, ErrStorage
		}
		if err == nil {
			if err = s.syncFile(parent); err != nil {
				return nil, ErrStorage
			}
		}
	}
	f, err := openDirectory(int(parent.Fd()), name)
	if errors.Is(err, unix.ENOENT) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, ErrInvalid
	}
	info, err := f.Stat()
	if err != nil || info.Mode().Perm()&0077 != 0 {
		_ = f.Close()
		return nil, ErrInvalid
	}
	return f, nil
}

func (s *Local) objectDirectory(scope Scope, key string, create bool) (*os.File, error) {
	if _, err := ownedKey(scope, key, true); err != nil {
		return nil, err
	}
	scopeDir, err := s.directory(scope, create)
	if err != nil {
		return nil, err
	}
	defer scopeDir.Close()
	return s.childDirectory(scopeDir, strings.Split(key, "/")[1], create)
}

func (s *Local) PutImmutable(ctx context.Context, w Write, body io.Reader) (Ref, error) {
	ref, err := writeRef(w)
	if err != nil || body == nil {
		return Ref{}, ErrInvalid
	}
	if err = ctx.Err(); err != nil {
		return Ref{}, err
	}
	dir, err := s.objectDirectory(w.Scope, ref.Key, true)
	if err != nil {
		return Ref{}, err
	}
	defer dir.Close()
	if err = lockIntent(ctx, dir); err != nil {
		return Ref{}, err
	}
	name := filepath.Base(ref.Key)
	r := newVerifiedReader(ctx, body, ref.Bytes)
	old, openErr := s.openFile(dir, name)
	if openErr == nil {
		defer old.Close()
		if err = r.finish(ref); err != nil {
			return Ref{}, err
		}
		if err = newVerifiedReader(ctx, old, ref.Bytes).finish(ref); err != nil {
			return Ref{}, ErrConflict
		}
		if err = s.syncFile(dir); err != nil {
			return Ref{}, ErrStorage
		}
		return ref, nil
	}
	if !errors.Is(openErr, ErrNotFound) {
		return Ref{}, openErr
	}
	// Each intent has one staging file. The directory lock survives neither a
	// process crash nor Close, so a retry can safely reuse a partial file without
	// accumulating another payload against the same reservation.
	temp := "t-" + namespace(w.IntentID)[:32]
	fd, err := unix.Openat(int(dir.Fd()), temp, unix.O_WRONLY|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0600)
	if err != nil {
		return Ref{}, ErrStorage
	}
	f := os.NewFile(uintptr(fd), temp)
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return Ref{}, ErrInvalid
	}
	if err = f.Truncate(0); err != nil {
		return Ref{}, ErrStorage
	}
	// A failed write intentionally leaves its private temp file discoverable.
	if _, err = io.Copy(f, io.LimitReader(r, ref.Bytes)); err != nil {
		return Ref{}, storageError(ctx)
	}
	if err = r.finish(ref); err != nil {
		return Ref{}, err
	}
	if err = s.syncFile(f); err != nil {
		return Ref{}, ErrStorage
	}
	if err = f.Close(); err != nil {
		return Ref{}, ErrStorage
	}
	if err = ctx.Err(); err != nil {
		return Ref{}, err
	}
	err = renameNoReplace(int(dir.Fd()), temp, name)
	if errors.Is(err, unix.EEXIST) {
		old, openErr := s.openFile(dir, name)
		if openErr != nil {
			return Ref{}, openErr
		}
		check := newVerifiedReader(ctx, old, ref.Bytes)
		checkErr := check.finish(ref)
		_ = old.Close()
		if checkErr != nil {
			return Ref{}, ErrConflict
		}
		if err = unix.Unlinkat(int(dir.Fd()), temp, 0); err != nil {
			return Ref{}, ErrStorage
		}
	} else if err != nil {
		return Ref{}, ErrStorage
	}
	if err = s.syncFile(dir); err != nil {
		return Ref{}, ErrStorage
	}
	return ref, nil
}

func lockIntent(ctx context.Context, dir *os.File) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
			return ErrStorage
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Local) openFile(dir *os.File, name string) (*os.File, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, ErrInvalid
	}
	f := os.NewFile(uintptr(fd), name)
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		_ = f.Close()
		return nil, ErrInvalid
	}
	return f, nil
}
func (s *Local) Open(ctx context.Context, scope Scope, ref Ref) (io.ReadCloser, error) {
	if err := validateRef(scope, ref); err != nil || ref.VersionID != "" {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := s.objectDirectory(scope, ref.Key, false)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	f, err := s.openFile(dir, filepath.Base(ref.Key))
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || info.Size() != ref.Bytes {
		_ = f.Close()
		return nil, ErrIntegrity
	}
	return f, nil
}

func (s *Local) Inventory(ctx context.Context, scope Scope, after string) (Page, error) {
	return s.inventory(ctx, scope, "", after)
}
func (s *Local) InventoryIntent(ctx context.Context, scope Scope, intentID, after string) (Page, error) {
	if _, err := intentKey(scope, intentID); err != nil {
		return Page{}, err
	}
	return s.inventory(ctx, scope, intentID, after)
}
func (s *Local) inventory(ctx context.Context, scope Scope, intentID, after string) (Page, error) {
	prefix, err := scopeKey(scope)
	if err != nil {
		return Page{}, err
	}
	if after != "" {
		if _, err = ownedKey(scope, after, true); err != nil {
			return Page{}, err
		}
		if intentID != "" && !MatchesIntent(scope, Artifact{Ref: Ref{Key: after}}, intentID) {
			return Page{}, ErrInvalid
		}
	}
	dir, err := s.directory(scope, false)
	if errors.Is(err, ErrNotFound) {
		return Page{}, nil
	}
	if err != nil {
		return Page{}, err
	}
	defer dir.Close()
	var found []Artifact
	if intentID != "" {
		intentDir, err := s.childDirectory(dir, namespace(intentID), false)
		if errors.Is(err, ErrNotFound) {
			return Page{}, nil
		}
		if err != nil {
			return Page{}, err
		}
		defer intentDir.Close()
		prefix, _ = intentKey(scope, intentID)
		found, err = s.scanObjects(ctx, scope, intentDir, prefix, after, nil)
		if err != nil {
			return Page{}, err
		}
		return localPage(found), nil
	}
	for {
		if err = ctx.Err(); err != nil {
			return Page{}, err
		}
		entries, readErr := dir.ReadDir(256)
		for _, entry := range entries {
			if !digestPattern.MatchString(entry.Name()) {
				return Page{}, ErrInvalid
			}
			objectPrefix := prefix + entry.Name() + "/"
			// Earlier intent directories cannot contain a key after this cursor.
			if after != "" && objectPrefix < strings.TrimSuffix(after, filepath.Base(after)) {
				continue
			}
			child, err := s.childDirectory(dir, entry.Name(), false)
			if err != nil {
				return Page{}, err
			}
			found, err = s.scanObjects(ctx, scope, child, objectPrefix, after, found)
			_ = child.Close()
			if err != nil {
				return Page{}, err
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return Page{}, ErrStorage
		}
	}
	return localPage(found), nil
}
func (s *Local) scanObjects(ctx context.Context, scope Scope, dir *os.File, prefix, after string, found []Artifact) ([]Artifact, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entries, readErr := dir.ReadDir(256)
		for _, entry := range entries {
			key := prefix + entry.Name()
			if key <= after {
				continue
			}
			ref, keyErr := ownedKey(scope, key, true)
			if keyErr != nil {
				return nil, ErrInvalid
			}
			var info unix.Stat_t
			if err := unix.Fstatat(int(dir.Fd()), entry.Name(), &info, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return nil, ErrStorage
			}
			if info.Mode&unix.S_IFMT != unix.S_IFREG || info.Mode&0077 != 0 {
				return nil, ErrInvalid
			}
			if ref.SHA256 == "" {
				ref.Bytes = info.Size
			}
			found = append(found, Artifact{Ref: ref})
		}
		sort.Slice(found, func(i, j int) bool { return found[i].Ref.Key < found[j].Ref.Key })
		if len(found) > pageSize+1 {
			found = found[:pageSize+1]
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, ErrStorage
		}
	}
	return found, nil
}
func localPage(found []Artifact) Page {
	page := Page{Artifacts: found}
	if len(found) > pageSize {
		page.Artifacts = found[:pageSize]
		page.Next = found[pageSize-1].Ref.Key
	}
	return page
}
func (s *Local) Delete(ctx context.Context, scope Scope, artifact Artifact) error {
	if _, err := ownedKey(scope, artifact.Ref.Key, true); err != nil || artifact.Ref.VersionID != "" || artifact.UploadID != "" {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, err := s.objectDirectory(scope, artifact.Ref.Key, false)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	name := filepath.Base(artifact.Ref.Key)
	f, err := s.openFile(dir, name)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	_ = f.Close()
	if err = unix.Unlinkat(int(dir.Fd()), name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return ErrStorage
	}
	if err = s.syncFile(dir); err != nil {
		return ErrStorage
	}
	return nil
}
