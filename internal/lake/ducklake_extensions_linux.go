package lake

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

func (c *extensionCache) verify(names []string) {
	home, err := os.UserHomeDir()
	if err != nil || !filepath.IsAbs(home) {
		return
	}
	// Keep autoload off in the probe, too. Each absolute path must pass
	// DuckDB's core signature check independently of its install metadata.
	db, err := sql.Open("duckdb", "?threads=1&async_threads=0&"+noExtensionAutoload)
	if err != nil {
		return
	}
	defer db.Close()
	var version, platform string
	if err := db.QueryRow("SELECT version()").Scan(&version); err != nil {
		return
	}
	if err := db.QueryRow("PRAGMA platform").Scan(&platform); err != nil {
		return
	}
	if c.directory == nil {
		directory, err := os.MkdirTemp("", "porcupine-duckdb-extensions-")
		if err != nil {
			return
		}
		dir, err := os.Open(directory)
		if err != nil {
			os.Remove(directory)
			return
		}
		info, err := dir.Stat()
		if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
			dir.Close()
			os.Remove(directory)
			return
		}
		c.directory = dir
	}
	// Keep the directory inode open so replacing an ancestor cannot redirect
	// DuckDB's second open to a different file.
	directory := fmt.Sprintf("/proc/self/fd/%d", c.directory.Fd())
	for _, name := range names {
		// LOAD is a no-op for a name already loaded by a dependency. Only
		// cache an extension when this LOAD will check the sealed file.
		var loaded bool
		if err := db.QueryRow("SELECT EXISTS (SELECT 1 FROM duckdb_extensions() WHERE extension_name=? AND loaded)", name).Scan(&loaded); err != nil || loaded {
			continue
		}
		source := filepath.Join(home, ".duckdb", "extensions", version, platform, name+".duckdb_extension")
		path := filepath.Join(directory, name+".duckdb_extension")
		file, err := sealExtensionFile(source, path)
		if err != nil {
			continue
		}
		if _, err := db.Exec("LOAD " + LakeLiteral(path)); err != nil {
			os.Remove(path)
			file.handle.Close()
			continue
		}
		c.files[name] = file
	}
}

// DuckDB opens a path both to verify the signature and to map the library.
// An open descriptor or a stat of the original path alone cannot prevent
// changes between those operations. Linux seals protect the copied bytes
// and the private directory supplies the filename DuckDB requires.
func sealExtensionFile(source, path string) (extension verifiedExtension, result error) {
	input, err := os.Open(source)
	if err != nil {
		return extension, err
	}
	defer input.Close()
	info, err := input.Stat()
	if err != nil {
		return extension, err
	}
	if !info.Mode().IsRegular() {
		return extension, errors.New("extension is not a regular file")
	}
	fd, err := unix.MemfdCreate(info.Name(), unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return extension, err
	}
	sealed := os.NewFile(uintptr(fd), info.Name())
	defer func() {
		if result != nil {
			sealed.Close()
		}
	}()
	if _, err := io.Copy(sealed, input); err != nil {
		return extension, err
	}
	if _, err := unix.FcntlInt(sealed.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_WRITE|unix.F_SEAL_GROW|unix.F_SEAL_SHRINK|unix.F_SEAL_SEAL); err != nil {
		return extension, err
	}
	if _, err := sealed.Seek(0, io.SeekStart); err != nil {
		return extension, err
	}
	sum := sha256.New()
	if _, err := io.Copy(sum, sealed); err != nil {
		return extension, err
	}
	if err := os.Symlink(fmt.Sprintf("/proc/self/fd/%d", fd), path); err != nil {
		return extension, err
	}
	return verifiedExtension{source: source, info: info, path: path, digest: [32]byte(sum.Sum(nil)), handle: sealed}, nil
}
