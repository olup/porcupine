//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package syncx

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestReleaseFileLockWithInheritedDescriptor(t *testing.T) {
	t.Parallel()
	for _, explicit := range []bool{false, true} {
		t.Run(map[bool]string{false: "close_only_retains_lock", true: "explicit_release"}[explicit], func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "writer.lock")
			owner, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
			if err != nil {
				t.Fatal(err)
			}
			defer owner.Close()
			if err = FileLock(owner, true); err != nil {
				t.Fatal(err)
			}
			fd, err := unix.Dup(int(owner.Fd()))
			if err != nil {
				t.Fatal(err)
			}
			inherited := os.NewFile(uintptr(fd), "inherited-writer-lock")
			defer inherited.Close()
			if explicit {
				err = ReleaseFileLock(owner)
			} else {
				err = owner.Close()
			}
			if err != nil {
				t.Fatal(err)
			}
			contender, err := os.OpenFile(path, os.O_RDWR, 0600)
			if err != nil {
				t.Fatal(err)
			}
			defer contender.Close()
			err = FileLock(contender, true)
			if explicit && err != nil {
				t.Fatalf("released lock retained by inherited descriptor: %v", err)
			}
			if !explicit && !FileLockBusy(err) {
				t.Fatalf("close-only did not reproduce retained lock: %v", err)
			}
		})
	}
}
