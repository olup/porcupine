//go:build linux || darwin || freebsd || dragonfly

package lake

import "golang.org/x/sys/unix"

func queryDiskAvailable(path string) (int64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return 0, err
	}
	return queryDiskBytes(max(0, int64(stat.Bavail)), int64(stat.Bsize)), nil
}
