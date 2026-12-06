package lake

import "golang.org/x/sys/unix"

func queryDiskAvailable(path string) (int64, error) {
	var stat unix.Statvfs_t
	if err := unix.Statvfs(path, &stat); err != nil {
		return 0, err
	}
	return queryDiskBytes(max(0, int64(stat.Bavail)), int64(stat.Frsize)), nil
}
