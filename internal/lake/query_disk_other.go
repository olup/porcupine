//go:build !linux && !darwin && !freebsd && !dragonfly && !openbsd && !netbsd

package lake

import "errors"

func queryDiskAvailable(string) (int64, error) {
	return 0, errors.New("scratch filesystem size unavailable")
}
