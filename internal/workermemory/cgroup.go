// Package workermemory divides the hosted worker's memory between DuckDB,
// Go and the remaining native and operating system allocations.
package workermemory

import (
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
)

const defaultWorkerLimit = 2 << 30

type Budget struct {
	limit   int64
	group   string
	current string
}

func Detect() Budget {
	return detect(os.DirFS("/"))
}

func detect(root fs.FS) Budget {
	budget := Budget{limit: defaultWorkerLimit}
	groups, _ := fs.ReadFile(root, "proc/self/cgroup")
	for line := range strings.SplitSeq(string(groups), "\n") {
		_, rest, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		controllers, relative, found := strings.Cut(rest, ":")
		if !found {
			continue
		}
		mount, limit, current := "sys/fs/cgroup", "memory.max", "memory.current"
		if controllers != "" {
			if !strings.Contains(","+controllers+",", ",memory,") {
				continue
			}
			mount, limit, current = "sys/fs/cgroup/memory", "memory.limit_in_bytes", "memory.usage_in_bytes"
		}
		for group := path.Join(mount, path.Clean("/"+relative)); ; group = path.Dir(group) {
			bytes := readBytes(root, path.Join(group, limit))
			// cgroup v1 uses a page-aligned value near MaxInt64 for unlimited.
			if bytes > 0 && bytes < 1<<60 && (budget.group == "" || bytes < budget.limit) {
				budget = Budget{limit: bytes, group: group, current: current}
			}
			if group == mount {
				break
			}
		}
	}
	return budget
}

func readBytes(root fs.FS, name string) int64 {
	data, _ := fs.ReadFile(root, name)
	bytes, _ := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	return bytes
}

func (b Budget) EngineBytes() int64 { return b.limit / 2 }

// GoBytes is the soft Go runtime limit, including the direct Parquet buffers.
func (b Budget) GoBytes() int64 { return b.limit * 3 / 10 }

// FlushBytes bounds the portion of the Go budget held in staged direct Parquet.
func (b Budget) FlushBytes() int64 { return b.limit / 16 }

// QueueBytes bounds new live admission within the Go share.
func (b Budget) QueueBytes() int64 { return b.limit / 8 }

// UnderPressure accounts for resident usage the engine and Go budgets cannot
// see. Inactive file pages can be reclaimed by the kernel on demand.
func (b Budget) UnderPressure() bool {
	return b.UnderPressureFor(0)
}

// UnderPressureFor checks whether new resident bytes would reach the guard.
func (b Budget) UnderPressureFor(additional int64) bool {
	return b.underPressureFor(os.DirFS("/"), additional)
}

func (b Budget) underPressureFor(root fs.FS, additional int64) bool {
	if b.group == "" {
		return false
	}
	threshold := b.limit*4/5 - additional
	current := readBytes(root, path.Join(b.group, b.current))
	if current < threshold {
		return false
	}
	stats, _ := fs.ReadFile(root, path.Join(b.group, "memory.stat"))
	for line := range strings.SplitSeq(string(stats), "\n") {
		key, value, _ := strings.Cut(line, " ")
		if key == "inactive_file" && b.current == "memory.current" ||
			key == "total_inactive_file" && b.current == "memory.usage_in_bytes" {
			reclaimable, _ := strconv.ParseInt(value, 10, 64)
			return max(0, current-reclaimable) >= threshold
		}
	}
	return true
}
