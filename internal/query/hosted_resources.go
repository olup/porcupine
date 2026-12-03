package query

import (
	"io/fs"
	"os"
	"path"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/olup/porcupine/internal/lake"
)

// SizeHostedCapacity sizes the worker's analytical pool after the hosted engine
// defaults have been applied, before the runtime admits work.
func (r *Runtime) SizeHostedCapacity(raw *InteractiveQueryConfig, engine lake.DuckLakeConfig) {
	parallelism := min(runtime.GOMAXPROCS(0), runtime.NumCPU())
	cpus, memory := hostedWorkerResources(os.DirFS("/"), float64(parallelism))
	r.sizeHostedCapacity(raw, engine, cpus, memory)
}

func (r *Runtime) sizeHostedCapacity(raw *InteractiveQueryConfig, engine lake.DuckLakeConfig, cpus float64, memory uint64) {
	ceiling := 64
	if raw != nil && raw.MaxConcurrent != 0 {
		ceiling = r.limits.MaxConcurrent
	}
	r.tenantCeiling = ceiling
	r.capacity.max = hostedQuerySlots(cpus, engine.Threads, uint64(engine.MemoryLimitMB)<<20, memory, ceiling)
}

func hostedQuerySlots(cpus float64, engineThreads int, engineMemory, workerMemory uint64, ceiling int) int {
	// Allow two single-threaded readers per scheduler CPU to overlap I/O.
	cpuSlots := max(1, int(min(64, 2*cpus/float64(engineThreads))))
	memorySlots := uint64(2)
	if workerMemory != 0 {
		// Leave half the worker budget for ingestion, caches, and the heaps.
		memorySlots = max(1, workerMemory/2/engineMemory)
	}
	return int(min(uint64(cpuSlots), memorySlots, uint64(ceiling)))
}

func hostedWorkerResources(files fs.FS, schedulerCPUs float64) (cpus float64, memory uint64) {
	cpus = schedulerCPUs
	updateCPU := func(quotaText, periodText string) {
		quota, _ := strconv.ParseUint(strings.TrimSpace(quotaText), 10, 64)
		period, _ := strconv.ParseUint(strings.TrimSpace(periodText), 10, 64)
		if quota != 0 && period != 0 {
			cpus = min(cpus, float64(quota)/float64(period))
		}
	}
	updateMemory := func(raw string) {
		bytes, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
		// cgroup v1 uses a near-MaxInt64 sentinel for unlimited.
		if err == nil && bytes != 0 && bytes < 1<<62 && (memory == 0 || bytes < memory) {
			memory = bytes
		}
	}
	meminfo, _ := fs.ReadFile(files, "proc/meminfo")
	for line := range strings.SplitSeq(string(meminfo), "\n") {
		if value, ok := strings.CutPrefix(line, "MemTotal:"); ok {
			fields := strings.Fields(value)
			if len(fields) == 2 && fields[1] == "kB" {
				kib, _ := strconv.ParseUint(fields[0], 10, 54)
				memory = kib << 10
			}
			break
		}
	}

	groups, _ := fs.ReadFile(files, "proc/self/cgroup")
	for line := range strings.SplitSeq(string(groups), "\n") {
		group := strings.SplitN(line, ":", 3)
		if len(group) != 3 {
			continue
		}
		if group[0] == "0" && group[1] == "" {
			readCgroupAncestors("sys/fs/cgroup", group[2], func(dir string) {
				memory, _ := fs.ReadFile(files, path.Join(dir, "memory.max"))
				updateMemory(string(memory))
				cpu, _ := fs.ReadFile(files, path.Join(dir, "cpu.max"))
				values := strings.Fields(string(cpu))
				if len(values) == 2 {
					updateCPU(values[0], values[1])
				}
			})
			continue
		}
		controllers := strings.Split(group[1], ",")
		if slices.Contains(controllers, "memory") {
			readCgroupAncestors("sys/fs/cgroup/memory", group[2], func(dir string) {
				memory, _ := fs.ReadFile(files, path.Join(dir, "memory.limit_in_bytes"))
				updateMemory(string(memory))
			})
		}
		if slices.Contains(controllers, "cpu") {
			readCgroupAncestors(path.Join("sys/fs/cgroup", group[1]), group[2], func(dir string) {
				quota, _ := fs.ReadFile(files, path.Join(dir, "cpu.cfs_quota_us"))
				period, _ := fs.ReadFile(files, path.Join(dir, "cpu.cfs_period_us"))
				updateCPU(string(quota), string(period))
			})
		}
	}
	return cpus, memory
}

func readCgroupAncestors(root, group string, visit func(string)) {
	// A slice can set stricter limits than the worker's own cgroup.
	for dir := path.Join(root, path.Clean("/"+group)); ; dir = path.Dir(dir) {
		visit(dir)
		if dir == root {
			return
		}
	}
}
