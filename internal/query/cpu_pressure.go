package query

import (
	"io/fs"
	"os"
	"path"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const (
	cpuPressureLimit        = 45
	cpuPressureRecovery     = 35
	cpuPressureMaxSampleAge = 2 * time.Second
)

type cpuProbe struct {
	root     fs.FS
	cores    int
	counters []cpuPressureCounter
}

type cpuPressureCounter struct {
	file      string
	previous  uint64
	checked   time.Time
	pressured bool
}

func newCPUProbe() *cpuProbe {
	p := detectCPUProbe(os.DirFS("/"), min(runtime.NumCPU(), runtime.GOMAXPROCS(0)), os.Getpid())
	p.sample()
	return p
}

func detectCPUProbe(root fs.FS, cores, pid int) *cpuProbe {
	p := &cpuProbe{root: root, cores: max(1, cores)}
	worker := unifiedCPUGroup(root)
	if worker == "" {
		return p
	}
	// An unisolated process can share its cgroup with unrelated CPU work,
	// including other workers. Use its quota for sizing, but treat the
	// aggregated pressure as unavailable on that process.
	processes, err := fs.ReadFile(root, path.Join(worker, "cgroup.procs"))
	dedicated := err == nil && strings.TrimSpace(string(processes)) == strconv.Itoa(pid)
	const mount = "sys/fs/cgroup"
	for group := worker; ; group = path.Dir(group) {
		quota, bounded := cpuQuotaCores(root, group)
		if bounded {
			p.cores = min(p.cores, quota)
		}
		// A quota on an ancestor may be shared with PostgreSQL and object storage.
		if dedicated && (group == worker || bounded) {
			p.counters = append(p.counters, cpuPressureCounter{file: path.Join(group, "cpu.pressure")})
		}
		if group == mount {
			break
		}
	}
	return p
}

func unifiedCPUGroup(root fs.FS) string {
	const mount = "sys/fs/cgroup"
	data, _ := fs.ReadFile(root, "proc/self/cgroup")
	for line := range strings.SplitSeq(string(data), "\n") {
		relative, found := strings.CutPrefix(line, "0::/")
		if !found {
			continue
		}
		group := path.Join(mount, path.Clean("/"+relative))
		if _, err := fs.Stat(root, group); err == nil {
			return group
		}
		// The mount can expose only the worker subtree even when /proc shows
		// a path from the host hierarchy. cpu.max distinguishes it from the
		// unconstrained system root.
		if _, err := fs.Stat(root, path.Join(mount, "cpu.max")); err == nil {
			return mount
		}
		break
	}
	return ""
}

func cpuQuotaCores(root fs.FS, group string) (int, bool) {
	data, _ := fs.ReadFile(root, path.Join(group, "cpu.max"))
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return 0, false
	}
	quota, _ := strconv.Atoi(fields[0])
	period, _ := strconv.Atoi(fields[1])
	if quota <= 0 || period <= 0 {
		return 0, false
	}
	return max(1, quota/period), true
}

// sample is called by the hosted capacity sampler. The first reading and
// unavailable or discontinuous counters use the conservative CPU ceiling.
func (p *cpuProbe) sample() (pressured, available bool) {
	return p.sampleAt(time.Now())
}

func (p *cpuProbe) sampleAt(now time.Time) (pressured, available bool) {
	for i := range p.counters {
		counter := &p.counters[i]
		data, _ := fs.ReadFile(p.root, counter.file)
		total, ok := cpuStallMicros(string(data))
		elapsed := now.Sub(counter.checked)
		valid := ok && total >= counter.previous && elapsed.Microseconds() > 0 && elapsed <= cpuPressureMaxSampleAge
		if valid {
			stalled := 100 * float64(total-counter.previous) / float64(elapsed.Microseconds())
			counter.pressured = stalled >= cpuPressureLimit || counter.pressured && stalled >= cpuPressureRecovery
			pressured = pressured || counter.pressured
			available = true
		} else {
			counter.pressured = false
		}
		counter.previous, counter.checked = total, now
		if !ok {
			counter.checked = time.Time{}
		}
	}
	return pressured, available
}

func cpuStallMicros(data string) (uint64, bool) {
	for line := range strings.SplitSeq(data, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "some" {
			continue
		}
		for _, field := range fields[1:] {
			if value, found := strings.CutPrefix(field, "total="); found {
				micros, err := strconv.ParseUint(value, 10, 64)
				return micros, err == nil
			}
		}
		break
	}
	return 0, false
}
