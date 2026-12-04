package query

import (
	"fmt"
	"slices"
	"testing"
	"testing/fstest"
	"time"
)

func TestCPUProbeFindsWorkerAndSharedQuota(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		root  fstest.MapFS
		cores int
		files []string
	}{
		{
			name: "shared parent",
			root: fstest.MapFS{
				"proc/self/cgroup":                          {Data: []byte("0::/fixture/worker\n")},
				"sys/fs/cgroup/fixture/cpu.max":             {Data: []byte("200000 100000\n")},
				"sys/fs/cgroup/fixture/worker/cpu.max":      {Data: []byte("max 100000\n")},
				"sys/fs/cgroup/fixture/worker/cgroup.procs": {Data: []byte("27\n")},
			},
			cores: 2,
			files: []string{"sys/fs/cgroup/fixture/worker/cpu.pressure", "sys/fs/cgroup/fixture/cpu.pressure"},
		},
		{
			name: "private mount with a fractional quota",
			root: fstest.MapFS{
				"proc/self/cgroup":           {Data: []byte("0::/fixture/worker\n")},
				"sys/fs/cgroup/cpu.max":      {Data: []byte("150000 100000\n")},
				"sys/fs/cgroup/cgroup.procs": {Data: []byte("27\n")},
			},
			cores: 1,
			files: []string{"sys/fs/cgroup/cpu.pressure"},
		},
		{
			name: "shared process group uses its quota without PSI",
			root: fstest.MapFS{
				"proc/self/cgroup":                          {Data: []byte("0::/fixture/worker\n")},
				"sys/fs/cgroup/fixture/cpu.max":             {Data: []byte("200000 100000\n")},
				"sys/fs/cgroup/fixture/worker/cgroup.procs": {Data: []byte("27\n39\n")},
			},
			cores: 2,
		},
		{
			name: "legacy hierarchy uses the runtime CPU ceiling",
			root: fstest.MapFS{
				"proc/self/cgroup": {Data: []byte("2:cpu,cpuacct:/fixture/worker\n")},
			},
			cores: 8,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p := detectCPUProbe(test.root, 8, 27)
			var files []string
			for _, source := range p.counters {
				files = append(files, source.file)
			}
			if p.cores != test.cores || !slices.Equal(files, test.files) {
				t.Fatalf("CPU cores and PSI files = %d, %v, want %d, %v", p.cores, files, test.cores, test.files)
			}
		})
	}
}

func TestCPUProbeUsesShortWindowAndRecovers(t *testing.T) {
	t.Parallel()
	root := fstest.MapFS{
		"proc/self/cgroup":                          {Data: []byte("0::/fixture/worker\n")},
		"sys/fs/cgroup/fixture/cpu.max":             {Data: []byte("200000 100000\n")},
		"sys/fs/cgroup/fixture/worker/cgroup.procs": {Data: []byte("27\n")},
	}
	const worker = "sys/fs/cgroup/fixture/worker/cpu.pressure"
	const fixture = "sys/fs/cgroup/fixture/cpu.pressure"
	setTotal := func(file string, total uint64) {
		root[file] = &fstest.MapFile{Data: fmt.Appendf(nil,
			"some avg10=91.00 avg60=2.00 avg300=0.00 total=%d\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n", total)}
	}
	setTotal(worker, 0)
	setTotal(fixture, 0)
	p := detectCPUProbe(root, 8, 27)
	start := time.Now()
	check := func(elapsed time.Duration, workerTotal, fixtureTotal uint64, wantPressure, wantAvailable bool) {
		t.Helper()
		setTotal(worker, workerTotal)
		setTotal(fixture, fixtureTotal)
		pressure, available := p.sampleAt(start.Add(elapsed))
		if pressure != wantPressure || available != wantAvailable {
			t.Fatalf("sample at %s = pressure %t, available %t, want %t, %t", elapsed, pressure, available, wantPressure, wantAvailable)
		}
	}
	check(0, 0, 0, false, false)
	check(500*time.Millisecond, 50_000, 225_000, true, true)
	check(time.Second, 100_000, 425_000, true, true)
	check(1500*time.Millisecond, 150_000, 575_000, false, true)
	check(2*time.Second, 400_000, 600_000, true, true)
	check(2500*time.Millisecond, 0, 0, false, false)
	check(3*time.Second, 50_000, 50_000, false, true)
	check(6*time.Second, 1_000_000, 1_000_000, false, false)
}

func TestCPUProbeFallsBackAfterFileBecomesUnreadable(t *testing.T) {
	t.Parallel()
	const file = "sys/fs/cgroup/cpu.pressure"
	root := fstest.MapFS{
		"proc/self/cgroup":           {Data: []byte("0::/\n")},
		"sys/fs/cgroup/cgroup.procs": {Data: []byte("27\n")},
		file:                         {Data: []byte("some avg10=0.00 total=1000\n")},
	}
	p := detectCPUProbe(root, 2, 27)
	start := time.Now()
	p.sampleAt(start)
	root[file].Data = []byte("some avg10=0.00 total=broken\nfull total=1000\n")
	if _, available := p.sampleAt(start.Add(500 * time.Millisecond)); available {
		t.Fatal("an unreadable counter did not fall back to the CPU ceiling")
	}
	root[file].Data = []byte("some avg10=0.00 total=1000000\n")
	if _, available := p.sampleAt(start.Add(time.Second)); available {
		t.Fatal("the first reading after an unreadable counter needs a new baseline")
	}
}
