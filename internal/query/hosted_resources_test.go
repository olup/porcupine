package query

import (
	"errors"
	"testing"
	"testing/fstest"
	"time"

	"github.com/olup/porcupine/internal/lake"
)

func TestHostedQuerySlots(t *testing.T) {
	t.Parallel()
	const engineMemory = 256 << 20
	for _, test := range []struct {
		name        string
		cpus        float64
		threads     int
		memoryBytes uint64
		ceiling     int
		want        int
	}{
		{"two CPUs overlap I/O", 2, 1, 4 << 30, 64, 4},
		{"higher CPU quota uses available memory", 4, 1, 4 << 30, 64, 8},
		{"multithreaded engines use more CPU", 2, 2, 4 << 30, 64, 2},
		{"fractional CPU quota rounds slots down", 1.75, 1, 4 << 30, 64, 3},
		{"memory budget limits CPU headroom", 4, 1, 1 << 30, 64, 2},
		{"small worker retains one slot", 4, 1, 256 << 20, 64, 1},
		{"explicit ceiling limits resources", 2, 1, 4 << 30, 3, 3},
		{"unknown memory keeps conservative capacity", 4, 1, 0, 64, 2},
		{"upper deployment bound", 100, 1, 100 << 30, 64, 64},
		{"upper deployment bound after accounting for engine threads", 128, 4, 100 << 30, 64, 64},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := hostedQuerySlots(test.cpus, test.threads, engineMemory, test.memoryBytes, test.ceiling); got != test.want {
				t.Fatalf("worker has %d slots, want %d", got, test.want)
			}
		})
	}
}

func TestHostedWorkerResourcesUseTighterCgroupAncestor(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		files fstest.MapFS
	}{
		{"v2", fstest.MapFS{
			"proc/meminfo":                          {Data: []byte("MemTotal: 8388608 kB\n")},
			"proc/self/cgroup":                      {Data: []byte("0::/slice/worker\n")},
			"sys/fs/cgroup/slice/worker/cpu.max":    {Data: []byte("max 100000\n")},
			"sys/fs/cgroup/slice/worker/memory.max": {Data: []byte("max\n")},
			"sys/fs/cgroup/slice/cpu.max":           {Data: []byte("150000 100000\n")},
			"sys/fs/cgroup/slice/memory.max":        {Data: []byte("2147483648\n")},
		}},
		{"v1", fstest.MapFS{
			"proc/meminfo":     {Data: []byte("MemTotal: 8388608 kB\n")},
			"proc/self/cgroup": {Data: []byte("8:cpu,cpuacct:/slice/worker\n2:memory:/slice/worker\n")},
			"sys/fs/cgroup/cpu,cpuacct/slice/cpu.cfs_quota_us":        {Data: []byte("150000\n")},
			"sys/fs/cgroup/cpu,cpuacct/slice/cpu.cfs_period_us":       {Data: []byte("100000\n")},
			"sys/fs/cgroup/memory/slice/memory.limit_in_bytes":        {Data: []byte("2147483648\n")},
			"sys/fs/cgroup/memory/slice/worker/memory.limit_in_bytes": {Data: []byte("9223372036854771712\n")},
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cpus, memory := hostedWorkerResources(test.files, 4)
			if cpus != 1.5 || memory != 2<<30 {
				t.Fatalf("worker resources = %g CPU, %d bytes", cpus, memory)
			}
		})
	}
}

func TestHostedWorkerCapacityAndTenantAllowance(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name        string
		configured  *InteractiveQueryConfig
		tenantLimit int
		slots       int
		defaults    int
	}{
		{"default sizing respects an explicit tenant allowance", nil, 8, 4, 2},
		{"deployment ceiling also bounds tenant permits", &InteractiveQueryConfig{MaxConcurrent: 3}, 3, 3, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			config, err := Normalize(test.configured)
			if err != nil {
				t.Fatal(err)
			}
			r := New(config, time.Now, nil)
			r.sizeHostedCapacity(test.configured, lake.DuckLakeConfig{Threads: 1, MemoryLimitMB: 256}, 2, 4<<30)
			tenant := config
			tenant.MaxConcurrent = 8
			admission := r.tenantLimits(tenant)
			if r.TenantDefaults().MaxConcurrent != test.defaults || admission.MaxConcurrent != test.tenantLimit ||
				r.Limits().Effective(tenant).MaxConcurrent != test.slots {
				t.Fatalf("default, tenant and worker limits = %d, %d, %d", r.TenantDefaults().MaxConcurrent, admission.MaxConcurrent, r.Limits().Effective(tenant).MaxConcurrent)
			}
			for range test.slots {
				release, err := r.capacity.acquireHosted(t.Context(), "project", "tenant", admission.MaxConcurrent, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer release()
			}
			if _, err := r.capacity.acquireHosted(t.Context(), "project", "another-tenant", admission.MaxConcurrent, 0); !errors.Is(err, errWorkerFull) {
				t.Fatalf("worker admitted more than %d queries: %v", test.slots, err)
			}
		})
	}
}
