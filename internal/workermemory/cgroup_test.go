package workermemory

import (
	"testing"
	"testing/fstest"
)

func TestDetectWorkerMemoryLimit(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		files fstest.MapFS
		want  int64
	}{
		{
			name: "private namespace",
			files: fstest.MapFS{
				"proc/self/cgroup":         {Data: []byte("0::/\n")},
				"sys/fs/cgroup/memory.max": {Data: []byte("2147483648\n")},
			},
			want: 2 << 30,
		},
		{
			name: "tightest ancestor wins",
			files: fstest.MapFS{
				"proc/self/cgroup":                       {Data: []byte("0::/shared/worker\n")},
				"sys/fs/cgroup/memory.max":               {Data: []byte("max\n")},
				"sys/fs/cgroup/shared/memory.max":        {Data: []byte("1073741824\n")},
				"sys/fs/cgroup/shared/worker/memory.max": {Data: []byte("2147483648\n")},
			},
			want: 1 << 30,
		},
		{
			name: "version one",
			files: fstest.MapFS{
				"proc/self/cgroup":                                  {Data: []byte("4:memory:/worker\n")},
				"sys/fs/cgroup/memory/memory.limit_in_bytes":        {Data: []byte("9223372036854771712\n")},
				"sys/fs/cgroup/memory/worker/memory.limit_in_bytes": {Data: []byte("3221225472\n")},
			},
			want: 3 << 30,
		},
		{name: "unlimited", want: 2 << 30},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := detect(test.files)
			if got.limit != test.want {
				t.Fatalf("effective limit = %d, want %d", got.limit, test.want)
			}
			if got.EngineBytes()+got.GoBytes() > test.want*4/5 || got.FlushBytes() > got.GoBytes() {
				t.Fatalf("budget exceeds its allocation: %+v", got)
			}
		})
	}
}

func TestWorkerMemoryPressureIncludesNewReservation(t *testing.T) {
	t.Parallel()
	const workerLimit = 1024 << 20
	for _, v := range []struct {
		name, current, reclaim string
	}{
		{"v2", "memory.current", "inactive_file"},
		{"v1", "memory.usage_in_bytes", "total_inactive_file"},
	} {
		t.Run(v.name, func(t *testing.T) {
			t.Parallel()
			budget := Budget{limit: workerLimit, group: "worker", current: v.current}
			root := fstest.MapFS{
				"worker/" + v.current: {Data: []byte("880803840\n")},             // 840 MiB
				"worker/memory.stat":  {Data: []byte(v.reclaim + " 67108864\n")}, // 64 MiB
			}
			if budget.underPressureFor(root, 0) || budget.underPressureFor(root, 32<<20) {
				t.Fatal("reclaimable file data prevented admission below 80%")
			}
			if !budget.underPressureFor(root, 48<<20) {
				t.Fatal("admitted a reservation beyond 80%")
			}
			delete(root, "worker/memory.stat")
			if !budget.underPressureFor(root, 0) {
				t.Fatal("discarded usage when reclaimable bytes were unknown")
			}
		})
	}
}
