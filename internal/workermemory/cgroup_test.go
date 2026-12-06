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

func TestCappedWorkerAllocationsKeepPhysicalPressureLimit(t *testing.T) {
	t.Parallel()
	parent := detect(fstest.MapFS{
		"proc/self/cgroup":         {Data: []byte("0::/\n")},
		"sys/fs/cgroup/memory.max": {Data: []byte("2147483648\n")},
	})
	child := parent.Capped(512 << 20)
	if child.EngineBytes() != 256<<20 || child.GoBytes() != (512<<20)*3/10 || child.FlushBytes() != 32<<20 || child.QueueBytes() != 64<<20 {
		t.Fatalf("child allocations: %+v", child)
	}
	if child.limit != parent.limit || child.group != parent.group || child.current != parent.current {
		t.Fatalf("child pressure measurement changed: parent %+v child %+v", parent, child)
	}
	if parent.EngineBytes() != 1<<30 || child.Capped(2<<30).EngineBytes() != child.EngineBytes() || child.Capped(256<<20).EngineBytes() != 128<<20 {
		t.Fatal("allocation cap expanded an existing budget")
	}
}

func TestExplicitChildCapPreservesDetectedPressureEnvelope(t *testing.T) {
	t.Parallel()
	parent := detect(fstest.MapFS{
		"proc/self/cgroup":                {Data: []byte("0::/shared\n")},
		"sys/fs/cgroup/shared/memory.max": {Data: []byte("2147483648\n")},
	})
	for _, child := range []int64{192 << 20, 512 << 20} {
		b := parent.Capped(child)
		if b.EngineBytes() != child/2 || b.GoBytes() != child*3/10 || b.FlushBytes() != child/16 || b.QueueBytes() != child/8 {
			t.Fatalf("explicit child budget not enforced: %+v", b)
		}
		if b.limit != parent.limit || b.group != parent.group || b.current != parent.current {
			t.Fatalf("child cap changed the detected cgroup pressure envelope: %+v vs %+v", b, parent)
		}
		if larger := b.Capped(4 << 30); larger.bytes() != child {
			t.Fatal("subsequent cap widened the child's budget")
		}
	}
	// A delegated cgroup with a lower bound must still win.
	delegated := detect(fstest.MapFS{
		"proc/self/cgroup":                      {Data: []byte("0::/shared/child\n")},
		"sys/fs/cgroup/shared/memory.max":       {Data: []byte("2147483648\n")},
		"sys/fs/cgroup/shared/child/memory.max": {Data: []byte("536870912\n")},
	}).Capped(768 << 20)
	if delegated.EngineBytes() != 256<<20 || delegated.limit != 512<<20 {
		t.Fatalf("delegated cgroup lost to explicit limit: %+v", delegated)
	}
}
