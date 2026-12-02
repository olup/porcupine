//go:build darwin && direct_writer_benchmark

package lake

/*
#include <errno.h>
#include <libproc.h>
#include <sys/resource.h>

static int direct_writer_benchmark_cpu_ticks(int pid, uint64_t *ticks) {
	struct rusage_info_v0 usage;
	if (proc_pid_rusage(pid, RUSAGE_INFO_V0, (rusage_info_t *)&usage) != 0) {
		return errno;
	}
	*ticks = usage.ri_user_time + usage.ri_system_time;
	return 0;
}
*/
import "C"

import (
	"errors"
	"syscall"
)

// Darwin reports CPU time in Mach clock ticks. The integral conversion to
// nanoseconds uses the host frequency in the PostgreSQL counter.
func directBenchmarkDarwinCPUTicks(pid uint32) (uint64, error) {
	if pid == 0 {
		return 0, errors.New("missing PostgreSQL backend PID")
	}
	var ticks C.uint64_t
	if errno := C.direct_writer_benchmark_cpu_ticks(C.int(pid), &ticks); errno != 0 {
		return 0, syscall.Errno(errno)
	}
	return uint64(ticks), nil
}
