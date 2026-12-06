package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

const jobCanSuspend = true

func lowerJobThreadPriority(nice int) error {
	// Linux nice is per-thread. Existing runtime threads need adjusting too.
	entries, err := os.ReadDir("/proc/self/task")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		tid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		if err := syscall.Setpriority(syscall.PRIO_PROCESS, tid, nice); err != nil && err != syscall.ESRCH {
			return err
		}
	}
	// Prefer evicting jobs over capture under shared-cgroup OOM, and
	// evict exports first to preserve compaction progress.
	oomScore := "500"
	if nice == exportJobNice {
		oomScore = "750"
	}
	_ = os.WriteFile("/proc/self/oom_score_adj", []byte(oomScore), 0)
	return nil
}

func residentBytes() int64 {
	data, _ := os.ReadFile("/proc/self/statm")
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0
	}
	pages, _ := strconv.ParseInt(fields[1], 10, 64)
	return pages * int64(os.Getpagesize())
}

func cpuPressure() bool {
	var data []byte
	if group := jobCgroupPath(); group != "" {
		data, _ = os.ReadFile(filepath.Join(group, "cpu.pressure"))
	}
	if len(data) == 0 {
		data, _ = os.ReadFile("/proc/pressure/cpu")
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "some ") {
			continue
		}
		for _, field := range strings.Fields(line) {
			if raw, ok := strings.CutPrefix(field, "avg10="); ok {
				value, _ := strconv.ParseFloat(raw, 64)
				return value > 20
			}
		}
	}
	return false
}

func jobCgroupPath() string {
	data, _ := os.ReadFile("/proc/self/cgroup")
	for _, line := range strings.Split(string(data), "\n") {
		if rel, ok := strings.CutPrefix(line, "0::"); ok {
			return filepath.Join("/sys/fs/cgroup", filepath.Clean("/"+rel))
		}
	}
	return ""
}

// Use an already delegated cgroup v2 subtree when available. Creating or
// enabling controllers in the parent's group would alter capture's limits.
func prepareJobCgroup(kind string, memoryMB int) (*os.File, func()) {
	parent := jobCgroupPath()
	noop := func() {}
	if parent == "" {
		return nil, noop
	}
	group := filepath.Join(parent, "porcupine-jobs-"+strconv.Itoa(os.Getpid())+"-"+kind)
	if err := os.Mkdir(group, 0755); err != nil {
		return nil, noop
	}
	cleanup := func() { _ = os.Remove(group) }
	if err := os.WriteFile(filepath.Join(group, "memory.max"), []byte(strconv.FormatInt(int64(memoryMB)<<20, 10)), 0); err != nil {
		cleanup()
		return nil, noop
	}
	weight := "10"
	if kind == "export" {
		weight = "1"
	}
	_ = os.WriteFile(filepath.Join(group, "cpu.weight"), []byte(weight), 0)
	dir, err := os.Open(group)
	if err != nil {
		cleanup()
		return nil, noop
	}
	return dir, func() { dir.Close(); cleanup() }
}

func attachJobResources(command *exec.Cmd, group *os.File, export bool) {
	attributes := &syscall.SysProcAttr{}
	if group != nil {
		attributes.UseCgroupFD, attributes.CgroupFD = true, int(group.Fd())
	}
	if export {
		// A stopped export cannot observe EOF on the supervisor pipe.
		// The kernel must terminate it if the spawning thread dies.
		attributes.Pdeathsig = syscall.SIGKILL
	}
	command.SysProcAttr = attributes
}
