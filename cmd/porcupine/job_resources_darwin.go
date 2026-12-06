package main

import (
	"os"
	"os/exec"
	"syscall"
)

func lowerJobThreadPriority() error { return nil }
func cpuPressure() bool             { return false }
func residentBytes() int64 {
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	return usage.Maxrss
}

func prepareJobCgroup(int) (*os.File, func()) { return nil, func() {} }
func attachJobCgroup(*exec.Cmd, *os.File)     {}
