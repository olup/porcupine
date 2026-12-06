package main

import (
	"os"
	"os/exec"
	"syscall"
)

const jobCanSuspend = false

func lowerJobThreadPriority(int) error { return nil }
func cpuPressure() bool                { return false }
func residentBytes() int64 {
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	return usage.Maxrss
}

func prepareJobCgroup(string, int) (*os.File, func()) { return nil, func() {} }
func attachJobResources(*exec.Cmd, *os.File, bool)    {}
