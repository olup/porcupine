//go:build linux || darwin

package main

import (
	"log/slog"
	"os"
	"syscall"
)

func lowerJobPriority() error {
	if err := syscall.Setpriority(syscall.PRIO_PROCESS, 0, 10); err != nil {
		return err
	}
	return lowerJobThreadPriority()
}

func exitJobMemoryLimit() {
	slog.Warn("colocated job process exceeded memory budget")
	os.Exit(1)
}
