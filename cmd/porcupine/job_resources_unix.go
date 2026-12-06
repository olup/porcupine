//go:build linux || darwin

package main

import (
	"log/slog"
	"os"
	"syscall"
)

func lowerJobPriority(nice int) error {
	if err := syscall.Setpriority(syscall.PRIO_PROCESS, 0, nice); err != nil {
		return err
	}
	return lowerJobThreadPriority(nice)
}

func exitJobMemoryLimit() {
	slog.Warn("colocated job process exceeded memory budget")
	os.Exit(1)
}
