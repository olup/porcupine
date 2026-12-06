package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestLinuxExportJobResourcesFallback(t *testing.T) {
	t.Parallel()
	command := exec.Command("unused")
	attachJobResources(command, nil, true)
	if command.SysProcAttr.UseCgroupFD || command.SysProcAttr.Pdeathsig != syscall.SIGKILL {
		t.Fatal("export fallback must include parent-death kill without cgroup")
	}
	attachJobResources(command, nil, false)
	if command.SysProcAttr.Pdeathsig != 0 {
		t.Fatal("unthrottled runner should drain on parent pipe EOF")
	}
}

func TestLinuxExportChildResumesBeforeShutdown(t *testing.T) {
	t.Parallel()
	// Exercise real Unix signals without opening a hosted service or
	// running a native query. The process itself performs no CPU work.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	command := exec.Command("sleep", "60")
	attachJobResources(command, nil, true)
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	defer command.Process.Kill()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	pipe := &childControlPipe{}
	var stopped, resumed bool
	result := controlJobChild(ctx, pipe, done, func() bool { return true }, true, func(signal os.Signal) error {
		err := command.Process.Signal(signal)
		if signal == syscall.SIGSTOP && err == nil {
			stopped = true
			cancel()
		}
		if signal == syscall.SIGCONT && err == nil {
			resumed = true
		}
		return err
	})
	if result == nil || !stopped || !resumed || !pipe.Closed() {
		t.Fatalf("expected shutdown of resumed process: err=%v stopped=%v resumed=%v closed=%v", result, stopped, resumed, pipe.Closed())
	}
	exit, ok := result.(*exec.ExitError)
	if !ok {
		t.Fatalf("child did not exit from signal: %v", result)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGINT {
		t.Fatalf("child was not interrupted: %v", result)
	}
}

const stoppedExportParentHelper = "PORCUPINE_TEST_STOPPED_EXPORT_PARENT_HELPER"

func TestLinuxStoppedExportDiesWithParent(t *testing.T) {
	t.Parallel()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	parent := exec.CommandContext(ctx, executable, "-test.run=^TestLinuxStoppedExportParentHelper$")
	parent.Env = append(os.Environ(), stoppedExportParentHelper+"=1")
	parent.Stderr = os.Stderr
	stdin, err := parent.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := parent.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := parent.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		// Before acquiring the PID handle, EOF lets the helper clean
		// up its running child itself. Never signal a bare PID.
		_ = stdin.Close()
		if !waited {
			_ = parent.Wait()
		}
	}()
	var pid int
	if _, err := fmt.Fscan(bufio.NewReader(stdout), &pid); err != nil || pid <= 0 {
		t.Fatalf("helper did not report its child's PID: %d, %v", pid, err)
	}
	fd, err := unix.PidfdOpen(pid, 0)
	if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) {
		t.Skip("kernel does not support pidfd")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	statusPath := fmt.Sprintf("/proc/%d/status", pid)
	statusBytes, err := os.ReadFile(statusPath)
	if err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != nil || !strings.Contains(string(statusBytes), fmt.Sprintf("\nPPid:\t%d\n", parent.Process.Pid)) {
		t.Fatal("child is not owned by the live test parent")
	}
	defer func() {
		// Even if the production death signal fails, kill the stopped
		// child through the verified handle, never a reused PID.
		_ = unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0)
	}()
	if err := unix.PidfdSendSignal(fd, unix.SIGSTOP, nil, 0); err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		status, err := os.ReadFile(statusPath)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(status), "\nState:\tT") {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("child did not enter stopped state")
		case <-ticker.C:
		}
	}
	// The helper really dies as a process, not merely by returning
	// from a goroutine (which need not kill its OS thread).
	if err := parent.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	result := parent.Wait()
	waited = true
	exit, ok := result.(*exec.ExitError)
	if !ok {
		t.Fatalf("parent did not die from a signal: %v", result)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("parent did not die from SIGKILL: %v", result)
	}
	events := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	for ctx.Err() == nil {
		n, err := unix.Poll(events, 50)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		// A readable pidfd proves this process exited, even if its
		// reparented zombie has not yet been reaped by init.
		if n > 0 && events[0].Revents&(unix.POLLIN|unix.POLLHUP) != 0 {
			return
		}
	}
	t.Fatal("stopped child survived parent process death")
}

func TestLinuxStoppedExportParentHelper(t *testing.T) {
	t.Parallel()
	if os.Getenv(stoppedExportParentHelper) != "1" {
		t.Skip("subprocess helper")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	command := exec.Command("sleep", "30")
	attachJobResources(command, nil, true)
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = command.Process.Kill()
		_ = command.Wait()
	}()
	if _, err := fmt.Fprintln(os.Stdout, command.Process.Pid); err != nil {
		t.Fatal(err)
	}
	// Stay alive until the test kills us, or clean up on EOF
	// if the test could not safely acquire the child handle.
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
}
