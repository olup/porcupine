package main

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"testing"
	"time"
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

func TestLinuxStoppedExportDiesWithSpawningThread(t *testing.T) {
	t.Parallel()
	command := exec.Command("sleep", "60")
	attachJobResources(command, nil, true)
	started := make(chan error, 1)
	release := make(chan struct{})
	go func() {
		runtime.LockOSThread()
		// Deliberately omit UnlockOSThread: ending this goroutine
		// terminates the task creating the child, as on parent loss.
		started <- command.Start()
		<-release
	}()
	if err := <-started; err != nil {
		close(release)
		t.Fatal(err)
	}
	if err := command.Process.Signal(syscall.SIGSTOP); err != nil {
		close(release)
		_ = command.Process.Kill()
		_ = command.Wait()
		t.Fatal(err)
	}
	close(release)
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	select {
	case result := <-done:
		exit, ok := result.(*exec.ExitError)
		if !ok {
			t.Fatalf("child did not exit from signal: %v", result)
		}
		status, ok := exit.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			t.Fatalf("child did not die with spawning thread: %v", result)
		}
	case <-time.After(2 * time.Second):
		_ = command.Process.Kill()
		<-done
		t.Fatal("stopped child survived loss of spawning thread")
	}
}
