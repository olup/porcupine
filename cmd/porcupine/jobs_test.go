package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/porcupine"
)

func TestJobCommandOptions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		argv         []string
		roles, kinds string
		idle         bool
		valid        bool
	}{
		{nil, "", "", false, true},
		{[]string{"serve"}, "", "", false, true},
		{[]string{"serve", "--roles", "capture,query"}, "capture,query", "", false, true},
		{[]string{"job", "run", "--kinds", "compact", "--until-idle"}, "jobs", "compact", true, true},
		{[]string{"job", "run", "--kinds="}, "jobs", "", false, false},
		{[]string{"serve", "--roles="}, "", "", false, false},
		{[]string{"serve", "--until-idle"}, "", "", false, false},
		{[]string{"job", "run", "garbage"}, "jobs", "", false, false},
		{[]string{"nonsense"}, "", "", false, false},
	} {
		got, err := parseJobCommand(tc.argv)
		if (err == nil) != tc.valid || tc.valid && (got.roles != tc.roles || got.kinds != tc.kinds || got.untilIdle != tc.idle) {
			t.Fatalf("%v: %+v, %v", tc.argv, got, err)
		}
	}
}

func TestColocatedJobSupervisorRestartsChild(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("subprocess restart journey")
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	marker, launcher := filepath.Join(dir, "started"), filepath.Join(dir, "child")
	// The launcher adapts the test binary to the same child-exec contract.
	script := fmt.Sprintf("#!/bin/sh\nexport JOB_CHILD_TEST_FILE=%q\nexec %q -test.run=^TestColocatedJobCrashChild$\n", marker, executable)
	if err := os.WriteFile(launcher, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		childJobs{memoryMB: 512}.superviseExecutable(ctx, launcher, func() bool { return true })
	}()
	defer func() { cancel(); <-done }()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		data, _ := os.ReadFile(marker)
		if lines := strings.Fields(string(data)); len(lines) >= 2 && lines[0] != lines[1] {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("child was not restarted after crash")
		case <-ticker.C:
		}
	}
}

func TestColocatedJobCrashChild(t *testing.T) {
	t.Parallel()
	marker := os.Getenv("JOB_CHILD_TEST_FILE")
	if marker == "" {
		t.Skip("subprocess helper")
	}
	// The inherited parent-pressure pipe is live.
	pipe := os.NewFile(3, "job pressure")
	defer pipe.Close()
	var state [1]byte
	if _, err := pipe.Read(state[:]); err != nil || state[0] != 1 {
		t.Fatal("missing initial pressure state", err, state)
	}
	f, err := os.OpenFile(marker, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintln(f, os.Getpid()); err != nil {
		t.Fatal(err)
	}
	f.Close()
	os.Exit(1)
}

func TestJobProcessShutdownGrace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		started, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
		defer func() { close(release); <-returned }()
		go func() {
			<-started
			cancel()
		}()
		err := runJobProcess(ctx, 5*time.Second, func() error {
			close(started)
			defer close(returned)
			<-release // Native operation ignoring cancellation.
			return nil
		})
		var failure *serverFailure
		if !errors.As(err, &failure) || failure.stage != "shutdown_jobs" || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected shutdown result: %v", err)
		}
		select {
		case <-returned:
			t.Fatal("run returned before native work completed")
		default:
		}
	})
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := runJobProcess(ctx, 5*time.Second, func() error {
			cancel()
			time.Sleep(time.Second)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestJobAutoscalingConfig(t *testing.T) {
	t.Parallel()
	maximum, budget, err := (settings{}).jobAutoscalingConfig()
	if err != nil || maximum != porcupine.DefaultJobMaxRecommendedRunners || budget != porcupine.DefaultJobPostgresStatementsPerSecond {
		t.Fatalf("defaults: %d %d %v", maximum, budget, err)
	}
	values, err := readSettings(strings.NewReader(`{"jobs":{"max_recommended_runners":8,"postgres_statements_per_second":12}}`))
	if err != nil {
		t.Fatal(err)
	}
	maximum, budget, err = values.jobAutoscalingConfig()
	if err != nil || maximum != 8 || budget != 12 {
		t.Fatalf("configured: %d %d %v", maximum, budget, err)
	}
	for _, values := range []settings{
		{"PORCUPINE_JOB_MAX_RECOMMENDED_RUNNERS": "0"},
		{"PORCUPINE_JOB_MAX_RECOMMENDED_RUNNERS": "10001"},
		{"PORCUPINE_JOB_POSTGRES_STATEMENTS_PER_SECOND": "-1"},
		{"PORCUPINE_JOB_POSTGRES_STATEMENTS_PER_SECOND": "invalid"},
	} {
		if _, _, err := values.jobAutoscalingConfig(); err == nil {
			t.Fatalf("accepted %v", values)
		}
	}
}
