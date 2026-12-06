package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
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
		{[]string{"_job-child", "--memory-mb", "192", "--kinds", "export"}, "jobs", "export", false, true},
		{[]string{"_job-child", "--memory-mb", "192", "--kinds="}, "jobs", "", false, false},
		{[]string{"_job-child", "--memory-mb", "191"}, "jobs", "", false, false},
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

func TestColocatedJobMemoryDefaults(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		workerMB int64
		kinds    []string
		want     int
	}{
		{2048, nil, 768},
		{4096, nil, 768},
		{2048, []string{"compact", "export"}, 768},
		{2048, []string{"compact"}, 512},
		{2048, []string{"export"}, 512},
		{1707, nil, 640},
		{1706, nil, 426},
		{1536, nil, 384},
		{1024, nil, 256},
		{512, nil, 192},
	} {
		if got := defaultJobMemoryMB(test.workerMB<<19, test.kinds); got != test.want {
			t.Fatalf("worker=%d MiB kinds=%v: memory=%d, want %d", test.workerMB, test.kinds, got, test.want)
		}
	}
	for _, test := range []struct {
		body string
		want int
	}{
		{`{"jobs":{"memory_mb":512}}`, 512},
		{`{"jobs":{"memory_mb":640}}`, 640},
		{`{"jobs":{"memory_mb":32768}}`, 32768},
		{`{"jobs":{"memory_mb":191}}`, 0},
		{`{"jobs":{"memory_mb":32769}}`, 0},
	} {
		s, err := readSettings(strings.NewReader(test.body))
		if err != nil {
			t.Fatal(err)
		}
		_, _, _, _, got, err := s.jobConfig()
		if test.want == 0 {
			if err == nil {
				t.Fatalf("accepted invalid explicit memory: %s", test.body)
			}
		} else if err != nil || got != test.want {
			t.Fatalf("explicit memory %s: got %d, err %v", test.body, got, err)
		}
	}
}

func TestColocatedJobChildSplit(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		kinds       []string
		budget      int
		wantKinds   []string
		wantBudgets []int
	}{
		{nil, 768, []string{"compact", "export"}, []int{384, 384}},
		{[]string{"export", "compact"}, 640, []string{"compact", "export"}, []int{320, 320}},
		{nil, 641, []string{"compact", "export"}, []int{321, 320}},
		{nil, 639, []string{"mixed"}, []int{639}},
		{nil, 512, []string{"mixed"}, []int{512}},
		{nil, 192, []string{"mixed"}, []int{192}},
		{[]string{"compact"}, 512, []string{"compact"}, []int{512}},
		{[]string{"export"}, 192, []string{"export"}, []int{192}},
		{nil, 32768, []string{"compact", "export"}, []int{16384, 16384}},
	} {
		children := (childJobs{memoryMB: test.budget, kinds: test.kinds, configPath: "explicit.json", explicitConfig: true}).split()
		var kinds []string
		var budgets []int
		for _, child := range children {
			kinds = append(kinds, child.kind())
			budgets = append(budgets, child.memoryMB)
			if child.configPath != "explicit.json" || !child.explicitConfig {
				t.Fatal("child lost explicit configuration")
			}
		}
		if !reflect.DeepEqual(kinds, test.wantKinds) || !reflect.DeepEqual(budgets, test.wantBudgets) {
			t.Fatalf("kinds=%v budget=%d: split %v %v", test.kinds, test.budget, kinds, budgets)
		}
	}
	if jobNice([]string{"export"}) <= jobNice([]string{"compact"}) {
		t.Fatal("export must have lower CPU priority than compaction")
	}
}

func TestColocatedExportDutyCycle(t *testing.T) {
	t.Parallel()
	var duty exportDutyCycle
	for range 20 {
		if duty.pause(false) {
			t.Fatal("quiet export was paused")
		}
	}
	// Every fixed-size pressure period grants at least one full run quantum,
	// including the severe-pressure period long enough to renew job leases.
	periods := make([]int, 0, exportPressureRamp/exportModerate+4)
	for range exportPressureRamp / exportModerate {
		periods = append(periods, exportModerate)
	}
	for range 4 {
		periods = append(periods, exportSevere)
	}
	for _, period := range periods {
		for i := 0; i < period; i++ {
			if paused := duty.pause(true); paused != (i != 0) {
				t.Fatalf("period=%d tick=%d paused=%v", period, i, paused)
			}
		}
	}
	running := 0
	for range exportRecovery {
		if !duty.pause(false) {
			running++
		}
	}
	if running != (exportRecovery+exportModerate-1)/exportModerate {
		t.Fatalf("clear recovery must be paced: %d run quanta", running)
	}
	for range 20 {
		if duty.pause(false) {
			t.Fatal("export did not recover full speed")
		}
	}
	if duty.pause(true) || !duty.pause(true) {
		t.Fatal("new pressure did not restart moderate pacing")
	}
}

type childControlPipe struct {
	mu     sync.Mutex
	buffer bytes.Buffer
	closed bool
}

func (p *childControlPipe) Write(data []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.buffer.Write(data)
}

func (p *childControlPipe) Bytes() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return bytes.Clone(p.buffer.Bytes())
}

func (p *childControlPipe) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	return nil
}

func (p *childControlPipe) Closed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

func TestColocatedChildControlPressureAndShutdown(t *testing.T) {
	t.Parallel()
	for _, throttle := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			result := make(chan error, 1)
			pipe := &childControlPipe{}
			var stateMu sync.Mutex
			var paused bool
			var stoppedAt time.Time
			var stops, continues int
			var pressured atomic.Bool
			pressured.Store(true)
			snapshot := func() (bool, int, int) {
				stateMu.Lock()
				defer stateMu.Unlock()
				return paused, stops, continues
			}
			signal := func(sig os.Signal) error {
				stateMu.Lock()
				defer stateMu.Unlock()
				switch sig {
				case syscall.SIGSTOP:
					if paused || !throttle {
						t.Error("unexpected process suspension")
					}
					paused = true
					stoppedAt = time.Now()
					stops++
				case syscall.SIGCONT:
					if !paused || time.Since(stoppedAt) > exportJobQuantum {
						t.Error("unbounded suspension")
					}
					paused = false
					continues++
				case os.Interrupt:
					if paused || !pipe.Closed() {
						t.Error("shutdown did not resume child and close pipe before interrupt")
					}
					done <- nil
				default:
					t.Errorf("unexpected signal %s", sig)
					done <- errors.New("unexpected signal")
				}
				return nil
			}
			go func() {
				result <- controlJobChild(ctx, pipe, done, func() bool {
					if suspended, _, _ := snapshot(); suspended {
						t.Error("child remained suspended across pressure read")
					}
					return pressured.Load()
				}, throttle, signal)
			}()
			time.Sleep(2500*time.Millisecond + time.Millisecond)
			synctest.Wait()
			if !bytes.Equal(pipe.Bytes(), []byte{1}) {
				t.Fatalf("pressure gate: %v", pipe.Bytes())
			}
			if _, stops, _ := snapshot(); throttle && stops == 0 {
				t.Fatal("sustained pressure never paced export")
			}
			pressured.Store(false)
			time.Sleep(251 * time.Millisecond)
			synctest.Wait()
			if !bytes.Equal(pipe.Bytes(), []byte{1, 0}) {
				t.Fatalf("claim gate did not clear immediately: %v", pipe.Bytes())
			}
			time.Sleep(4 * time.Second)
			synctest.Wait()
			quietPaused, quietStops, quietContinues := snapshot()
			if quietPaused || quietStops != quietContinues {
				t.Fatal("quiet child remained suspended")
			}
			time.Sleep(time.Second)
			synctest.Wait()
			if _, stops, _ := snapshot(); stops != quietStops {
				t.Fatal("clear pressure did not restore full speed")
			}
			pressured.Store(true)
			time.Sleep(202 * time.Millisecond)
			synctest.Wait()
			if suspended, _, _ := snapshot(); throttle && !suspended {
				t.Fatal("test must cancel a suspended export")
			}
			cancel()
			if err := <-result; err != nil {
				t.Fatal(err)
			}
			if suspended, stops, continues := snapshot(); suspended || stops != continues {
				t.Fatal("shutdown left a suspended child")
			}
		})
	}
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
