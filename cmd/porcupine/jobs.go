package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/olup/porcupine/internal/porcupine"
	"github.com/olup/porcupine/internal/workermemory"
)

type jobCommand struct {
	roles, kinds  string
	untilIdle     bool
	childMemoryMB int
}

func parseJobCommand(args []string) (jobCommand, error) {
	var options jobCommand
	if len(args) == 0 {
		return options, nil
	}
	var flags *flag.FlagSet
	switch args[0] {
	case "serve":
		flags = flag.NewFlagSet("serve", flag.ContinueOnError)
		flags.StringVar(&options.roles, "roles", "", "server roles")
	case "job":
		if len(args) < 2 || args[1] != "run" {
			return options, errors.New("usage: porcupine job run [--kinds compact,export] [--until-idle]")
		}
		args = args[1:]
		flags = flag.NewFlagSet("job run", flag.ContinueOnError)
		flags.StringVar(&options.kinds, "kinds", "", "job kinds")
		flags.BoolVar(&options.untilIdle, "until-idle", false, "stop after the queue is idle")
		options.roles = "jobs"
	case "_job-child":
		flags = flag.NewFlagSet("job child", flag.ContinueOnError)
		flags.IntVar(&options.childMemoryMB, "memory-mb", 0, "child memory budget")
		flags.StringVar(&options.kinds, "kinds", "", "child job kinds")
		options.roles = "jobs"
	default:
		return options, errors.New("usage: porcupine [--config FILE] [serve [--roles ROLES]|job run|--version|init|config check|config install|restore-native-backup]")
	}
	flags.SetOutput(io.Discard)
	if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 {
		return options, errors.New("invalid server or job command options")
	}
	emptyFlag := false
	flags.Visit(func(f *flag.Flag) {
		emptyFlag = emptyFlag || (f.Name == "roles" || f.Name == "kinds") && f.Value.String() == ""
	})
	if emptyFlag || args[0] == "_job-child" && options.childMemoryMB < 192 {
		return options, errors.New("invalid server or job command options")
	}
	return options, nil
}

func (s settings) jobConfig() (porcupine.RoleSet, []string, int, int, int, error) {
	roles, err := porcupine.ParseRoles(s.get("PORCUPINE_ROLES"))
	if err != nil {
		return 0, nil, 0, 0, 0, err
	}
	kinds := parseJobKinds(s.get("PORCUPINE_JOB_KINDS"))
	concurrency := 1
	if raw := s.get("PORCUPINE_JOB_CONCURRENCY"); raw != "" {
		concurrency, err = strconv.Atoi(raw)
		if err != nil || concurrency < 1 || concurrency > 16 {
			return 0, nil, 0, 0, 0, errors.New("PORCUPINE_JOB_CONCURRENCY must be between 1 and 16")
		}
	}
	exportConcurrency := 1
	if raw := s.get("PORCUPINE_JOB_EXPORT_CONCURRENCY"); raw != "" {
		exportConcurrency, err = strconv.Atoi(raw)
		if err != nil || exportConcurrency < 1 || exportConcurrency > 16 {
			return 0, nil, 0, 0, 0, errors.New("PORCUPINE_JOB_EXPORT_CONCURRENCY must be between 1 and 16")
		}
	}
	memoryMB := defaultJobMemoryMB(workermemory.Detect().EngineBytes(), kinds)
	if raw := s.get("PORCUPINE_JOB_MEMORY_MB"); raw != "" {
		memoryMB, err = strconv.Atoi(raw)
		if err != nil || memoryMB < 192 || memoryMB > 32768 {
			return 0, nil, 0, 0, 0, errors.New("PORCUPINE_JOB_MEMORY_MB must be between 192 and 32768")
		}
	}
	return roles, kinds, concurrency, exportConcurrency, memoryMB, nil
}

const (
	minSplitJobMemoryMB = 640
	maxSplitJobMemoryMB = 768
)

func defaultJobMemoryMB(engineBytes int64, kinds []string) int {
	// A dual runner may use up to 3/8 of the detected total worker
	// allocation. Below the split floor, keep the previous mixed runner
	// allocation rather than start two memory-starved processes.
	combined := min(maxSplitJobMemoryMB, int(engineBytes*3/4/(1<<20)))
	if len(kinds) != 1 && combined >= minSplitJobMemoryMB {
		return combined
	}
	return max(192, min(512, int(engineBytes/2/(1<<20))))
}

func (s settings) jobAutoscalingConfig() (maximum, budget int, err error) {
	maximum, budget = porcupine.DefaultJobMaxRecommendedRunners, porcupine.DefaultJobPostgresStatementsPerSecond
	for _, setting := range []struct {
		name   string
		target *int
		limit  int
	}{
		{"PORCUPINE_JOB_MAX_RECOMMENDED_RUNNERS", &maximum, 10000},
		{"PORCUPINE_JOB_POSTGRES_STATEMENTS_PER_SECOND", &budget, 1000000},
	} {
		if raw := s.get(setting.name); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > setting.limit {
				return 0, 0, errors.New(setting.name + " must be between 1 and " + strconv.Itoa(setting.limit))
			}
			*setting.target = n
		}
	}
	return maximum, budget, nil
}

func parseJobKinds(raw string) []string {
	if raw == "" {
		return nil
	}
	kinds := strings.Split(raw, ",")
	for i := range kinds {
		kinds[i] = strings.TrimSpace(kinds[i])
	}
	return kinds
}

const jobShutdownGrace = 5 * time.Second

func runJobs(ctx context.Context, config porcupine.Config, untilIdle bool, paused func() bool) error {
	return runJobProcess(ctx, jobShutdownGrace, func() error {
		return runJobService(ctx, config, untilIdle, paused)
	})
}

// The CLI process can exit on a native call that does not return after
// cancellation. Do not close its storage concurrently or release the lease
// until the call actually returns; the next process recovers expired leases.
func runJobProcess(ctx context.Context, grace time.Duration, run func() error) error {
	done := make(chan error, 1)
	go func() { done <- run() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return &serverFailure{stage: "shutdown_jobs", err: context.DeadlineExceeded}
	}
}

func runJobService(ctx context.Context, config porcupine.Config, untilIdle bool, paused func() bool) (result error) {
	s, err := porcupine.Open(config)
	if err != nil {
		return &serverFailure{stage: "open_jobs", err: err}
	}
	defer func() {
		if err := s.Close(); err != nil {
			result = errors.Join(result, &serverFailure{stage: "close_jobs", err: err})
		}
	}()
	if err := s.RunHostedJobs(ctx, config.JobKinds, config.JobConcurrency, config.JobExportConcurrency, untilIdle, paused); err != nil && ctx.Err() == nil {
		return &serverFailure{stage: "run_jobs", err: err}
	}
	return nil
}

func childJobRunner(ctx context.Context, config porcupine.Config, memoryMB int) error {
	if err := lowerJobPriority(jobNice(config.JobKinds)); err != nil {
		return &serverFailure{stage: "job_priority", err: err}
	}
	// A private inherited pipe conveys admission pressure and provides a parent
	// death notification. Until the first message, do not claim work.
	pipe := os.NewFile(3, "job pressure")
	defer pipe.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var paused atomic.Bool
	paused.Store(true)
	go func() {
		var state [1]byte
		for {
			if _, err := io.ReadFull(pipe, state[:]); err != nil {
				cancel()
				return
			}
			paused.Store(state[0] != 0)
		}
	}()
	// Enforce the budget while draining too, not merely while accepting
	// additional units.
	memoryLifetime, stopMemory := context.WithCancel(context.Background())
	defer stopMemory()
	limitJobMemory(memoryLifetime, memoryMB)
	// The DuckLake allocator needs the same child budget even when cgroup
	// delegation failed and /proc only exposes the larger parent group.
	config.DuckLake.HostedJobMemoryMB = memoryMB
	return runJobs(ctx, config, false, paused.Load)
}

type childJobs struct {
	configPath     string
	explicitConfig bool
	memoryMB       int
	kinds          []string
}

const (
	compactJobNice = 10
	exportJobNice  = 19
)

func jobNice(kinds []string) int {
	if len(kinds) == 1 && kinds[0] == "export" {
		return exportJobNice
	}
	return compactJobNice
}

func (j childJobs) kind() string {
	if len(j.kinds) == 1 {
		return j.kinds[0]
	}
	return "mixed"
}

func (j childJobs) split() []childJobs {
	if len(j.kinds) == 0 {
		j.kinds = []string{"compact", "export"}
	}
	// Smaller processes can repeatedly hit the RSS watchdog while
	// compacting. Keep the mixed runner unless both can get 320 MiB.
	if len(j.kinds) == 1 || j.memoryMB < minSplitJobMemoryMB {
		return []childJobs{j}
	}
	compact, export := j, j
	compact.kinds, export.kinds = []string{"compact"}, []string{"export"}
	compact.memoryMB = (j.memoryMB + 1) / 2
	export.memoryMB = j.memoryMB - compact.memoryMB
	return []childJobs{compact, export}
}

func (j childJobs) supervise(ctx context.Context, pressure func() bool) {
	executable, err := os.Executable()
	if err != nil {
		slog.Warn("cannot resolve jobs executable")
		return
	}
	specs := j.split()
	if len(specs) == 1 && specs[0].kind() == "mixed" {
		slog.Warn("colocated jobs share a process below the split memory floor", "memory_mb", j.memoryMB)
	}
	var children sync.WaitGroup
	for _, child := range specs {
		children.Go(func() { child.superviseExecutable(ctx, executable, pressure) })
	}
	children.Wait()
}

func (j childJobs) superviseExecutable(ctx context.Context, executable string, pressure func() bool) {
	// Linux parent-death signals follow the thread that spawned the child.
	// Keep that OS thread alive until its (potentially stopped) child exits.
	if j.kind() == "export" && jobCanSuspend {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
	}
	backoff := time.Second
	for ctx.Err() == nil {
		started := time.Now()
		err := j.run(ctx, executable, pressure)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Warn("colocated jobs exited; retrying", "kind", j.kind(), "retry_seconds", backoff.Seconds())
		}
		if time.Since(started) > time.Minute {
			backoff = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Minute)
	}
}

func (j childJobs) run(ctx context.Context, executable string, pressure func() bool) error {
	reader, writer, err := os.Pipe()
	if err != nil {
		return err
	}
	defer reader.Close()
	defer writer.Close()
	scratch, err := os.MkdirTemp("", "porcupine-job-child-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(scratch)
	cgroup, cleanup := prepareJobCgroup(j.kind(), j.memoryMB)
	defer cleanup()
	args := []string{"_job-child", "--memory-mb", strconv.Itoa(j.memoryMB)}
	if len(j.kinds) > 0 {
		args = append(args, "--kinds", strings.Join(j.kinds, ","))
	}
	if j.explicitConfig {
		args = append(args, "--config", j.configPath)
	}
	newCommand := func(group *os.File) *exec.Cmd {
		command := exec.Command(executable, args...)
		command.ExtraFiles = []*os.File{reader}
		command.Env = append(os.Environ(), "TMPDIR="+scratch)
		command.Stdout, command.Stderr = os.Stdout, os.Stderr
		attachJobResources(command, group, j.kind() == "export")
		return command
	}
	command := newCommand(cgroup)
	if err := command.Start(); err != nil {
		if cgroup == nil {
			return err
		}
		// Some container seccomp profiles reject clone3 despite delegation.
		// The child's RSS watchdog still applies on that platform.
		command = newCommand(nil)
		if err := command.Start(); err != nil {
			return err
		}
	}
	reader.Close()
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	return controlJobChild(ctx, writer, done, func() bool {
		return pressure() || cpuPressure()
	}, j.kind() == "export" && jobCanSuspend, command.Process.Signal)
}

const (
	exportJobQuantum   = 50 * time.Millisecond
	exportModerate     = 4  // 25% run
	exportSevere       = 10 // 10% run
	exportPressureRamp = int(1200 * time.Millisecond / exportJobQuantum)
	exportRecovery     = int(3 * time.Second / exportJobQuantum)
)

type exportDutyCycle struct {
	pressureTicks, clearTicks, phase int
}

func (d *exportDutyCycle) pause(pressured bool) bool {
	if pressured {
		d.pressureTicks = min(d.pressureTicks+1, exportPressureRamp+1)
		d.clearTicks = 0
	} else {
		if d.pressureTicks == 0 {
			return false
		}
		d.clearTicks++
		if d.clearTicks > exportRecovery {
			*d = exportDutyCycle{}
			return false
		}
	}
	// During recovery, leave a clear window for the compactor's claim
	// poll before restoring export speed. The admission pipe still
	// transmits the current pressure sample without this hysteresis.
	period := exportModerate
	if pressured && d.pressureTicks > exportPressureRamp {
		period = exportSevere
	}
	d.phase %= period
	pause := d.phase != 0
	d.phase = (d.phase + 1) % period
	return pause
}

func controlJobChild(ctx context.Context, writer io.WriteCloser, done <-chan error, pressure func() bool, throttle bool, signal func(os.Signal) error) error {
	quantum := 250 * time.Millisecond
	if throttle {
		quantum = exportJobQuantum
	}
	last := byte(255)
	var duty exportDutyCycle
	terminate := func(err error) error {
		_ = signal(syscall.SIGKILL)
		<-done
		return err
	}
	for {
		pressured := pressure()
		state := byte(0)
		if pressured {
			state = 1
		}
		if state != last {
			if _, err := writer.Write([]byte{state}); err != nil {
				return terminate(err)
			}
			last = state
		}
		stopped := throttle && duty.pause(pressured)
		if stopped {
			if err := signal(syscall.SIGSTOP); err != nil {
				return terminate(err)
			}
		}
		timer := time.NewTimer(quantum)
		select {
		case err := <-done:
			timer.Stop()
			return err
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		// Resume before sampling pressure or shutting down; no blocking
		// pipe write or storage call can extend a deliberate suspension.
		if stopped {
			if err := signal(syscall.SIGCONT); err != nil {
				return terminate(err)
			}
		}
		if ctx.Err() != nil {
			_ = writer.Close()
			_ = signal(os.Interrupt)
			select {
			case err := <-done:
				return err
			case <-time.After(7 * time.Second):
				_ = signal(syscall.SIGKILL)
				return <-done
			}
		}
	}
}
