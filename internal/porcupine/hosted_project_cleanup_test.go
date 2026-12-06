package porcupine

import (
	"context"
	"errors"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestHostedProjectCleanupRecoveryFloor(t *testing.T) {
	t.Parallel()
	cut := time.Date(2026, time.October, 10, 10, 0, 0, 0, time.UTC)
	grace := 10 * time.Hour
	config := lakeapi.DuckLakeConfig{RestoreWindow: 8 * time.Hour, RestoreMaxReaderTime: time.Hour, RestoreSafetyMargin: time.Hour, CleanupGrace: grace}
	for _, test := range []struct {
		name      string
		observed  time.Time
		floor     time.Time
		floorErr  error
		noSource  bool
		permitted bool
		none      bool
		want      string
	}{
		{name: "unknown", observed: cut.Add(grace), noSource: true, want: "recovery floor not configured"},
		{name: "unavailable", observed: cut.Add(grace), floorErr: errors.New("offline"), want: "recovery floor unavailable or invalid"},
		{name: "zero", observed: cut.Add(grace), want: "recovery floor unavailable or invalid"},
		{name: "oldest target precedes inventory", observed: cut.Add(grace), floor: cut.Add(-time.Microsecond), want: "recovery floor older than inventory"},
		{name: "floor is in the future", observed: cut.Add(grace), floor: cut.Add(grace + time.Microsecond), want: "recovery floor unavailable or invalid"},
		{name: "grace has not elapsed", observed: cut.Add(grace - time.Microsecond), floor: cut, want: "cleanup grace not elapsed"},
		{name: "cut and grace both covered", observed: cut.Add(grace), floor: cut, permitted: true},
		{name: "no restore before grace", observed: cut.Add(grace - time.Microsecond), noSource: true, none: true, want: "cleanup grace not elapsed"},
		{name: "no restore at grace", observed: cut.Add(grace), noSource: true, none: true, permitted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			h := &hostedRuntime{native: &lakeapi.DuckLakeStore{Config: config}}
			if test.none {
				h.native.Config.RestoreFloorNone = true
				h.native.Config.RestoreWindow = 0
			}
			if !test.noSource {
				h.recoveryFloor = func(context.Context) (time.Time, error) { return test.floor, test.floorErr }
			}
			err := h.checkCleanupRecoveryFloor(t.Context(), test.observed, cut)
			if test.permitted && err != nil || !test.permitted && !errors.Is(err, lakeapi.ErrHostedCleanupGuard) {
				t.Fatalf("permitted = %v, got %v", test.permitted, err)
			}
			if reason := lakeapi.CleanupWaitingReason(err); reason != test.want {
				t.Fatalf("waiting reason = %q, want %q", reason, test.want)
			}
		})
	}
}

func TestHostedProjectCleanupWaitingSummary(t *testing.T) {
	t.Parallel()
	var progress hostedProjectCleanupProgress
	now := time.Now()
	status := HostedProjectCleanupStatus{WaitingProjects: 2, WaitingReasons: map[string]int{"cleanup grace not elapsed": 2}}
	progress.record(now, status)
	progress.record(now.Add(time.Minute), status)
	if !progress.lastLog.Equal(now) || progress.snapshot().WaitingProjects != 2 {
		t.Fatal("wait summary was repeated or lost")
	}
	progress.record(now.Add(5*time.Minute), status)
	if !progress.lastLog.Equal(now.Add(5 * time.Minute)) {
		t.Fatal("wait summary was not refreshed")
	}
	progress.record(now.Add(6*time.Minute), HostedProjectCleanupStatus{})
	if progress.snapshot().WaitingProjects != 0 {
		t.Fatal("completed sweep retained stale waits")
	}
}
