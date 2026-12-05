package porcupine

import (
	"context"
	"errors"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestHostedMaintenanceWakeDoesNotStartRetiredUploadCleanup(t *testing.T) {
	t.Parallel()
	processedWake := make(chan struct{}, 1)
	var sweeps int
	s := &Service{
		eventRules: &eventRules{clock: func() time.Time {
			processedWake <- struct{}{}
			return time.Now()
		}},
		hosted: &hostedRuntime{
			maintenanceWake: make(chan struct{}, 1),
			native:          &lakeapi.DuckLakeStore{Config: lakeapi.DuckLakeConfig{MaintenanceInterval: time.Hour}},
			recoveryFloor: func(context.Context) (time.Time, error) {
				sweeps++
				return time.Time{}, errors.New("retired sweep started early")
			},
		},
	}
	maintenance := s.startHostedMaintenance(time.Hour, time.Hour)
	s.hosted.wakeMaintenance()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-processedWake:
	case <-ctx.Done():
		t.Error("maintenance did not process capture wake")
	}
	maintenance.stop()
	<-maintenance.done
	if sweeps != 0 {
		t.Fatalf("capture wake ran %d retired upload sweeps before the configured interval", sweeps)
	}
}
