package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/usage"
)

type usageRuntime struct {
	recorder           *usage.Recorder
	store              *usage.Store
	config             usage.Config
	cancel             context.CancelFunc
	done               chan struct{}
	clock              func() time.Time
	sampleParquetBytes func(context.Context, string) (int64, error)
}

func usageMetadata(ctx context.Context, db *sql.DB, key, value string) (string, error) {
	if _, err := db.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES($1,$2) ON CONFLICT(key) DO NOTHING`, key, value); err != nil {
		return "", err
	}
	var current string
	err := db.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key=$1`, key).Scan(&current)
	return current, err
}
func (s *Service) initializeUsage(ctx context.Context, c *usage.Config) error {
	if s.hosted != nil {
		return s.initializeHostedUsage(ctx, c)
	}
	config, err := usage.Normalize(c)
	if err != nil {
		return err
	}
	source, err := usageMetadata(ctx, s.db, "usage_source_id", usage.NewID())
	if err != nil {
		return err
	}
	if _, err = usageMetadata(ctx, s.control, "usage_epoch", usage.NewID()); err != nil {
		return err
	}
	if _, err = usageMetadata(ctx, s.control, "usage_available_since", usage.Stamp(s.clock())); err != nil {
		return err
	}
	clock := s.clock
	recorder := usage.NewRecorder(s.db, source, clock)
	if err = recorder.Recover(ctx); err != nil {
		return err
	}
	s.usage = &usageRuntime{recorder: recorder, store: usage.NewStore(s.control, false, config, clock), config: config, clock: clock}
	if s.lake != nil {
		s.usage.sampleParquetBytes = s.lake.CurrentParquetBytes
	}
	s.eventRules.usage = recorder
	s.queries.SetLocalRecorder(recorder)
	return nil
}
func (s *Service) synchronizeUsage(ctx context.Context) error {
	var err error
	if s.hostedReader != nil {
		err = s.queries.ObserveHostedUsage(ctx)
	}
	if s.usage.recorder != nil {
		err = errors.Join(err, s.usage.recorder.Synchronize(ctx, s.usage.store))
	}
	return err
}

func (s *Service) startUsage() {
	u := s.usage
	if u == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	u.cancel = cancel
	u.done = make(chan struct{})
	go func() {
		defer close(u.done)
		ticker := time.NewTicker(usage.ObservationInterval)
		defer ticker.Stop()
		nextSample, nextHostedSample, nextHostedRecovery := time.Time{}, time.Time{}, time.Time{}
		hostedCursor := ""
		for {
			work, stop := context.WithTimeout(ctx, 30*time.Second)
			_ = s.synchronizeUsage(work)
			if !u.clock().Before(nextSample) {
				if u.sampleParquetBytes != nil && s.hosted == nil {
					_ = u.store.SampleLocalStorage(work, s.db, u.sampleParquetBytes)
				}
				_ = u.store.Prune(work)
				if u.recorder != nil {
					_ = u.recorder.Prune(work, u.config.RetentionDays)
				}
				if s.hostedReader != nil {
					_ = s.queries.PruneHostedUsage(work, u.config.RetentionDays)
				}
				nextSample = u.clock().Add(usage.SampleInterval)
			}
			if s.hostedReader != nil && !u.clock().Before(nextHostedRecovery) {
				if caughtUp, err := s.queries.RecoverHostedUsage(work); err == nil && caughtUp {
					nextHostedRecovery = u.clock().Add(time.Minute)
				}
			}
			stop()
			if s.hosted != nil && !u.clock().Before(nextHostedSample) {
				// Bound storage separately so each loop can observe queries first.
				work, stop = context.WithTimeout(ctx, usage.HostedStorageSampleTimeout)
				next, err := s.sampleHostedUsageStorage(work, hostedCursor)
				stop()
				hostedCursor = next
				nextHostedSample = u.clock().Add(hostedStorageSampleCadence)
				if err == nil && next == "" {
					nextHostedSample = u.clock().Add(hostedStorageSampleIdle)
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}
func (s *Service) stopUsage() {
	u := s.usage
	if u == nil {
		return
	}
	if u.cancel != nil {
		u.cancel()
		<-u.done
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.synchronizeUsage(ctx)
}

const (
	hostedStorageSampleCadence = 30 * time.Second
	hostedStorageSampleIdle    = time.Minute
)

func (s *Service) sampleHostedUsageStorage(ctx context.Context, after string) (string, error) {
	return s.usage.store.SampleHostedStorage(ctx, after, s.hosted.native.HostedCurrentParquetBytes)
}
