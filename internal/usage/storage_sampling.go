package usage

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const hostedStorageSampleBatch = 32

// HostedStorageSampleTimeout bounds one page of measurements and publication.
const HostedStorageSampleTimeout = 10 * time.Second

// SampleLocalStorage measures the projects in a standalone journal and
// publishes each sample through the control store's project anchor.
func (s *Store) SampleLocalStorage(ctx context.Context, journal *sql.DB, readBytes func(context.Context, string) (int64, error)) error {
	after := ""
	for {
		rows, err := journal.QueryContext(ctx, `SELECT id,tenant_id FROM projects WHERE id>$1 ORDER BY id LIMIT 100`, after)
		if err != nil {
			return err
		}
		type project struct{ id, tenant string }
		batch := []project{}
		for rows.Next() {
			var p project
			if err = rows.Scan(&p.id, &p.tenant); err != nil {
				rows.Close()
				return err
			}
			batch = append(batch, p)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		for _, p := range batch {
			after = p.id
			bytes, e := readBytes(ctx, p.id)
			if e != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				continue
			}
			at := s.Clock()
			if e = s.RecordStorageSample(ctx, StorageSample{TenantID: p.tenant, ProjectID: p.id, Day: Day(at), ObservedAt: Stamp(at), Bytes: bytes}); e != nil {
				return e
			}
		}
	}
}

// SampleHostedStorage measures one bounded page of projects, after the
// cursor, whose sample for the current UTC day is missing or older than
// SampleInterval. Every worker runs it with its own cursor. The freshness
// filter shares the hourly cadence between workers; two workers measuring
// the same project only replace that day's latest sample. Bytes come from
// DuckLake metadata in PostgreSQL, never an S3 listing. It returns the next
// cursor, or "" after the last page.
func (s *Store) SampleHostedStorage(ctx context.Context, after string, readBytes func(context.Context, string) (int64, error)) (string, error) {
	at := s.Clock()
	rows, err := s.DB.QueryContext(ctx, `SELECT p.id,p.tenant_id FROM projects p
LEFT JOIN usage_storage_samples u ON u.tenant_id=p.tenant_id AND u.project_id=p.id AND u.day_start=$2
WHERE p.id>$1 AND (u.observed_at IS NULL OR u.observed_at<$3) ORDER BY p.id LIMIT $4`,
		after, Day(at), Stamp(at.Add(-SampleInterval)), hostedStorageSampleBatch)
	if err != nil {
		return after, err
	}
	type project struct{ id, tenant string }
	batch := []project{}
	for rows.Next() {
		var p project
		if err = rows.Scan(&p.id, &p.tenant); err != nil {
			rows.Close()
			return after, err
		}
		batch = append(batch, p)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return after, err
	}
	// Leave enough of the page deadline to publish successfully read samples.
	read, cancel := context.WithTimeout(ctx, HostedStorageSampleTimeout-2*time.Second)
	defer cancel()
	progress := after
	samples := make([]StorageSample, 0, len(batch))
	for _, p := range batch {
		if read.Err() != nil {
			break
		}
		progress = p.id
		observed := s.Clock()
		bytes, err := readBytes(read, p.id)
		if err == nil {
			samples = append(samples, StorageSample{TenantID: p.tenant, ProjectID: p.id, Day: Day(observed), ObservedAt: Stamp(observed), Bytes: bytes})
		}
	}
	if err := s.RecordHostedStorageSamples(ctx, samples); err != nil {
		return after, err
	}
	if err := read.Err(); err != nil {
		return progress, err
	}
	if len(batch) < hostedStorageSampleBatch {
		return "", nil
	}
	return progress, nil
}
