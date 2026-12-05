package query

import "errors"

const (
	MaxHostedResultCacheMB     = 256
	MaxHostedCachedResultBytes = 1 << 20
)

// HostedResultSettings configures worker-local result reuse, independently of
// the query execution ceilings exposed in tenant policy.
type HostedResultSettings struct {
	Coalesce       *bool
	CacheMB        *int
	MaxResultBytes *int
}

type HostedResultConfig struct {
	Coalesce                 bool
	MaxEntries               int
	MaxBytes, MaxResultBytes int64
	MaxKeys, MaxWaiters      int
}

func NormalizeHostedResults(raw HostedResultSettings, hosted bool) (HostedResultConfig, error) {
	var c HostedResultConfig
	if raw.CacheMB != nil && (*raw.CacheMB < 0 || *raw.CacheMB > MaxHostedResultCacheMB) {
		return c, errors.New("query.result_cache_mb must be between 0 and 256")
	}
	if raw.MaxResultBytes != nil && (*raw.MaxResultBytes < 256 || *raw.MaxResultBytes > MaxHostedCachedResultBytes) {
		return c, errors.New("query.result_cache_max_bytes must be between 256 and 1048576")
	}
	if !hosted {
		if raw.Coalesce != nil && *raw.Coalesce || raw.CacheMB != nil && *raw.CacheMB != 0 || raw.MaxResultBytes != nil {
			return c, errors.New("query result reuse requires the hosted profile")
		}
		return c, nil
	}

	c.Coalesce = true
	if raw.Coalesce != nil {
		c.Coalesce = *raw.Coalesce
	}
	cacheMB := 16
	if raw.CacheMB != nil {
		cacheMB = *raw.CacheMB
	}
	c.MaxResultBytes = 256 << 10
	if raw.MaxResultBytes != nil {
		c.MaxResultBytes = int64(*raw.MaxResultBytes)
	}
	c.MaxBytes = int64(cacheMB) << 20
	if c.MaxBytes > 0 {
		c.MaxEntries = 1024
	}
	if c.Coalesce {
		c.MaxKeys = 256
	}
	if c.Coalesce || c.MaxBytes > 0 {
		c.MaxWaiters = 256
	}
	return c, nil
}
