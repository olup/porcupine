package query

import "testing"

func TestNormalizeHostedResults(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		raw       HostedResultSettings
		hosted    bool
		want      HostedResultConfig
		wantError bool
	}{
		{name: "standalone"},
		{name: "hosted default", hosted: true, want: HostedResultConfig{Coalesce: true, MaxEntries: 1024, MaxBytes: 16 << 20, MaxResultBytes: 256 << 10, MaxKeys: 256, MaxWaiters: 256}},
		{name: "standalone disabled", raw: HostedResultSettings{Coalesce: new(false), CacheMB: new(0)}},
		{name: "standalone explicit enable", raw: HostedResultSettings{Coalesce: new(true)}, wantError: true},
		{name: "standalone cache", raw: HostedResultSettings{CacheMB: new(16)}, wantError: true},
		{name: "standalone cache size", raw: HostedResultSettings{MaxResultBytes: new(1024)}, wantError: true},
		{name: "disabled", hosted: true, raw: HostedResultSettings{Coalesce: new(false), CacheMB: new(0)}, want: HostedResultConfig{MaxResultBytes: 256 << 10}},
		{name: "coalesce only", hosted: true, raw: HostedResultSettings{CacheMB: new(0)}, want: HostedResultConfig{Coalesce: true, MaxResultBytes: 256 << 10, MaxKeys: 256, MaxWaiters: 256}},
		{name: "cache only", hosted: true, raw: HostedResultSettings{Coalesce: new(false), CacheMB: new(8), MaxResultBytes: new(65536)}, want: HostedResultConfig{MaxEntries: 1024, MaxBytes: 8 << 20, MaxResultBytes: 65536, MaxWaiters: 256}},
		{name: "negative cache", hosted: true, raw: HostedResultSettings{CacheMB: new(-1)}, wantError: true},
		{name: "oversized cache", hosted: true, raw: HostedResultSettings{CacheMB: new(MaxHostedResultCacheMB + 1)}, wantError: true},
		{name: "negative result cap", hosted: true, raw: HostedResultSettings{MaxResultBytes: new(-1)}, wantError: true},
		{name: "oversized entry", hosted: true, raw: HostedResultSettings{MaxResultBytes: new(MaxHostedCachedResultBytes + 1)}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := NormalizeHostedResults(tc.raw, tc.hosted)
			if (err != nil) != tc.wantError || got != tc.want {
				t.Fatalf("NormalizeHostedResults = %+v, %v; want %+v, error %t", got, err, tc.want, tc.wantError)
			}
		})
	}
}
