package lake

import (
	"context"
	"fmt"
	"testing"
)

func TestDuckLakeResourceDefaultsByProfile(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name                  string
		config                DuckLakeConfig
		memory, threads, open int
	}{
		{"standalone defaults", DuckLakeConfig{}, 512, 2, 4},
		{"hosted defaults", DuckLakeConfig{Hosted: true}, 256, 1, 64},
		{"standalone overrides", DuckLakeConfig{MemoryLimitMB: 256, Threads: 4, MaxOpenProjects: 16}, 256, 4, 16},
		{"hosted overrides", DuckLakeConfig{Hosted: true, MemoryLimitMB: 512, Threads: 2, MaxOpenProjects: 4}, 512, 2, 4},
		{"hosted partial override", DuckLakeConfig{Hosted: true, MemoryLimitMB: 128}, 128, 1, 64},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			config := test.config
			if err := config.ApplyResourceDefaults(); err != nil {
				t.Fatal(err)
			}
			if config.MemoryLimitMB != test.memory || config.Threads != test.threads || config.MaxOpenProjects != test.open {
				t.Fatalf("resources = %d MiB, %d threads, %d engines", config.MemoryLimitMB, config.Threads, config.MaxOpenProjects)
			}
		})
	}
	for _, config := range []DuckLakeConfig{
		{MemoryLimitMB: 63}, {Hosted: true, MemoryLimitMB: 32769}, {Threads: 5}, {Hosted: true, Threads: -1},
		{MaxOpenProjects: MaxDuckLakeOpenProjects + 1}, {Hosted: true, MaxOpenProjects: -1},
		{HostedJobMemoryMB: 512}, {Hosted: true, HostedJobMemoryMB: 191}, {Hosted: true, HostedJobMemoryMB: 32769},
	} {
		if err := config.ApplyResourceDefaults(); err == nil {
			t.Fatalf("out-of-range resources accepted: %+v", config)
		}
	}
}

func TestDuckLakeCacheBudgetClosesLargestIdleEngines(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := NewDuckLake(DuckLakeConfig{Directory: t.TempDir(), MemoryLimitMB: 64, Threads: 1, MaxOpenProjects: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if store.cacheBudget != 0 {
		t.Fatal("local Parquet store enabled the remote cache budget")
	}
	projects := []string{"leased", "medium", "large", "small"}
	for i, project := range projects {
		if err := store.Apply(ctx, []EventProjection{lakeStorageProjection(t, project, fmt.Sprintf("uuid-%d", i), int64(i+1))}); err != nil {
			t.Fatal(err)
		}
	}
	leased, release, err := store.LeaseProject(ctx, "leased")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Mu.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	store.cacheBudget = 100
	for project, cached := range map[string]int64{"leased": 80, "medium": 30, "large": 50, "small": 10} {
		store.Projects[project].cachedBytes = cached
	}
	large := store.Projects["large"]
	store.trimEngineCachesLocked()
	open := len(store.Projects)
	_, keptLeased := store.Projects["leased"]
	_, keptSmall := store.Projects["small"]
	store.Mu.Unlock()
	// 170 bytes exceed 100: close large, then medium. The leased engine stays.
	if open != 2 || !keptLeased || !keptSmall {
		t.Fatalf("after trimming %d engines remain, leased %v, small %v", open, keptLeased, keptSmall)
	}
	if large.DB.PingContext(ctx) == nil {
		t.Fatal("trimmed engine remains open")
	}
	var count int
	if err := leased.DB.QueryRowContext(ctx, "SELECT count(*) FROM events").Scan(&count); err != nil || count != 1 {
		t.Fatalf("leased engine read %d events: %v", count, err)
	}
	release()
	// A trimmed project reopens with its data on the next lease.
	for _, project := range projects {
		if got := lakeStorageCount(t, store, project, "events"); got != 1 {
			t.Fatalf("%s has %d events after reopening", project, got)
		}
	}
}
