package lake

import "testing"

func TestDuckLakeResourceDefaultsByProfile(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name                  string
		config                DuckLakeConfig
		memory, threads, open int
	}{
		{"standalone defaults", DuckLakeConfig{}, 512, 2, 4},
		{"hosted defaults", DuckLakeConfig{Hosted: true}, 128, 1, 64},
		{"standalone overrides", DuckLakeConfig{MemoryLimitMB: 256, Threads: 4, MaxOpenProjects: 16}, 256, 4, 16},
		{"hosted overrides", DuckLakeConfig{Hosted: true, MemoryLimitMB: 512, Threads: 2, MaxOpenProjects: 4}, 512, 2, 4},
		{"hosted partial override", DuckLakeConfig{Hosted: true, MemoryLimitMB: 64}, 64, 1, 64},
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
	} {
		if err := config.ApplyResourceDefaults(); err == nil {
			t.Fatalf("out-of-range resources accepted: %+v", config)
		}
	}
}
