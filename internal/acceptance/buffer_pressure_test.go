package acceptance

import (
	"testing"
	"time"
)

func TestBufferSamplesCapturePressure(t *testing.T) {
	t.Parallel()
	now := time.Now()
	config := BufferConfig{
		MaxEvents: 100, MaxBytes: 1000, FlushInterval: 30 * time.Second,
		FlushGroup: &FlushGroupConfig{MaxDuration: 25 * time.Second},
		Clock:      func() time.Time { return now },
	}
	oldest := now.Add(-time.Minute - time.Second)
	for _, test := range []struct {
		name          string
		events        int
		bytes         int64
		projects      map[string]*bufferedProject
		underPressure bool
	}{
		{name: "empty"},
		{name: "nearly full by events", events: 75, underPressure: true},
		{name: "nearly full by bytes", bytes: 750, underPressure: true},
		{
			name:   "ordinary flush",
			events: 50,
			projects: map[string]*bufferedProject{
				"a": {running: true, ready: []*FlushBatch{{oldest: now.Add(-35 * time.Second)}}},
				"b": {oldest: now.Add(-32 * time.Second)},
			},
		},
		{
			name:   "isolated lagging project",
			events: 50,
			projects: map[string]*bufferedProject{
				"a": {oldest: oldest},
				"b": {quarantine: "isolated", ready: []*FlushBatch{{oldest: oldest}}},
			},
		},
		{
			name:   "small aged backlog",
			events: 24,
			projects: map[string]*bufferedProject{
				"a": {oldest: oldest},
				"b": {ready: []*FlushBatch{{oldest: oldest}}},
			},
		},
		{
			name:          "substantial flush backlog",
			events:        25,
			underPressure: true,
			projects: map[string]*bufferedProject{
				"a": {oldest: oldest},
				"b": {ready: []*FlushBatch{{oldest: oldest}}},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			b := Buffer{config: config, events: test.events, bytes: test.bytes, projects: test.projects}
			got, sampled := b.SampleCapturePressure()
			if !sampled || got != test.underPressure {
				t.Fatalf("sample = pressure %t, sampled %t, want %t, true", got, sampled, test.underPressure)
			}
		})
	}
}

func TestCapturePressureSampleSkipsBusyJournal(t *testing.T) {
	t.Parallel()
	b := Buffer{config: DefaultBufferConfig()}
	b.mu.Lock()
	if _, sampled := b.SampleCapturePressure(); sampled {
		t.Fatal("sample did not report the busy buffer")
	}
	b.mu.Unlock()
	if pressured, sampled := b.SampleCapturePressure(); pressured || !sampled {
		t.Fatalf("empty buffer sample = pressure %t, sampled %t", pressured, sampled)
	}
}
