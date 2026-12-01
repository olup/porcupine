package porcupine

import (
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
)

func TestOpenBufferFlushIntervalByProfile(t *testing.T) {
	t.Parallel()
	base := acceptance.DefaultBufferConfig().FlushInterval
	for _, test := range []struct {
		name   string
		config Config
		want   time.Duration
	}{
		{"standalone", Config{}, base},
		{"standalone durable", Config{Profile: ProfileStandalone, AcceptanceMode: AcceptanceModeDurable}, base},
		{"hosted buffered", Config{Profile: ProfileHosted, AcceptanceMode: AcceptanceModeBuffered}, base},
		{"hosted durable", Config{Profile: ProfileHosted, AcceptanceMode: AcceptanceModeDurable}, DefaultHostedDurableFlushInterval},
		{"hosted durable override", Config{Profile: ProfileHosted, AcceptanceMode: AcceptanceModeDurable, HostedFlushInterval: 3 * time.Second}, 3 * time.Second},
		{"hosted buffered override", Config{Profile: ProfileHosted, AcceptanceMode: AcceptanceModeBuffered, HostedFlushInterval: 30 * time.Second}, 30 * time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := defaultBufferConfig(test.config).FlushInterval; got != test.want {
				t.Fatalf("flush interval = %s, want %s", got, test.want)
			}
		})
	}
	if base != 2*time.Second || DefaultHostedDurableFlushInterval != 15*time.Second {
		t.Fatal("documented flush timer defaults changed", base, DefaultHostedDurableFlushInterval)
	}
}
