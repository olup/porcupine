package delivery

import (
	"testing"
	"time"
)

func TestWebhookRuleBatchWindow(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		interval   int64
		received   time.Time
		start, end int64
	}{
		{60, time.Unix(119, 999999999), 60000, 120000},
		{60, time.Unix(120, 0), 120000, 180000},
		{61, time.Unix(123, 500000000), 122000, 183000},
		{86400, time.Unix(86401, 0), 86400000, 172800000},
		{60, time.Unix(-1, 999999999), 0, 60000},
		{60, time.Unix(-61, 0), -60000, 0},
	} {
		rule := WebhookRule{DeliveryMode: "batch", IntervalSeconds: tc.interval}
		start, end := rule.BatchWindow(tc.received)
		if start != tc.start || end != tc.end {
			t.Errorf("%d-second interval at %s: got [%d, %d), want [%d, %d)", tc.interval, tc.received, start, end, tc.start, tc.end)
		}
	}
}
