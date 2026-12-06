package lake

import "testing"

func TestQueryParquetDiskBudget(t *testing.T) {
	t.Parallel()
	const gb int64 = 1 << 30
	for _, tc := range []struct {
		name            string
		free, fixed     int64
		share           int
		limit, headroom int64
	}{
		{"automatic", 40 * gb, 0, 60, 24 * gb, 16 * gb},
		{"cap", 200 * gb, 0, 90, 64 * gb, 20 * gb},
		{"fixed", 40 * gb, 11 * gb, 60, 11 * gb, gb},
		{"small fixed", 100, 80, 60, 80, 10},
		{"empty disk", 0, 0, 60, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			limit, headroom := queryParquetDiskBudget(tc.free, tc.fixed, tc.share)
			if limit != tc.limit || headroom != tc.headroom {
				t.Fatalf("limit/headroom %d/%d; want %d/%d", limit, headroom, tc.limit, tc.headroom)
			}
		})
	}
}

func TestQueryParquetDiskBudgetReservations(t *testing.T) {
	t.Parallel()
	c := &hostedQueryParquetCache{
		maxBytes:       100,
		diskHeadroom:   10,
		availableBytes: func() (int64, error) { return 20, nil },
	}
	if !c.reserve(8, false) {
		t.Fatal("first reservation should fit")
	}
	if c.reserve(3, false) {
		t.Fatal("second reservation consumes reserved disk headroom")
	}
	if c.usedBytes != 8 || c.pendingBytes != 8 {
		t.Fatalf("used/pending bytes = %d/%d", c.usedBytes, c.pendingBytes)
	}
}
