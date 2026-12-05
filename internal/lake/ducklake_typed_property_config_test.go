package lake

import (
	"math"
	"testing"
)

func TestDuckLakeTypedPropertyResourceDefaults(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		config  DuckLakeConfig
		share   float64
		columns int
	}{
		{"defaults", DuckLakeConfig{Hosted: true}, 0.01, 50},
		{"overrides", DuckLakeConfig{Hosted: true, TypedPropertyMinShare: 0.03, TypedPropertyMaxColumns: 75}, 0.03, 75},
		{"disabled", DuckLakeConfig{Hosted: true, TypedPropertyMaxColumns: DisableDuckLakeTypedPropertyColumns}, 0.01, DisableDuckLakeTypedPropertyColumns},
		{"boundaries", DuckLakeConfig{Hosted: true, TypedPropertyMinShare: 1, TypedPropertyMaxColumns: MaxDuckLakeTypedPropertyColumns}, 1, MaxDuckLakeTypedPropertyColumns},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config := tc.config
			for range 2 {
				if err := config.ApplyResourceDefaults(); err != nil {
					t.Fatal(err)
				}
				if config.TypedPropertyMinShare != tc.share || config.TypedPropertyMaxColumns != tc.columns {
					t.Fatalf("typed property settings = (%v, %d), want (%v, %d)", config.TypedPropertyMinShare, config.TypedPropertyMaxColumns, tc.share, tc.columns)
				}
			}
		})
	}
	for _, config := range []DuckLakeConfig{
		{TypedPropertyMinShare: -0.01}, {TypedPropertyMinShare: 1.01}, {TypedPropertyMinShare: math.NaN()}, {TypedPropertyMinShare: math.Inf(1)},
		{TypedPropertyMaxColumns: -2}, {TypedPropertyMaxColumns: MaxDuckLakeTypedPropertyColumns + 1},
	} {
		if err := config.ApplyResourceDefaults(); err == nil {
			t.Fatalf("invalid typed property settings accepted: %+v", config)
		}
	}
}
