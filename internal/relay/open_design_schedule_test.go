package relay

import (
	"context"
	"testing"
	"time"
)

// The OpenDesign share follows Beijing time (fixed UTC+8), with [09:00,
// 11:00) and [14:00, 18:00) as peak windows. Boundary instants are inclusive
// at the start and exclusive at the end.
func TestOpenDesignBeijingWindowBoundaries(t *testing.T) {
	h := &Hub{}
	cases := []struct {
		name string
		utc  time.Time
		want float64
		win  string
	}{
		{"08:59:59 Beijing", time.Date(2026, 12, 15, 0, 59, 59, 0, time.UTC), 0.50, placementWindowOffPeak},
		{"09:00:00 Beijing", time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC), 0.95, placementWindowPeak},
		{"10:59:59 Beijing", time.Date(2026, 12, 15, 2, 59, 59, 0, time.UTC), 0.95, placementWindowPeak},
		{"11:00:00 Beijing", time.Date(2026, 12, 15, 3, 0, 0, 0, time.UTC), 0.50, placementWindowOffPeak},
		{"13:59:59 Beijing", time.Date(2026, 12, 15, 5, 59, 59, 0, time.UTC), 0.50, placementWindowOffPeak},
		{"14:00:00 Beijing", time.Date(2026, 12, 15, 6, 0, 0, 0, time.UTC), 0.95, placementWindowPeak},
		{"17:59:59 Beijing", time.Date(2026, 12, 15, 9, 59, 59, 0, time.UTC), 0.95, placementWindowPeak},
		{"18:00:00 Beijing", time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC), 0.50, placementWindowOffPeak},
		{"00:00:00 Beijing", time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC), 0.50, placementWindowOffPeak},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, win := h.openDesignShareAt(tc.utc)
			if got != tc.want || win != tc.win {
				t.Fatalf("share at %s = %.2f %q; want %.2f %q", tc.utc.Format(time.RFC3339), got, win, tc.want, tc.win)
			}
		})
	}
}

// Hub-level share overrides apply to both the peak and off-peak windows, and
// the local fallback account selection uses the same time-share probability.
func TestOpenDesignShareOverridesAndFallbackSelection(t *testing.T) {
	peakNow := time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC) // 10:00 Beijing
	offNow := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC) // 20:00 Beijing
	h := newProviderTestHub(offNow, newSeededRnd(123))
	h.OpenDesignPeakShare = 0.80
	h.OpenDesignOffPeakShare = 0.20

	cases := []struct {
		now  time.Time
		want float64
		win  string
	}{
		{peakNow, 0.80, placementWindowPeak},
		{offNow, 0.20, placementWindowOffPeak},
	}
	for _, tc := range cases {
		if share, win := h.openDesignShareAt(tc.now); share != tc.want || win != tc.win {
			t.Fatalf("override share at %s = %.2f %q; want %.2f %q", tc.now, share, win, tc.want, tc.win)
		}
	}

	// Local fallback selection obeys the same time-share probability.
	entry, ok := h.entryOf(context.Background(), "laptop")
	if !ok {
		t.Fatal("laptop entry missing")
	}
	for _, tc := range cases {
		h.Now = func() time.Time { return tc.now }
		h.Rnd = newSeededRnd(123)
		const draws = 2000
		od := 0
		for i := 0; i < draws; i++ {
			acct, ok := h.selectFallbackAccount(entry, tc.now)
			if !ok {
				t.Fatalf("selectFallbackAccount refused at %d", i)
			}
			if acct.IsOpenDesign {
				od++
			}
		}
		got := float64(od) / draws
		if diff := got - tc.want; diff < -0.04 || diff > 0.04 {
			t.Fatalf("fallback OpenDesign share at %s = %.3f; want ~%.2f", tc.now.Format(time.RFC3339), got, tc.want)
		}
	}
}
