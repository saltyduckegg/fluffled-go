package meter

import (
	"math"
	"testing"
)

func TestHeadroomIsTheTightestWindow(t *testing.T) {
	s := Snapshot{
		Rolling: Window{Percent: 90},
		Weekly:  Window{Percent: 10},
		Monthly: Window{Percent: 20},
	}
	if got := s.Headroom(); math.Abs(got-0.10) > 1e-9 {
		t.Fatalf("headroom = %v, want 0.10", got)
	}
	if got := s.Binding(); got != "rolling" {
		t.Fatalf("binding = %q, want rolling", got)
	}
}

func TestHeadroomNeverNegative(t *testing.T) {
	s := Snapshot{Rolling: Window{Percent: 120}}
	if got := s.Headroom(); got != 0 {
		t.Fatalf("headroom = %v, want 0", got)
	}
}

func TestBindingPrefersMonthlyWhenTightest(t *testing.T) {
	s := Snapshot{Rolling: Window{Percent: 10}, Weekly: Window{Percent: 20}, Monthly: Window{Percent: 95}}
	if got := s.Binding(); got != "monthly" {
		t.Fatalf("binding = %q, want monthly", got)
	}
}

func TestWeeklyFullDetection(t *testing.T) {
	zero, one := 0.0, 1.0
	cases := []struct {
		name string
		snap Snapshot
		want bool
	}{
		{"percent exactly 100", Snapshot{Weekly: Window{Percent: 100}}, true},
		{"percent above 100", Snapshot{Weekly: Window{Percent: 140}}, true},
		{"percent below 100", Snapshot{Weekly: Window{Percent: 99}}, false},
		{"missing weekly", Snapshot{Monthly: Window{Percent: 80}}, false},
		{"exhausted status", Snapshot{Weekly: Window{Percent: 40, Status: "exhausted"}}, true},
		{"depleted status", Snapshot{Weekly: Window{Status: "DEPLETED"}}, true},
		{"no remaining status", Snapshot{Weekly: Window{Status: "no_remaining"}}, true},
		{"zero remaining", Snapshot{Weekly: Window{Percent: 40, Remaining: &zero}}, true},
		{"positive remaining", Snapshot{Weekly: Window{Percent: 40, Remaining: &one}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.snap.WeeklyFull(); got != tc.want {
				t.Fatalf("WeeklyFull = %v, want %v", got, tc.want)
			}
		})
	}
}
