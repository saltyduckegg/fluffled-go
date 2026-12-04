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
