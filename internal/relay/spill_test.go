package relay

import "testing"

func newTestSpiller(headroom *float64, known *bool) *Spiller {
	return &Spiller{
		spillBelow: 0.15,
		headroom: func() (float64, bool) {
			return *headroom, *known
		},
		spilled:    map[string]bool{},
		lastTokens: map[string]int{},
	}
}

func ptr[T any](v T) *T { return &v }

func TestSpillsBelowThreshold(t *testing.T) {
	s := newTestSpiller(ptr(0.10), ptr(true))
	if !s.ShouldSpill("s1", 1000) {
		t.Fatal("should spill under the threshold")
	}
}

func TestDoesNotSpillWithRoom(t *testing.T) {
	s := newTestSpiller(ptr(0.80), ptr(true))
	if s.ShouldSpill("s1", 1000) {
		t.Fatal("should stay home with room")
	}
}

func TestStaysSpilledAfterLocalRecovers(t *testing.T) {
	hr := 0.10
	s := newTestSpiller(&hr, ptr(true))

	if !s.ShouldSpill("s1", 1000) {
		t.Fatal("first call should spill")
	}
	hr = 0.90 // the local window reset
	if !s.ShouldSpill("s1", 950) {
		t.Fatal("a spilled session must stay on the hub")
	}
}

func TestComesHomeAtColdPoint(t *testing.T) {
	hr := 0.10
	s := newTestSpiller(&hr, ptr(true))

	if !s.ShouldSpill("s1", 1000) {
		t.Fatal("first call should spill")
	}
	hr = 0.90
	if !s.ShouldSpill("s1", 900) {
		t.Fatal("not cold yet")
	}
	if s.ShouldSpill("s1", 300) {
		t.Fatal("a cold session with room at home should come back")
	}
}

func TestColdPointKeepsSpillWhileHomeIsBusy(t *testing.T) {
	hr := 0.10
	s := newTestSpiller(&hr, ptr(true))

	if !s.ShouldSpill("s1", 1000) {
		t.Fatal("first call should spill")
	}
	hr = 0.30 // recovered, but not comfortably
	if !s.ShouldSpill("s1", 200) {
		t.Fatal("home is still too busy to take it back")
	}
}

func TestUnknownHeadroomDoesNotSpill(t *testing.T) {
	s := newTestSpiller(ptr(0.0), ptr(false))
	if s.ShouldSpill("s1", 1000) {
		t.Fatal("must not spill before the allowance is known")
	}
}

func TestSessionsAreIndependent(t *testing.T) {
	hr := 0.10
	s := newTestSpiller(&hr, ptr(true))
	if !s.ShouldSpill("s1", 1000) {
		t.Fatal("s1 should spill")
	}
	hr = 0.90
	if s.ShouldSpill("s2", 1000) {
		t.Fatal("s2 has its own state and should stay home")
	}
}
