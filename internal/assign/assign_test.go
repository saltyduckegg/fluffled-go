package assign

import (
	"sync"
	"testing"
	"time"
)

func node(id string, remaining, capacity float64) Node {
	return Node{ID: id, Remaining: remaining, Capacity: capacity, Weight: 1, Healthy: true, LastSeen: time.Now()}
}

func TestPicksMostHeadroom(t *testing.T) {
	s := New()
	s.Report(node("a", 10, 100))
	s.Report(node("b", 50, 100))
	s.Report(node("c", 30, 100))

	got, err := s.Pick(Request{EstCost: 0.5, MinRatio: 0.1, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "b" {
		t.Fatalf("picked %s, want b", got.ID)
	}
}

func TestExcludesOrigin(t *testing.T) {
	s := New()
	s.Report(node("a", 90, 100))
	s.Report(node("b", 10, 100))

	got, err := s.Pick(Request{EstCost: 0.5, MinRatio: 0.1, Exclude: map[string]bool{"a": true}, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "b" {
		t.Fatalf("picked %s, want b", got.ID)
	}
}

func TestSkipsUnhealthyAndStale(t *testing.T) {
	s := New()
	bad := node("bad", 90, 100)
	bad.Healthy = false
	s.Report(bad)

	old := node("old", 80, 100)
	old.LastSeen = time.Now().Add(-10 * time.Minute)
	s.Report(old)

	s.Report(node("ok", 5, 100))

	got, err := s.Pick(Request{EstCost: 0.1, MinRatio: 0.01, StaleAfter: time.Minute, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "ok" {
		t.Fatalf("picked %s, want ok", got.ID)
	}
}

func TestSkipsBelowMinRatio(t *testing.T) {
	s := New()
	s.Report(node("low", 2, 100))
	if _, err := s.Pick(Request{EstCost: 0.1, MinRatio: 0.1, Now: time.Now()}); err != ErrNoCandidate {
		t.Fatalf("err = %v, want ErrNoCandidate", err)
	}
}

func TestReservationPreventsDoubleAssignment(t *testing.T) {
	s := New()
	s.Report(node("only", 1, 100))

	first, err := s.Pick(Request{EstCost: 0.6, MinRatio: 0, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != "only" {
		t.Fatalf("picked %s", first.ID)
	}

	// 0.4 left, the next request needs 0.6.
	if _, err := s.Pick(Request{EstCost: 0.6, MinRatio: 0, Now: time.Now()}); err != ErrNoCandidate {
		t.Fatalf("second pick err = %v, want ErrNoCandidate", err)
	}

	s.Release("only", 0.6)
	if _, err := s.Pick(Request{EstCost: 0.6, MinRatio: 0, Now: time.Now()}); err != nil {
		t.Fatalf("after release: %v", err)
	}
}

func TestConcurrentPicksDoNotOversubscribe(t *testing.T) {
	s := New()
	s.Report(node("only", 1, 100))

	const n = 20
	var wg sync.WaitGroup
	results := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.Pick(Request{EstCost: 0.6, MinRatio: 0, Now: time.Now()})
			results <- err
		}()
	}
	wg.Wait()
	close(results)

	ok := 0
	for err := range results {
		if err == nil {
			ok++
		}
	}
	if ok != 1 {
		t.Fatalf("%d requests were assigned, want exactly 1", ok)
	}
}

func TestWeightPrefersTheBiggerWeight(t *testing.T) {
	s := New()
	a := node("a", 50, 100)
	a.Weight = 1
	b := node("b", 50, 100)
	b.Weight = 3
	s.Report(a)
	s.Report(b)

	got, err := s.Pick(Request{EstCost: 1, MinRatio: 0, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "b" {
		t.Fatalf("picked %s, want the heavier b", got.ID)
	}
}

func TestLatencyBreaksTies(t *testing.T) {
	s := New()
	near := node("near", 50, 100)
	near.LatencyMS = 10
	far := node("far", 50, 100)
	far.LatencyMS = 400
	s.Report(near)
	s.Report(far)

	got, err := s.Pick(Request{EstCost: 1, MinRatio: 0, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "near" {
		t.Fatalf("picked %s, want near", got.ID)
	}
}

func TestNoCandidate(t *testing.T) {
	s := New()
	if _, err := s.Pick(Request{EstCost: 1, Now: time.Now()}); err != ErrNoCandidate {
		t.Fatalf("err = %v", err)
	}
}
