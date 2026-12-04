package health

import (
	"context"
	"testing"
	"time"
)

type fakeFetch struct {
	values map[string]float64
	calls  int
}

func (f *fakeFetch) fetch(_ context.Context, id string) (float64, error) {
	f.calls++
	if v, ok := f.values[id]; ok {
		return v, nil
	}
	return 0, context.DeadlineExceeded
}

func newTest(local string, values map[string]float64) (*Decider, *fakeFetch) {
	f := &fakeFetch{values: values}
	d := NewDecider(local, 20*time.Minute, DefaultPolicy(), f.fetch)
	d.Float = func() float64 { return 0 } // always take a positive probability
	return d, f
}

func TestStaysWhenLocalIsRich(t *testing.T) {
	d, _ := newTest("laptop", map[string]float64{"hub": 0.5})
	if peer, ok := d.Decide(context.Background(), "s1", []string{"hub"}, 0.9); ok {
		t.Fatalf("moved to %s with a rich local node", peer)
	}
}

func TestMovesWhenLocalIsPoor(t *testing.T) {
	d, _ := newTest("laptop", map[string]float64{"hub": 0.9})
	if peer, ok := d.Decide(context.Background(), "s1", []string{"hub"}, 0.05); !ok || peer != "hub" {
		t.Fatalf("did not move: %q %v", peer, ok)
	}
}

func TestDoesNotRushBackHome(t *testing.T) {
	// The session started on laptop, is running on hub, and laptop has recovered
	// slightly. The stay bonus should keep it on hub.
	d, _ := newTest("hub", map[string]float64{"laptop": 0.80})
	d.home["s1"] = "laptop"

	if peer, ok := d.Decide(context.Background(), "s1", []string{"laptop"}, 0.70); ok {
		t.Fatalf("rushed back to %s", peer)
	}
}

func TestReturnsHomeWhenHomeIsMuchBetter(t *testing.T) {
	d, _ := newTest("hub", map[string]float64{"laptop": 1.0})
	d.home["s1"] = "laptop"

	if peer, ok := d.Decide(context.Background(), "s1", []string{"laptop"}, 0.10); !ok || peer != "laptop" {
		t.Fatalf("stayed: %q %v", peer, ok)
	}
}

func TestHomeBiasWinsWhenClose(t *testing.T) {
	d, _ := newTest("hub", map[string]float64{"laptop": 0.85})
	d.home["s1"] = "laptop"

	// peer = 0.85 + 0.10 = 0.95, local = 0.75 + 0.20 = 0.95 -> no move.
	d.Float = func() float64 { return 0.99 }
	if peer, ok := d.Decide(context.Background(), "s1", []string{"laptop"}, 0.75); ok {
		t.Fatalf("moved on a tie: %s", peer)
	}

	// A little better at home tips it.
	d2, _ := newTest("hub", map[string]float64{"laptop": 0.90})
	d2.home["s1"] = "laptop"
	d2.Float = func() float64 { return 0.05 }
	if peer, ok := d2.Decide(context.Background(), "s1", []string{"laptop"}, 0.75); !ok || peer != "laptop" {
		t.Fatalf("home bias did not tip it: %q %v", peer, ok)
	}
}

func TestCacheAvoidsRefetch(t *testing.T) {
	d, f := newTest("laptop", map[string]float64{"hub": 0.9})
	ctx := context.Background()

	_, _ = d.Ensure(ctx, "hub")
	_, _ = d.Ensure(ctx, "hub")
	if f.calls != 1 {
		t.Fatalf("fetched %d times inside the TTL, want 1", f.calls)
	}
}

func TestStaleEntryIsRefetched(t *testing.T) {
	d, f := newTest("laptop", map[string]float64{"hub": 0.9})
	ctx := context.Background()
	now := time.Now()
	d.Now = func() time.Time { return now }

	_, _ = d.Ensure(ctx, "hub")
	now = now.Add(21 * time.Minute)
	_, _ = d.Ensure(ctx, "hub")
	if f.calls != 2 {
		t.Fatalf("fetched %d times after the TTL, want 2", f.calls)
	}
}

func TestNoStatusMeansNoMove(t *testing.T) {
	d, _ := newTest("laptop", map[string]float64{})
	if peer, ok := d.Decide(context.Background(), "s1", []string{"hub"}, 0.0); ok {
		t.Fatalf("moved to %s without a status", peer)
	}
}

func TestProbabilityGrowsAsLocalShrinks(t *testing.T) {
	probe := func(local float64) float64 {
		d, _ := newTest("laptop", map[string]float64{"hub": 0.60})
		var got float64
		d.Float = func() float64 { last := got; return last }
		// Recompute the threshold by binary search over Float.
		lo, hi := 0.0, 1.0
		for i := 0; i < 30; i++ {
			mid := (lo + hi) / 2
			d.Float = func() float64 { return mid }
			if _, ok := d.Decide(context.Background(), "s1", []string{"hub"}, local); ok {
				lo = mid
			} else {
				hi = mid
			}
		}
		return lo
	}

	low := probe(0.05)
	high := probe(0.40)
	if low <= high {
		t.Fatalf("probability at low headroom (%.3f) should exceed high (%.3f)", low, high)
	}
}
