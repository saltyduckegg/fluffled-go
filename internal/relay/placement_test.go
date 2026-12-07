package relay

import (
	"context"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/health"
)

func TestPlacementWeightsDoubleMostHeadroom(t *testing.T) {
	now := time.Now()
	cands := []placementCandidate{
		{ID: "node-c", Known: true, Status: health.Status{MonthlyPct: 0.71, ResetAt: now.Add(5 * 24 * time.Hour), Headroom: 0.29}},
		{ID: "hub-a", Known: true, Status: health.Status{MonthlyPct: 0.03, ResetAt: now.Add(25 * 24 * time.Hour), Headroom: 0.97}},
		{ID: "hub-b", Known: true, Status: health.Status{MonthlyPct: 0.00, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 1.00}},
	}
	assignPlacementWeights(cands, 0.90, now)

	for _, c := range cands {
		want := health.Pace(c.Status, 0.90, now) + placementWeightFloor
		if c.ID == "hub-b" {
			want *= 2
		}
		if math.Abs(c.Weight-want) > 1e-9 {
			t.Fatalf("%s weight = %v; want %v", c.ID, c.Weight, want)
		}
	}
	if cands[2].Weight <= cands[0].Weight {
		t.Fatalf("most-headroom weight %v is not above node-c %v", cands[2].Weight, cands[0].Weight)
	}
}

func TestPickPlacementFollowsWeights(t *testing.T) {
	cands := []placementCandidate{
		{ID: "a", Known: true, Weight: 1},
		{ID: "b", Known: true, Weight: 1},
		{ID: "c", Known: true, Weight: 2},
	}
	if got := cands[pickPlacement(cands, 0)].ID; got != "c" {
		t.Fatalf("rnd=0 picked %s; want the heaviest c", got)
	}

	seed := uint64(1)
	rnd := func() float64 {
		seed = seed*6364136223846793005 + 1442695040888963407
		return float64(seed>>11%1_000_000) / 1_000_000
	}
	counts := map[string]int{}
	const draws = 10000
	for i := 0; i < draws; i++ {
		counts[cands[pickPlacement(cands, rnd())].ID]++
	}
	want := map[string]float64{"a": 0.25, "b": 0.25, "c": 0.50}
	for id, share := range want {
		got := float64(counts[id]) / draws
		if math.Abs(got-share) > 0.03 {
			t.Fatalf("%s share = %.3f; want %.2f (counts %v)", id, got, share, counts)
		}
	}
}

func TestPickOwnerKeepsLocalInTheDraw(t *testing.T) {
	local := health.Status{MonthlyPct: 0.01, ResetAt: time.Now().Add(time.Hour), Headroom: 0.90}
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(85, 0.50), nil
	})}
	r := NewNodeRouter("node", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return local, true })

	r.Rnd = func() float64 { return 0 }
	if owner, ok := r.pickOwner(context.Background()); !ok || owner != "" {
		t.Fatalf("owner = %q, %v; want the local account", owner, ok)
	}

	// The hub still wins when the dice land on it.
	r = NewNodeRouter("node", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return local, true })
	r.Rnd = func() float64 { return 0.999999 }
	if owner, ok := r.pickOwner(context.Background()); !ok || owner != "hub" {
		t.Fatalf("owner = %q, %v; want the hub", owner, ok)
	}
}

func TestHubPlacementDoublesMostHeadroom(t *testing.T) {
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		targetPct: 0.90,
		Rnd:       func() float64 { return 0 },
		status: func(context.Context) (health.Status, bool) {
			return health.Status{MonthlyPct: 0.03, ResetAt: now.Add(25 * 24 * time.Hour), Headroom: 0.97}, true
		},
		priority: []string{"node-c", "laptop"},
		cached: map[string]statusEntry{
			"node-c": {s: health.Status{MonthlyPct: 0.71, ResetAt: now.Add(5 * 24 * time.Hour), Headroom: 0.29}, at: now},
			"laptop": {s: health.Status{MonthlyPct: 0.00, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 1.00}, at: now},
		},
	}
	got, ok := h.bestNodeExcept(context.Background(), "", "s", "c")
	if !ok || got != "laptop" {
		t.Fatalf("placement = %q, %v; want laptop with the highest headroom and double weight", got, ok)
	}
}
