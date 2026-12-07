package relay

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

func TestPlacementWeightsDoubleHighestPace(t *testing.T) {
	now := time.Now()
	cands := []placementCandidate{
		{ID: "node-c", Known: true, Status: health.Status{MonthlyPct: 0.71, ResetAt: now.Add(5 * 24 * time.Hour), Headroom: 0.29}},
		{ID: "hub-a", Known: true, Status: health.Status{MonthlyPct: 0.03, ResetAt: now.Add(25 * 24 * time.Hour), Headroom: 0.97}},
		{ID: "hub-b", Known: true, Status: health.Status{MonthlyPct: 0.00, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 1.00}},
	}
	assignPlacementWeights(cands, 0.90, now)

	for _, c := range cands {
		want := health.Pace(c.Status, 0.90, now) + placementWeightFloor
		if c.ID == "node-c" {
			want *= 2
		}
		if math.Abs(c.Weight-want) > 1e-9 {
			t.Fatalf("%s weight = %v; want %v", c.ID, c.Weight, want)
		}
	}
	if cands[0].Weight <= cands[1].Weight {
		t.Fatalf("highest-pace weight %v is not above hub-a %v", cands[0].Weight, cands[1].Weight)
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

func TestPickOwnerDrawsOnlyHubs(t *testing.T) {
	local := health.Status{MonthlyPct: 0.01, ResetAt: time.Now().Add(time.Hour), Headroom: 0.90}
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(85, 0.50), nil
	})}
	r := NewNodeRouter("node", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return local, true })
	r.Rnd = func() float64 { return 0 }
	if owner, ok := r.pickOwner(context.Background()); !ok || owner != "hub" {
		t.Fatalf("owner = %q, %v; want the hub", owner, ok)
	}

	// With no hub the caller keeps the session on this node.
	r = NewNodeRouter("node", nil, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return local, true })
	if _, ok := r.pickOwner(context.Background()); ok {
		t.Fatal("pickOwner chose an owner with no hubs")
	}
}

func TestForwardServesLocallyWhenHubPicksSource(t *testing.T) {
	local := health.Status{MonthlyPct: 0.01, ResetAt: time.Now().Add(time.Hour), Headroom: 0.90}
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusConflict,
			Header:     http.Header{edge.HeaderServeLocal: []string{"1"}},
			Body:       io.NopCloser(strings.NewReader("local")),
		}, nil
	})}
	r := NewNodeRouter("node", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return local, true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	owner, _, _ := r.Target("s", "s", 10, false)
	if owner != "hub" {
		t.Fatalf("owner = %q; want hub", owner)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s")
	if r.Forward(httptest.NewRecorder(), req, []byte(`{}`), owner) {
		t.Fatal("Forward handled a serve-local response; want the edge to serve locally")
	}
	rec, ok := r.snapshot("s")
	if !ok || rec.OwnerHub != "" || rec.ServingKey != "node" {
		t.Fatalf("record = %+v ok=%v; want local serving", rec, ok)
	}
}

func TestHubDrawIncludesSourceWhenNotSkipped(t *testing.T) {
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		targetPct: 0.90,
		Rnd:       func() float64 { return 0 },
		status:    hubStatus(0.99, 0.05),
		priority:  []string{"laptop", "node-c"},
		cached: map[string]statusEntry{
			"laptop": {s: health.Status{MonthlyPct: 0.01, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.99}, serveLocal: true, at: now},
			"node-c": {s: health.Status{MonthlyPct: 0.90, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.10}, at: now},
		},
	}
	got, ok := h.bestNodeExcept(context.Background(), "", "s", "c")
	if !ok || got != "laptop" {
		t.Fatalf("placement = %q, %v; want the source laptop when it is not skipped", got, ok)
	}
}

func TestHubPlacementDoublesHighestPace(t *testing.T) {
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
	if !ok || got != "node-c" {
		t.Fatalf("placement = %q, %v; want node-c with the highest pace and double weight", got, ok)
	}
}

// AC1: a slow status endpoint must not consume the probe budget of the hubs
// after it; each probe is bounded on its own and they run concurrently.
func TestPickOwnerProbesHubsIndependently(t *testing.T) {
	var slowProbes, fastProbes int32
	slow := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		atomic.AddInt32(&slowProbes, 1)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	fast := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		atomic.AddInt32(&fastProbes, 1)
		if err := req.Context().Err(); err != nil {
			return nil, err
		}
		return statusResponse(5, 0.90), nil
	})}
	r := NewNodeRouter("node", []*HubLink{slow, fast}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.50, 0.50), true })
	r.Rnd = func() float64 { return 0 }
	r.probeTimeout = 100 * time.Millisecond

	start := time.Now()
	owner, ok := r.pickOwner(context.Background())
	if !ok || owner != "hub-b" {
		t.Fatalf("owner = %q, %v; want the fast hub with the highest pace", owner, ok)
	}
	if got := atomic.LoadInt32(&slowProbes); got != 1 {
		t.Fatalf("slow hub probes = %d; want it attempted once", got)
	}
	if got := atomic.LoadInt32(&fastProbes); got != 1 {
		t.Fatalf("fast hub probes = %d; want it attempted once", got)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("owner draw took %s; a slow hub must not serialize the probes or add its timeout per hub", elapsed)
	}
}

// AC3: when the hub's draw picks the request source, the hub answers 409 with
// the serve-local header instead of relaying the request back.
func TestHubRouteAnswersServeLocalForSource(t *testing.T) {
	now := time.Now()
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	e := newEdge(t, "hub", up.srv.URL)

	sess := &tunnel.Session{}
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.99, 0.01),
		Rnd:       func() float64 { return 0 },
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"laptop": {s: statusAt(0.05, 0.90), serveLocal: true, at: now},
		},
		priority:  []string{"laptop"},
		bySession: map[*tunnel.Session]string{sess: "laptop"},
		edge:      e,
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("X-Opencode-Session", "s")
	rec := httptest.NewRecorder()

	h.route(rec, req, sess)

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d body = %q; want 409", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(edge.HeaderServeLocal); got != "1" {
		t.Fatalf("%s = %q; want 1", edge.HeaderServeLocal, got)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("body = %q; the hub must not write a body for a local answer", rec.Body.String())
	}
	h.mu.Lock()
	got := h.affinity["s"]
	h.mu.Unlock()
	if got != "laptop" {
		t.Fatalf("affinity = %q; want the source remembered as owner", got)
	}
}

// AC5: an older source cannot interpret the serve-local answer, so the hub
// re-draws without it and serves another account normally.
func TestHubRedrawsWhenSourceCannotServeLocally(t *testing.T) {
	now := time.Now()
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	e := newEdge(t, "hub", up.srv.URL)

	var remoteRequests int32
	sess := &tunnel.Session{}
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.99, 0.01),
		Rnd:       func() float64 { return 0 },
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"laptop": {s: statusAt(0.05, 0.90), serveLocal: false, at: now},
			"node-c": {s: statusAt(0.60, 0.50), serveLocal: true, at: now},
		},
		priority: []string{"laptop", "node-c"},
		links: map[string]*link{"node-c": {tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
			atomic.AddInt32(&remoteRequests, 1)
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("remote"))}, nil
		})}},
		bySession: map[*tunnel.Session]string{sess: "laptop"},
		edge:      e,
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("X-Opencode-Session", "s")
	rec := httptest.NewRecorder()

	h.route(rec, req, sess)

	if rec.Code != http.StatusOK || rec.Body.String() != "remote" {
		t.Fatalf("status = %d body = %q; want the remote account to serve", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(edge.HeaderServeLocal); got != "" {
		t.Fatalf("serve-local header = %q; an old source must not receive it", got)
	}
	if got := atomic.LoadInt32(&remoteRequests); got != 1 {
		t.Fatalf("remote requests = %d; want the re-draw to serve node-c", got)
	}
}

// AC7: a quota move leaves the spent local account and draws the remaining
// hubs by pace weight.
func TestFailoverDrawsHubByWeightAndLeavesLocal(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(5, 0.90), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.05), nil
	})}
	r := NewNodeRouter("node", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.50, 0.05), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Cache.Put("hub-a", statusAt(0.05, 0.90))
	r.Cache.Put("hub-b", statusAt(0.50, 0.05))
	i := 0
	r.Rnd = func() float64 {
		i++
		return float64(i%1000) / 1000
	}

	const draws = 1000
	counts := map[string]int{}
	for n := 0; n < draws; n++ {
		key := fmt.Sprintf("s%d", n)
		r.store(key, &sessionRecord{OwnerHub: "", Boot: r.boot, Epoch: 1})
		next := r.Failover(context.Background(), key, key, false)
		if next != "hub-a" && next != "hub-b" {
			t.Fatalf("failover target = %q; want a hub other than the spent local account", next)
		}
		counts[next]++
		if rec, _ := r.snapshot(key); rec.OwnerHub != next {
			t.Fatalf("record owner = %q; want the drawn hub %q", rec.OwnerHub, next)
		}
	}
	if counts["hub-a"] < 730 || counts["hub-a"] > 880 {
		t.Fatalf("failover distribution = %v; hub-a should keep its pace-weighted share", counts)
	}
	if counts["hub-b"] < 120 || counts["hub-b"] > 270 {
		t.Fatalf("failover distribution = %v; hub-b should keep its pace share", counts)
	}
	if counts["node"] != 0 || counts[""] != 0 {
		t.Fatalf("failover distribution = %v; the spent local account must not be drawn", counts)
	}
}
