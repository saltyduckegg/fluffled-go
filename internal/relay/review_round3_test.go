package relay

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

func round3DoConv(r *mpLaptopRig, session, conv, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Opencode-Session", session)
	req.Header.Set("X-Opencode-Session-Id", conv)
	rec := httptest.NewRecorder()
	r.nodeEdge.ServeHTTP(rec, req)
	return rec
}

// A new conversation under an affinity placed on a locally blocked OpenDesign
// account is handed to a reachable hub instead of being refused locally with a
// forced hint for the blocked provider.
func TestNewConversationUnderBlockedLocalAffinityHandsOffToHub(t *testing.T) {
	logs := captureLog(t)
	var calls int32
	r := newMPLaptopRigWithCompactor(t, 0.99, 0.90, nil, countingCompactor(t, &calls))
	r.hub.hub.Rnd = func() float64 { return 0 } // 90% OpenDesign branch
	r.nodeEdge.SetOpenDesignBlockReporter(func(provider string, at time.Time) {
		r.router.ReportOpenDesignBlock(provider, at)
	})

	const sessionID = "sess-r3-f1"
	first := round3DoConv(r, sessionID, "conv-1", blockedLocalMoveBody)
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("first turn = %d %q", first.Code, first.Body.String())
	}

	r.od.set(http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"}}`)
	second := round3DoConv(r, sessionID, "conv-1", blockedLocalMoveBody)
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("429 transparent retry = %d %q", second.Code, second.Body.String())
	}
	eventually(t, func() bool {
		st := r.hub.hub.ProviderStateSnapshot()
		return len(st) == 1 && st[0].Blocked
	})
	if !r.router.localAccountBlocked("laptop/open-design") {
		t.Fatal("local block not recorded after the OpenDesign 429")
	}

	// The new conversation has no Served entry overall; its placed account is
	// the affinity's ServingKey. With that account blocked it must go to the hub
	// for placement instead of being served or refused locally.
	odBefore, ocBefore := r.od.count(), r.oc.count()
	third := round3DoConv(r, sessionID, "conv-2", blockedLocalMoveBody)
	if third.Code != http.StatusOK {
		t.Fatalf("new conversation under blocked affinity = %d %q; want hub-handled 200", third.Code, third.Body.String())
	}
	if r.od.count() != odBefore || r.oc.count() != ocBefore {
		t.Fatalf("new conversation contacted local providers od=%d oc=%d (was %d/%d)",
			r.od.count(), r.oc.count(), odBefore, ocBefore)
	}

	// The existing conversation is also handed to the hub and summarized onto
	// a non-OpenDesign account.
	fourth := round3DoConv(r, sessionID, "conv-1", blockedLocalMoveBody)
	if fourth.Code != http.StatusOK {
		t.Fatalf("existing conversation after block = %d %q; want the hub move", fourth.Code, fourth.Body.String())
	}
	if got := atomic.LoadInt32(&calls); got == 0 {
		t.Fatal("hub did not summarize the moved conversation")
	}
	text := logs.String()
	for _, want := range []string{
		`handing "laptop/open-design" to hub "hub-a"`,
		"move laptop/open-design -> hub-a",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("logs missing %q: %s", want, text)
		}
	}
}

func round3ODState(t *testing.T, h *Hub, account string) openDesignAccountState {
	t.Helper()
	for _, st := range h.ProviderStateSnapshot() {
		if st.Account == account {
			return st
		}
	}
	t.Fatalf("state for %q missing", account)
	return openDesignAccountState{}
}

// Each due probe is claimed with the time it actually starts, so a later
// sequential probe's claim lease covers its full configured timeout and a peer
// hub cannot claim the same window while the probe is in flight.
func TestLaterProbeClaimLeaseStartsAtProbeClaim(t *testing.T) {
	t0 := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	now := t0
	hub := &Hub{
		ID:           "hub-a",
		KeyID:        "hub-a",
		ProbeTimeout: 33 * time.Second,
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		},
		links: map[string]*link{},
	}
	hub.odStates = map[string]*openDesignAccountState{
		"node-a/open-design": {Account: "node-a/open-design", Blocked: true, BlockedUntil: t0, NextProbeAt: t0, LastBlockedAt: t0},
		"node-b/open-design": {Account: "node-b/open-design", Blocked: true, BlockedUntil: t0, NextProbeAt: t0, LastBlockedAt: t0},
	}
	if got := hub.probeClaimLeaseValue(); got != 38*time.Second {
		t.Fatalf("claim lease = %s; want 38s for a 33s probe timeout", got)
	}

	var (
		probe2Start   time.Time
		claim2Until   time.Time
		probe2End     time.Time
		peerClaimAt   time.Time
		peerClaimed   bool
		peerClaimedBy string
	)
	// node-a: the slow first probe consumes 30s of the probe timeout.
	hub.links["node-a"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		now = now.Add(30 * time.Second)
		mu.Unlock()
		return &http.Response{StatusCode: http.StatusInternalServerError, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("fail"))}, nil
	})}
	// node-b: its claim is already recorded when runProbe starts. A peer hub
	// tries to claim the same window 9s into the probe while it is still in
	// flight.
	hub.links["node-b"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		probe2Start = now
		mu.Unlock()
		st := round3ODState(t, hub, "node-b/open-design")
		claim2Until = st.ProbeClaimUntil

		peer := &Hub{
			ID:    "hub-b",
			KeyID: "hub-b",
			links: map[string]*link{"hub-a": {kind: config.KindHub, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"states":[]}`))}, nil
			})}},
			odStates: map[string]*openDesignAccountState{"node-b/open-design": {
				Account: st.Account, Blocked: st.Blocked, BlockedUntil: st.BlockedUntil,
				NextProbeAt: st.NextProbeAt, ProbeClaimedBy: st.ProbeClaimedBy,
				ProbeClaimUntil: st.ProbeClaimUntil, ProbeClaimWindow: st.ProbeClaimWindow,
			}},
		}
		mu.Lock()
		now = now.Add(9 * time.Second)
		peerClaimAt = now
		mu.Unlock()
		peerClaim, ok := peer.claimProbe("node-b/open-design", peerClaimAt)
		peerClaimed = ok
		peerClaimedBy = peerClaim.ProbeClaimedBy

		mu.Lock()
		now = now.Add(24 * time.Second) // the second probe runs out its 33s
		probe2End = now
		mu.Unlock()
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"probe":true,"provider":"open-design","ok":true,"statusCode":200}`))}, nil
	})}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	hub.ProviderTick(ctx)

	wantUntil := probe2Start.Add(hub.probeClaimLeaseValue())
	if !claim2Until.Equal(wantUntil) {
		t.Fatalf("second claim until = %s; want claim-time+lease %s (start %s)", claim2Until, wantUntil, probe2Start)
	}
	if claim2Until.Before(probe2End) {
		t.Fatalf("claim expired at %s before second probe ended at %s", claim2Until, probe2End)
	}
	if peerClaimed {
		t.Fatalf("peer hub claimed the in-flight probe window at %s (claimed by %q)", peerClaimAt, peerClaimedBy)
	}
	st := round3ODState(t, hub, "node-b/open-design")
	if st.LastProbeResult != "success" {
		t.Fatalf("second probe state = %+v; want success", st)
	}
}

func round3HubForStatus(t *testing.T, body string) *Hub {
	t.Helper()
	now := time.Now()
	h := &Hub{
		ID:        "hub-a",
		KeyID:     "hub-a",
		targetPct: 0.90,
		Rnd:       func() float64 { return 0 },
		priority:  []string{"laptop"},
		cached:    map[string]statusEntry{},
		links: map[string]*link{
			"laptop": {kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
			})},
		},
		status: func(context.Context) (health.Status, bool) { return health.Status{}, false },
	}
	h.Now = func() time.Time { return now }
	return h
}

// A provider account whose own snapshot is stale stays unusable for placement
// but counts as stale, so an all-stale pool refuses with the readable 503
// rather than the false pool-full 429.
func TestStaleProviderRefusalStatus(t *testing.T) {
	const base = `"id":"laptop","role":"node","key":"laptop","ok":true,"draining":false,"headroom":0.80,"fresh":false,"serveLocal":true,"egress":{"ok":true},"windows":{"monthly":{"percent":20,"resetsAt":"2027-01-01T00:00:00Z"}}`
	const provs = `[{"name":"opencode-go","usable":true,"ok":true,"fresh":false,"headroom":0.80,"windows":{"monthly":{"percent":20,"resetsAt":"2027-01-01T00:00:00Z"}}}]`
	refuse := func(t *testing.T, h *Hub) (placement, *httptest.ResponseRecorder) {
		t.Helper()
		p, ok := h.selectNode(context.Background(), "", "sess-r3-f3", "conv-r3-f3")
		if ok {
			t.Fatalf("selectNode selected %+v; fixture wants an all-unusable pool", p)
		}
		rec := httptest.NewRecorder()
		refuseUnavailable(rec, p)
		return p, rec
	}

	h := round3HubForStatus(t, `{`+base+`,"providers":`+provs+`}`)
	e, ok := h.entryOf(context.Background(), "laptop")
	if !ok {
		t.Fatal("status fetch failed")
	}
	accts := h.accountsForEntry("laptop", e, time.Now())
	if len(accts) != 1 || accts[0].Usable || accts[0].Reason != "unusable" || !accts[0].Status.Stale {
		t.Fatalf("stale provider account = %+v; want unusable with stale status", accts)
	}

	p, rec := refuse(t, h)
	if !p.SawStale {
		t.Fatal("all-stale provider pool did not record sawStale")
	}
	if rec.Code != http.StatusServiceUnavailable ||
		rec.Header().Get(edge.HeaderNotServed) != "1" ||
		rec.Header().Get(edge.HeaderEgressFailed) != "1" ||
		rec.Header().Get(edge.HeaderPoolFull) != "" {
		t.Fatalf("provider stale refusal = %d headers=%v body=%q; want 503 Not-Served/Egress-Failed",
			rec.Code, rec.Header(), strings.TrimSpace(rec.Body.String()))
	}
	if strings.Contains(rec.Body.String(), "headroom") {
		t.Fatalf("provider stale refusal reported headroom: %q", rec.Body.String())
	}

	// Control: the same stale top-level status as a legacy node-level account
	// keeps the readable stale refusal.
	legacy := round3HubForStatus(t, `{`+base+`}`)
	lp, lrec := refuse(t, legacy)
	if !lp.SawStale || lrec.Code != http.StatusServiceUnavailable || lrec.Header().Get(edge.HeaderNotServed) != "1" {
		t.Fatalf("legacy stale refusal = %d body=%q sawStale=%v; want 503 Not-Served", lrec.Code, lrec.Body.String(), lp.SawStale)
	}
}
