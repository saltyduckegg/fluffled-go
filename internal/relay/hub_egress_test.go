package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

func statusJSON(fresh, serveLocal, egressOK *bool) string {
	body := map[string]any{
		"ok":       true,
		"headroom": 0.90,
		"windows": map[string]any{
			"monthly": map[string]any{"percent": 10, "resetsAt": time.Now().Add(time.Hour)},
		},
	}
	if fresh != nil {
		body["fresh"] = *fresh
	}
	if serveLocal != nil {
		body["serveLocal"] = *serveLocal
	}
	if egressOK != nil {
		body["egress"] = map[string]any{"ok": *egressOK}
	}
	b, _ := json.Marshal(body)
	return string(b)
}

func hubWithPeerStatus(t *testing.T, body string, calls *int32) *Hub {
	t.Helper()
	return &Hub{
		ID:    "hub",
		KeyID: "hub",
		peers: map[string]config.Peer{"peer": {ID: "peer"}},
		links: map[string]*link{"peer": {kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
			atomic.AddInt32(calls, 1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		})}},
		cached: map[string]statusEntry{},
	}
}

// A peer that reports a stale snapshot or failed egress is skipped with the
// reason; a fresh account is selected, and the selected name is logged.
func TestStaleAndEgressCandidatesAreSkipped(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.90, 0.50),
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"stale": {s: health.Status{MonthlyPct: 0.10, ResetAt: now.Add(8 * 24 * time.Hour), Headroom: 0.90, Stale: true}, at: now},
			"dead":  {s: health.Status{MonthlyPct: 0.05, ResetAt: now.Add(8 * 24 * time.Hour), Headroom: 0.95, EgressFailed: true}, at: now},
			"fresh": {s: health.Status{MonthlyPct: 0.50, ResetAt: now.Add(8 * 24 * time.Hour), Headroom: 0.60}, at: now},
		},
		priority: []string{"stale", "dead", "fresh"},
	}
	got, ok := h.bestNodeExcept(context.Background(), "", "sess", "conv")
	if !ok || got != "fresh" {
		t.Fatalf("placement = %q, %v; want fresh", got, ok)
	}
	log := buf.String()
	for _, want := range []string{
		"place candidate stale", "reason=stale",
		"place candidate dead", "reason=egress failed",
		"place selected fresh",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
}

// A sticky session whose account turned stale or lost its egress is not kept.
func TestStaleOrEgressStickyAccountIsNotKept(t *testing.T) {
	for _, tc := range []struct {
		name  string
		entry statusEntry
	}{
		{"stale", statusEntry{s: health.Status{MonthlyPct: 0.10, ResetAt: time.Now().Add(8 * 24 * time.Hour), Headroom: 0.90, Stale: true}}},
		{"egress", statusEntry{s: health.Status{MonthlyPct: 0.10, ResetAt: time.Now().Add(8 * 24 * time.Hour), Headroom: 0.90, EgressFailed: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureLog(t)
			now := time.Now()
			h := &Hub{
				ID:        "hub",
				KeyID:     "hub",
				targetPct: 0.90,
				status:    hubStatus(0.90, 0.50),
				affinity:  map[string]string{"sess": "old"},
				cached: map[string]statusEntry{
					"old":   {s: tc.entry.s, at: now},
					"fresh": {s: health.Status{MonthlyPct: 0.50, ResetAt: now.Add(8 * 24 * time.Hour), Headroom: 0.60}, at: now},
				},
				priority: []string{"old", "fresh"},
			}
			got, ok := h.targetFor(context.Background(), "sess", "conv", "")
			if !ok || got != "fresh" {
				t.Fatalf("targetFor = %q, %v; want fresh", got, ok)
			}
			log := buf.String()
			if strings.Contains(log, "place kept") {
				t.Fatalf("log = %q; kept an unusable account", log)
			}
			if !strings.Contains(log, "place selected fresh") {
				t.Fatalf("log = %q; missing the re-placement", log)
			}
		})
	}
}

// Old peers that omit fresh/eserve fields stay usable; an explicit false marks
// the account stale or egress-failed.
func TestPeerStatusFreshnessDecode(t *testing.T) {
	for _, tc := range []struct {
		name       string
		body       string
		wantStale  bool
		wantEgress bool
	}{
		{"old peer", statusJSON(nil, nil, nil), false, false},
		{"fresh false", statusJSON(boolPtr(false), nil, nil), true, false},
		{"serveLocal false", statusJSON(nil, boolPtr(false), nil), false, true},
		{"egress false", statusJSON(nil, nil, boolPtr(false)), false, true},
		{"healthy", statusJSON(boolPtr(true), boolPtr(true), boolPtr(true)), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int32
			h := hubWithPeerStatus(t, tc.body, &calls)
			e, ok := h.fetchStatus(context.Background(), "peer")
			if !ok {
				t.Fatalf("fetchStatus rejected %s", tc.body)
			}
			if e.s.Stale != tc.wantStale || e.stale != tc.wantStale {
				t.Fatalf("stale = %v/%v; want %v", e.s.Stale, e.stale, tc.wantStale)
			}
			if e.s.EgressFailed != tc.wantEgress || e.egressFailed != tc.wantEgress {
				t.Fatalf("egress = %v/%v; want %v", e.s.EgressFailed, e.egressFailed, tc.wantEgress)
			}
			if !tc.wantEgress && !e.serveLocal {
				t.Fatal("a peer without an explicit serveLocal:false was not serve-local capable")
			}
		})
	}
}

// The peer status cache is bounded by the freshness limit, so a peer is read
// again within minutes.
func TestPeerStatusCacheExpiresAtFreshnessBound(t *testing.T) {
	var calls int32
	h := hubWithPeerStatus(t, statusJSON(nil, nil, nil), &calls)
	h.MaxStatusAge = 10 * time.Millisecond

	if _, ok := h.entryOf(context.Background(), "peer"); !ok {
		t.Fatal("first read failed")
	}
	if _, ok := h.entryOf(context.Background(), "peer"); !ok {
		t.Fatal("cached read failed")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("transport calls = %d; want one cached read", got)
	}
	time.Sleep(20 * time.Millisecond)
	if _, ok := h.entryOf(context.Background(), "peer"); !ok {
		t.Fatal("read after the bound failed")
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("transport calls = %d; want a re-read after the bound", got)
	}
}

func markedEgress503() *http.Response {
	return &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Header: http.Header{
			edge.HeaderNotServed:    []string{"1"},
			edge.HeaderEgressFailed: []string{"1"},
		},
		Body: io.NopCloser(strings.NewReader("upstream egress failed")),
	}
}

func testHubFallingBack(t *testing.T) (*Hub, *upstream, *int32) {
	t.Helper()
	up := newUpstream(http.StatusOK)
	t.Cleanup(up.srv.Close)
	var peerCalls int32
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		edge:      newEdge(t, "hub", up.srv.URL),
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.50),
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{"peer": {s: statusAt(0.10, 0.90), key: "peer", role: config.KindNode, at: time.Now()}},
		links: map[string]*link{"peer": {
			kind: config.KindNode,
			tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
				atomic.AddInt32(&peerCalls, 1)
				return markedEgress503(), nil
			}),
		}},
		priority: []string{"peer"},
	}
	return h, up, &peerCalls
}

// A peer's marked egress failure is not sent: a first placement falls back here
// without a summary and records this hub as the account.
func TestPeerEgressFailureFirstPlacementFallsBackHere(t *testing.T) {
	buf := captureLog(t)
	body := `{"model":"m","messages":[{"role":"user","content":"first"}]}`
	h, up, peerCalls := testHubFallingBack(t)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "sess")
	h.serveTarget(rec, req, "sess", "conv", []byte(body), "peer", false, true, statusEntry{}, false, "", -1, nil)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 from the hub key (body %s)", rec.Code, rec.Body.String())
	}
	if got := atomic.LoadInt32(peerCalls); got != 1 {
		t.Fatalf("peer attempts = %d; want 1", got)
	}
	if got := string(<-up.bodies); got != body {
		t.Fatalf("hub upstream body = %q; want the raw first placement", got)
	}
	h.mu.Lock()
	aff := h.affinity["sess"]
	h.mu.Unlock()
	if aff != "" {
		t.Fatalf("affinity = %q; want the hub", aff)
	}
	log := buf.String()
	if !strings.Contains(log, "fallback peer -> hub") || !strings.Contains(log, "reason=egress failed") {
		t.Fatalf("log = %q; want a fallback naming the peer and the egress reason", log)
	}
}

// A moved conversation whose peer fails egress is summarized and served here.
func TestPeerEgressFailureMovedSummarizesHere(t *testing.T) {
	buf := captureLog(t)
	var calls int32
	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	h, up, peerCalls := testHubFallingBack(t)
	h.compactor = countingCompactor(t, &calls)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "sess")
	h.serveTarget(rec, req, "sess", "conv", []byte(body), "peer", true, false, statusEntry{}, false, "", -1, nil)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 after a summary (body %s)", rec.Code, rec.Body.String())
	}
	if got := atomic.LoadInt32(peerCalls); got != 1 {
		t.Fatalf("peer attempts = %d; want 1", got)
	}
	if got := string(<-up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("hub upstream body = %q; want a summary", got)
	}
	if got := atomic.LoadInt32(&calls); got < 1 {
		t.Fatalf("compactor calls = %d; want the moved fallback summarized", got)
	}
	log := buf.String()
	if !strings.Contains(log, "fallback peer -> hub") || !strings.Contains(log, "reason=egress failed") {
		t.Fatalf("log = %q; want a fallback with the egress reason", log)
	}
}

// A failed self serve is not remembered as the session's account and carries no
// placement claim naming it.
func TestSelfEgressFailureIsNotRemembered(t *testing.T) {
	buf := captureLog(t)
	e := newEdge(t, "hub", "http://127.0.0.1:1")
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		edge:      e,
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.50),
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{},
	}
	summary := &placementSummary{
		Owner:    "hub",
		Kind:     placementKindFirst,
		Selected: placementNode{ID: "hub"},
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "sess")
	req.Header.Set(edge.HeaderWantPlacement, "1")
	h.serveTarget(rec, req, "sess", "conv", []byte(`{"model":"m"}`), "", false, true, statusEntry{}, false, "", -1, summary)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 (body %s)", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(edge.HeaderNotServed) != "1" || rec.Header().Get(edge.HeaderEgressFailed) != "1" {
		t.Fatalf("marked headers missing: %v", rec.Header())
	}
	if rec.Header().Get(edge.HeaderPlacement) != "" {
		t.Fatal("a failed self serve carried a placement claim")
	}
	h.mu.Lock()
	aff, known := h.affinity["sess"]
	h.mu.Unlock()
	if known {
		t.Fatalf("affinity = %q; a failed self serve must not be remembered", aff)
	}
	if !strings.Contains(buf.String(), "reason=egress failed") {
		t.Fatalf("log = %q; want reason=egress failed", buf.String())
	}
}

// When every account is stale or egress-failed the hub answers 503 with the
// retry markers; pure headroom exhaustion keeps 429 + PoolFull.
func TestNoUsableAccountStaleIs503HeadroomIs429(t *testing.T) {
	run := func(t *testing.T, st health.Status) *http.Response {
		t.Helper()
		up := newUpstream(http.StatusOK)
		t.Cleanup(up.srv.Close)
		h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "laptop", Token: "la"}}, 0.15,
			func(context.Context) (health.Status, bool) { return st, true }, 0.90, nil)
		h.ID = "hub"
		h.KeyID = "hub"
		sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
		t.Cleanup(func() { _ = sess.Close() })

		req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("X-Opencode-Session", "sess")
		req.Header.Set(edge.HeaderOwner, "hub")
		req.Header.Set(edge.HeaderHome, "hub")
		resp, err := sess.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}

	t.Run("stale", func(t *testing.T) {
		now := time.Now()
		resp := run(t, health.Status{MonthlyPct: 0.50, ResetAt: now.Add(8 * 24 * time.Hour), Headroom: 0.90, Stale: true})
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d; want 503", resp.StatusCode)
		}
		if resp.Header.Get(edge.HeaderNotServed) != "1" || resp.Header.Get(edge.HeaderEgressFailed) != "1" {
			t.Fatalf("stale refusal markers = %v", resp.Header)
		}
	})

	t.Run("headroom", func(t *testing.T) {
		now := time.Now()
		resp := run(t, health.Status{MonthlyPct: 0.99, ResetAt: now.Add(8 * 24 * time.Hour), Headroom: 0.01})
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("status = %d; want 429", resp.StatusCode)
		}
		if resp.Header.Get(edge.HeaderPoolFull) != "1" {
			t.Fatalf("pool-full marker = %q", resp.Header.Get(edge.HeaderPoolFull))
		}
	})
}

// A peer status endpoint (not a hand-written cache entry) can mark an account
// stale or egress-failed, and selectNode skips it.
func TestPeerStatusHandlerStaleIsSkipped(t *testing.T) {
	var calls int32
	h := hubWithPeerStatus(t, statusJSON(boolPtr(false), boolPtr(true), boolPtr(true)), &calls)
	h.targetPct = 0.90
	h.status = hubStatus(0.90, 0.50)
	h.affinity = map[string]string{}
	h.priority = []string{"peer", "fresh"}
	h.cached["fresh"] = statusEntry{s: statusAt(0.50, 0.60), at: time.Now()}

	got, ok := h.bestNodeExcept(context.Background(), "", "sess", "conv")
	if !ok || got != "fresh" {
		t.Fatalf("placement = %q, %v; want fresh", got, ok)
	}
	if calls == 0 {
		t.Fatal("the stale peer was never read")
	}
}

// A peer that has egress-failed but still has headroom is skipped too.
func TestPeerStatusHandlerEgressFailedIsSkipped(t *testing.T) {
	var calls int32
	h := hubWithPeerStatus(t, statusJSON(boolPtr(true), boolPtr(false), nil), &calls)
	h.targetPct = 0.90
	h.status = hubStatus(0.90, 0.50)
	h.affinity = map[string]string{}
	h.priority = []string{"peer", "fresh"}
	h.cached["fresh"] = statusEntry{s: statusAt(0.50, 0.60), at: time.Now()}

	got, ok := h.bestNodeExcept(context.Background(), "", "sess", "conv")
	if !ok || got != "fresh" {
		t.Fatalf("placement = %q, %v; want fresh", got, ok)
	}
}
