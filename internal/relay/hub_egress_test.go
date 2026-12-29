package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/egress"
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
		{"fresh false not overridden", statusJSON(boolPtr(false), boolPtr(true), boolPtr(true)), true, false},
		{"serveLocal false", statusJSON(nil, boolPtr(false), nil), false, true},
		{"serveLocal false not overridden", statusJSON(boolPtr(true), boolPtr(false), boolPtr(true)), false, true},
		{"egress false", statusJSON(nil, nil, boolPtr(false)), false, true},
		{"egress false not overridden", statusJSON(boolPtr(true), boolPtr(true), boolPtr(false)), false, true},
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
	h.serveTarget(rec, req, "sess", "conv", []byte(body), "peer", false, true, statusEntry{}, false, "", -1, nil, false)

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
	h.serveTarget(rec, req, "sess", "conv", []byte(body), "peer", true, false, statusEntry{}, false, "", -1, nil, false)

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
	h.serveTarget(rec, req, "sess", "conv", []byte(`{"model":"m"}`), "", false, true, statusEntry{}, false, "", -1, summary, false)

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

// A known affinity whose current account is stale and whose re-placement has
// no usable account must return the marked 503, not a false headroom 429.
func TestKnownAffinityAllStaleIs503(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status health.Status
	}{
		{"stale", health.Status{MonthlyPct: 0.50, Headroom: 0.90, Stale: true}},
		{"egress", health.Status{MonthlyPct: 0.50, Headroom: 0.90, EgressFailed: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newUpstream(http.StatusOK)
			defer up.srv.Close()
			h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "laptop", Token: "la"}}, 0.15,
				func(context.Context) (health.Status, bool) { return tc.status, true }, 0.90, nil)
			h.ID = "hub"
			h.KeyID = "hub"
			h.mu.Lock()
			h.affinity["sess"] = ""
			h.mu.Unlock()
			sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
			defer sess.Close()

			req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
			req.Header.Set("X-Opencode-Session", "sess")
			req.Header.Set(edge.HeaderOwner, "hub")
			req.Header.Set(edge.HeaderHome, "hub")
			resp, err := sess.Transport().RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("status = %d; want 503 (not a headroom 429)", resp.StatusCode)
			}
			if resp.Header.Get(edge.HeaderNotServed) != "1" || resp.Header.Get(edge.HeaderEgressFailed) != "1" {
				t.Fatalf("markers = %v; want Not-Served and Egress-Failed", resp.Header)
			}
		})
	}
}

// A known-affinity placement must not record an account before the serve
// succeeds: a failed self fallback leaves the old affinity, and a later success
// records this hub.
func TestKnownAffinityFailedServeIsNotRemembered(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	e := newEdge(t, "hub", up.srv.URL)
	now := time.Now()
	tracker := egress.New(1, time.Minute)
	tracker.Now = func() time.Time { return now }
	e.SetEgress(tracker)
	var calls int32
	e.SetHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return nil, errors.New("dial tcp: network is unreachable")
		}
		return http.DefaultTransport.RoundTrip(req)
	})})
	tracker.Failure() // cooling: only a failed half-open probe fails this serve

	h := NewHub(e, []config.Peer{{ID: "laptop", Token: "la"}}, 0.15,
		hubStatus(0.50, 0.50), 0.90, nil)
	h.ID = "hub"
	h.KeyID = "hub"
	h.mu.Lock()
	h.affinity["sess"] = "old"
	h.cached["old"] = statusEntry{s: health.Status{MonthlyPct: 0.10, Headroom: 0.90, Stale: true}, at: time.Now()}
	h.mu.Unlock()
	var compactCalls int32
	h.compactor = countingCompactor(t, &compactCalls)
	sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
	defer sess.Close()
	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`

	send := func() *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", "sess")
		req.Header.Set(edge.HeaderOwner, "hub")
		req.Header.Set(edge.HeaderHome, "hub")
		resp, err := sess.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := send()
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 from the failed self serve", resp.StatusCode)
	}
	h.mu.Lock()
	aff := h.affinity["sess"]
	h.mu.Unlock()
	if aff != "old" {
		t.Fatalf("affinity = %q; a failed self serve must not be remembered", aff)
	}

	// Cooldown expiry allows the half-open attempt; success records this hub.
	now = now.Add(2 * time.Minute)
	resp = send()
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 after recovery", resp.StatusCode)
	}
	h.mu.Lock()
	aff = h.affinity["sess"]
	h.mu.Unlock()
	if aff != "" {
		t.Fatalf("affinity = %q; want this hub after a successful serve", aff)
	}
}

// A peer selected for a known affinity is remembered only after it serves; a
// failed peer plus failed fallback leaves the old affinity, and a later
// successful fallback records this hub.
func TestKnownAffinityFailedPeerIsNotRemembered(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	e := newEdge(t, "hub", up.srv.URL)
	now := time.Now()
	tracker := egress.New(1, time.Minute)
	tracker.Now = func() time.Time { return now }
	e.SetEgress(tracker)
	var selfCalls int32
	e.SetHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if atomic.AddInt32(&selfCalls, 1) == 1 {
			return nil, errors.New("dial tcp: network is unreachable")
		}
		return http.DefaultTransport.RoundTrip(req)
	})})
	tracker.Failure() // the fallback self serve starts cooling

	var peerCalls int32
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		edge:      e,
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.50),
		affinity:  map[string]string{"sess": "peer"},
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
	send := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("X-Opencode-Session", "sess")
		h.serveTarget(rec, req, "sess", "conv", []byte(`{"model":"m"}`), "peer", false, true, statusEntry{}, false, "", -1, nil, false)
		return rec
	}

	rec := send()
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 when both the peer and the fallback fail", rec.Code)
	}
	h.mu.Lock()
	aff := h.affinity["sess"]
	h.mu.Unlock()
	if aff != "peer" {
		t.Fatalf("affinity = %q; a failed peer/fallback must not be remembered", aff)
	}

	now = now.Add(2 * time.Minute)
	rec = send()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 after recovery (body %s)", rec.Code, rec.Body.String())
	}
	h.mu.Lock()
	aff = h.affinity["sess"]
	h.mu.Unlock()
	if aff != "" {
		t.Fatalf("affinity = %q; want this hub after a successful fallback", aff)
	}
	if got := atomic.LoadInt32(&peerCalls); got != 2 {
		t.Fatalf("peer attempts = %d; want one per turn", got)
	}
}

// A hub-peer marked 503 stays one hop: the peer is called once, the hub falls
// back here and the client sees 200, never a 508.
func TestHubPeerMarked503StaysOneHop(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	var peerCalls int32
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		edge:      newEdge(t, "hub", up.srv.URL),
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.50),
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{"peer": {s: statusAt(0.10, 0.90), key: "peer", role: config.KindHub, at: time.Now()}},
		links: map[string]*link{"peer": {
			kind: config.KindHub,
			tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
				atomic.AddInt32(&peerCalls, 1)
				return markedEgress503(), nil
			}),
		}},
		priority: []string{"peer"},
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "sess")
	h.serveTarget(rec, req, "sess", "conv", []byte(`{"model":"m"}`), "peer", false, true, statusEntry{}, false, "", -1, nil, false)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 after the local fallback", rec.Code)
	}
	if rec.Code == http.StatusLoopDetected {
		t.Fatal("a 508 reached the client")
	}
	if got := atomic.LoadInt32(&peerCalls); got != 1 {
		t.Fatalf("peer attempts = %d; want exactly one", got)
	}
}

// A peer that answers a marked 503 without Egress-Failed (for example a
// draining hub with Retry-After) is also not served.
func TestPeerNotServedWithoutEgressMarkerFallsBack(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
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
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header: http.Header{
						"Retry-After":        []string{"30"},
						edge.HeaderNotServed: []string{"1"},
					},
					Body: io.NopCloser(strings.NewReader("draining")),
				}, nil
			}),
		}},
		priority: []string{"peer"},
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "sess")
	h.serveTarget(rec, req, "sess", "conv", []byte(`{"model":"m"}`), "peer", false, true, statusEntry{}, false, "", -1, nil, false)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 from the fallback (body %s)", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(edge.HeaderNotServed) != "" || rec.Header().Get(edge.HeaderEgressFailed) != "" {
		t.Fatal("the peer's internal markers reached the client")
	}
	if got := atomic.LoadInt32(&peerCalls); got != 1 {
		t.Fatalf("peer attempts = %d; want exactly one", got)
	}
}

// stale or egress-failed, and selectNode skips it.
// A stale self Served-By hint is not served; it falls through to re-placement
// and is refused with the stale reason when no other account exists.
func TestStaleSelfHintIsNotServed(t *testing.T) {
	buf := captureLog(t)
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	stale := health.Status{MonthlyPct: 0.50, Headroom: 0.90, Stale: true}
	h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "laptop", Token: "la"}}, 0.15,
		func(context.Context) (health.Status, bool) { return stale, true }, 0.90, nil)
	h.ID = "hub"
	h.KeyID = "hub"
	sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
	defer sess.Close()

	req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "sess")
	req.Header.Set(edge.HeaderOwner, "hub")
	req.Header.Set(edge.HeaderServedBy, "hub")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503, not a stale self serve", resp.StatusCode)
	}
	if resp.Header.Get(edge.HeaderNotServed) != "1" || resp.Header.Get(edge.HeaderEgressFailed) != "1" {
		t.Fatalf("markers = %v; want Not-Served and Egress-Failed", resp.Header)
	}
	select {
	case got := <-up.auth:
		t.Fatalf("the stale self hint served with %q", got)
	default:
	}
	if log := buf.String(); !strings.Contains(log, "not kept hub reason=stale") {
		t.Fatalf("log = %q; want the stale hint reason", log)
	}
}

// A refused stale or egress-failed hint leaves the conversation on its old
// account: once that account recovers, the next turn is served raw instead of
// being summarized as a move (or refused when no summary is possible).
func TestRefusedStaleHintKeepsAffinityForRecovery(t *testing.T) {
	cases := []struct {
		name      string
		stale     bool
		egress    bool
		compactor bool
	}{
		{name: "stale with compactor", stale: true, compactor: true},
		{name: "stale without compactor", stale: true},
		{name: "egress with compactor", egress: true, compactor: true},
		{name: "egress without compactor", egress: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := newUpstream(http.StatusOK)
			defer up.srv.Close()
			var broken atomic.Bool
			broken.Store(true)
			status := func(context.Context) (health.Status, bool) {
				s := statusAt(0.50, 0.90)
				if broken.Load() {
					s.Stale = tc.stale
					s.EgressFailed = tc.egress
				}
				return s, true
			}
			var compactCalls int32
			comp := countingCompactor(t, &compactCalls)
			if !tc.compactor {
				comp = nil
			}
			h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "laptop", Token: "la"}}, 0.15, status, 0.90, comp)
			h.ID = "hub"
			h.KeyID = "hub"
			sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
			defer sess.Close()

			body := `{"model":"m","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"yo"}]}`
			do := func() *http.Response {
				req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("X-Opencode-Session", "sess")
				req.Header.Set(edge.HeaderOwner, "hub")
				req.Header.Set(edge.HeaderServedBy, "hub")
				resp, err := sess.Transport().RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}
				return resp
			}

			first := do()
			if first.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("first status = %d; want a refused re-placement", first.StatusCode)
			}
			if first.Header.Get(edge.HeaderNotServed) != "1" {
				t.Fatalf("first markers = %v; want Not-Served", first.Header)
			}
			first.Body.Close()

			broken.Store(false)
			second := do()
			defer second.Body.Close()
			if second.StatusCode != http.StatusOK {
				t.Fatalf("recovered status = %d; want 200 from the same account (body %q)", second.StatusCode, readTestBody(t, second.Body))
			}
			if got := readTestBody(t, second.Body); got != "data: hello\n\n" {
				t.Fatalf("recovered body = %q; want the upstream response", got)
			}
			if got := atomic.LoadInt32(&compactCalls); got != 0 {
				t.Fatalf("compaction calls = %d; want none after a refused placement", got)
			}
			select {
			case got := <-up.bodies:
				if string(got) != body {
					t.Fatalf("upstream body = %q; want the raw short prompt", got)
				}
			default:
				t.Fatal("the recovered request never reached the upstream")
			}
		})
	}
}

func readTestBody(t *testing.T, r io.Reader) string {
	t.Helper()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A stale peer Served-By hint is skipped and a fresh account is drawn.
func TestStalePeerHintIsReplaced(t *testing.T) {
	buf := captureLog(t)
	hubUp := newUpstream(http.StatusOK)
	defer hubUp.srv.Close()
	var staleCalls, freshCalls int32
	var compactCalls int32
	h := NewHub(newEdge(t, "hub", hubUp.srv.URL), []config.Peer{
		{ID: "laptop", Token: "la"},
		{ID: "oldpeer", Token: "op"},
		{ID: "peer", Token: "p"},
	}, 0.15, hubStatus(0.99, 0.01), 0.90, countingCompactor(t, &compactCalls))
	h.ID = "hub"
	h.KeyID = "hub"
	h.cached["oldpeer"] = statusEntry{s: health.Status{MonthlyPct: 0.10, Headroom: 0.90, Stale: true}, key: "oldpeer", role: config.KindNode, at: time.Now()}
	h.cached["peer"] = statusEntry{s: statusAt(0.20, 0.80), key: "peer", role: config.KindNode, at: time.Now()}
	h.links["oldpeer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&staleCalls, 1)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("stale"))}, nil
	})}
	h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&freshCalls, 1)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("data: hello\n\n"))}, nil
	})}
	sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
	defer sess.Close()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "sess")
	req.Header.Set(edge.HeaderOwner, "hub")
	req.Header.Set(edge.HeaderServedBy, "oldpeer")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 from the fresh peer", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&staleCalls); got != 0 {
		t.Fatalf("stale peer attempts = %d; want none", got)
	}
	if got := atomic.LoadInt32(&freshCalls); got != 1 {
		t.Fatalf("fresh peer attempts = %d; want 1", got)
	}
	if log := buf.String(); !strings.Contains(log, "not kept oldpeer reason=stale") {
		t.Fatalf("log = %q; want the stale hint reason", log)
	}
}

// A hinted peer that answers a marked 503 is called once; the redraw excludes
// it and another account serves the same client request.
func TestMarkedHintPeerIsNotDrawnTwice(t *testing.T) {
	hubUp := newUpstream(http.StatusOK)
	defer hubUp.srv.Close()
	var failedCalls, otherCalls int32
	var compactCalls int32
	h := NewHub(newEdge(t, "hub", hubUp.srv.URL), []config.Peer{
		{ID: "laptop", Token: "la"},
		{ID: "peer", Token: "p"},
		{ID: "other", Token: "o"},
	}, 0.15, hubStatus(0.99, 0.01), 0.90, countingCompactor(t, &compactCalls))
	h.ID = "hub"
	h.KeyID = "hub"
	h.cached["peer"] = statusEntry{s: statusAt(0.05, 0.95), key: "peer", role: config.KindNode, at: time.Now()}
	h.cached["other"] = statusEntry{s: statusAt(0.20, 0.80), key: "other", role: config.KindNode, at: time.Now()}
	h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&failedCalls, 1)
		return markedEgress503(), nil
	})}
	h.links["other"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&otherCalls, 1)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("data: hello\n\n"))}, nil
	})}
	sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
	defer sess.Close()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "sess")
	req.Header.Set(edge.HeaderOwner, "hub")
	req.Header.Set(edge.HeaderServedBy, "peer")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 from the redraw", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&failedCalls); got != 1 {
		t.Fatalf("failed hint attempts = %d; want exactly one", got)
	}
	if got := atomic.LoadInt32(&otherCalls); got != 1 {
		t.Fatalf("other account attempts = %d; want exactly one", got)
	}
}

// An excluded egress-failed hint must not turn a redraw with no other usable
// account into a false headroom 429: the refusal is a marked 503.
func TestExcludedEgressHintRefusesAsEgressFailure(t *testing.T) {
	buf := captureLog(t)
	hubUp := newUpstream(http.StatusOK)
	defer hubUp.srv.Close()
	var failedCalls int32
	h := NewHub(newEdge(t, "hub", hubUp.srv.URL), []config.Peer{
		{ID: "laptop", Token: "la"},
		{ID: "peer", Token: "p"},
	}, 0.15, hubStatus(0.99, 0.01), 0.90, nil)
	h.ID = "hub"
	h.KeyID = "hub"
	h.cached["peer"] = statusEntry{s: statusAt(0.05, 0.95), key: "peer", role: config.KindNode, at: time.Now()}
	h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&failedCalls, 1)
		return markedEgress503(), nil
	})}
	sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
	defer sess.Close()

	req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "sess")
	req.Header.Set(edge.HeaderOwner, "hub")
	req.Header.Set(edge.HeaderServedBy, "peer")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503, not a false 429 (body %q)", resp.StatusCode, body)
	}
	if strings.Contains(strings.ToLower(string(body)), "out of headroom") {
		t.Fatalf("body = %q; want the egress refusal, not a PoolFull 429", body)
	}
	if resp.Header.Get(edge.HeaderNotServed) != "1" || resp.Header.Get(edge.HeaderEgressFailed) != "1" {
		t.Fatalf("markers = %v; want Not-Served and Egress-Failed", resp.Header)
	}
	if got := atomic.LoadInt32(&failedCalls); got != 1 {
		t.Fatalf("failed hint attempts = %d; want exactly one", got)
	}
	if log := buf.String(); !strings.Contains(log, "reason=egress failed; not drawn again") {
		t.Fatalf("log = %q; want the excluded egress reason", log)
	}
}

// A refused hint re-placement must keep the old affinity: a later turn with no
// Served-By hint either summarizes before another account (still broken) or
// stays on the recovered account and serves the raw prompt.
func TestRefusedHintReplacementKeepsOldAffinity(t *testing.T) {
	cases := []struct {
		name    string
		recover bool
	}{
		{name: "still broken summarizes a move"},
		{name: "recovered serves the old account raw", recover: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := newUpstream(http.StatusOK)
			defer up.srv.Close()
			var compactCalls int32
			h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{
				{ID: "laptop", Token: "la"},
				{ID: "oldpeer", Token: "op"},
				{ID: "other", Token: "o"},
			}, 0.15, hubStatus(0.99, 0.01), 0.90, countingCompactor(t, &compactCalls))
			h.ID = "hub"
			h.KeyID = "hub"
			h.priority = []string{"other", "oldpeer"}

			oldBodies := make(chan []byte, 1)
			otherBodies := make(chan []byte, 1)
			h.links["oldpeer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body, _ := io.ReadAll(req.Body)
				oldBodies <- body
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("data: old\n\n"))}, nil
			})}
			h.links["other"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body, _ := io.ReadAll(req.Body)
				otherBodies <- body
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("data: other\n\n"))}, nil
			})}

			h.mu.Lock()
			h.affinity["sess"] = "oldpeer"
			h.cached["oldpeer"] = statusEntry{s: health.Status{MonthlyPct: 0.10, Headroom: 0.90, Stale: true}, key: "oldpeer", role: config.KindNode, at: time.Now()}
			h.cached["other"] = statusEntry{s: health.Status{MonthlyPct: 0.10, Headroom: 0.90, Stale: true}, key: "other", role: config.KindNode, at: time.Now()}
			h.mu.Unlock()

			body := `{"model":"m","messages":[` +
				`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
				`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
				`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
			sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
			defer sess.Close()
			send := func(hint string) *http.Response {
				req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("X-Opencode-Session", "sess")
				req.Header.Set(edge.HeaderOwner, "hub")
				if hint != "" {
					req.Header.Set(edge.HeaderServedBy, hint)
				}
				resp, err := sess.Transport().RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}
				return resp
			}

			first := send("oldpeer")
			if first.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("first status = %d; want a refused re-placement", first.StatusCode)
			}
			first.Body.Close()
			h.mu.Lock()
			aff := h.affinity["sess"]
			h.mu.Unlock()
			if aff != "oldpeer" {
				t.Fatalf("affinity = %q after a refused re-placement; want oldpeer", aff)
			}

			h.mu.Lock()
			if tc.recover {
				h.cached["oldpeer"] = statusEntry{s: statusAt(0.10, 0.90), key: "oldpeer", role: config.KindNode, at: time.Now()}
			}
			h.cached["other"] = statusEntry{s: statusAt(0.10, 0.90), key: "other", role: config.KindNode, at: time.Now()}
			h.mu.Unlock()

			second := send("")
			got := readTestBody(t, second.Body)
			second.Body.Close()
			if second.StatusCode != http.StatusOK {
				t.Fatalf("second status = %d; want 200 (body %q)", second.StatusCode, got)
			}
			if tc.recover {
				select {
				case peerBody := <-oldBodies:
					if string(peerBody) != body {
						t.Fatalf("recovered old account body = %q; want the raw prompt", peerBody)
					}
				default:
					t.Fatal("the recovered hinted account was not served")
				}
				select {
				case peerBody := <-otherBodies:
					t.Fatalf("another account received the raw prompt: %q", peerBody)
				default:
				}
				if got := atomic.LoadInt32(&compactCalls); got != 0 {
					t.Fatalf("compaction calls = %d; want none when the old account recovered", got)
				}
				return
			}
			select {
			case peerBody := <-otherBodies:
				if string(peerBody) == body {
					t.Fatal("the still-broken conversation sent its raw prefix to another account")
				}
				if !strings.Contains(string(peerBody), "THE SUMMARY") {
					t.Fatalf("other account body = %q; want a summarized move", peerBody)
				}
			default:
				t.Fatal("the still-broken conversation did not move to another account")
			}
			if got := atomic.LoadInt32(&compactCalls); got == 0 {
				t.Fatal("the still-broken move did not summarize")
			}
		})
	}
}

// A hinted peer that may have received the request but failed must not mark the
// conversation moved when the redraw is refused: the same peer can recover and
// serve the raw prompt, with or without a compactor.
func TestSentHintFailureDoesNotMarkMoved(t *testing.T) {
	for _, tc := range []struct {
		name      string
		compactor bool
	}{
		{name: "with compactor", compactor: true},
		{name: "without compactor"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newUpstream(http.StatusOK)
			defer up.srv.Close()
			var compactCalls, peerCalls int32
			var fail atomic.Bool
			fail.Store(true)
			peerBodies := make(chan []byte, 2)
			h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{
				{ID: "laptop", Token: "la"},
				{ID: "peer", Token: "p"},
			}, 0.15, hubStatus(0.99, 0.01), 0.90, countingCompactor(t, &compactCalls))
			h.ID = "hub"
			h.KeyID = "hub"
			if !tc.compactor {
				h.compactor = nil
			}
			h.mu.Lock()
			h.affinity["sess"] = "peer"
			h.cached["peer"] = statusEntry{s: statusAt(0.10, 0.90), key: "peer", role: config.KindNode, at: time.Now()}
			h.mu.Unlock()
			h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				atomic.AddInt32(&peerCalls, 1)
				body, _ := io.ReadAll(req.Body)
				peerBodies <- body
				if fail.Load() {
					return nil, errors.New("peer reset")
				}
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("data: peer\n\n"))}, nil
			})}
			sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
			defer sess.Close()

			body := `{"model":"m","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"yo"}]}`
			send := func() *http.Response {
				req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("X-Opencode-Session", "sess")
				req.Header.Set(edge.HeaderOwner, "hub")
				req.Header.Set(edge.HeaderServedBy, "peer")
				resp, err := sess.Transport().RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}
				return resp
			}

			first := send()
			if first.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("first status = %d; want a refused redraw", first.StatusCode)
			}
			first.Body.Close()
			if h.sessionMoved("sess", "sess") {
				t.Fatal("a refused redraw marked the conversation moved")
			}
			if got := h.maybeServed("sess", "sess"); got != "peer" {
				t.Fatalf("maybe served = %q; want the peer that was sent the failed request", got)
			}

			fail.Store(false)
			h.mu.Lock()
			h.cached["peer"] = statusEntry{s: statusAt(0.10, 0.90), key: "peer", role: config.KindNode, at: time.Now()}
			h.mu.Unlock()

			second := send()
			got := readTestBody(t, second.Body)
			second.Body.Close()
			if second.StatusCode != http.StatusOK {
				t.Fatalf("recovered status = %d; want a raw 200 from the same peer (body %q)", second.StatusCode, got)
			}
			if got != "data: peer\n\n" {
				t.Fatalf("recovered body = %q; want the peer response", got)
			}
			if got := atomic.LoadInt32(&peerCalls); got != 2 {
				t.Fatalf("peer attempts = %d; want the failed attempt and the recovery", got)
			}
			for i := 0; i < 2; i++ {
				select {
				case peerBody := <-peerBodies:
					if string(peerBody) != body {
						t.Fatalf("peer attempt %d body = %q; want the raw short prompt", i+1, peerBody)
					}
				default:
					t.Fatalf("peer attempt %d body was not recorded", i+1)
				}
			}
			if got := atomic.LoadInt32(&compactCalls); got != 0 {
				t.Fatalf("compaction calls = %d; want none after a refused redraw", got)
			}
		})
	}
}

// A sibling conversation can move the session affinity after a sent hint
// failure. The failed conversation may only stay raw on the account that may
// have seen it; any other account must receive a summary.
func TestSentHintFailureMaybeSiblingAffinity(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	var otherCalls int32
	var compactCalls int32
	otherBodies := make(chan []byte, 2)
	h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{
		{ID: "laptop", Token: "la"},
		{ID: "oldpeer", Token: "op"},
		{ID: "other", Token: "o"},
	}, 0.15, hubStatus(0.99, 0.01), 0.90, countingCompactor(t, &compactCalls))
	h.ID = "hub"
	h.KeyID = "hub"
	h.mu.Lock()
	h.affinity["sess"] = "oldpeer"
	h.cached["oldpeer"] = statusEntry{s: statusAt(0.10, 0.90), key: "oldpeer", role: config.KindNode, at: time.Now()}
	h.cached["other"] = statusEntry{s: health.Status{MonthlyPct: 0.10, Headroom: 0.90, Stale: true}, key: "other", role: config.KindNode, at: time.Now()}
	h.mu.Unlock()
	h.links["oldpeer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		_, _ = io.ReadAll(req.Body)
		return nil, errors.New("oldpeer reset after read")
	})}
	h.links["other"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		atomic.AddInt32(&otherCalls, 1)
		body, _ := io.ReadAll(req.Body)
		otherBodies <- body
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("data: other\n\n"))}, nil
	})}
	sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
	defer sess.Close()

	c1Body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	c2Body := `{"model":"m","messages":[{"role":"user","content":"sibling"}]}`
	send := func(conversation, body, hint string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", "sess")
		req.Header.Set("X-Opencode-Session-Id", conversation)
		req.Header.Set(edge.HeaderOwner, "hub")
		if hint != "" {
			req.Header.Set(edge.HeaderServedBy, hint)
		}
		resp, err := sess.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	first := send("c1", c1Body, "oldpeer")
	if first.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("c1 hint failure status = %d; want a refused redraw", first.StatusCode)
	}
	first.Body.Close()
	if got := h.maybeServed("sess", "c1"); got != "oldpeer" {
		t.Fatalf("c1 maybe served = %q; want oldpeer", got)
	}

	h.mu.Lock()
	h.cached["oldpeer"] = statusEntry{s: health.Status{MonthlyPct: 0.10, Headroom: 0.90, Stale: true}, key: "oldpeer", role: config.KindNode, at: time.Now()}
	h.cached["other"] = statusEntry{s: statusAt(0.10, 0.90), key: "other", role: config.KindNode, at: time.Now()}
	h.mu.Unlock()

	sibling := send("c2", c2Body, "other")
	siblingGot := readTestBody(t, sibling.Body)
	sibling.Body.Close()
	if sibling.StatusCode != http.StatusOK {
		t.Fatalf("sibling status = %d; want 200 from other (body %q)", sibling.StatusCode, siblingGot)
	}
	h.mu.Lock()
	aff := h.affinity["sess"]
	h.mu.Unlock()
	if aff != "other" {
		t.Fatalf("affinity = %q; want the sibling's account other", aff)
	}

	hintless := send("c1", c1Body, "")
	hintlessGot := readTestBody(t, hintless.Body)
	hintless.Body.Close()
	if hintless.StatusCode != http.StatusOK {
		t.Fatalf("c1 hint-less status = %d; want 200 (body %q)", hintless.StatusCode, hintlessGot)
	}
	select {
	case body := <-otherBodies:
		if string(body) != c2Body {
			t.Fatalf("sibling body = %q; want the raw sibling prompt", body)
		}
	default:
		t.Fatal("the sibling never reached other")
	}
	select {
	case body := <-otherBodies:
		if string(body) == c1Body {
			t.Fatal("the c1 raw prefix reached the sibling's account")
		}
		if !strings.Contains(string(body), "THE SUMMARY") {
			t.Fatalf("c1 body at other = %q; want a summary", body)
		}
	default:
		t.Fatal("the hint-less c1 turn never reached other")
	}
	if got := atomic.LoadInt32(&otherCalls); got != 2 {
		t.Fatalf("other attempts = %d; want the sibling and the summarized c1", got)
	}
	if got := atomic.LoadInt32(&compactCalls); got == 0 {
		t.Fatal("the hint-less c1 turn was not summarized")
	}
}

// After a sent hint failure, a hint-less first placement that draws the
// recorded peer and then sees it fail before writing must summarize on the
// hub's fallback. The recorded peer itself may still serve raw.
func TestMaybeFirstPlacementFallbackSummarizes(t *testing.T) {
	cases := []struct {
		name    string
		healthy bool
	}{
		{name: "recorded peer serves raw", healthy: true},
		{name: "recorded peer fails before write, fallback summarizes"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hubUp := newUpstream(http.StatusOK)
			defer hubUp.srv.Close()
			var compactCalls, peerChat int32
			var healthy atomic.Bool
			healthy.Store(tc.healthy)
			peerBodies := make(chan []byte, 4)
			h := NewHub(newEdge(t, "hub", hubUp.srv.URL), []config.Peer{
				{ID: "laptop", Token: "la"},
				{ID: "peer", Token: "p"},
			}, 0.15, hubStatus(0.99, 0.01), 0.90, countingCompactor(t, &compactCalls))
			h.ID = "hub"
			h.KeyID = "hub"
			h.mu.Lock()
			h.cached["peer"] = statusEntry{s: statusAt(0.10, 0.90), key: "peer", role: config.KindNode, at: time.Now()}
			h.mu.Unlock()
			h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/status" {
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(statusJSON(nil, nil, nil)))}, nil
				}
				atomic.AddInt32(&peerChat, 1)
				body, _ := io.ReadAll(req.Body)
				peerBodies <- body
				if !healthy.Load() && atomic.LoadInt32(&peerChat) == 2 {
					return markedEgress503(), nil
				}
				if atomic.LoadInt32(&peerChat) == 1 {
					return nil, errors.New("peer reset after read")
				}
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("data: peer\n\n"))}, nil
			})}
			sess := startHubSession(t, h, "laptop", "la", http.NotFoundHandler())
			defer sess.Close()

			body := `{"model":"m","messages":[` +
				`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
				`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
				`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
			send := func(hint string) *http.Response {
				req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("X-Opencode-Session", "sess")
				req.Header.Set("X-Opencode-Session-Id", "c1")
				req.Header.Set(edge.HeaderOwner, "hub")
				if hint != "" {
					req.Header.Set(edge.HeaderServedBy, hint)
				}
				resp, err := sess.Transport().RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}
				return resp
			}

			first := send("peer")
			if first.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("first status = %d; want a refused redraw", first.StatusCode)
			}
			first.Body.Close()
			if got := h.maybeServed("sess", "c1"); got != "peer" {
				t.Fatalf("maybe(c1) = %q; want peer", got)
			}

			second := send("")
			got := readTestBody(t, second.Body)
			second.Body.Close()
			if second.StatusCode != http.StatusOK {
				t.Fatalf("second status = %d; want 200 (body %q)", second.StatusCode, got)
			}
			select {
			case peerBody := <-peerBodies:
				if string(peerBody) != body {
					t.Fatalf("first peer body = %q; want the raw prompt", peerBody)
				}
			default:
				t.Fatal("the first peer attempt was not recorded")
			}
			select {
			case peerBody := <-peerBodies:
				if string(peerBody) != body {
					t.Fatalf("second peer body = %q; want the raw prompt", peerBody)
				}
			default:
				t.Fatal("the second peer attempt was not recorded")
			}
			if tc.healthy {
				if got := atomic.LoadInt32(&compactCalls); got != 0 {
					t.Fatalf("compaction calls = %d; want none when the recorded peer served", got)
				}
				return
			}
			select {
			case hubBody := <-hubUp.bodies:
				if string(hubBody) == body {
					t.Fatal("the fallback served the raw prefix although the recorded peer may have it")
				}
				if !strings.Contains(string(hubBody), "THE SUMMARY") {
					t.Fatalf("fallback body = %q; want a summary", hubBody)
				}
			default:
				t.Fatal("the fallback never reached the hub upstream")
			}
			if got := atomic.LoadInt32(&compactCalls); got == 0 {
				t.Fatal("the fallback was not summarized")
			}
		})
	}
}

// A maybe-recorded conversation must not be told to serve locally on a
// different source account; only the recorded source may stay raw.
func TestMaybeServeLocalRequiresSameAccount(t *testing.T) {
	cases := []struct {
		name      string
		maybe     string
		wantLocal bool
	}{
		{name: "other source is redrawn or refused", maybe: "oldpeer"},
		{name: "recorded source serves locally", maybe: "laptop", wantLocal: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := newUpstream(http.StatusOK)
			defer up.srv.Close()
			var compactCalls int32
			nodeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/status" {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, statusJSON(boolPtr(true), boolPtr(true), boolPtr(true)))
					return
				}
				_, _ = io.WriteString(w, "node")
			})
			h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{
				{ID: "laptop", Token: "la"},
				{ID: "oldpeer", Token: "op"},
				{ID: "other", Token: "o"},
			}, 0.15, hubStatus(0.99, 0.01), 0.90, countingCompactor(t, &compactCalls))
			h.ID = "hub"
			h.KeyID = "hub"
			h.mu.Lock()
			h.cached["oldpeer"] = statusEntry{s: health.Status{MonthlyPct: 0.10, Headroom: 0.90, Stale: true}, key: "oldpeer", role: config.KindNode, at: time.Now()}
			h.cached["other"] = statusEntry{s: health.Status{MonthlyPct: 0.10, Headroom: 0.90, Stale: true}, key: "other", role: config.KindNode, at: time.Now()}
			h.mu.Unlock()
			h.recordMaybeServed("sess", "c1", tc.maybe)
			sess := startHubSession(t, h, "laptop", "la", nodeHandler)
			defer sess.Close()

			body := `{"model":"m","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"yo"}]}`
			req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("X-Opencode-Session", "sess")
			req.Header.Set("X-Opencode-Session-Id", "c1")
			req.Header.Set(edge.HeaderOwner, "hub")
			resp, err := sess.Transport().RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			got := readTestBody(t, resp.Body)
			resp.Body.Close()
			if tc.wantLocal {
				if resp.StatusCode != http.StatusConflict || resp.Header.Get(edge.HeaderServeLocal) != "1" {
					t.Fatalf("status = %d, serve-local = %q; want a local 409 for the recorded source (body %q)", resp.StatusCode, resp.Header.Get(edge.HeaderServeLocal), got)
				}
			} else {
				if resp.StatusCode == http.StatusConflict || resp.Header.Get(edge.HeaderServeLocal) == "1" {
					t.Fatalf("status = %d, serve-local = %q; a different source must not serve locally raw", resp.StatusCode, resp.Header.Get(edge.HeaderServeLocal))
				}
				if resp.StatusCode != http.StatusServiceUnavailable {
					t.Fatalf("status = %d; want a readable 503 after redrawing without the source (body %q)", resp.StatusCode, got)
				}
			}
			if got := atomic.LoadInt32(&compactCalls); got != 0 {
				t.Fatalf("compaction calls = %d; want none for a serve-local check", got)
			}
		})
	}
}

// When the serve-local gate forces a redraw and only the source (with room)
// remains, the refusal is not headroom exhaustion: it is a not-served 503 so
// the entry retries the other hub instead of passing a terminal Pool-Full 429.
func TestMaybeServeLocalRefusalIsNotPoolFull(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	var compactCalls int32
	nodeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, statusJSON(boolPtr(true), boolPtr(true), boolPtr(true)))
			return
		}
		_, _ = io.WriteString(w, "node")
	})
	h := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{
		{ID: "laptop", Token: "la"},
		{ID: "oldpeer", Token: "op"},
	}, 0.15, hubStatus(0.99, 0.01), 0.90, countingCompactor(t, &compactCalls))
	h.ID = "hub"
	h.KeyID = "hub"
	h.recordMaybeServed("sess", "c1", "oldpeer")
	sess := startHubSession(t, h, "laptop", "la", nodeHandler)
	defer sess.Close()

	body := `{"model":"m","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"yo"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "sess")
	req.Header.Set("X-Opencode-Session-Id", "c1")
	req.Header.Set(edge.HeaderOwner, "hub")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	got := readTestBody(t, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 not a Pool-Full 429 (body %q)", resp.StatusCode, got)
	}
	if resp.Header.Get(edge.HeaderNotServed) != "1" {
		t.Fatalf("markers = %v; want Not-Served", resp.Header)
	}
	if resp.Header.Get(edge.HeaderEgressFailed) != "" || resp.Header.Get(edge.HeaderPoolFull) != "" {
		t.Fatalf("markers = %v; a maybe gate refusal must not claim egress failure or pool full", resp.Header)
	}
	if strings.TrimSpace(got) == "" {
		t.Fatal("the refusal body is empty")
	}
	if got := atomic.LoadInt32(&compactCalls); got != 0 {
		t.Fatalf("compaction calls = %d; want none for a serve-local refusal", got)
	}
}

// The per-conversation maybe record is bounded like the affinity and moved maps.
func TestMaybeServedIsBounded(t *testing.T) {
	h := &Hub{}
	for i := 0; i < affinityCap+3; i++ {
		h.recordMaybeServed(fmt.Sprintf("s%d", i), "", fmt.Sprintf("a%d", i))
	}
	h.mu.Lock()
	n, order := len(h.maybe), len(h.maybeOrder)
	h.mu.Unlock()
	if n != affinityCap || order != affinityCap {
		t.Fatalf("maybe entries = %d, order = %d; want both %d", n, order, affinityCap)
	}
	for i := 0; i < 3; i++ {
		if got := h.maybeServed(fmt.Sprintf("s%d", i), ""); got != "" {
			t.Fatalf("evicted maybe[%d] = %q; want empty", i, got)
		}
	}
	last := affinityCap + 2
	if got := h.maybeServed(fmt.Sprintf("s%d", last), ""); got != fmt.Sprintf("a%d", last) {
		t.Fatalf("newest maybe = %q; want a%d", got, last)
	}
}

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
