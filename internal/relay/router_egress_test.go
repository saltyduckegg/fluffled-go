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

func statusResponseFresh(fresh bool) *http.Response {
	body, _ := json.Marshal(map[string]any{
		"ok":         true,
		"fresh":      fresh,
		"serveLocal": true,
		"headroom":   0.90,
		"windows": map[string]any{
			"monthly": map[string]any{"percent": 10, "resetsAt": time.Now().Add(time.Hour)},
		},
	})
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(string(body))),
	}
}

func egressLink(id string, calls *int32, header http.Header) *HubLink {
	return &HubLink{ID: id, Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/status" {
			return statusResponse(1, 0.90), nil
		}
		atomic.AddInt32(calls, 1)
		h := http.Header{}
		for k, vv := range header {
			h[k] = append([]string(nil), vv...)
		}
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     h,
			Body:       io.NopCloser(strings.NewReader("upstream egress failed: unreachable")),
		}, nil
	})}
}

func markedHeaders() http.Header {
	return http.Header{
		edge.HeaderNotServed:    []string{"1"},
		edge.HeaderEgressFailed: []string{"1"},
	}
}

// A marked egress 503 on a first placement retries the other hub once as a
// first placement: no Home, Moved or Served-By, and the refusal is not Sent.
func TestMarkedEgressFirstPlacementRetriesOnce(t *testing.T) {
	var aCalls, bCalls int32
	var bHeader http.Header
	linkA := egressLink("hub-a", &aCalls, markedHeaders())
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/status" {
			return statusResponse(50, 0.50), nil
		}
		atomic.AddInt32(&bCalls, 1)
		bHeader = req.Header.Clone()
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	owner, _, _ := r.Target("s1", "s1", 100, false)
	if owner != "hub-a" {
		t.Fatalf("owner = %q; want hub-a", owner)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	if !r.Forward(rec, req, []byte(`{}`), owner) {
		t.Fatal("Forward did not handle the request")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want the retry to succeed", rec.Code)
	}
	if atomic.LoadInt32(&aCalls) != 1 || atomic.LoadInt32(&bCalls) != 1 {
		t.Fatalf("attempts = a:%d b:%d; want one each", aCalls, bCalls)
	}
	if bHeader.Get(edge.HeaderHome) != "" || edge.Moved(bHeader) || bHeader.Get(edge.HeaderServedBy) != "" {
		t.Fatalf("first-placement retry carried Home=%q Moved=%q Served-By=%q",
			bHeader.Get(edge.HeaderHome), bHeader.Get(edge.HeaderMoved), bHeader.Get(edge.HeaderServedBy))
	}
	if snap, _ := r.snapshot("s1"); snap.Sent["s1"] {
		t.Fatal("a marked egress failure marked the conversation sent")
	}
}

// A marked egress 503 for a conversation with a serving account is a move: the
// retry carries Home and Moved, and the other hub summarizes exactly once.
func TestMarkedEgressServedSessionMovesAndSummarizes(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.20, 0.90, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}},
		countingCompactor(t, &calls))
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)

	var aCalls, bCalls int32
	linkA := egressLink("hub-a", &aCalls, markedHeaders())
	linkB := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Rnd = func() float64 { return 0 }
	sess, err := router.JoinLink(context.Background(), linkB, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	orig := linkB.Transport
	linkB.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/status" {
			atomic.AddInt32(&bCalls, 1)
		}
		return orig.RoundTrip(req)
	})
	laptopEdge.SetForwarder(router)

	const session = "ses_egress_served_0011223344"
	router.sessions[session] = &sessionRecord{
		OwnerHub:   "hub-a",
		HomeHub:    "hub-a",
		ServingKey: "hub-a",
		Served:     map[string]string{session: "hub-a"},
		Boot:       router.boot,
		Epoch:      1,
	}

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", session)
	laptopEdge.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 after the move (body %s)", rec.Code, rec.Body.String())
	}
	if atomic.LoadInt32(&aCalls) != 1 || atomic.LoadInt32(&bCalls) != 1 {
		t.Fatalf("attempts = a:%d b:%d; want one each", aCalls, bCalls)
	}
	select {
	case body := <-b.up.bodies:
		got := string(body)
		if strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
			t.Fatalf("hub-b body = %q; want one summary", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("hub-b did not serve the moved session")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor calls = %d; want exactly one moved summary", got)
	}
	if snap, _ := router.snapshot(session); snap.OwnerHub != b.id {
		t.Fatalf("owner = %q; want %q", snap.OwnerHub, b.id)
	}
}

// Both hubs failing egress: each is tried at most once, the client gets a
// readable 503, and no third request is made.
func TestBothHubsEgressFailureIsReadable503(t *testing.T) {
	var aCalls, bCalls int32
	linkA := egressLink("hub-a", &aCalls, markedHeaders())
	linkB := egressLink("hub-b", &bCalls, markedHeaders())
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	owner, _, _ := r.Target("s1", "s1", 100, false)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	if !r.Forward(rec, req, []byte(`{}`), owner) {
		t.Fatal("Forward did not handle the request")
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want a readable 503", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatal("the 503 body is empty")
	}
	if atomic.LoadInt32(&aCalls) != 1 || atomic.LoadInt32(&bCalls) != 1 {
		t.Fatalf("attempts = a:%d b:%d; want one each and no loop", aCalls, bCalls)
	}
	for _, h := range []string{edge.HeaderNotServed, edge.HeaderEgressFailed} {
		if got := rec.Header().Get(h); got != "" {
			t.Fatalf("client saw internal marker %s=%q", h, got)
		}
	}
}

// With no reachable hub at all the client gets a readable 503, not a bare 502.
func TestForwardWithoutHubTransportIs503(t *testing.T) {
	link := &HubLink{ID: "hub-a", Healthy: true}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["s1"] = &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	r.Forward(rec, req, []byte(`{}`), "hub-a")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 with no transport", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatal("the 503 body is empty")
	}
}

// A transport error with no other hub is a readable 503, not a 502.
func TestForwardTransportErrorWithNoOtherHubIs503(t *testing.T) {
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["s1"] = &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	r.Forward(rec, req, []byte(`{}`), "hub-a")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 with no other hub", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatal("the 503 body is empty")
	}
}

// An unmarked 502 is a served upstream response: pass it through and do not try
// the other hub.
func TestUnmarked502PassesThrough(t *testing.T) {
	var aCalls, bCalls int32
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/status" {
			return statusResponse(10, 0.90), nil
		}
		atomic.AddInt32(&aCalls, 1)
		return &http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("upstream 502"))}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/status" {
			return statusResponse(10, 0.90), nil
		}
		atomic.AddInt32(&bCalls, 1)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	owner, _, _ := r.Target("s1", "s1", 100, false)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d; want the unmarked 502", rec.Code)
	}
	if atomic.LoadInt32(&bCalls) != 0 {
		t.Fatalf("the other hub was called %d times for an unmarked 502", bCalls)
	}
}

// With no other hub the marked 503 is still written, readable and stripped.
func TestMarkedEgressWithoutOtherHubIsReadable503(t *testing.T) {
	var calls int32
	link := egressLink("hub-a", &calls, markedHeaders())
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	owner, _, _ := r.Target("s1", "s1", 100, false)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatal("the 503 body is empty")
	}
	if rec.Header().Get(edge.HeaderEgressFailed) != "" || rec.Header().Get(edge.HeaderNotServed) != "" {
		t.Fatal("internal markers reached the client")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("attempts = %d; want one", got)
	}
}

// The owner draw drops a hub that reports a stale snapshot; an old-style status
// without fresh stays valid, and only-stale hubs fall back locally. A probe
// failure keeps the unknown candidate in the draw.
func TestOwnerDrawHonoursFreshness(t *testing.T) {
	newRouter := func(a, b http.RoundTripper) *NodeRouter {
		links := []*HubLink{
			{ID: "hub-a", Healthy: true, Transport: a},
			{ID: "hub-b", Healthy: true, Transport: b},
		}
		r := NewNodeRouter("laptop", links, 0.90, health.DefaultPolicy(),
			func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
		r.SessionHeader = "X-Opencode-Session"
		r.Rnd = func() float64 { return 0 }
		return r
	}

	t.Run("stale dropped", func(t *testing.T) {
		r := newRouter(
			roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponseFresh(false), nil }),
			roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponseFresh(true), nil }),
		)
		if owner, _, _ := r.Target("s1", "s1", 100, false); owner != "hub-b" {
			t.Fatalf("owner = %q; want the fresh hub-b", owner)
		}
	})

	t.Run("old status valid", func(t *testing.T) {
		r := newRouter(
			roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponse(10, 0.90), nil }),
			roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponseFresh(true), nil }),
		)
		if owner, _, _ := r.Target("s1", "s1", 100, false); owner != "hub-a" {
			t.Fatalf("owner = %q; want the old-style hub-a", owner)
		}
	})

	t.Run("only stale falls back local", func(t *testing.T) {
		r := newRouter(
			roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponseFresh(false), nil }),
			roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponseFresh(false), nil }),
		)
		if owner, moved, blocked := r.Target("s1", "s1", 100, false); owner != "" || moved || blocked {
			t.Fatalf("Target = %q moved=%v blocked=%v; want the local fallback", owner, moved, blocked)
		}
	})

	t.Run("probe failure unknown", func(t *testing.T) {
		r := newRouter(
			roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, io.ErrUnexpectedEOF }),
			roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, io.ErrUnexpectedEOF }),
		)
		if owner, _, _ := r.Target("s1", "s1", 100, false); owner == "" {
			t.Fatal("a probe failure removed the only candidates instead of keeping unknown weight")
		}
	})
}

// The entry's hub status cache is bounded by the freshness limit.
func TestRouterStatusCacheIsBoundedByFreshness(t *testing.T) {
	var calls int32
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return statusResponseFresh(true), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SetStatusMaxAge(10 * time.Millisecond)

	if _, ok := r.statusOf(context.Background(), "hub-a"); !ok {
		t.Fatal("first status read failed")
	}
	if _, ok := r.statusOf(context.Background(), "hub-a"); !ok {
		t.Fatal("cached status read failed")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("status probes = %d; want one cached read", got)
	}
	time.Sleep(20 * time.Millisecond)
	if _, ok := r.statusOf(context.Background(), "hub-a"); !ok {
		t.Fatal("status read after the bound failed")
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("status probes = %d; want a re-read after the bound", got)
	}
}
