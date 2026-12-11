package relay

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// capturingTransport records the inference requests this node writes to a hub,
// with the hub's response headers, so a test can assert on the move and
// new-conversation markers before the node consumes internal ones.
type capturingTransport struct {
	inner http.RoundTripper
	mu    sync.Mutex
	reqs  []http.Header
	resps []http.Header
	code  []int
}

func (c *capturingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := c.inner.RoundTrip(req)
	if req.Method != http.MethodPost {
		return resp, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reqs = append(c.reqs, req.Header.Clone())
	if resp != nil {
		c.resps = append(c.resps, resp.Header.Clone())
		c.code = append(c.code, resp.StatusCode)
	}
	return resp, err
}

func (c *capturingTransport) requestHeaders() []http.Header {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]http.Header(nil), c.reqs...)
}

func (c *capturingTransport) responseHeaders() []http.Header {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]http.Header(nil), c.resps...)
}

// seenNode is one node process in a test: its router, the hub link it joined,
// and the captured hub requests.
type seenNode struct {
	router *NodeRouter
	link   *HubLink
	hub    *capturingTransport
	sess   *tunnel.Session
}

// joinSeenNode starts a node process that joins rig and uses seen.
func joinSeenNode(t *testing.T, rig *hubRig, seen *SeenAffinity) *seenNode {
	t.Helper()
	link := &HubLink{ID: rig.id, Addr: rig.addr, Token: "lb", Fingerprint: rig.fp}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Seen = seen
	sess, err := router.JoinLink(context.Background(), link, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	capture := &capturingTransport{inner: link.Transport}
	link.Transport = capture
	t.Cleanup(func() { _ = sess.Close() })
	return &seenNode{router: router, link: link, hub: capture, sess: sess}
}

// postSession sends one chat request through a node edge.
func postSession(t *testing.T, e *edge.Edge, session, conversation, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", session)
	req.Header.Set("X-Opencode-Session-Id", conversation)
	e.ServeHTTP(rec, req)
	return rec
}

// postSubagent sends one subagent chat request: the child shares the parent's
// affinity and names it in X-Opencode-Parent-Session-Id.
func postSubagent(t *testing.T, e *edge.Edge, session, parent, child, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", session)
	req.Header.Set("X-Opencode-Session-Id", child)
	req.Header.Set("X-Opencode-Parent-Session-Id", parent)
	e.ServeHTTP(rec, req)
	return rec
}

// TestSeenAffinityLiveSubagentIsFirstPlacement: on a live node, a brand-new
// subagent under an affinity this process already placed is a first placement,
// not a seen-only move that the hub has to summarize or refuse.
func TestSeenAffinityLiveSubagentIsFirstPlacement(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.9, 0.5,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()

	seen, err := OpenSeenAffinity(filepath.Join(t.TempDir(), "session-state.jsonl"), testSalt)
	if err != nil {
		t.Fatal(err)
	}
	n := joinSeenNode(t, b, seen)
	e := newEdge(t, "laptop", laptopUp.srv.URL)
	e.SetForwarder(n.router)

	parent := `{"model":"m","messages":[{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"}]}`
	if rec := postSession(t, e, "s1", "conv1", parent); rec.Code != http.StatusOK {
		t.Fatalf("parent status = %d; body %s", rec.Code, rec.Body.String())
	}
	if got := string(<-b.up.bodies); got != parent {
		t.Fatalf("parent upstream body = %q; want the raw first placement", got)
	}

	child := `{"model":"m","messages":[{"role":"user","content":"CHILD"}]}`
	rec := postSubagent(t, e, "s1", "conv1", "child1", child)
	if rec.Code != http.StatusOK {
		t.Fatalf("subagent status = %d; body %s; want 200 first placement", rec.Code, rec.Body.String())
	}
	if got := string(<-b.up.bodies); got != child {
		t.Fatalf("subagent upstream body = %q; want the raw first placement", got)
	}

	reqs := n.hub.requestHeaders()
	if len(reqs) != 2 {
		t.Fatalf("hub requests = %d; want 2", len(reqs))
	}
	if edge.Moved(reqs[1]) {
		t.Fatal("a new subagent under a live affinity carried a move marker")
	}
	if reqs[1].Get(edge.HeaderNewConversation) != "1" {
		t.Fatal("a new subagent under a live affinity was not advertised as new")
	}
}

// TestSeenAffinityRestartSubagentIsFirstPlaced: a subagent conversation the node
// never placed is a first placement after a restart, even under a restored
// affinity; only conversations the persisted set records are moved.
func TestSeenAffinityRestartSubagentIsFirstPlaced(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	parent := `{"model":"m","messages":[{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"}]}`
	child := `{"model":"m","messages":[{"role":"user","content":"CHILD"}]}`

	b := newHubRig(t, "hub-b", 0.9, 0.5,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()

	seen1, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	n1 := joinSeenNode(t, b, seen1)
	e1 := newEdge(t, "laptop", laptopUp.srv.URL)
	e1.SetForwarder(n1.router)
	if rec := postSession(t, e1, "s1", "conv1", parent); rec.Code != http.StatusOK {
		t.Fatalf("parent status = %d; body %s", rec.Code, rec.Body.String())
	}
	<-b.up.bodies

	seen2, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	n2 := joinSeenNode(t, b, seen2)
	e2 := newEdge(t, "laptop", laptopUp.srv.URL)
	e2.SetForwarder(n2.router)

	rec := postSubagent(t, e2, "s1", "conv1", "child1", child)
	if rec.Code != http.StatusOK {
		t.Fatalf("post-restart subagent status = %d; body %s; want 200 first placement", rec.Code, rec.Body.String())
	}
	if got := string(<-b.up.bodies); got != child {
		t.Fatalf("post-restart subagent upstream body = %q; want the raw first placement", got)
	}
	reqs := n2.hub.requestHeaders()
	if len(reqs) != 1 || edge.Moved(reqs[0]) {
		t.Fatalf("hub requests = %v; want one request without a move marker", reqs)
	}
	if reqs[0].Get(edge.HeaderNewConversation) != "1" {
		t.Fatal("a post-restart subagent the set never recorded was not advertised as new")
	}
}

// TestSeenAffinityNewAffinityIsFirstPlacement: with a loaded state file, an
// affinity that has never been placed is still a normal first placement.
func TestSeenAffinityNewAffinityIsFirstPlacement(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.9, 0.5,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}},
		countingCompactor(t, &calls))
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()

	seen, err := OpenSeenAffinity(filepath.Join(t.TempDir(), "session-state.jsonl"), testSalt)
	if err != nil {
		t.Fatal(err)
	}
	n := joinSeenNode(t, b, seen)
	e := newEdge(t, "laptop", laptopUp.srv.URL)
	e.SetForwarder(n.router)

	body := `{"model":"m","messages":[{"role":"user","content":"FRESH-1"},{"role":"user","content":"FRESH-2"}]}`
	rec := postSession(t, e, "s1", "conv1", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; body %s", rec.Code, rec.Body.String())
	}
	if got := string(<-b.up.bodies); got != body {
		t.Fatalf("upstream body = %q; want the raw first placement", got)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times for a new affinity", got)
	}
	reqs := n.hub.requestHeaders()
	if len(reqs) != 1 {
		t.Fatalf("hub requests = %d; want 1", len(reqs))
	}
	if reqs[0].Get(edge.HeaderNewConversation) != "1" {
		t.Fatal("a new affinity was not marked as a new conversation")
	}
	if edge.Moved(reqs[0]) {
		t.Fatal("a new affinity carried a move marker")
	}
	if !seen.Known("s1") {
		t.Fatal("the first placement was not recorded in the seen set")
	}
}

// TestSeenAffinityRestartIsMoved: after a restart a known affinity's next
// conversation is summarized or refused, never placed raw on an account.
func TestSeenAffinityRestartIsMoved(t *testing.T) {
	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"tail-1"},` +
		`{"role":"user","content":"tail-2"},{"role":"user","content":"tail-3"}]}`

	place := func(t *testing.T, n *seenNode, e *edge.Edge) {
		t.Helper()
		if rec := postSession(t, e, "s1", "conv1", body); rec.Code != http.StatusOK {
			t.Fatalf("first placement status = %d; body %s", rec.Code, rec.Body.String())
		}
	}

	t.Run("no compactor", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "session-state.jsonl")
		b := newHubRig(t, "hub-b", 0.9, 0.5,
			[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
		laptopUp := newUpstream(http.StatusOK)
		defer laptopUp.srv.Close()

		seen1, err := OpenSeenAffinity(path, testSalt)
		if err != nil {
			t.Fatal(err)
		}
		n1 := joinSeenNode(t, b, seen1)
		e1 := newEdge(t, "laptop", laptopUp.srv.URL)
		e1.SetForwarder(n1.router)
		place(t, n1, e1)
		<-b.up.bodies

		seen2, err := OpenSeenAffinity(path, testSalt)
		if err != nil {
			t.Fatal(err)
		}
		if !seen2.Known("s1") {
			t.Fatal("the restarted node did not load the placed affinity")
		}
		n2 := joinSeenNode(t, b, seen2)
		e2 := newEdge(t, "laptop", laptopUp.srv.URL)
		e2.SetForwarder(n2.router)

		// The node proves conv2 is new, but the hub ignores that claim on the
		// first request of a changed node boot: it moves it and, with no
		// compactor, refuses. The retry is then served as the new conversation.
		rec := postSession(t, e2, "s1", "conv2", body)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d; want 503 from the hub's moved refusal", rec.Code)
		}
		if len(b.up.bodies) != 0 {
			t.Fatal("the upstream received a body for the boot-gate refusal")
		}
		reqs := n2.hub.requestHeaders()
		if len(reqs) != 1 {
			t.Fatalf("hub requests = %d; want 1", len(reqs))
		}
		if edge.Moved(reqs[0]) {
			t.Fatal("the node marked a conversation the set never recorded as moved")
		}
		if reqs[0].Get(edge.HeaderNewConversation) != "1" {
			t.Fatal("the post-restart conversation was not advertised as new")
		}
		resps := n2.hub.responseHeaders()
		if len(resps) != 1 || resps[0].Get(edge.HeaderCompactionUnavailable) != "1" {
			t.Fatalf("hub refusal = %v; want the compaction-unavailable marker", resps)
		}
		if rec := postSession(t, e2, "s1", "conv2", body); rec.Code != http.StatusOK {
			t.Fatalf("retry status = %d; body %s; want 200", rec.Code, rec.Body.String())
		}
		if got := string(<-b.up.bodies); got != body {
			t.Fatalf("retry upstream body = %q; want the raw first placement", got)
		}
	})

	t.Run("with compactor", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "session-state.jsonl")
		var calls int32
		b := newHubRig(t, "hub-b", 0.9, 0.5,
			[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}},
			countingCompactor(t, &calls))
		laptopUp := newUpstream(http.StatusOK)
		defer laptopUp.srv.Close()

		seen1, err := OpenSeenAffinity(path, testSalt)
		if err != nil {
			t.Fatal(err)
		}
		n1 := joinSeenNode(t, b, seen1)
		e1 := newEdge(t, "laptop", laptopUp.srv.URL)
		e1.SetForwarder(n1.router)
		place(t, n1, e1)
		<-b.up.bodies

		seen2, err := OpenSeenAffinity(path, testSalt)
		if err != nil {
			t.Fatal(err)
		}
		n2 := joinSeenNode(t, b, seen2)
		e2 := newEdge(t, "laptop", laptopUp.srv.URL)
		e2.SetForwarder(n2.router)

		rec := postSession(t, e2, "s1", "conv2", body)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want 200 with a summary", rec.Code)
		}
		got := string(<-b.up.bodies)
		if strings.Contains(got, "PREFIX-") || !strings.Contains(got, "THE SUMMARY") {
			t.Fatalf("upstream body = %q; want a summary without the raw prefix", got)
		}
		if atomic.LoadInt32(&calls) < 1 {
			t.Fatal("the moved conversation was not summarized")
		}
	})
}

// TestSeenAffinityNewConversationAfterRestartIsPlaced: the boot gate covers only
// the first request of a changed node boot. The conversation served before the
// restart is moved and summarized there; a conversation the set never recorded
// is then a first placement, not a move.
func TestSeenAffinityNewConversationAfterRestartIsPlaced(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.9, 0.5,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}},
		countingCompactor(t, &calls))
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	path := filepath.Join(t.TempDir(), "session-state.jsonl")

	seen1, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	n1 := joinSeenNode(t, b, seen1)
	e1 := newEdge(t, "laptop", laptopUp.srv.URL)
	e1.SetForwarder(n1.router)
	parent := `{"model":"m","messages":[{"role":"user","content":"PREFIX-0"},{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},{"role":"user","content":"PREFIX-3"},{"role":"user","content":"tail-0"},{"role":"user","content":"tail-1"}]}`
	if rec := postSession(t, e1, "s1", "conv1", parent); rec.Code != http.StatusOK {
		t.Fatalf("first placement status = %d", rec.Code)
	}
	<-b.up.bodies

	seen2, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	n2 := joinSeenNode(t, b, seen2)
	e2 := newEdge(t, "laptop", laptopUp.srv.URL)
	e2.SetForwarder(n2.router)

	body := func(tag string) string {
		return `{"model":"m","messages":[` +
			`{"role":"user","content":"PREFIX-A"},{"role":"user","content":"PREFIX-B"},` +
			`{"role":"user","content":"` + tag + `-1"},{"role":"user","content":"` + tag + `-2"},` +
			`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	}
	// The conversation served before the restart: moved and summarized.
	if rec := postSession(t, e2, "s1", "conv1", parent); rec.Code != http.StatusOK {
		t.Fatalf("restored conversation status = %d; body %s", rec.Code, rec.Body.String())
	}
	got := string(<-b.up.bodies)
	if strings.Contains(got, "PREFIX-0") {
		t.Fatalf("restored conversation was sent raw: %q", got)
	}

	// A conversation created after the restart: one the set never recorded, so
	// it is a first placement and reaches the account unchanged.
	if rec := postSession(t, e2, "s1", "convB", body("convB")); rec.Code != http.StatusOK {
		t.Fatalf("new conversation status = %d; body %s", rec.Code, rec.Body.String())
	}
	if got := string(<-b.up.bodies); got != body("convB") {
		t.Fatalf("new conversation upstream body = %q; want the raw first placement", got)
	}
	reqs := n2.hub.requestHeaders()
	if len(reqs) != 2 {
		t.Fatalf("hub requests = %d; want 2", len(reqs))
	}
	if !edge.Moved(reqs[0]) {
		t.Fatal("the restored conversation did not carry a move marker")
	}
	if edge.Moved(reqs[1]) {
		t.Fatal("a conversation the set never recorded was marked moved")
	}
	if reqs[1].Get(edge.HeaderNewConversation) != "1" {
		t.Fatal("a conversation the set never recorded was not advertised as new")
	}
}

// TestSeenAffinitySurvivesRecordEviction: the 8192-record FIFO eviction must not
// make a persisted affinity look new.
func TestSeenAffinitySurvivesRecordEviction(t *testing.T) {
	seen, err := OpenSeenAffinity(filepath.Join(t.TempDir(), "session-state.jsonl"), testSalt)
	if err != nil {
		t.Fatal(err)
	}
	seen.Observe("s1")
	seen.ObserveConversation("s1", "s1")

	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       http.NoBody,
		}, nil
	})}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Seen = seen
	router.store("s1", &sessionRecord{OwnerHub: "hub-a", Boot: router.boot, Epoch: 1})
	for i := 0; i < affinityCap; i++ {
		router.store(fmt.Sprintf("filler-%d", i), &sessionRecord{OwnerHub: "hub-a"})
	}
	if _, ok := router.snapshot("s1"); ok {
		t.Fatal("the seeded record was not evicted")
	}

	peer, moved, blocked := router.Target("s1", "s1", 0, false)
	if blocked || !moved || peer != "hub-a" {
		t.Fatalf("Target = (%q, %v, %v); want (hub-a, true, false)", peer, moved, blocked)
	}
	rec := router.record("s1")
	if rec == nil || !rec.SeenOnly {
		t.Fatalf("rebuilt record = %+v; want SeenOnly", rec)
	}
}

// TestSeenAffinityClearsAfterFirstServedTurn: once the restored conversation
// has been served, later turns are sticky and carry no markers.
func TestSeenAffinityClearsAfterFirstServedTurn(t *testing.T) {
	seen, err := OpenSeenAffinity(filepath.Join(t.TempDir(), "session-state.jsonl"), testSalt)
	if err != nil {
		t.Fatal(err)
	}
	seen.Observe("s1")
	seen.ObserveConversation("s1", "conv1")

	var mu sync.Mutex
	var sent []http.Header
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/status" {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       http.NoBody,
			}, nil
		}
		mu.Lock()
		sent = append(sent, req.Header.Clone())
		mu.Unlock()
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{edge.HeaderServedBy: []string{"node-c"}},
			Body:       http.NoBody,
		}, nil
	})}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Seen = seen

	if peer, moved, blocked := router.Target("s1", "conv1", 0, false); blocked || !moved || peer != "hub-a" {
		t.Fatalf("restored Target = (%q, %v, %v); want (hub-a, true, false)", peer, moved, blocked)
	}
	send := func() {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", "s1")
		req.Header.Set("X-Opencode-Session-Id", "conv1")
		router.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub-a")
	}
	send()
	if rec := router.record("s1"); rec.Served["conv1"] != "node-c" {
		t.Fatalf("served hint = %q; want node-c", rec.Served["conv1"])
	}

	if peer, moved, blocked := router.Target("s1", "conv1", 0, false); blocked || moved || peer != "hub-a" {
		t.Fatalf("served Target = (%q, %v, %v); want (hub-a, false, false)", peer, moved, blocked)
	}
	send()
	mu.Lock()
	last := sent[len(sent)-1]
	mu.Unlock()
	if edge.Moved(last) {
		t.Fatal("a served conversation still carried a move marker")
	}
	if last.Get(edge.HeaderNewConversation) != "" {
		t.Fatal("a served conversation was advertised as new")
	}
	if last.Get(edge.HeaderServedBy) != "node-c" {
		t.Fatalf("served hint = %q; want node-c", last.Get(edge.HeaderServedBy))
	}
}

// TestSeenAffinityBlocksWithoutHub: with no hub reachable, a known affinity is
// refused instead of served with this node's key; a new affinity still serves
// locally.
func TestSeenAffinityBlocksWithoutHub(t *testing.T) {
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	seen, err := OpenSeenAffinity(filepath.Join(t.TempDir(), "session-state.jsonl"), testSalt)
	if err != nil {
		t.Fatal(err)
	}
	seen.Observe("s1")
	seen.ObserveConversation("s1", "conv2")
	seen.ObserveConversation("s1", "conv3")
	router := NewNodeRouter("laptop", nil, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Seen = seen

	if peer, moved, blocked := router.Target("s1", "conv2", 0, false); peer != "" || moved || !blocked {
		t.Fatalf("Target = (%q, %v, %v); want (\"\", false, true)", peer, moved, blocked)
	}

	e := newEdge(t, "laptop", laptopUp.srv.URL)
	e.SetForwarder(router)
	if rec := postSession(t, e, "s1", "conv3", `{"model":"m"}`); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("known affinity status = %d; want 503", rec.Code)
	}
	if len(laptopUp.bodies) != 0 {
		t.Fatal("a known affinity was served with this node's key")
	}

	body := `{"model":"m","messages":[{"role":"user","content":"NEW"}]}`
	if rec := postSession(t, e, "s2", "conv1", body); rec.Code != http.StatusOK {
		t.Fatalf("new affinity status = %d; want 200 locally", rec.Code)
	}
	if got := string(<-laptopUp.bodies); got != body {
		t.Fatalf("local body = %q; want the request", got)
	}
	if got := <-laptopUp.auth; got != "Bearer laptop-key" {
		t.Fatalf("local auth = %q; want this node's key", got)
	}
}

// TestSeenAffinityCorruptDegrades: a corrupt state file degrades the run, keeps
// the bad bytes, and sends no raw first placement.
func TestSeenAffinityCorruptDegrades(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	if err := os.WriteFile(path, []byte("garbage\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seen, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !seen.Degraded() {
		t.Fatal("a corrupt state file did not degrade the run")
	}
	if copies, _ := filepath.Glob(path + ".corrupt-*"); len(copies) != 1 {
		t.Fatalf("corrupt copies = %v; want one preserved file", copies)
	}

	b := newHubRig(t, "hub-b", 0.9, 0.5,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	n := joinSeenNode(t, b, seen)
	e := newEdge(t, "laptop", laptopUp.srv.URL)
	e.SetForwarder(n.router)

	body := `{"model":"m","messages":[{"role":"user","content":"FRESH-1"},{"role":"user","content":"FRESH-2"}]}`
	rec := postSession(t, e, "fresh", "fresh", body)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 for a degraded fresh affinity", rec.Code)
	}
	if len(b.up.bodies) != 0 {
		t.Fatal("a degraded run sent a raw first placement")
	}
	reqs := n.hub.requestHeaders()
	if len(reqs) != 1 || !edge.Moved(reqs[0]) {
		t.Fatalf("hub requests = %v; want one moved request", reqs)
	}
	if rec := n.router.record("fresh"); rec == nil || !rec.SeenOnly {
		t.Fatalf("record = %+v; want SeenOnly", rec)
	}
}

// TestSeenAffinityFirstEnablePlacesRaw: a first enable (no state file, no
// marker) is not degraded, writes the marker, and a fresh affinity is an
// ordinary raw first placement.
func TestSeenAffinityFirstEnablePlacesRaw(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "session-state.jsonl")
	b := newHubRig(t, "hub-b", 0.9, 0.5,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()

	seen, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if seen.Degraded() {
		t.Fatal("a first enable is degraded")
	}
	if _, err := os.Stat(path + ".enabled"); err != nil {
		t.Fatalf("first enable did not write the marker: %v", err)
	}
	n := joinSeenNode(t, b, seen)
	e := newEdge(t, "laptop", laptopUp.srv.URL)
	e.SetForwarder(n.router)

	body := `{"model":"m","messages":[{"role":"user","content":"FRESH-1"},{"role":"user","content":"FRESH-2"}]}`
	rec := postSession(t, e, "s1", "conv1", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; body %s", rec.Code, rec.Body.String())
	}
	if got := string(<-b.up.bodies); got != body {
		t.Fatalf("upstream body = %q; want the raw first placement", got)
	}
	reqs := n.hub.requestHeaders()
	if len(reqs) != 1 || edge.Moved(reqs[0]) {
		t.Fatalf("hub requests = %v; want one first placement", reqs)
	}
	if reqs[0].Get(edge.HeaderNewConversation) != "1" {
		t.Fatal("a first-enabled fresh affinity was not marked as a new conversation")
	}
}

// TestSeenAffinityLostFileIsMoved: a state file created once and then deleted
// (marker present) degrades the next start, and a fresh affinity is moved and
// refused instead of being first-placed raw.
func TestSeenAffinityLostFileIsMoved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	first, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	first.Observe("placed")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	b := newHubRig(t, "hub-b", 0.9, 0.5,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()

	seen, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !seen.Degraded() {
		t.Fatal("a lost state file did not degrade the next start")
	}
	n := joinSeenNode(t, b, seen)
	e := newEdge(t, "laptop", laptopUp.srv.URL)
	e.SetForwarder(n.router)

	body := `{"model":"m","messages":[{"role":"user","content":"FRESH-1"},{"role":"user","content":"FRESH-2"}]}`
	rec := postSession(t, e, "fresh", "fresh", body)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 for a lost set's fresh affinity", rec.Code)
	}
	if len(b.up.bodies) != 0 {
		t.Fatal("a lost set sent a raw first placement")
	}
	reqs := n.hub.requestHeaders()
	if len(reqs) != 1 || !edge.Moved(reqs[0]) {
		t.Fatalf("hub requests = %v; want one moved request", reqs)
	}
	if reqs[0].Get(edge.HeaderNewConversation) != "" {
		t.Fatal("a lost set advertised a fresh affinity as a new conversation")
	}
}

// TestSeenAffinityDegradedFallbackNeverFirstPlaces: a router given the in-memory
// fallback (as cmd/fluffled does when the state path is unusable) never
// first-places raw.
func TestSeenAffinityDegradedFallbackNeverFirstPlaces(t *testing.T) {
	seen := NewDegradedSeenAffinity()
	if seen == nil || !seen.Degraded() {
		t.Fatal("the fallback set is not degraded")
	}
	b := newHubRig(t, "hub-b", 0.9, 0.5,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()

	n := joinSeenNode(t, b, seen)
	e := newEdge(t, "laptop", laptopUp.srv.URL)
	e.SetForwarder(n.router)

	body := `{"model":"m","messages":[{"role":"user","content":"FRESH-1"},{"role":"user","content":"FRESH-2"}]}`
	rec := postSession(t, e, "fresh", "fresh", body)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 from the fallback set", rec.Code)
	}
	if len(b.up.bodies) != 0 {
		t.Fatal("the fallback set sent a raw first placement")
	}
	reqs := n.hub.requestHeaders()
	if len(reqs) != 1 || !edge.Moved(reqs[0]) {
		t.Fatalf("hub requests = %v; want one moved request", reqs)
	}
}
