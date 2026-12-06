package relay

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// A subagent conversation gets its own owner. Moving the parent must not move
// the child, and the child must keep its own hub while that link is healthy.
func TestSubagentPlacementDoesNotFollowParent(t *testing.T) {
	link := func(id string) *HubLink {
		return &HubLink{
			ID:        id,
			Healthy:   true,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponse(50, 0.5), nil }),
		}
	}
	r := NewNodeRouter("laptop", []*HubLink{link("hub-a"), link("hub-b"), link("hub-c")}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.5, 0.5), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	parent, moved, blocked := r.Target("s", "s", 100, false)
	if parent != "hub-a" || moved || blocked {
		t.Fatalf("parent placement = %q moved=%v blocked=%v; want hub-a", parent, moved, blocked)
	}
	r.Rnd = func() float64 { return 0.5 }
	child, moved, blocked := r.Target("s", "child", 100, true)
	if child != "hub-b" || moved || blocked {
		t.Fatalf("child placement = %q moved=%v blocked=%v; want hub-b", child, moved, blocked)
	}

	// Simulate the parent moving to a third hub. The child keeps its own
	// record, owner and epoch.
	r.update("s", func(rec *sessionRecord) {
		rec.OwnerHub = "hub-c"
		rec.Epoch++
	})
	child2, moved, blocked := r.Target("s", "child", 100, true)
	if child2 != "hub-b" || moved || blocked {
		t.Fatalf("child after parent move = %q moved=%v blocked=%v; want hub-b", child2, moved, blocked)
	}
	parentRec, _ := r.snapshot("s")
	childRec, _ := r.snapshot(r.sessionKey("s", "child", true))
	if parentRec.OwnerHub != "hub-c" {
		t.Fatalf("parent owner = %q; want hub-c", parentRec.OwnerHub)
	}
	if childRec.OwnerHub != "hub-b" {
		t.Fatalf("child owner = %q; want hub-b", childRec.OwnerHub)
	}
}

// A terminal compaction refusal must not be retried as a move on another hub.
func TestCompactionRefusalDoesNotFailover(t *testing.T) {
	var otherCalls int32
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header: http.Header{
				edge.HeaderNotServed:             []string{"1"},
				edge.HeaderCompactionUnavailable: []string{"1"},
			},
			Body: io.NopCloser(strings.NewReader("compaction unavailable")),
		}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&otherCalls, 1)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.5, 0.5), true })
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["s1"] = &sessionRecord{OwnerHub: "hub-a", Boot: r.boot, Epoch: 1}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), "hub-a")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", rec.Code)
	}
	if got := atomic.LoadInt32(&otherCalls); got != 0 {
		t.Fatalf("other hub was called %d times; a terminal refusal must not fail over", got)
	}
	if got := rec.Header().Get(edge.HeaderCompactionUnavailable); got != "" {
		t.Fatalf("client saw internal header %q", got)
	}
}

// After a node boot change, a new subagent conversation is a first placement,
// while the existing parent conversation is still treated as a move.
func TestNewSubagentAfterBootIsFirstPlacement(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.2, 0.90, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	b.hub.mu.Lock()
	b.hub.affinity["parent"] = "node-c"
	b.hub.epochs["parent"] = epochRecord{boot: "old", epoch: 5}
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	send := func(session, conversation, parent string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set("X-Opencode-Session-Id", conversation)
		if parent != "" {
			req.Header.Set("X-Opencode-Parent-Session-Id", parent)
		}
		req.Header.Set(edge.HeaderOwner, "hub-b")
		req.Header.Set(edge.HeaderEpoch, "new-boot-1")
		req.Header.Set(edge.HeaderNewConversation, "1")
		resp, err := laptop.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := send("parent", "child", "parent")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("new subagent status = %d; want 200", resp.StatusCode)
	}
	if got := string(<-b.up.bodies); !strings.Contains(got, "PREFIX") {
		t.Fatalf("new subagent body = %q; want the raw first placement", got)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times for a new subagent; want 0", got)
	}

	resp = send("parent", "parent", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("moved parent status = %d; want 200", resp.StatusCode)
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("moved parent body = %q; want a summary", got)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor called %d times for the moved parent; want 1", got)
	}
}

// A served subagent whose serving node is gone fails closed when it cannot be
// summarized. A new subagent for the same parent can still be placed elsewhere.
func TestServedSubagentFailsClosedAndNewChildCanStart(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.2, 0.90, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	key := placementKey("parent", "child", true)
	b.hub.mu.Lock()
	b.hub.affinity[key] = "node-c"
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[{"role":"user","content":"short"}]}`
	send := func(conversation, marker string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", "parent")
		req.Header.Set("X-Opencode-Session-Id", conversation)
		req.Header.Set("X-Opencode-Parent-Session-Id", "parent")
		req.Header.Set(edge.HeaderOwner, "hub-b")
		if marker != "" {
			req.Header.Set(edge.HeaderNewConversation, marker)
		}
		resp, err := laptop.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := send("child", "")
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("served child status = %d; want 503", resp.StatusCode)
	}
	if resp.Header.Get(edge.HeaderCompactionUnavailable) != "1" {
		t.Fatal("a failed-over short child was not marked terminal")
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	resp = send("child2", "1")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("new child status = %d; want 200", resp.StatusCode)
	}
	if got := string(<-b.up.bodies); !strings.Contains(got, "short") {
		t.Fatalf("new child body = %q; want the raw first placement", got)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// An existing subagent that has moved and cannot be summarized gets a terminal
// refusal with no retry on another hub.
func TestOldSubagentAfterBootFailsClosed(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.2, 0.90, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	key := placementKey("parent", "child", true)
	b.hub.mu.Lock()
	b.hub.affinity[key] = "node-c"
	b.hub.epochs[key] = epochRecord{boot: "old", epoch: 5}
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[{"role":"user","content":"short"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "parent")
	req.Header.Set("X-Opencode-Session-Id", "child")
	req.Header.Set("X-Opencode-Parent-Session-Id", "parent")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderEpoch, "new-boot-1")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", resp.StatusCode)
	}
	if resp.Header.Get(edge.HeaderCompactionUnavailable) != "1" {
		t.Fatal("a fail-closed move did not mark the refusal terminal")
	}
	if resp.Header.Get(edge.HeaderNotServed) != "1" {
		t.Fatal("a fail-closed move was not marked pre-routing")
	}
}
