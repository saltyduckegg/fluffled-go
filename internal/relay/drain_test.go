package relay

import (
	"bufio"
	"context"
	"fmt"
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
)

func TestQuiesceDrainsAllIngressAndRetriesOnAnotherHub(t *testing.T) {
	var calls atomic.Int32
	var releaseOnce sync.Once
	released := make(chan struct{})
	release := func() { releaseOnce.Do(func() { close(released) }) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: start\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-released:
			fmt.Fprint(w, "data: [DONE]\n\n")
		case <-r.Context().Done():
		}
	}))
	nodes := []config.Peer{{ID: "entry", Kind: config.KindNode, Token: "entry-token"}}
	a, b := newTwoHubsWithUpstreamA(t, nodes, nodes, nil, nil, 0.1, 0.8, &upstream{srv: server})
	local := httptest.NewServer(a.hub)
	defer local.Close()
	defer release()
	node := newNodeRig(t, "entry", 0.99, 0.01, hubConn{a, "entry-token"}, hubConn{b, "entry-token"})
	node.router.Rnd = func() float64 { return 0 }
	owner, _, _ := node.router.Target("retry", "retry", 100, false)
	if owner != a.id {
		t.Fatalf("initial owner = %q, want %q", owner, a.id)
	}
	b.hub.mu.Lock()
	peer := b.hub.links[a.id].tr
	b.hub.mu.Unlock()
	ingresses := []struct {
		name string
		url  string
		rt   http.RoundTripper
	}{
		{"direct", local.URL, local.Client().Transport},
		{"node", "http://hub-a", node.sessions[0].Transport()},
		{"peer", "http://hub-a", peer},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	post := func(base string, transport http.RoundTripper, session string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/chat/completions", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Opencode-Session", session)
		resp, err := transport.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}

	streams := make([]*bufio.Reader, 0, len(ingresses))
	for _, entry := range ingresses {
		resp := post(entry.url, entry.rt, entry.name)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", entry.name, resp.StatusCode)
		}
		stream := bufio.NewReader(resp.Body)
		if line, err := stream.ReadString('\n'); line != "data: start\n" || err != nil {
			t.Fatalf("%s first event = %q, %v", entry.name, line, err)
		}
		streams = append(streams, stream)
	}

	a.hub.BeginQuiesce(time.Minute)
	if s := a.hub.DrainSnapshot(); s.State != "quiescing" || s.InFlight != 3 {
		t.Fatalf("status with active streams = %+v", s)
	}
	for _, entry := range ingresses {
		resp := post(entry.url, entry.rt, "blocked-"+entry.name)
		wantNotServed := entry.name != "direct"
		if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" ||
			(resp.Header.Get(edge.HeaderNotServed) == "1") != wantNotServed {
			t.Fatalf("%s refusal = %d %v, want 503 and safe routing metadata", entry.name, resp.StatusCode, resp.Header)
		}
	}
	for _, path := range []string{"/healthz", "/status"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://hub-a"+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := node.sessions[0].Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s while quiescing = %d, want 200", path, resp.StatusCode)
		}
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`)).WithContext(ctx)
	req.Header.Set("X-Opencode-Session", "retry")
	rec := httptest.NewRecorder()
	if !node.router.Forward(rec, req, []byte(`{}`), owner) || rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "data: hello") {
		t.Fatalf("fallback response = %d %s, want hub B's upstream", rec.Code, rec.Body)
	}
	if got := calls.Load(); got != 3 || len(b.up.bodies) != 1 {
		t.Fatalf("upstream calls: A=%d, B=%d; want A=3 and B=1", got, len(b.up.bodies))
	}
	if s := a.hub.DrainSnapshot(); s.State != "quiescing" || s.InFlight != 3 {
		t.Fatalf("status after controls and refusals = %+v", s)
	}
	release()
	for i, stream := range streams {
		rest, err := io.ReadAll(stream)
		if err != nil || string(rest) != "\ndata: [DONE]\n\n" {
			t.Fatalf("%s did not finish its stream: %q, %v", ingresses[i].name, rest, err)
		}
	}
	eventually(t, func() bool {
		s := a.hub.DrainSnapshot()
		return s.State == "ready" && s.InFlight == 0
	})
}

func TestQuiesceTimeoutAndReopen(t *testing.T) {
	h := new(Hub)
	if !h.admitInference(httptest.NewRecorder(), false) {
		t.Fatal("initial request was rejected")
	}
	h.BeginQuiesce(time.Nanosecond)
	eventually(t, func() bool { return h.DrainSnapshot().State == "timed_out" })
	before := h.DrainSnapshot()
	h.BeginQuiesce(time.Minute)
	after := h.DrainSnapshot()
	if before.InFlight != 1 || after.State != "timed_out" || !before.Deadline.Equal(*after.Deadline) {
		t.Fatalf("repeat quiesce extended the deadline or changed active work: before=%+v after=%+v", before, after)
	}
	rec := httptest.NewRecorder()
	if h.admitInference(rec, false) || rec.Code != http.StatusServiceUnavailable {
		t.Fatal("expired quiesce reopened admission")
	}
	h.finishInference()
	if s := h.DrainSnapshot(); s.State != "timed_out" || s.InFlight != 0 {
		t.Fatalf("late completion lost timeout outcome: %+v", s)
	}
	h.SetDraining(false)
	if s := h.DrainSnapshot(); s.State != "accepting" || s.Deadline != nil || !h.admitInference(rec, false) {
		t.Fatalf("off did not reopen admission: %+v", s)
	}

	h.BeginQuiesce(time.Minute)
	h.SetDraining(false)
	if s := h.DrainSnapshot(); s.State != "accepting" || s.InFlight != 1 {
		t.Fatalf("off discarded an admitted request: %+v", s)
	}
	h.BeginQuiesce(time.Minute)
	h.finishInference()
	if s := h.DrainSnapshot(); s.State != "ready" || s.InFlight != 0 {
		t.Fatalf("another quiesce did not finish cleanly: %+v", s)
	}
}
