package relay

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
)

// A known session the hub re-places on itself takes its from/old-pace for the
// refusal outcome line from the affinity it is leaving, not from the route's
// first-placement path.
func TestHubMovedToSelfFromRouteNamesTheOldNode(t *testing.T) {
	buf := captureLog(t)
	b := newHubRig(t, "hub-b", 0.50, 0.50, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	const session = "ses_route_self_0011223344"
	b.hub.mu.Lock()
	b.hub.affinity[session] = "node-c"
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.99, 0.01), at: time.Now()}
	b.hub.mu.Unlock()

	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("X-Opencode-Session", session)
	req.Header.Set(edge.HeaderOwner, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", resp.StatusCode)
	}

	log := buf.String()
	if !strings.Contains(log, "not served hub-b from=node-c old_pace=0.0000 reason=prepare refused") {
		t.Fatalf("log = %q; the outcome line must name the node the session left", log)
	}
}
