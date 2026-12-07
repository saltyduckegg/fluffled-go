package relay

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// Every session state-change line carries the full affinity, and the
// conversation when it differs. Without these assertions a formatter or call
// site regression to a truncated or missing id passes the suite.
func TestSessionStateLinesCarryTheFullSession(t *testing.T) {
	const full = "ses_state_00112233445566"

	t.Run("starts locally", func(t *testing.T) {
		buf := captureLog(t)
		r := NewNodeRouter("laptop", nil, 0.90, health.DefaultPolicy(), nil)
		r.SessionHeader = "X-Opencode-Session"
		if owner, _, _ := r.Target(full, full, 10, false); owner != "" {
			t.Fatalf("owner = %q; want local", owner)
		}
		if want := "router: session=" + full + " starts locally (no hub reachable)"; !strings.Contains(buf.String(), want) {
			t.Fatalf("log = %q; want %q", buf.String(), want)
		}
	})

	t.Run("blocked", func(t *testing.T) {
		buf := captureLog(t)
		link := &HubLink{ID: "hub-a", Healthy: false}
		r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
			func(context.Context) (health.Status, bool) { return statusAt(0.5, 0.5), true })
		r.SessionHeader = "X-Opencode-Session"
		key := full + "-blocked"
		r.sessions[key] = &sessionRecord{
			OwnerHub: "hub-a", HomeHub: "hub-a", ServingKey: "node-c",
			Served: map[string]string{"conv": "node-c"}, ServedOrder: []string{"conv"},
			Boot: r.boot, Epoch: 1,
		}
		if _, _, blocked := r.Target(key, "conv", 10, false); !blocked {
			t.Fatalf("blocked = %v; want true", blocked)
		}
		want := "router: session=" + key + " conversation=conv blocked;"
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("log = %q; want %q", buf.String(), want)
		}
	})

	t.Run("fell back local", func(t *testing.T) {
		buf := captureLog(t)
		link := &HubLink{ID: "hub-a", Healthy: false}
		r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
			func(context.Context) (health.Status, bool) { return statusAt(0.5, 0.5), true })
		r.SessionHeader = "X-Opencode-Session"
		key := full + "-fallback"
		r.sessions[key] = &sessionRecord{
			OwnerHub: "hub-a", HomeHub: "hub-a", ServingKey: "laptop",
			Served: map[string]string{"conv": "laptop"}, ServedOrder: []string{"conv"},
			Boot: r.boot, Epoch: 1,
		}
		if owner, _, blocked := r.Target(key, "conv", 10, false); owner != "" || blocked {
			t.Fatalf("Target = %q blocked=%v; want local", owner, blocked)
		}
		want := "router: session=" + key + " conversation=conv fell back local; owner \"hub-a\" unreachable"
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("log = %q; want %q", buf.String(), want)
		}
	})

	t.Run("moves", func(t *testing.T) {
		buf := captureLog(t)
		tr := roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponse(10, 0.9), nil })
		a := &HubLink{ID: "hub-a", Healthy: true, Transport: tr}
		b := &HubLink{ID: "hub-b", Healthy: true, Transport: tr}
		r := NewNodeRouter("laptop", []*HubLink{a, b}, 0.90, health.DefaultPolicy(), nil)
		r.SessionHeader = "X-Opencode-Session"
		r.Rnd = func() float64 { return 0 }
		key := full + "-moved"
		r.sessions[key] = &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1}
		if next := r.failoverToMoved(context.Background(), key, "hub-a", "conv"); next == "" {
			t.Fatal("no failover target")
		}
		want := "router: session=" + key + " conversation=conv moves \"hub-a\" -> \"hub-b\""
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("log = %q; want %q", buf.String(), want)
		}
	})
}

// The hub's wrong-owner and node-boot-change lines name the full session too.
func TestHubSessionLinesCarryTheFullSession(t *testing.T) {
	const session = "ses_hubstate_00112233445566"

	t.Run("wrong owner", func(t *testing.T) {
		buf := captureLog(t)
		a := newHubRig(t, "hub-a", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}}, nil)
		sess := startHubSession(t, a.hub, "laptop", "la", http.NotFoundHandler())
		defer sess.Close()

		req, _ := http.NewRequest(http.MethodPost, "http://hub-a/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set(edge.HeaderOwner, "hub-b")
		resp, err := sess.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		want := "hub: wrong owner \"hub-b\" for session=" + session + " (this is hub-a)"
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("log = %q; want %q", buf.String(), want)
		}
	})

	t.Run("boot changed", func(t *testing.T) {
		buf := captureLog(t)
		b := newHubRig(t, "hub-b", 0.99, 0.01, []config.Peer{
			{ID: "laptop", Kind: config.KindNode, Token: "lb"},
			{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
		}, nil)
		laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
		defer laptop.Close()
		nodeCUp := newUpstream(http.StatusOK)
		defer nodeCUp.srv.Close()
		nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
		nodeCMux := http.NewServeMux()
		nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
		nodeCMux.Handle("/", nodeCEdge)
		nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
		defer nodeC.Close()

		b.hub.mu.Lock()
		b.hub.affinity[session] = "node-c"
		b.hub.epochs[session] = epochRecord{boot: "old-boot", epoch: 5}
		b.hub.mu.Unlock()

		req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions",
			strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set(edge.HeaderOwner, "hub-b")
		req.Header.Set(edge.HeaderEpoch, "new-boot-1")
		req.Header.Set(edge.HeaderNewConversation, "1")
		resp, err := laptop.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		want := "hub: node boot changed for session=" + session + "; ignoring new-conversation marker"
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("log = %q; want %q", buf.String(), want)
		}
	})
}
