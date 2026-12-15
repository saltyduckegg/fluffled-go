package relay

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// The merged cancellation guards are defensive: cover each body so a later
// change cannot silently make a canceled caller route.
func TestProbeB_CanceledRouteEntryIsSilent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	(&Hub{}).route(rec, req, &tunnel.Session{})
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("canceled route wrote status=%d body=%q; want no response", rec.Code, rec.Body.String())
	}
}

func TestProbeB_HintLookupCancelKeepsAffinity(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.50, 0.50, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	const session = "ses_guard_hint_0011223344"
	started := make(chan struct{}, 1)
	b.hub.mu.Lock()
	b.hub.affinity[session] = "node-c"
	b.hub.links["node-c"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	b.hub.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", session)
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderServedBy, "node-c")

	done := make(chan struct{})
	go func() {
		defer close(done)
		if resp, err := laptop.Transport().RoundTrip(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()
	<-started
	cancel()
	<-done

	eventually(t, func() bool {
		b.hub.mu.Lock()
		defer b.hub.mu.Unlock()
		return b.hub.affinity[session] == "node-c" && !b.hub.moved[movedKey(session, session)]
	})
}

func TestProbeB_PlaceMovedCancelWritesNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`)).WithContext(ctx)
	h := &Hub{
		ID: "hub", KeyID: "hub", targetPct: 0.90,
		status:   hubStatus(0.10, 0.90),
		affinity: map[string]string{"s": "node-c"},
		moved:    map[string]bool{},
		cached:   map[string]statusEntry{"peer": {s: statusAt(0.10, 0.90), at: time.Now()}},
		links:    map[string]*link{},
	}
	rec := httptest.NewRecorder()
	h.placeMoved(rec, req, "s", "s", []byte(`{}`), "laptop", "peer", true, -1, false)
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("canceled placeMoved wrote status=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := h.affinity["s"]; got != "node-c" {
		t.Fatalf("affinity = %q; want node-c", got)
	}
	if h.moved[movedKey("s", "s")] {
		t.Fatal("canceled placeMoved marked the conversation moved")
	}
}

func TestProbeB_ServeTargetCancelWritesNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`)).WithContext(ctx)
	h := &Hub{
		ID: "hub", KeyID: "hub", targetPct: 0.90,
		status:   hubStatus(0.10, 0.90),
		affinity: map[string]string{"s": "node-c"},
		moved:    map[string]bool{},
		links:    map[string]*link{},
	}
	rec := httptest.NewRecorder()
	h.serveTarget(rec, req, "s", "s", []byte(`{}`), "peer", true, false, statusEntry{}, false, "", -1, nil, false)
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("canceled serveTarget wrote status=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := h.affinity["s"]; got != "node-c" {
		t.Fatalf("affinity = %q; want node-c", got)
	}
	if h.moved[movedKey("s", "s")] {
		t.Fatal("canceled serveTarget marked the conversation moved")
	}
}

func TestProbeB_ServePeerCancelDoesNotDial(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`)).WithContext(ctx)
	var calls int32
	h := &Hub{
		ID: "hub", KeyID: "hub", targetPct: 0.90,
		status:   hubStatus(0.10, 0.90),
		affinity: map[string]string{},
		links: map[string]*link{"peer": {kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls++
			return nil, io.ErrUnexpectedEOF
		})}},
	}
	rec := httptest.NewRecorder()
	handled, sent, reason := h.servePeer(rec, req, "s", "s", []byte(`{}`), "peer", false, false, nil, false)
	if !handled || !sent || reason != "" || calls != 0 {
		t.Fatalf("servePeer = handled=%v sent=%v reason=%q calls=%d; want a silent no-op", handled, sent, reason, calls)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("servePeer wrote %q", rec.Body.String())
	}
}
