package relay

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
)

// A hinted peer whose link fails is moved away from after its cached status is
// dropped, but the captured old pace still names the account it left instead of
// logging unknown.
func TestHubHintMoveKeepsTheCachedOldPace(t *testing.T) {
	buf := captureLog(t)
	b := newHubRig(t, "hub-b", 0.50, 0.50, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	const session = "ses_hint_gone_0011223344"
	b.hub.mu.Lock()
	b.hub.affinity[session] = "node-c"
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.10, 0.90), at: time.Now()}
	b.hub.links["node-c"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	})}
	b.hub.mu.Unlock()

	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("X-Opencode-Session", session)
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderServedBy, "node-c")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	log := buf.String()
	if !strings.Contains(log, "move node-c -> hub-b old_pace=0.1000") {
		t.Fatalf("log = %q; want the cached old pace on the move line", log)
	}
	if strings.Contains(log, "move node-c") && strings.Contains(log, "old_pace=unknown") {
		t.Fatalf("log = %q; the cached old pace was dropped with the cache entry", log)
	}
}

// A moved session the hub places on itself still reports that no account served
// when its own prepare refuses, instead of leaving only the completed move line.
func TestHubMovedToSelfRefusedLogsNotServed(t *testing.T) {
	buf := captureLog(t)
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.01, 0.99),
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{},
		priority:  []string{},
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	h.placeMoved(rec, req, "ses_moveself_0011223344", "conv", []byte(`{}`), "laptop", "laptop", true, -1, false)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", rec.Code)
	}
	log := buf.String()
	for _, want := range []string{
		"hub: place session=ses_moveself_0011223344 conversation=conv move laptop -> hub",
		"hub: place session=ses_moveself_0011223344 conversation=conv not served hub from=laptop old_pace=unknown reason=prepare refused",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
}

// A first placement the hub refuses is not a move: prepare already logged why,
// so no outcome line names an old account and a fallback that never happened.
func TestHubFirstPlacementRefusedLogsNoSelfOutcome(t *testing.T) {
	buf := captureLog(t)
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.01, 0.99),
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{},
		priority:  []string{},
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	var calls int32
	h.compactor = countingCompactor(t, &calls)
	h.serveTarget(rec, req, "ses_firstself_0011223344", "conv", []byte(`{}`), "", false, true, statusEntry{}, false, "", -1, nil, false)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d; want 400", rec.Code)
	}
	log := buf.String()
	if !strings.Contains(log, "bad request body") {
		t.Fatalf("log = %q; want prepare's own reason", log)
	}
	if strings.Contains(log, "not served") {
		t.Fatalf("log = %q; a first-placement refusal claimed a refused fallback", log)
	}
}
