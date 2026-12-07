package edge

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/config"
)

// A client cannot forge the placement markers: they are stripped before the
// request reaches the router or another node.
func TestForgedPlacementHeadersAreStripped(t *testing.T) {
	fwd := &recordingFwd{peer: "hub"}
	e, err := New(&config.Config{
		ID:          "n",
		KeyID:       "n",
		Provider:    config.Provider{BaseURL: "http://127.0.0.1:1", SessionHeader: "X-Session-Id"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Session-Id", "s1")
	req.Header.Set(HeaderPlacement, "forged")
	req.Header.Set(HeaderWantPlacement, "1")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if !fwd.called {
		t.Fatal("the router did not see the request")
	}
	if got := fwd.sessions.Get(HeaderPlacement); got != "" {
		t.Fatalf("router saw forged %s = %q", HeaderPlacement, got)
	}
	if got := fwd.sessions.Get(HeaderWantPlacement); got != "" {
		t.Fatalf("router saw forged %s = %q", HeaderWantPlacement, got)
	}
}

// An upstream response cannot smuggle a placement summary to the client.
func TestUpstreamPlacementHeaderDoesNotReachClient(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderPlacement, `{"owner":"evil","kind":"first"}`)
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e, err := New(&config.Config{
		ID:          "node-c",
		KeyID:       "node-c",
		Provider:    config.Provider{BaseURL: up.URL, SessionHeader: "X-Opencode-Session"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req = req.WithContext(context.Background())
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if got := rec.Header().Get(HeaderPlacement); got != "" {
		t.Fatalf("client saw %s = %q", HeaderPlacement, got)
	}
}
