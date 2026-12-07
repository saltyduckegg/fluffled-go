package relay

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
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

// newGzipEdge is an edge that compresses its final upstream request regardless
// of the target host, so the tunnel paths can be exercised against httptest.
func newGzipEdge(t *testing.T, name, upstreamURL string) *edge.Edge {
	t.Helper()
	e, err := edge.New(&config.Config{
		ID: name,
		Provider: config.Provider{
			BaseURL:         upstreamURL,
			SessionHeader:   "X-Opencode-Session",
			AuthHeader:      "Authorization",
			AuthScheme:      "Bearer",
			RequestEncoding: "gzip",
		},
		KeyID:          name,
		SessionSalt:    testSalt,
		ClientIdentity: config.ClientIdentity{Mode: "fixed", Version: "2.4.5", Build: name},
	}, name+"-key")
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func gzipRequest(t *testing.T, body string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func tunnelRoundTrip(t *testing.T, sess *tunnel.Session, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Opencode-Session", "s1")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp
}

func assertSingleGzip(t *testing.T, body []byte, h http.Header, want string) {
	t.Helper()
	for k := range h {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-fluffle-") || strings.HasPrefix(lk, "x-trinity-") {
			t.Fatalf("upstream saw the internal header %s", k)
		}
	}
	if got := h.Values("Content-Encoding"); len(got) != 1 || got[0] != "gzip" {
		t.Fatalf("Content-Encoding = %#v, want one gzip", got)
	}
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("upstream body is not gzip: %v", err)
	}
	defer zr.Close()
	plain, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gunzip: %v", err)
	}
	if string(plain) != want {
		t.Fatalf("body gunzipped to %q, want %q", plain, want)
	}
	if len(plain) >= 2 && plain[0] == 0x1f && plain[1] == 0x8b {
		t.Fatal("upstream body carries a second gzip layer")
	}
}

// The hub decodes an inbound gzipped body before routing and compaction, so a
// moved request is summarized and served instead of failing as malformed.
func TestHubDecodesGzippedBodyBeforeCompaction(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	var calls int32

	hub := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "node", Token: "tok"}}, 0.15,
		hubStatus(0.05, 0.95), 0.90, countingCompactor(t, &calls))
	hub.ID = "hub"
	hub.KeyID = "hub"
	sess := startHubSession(t, hub, "node", "tok", http.NotFoundHandler())
	defer sess.Close()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"a"},{"role":"user","content":"b"},` +
		`{"role":"user","content":"c"},{"role":"user","content":"d"},` +
		`{"role":"user","content":"e"},{"role":"user","content":"f"}]}`
	compressed := gzipRequest(t, body)

	req, err := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", bytes.NewReader(compressed))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderMoved, "1")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, body = %s", resp.StatusCode, msg)
	}
	if calls == 0 {
		t.Fatal("the compactor did not summarize the decoded body")
	}

	var got []byte
	select {
	case got = <-up.bodies:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream did not receive the summarized request")
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(got, &payload); err != nil {
		t.Fatalf("upstream body is not JSON: %v (%q)", err, got)
	}
	if payload["messages"] == nil {
		t.Fatalf("upstream body lost its messages: %s", got)
	}
}

// The final egress compresses once on all three paths: direct, hub-local and
// hub to peer.
func TestFinalEgressGzipsOnceOnEveryPath(t *testing.T) {
	const body = `{"model":"m","messages":[{"role":"user","content":"hi"}]}`

	t.Run("direct", func(t *testing.T) {
		up := newUpstream(http.StatusOK)
		defer up.srv.Close()
		e := newGzipEdge(t, "node", up.srv.URL)

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Opencode-Session", "s1")
		e.ServeHTTP(httptest.NewRecorder(), req)

		headers := <-up.headers
		assertSingleGzip(t, <-up.bodies, headers, body)
		if got := headers.Get("X-Opencode-Session"); got != "s1" {
			t.Fatalf("local session = %q, want s1", got)
		}
		if got := headers.Get("User-Agent"); got != "opencode/node/2.4.5/cli" {
			t.Fatalf("User-Agent = %q", got)
		}
	})

	t.Run("hub-local", func(t *testing.T) {
		up := newUpstream(http.StatusOK)
		defer up.srv.Close()
		hub := NewHub(newGzipEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "node", Token: "tok"}}, 0.15,
			hubStatus(0.05, 0.95), 0.90, nil)
		hub.ID = "hub"
		hub.KeyID = "hub"
		sess := startHubSession(t, hub, "node", "tok", http.NotFoundHandler())
		defer sess.Close()

		if resp := tunnelRoundTrip(t, sess, body); resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		headers := <-up.headers
		assertSingleGzip(t, <-up.bodies, headers, body)
		got := headers.Get("X-Opencode-Session")
		if got == "s1" || !strings.HasPrefix(got, "ses_") || len(got) != 30 {
			t.Fatalf("relayed session = %q, want a derived ses_ id", got)
		}
		if ua := headers.Get("User-Agent"); ua != "opencode/hub/2.4.5/cli" {
			t.Fatalf("User-Agent = %q", ua)
		}
	})

	t.Run("hub-peer", func(t *testing.T) {
		hubUp := newUpstream(http.StatusOK)
		defer hubUp.srv.Close()
		peerUp := newUpstream(http.StatusOK)
		defer peerUp.srv.Close()

		hub := NewHub(newGzipEdge(t, "hub", hubUp.srv.URL), []config.Peer{
			{ID: "node", Token: "tok"},
			{ID: "peer", Token: "ptok"},
		}, 0.15, hubStatus(0.99, 0.01), 0.90, nil)
		hub.ID = "hub"
		hub.KeyID = "hub"

		nodeSess := startHubSession(t, hub, "node", "tok", http.NotFoundHandler())
		defer nodeSess.Close()

		peerMux := http.NewServeMux()
		peerMux.Handle("/status", statusHandler(5, 0.80))
		peerMux.Handle("/", newGzipEdge(t, "peer", peerUp.srv.URL))
		peerSess := startHubSession(t, hub, "peer", "ptok", peerMux)
		defer peerSess.Close()

		if resp := tunnelRoundTrip(t, nodeSess, body); resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		headers := <-peerUp.headers
		assertSingleGzip(t, <-peerUp.bodies, headers, body)
		got := headers.Get("X-Opencode-Session")
		if got == "s1" || !strings.HasPrefix(got, "ses_") || len(got) != 30 {
			t.Fatalf("peer session = %q, want a derived ses_ id", got)
		}
		if ua := headers.Get("User-Agent"); ua != "opencode/peer/2.4.5/cli" {
			t.Fatalf("peer User-Agent = %q", ua)
		}
		select {
		case got := <-hubUp.bodies:
			t.Fatalf("hub upstream saw %d bytes; the request should have gone to the peer", len(got))
		default:
		}
	})
}
