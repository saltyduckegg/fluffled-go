package relay

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/tlsutil"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
)

const testSalt = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

// upstream records the credential it was called with and answers like Go.
type upstream struct {
	srv  *httptest.Server
	auth chan string
}

func newUpstream() *upstream {
	u := &upstream{auth: make(chan string, 8)}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.auth <- r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: hello\n\n")
	}))
	return u
}

func newEdge(t *testing.T, name, upstreamURL string) *edge.Edge {
	t.Helper()
	e, err := edge.New(&config.Config{
		Upstream:    upstreamURL,
		PathPrefix:  "",
		KeyID:       name,
		SessionSalt: testSalt,
	}, name+"-key")
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestSpillUsesHubKeyWhenHubHasRoom(t *testing.T) {
	up := newUpstream()
	defer up.srv.Close()

	hubEdge := newEdge(t, "hub", up.srv.URL)
	hub := NewHub(hubEdge, []config.Peer{{ID: "node", Token: "tok"}}, 0.15, func() (float64, bool) { return 0.80, true }, nil)

	sess := startHub(t, hub)
	defer sess.Close()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	nodeEdge.Spill = NewSpiller(sess, 0.15, func() (float64, bool) { return 0.02, true })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"x"}`))
	req.Header.Set("X-Opencode-Session", "sess-1")
	nodeEdge.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := <-up.auth; got != "Bearer hub-key" {
		t.Fatalf("upstream saw %q, want the hub's key", got)
	}
}

func TestSpillLearnsWhenEveryNodeIsFull(t *testing.T) {
	up := newUpstream()
	defer up.srv.Close()

	hubEdge := newEdge(t, "hub", up.srv.URL)
	hub := NewHub(hubEdge, []config.Peer{{ID: "node", Token: "tok"}}, 0.15, func() (float64, bool) { return 0.0, true }, nil)

	sess := startHub(t, hub)
	defer sess.Close()

	// Drop the only link, so the hub has nowhere to send the request.
	hub.mu.Lock()
	delete(hub.links, "node")
	hub.mu.Unlock()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	nodeEdge.Spill = NewSpiller(sess, 0.15, func() (float64, bool) { return 0.0, true })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	nodeEdge.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
}

// A request that arrived from another node must not spill again: one hop only.
func TestForwardedRequestNeverSpills(t *testing.T) {
	up := newUpstream()
	defer up.srv.Close()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	called := false
	nodeEdge.Spill = spillerFunc(func() bool { called = true; return true })

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set(edge.HeaderForwarded, "1")
	nodeEdge.ServeHTTP(rec, req)

	if called {
		t.Fatal("a forwarded request tried to spill again")
	}
	if got := <-up.auth; got != "Bearer node-key" {
		t.Fatalf("upstream saw %q", got)
	}
}

type spillerFunc func() bool

func (f spillerFunc) ShouldSpill(string, int) bool { return f() }
func (f spillerFunc) Spill(http.ResponseWriter, *http.Request, []byte) bool {
	return true
}

func startHub(t *testing.T, hub *Hub) *tunnel.Session {
	t.Helper()

	cert, err := tlsutil.LoadOrCreate(
		t.TempDir()+"/cert.pem",
		t.TempDir()+"/key.pem",
	)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				s, err := tunnel.Wrap(conn)
				if err != nil {
					return
				}
				_ = hub.ServeSession(s)
			}(c)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess, err := Join(ctx, ln.Addr().String(), tlsutil.Fingerprint(cert), "node", "tok")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = sess.Serve(http.NotFoundHandler()) }()
	return sess
}
