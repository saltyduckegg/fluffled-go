package relay

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/health"
	"github.com/lizz/Trinitydeepseek1017/internal/tlsutil"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
)

const testSalt = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

// upstream fails the first request with 429, then answers and records the key.
type upstream struct {
	srv   *httptest.Server
	auth  chan string
	first int32
}

func newUpstream() *upstream {
	u := &upstream{auth: make(chan string, 8)}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.CompareAndSwapInt32(&u.first, 0, 1) {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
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

func hubWith(t *testing.T, upstreamURL string, headroom float64, peers []config.Peer) *Hub {
	t.Helper()
	e := newEdge(t, "hub", upstreamURL)
	return NewHub(e, peers, 0.15, func(context.Context) (float64, bool) { return headroom, true }, nil)
}

// A 429 on the local key moves the session to the hub, which answers with its
// own credential.
func TestAFailedRequestMovesToTheHub(t *testing.T) {
	up := newUpstream()
	defer up.srv.Close()

	hub := hubWith(t, up.srv.URL, 0.80, []config.Peer{{ID: "node", Token: "tok"}})
	sess := startHub(t, hub)
	defer sess.Close()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	d := health.NewDecider("node", time.Minute, health.DefaultPolicy(), func(context.Context, string) (float64, error) {
		return 0.90, nil
	})
	d.Float = func() float64 { return 0 } // any positive probability is taken
	router := NewNodeRouter("node", []string{"hub"}, d, sess, func(context.Context) (float64, bool) {
		return 0.05, true
	})
	nodeEdge.Fwd = router

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"a":1}`))
	req.Header.Set("X-Opencode-Session", "s1")
	nodeEdge.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := <-up.auth; got != "Bearer hub-key" {
		t.Fatalf("upstream saw %q, want the hub's key", got)
	}
}

// When the hub has nothing left either, the failure is passed on unchanged.
func TestEverythingFullReturns429(t *testing.T) {
	up := newUpstream()
	defer up.srv.Close()

	hub := hubWith(t, up.srv.URL, 0.0, []config.Peer{{ID: "node", Token: "tok"}})
	sess := startHub(t, hub)
	defer sess.Close()

	// Drop the only link: the hub has nowhere to send it.
	hub.mu.Lock()
	delete(hub.links, "node")
	hub.mu.Unlock()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	d := health.NewDecider("node", time.Minute, health.DefaultPolicy(), func(context.Context, string) (float64, error) {
		return 0.90, nil
	})
	d.Float = func() float64 { return 0 }
	router := NewNodeRouter("node", []string{"hub"}, d, sess, func(context.Context) (float64, bool) {
		return 0.05, true
	})
	nodeEdge.Fwd = router

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	nodeEdge.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
}

// A request that arrived from another node must not move again: one hop only.
func TestForwardedRequestNeverMovesAgain(t *testing.T) {
	up := newUpstream()
	atomic.StoreInt32(&up.first, 1) // no 429 this time
	defer up.srv.Close()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	var moved bool
	nodeEdge.Fwd = fakeFwd{moved: &moved}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set(edge.HeaderForwarded, "1")
	nodeEdge.ServeHTTP(rec, req)

	if moved {
		t.Fatal("a forwarded request tried to move again")
	}
	if got := <-up.auth; got != "Bearer node-key" {
		t.Fatalf("upstream saw %q", got)
	}
}

type fakeFwd struct{ moved *bool }

func (f fakeFwd) Target(string) string { return "hub" }
func (f fakeFwd) Failover(context.Context, string) string {
	*f.moved = true
	return "hub"
}
func (f fakeFwd) Forward(http.ResponseWriter, *http.Request, []byte, string) bool {
	*f.moved = true
	return true
}

func startHub(t *testing.T, hub *Hub) *tunnel.Session {
	t.Helper()

	dir := t.TempDir()
	cert, err := tlsutil.LoadOrCreate(dir+"/cert.pem", dir+"/key.pem")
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
