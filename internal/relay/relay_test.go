package relay

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/compact"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tlsutil"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

const testSalt = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

type upstream struct {
	srv  *httptest.Server
	auth chan string
}

func newUpstream(code int) *upstream {
	u := &upstream{auth: make(chan string, 8)}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code != http.StatusOK {
			w.WriteHeader(code)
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

func statusAt(pct, headroom float64) health.Status {
	return health.Status{
		MonthlyPct: pct,
		Headroom:   headroom,
		ResetAt:    time.Now().Add(8 * 24 * time.Hour),
	}
}

func newRouter(t *testing.T, sess *tunnel.Session, local, peer health.Status) *NodeRouter {
	t.Helper()
	r := NewNodeRouter("node", []string{"hub"}, 0.90, health.DefaultPolicy(), sess,
		func(context.Context) (health.Status, bool) { return local, true },
		func(context.Context, string) (health.Status, bool) { return peer, true },
	)
	r.Rnd = func() float64 { return 0 }
	return r
}

// A new session goes straight to the node with the most deadline pressure.
func TestNewSessionGoesToTheUrgentNode(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()

	hub := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "node", Token: "tok"}}, 0.15,
		hubStatus(0.20, 0.80), 0.90, nil)
	sess := startHub(t, hub)
	defer sess.Close()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	nodeEdge.Fwd = newRouter(t, sess, statusAt(0.95, 0.05), statusAt(0.10, 0.90))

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

// With no usable node the failure is passed on.
func TestEverythingFullReturns429(t *testing.T) {
	up := newUpstream(http.StatusTooManyRequests)
	defer up.srv.Close()

	hub := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "node", Token: "tok"}}, 0.15,
		hubStatus(0.99, 0.01), 0.90, nil)
	sess := startHub(t, hub)
	defer sess.Close()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	nodeEdge.Fwd = newRouter(t, sess, statusAt(0.99, 0.01), statusAt(0.99, 0.01))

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
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()

	nodeEdge := newEdge(t, "node", up.srv.URL)
	moved := false
	nodeEdge.Fwd = fakeFwd{moved: &moved}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req = req.WithContext(tunnel.WithRelayed(req.Context()))
	nodeEdge.ServeHTTP(rec, req)

	if moved {
		t.Fatal("a forwarded request tried to move again")
	}
	if got := <-up.auth; got != "Bearer node-key" {
		t.Fatalf("upstream saw %q", got)
	}
}

type fakeFwd struct{ moved *bool }

func (f fakeFwd) Target(string, string, int) (string, bool) { return "hub", false }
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

func hubStatus(pct, headroom float64) func(context.Context) (health.Status, bool) {
	return func(context.Context) (health.Status, bool) { return statusAt(pct, headroom), true }
}

func TestHubPlacesNewSessionOnTheUrgentNode(t *testing.T) {
	h := &Hub{
		status:    hubStatus(0.10, 0.90),
		targetPct: 0.90,
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{"peer": {s: statusAt(0.05, 0.80), at: time.Now()}},
		priority:  []string{"peer"},
	}

	got, ok := h.targetFor(context.Background(), "s1")
	if !ok || got != "peer" {
		t.Fatalf("placement = %q, %v; want peer", got, ok)
	}

	// Even when the hub later looks busier, the session stays where it is.
	h.mu.Lock()
	h.cached[""] = statusEntry{s: statusAt(0.0, 0.95), at: time.Now()}
	h.mu.Unlock()
	if got, _ := h.targetFor(context.Background(), "s1"); got != "peer" {
		t.Fatalf("session moved to %q, want peer", got)
	}
}

// A session that is moving away from a node must not be placed back on it.
func TestBestNodeExceptSkipsTheMovingNode(t *testing.T) {
	h := &Hub{
		status:    hubStatus(0.99, 0.01),
		targetPct: 0.90,
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"a": {s: statusAt(0.10, 0.80), at: time.Now()},
			"b": {s: statusAt(0.20, 0.70), at: time.Now()},
		},
		priority: []string{"a", "b"},
	}

	got, ok := h.bestNodeExcept(context.Background(), "a")
	if !ok || got != "b" {
		t.Fatalf("placement = %q, %v; want b", got, ok)
	}
}

// A subagent shares its parent's affinity id but not its context: a short
// child prompt must not look like a compaction of the parent, while a real
// collapse of the parent must still move the session.
func TestSubagentDoesNotResetTheParentContext(t *testing.T) {
	r := &NodeRouter{
		Local:     "node",
		Peers:     []string{"hub"},
		TargetPct: 0.90,
		Policy:    health.DefaultPolicy(),
		Cache:     health.NewCache(time.Minute),
		LocalStatus: func(context.Context) (health.Status, bool) {
			return statusAt(0.95, 0.05), true
		},
		PeerStatus: func(context.Context, string) (health.Status, bool) {
			return statusAt(0.10, 0.90), true
		},
		Rnd:        func() float64 { return 0 },
		affinity:   map[string]string{"aff": "node"},
		home:       map[string]string{"aff": "node"},
		lastTokens: map[string]int{},
	}

	if _, moved := r.Target("aff", "parent", 4000); moved {
		t.Fatal("a new conversation moved")
	}
	if _, moved := r.Target("aff", "child", 150); moved {
		t.Fatal("a subagent looked like a parent compaction")
	}
	// A real collapse of the parent must still move the session.
	if _, moved := r.Target("aff", "parent", 200); !moved {
		t.Fatal("a real compaction did not move")
	}

	r.mu.Lock()
	parent, child := r.lastTokens["parent"], r.lastTokens["child"]
	r.mu.Unlock()
	if parent != 200 {
		t.Fatalf("parent context = %d, want 200", parent)
	}
	if child != 150 {
		t.Fatalf("child context = %d, want 150", child)
	}
}

func TestHubForwardsOriginalWhenQuotaIsLow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":10}]}`)
	}))
	defer srv.Close()

	h := &Hub{compactor: compact.NewManager(
		compact.Config{QuotaFloor: 0.2, KeepRecent: 2},
		compact.NewClient(srv.URL, "k", "m"),
	)}
	in := []byte(`{"model":"m","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},{"role":"user","content":"d"}]}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(in)))

	out, ok := h.prepare(rec, req, "conv", in, true)
	if !ok {
		t.Fatalf("prepare refused the request: %d %s", rec.Code, rec.Body.String())
	}
	if string(out) != string(in) {
		t.Fatalf("low quota rewrote the body: %s", out)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("wrote status %d, want 200", rec.Code)
	}
}

func TestHubForwardsOriginalWhenSummaryFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token_plan/remains" {
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
			return
		}
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	h := &Hub{compactor: compact.NewManager(
		compact.Config{QuotaFloor: 0.2, KeepRecent: 2},
		compact.NewClient(srv.URL, "k", "m"),
	)}
	in := []byte(`{"model":"m","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},{"role":"user","content":"d"}]}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(in)))

	out, ok := h.prepare(rec, req, "conv", in, true)
	if !ok {
		t.Fatalf("prepare refused the request: %d %s", rec.Code, rec.Body.String())
	}
	if string(out) != string(in) {
		t.Fatalf("a failed summary rewrote the body: %s", out)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("wrote status %d, want 200", rec.Code)
	}
}

func TestHubKeepsSessionLocalWhenItIsTheUrgentOne(t *testing.T) {
	h := &Hub{
		status:    hubStatus(0.05, 0.90),
		targetPct: 0.90,
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{"peer": {s: statusAt(0.40, 0.60), at: time.Now()}},
		priority:  []string{"peer"},
	}

	got, ok := h.targetFor(context.Background(), "s1")
	if !ok || got != "" {
		t.Fatalf("placement = %q, %v; want the hub", got, ok)
	}
}
