package relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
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
	srv     *httptest.Server
	auth    chan string
	headers chan http.Header
}

func newUpstream(code int) *upstream {
	u := &upstream{
		auth:    make(chan string, 8),
		headers: make(chan http.Header, 8),
	}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code != http.StatusOK {
			w.WriteHeader(code)
			return
		}
		u.auth <- r.Header.Get("Authorization")
		u.headers <- r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: hello\n\n")
	}))
	return u
}

func newEdge(t *testing.T, name, upstreamURL string) *edge.Edge {
	t.Helper()
	return newEdgeWithIdentity(t, name, upstreamURL, config.ClientIdentity{
		Mode:    "fixed",
		Version: "2.4.5",
		Build:   name,
	})
}

func newEdgeWithIdentity(t *testing.T, name, upstreamURL string, identity config.ClientIdentity) *edge.Edge {
	t.Helper()
	e, err := edge.New(&config.Config{
		Provider: config.Provider{
			BaseURL:       upstreamURL,
			SessionHeader: "X-Opencode-Session",
			AuthHeader:    "Authorization",
			AuthScheme:    "Bearer",
		},
		KeyID:          name,
		SessionSalt:    testSalt,
		ClientIdentity: identity,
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
	req.Header.Set("User-Agent", "opencode/evil/9.9.9/desktop")
	req.Header.Set("X-Opencode-Client", "desktop")
	nodeEdge.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := <-up.auth; got != "Bearer hub-key" {
		t.Fatalf("upstream saw %q, want the hub's key", got)
	}
	headers := <-up.headers
	if ua := headers.Get("User-Agent"); ua != "opencode/hub/2.4.5/cli" {
		t.Fatalf("hub-local User-Agent = %q", ua)
	}
	if headers.Get("X-Opencode-Client") != "cli" {
		t.Fatalf("hub-local X-Opencode-Client = %q", headers.Get("X-Opencode-Client"))
	}
	if strings.Contains(headers.Get("User-Agent"), "9.9.9") {
		t.Fatal("hub-local upstream saw the original identity")
	}
}

// A session routed through the hub to a peer is presented with the peer's
// identity at the peer's final upstream, not the client's original identity.
func TestHubToPeerUsesPeerIdentity(t *testing.T) {
	nodeUp := newUpstream(http.StatusOK)
	defer nodeUp.srv.Close()
	hubUp := newUpstream(http.StatusOK)
	defer hubUp.srv.Close()
	peerUp := newUpstream(http.StatusOK)
	defer peerUp.srv.Close()

	hubEdge := newEdge(t, "hub", hubUp.srv.URL)
	hub := NewHub(hubEdge, []config.Peer{
		{ID: "node", Token: "tok"},
		{ID: "peer", Token: "ptok"},
	}, 0.15, hubStatus(0.99, 0.01), 0.90, nil)

	nodeMux := http.NewServeMux()
	nodeMux.Handle("/status", statusHandler(99, 0.01))
	nodeMux.Handle("/", http.NotFoundHandler())
	nodeSess := startHubSession(t, hub, "node", "tok", nodeMux)
	defer nodeSess.Close()

	peerEdge := newEdge(t, "peer", peerUp.srv.URL)
	peerMux := http.NewServeMux()
	peerMux.Handle("/status", statusHandler(5, 0.80))
	peerMux.Handle("/", peerEdge)
	peerSess := startHubSession(t, hub, "peer", "ptok", peerMux)
	defer peerSess.Close()

	nodeEdge := newEdge(t, "node", nodeUp.srv.URL)
	nodeEdge.Fwd = newRouter(t, nodeSess, statusAt(0.99, 0.01), statusAt(0.05, 0.80))

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"a":1}`))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set("User-Agent", "opencode/evil/9.9.9/desktop")
	req.Header.Set("X-Opencode-Client", "desktop")
	rec := httptest.NewRecorder()
	nodeEdge.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := <-peerUp.auth; got != "Bearer peer-key" {
		t.Fatalf("peer upstream saw %q", got)
	}
	headers := <-peerUp.headers
	if ua := headers.Get("User-Agent"); ua != "opencode/peer/2.4.5/cli" {
		t.Fatalf("peer User-Agent = %q", ua)
	}
	if headers.Get("X-Opencode-Client") != "cli" {
		t.Fatalf("peer X-Opencode-Client = %q", headers.Get("X-Opencode-Client"))
	}
	if strings.Contains(headers.Get("User-Agent"), "9.9.9") {
		t.Fatal("peer upstream saw the original identity")
	}
}

func statusHandler(percent int, headroom float64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":       true,
			"headroom": headroom,
			"windows": map[string]any{
				"monthly": map[string]any{
					"percent":  percent,
					"resetsAt": time.Now().Add(time.Hour),
				},
			},
		})
	})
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
	req.Header.Set("User-Agent", "opencode/evil/9.9.9/desktop")
	req.Header.Set("X-Opencode-Client", "desktop")
	nodeEdge.ServeHTTP(rec, req)

	if moved {
		t.Fatal("a forwarded request tried to move again")
	}
	if got := <-up.auth; got != "Bearer node-key" {
		t.Fatalf("upstream saw %q", got)
	}
	headers := <-up.headers
	if ua := headers.Get("User-Agent"); ua != "opencode/node/2.4.5/cli" {
		t.Fatalf("relayed User-Agent = %q", ua)
	}
	if headers.Get("X-Opencode-Client") != "cli" {
		t.Fatalf("relayed X-Opencode-Client = %q", headers.Get("X-Opencode-Client"))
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
	return startHubSession(t, hub, "node", "tok", http.NotFoundHandler())
}

func startHubSession(t *testing.T, hub *Hub, id, token string, handler http.Handler) *tunnel.Session {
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

	sess, err := Join(ctx, ln.Addr().String(), tlsutil.Fingerprint(cert), id, token)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = sess.Serve(handler) }()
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

// A node compares itself with the hub's whole pool, so the log names the
// account that will really serve it instead of the hub gateway.
func TestPoolPicksTheNodeThatWillServe(t *testing.T) {
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)

	r := NewNodeRouter("laptop", []string{"hub"}, 0.90, health.DefaultPolicy(), nil,
		func(context.Context) (health.Status, bool) { return statusAt(0.80, 0.04), true },
		func(context.Context, string) (health.Status, bool) {
			t.Fatal("the legacy peer status must not be read when the pool answers")
			return health.Status{}, false
		},
	)
	r.PoolStatus = func(context.Context) ([]PoolNode, bool) {
		return []PoolNode{
			{ID: "hub", Status: statusAt(0.02, 0.95)},
			{ID: "node-c", Status: statusAt(0.00, 0.90)},
		}, true
	}

	peer, moved := r.Target("s1", "s1", 100)
	if peer != "hub" || moved {
		t.Fatalf("Target = %q, %v; want the hub gateway", peer, moved)
	}
	r.mu.Lock()
	got := r.affinity["s1"]
	r.mu.Unlock()
	if got != "hub" {
		t.Fatalf("affinity = %q; want the hub gateway", got)
	}
	logged := buf.String()
	if !strings.Contains(logged, "pool node-c") {
		t.Fatalf("log does not show the pool: %q", logged)
	}
	if !strings.Contains(logged, "starts on hub -> node-c") {
		t.Fatalf("log does not name the serving node: %q", logged)
	}
}

// The forwarded request must name the node that served it, not the hub, and
// the internal marker must not reach the client.
func TestForwardLogsTheServingNode(t *testing.T) {
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)

	r := &NodeRouter{
		Local: "laptop",
		Peers: []string{"hub"},
		tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if got := req.Header.Get(edge.HeaderWantServedBy); got != "1" {
				t.Fatalf("want marker = %q; want 1", got)
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{edge.HeaderServedBy: []string{"node-c"}},
				Body:       io.NopCloser(strings.NewReader("ok")),
			}, nil
		}),
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	if !r.Forward(rec, req, []byte(`{}`), "hub") {
		t.Fatal("Forward did not handle the request")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}
	if got := rec.Header().Get(edge.HeaderServedBy); got != "" {
		t.Fatalf("client saw the internal marker %q", got)
	}
	if !strings.Contains(buf.String(), "router: laptop -> hub -> node-c answered 200") {
		t.Fatalf("log = %q; want the serving node", buf.String())
	}
}

// The pool lives on /status, so an old hub answers it with its usual shape
// instead of routing the probe upstream, and the plain path still works.
func TestStatusHandlerAnswersPoolAndFallsBack(t *testing.T) {
	h := &Hub{
		status:    hubStatus(0.02, 0.95),
		targetPct: 0.90,
		cached: map[string]statusEntry{
			"node-c": {s: statusAt(0.10, 0.90), at: time.Now()},
		},
		priority: []string{"laptop", "node-c"},
	}
	h.Status = h.StatusHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "plain status")
	}))

	rec := httptest.NewRecorder()
	h.Status.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status?pool=1&source=laptop", nil))
	body := rec.Body.String()
	if !strings.Contains(body, `"node-c"`) || !strings.Contains(body, `"hub"`) {
		t.Fatalf("pool body = %q; want hub and node-c", body)
	}
	if strings.Contains(body, `"laptop"`) {
		t.Fatalf("pool body = %q; must not include the asking node", body)
	}

	rec = httptest.NewRecorder()
	h.Status.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	if got := rec.Body.String(); got != "plain status" {
		t.Fatalf("plain status = %q; want the wrapped handler", got)
	}
}

// The hub tells a node about every account it can place on, except the node
// that is asking: that node already knows its own status.
func TestHubPoolExcludesTheAskingNode(t *testing.T) {
	h := &Hub{
		status:    hubStatus(0.02, 0.95),
		targetPct: 0.90,
		cached: map[string]statusEntry{
			"laptop": {s: statusAt(0.80, 0.04), at: time.Now()},
			"node-c": {s: statusAt(0.10, 0.90), at: time.Now()},
		},
		priority: []string{"laptop", "node-c"},
	}

	rec := httptest.NewRecorder()
	h.pool(rec, httptest.NewRequest(http.MethodGet, "/pool", nil), "laptop")

	var v struct {
		OK    bool `json:"ok"`
		Nodes []struct {
			ID      string `json:"id"`
			Monthly int    `json:"monthlyPct"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode pool: %v", err)
	}
	if !v.OK {
		t.Fatal("pool is not ok")
	}
	got := map[string]bool{}
	for _, n := range v.Nodes {
		got[n.ID] = true
	}
	if !got["hub"] || !got["node-c"] {
		t.Fatalf("pool = %v; want hub and node-c", got)
	}
	if got["laptop"] {
		t.Fatalf("pool = %v; must not include the asking node", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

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
