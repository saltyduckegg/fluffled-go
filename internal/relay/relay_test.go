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
	bodies  chan []byte
}

func newUpstream(code int) *upstream {
	u := &upstream{
		auth:    make(chan string, 16),
		headers: make(chan http.Header, 16),
		bodies:  make(chan []byte, 16),
	}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code != http.StatusOK {
			w.WriteHeader(code)
			return
		}
		body, _ := io.ReadAll(r.Body)
		u.auth <- r.Header.Get("Authorization")
		u.headers <- r.Header.Clone()
		u.bodies <- body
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
		ID: name,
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
	link := &HubLink{ID: "hub", Healthy: true, Session: sess, Transport: sess.Transport()}
	r := NewNodeRouter("node", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return local, true },
	)
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	return r
}

// A node keeps its local contract: a new session goes to its owner hub, which
// places the request on the account with the most deadline pressure.
func TestNewSessionGoesToTheUrgentNode(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()

	hub := NewHub(newEdge(t, "hub", up.srv.URL), []config.Peer{{ID: "node", Token: "tok"}}, 0.15,
		hubStatus(0.20, 0.80), 0.90, nil)
	hub.ID = "hub"
	hub.KeyID = "hub"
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
	hub.ID = "hub"
	hub.KeyID = "hub"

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
	hub.ID = "hub"
	hub.KeyID = "hub"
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

func (f fakeFwd) Target(string, string, int, bool) (string, bool, bool) {
	return "hub", false, false
}
func (f fakeFwd) Failover(context.Context, string, string, bool) string {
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

	sess, _, err := Join(ctx, ln.Addr().String(), tlsutil.Fingerprint(cert), id, HelloInfo{ID: id, Token: token, Role: config.KindNode})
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
		ID:        "hub",
		KeyID:     "hub",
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
		ID:        "hub",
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
	link := &HubLink{
		ID:        "hub",
		Healthy:   true,
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return statusResponse(10, 0.90), nil }),
	}
	r := NewNodeRouter("node", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.95, 0.05), true },
	)
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.sessions["aff"] = &sessionRecord{OwnerHub: "node", ServingKey: "node", Boot: r.boot, Epoch: 1}

	if _, moved, _ := r.Target("aff", "parent", 4000, false); moved {
		t.Fatal("a new conversation moved")
	}
	if _, moved, _ := r.Target("aff", "child", 150, false); moved {
		t.Fatal("a subagent looked like a parent compaction")
	}
	// A real collapse of the parent must still move the session.
	if _, moved, _ := r.Target("aff", "parent", 200, false); !moved {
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

func statusResponse(percent int, headroom float64) *http.Response {
	body, _ := json.Marshal(map[string]any{
		"ok":       true,
		"headroom": headroom,
		"windows": map[string]any{
			"monthly": map[string]any{
				"percent":  percent,
				"resetsAt": time.Now().Add(time.Hour),
			},
		},
	})
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
}

func TestHubRefusesMovedWhenQuotaIsLow(t *testing.T) {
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
	if ok {
		t.Fatalf("prepare forwarded the original: %s", out)
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("wrote status %d, want 503", rec.Code)
	}
}

func TestHubRefusesMovedWhenSummaryFails(t *testing.T) {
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
	if ok {
		t.Fatalf("prepare forwarded the original: %s", out)
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("wrote status %d, want 503", rec.Code)
	}
}

func TestHubRefusesMovedWhenNoCompactor(t *testing.T) {
	h := &Hub{}
	in := []byte(`{"model":"m","messages":[{"role":"user","content":"a"}]}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(in)))

	if _, ok := h.prepare(rec, req, "conv", in, true); ok {
		t.Fatal("prepare forwarded a moved request with no compactor")
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("wrote status %d, want 503", rec.Code)
	}
}

// The forwarded request must name the node that served it, not the hub, and
// the internal marker must not reach the client.
func TestForwardLogsTheServingNode(t *testing.T) {
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)

	link := &HubLink{
		ID:      "hub-a",
		Healthy: true,
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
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
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["s1"] = &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	if !r.Forward(rec, req, []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the request")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}
	if got := rec.Header().Get(edge.HeaderServedBy); got != "" {
		t.Fatalf("client saw the internal marker %q", got)
	}
	if !strings.Contains(buf.String(), "router: laptop -> hub-a -> node-c answered 200") {
		t.Fatalf("log = %q; want the serving node", buf.String())
	}
}

// The pool lives on /status, so an old hub answers it with its usual shape
// instead of routing the probe upstream, and the plain path still works.
func TestStatusHandlerAnswersPoolAndFallsBack(t *testing.T) {
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		status:    hubStatus(0.02, 0.95),
		targetPct: 0.90,
		cached: map[string]statusEntry{
			"node-c": {s: statusAt(0.10, 0.90), key: "node-c", role: "node", at: time.Now()},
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
		ID:        "hub",
		KeyID:     "hub",
		status:    hubStatus(0.02, 0.95),
		targetPct: 0.90,
		cached: map[string]statusEntry{
			"laptop": {s: statusAt(0.80, 0.04), key: "laptop", role: "node", at: time.Now()},
			"node-c": {s: statusAt(0.10, 0.90), key: "node-c", role: "node", at: time.Now()},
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
		ID:        "hub",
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
