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
	"sync/atomic"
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
		At:         time.Now(),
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
		status:    hubStatus(0.10, 0.60),
		targetPct: 0.90,
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{"peer": {s: statusAt(0.05, 0.80), at: time.Now()}},
		priority:  []string{"peer"},
	}

	got, ok := h.targetFor(context.Background(), "s1", "s1", "")
	if !ok || got != "peer" {
		t.Fatalf("placement = %q, %v; want peer", got, ok)
	}

	// Even when the hub later looks busier, the session stays where it is.
	h.mu.Lock()
	h.cached[""] = statusEntry{s: statusAt(0.0, 0.95), at: time.Now()}
	h.mu.Unlock()
	if got, _ := h.targetFor(context.Background(), "s1", "s1", ""); got != "peer" {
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

	got, ok := h.bestNodeExcept(context.Background(), "a", "s1", "s1")
	if !ok || got != "b" {
		t.Fatalf("placement = %q, %v; want b", got, ok)
	}
}

// A subagent shares its parent's affinity id but not its context. Neither a
// short child prompt nor a real collapse of the parent moves the session: a
// client-side compaction keeps the account that was already serving it.
func TestSubagentAndCompactionKeepTheSession(t *testing.T) {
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
		t.Fatal("a subagent moved")
	}
	// A real collapse of the parent must not move the session either.
	if owner, moved, blocked := r.Target("aff", "parent", 200, false); moved || blocked || owner != "" {
		t.Fatalf("compaction moved the session: owner=%q moved=%v blocked=%v", owner, moved, blocked)
	}
}

func statusResponse(percent int, headroom float64) *http.Response {
	body, _ := json.Marshal(map[string]any{
		"ok":         true,
		"headroom":   headroom,
		"serveLocal": true,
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
		compact.Config{KeepRecent: 2},
		[]compact.Provider{{Name: "p1", Client: compact.NewClient(srv.URL, "k", "m"), QuotaFloor: 0.2}},
		nil,
	)}
	in := []byte(`{"model":"m","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},{"role":"user","content":"d"}]}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(in)))

	out, ok := h.prepare(rec, req, "sess", "conv", in, true)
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
		compact.Config{KeepRecent: 2},
		[]compact.Provider{{Name: "p1", Client: compact.NewClient(srv.URL, "k", "m"), QuotaFloor: 0.2}},
		nil,
	)}
	in := []byte(`{"model":"m","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},{"role":"user","content":"d"}]}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(in)))

	out, ok := h.prepare(rec, req, "sess", "conv", in, true)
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

	if _, ok := h.prepare(rec, req, "sess", "conv", in, true); ok {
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

	const session = "ses_db48a1b2c3d4e5f6"
	const sentinel = "BODY-SENTINEL-MUST-NOT-BE-LOGGED"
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
	r.sessions[session] = &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"prompt":"`+sentinel+`"}`))
	req.Header.Set("X-Opencode-Session", session)
	if !r.Forward(rec, req, []byte(`{"prompt":"`+sentinel+`"}`), "hub-a") {
		t.Fatal("Forward did not handle the request")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}
	if got := rec.Header().Get(edge.HeaderServedBy); got != "" {
		t.Fatalf("client saw the internal marker %q", got)
	}
	want := "router: session=" + session + " laptop -> hub-a -> node-c answered 200"
	if !strings.Contains(buf.String(), want) {
		t.Fatalf("log = %q; want %q", buf.String(), want)
	}
	if strings.Contains(buf.String(), sentinel) {
		t.Fatalf("log contains the request body: %q", buf.String())
	}
}

// captureLog replaces the process-global logger for one serial test and
// restores it afterwards.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	old := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(old) })
	return buf
}

// A session line carries the full affinity and adds conversation only when the
// conversation id differs from it.
func TestSessionLogsFullAffinityAndConditionalConversation(t *testing.T) {
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)

	const affinity = "ses_db48a1b2c3d4e5f6"
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(10, 0.90), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.50, 0.50), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	if owner, _, _ := r.Target(affinity, affinity, 100, false); owner != "hub-a" {
		t.Fatalf("owner = %q; want hub-a", owner)
	}
	first := buf.String()
	want := "router: session=" + affinity + " starts on owner hub \"hub-a\""
	if !strings.Contains(first, want) {
		t.Fatalf("log = %q; want %q", first, want)
	}
	if strings.Contains(first, "conversation=") {
		t.Fatalf("same-affinity line printed conversation: %q", first)
	}
	if strings.Contains(first, "session="+affinity[:8]+" ") {
		t.Fatalf("session was truncated: %q", first)
	}

	const conversation = "ses_child_0011223344"
	r2 := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.50, 0.50), true })
	r2.SessionHeader = "X-Opencode-Session"
	r2.Rnd = func() float64 { return 0 }
	if owner, _, _ := r2.Target(affinity, conversation, 100, false); owner != "hub-a" {
		t.Fatalf("owner = %q; want hub-a", owner)
	}
	second := buf.String()[len(first):]
	want = "router: session=" + affinity + " conversation=" + conversation + " starts on owner hub \"hub-a\""
	if !strings.Contains(second, want) {
		t.Fatalf("log = %q; want %q", second, want)
	}
}

// A placement logs every candidate with its health fields and marks the source
// it skipped, then names the selected node and the reason.
func TestHubPlacementLogsCandidatesAndSelection(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	selfStatus := health.Status{MonthlyPct: 0.90, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.50}
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    func(context.Context) (health.Status, bool) { return selfStatus, true },
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"laptop": {s: health.Status{MonthlyPct: 0.05, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.90}, at: now},
			"node-c": {s: health.Status{MonthlyPct: 0.42, ResetAt: now.Add(24 * time.Hour), Headroom: 0.95}, at: now},
		},
		priority: []string{"laptop", "node-c"},
	}

	got, ok := h.bestNodeExcept(context.Background(), "laptop", "ses_affinity_0011223344", "conv-child")
	if !ok || got != "node-c" {
		t.Fatalf("placement = %q, %v; want node-c", got, ok)
	}
	log := buf.String()
	for _, want := range []string{
		"hub: place candidate laptop",
		"reason=source",
		"hub: place candidate node-c month=42% reset=",
		"headroom=0.95 usable=true",
		"hub: place selected node-c",
		"reason=weighted pace",
		"skipped source laptop",
		"session=ses_affinity_0011223344 conversation=conv-child",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
}

// A known session that stays usable must not dump the candidate list again.
func TestStickySessionDoesNotRepeatCandidates(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.90, 0.50),
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"node-c": {s: health.Status{MonthlyPct: 0.42, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.95}, at: now},
		},
		priority: []string{"node-c"},
	}

	if got, ok := h.targetFor(context.Background(), "ses_sticky_0011223344", "conv", ""); !ok || got != "node-c" {
		t.Fatalf("first placement = %q, %v; want node-c", got, ok)
	}
	first := strings.Count(buf.String(), "place candidate")
	if first == 0 {
		t.Fatal("the first placement logged no candidates")
	}
	for i := 0; i < 2; i++ {
		if got, ok := h.targetFor(context.Background(), "ses_sticky_0011223344", "conv", ""); !ok || got != "node-c" {
			t.Fatalf("sticky turn %d = %q, %v; want node-c", i+2, got, ok)
		}
	}
	if got := strings.Count(buf.String(), "place candidate"); got != first {
		t.Fatalf("candidate lines went from %d to %d on sticky turns: %q", first, got, buf.String())
	}
}

// A known session that stays put logs the kept node and its health fields,
// without dumping the candidate list again.
func TestHubKeepLogsTheKeptNode(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.90, 0.50),
		affinity:  map[string]string{"ses_keep_0011223344": "node-c"},
		cached: map[string]statusEntry{
			"node-c": {s: health.Status{MonthlyPct: 0.42, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.95}, at: now},
		},
		priority: []string{"node-c"},
	}
	if got, ok := h.targetFor(context.Background(), "ses_keep_0011223344", "conv-child", ""); !ok || got != "node-c" {
		t.Fatalf("keep = %q, %v; want node-c", got, ok)
	}
	log := buf.String()
	for _, want := range []string{
		"hub: place kept node-c month=42% reset=",
		"headroom=0.95",
		"session=ses_keep_0011223344 conversation=conv-child",
		"reason=current node usable",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
	if strings.Contains(log, "place candidate") {
		t.Fatalf("kept placement dumped candidates: %q", log)
	}
}

// A known session whose old node is unusable selects and logs only the target
// that is actually used: the request source is skipped in the same pass.
func TestHubSingleSelectionSkipsSource(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.90, 0.50),
		affinity:  map[string]string{"ses_src_0011223344": "node-dead"},
		cached: map[string]statusEntry{
			"node-dead": {s: health.Status{MonthlyPct: 0.10, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.01}, at: now},
			"laptop":    {s: health.Status{MonthlyPct: 0.20, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.90}, at: now},
			"node-c":    {s: health.Status{MonthlyPct: 0.60, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.50}, at: now},
		},
		priority: []string{"laptop", "node-c"},
	}

	got, ok := h.targetFor(context.Background(), "ses_src_0011223344", "conv", "laptop")
	if !ok || got != "node-c" {
		t.Fatalf("targetFor = %q, %v; want node-c", got, ok)
	}
	log := buf.String()
	if n := strings.Count(log, "place selected"); n != 1 {
		t.Fatalf("selected lines = %d; want one placement: %q", n, log)
	}
	if strings.Contains(log, "place selected laptop") {
		t.Fatalf("the source was selected and then discarded: %q", log)
	}
	for _, want := range []string{"place selected node-c", "skipped source laptop"} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
}

// A known session whose affinity node is the request source must not be
// "kept": route drops a target equal to the source, so selection skips it in
// one pass and the selected line names the node that is actually used.
func TestHubKeepFallsThroughWhenSourceIsTheCurrentNode(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.99, 0.01), // this hub is unusable
		affinity:  map[string]string{"ses_kept_src_0011223344": "laptop"},
		cached: map[string]statusEntry{
			"laptop": {s: health.Status{MonthlyPct: 0.05, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.90}, at: now},
			"node-c": {s: health.Status{MonthlyPct: 0.60, ResetAt: now.Add(24 * time.Hour), Headroom: 0.50}, at: now},
		},
		priority: []string{"laptop", "node-c"},
	}

	got, ok := h.targetFor(context.Background(), "ses_kept_src_0011223344", "conv", "laptop")
	if !ok || got != "node-c" {
		t.Fatalf("targetFor = %q, %v; want node-c", got, ok)
	}
	log := buf.String()
	if strings.Contains(log, "place kept") {
		t.Fatalf("log = %q; kept a node route would discard", log)
	}
	for _, want := range []string{"place selected node-c", "skipped source laptop"} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
}

// When the source is the only usable account, skipping it leaves no target,
// the same placement the old two-pass route produced (pool full).
func TestHubKeepSourceOnlyLeavesNoTarget(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.99, 0.01),
		affinity:  map[string]string{"ses_only_src_0011223344": "laptop"},
		cached: map[string]statusEntry{
			"laptop": {s: health.Status{MonthlyPct: 0.05, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.90}, at: now},
		},
		priority: []string{"laptop"},
	}

	if got, ok := h.targetFor(context.Background(), "ses_only_src_0011223344", "conv", "laptop"); ok || got != "" {
		t.Fatalf("targetFor = %q, %v; want no target", got, ok)
	}
	if strings.Contains(buf.String(), "place kept") {
		t.Fatalf("log = %q; kept a source that cannot be served", buf.String())
	}
}

// A skipped source with no cached status is labelled unavailable instead of
// inventing health fields, and no status is fetched to fill them.
func TestHubSkippedUncachedSourceIsUnavailable(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.50),
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"node-c": {s: health.Status{MonthlyPct: 0.42, ResetAt: now.Add(24 * time.Hour), Headroom: 0.95}, at: now},
		},
		priority: []string{"laptop", "node-c"},
	}

	got, ok := h.bestNodeExcept(context.Background(), "laptop", "ses_uncached_0011223344", "conv")
	if !ok || got != "node-c" {
		t.Fatalf("placement = %q, %v; want node-c", got, ok)
	}
	log := buf.String()
	for _, want := range []string{
		"hub: place candidate laptop session=ses_uncached_0011223344 conversation=conv",
		"reason=source; status unavailable",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
	if strings.Contains(log, "candidate laptop month=") {
		t.Fatalf("log = %q; fabricated metrics for an uncached source", log)
	}
}

// A compaction move names the old and new node, both paces and the reason.
func TestHubMoveLogsOldAndNewPace(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.01, 0.99),
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"laptop": {s: health.Status{MonthlyPct: 0.80, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.10}, at: now},
		},
		priority: []string{"laptop"},
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	h.placeMoved(rec, req, "ses_move_0011223344", "conv-child", []byte(`{}`), "laptop", "laptop", true, -1, false)

	log := buf.String()
	for _, want := range []string{
		"hub: place session=ses_move_0011223344 conversation=conv-child move laptop -> hub",
		"old_pace=0.0050",
		"new_pace=0.111",
		"reason=serving account moved",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
	if strings.Contains(log, "old_pace=unknown") || strings.Contains(log, "new_pace=unknown") {
		t.Fatalf("cached paces were dropped: %q", log)
	}
}

// A client-side compaction is not a quota move: the session keeps the account
// that was serving it, even when that account is nearly out of headroom and
// another account has more room. It only moves after the account actually
// refuses the request with a plan-spent 429.
func TestCompactionDoesNotMoveTheSession(t *testing.T) {
	buf := captureLog(t)
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(10, 0.90), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	const key = "ses_compaction_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "", ServingKey: "laptop", Served: map[string]string{key: "laptop"},
		ServedOrder: []string{key}, Boot: r.boot, Epoch: 1, LastSeen: time.Now(),
	})
	r.Cache.Put("hub-a", statusAt(0.10, 0.90))

	owner, moved, blocked := r.Target(key, key, 100, false)
	if owner != "" || moved || blocked {
		t.Fatalf("Target = %q moved=%v blocked=%v; want the local account", owner, moved, blocked)
	}
	if strings.Contains(buf.String(), "compacted, moves to hub") {
		t.Fatalf("log = %q; a compaction must not move the session", buf.String())
	}
}

// A hub-owned session also stays on its account through a client compaction.
func TestCompactionKeepsAHubOwnedSession(t *testing.T) {
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(10, 0.90), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.50, 0.50), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.sessions["ses_hub_0011223344"] = &sessionRecord{
		OwnerHub: "hub-a", ServingKey: "node-c", Served: map[string]string{"conv": "node-c"},
		ServedOrder: []string{"conv"}, Boot: r.boot, Epoch: 1,
	}

	owner, moved, blocked := r.Target("ses_hub_0011223344", "conv", 100, false)
	if owner != "hub-a" || moved || blocked {
		t.Fatalf("Target = %q moved=%v blocked=%v; want hub-a, stayed", owner, moved, blocked)
	}
}

// A client-side compaction of a hub-owned session served by a remote node
// reaches that same node with the client's body and no summary call.
func TestCompactionKeepsHubOwnedSessionOnRemoteAccount(t *testing.T) {
	var calls int32
	comp := countingCompactor(t, &calls)
	a := newHubRig(t, "hub-a", 0.50, 0.90, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
		{ID: "node-c", Kind: config.KindNode, Token: "nca"},
	}, comp)
	laptop := newNodeRig(t, "laptop", 0.50, 0.50, hubConn{a, "la"})
	nodeC := newNodeRig(t, "node-c", 0.10, 0.90, hubConn{a, "nca"})

	const session = "ses_hub_remote_0011223344"
	laptop.router.store(session, &sessionRecord{
		OwnerHub: "hub-a", HomeHub: "hub-a", ServingKey: "node-c",
		Served: map[string]string{session: "node-c"}, ServedOrder: []string{session},
		Boot: laptop.router.boot, Epoch: 1, LastSeen: time.Now(),
	})
	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"tail-1"}]}`

	rec := laptop.do(session, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %q; want node-c to serve", rec.Code, rec.Body.String())
	}
	select {
	case got := <-nodeC.up.bodies:
		if string(got) != body {
			t.Fatalf("remote upstream body = %q; want the client's body", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("node-c did not serve the hub-owned session")
	}
	select {
	case got := <-laptop.up.bodies:
		t.Fatalf("laptop upstream served %q; the session stayed on node-c", got)
	default:
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor calls = %d; a compaction must not summarize", got)
	}
	if rec, _ := laptop.router.snapshot(session); rec.OwnerHub != "hub-a" || rec.Epoch != 1 || rec.moved(session) {
		t.Fatalf("record = %+v; want the session left on hub-a/node-c", rec)
	}
}

// A move with no known old side says unknown and never invents this hub; a
// known hub-self old side reads the hub's own status instead.
func TestHubMoveUnknownOldSideVersusHubSelf(t *testing.T) {
	now := time.Now()
	newHub := func() *Hub {
		return &Hub{
			ID:        "hub",
			KeyID:     "hub",
			targetPct: 0.90,
			status: func(context.Context) (health.Status, bool) {
				return health.Status{MonthlyPct: 0.01, ResetAt: now.Add(8 * 24 * time.Hour), Headroom: 0.99}, true
			},
			affinity: map[string]string{},
			cached: map[string]statusEntry{
				"laptop": {s: health.Status{MonthlyPct: 0.80, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.10}, at: now},
			},
			priority: []string{"laptop"},
		}
	}

	t.Run("unknown", func(t *testing.T) {
		buf := captureLog(t)
		h := newHub()
		h.placeMoved(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`)),
			"ses_unknown_0011223344", "conv", []byte(`{}`), "hub", "", false, -1, false)
		log := buf.String()
		if !strings.Contains(log, "move unknown -> hub old_pace=unknown") {
			t.Fatalf("log = %q; want an unknown old side", log)
		}
		if strings.Contains(log, "kept current node") {
			t.Fatalf("log = %q; an unknown old side claimed the node was kept", log)
		}
	})

	t.Run("hub-self", func(t *testing.T) {
		buf := captureLog(t)
		h := newHub()
		h.placeMoved(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`)),
			"ses_self_0011223344", "conv", []byte(`{}`), "hub", "", true, -1, false)
		log := buf.String()
		for _, want := range []string{"move hub -> hub", "old_pace=0.111", "kept current node"} {
			if !strings.Contains(log, want) {
				t.Fatalf("log = %q; missing %q", log, want)
			}
		}
		if strings.Contains(log, "old_pace=unknown") {
			t.Fatalf("log = %q; the hub's own status was not used", log)
		}
	})
}

// A move off this hub's own key reuses the status already read for the
// candidate list: one read per placement, and a numeric old pace.
func TestHubMoveReadsOwnStatusOnce(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	reads := 0
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status: func(context.Context) (health.Status, bool) {
			reads++
			return health.Status{MonthlyPct: 0.01, ResetAt: now.Add(8 * 24 * time.Hour), Headroom: 0.99}, true
		},
		affinity: map[string]string{},
		cached: map[string]statusEntry{
			"laptop": {s: health.Status{MonthlyPct: 0.80, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.10}, at: now},
		},
		priority: []string{"laptop"},
	}

	h.placeMoved(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`)),
		"ses_once_0011223344", "conv", []byte(`{}`), "laptop", "", true, -1, false)
	if reads != 1 {
		t.Fatalf("own status reads = %d; want 1 per placement", reads)
	}
	log := buf.String()
	if !strings.Contains(log, "move hub -> hub old_pace=0.111") || strings.Contains(log, "old_pace=unknown") {
		t.Fatalf("log = %q; want the paced hub-self move", log)
	}
}

// A node failover names the old and new hub, both paces and the reason.
func TestRouterFailoverLogsPacesAndReason(t *testing.T) {
	buf := captureLog(t)
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(10, 0.9), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.50, 0.50), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.Cache.Put("hub-a", statusAt(0.80, 0.20))
	r.Cache.Put("hub-b", statusAt(0.10, 0.90))
	r.sessions["ses_fail_0011223344"] = &sessionRecord{
		OwnerHub: "hub-a", ServingKey: "node-c",
		Served: map[string]string{"conv-child": "node-c"}, Boot: r.boot, Epoch: 1,
	}
	r.SetLinkHealthy("hub-a", false)

	owner, moved, blocked := r.Target("ses_fail_0011223344", "conv-child", 100, false)
	if owner != "hub-b" || moved || blocked {
		t.Fatalf("Target = %q moved=%v blocked=%v; want hub-b", owner, moved, blocked)
	}
	log := buf.String()
	for _, want := range []string{
		"router: session=ses_fail_0011223344 conversation=conv-child failed over \"hub-a\" -> \"hub-b\"",
		"old_pace=0.0125",
		"new_pace=0.1000",
		"reason=owner hub unreachable",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
	if strings.Contains(log, "old_pace=unknown") || strings.Contains(log, "new_pace=unknown") {
		t.Fatalf("cached paces were dropped: %q", log)
	}
}

// Failover is the plan-spent path: a locally served session has no owner hub,
// so the old side is this node and its cached pace is known.
func TestFailoverPlanSpentLogsOldLocal(t *testing.T) {
	buf := captureLog(t)
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.80, 0.20), true })
	r.Cache.Put(r.Local, statusAt(0.80, 0.20))
	r.Cache.Put("hub-a", statusAt(0.10, 0.90))
	r.sessions["ses_plan_0011223344"] = &sessionRecord{
		OwnerHub: "", ServingKey: r.Local, Served: map[string]string{"conv-child": r.Local},
		Boot: r.boot, Epoch: 1,
	}
	if got := r.Failover(context.Background(), "ses_plan_0011223344", "conv-child", false); got != "hub-a" {
		t.Fatalf("Failover = %q; want hub-a", got)
	}
	log := buf.String()
	if !strings.Contains(log, "router: session=ses_plan_0011223344 conversation=conv-child failed over to hub \"hub-a\" (old=\"laptop\"") {
		t.Fatalf("log = %q; want the local node named as the old side", log)
	}
	if !strings.Contains(log, "old_pace=0.0125") || !strings.Contains(log, "new_pace=0.1000") {
		t.Fatalf("log = %q; want both cached paces", log)
	}
	if strings.Contains(log, "old_pace=unknown") || strings.Contains(log, "new_pace=unknown") {
		t.Fatalf("cached paces were dropped: %q", log)
	}
}

// A dial failure is a transport error, so the failover log says the hub was
// unreachable, not that it refused before routing.
func TestForwardLogsDialFailoverReason(t *testing.T) {
	buf := captureLog(t)
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("dial tcp 127.0.0.1:443: connection refused")
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.50, 0.50), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	const session = "ses_dial_0011223344"
	r.sessions[session] = &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", session)
	if !r.Forward(rec, req, []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the request")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want the retry to succeed", rec.Code)
	}
	log := buf.String()
	for _, want := range []string{
		"router: session=" + session + " owner \"hub-a\" -> \"hub-b\"",
		"reason=hub unreachable",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
	if strings.Contains(log, "reason=hub refused before routing") {
		t.Fatalf("log = %q; a transport error was logged as a refusal", log)
	}
}

// A peer that fails after selection is logged as a fallback to the hub with the
// discarded target and cached metrics, or as not served when prepare refuses.
func TestHubFallbackLogsDiscardedTarget(t *testing.T) {
	const session = "ses_fallback_0011223344"
	newTestHub := func(tr http.RoundTripper) *Hub {
		up := newUpstream(http.StatusOK)
		t.Cleanup(up.srv.Close)
		return &Hub{
			ID:        "hub",
			KeyID:     "hub",
			edge:      newEdge(t, "hub", up.srv.URL),
			targetPct: 0.90,
			status:    hubStatus(0.50, 0.50),
			affinity:  map[string]string{},
			cached:    map[string]statusEntry{"peer": {s: statusAt(0.10, 0.90), at: time.Now()}},
			links:     map[string]*link{"peer": {kind: config.KindNode, tr: tr}},
		}
	}
	newReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", session)
		return req
	}

	summaryBody := []byte(`{"model":"m","messages":[` +
		`{"role":"user","content":"a"},{"role":"user","content":"b"},` +
		`{"role":"user","content":"c"},{"role":"user","content":"d"},` +
		`{"role":"user","content":"e"},{"role":"user","content":"f"}]}`)

	// A transport failure on a first placement may have reached the peer, so
	// serving here needs a summary; with no compactor the turn is refused and
	// must not be logged as a completed fallback.
	t.Run("unreachable refused", func(t *testing.T) {
		buf := captureLog(t)
		h := newTestHub(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("peer link closed")
		}))
		rec := httptest.NewRecorder()
		h.serveTarget(rec, newReq(), session, "conv-child", []byte(`{}`), "peer", false, true, statusEntry{}, false, "", -1, nil, false)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d; want 503", rec.Code)
		}
		log := buf.String()
		if !strings.Contains(log, "not served hub from=peer old_pace=0.1000 reason=fallback refused") {
			t.Fatalf("log = %q; want a refused fallback naming the discarded peer", log)
		}
		if strings.Contains(log, "fallback peer -> hub") {
			t.Fatalf("log = %q; a refused fallback claimed a transition", log)
		}
	})

	// With a compactor the same failure serves here: the fallback line names
	// the discarded peer, the serving hub, both paces, the hub's health and the
	// reason.
	t.Run("unreachable served", func(t *testing.T) {
		buf := captureLog(t)
		var calls int32
		h := newTestHub(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("peer link closed")
		}))
		h.compactor = countingCompactor(t, &calls)
		rec := httptest.NewRecorder()
		h.serveTarget(rec, newReq(), session, "conv-child", summaryBody, "peer", true, false, statusEntry{}, false, "", -1, nil, false)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want 200 (body %s)", rec.Code, rec.Body.String())
		}
		log := buf.String()
		for _, want := range []string{
			"hub: place session=" + session + " conversation=conv-child fallback peer -> hub",
			"old_pace=0.1000",
			"new_pace=0.0500",
			"month=50%",
			"headroom=0.50",
			"reason=peer unreachable",
		} {
			if !strings.Contains(log, want) {
				t.Fatalf("log = %q; missing %q", log, want)
			}
		}
		if strings.Contains(log, "not served hub") {
			t.Fatalf("log = %q; a served fallback claimed it was refused", log)
		}
	})

	t.Run("refused", func(t *testing.T) {
		buf := captureLog(t)
		h := newTestHub(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return statusResponse(10, 0.90), nil
		}))
		h.serveTarget(httptest.NewRecorder(), newReq(), session, "conv-child", []byte(`{}`), "peer", true, false, statusEntry{}, false, "", -1, nil, false)
		log := buf.String()
		for _, want := range []string{
			"hub: place session=" + session + " conversation=conv-child not served peer target_pace=0.1000 reason=peer refused preparation",
		} {
			if !strings.Contains(log, want) {
				t.Fatalf("log = %q; missing %q", log, want)
			}
		}
		if strings.Contains(log, "not served peer old_pace=") {
			t.Fatalf("log = %q; the refused target's own pace was labelled old_pace", log)
		}
	})

	// A peer that answered a plan-spent 429 was reached: the fallback must not
	// claim it was unreachable.
	t.Run("rate limited", func(t *testing.T) {
		buf := captureLog(t)
		var calls int32
		h := newTestHub(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"plan spent"}}`)),
			}, nil
		}))
		h.compactor = countingCompactor(t, &calls)
		rec := httptest.NewRecorder()
		h.serveTarget(rec, newReq(), session, "conv-child", summaryBody, "peer", true, false, statusEntry{}, false, "", -1, nil, false)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want 200 (body %s)", rec.Code, rec.Body.String())
		}
		log := buf.String()
		if !strings.Contains(log, "fallback peer -> hub") || !strings.Contains(log, "reason=peer rate limited") {
			t.Fatalf("log = %q; want a rate-limited fallback", log)
		}
		if strings.Contains(log, "reason=peer unreachable") {
			t.Fatalf("log = %q; a reachable peer was logged unreachable", log)
		}
	})

	// A peer whose link vanished is still a discarded target: the refusal line
	// names it and its cached pace even though no transition happened.
	t.Run("link gone refused", func(t *testing.T) {
		buf := captureLog(t)
		h := newTestHub(roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("link should not be dialled")
		}))
		h.links = map[string]*link{}
		rec := httptest.NewRecorder()
		h.serveTarget(rec, newReq(), session, "conv-child", []byte(`{}`), "peer", true, false, statusEntry{}, false, "", -1, nil, false)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d; want 503", rec.Code)
		}
		log := buf.String()
		want := "hub: place session=" + session + " conversation=conv-child not served hub from=peer old_pace=0.1000 reason=fallback refused"
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; want %q", log, want)
		}
		if strings.Contains(log, "fallback peer -> hub") {
			t.Fatalf("log = %q; a refused fallback claimed a transition", log)
		}
	})
}

// A prepare refusal names the session it belongs to.
func TestPrepareLogsSession(t *testing.T) {
	buf := captureLog(t)
	h := &Hub{}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	if _, ok := h.prepare(rec, req, "ses_prepare_0011223344", "conv-child", []byte(`{}`), true); ok {
		t.Fatal("prepare forwarded a moved request with no compactor")
	}
	want := "hub: session=ses_prepare_0011223344 conversation=conv-child moved request but no compactor configured; refusing"
	if !strings.Contains(buf.String(), want) {
		t.Fatalf("log = %q; want %q", buf.String(), want)
	}
}

// One new session can be reconstructed across the startup, hub placement and
// answered lines by its full session id.
func TestSessionFlowCorrelatesPlacementAndAnswer(t *testing.T) {
	buf := captureLog(t)
	a, b := newTwoHubs(t,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}, {ID: "node-c", Kind: config.KindNode, Token: "nca"}},
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}, {ID: "node-c", Kind: config.KindNode, Token: "ncb"}},
		nil, nil, 0.5, 0.5,
	)
	laptop := newNodeRig(t, "laptop", 0.5, 0.5, hubConn{a, "la"}, hubConn{b, "lb"})
	a.hub.Rnd = func() float64 { return 0 }
	b.hub.Rnd = func() float64 { return 0 }
	nodeC := newNodeRig(t, "node-c", 0.01, 0.99, hubConn{a, "nca"}, hubConn{b, "ncb"})
	_ = nodeC
	laptop.router.Rnd = func() float64 { return 0.5 } // owner hub-a (local and both hubs tie)

	const session = "ses_db48a1b2c3d4e5f6"
	rec := laptop.do(session, `{"model":"m","messages":[{"role":"user","content":"BODY-SENTINEL"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	log := buf.String()
	for _, want := range []string{
		"router: session=" + session + " starts on owner hub \"hub-a\"",
		"hub: place candidate node-c",
		"hub: place selected node-c",
		"session=" + session + " reason=weighted pace",
		"router: session=" + session + " laptop -> hub-a -> node-c answered 200",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
	if !strings.Contains(log, "month=1%") || !strings.Contains(log, "headroom=0.99 usable=true") {
		t.Fatalf("placement line is missing the target's health fields: %q", log)
	}
	if strings.Contains(log, "BODY-SENTINEL") {
		t.Fatalf("log contains the request body: %q", log)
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

	got, ok := h.targetFor(context.Background(), "s1", "s1", "")
	if !ok || got != "" {
		t.Fatalf("placement = %q, %v; want the hub", got, ok)
	}
}
